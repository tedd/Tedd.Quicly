using Tedd.Quicly.Core.Memory;
using Tedd.Quicly.Core.Session;
using Tedd.Quicly.Core.State;
using Tedd.Quicly.Core.Threading;
using Tedd.Quicly.Core.Transport;

namespace Tedd.Quicly.Core.Tests.Session;

public class BatchedLeaseReturnAndSendEntryTests
{
    [Fact]
    public void DispatchReceived_Flushes_Pending_Lease_Returns_On_GetStatistics_And_Low_Budget_And_Dispose()
    {
        using var serverPool = new SlabAllocator(new SlabAllocatorOptions
        {
            FreeListShards = 4,
            SizeClasses = [new(64, 256), new(256, 128), new(1536, 64), new(4096, 32)],
            ValidateLeases = true,
        });

        // Tight receive budget (2048 B -> 25% intermediate flush threshold = 512 B) forces mid-batch ReturnMany flushes!
        using var h = new SessionHarness(
            client: o =>
            {
                o.SendTableCapacity = 256;
                o.ReceiveRingCapacity = 256;
                o.SegmentArenaCapacity = 256;
            },
            server: o =>
            {
                o.Allocator = serverPool;
                o.SendTableCapacity = 256;
                o.ReceiveRingCapacity = 256;
                o.SegmentArenaCapacity = 256;
                o.ReceiveBudgetBytes = 2048;
            });

        int received = 0;
        long maxObservedReceiveBytes = -1;
        h.Server!.RegisterHandler(4, (QuiclyPeer peer, in ReceiveHeader _, ReadOnlySpan<byte> payload) =>
        {
            received++;
            if (received == 10)
            {
                // GetStatistics must flush deferred receive-lease returns so outstanding bytes exclude prior messages.
                peer.GetStatistics(out PeerStatistics stats);
                maxObservedReceiveBytes = stats.ReceiveBytesOutstanding;
            }
            Assert.Equal(48, payload.Length);
        });

        byte[] msg = new byte[48];
        Array.Fill(msg, (byte)0x33);

        // Send 40 messages (> 32 batch capacity and > 25% of 2048 B budget).
        for (int i = 0; i < 40; i++)
        {
            Assert.True(h.Client.SendCopy(new SendHeader(4), msg).IsAdmitted);
        }

        Assert.True(h.RunUntil(() => received == 40));
        Assert.True(maxObservedReceiveBytes >= 0);

        h.Server.GetStatistics(out PeerStatistics finalStats);
        Assert.Equal(0, finalStats.ReceiveBytesOutstanding);
        Assert.Equal(0, serverPool.GetStatistics().TotalRentedBytes);

        // Now verify handler calling peer.Dispose() mid-batch flushes deferred returns cleanly without leaking!
        int beforeDispose = 0;
        bool serverDisposed = false;
        h.Server.RegisterHandler(2, (QuiclyPeer peer, in ReceiveHeader _, ReadOnlySpan<byte> _) =>
        {
            beforeDispose++;
            if (beforeDispose == 3)
            {
                serverDisposed = true;
                h.StopPumpingServer();
                peer.Dispose();
            }
        });

        for (int i = 0; i < 8; i++)
        {
            h.Client.SendCopy(new SendHeader(2), msg);
        }

        h.StopPumpingServer();
        long end = h.Network.NowMicros + 2_000_000;
        while (!serverDisposed && h.Network.NowMicros < end)
        {
            h.Client.Poll();
            h.Client.Flush();
            h.Network.AdvanceTo(Math.Min(end, h.Network.NowMicros + 1_000));
            if (!serverDisposed)
            {
                h.Server.Poll();
            }
        }
        Assert.True(serverDisposed);
        Assert.Equal(3, beforeDispose);
        // The 3 dispatched messages (from the deferred return batch) are already returned (<= 5 unread remain in ReceiveRing).
        Assert.True(serverPool.GetStatistics().TotalRentedBytes <= 5 * 64);

        // Deliver the simulated transport close callback so FreeResources() drains unread ReceiveRing items too.
        h.Network.RunUntilIdle(60_000_000);
        Assert.True(h.Server.IsFreed);
        Assert.Equal(0, serverPool.GetStatistics().TotalRentedBytes);
    }

    [Fact]
    public void Release_Span_Of_Over_32_Drained_Messages_Returns_All_Leases_Across_Sizes()
    {
        using var serverPool = new SlabAllocator(new SlabAllocatorOptions
        {
            FreeListShards = 8,
            SizeClasses = [new(64, 256), new(256, 256), new(1536, 128), new(4096, 64)],
            ValidateLeases = true,
        });

        using var h = new SessionHarness(
            client: o =>
            {
                o.SendTableCapacity = 256;
                o.ReceiveRingCapacity = 256;
                o.SegmentArenaCapacity = 256;
            },
            server: o =>
            {
                o.Allocator = serverPool;
                o.SendTableCapacity = 256;
                o.ReceiveRingCapacity = 256;
                o.SegmentArenaCapacity = 256;
                o.ReceiveBudgetBytes = 128 * 1024;
            });

        // No handler registered on channel 4 -> messages queue for Drain + batched Release(ReadOnlySpan<ReceivedMessage>).
        byte[] small = new byte[40];
        byte[] medium = new byte[180];
        Array.Fill(small, (byte)0x11);
        Array.Fill(medium, (byte)0x22);

        const int total = 48; // > 32 to exercise multi-chunk ReturnMany flushing inside QuiclyPeer.Release(span)
        for (int i = 0; i < total; i++)
        {
            Assert.True(h.Client.SendCopy(new SendHeader(4), (i & 1) == 0 ? small : medium).IsAdmitted);
        }

        ReceivedMessage[] buffer = new ReceivedMessage[64];
        int drained = 0;
        Assert.True(h.RunUntil(() =>
        {
            int n = h.Server!.Drain(4, buffer.AsSpan(drained));
            drained += n;
            return drained == total;
        }));

        Assert.Equal(total, drained);
        Assert.True(serverPool.GetStatistics().TotalRentedBytes > 0);

        h.Server!.Release(buffer.AsSpan(0, drained));
        h.Server.GetStatistics(out PeerStatistics stats);
        Assert.Equal(0, stats.ReceiveBytesOutstanding);
        Assert.Equal(0, serverPool.GetStatistics().TotalRentedBytes);
    }

    [Fact]
    public void SendEntry_InternalFlags_Handles_Mixed_Copy_Borrowed_Shared_And_Tracked_In_Packed_And_Coalesced_Paths()
    {
        using var clientPool = new SlabAllocator(new SlabAllocatorOptions
        {
            FreeListShards = 4,
            SizeClasses = [new(64, 256), new(256, 256), new(1536, 128), new(4096, 64)],
            ValidateLeases = true,
        });
        var sharedTable = new SharedLeaseTable(clientPool);

        using var h = new SessionHarness(
            client: o =>
            {
                o.Allocator = clientPool;
                o.SendTableCapacity = 256;
                o.ReceiveRingCapacity = 256;
                o.SegmentArenaCapacity = 256;
            },
            server: o =>
            {
                o.SendTableCapacity = 256;
                o.ReceiveRingCapacity = 256;
                o.SegmentArenaCapacity = 256;
            });

        int recvDatagram = 0;
        int recvOrdered = 0;
        h.Server!.RegisterHandler(2, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> _) => recvDatagram++);
        h.Server.RegisterHandler(4, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> _) => recvOrdered++);

        Assert.True(clientPool.TryRent(64, out BufferLease sharedBlock));
        clientPool.GetSpan(in sharedBlock).Slice(0, 32).Fill(0x77);
        SharedLease shared = sharedTable.Share(in sharedBlock, 1);

        byte[] copyData = new byte[32];
        byte[] borrowedData = new byte[32];
        Array.Fill(copyData, (byte)0xAA);
        Array.Fill(borrowedData, (byte)0xBB);

        // Mix untracked copy, borrowed (GCHandle pinned!), shared (SharedLeaseTable ref!), and tracked sends
        // on BOTH DatagramPacker (ch 2) and ReliableOrderedEngine coalescing (ch 4) paths!
        var tokens = new List<SendToken>();
        for (int round = 0; round < 4; round++)
        {
            // Untracked mixed batch on ch 2 (packed container) & ch 4 (coalesced carrier)
            Assert.True(h.Client.SendCopy(new SendHeader(2), copyData).IsAdmitted);
            Assert.True(h.Client.SendBorrowed(new SendHeader(2), borrowedData).IsAdmitted);
            Assert.True(h.Client.SendShared(new SendHeader(2), sharedTable, in shared, 32).IsAdmitted);

            Assert.True(h.Client.SendCopy(new SendHeader(4), copyData).IsAdmitted);
            Assert.True(h.Client.SendBorrowed(new SendHeader(4), borrowedData).IsAdmitted);
            Assert.True(h.Client.SendShared(new SendHeader(4), sharedTable, in shared, 32).IsAdmitted);

            // Tracked send mixed in
            SendResult t1 = h.Client.SendCopy(new SendHeader(2), copyData, new SendOptions { Track = true, Context = (ulong)(round + 1) });
            SendResult t2 = h.Client.SendCopy(new SendHeader(4), copyData, new SendOptions { Track = true, Context = (ulong)(round + 100) });
            Assert.True(t1.IsAdmitted);
            Assert.True(t2.IsAdmitted);
            tokens.Add(t1.Token);
            tokens.Add(t2.Token);
        }

        sharedTable.Release(in shared);

        Assert.True(h.RunUntil(() => recvDatagram == 16 && recvOrdered == 16 && tokens.All(t => h.Client.GetDeliveryStatus(t) == DeliveryStatus.Delivered)));

        // Every single send lease, pinned GCHandle, and shared reference must have been released cleanly!
        Assert.Equal(0, sharedTable.GetReferenceCount(in shared));
        h.Client.GetStatistics(out PeerStatistics clientStats);
        Assert.Equal(0, clientStats.SendBytesOutstanding);
        Assert.Equal(0, clientPool.GetStatistics().TotalRentedBytes);
        Assert.Equal(0, h.Client.Core.Entries.Count);
    }

    [Fact]
    public void StreamTable_HasMidMessage_Tracks_Arm_Clear_TakeIdle_And_Remove_Accurately()
    {
        var table = new StreamTable();
        Assert.False(table.HasMidMessage);

        var id1 = new TransportStreamId(1, 1);
        var id2 = new TransportStreamId(2, 1);
        ref StreamRecord r1 = ref table.Add(id1, StreamTag.Engine);
        ref StreamRecord r2 = ref table.Add(id2, StreamTag.Engine);
        Assert.False(table.HasMidMessage);

        table.NoteProgress(ref r1, 1_000);
        Assert.True(table.HasMidMessage);
        Assert.Equal(1_000, table.EarliestMidMessage());

        table.NoteProgress(ref r2, 2_000);
        Assert.True(table.HasMidMessage);
        Assert.Equal(1_000, table.EarliestMidMessage());

        // Clearing one keeps HasMidMessage true because r2 is still armed.
        table.NoteProgress(ref r1, 0);
        Assert.True(table.HasMidMessage);
        Assert.Equal(2_000, table.EarliestMidMessage());

        // Expiring r2 via TryTakeIdle drops HasMidMessage back to false.
        Assert.True(table.TryTakeIdle(cutoff: 4_000, out TransportStreamId expired));
        Assert.Equal(id2, expired);
        Assert.False(table.HasMidMessage);
        Assert.Equal(long.MaxValue, table.EarliestMidMessage());

        // Arming and then removing the stream drops HasMidMessage back to false.
        ref StreamRecord r1Again = ref table.Find(id1);
        table.NoteProgress(ref r1Again, 9_000);
        Assert.True(table.HasMidMessage);
        table.Remove(id1);
        Assert.False(table.HasMidMessage);
    }
}
