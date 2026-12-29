using System.Buffers.Binary;
using Tedd.Quicly.Core.Channels;
using Tedd.Quicly.Core.Session;
using Tedd.Quicly.Core.Transport;
using Tedd.Quicly.Testing.Simulation;

namespace Tedd.Quicly.Core.Tests.Session;

/// <summary>
/// Multi-threaded stress and concurrency tests for foreign-thread <see cref="SendOptions.Immediate"/>,
/// <see cref="SendMode.Windowed"/>, foreign-thread <see cref="QuiclyPeer.Respond(in ReceiveHeader, ReadOnlySpan{byte}, SendOptions)"/>,
/// concurrent <see cref="QuiclyPeer.TrySendDatagramDirect"/> from multiple worker threads, and transport-thread
/// <see cref="TransportMessageHandler"/> running alongside game-thread <c>Poll</c>/<c>Flush</c>.
/// </summary>
public sealed class LowLatencyThreadingTests
{
    private static readonly ChannelTable Table = ChannelTable.Create()
        .Add(2, "direct", ChannelMode.UnreliableUnordered)
        .Add(3, "coalesce-win", ChannelMode.UnreliableSequenced, o =>
        {
            o.Keyed = true;
            o.CoalesceOnSend = true;
            o.FlushWindowMicros = 2_000;
            o.HoldUntilFlushWindow = true;
            o.ExpiryMicros = 0;
        })
        .Add(4, "rpc", ChannelMode.ReliableOrdered, o => o.RequestResponse = true)
        .Build();

    [Fact]
    public void Concurrent_Threads_Calling_TrySendDatagramDirect_Deliver_All_Without_Corruption_Or_Fault()
    {
        using SessionHarness h = new(table: Table, client: OrderedKit.Roomy, server: OrderedKit.Roomy);
        const int Threads = 4;
        const int PerThread = 250;
        int received = 0;
        int badPayload = 0;

        h.Server!.RegisterTransportHandler(2, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> payload) =>
        {
            if (payload.Length != 12)
            {
                Interlocked.Increment(ref badPayload);
                return true;
            }

            int tid = BinaryPrimitives.ReadInt32LittleEndian(payload);
            int seq = BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(4));
            int chk = BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(8));
            if (chk != (tid * 100_003 ^ seq))
            {
                Interlocked.Increment(ref badPayload);
            }

            Interlocked.Increment(ref received);
            return true;
        });

        QuiclyPeer client = h.Client;
        using Barrier start = new(Threads + 1);
        int sentTotal = 0;
        Thread[] workers = new Thread[Threads];
        for (int t = 0; t < Threads; t++)
        {
            int tid = t;
            workers[t] = new Thread(() =>
            {
                byte[] buf = new byte[12];
                start.SignalAndWait();
                for (int i = 0; i < PerThread; i++)
                {
                    BinaryPrimitives.WriteInt32LittleEndian(buf, tid);
                    BinaryPrimitives.WriteInt32LittleEndian(buf.AsSpan(4), i);
                    BinaryPrimitives.WriteInt32LittleEndian(buf.AsSpan(8), (tid * 100_003) ^ i);
                    SendResult res;
                    while ((res = client.TrySendDatagramDirect(new SendHeader(2), buf)).Status == SendStatus.OutOfBuffers)
                    {
                        Thread.Yield();
                    }

                    if (res.IsAdmitted)
                    {
                        Interlocked.Increment(ref sentTotal);
                    }
                }
            })
            {
                IsBackground = true,
            };
            workers[t].Start();
        }

        start.SignalAndWait();
        Assert.True(h.RunUntil(() => Volatile.Read(ref received) == Threads * PerThread, 30_000_000, step: 500));
        foreach (Thread w in workers)
        {
            Assert.True(w.Join(TimeSpan.FromSeconds(10)));
        }

        Assert.Equal(Threads * PerThread, sentTotal);
        Assert.Equal(Threads * PerThread, received);
        Assert.Equal(0, badPayload);
        Assert.Null(client.LastCallbackFault);
        Assert.Null(h.Server.LastCallbackFault);
    }

    [Fact]
    public void Foreign_Thread_Respond_And_Windowed_Coalesced_Sends_Work_Under_Concurrency()
    {
        using SessionHarness h = new(
            table: Table,
            client: o => { OrderedKit.Roomy(o); o.ThreadSafeSend = true; },
            server: o => { OrderedKit.Roomy(o); o.ThreadSafeSend = true; });

        QuiclyPeer client = h.Client;
        QuiclyPeer server = h.Server!;

        // Server receives RPC requests on game thread, delegates Respond(..., SendOptions.Immediate) to a dedicated foreign thread!
        int respondedOnBg = 0;
        var pendingReplies = new System.Collections.Concurrent.ConcurrentQueue<(ReceiveHeader Header, byte[] Body)>();
        using ManualResetEventSlim replyWake = new(false);
        using CancellationTokenSource workerCts = new();
        Thread responderThread = new(() =>
        {
            while (!workerCts.IsCancellationRequested || !pendingReplies.IsEmpty)
            {
                if (!pendingReplies.TryDequeue(out var work))
                {
                    replyWake.Wait(5);
                    replyWake.Reset();
                    continue;
                }

                for (int i = 0; i < work.Body.Length; i++) work.Body[i] ^= 0x5A;
                SendResult res;
                while ((res = server.Respond(in work.Header, work.Body, SendOptions.Immediate)).Status == SendStatus.QueueFull)
                {
                    Thread.Yield();
                }

                if (res.IsAdmitted)
                {
                    Interlocked.Increment(ref respondedOnBg);
                }
            }
        })
        {
            IsBackground = true,
        };
        responderThread.Start();

        server.RegisterHandler(4, (QuiclyPeer _, in ReceiveHeader req, ReadOnlySpan<byte> payload) =>
        {
            pendingReplies.Enqueue((req, payload.ToArray()));
            replyWake.Set();
        });

        int coalescedGot = 0;
        server.RegisterHandler(3, (QuiclyPeer _, in ReceiveHeader _, ReadOnlySpan<byte> _) => coalescedGot++);

        // Pump once on game thread so NoteGameThread records the main test thread on both peers.
        client.Poll();
        server.Poll();

        // Concurrently fire 32 RPCs on game thread while 2 background threads hammer Windowed CoalesceOnSend on ch 3.
        using CancellationTokenSource cts = new();
        int bgSent = 0;
        Thread[] bgSenders = new Thread[2];
        for (int t = 0; t < bgSenders.Length; t++)
        {
            ulong keyBase = (ulong)(t * 4);
            bgSenders[t] = new Thread(() =>
            {
                byte[] buf = new byte[16];
                int seq = 0;
                while (!cts.IsCancellationRequested)
                {
                    BinaryPrimitives.WriteInt32LittleEndian(buf, ++seq);
                    SendResult r = client.SendCopy(new SendHeader(3, keyBase + (ulong)(seq & 3)), buf, SendOptions.Windowed(2_000));
                    if (r.IsAdmitted) Interlocked.Increment(ref bgSent);
                    if (seq >= 200) break;
                    Thread.Yield();
                }
            })
            {
                IsBackground = true,
            };
            bgSenders[t].Start();
        }

        const int RpcCount = 32;
        var tasks = new ValueTask<ReceiveLease>[RpcCount];
        var expected = new byte[RpcCount][];
        try
        {
            for (int i = 0; i < RpcCount; i++)
            {
                byte[] req = [(byte)i, (byte)(i + 1), (byte)(i + 2), (byte)(i + 3)];
                expected[i] = [(byte)(i ^ 0x5A), (byte)((i + 1) ^ 0x5A), (byte)((i + 2) ^ 0x5A), (byte)((i + 3) ^ 0x5A)];
                // Zero virtual timeout so wall-clock thread scheduling under heavy CPU load cannot race virtual clock ticks.
                tasks[i] = client.SendRequestAsync(new SendHeader(4), req, TimeSpan.Zero, SendOptions.Immediate);
            }

            Assert.True(h.RunUntil(() =>
            {
                bool done = tasks.All(t => t.IsCompleted) && bgSenders.All(th => !th.IsAlive);
                if (!done) Thread.Yield();
                return done;
            }, 60_000_000, step: 1_000));
        }
        finally
        {
            cts.Cancel();
            workerCts.Cancel();
            replyWake.Set();
            foreach (Thread th in bgSenders)
            {
                Assert.True(th.Join(TimeSpan.FromSeconds(10)));
            }

            Assert.True(responderThread.Join(TimeSpan.FromSeconds(10)));
        }

        for (int i = 0; i < RpcCount; i++)
        {
            ReceiveLease lease = tasks[i].GetAwaiter().GetResult();
            Assert.Equal(expected[i], lease.Payload.ToArray());
            client.Release(in lease);
        }

        // Advance past flush window and FlushDue to deliver final coalesced keys.
        h.Network.Advance(5_000);
        client.Poll();
        client.FlushDue();
        h.Run(20_000);

        Assert.Equal(RpcCount, respondedOnBg);
        Assert.True(bgSent > 0);
        Assert.True(coalescedGot > 0);
        Assert.Null(client.LastCallbackFault);
        Assert.Null(server.LastCallbackFault);
    }

    [Fact]
    public void Concurrent_Direct_Sends_During_Close_Never_Throw_Or_Fault()
    {
        using SessionHarness h = new(table: Table, client: OrderedKit.Roomy, server: OrderedKit.Roomy);
        QuiclyPeer client = h.Client;
        Exception? threadError = null;
        using ManualResetEventSlim started = new(false);

        Thread sender = new(() =>
        {
            byte[] data = [1, 2, 3, 4];
            started.Set();
            try
            {
                for (int i = 0; i < 2_000; i++)
                {
                    SendResult r = client.TrySendDatagramDirect(new SendHeader(2), data);
                    if (r.Status == SendStatus.NotConnected)
                    {
                        break;
                    }
                }
            }
            catch (Exception ex)
            {
                threadError = ex;
            }
        })
        {
            IsBackground = true,
        };
        sender.Start();
        Assert.True(started.Wait(TimeSpan.FromSeconds(5)));

        client.Close(CloseReason.Normal);
        h.Run(50_000);
        Assert.True(sender.Join(TimeSpan.FromSeconds(10)));
        Assert.Null(threadError);
        Assert.Null(client.LastCallbackFault);
    }
}
