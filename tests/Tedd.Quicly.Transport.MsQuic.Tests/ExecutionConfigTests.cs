using System.Runtime.InteropServices;
using Tedd.Quicly.Core.Transport;
using Tedd.Quicly.Testing.Simulation;
using Tedd.Quicly.Transport.MsQuic.Interop;

namespace Tedd.Quicly.Transport.MsQuic.Tests;

[Collection(MsQuicCollection.Name)]
public class ExecutionConfigTests
{
    [Fact]
    public void CreateAdaptiveForTopology_TinyAndFallbackHosts_ReturnDefaultNoOp()
    {
        var fallback = new MsQuicExecutionConfig.HostTopologySnapshot([], 16, 8, IsHybrid: false, IsFallback: true);
        Assert.True(MsQuicExecutionConfig.CreateAdaptiveForTopology(in fallback).IsEmpty);

        var twoCore = new MsQuicExecutionConfig.HostTopologySnapshot(
            [new MsQuicExecutionConfig.HostL3Domain(0, 0, 0b1111UL, 0b0101UL, 0b0101UL)],
            AllowedLogicalCount: 4,
            PhysicalCoreCount: 2,
            IsHybrid: false,
            IsFallback: false);
        MsQuicExecutionConfig cfg2 = MsQuicExecutionConfig.CreateAdaptiveForTopology(in twoCore);
        Assert.True(cfg2.IsEmpty);
        Assert.Equal(0u, cfg2.PollingIdleTimeoutUs);
        Assert.Equal(QUIC_GLOBAL_EXECUTION_CONFIG_FLAGS.NONE, cfg2.Flags);
        Assert.Empty(cfg2.Processors);

        var restrictedContainer = new MsQuicExecutionConfig.HostTopologySnapshot(
            [new MsQuicExecutionConfig.HostL3Domain(0, 0, 0b11UL, 0b01UL, 0b01UL)],
            AllowedLogicalCount: 2,
            PhysicalCoreCount: 4,
            IsHybrid: false,
            IsFallback: false);
        Assert.True(MsQuicExecutionConfig.CreateAdaptiveForTopology(in restrictedContainer).IsEmpty);
    }

    [Fact]
    public void CreateAdaptiveForTopology_DualL3_DefaultsToAllPhysicalNonCore0WithL30First()
    {
        var dualCcd = new MsQuicExecutionConfig.HostTopologySnapshot(
            [
                new MsQuicExecutionConfig.HostL3Domain(0, 0, 0x0000_FFFFUL, 0x0000_5555UL, 0x0000_5555UL),
                new MsQuicExecutionConfig.HostL3Domain(0, 0, 0xFFFF_0000UL, 0x5555_0000UL, 0x5555_0000UL),
            ],
            AllowedLogicalCount: 32,
            PhysicalCoreCount: 16,
            IsHybrid: false,
            IsFallback: false);

        MsQuicExecutionConfig cfg = MsQuicExecutionConfig.CreateAdaptiveForTopology(in dualCcd);
        Assert.False(cfg.IsEmpty);
        Assert.True(cfg.UsedSeparateL3Domain);
        Assert.Equal(0, cfg.SelectedL3Index);
        Assert.Equal(QUIC_GLOBAL_EXECUTION_CONFIG_FLAGS.NONE, cfg.Flags);
        Assert.Equal(MsQuicExecutionConfig.DefaultPollingIdleTimeoutUs, cfg.PollingIdleTimeoutUs);
        Assert.Equal(new ushort[] { 2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30 }, cfg.Processors);
        Assert.DoesNotContain((ushort)0, cfg.Processors);
    }

    [Fact]
    public void CreateAdaptiveForTopology_DualL3_SingleL3AndAffinitizeOptIn()
    {
        var dualCcd = new MsQuicExecutionConfig.HostTopologySnapshot(
            [
                new MsQuicExecutionConfig.HostL3Domain(0, 0, 0x0000_FFFFUL, 0x0000_5555UL, 0x0000_5555UL),
                new MsQuicExecutionConfig.HostL3Domain(0, 0, 0xFFFF_0000UL, 0x5555_0000UL, 0x5555_0000UL),
            ],
            AllowedLogicalCount: 32,
            PhysicalCoreCount: 16,
            IsHybrid: false,
            IsFallback: false);

        MsQuicExecutionConfig cfg = MsQuicExecutionConfig.CreateAdaptiveForTopology(
            in dualCcd,
            pollingIdleTimeoutUs: 250,
            preferSeparateL3Domain: false,
            affinitize: true,
            highPriority: false,
            singleL3DomainOnly: true);

        Assert.False(cfg.UsedSeparateL3Domain);
        Assert.Equal(1, cfg.SelectedL3Index);
        Assert.Equal(QUIC_GLOBAL_EXECUTION_CONFIG_FLAGS.AFFINITIZE, cfg.Flags);
        Assert.Equal(250u, cfg.PollingIdleTimeoutUs);
        Assert.Equal(new ushort[] { 16, 18, 20, 22, 24, 26, 28, 30 }, cfg.Processors);

        MsQuicExecutionConfig splitOnly = MsQuicExecutionConfig.CreateAdaptiveForTopology(
            in dualCcd,
            preferSeparateL3Domain: true,
            singleL3DomainOnly: true);
        Assert.True(splitOnly.UsedSeparateL3Domain);
        Assert.Equal(0, splitOnly.SelectedL3Index);
        Assert.Equal(new ushort[] { 2, 4, 6, 8, 10, 12, 14 }, splitOnly.Processors);
    }

    [Fact]
    public void CreateAdaptiveForTopology_HybridSingleL3_SelectsPerformancePhysicalCoresExcludingCore0()
    {
        // 8 P-cores (bits 0,2,4,6,8,10,12,14) + 8 E-cores (bits 16..23) sharing one L3.
        var hybrid = new MsQuicExecutionConfig.HostTopologySnapshot(
            [new MsQuicExecutionConfig.HostL3Domain(0, 0, 0x00FF_FFFFUL, 0x00FF_5555UL, 0x0000_5555UL)],
            AllowedLogicalCount: 24,
            PhysicalCoreCount: 16,
            IsHybrid: true,
            IsFallback: false);

        MsQuicExecutionConfig cfg = MsQuicExecutionConfig.CreateAdaptiveForTopology(in hybrid, maxProcessors: 4);
        Assert.Equal(0, cfg.SelectedL3Index);
        Assert.False(cfg.UsedSeparateL3Domain);
        Assert.Equal(new ushort[] { 2, 4, 6, 8 }, cfg.Processors);
    }

    [Fact]
    public void TransportOptions_ExecutionConfig_ClonesIndependently()
    {
        var opts = new MsQuicTransportOptions
        {
            ExecutionConfig = new MsQuicExecutionConfig
            {
                Flags = QUIC_GLOBAL_EXECUTION_CONFIG_FLAGS.AFFINITIZE,
                PollingIdleTimeoutUs = 250,
                Processors = [2, 4, 6],
                SelectedL3Index = 0,
                UsedSeparateL3Domain = true,
            },
        };

        MsQuicTransportOptions clone = opts.Clone();
        Assert.NotNull(clone.ExecutionConfig);
        Assert.NotSame(opts.ExecutionConfig, clone.ExecutionConfig);
        Assert.Equal(opts.ExecutionConfig.Processors, clone.ExecutionConfig.Processors);
        opts.ExecutionConfig.Processors[0] = 99;
        Assert.Equal((ushort)2, clone.ExecutionConfig.Processors[0]);
    }

    [Fact]
    public void TryConfigureExecution_EmptyConfig_SucceedsAsNoOp()
    {
        MsQuicApi api = MsQuicApi.Instance;
        Assert.True(api.TryConfigureExecution(MsQuicExecutionConfig.Default, out int status));
        Assert.Equal(MsQuicStatus.QUIC_STATUS_SUCCESS, status);
    }

    [Fact]
    public async Task Connection_PartitionConstructor_OpensAndConnectsOverLoopback()
    {
        using var loopback = new Loopback();
        MsQuicConfiguration clientConfig = loopback.CreateClientConfiguration();
        var clientEvents = new ConnectionRecorder();
        using var client = new MsQuicConnection(loopback.Registration, partitionIndex: 0, clientEvents);
        MsQuicException.ThrowIfFailed(
            client.Start(clientConfig, loopback.EndPoint.Address.ToString(), (ushort)loopback.EndPoint.Port, QuicAddressFamily.INET),
            "ConnectionStart");

        (string alpn, _) = await clientEvents.ConnectedTcs.Within();
        Assert.Equal(Loopback.Alpn, alpn);
        MsQuicConnection server = await loopback.FirstAcceptedTcs.Within();
        Assert.NotNull(server);
        client.Close();
    }

    [Fact]
    public unsafe void SendDatagram_SingleAndMultiSegment_ValidateArgumentsConsistently()
    {
        using var scope = new Transport.MsQuicTransportHarness();
        var clientSink = new RecordingSink();
        var serverSink = new RecordingSink();
        var pair = scope.CreatePair(clientSink, serverSink);
        clientSink.Transport = pair.Client;
        serverSink.Transport = pair.Server;
        var client = (MsQuicTransport)pair.Client;
        Assert.True(clientSink.WaitFor(e => e.Kind == RecordedEventKind.Connected, TestTimeouts.Default));

        Assert.Throws<ArgumentOutOfRangeException>(() => client.SendDatagram(null, -1, 0, TransportSendFlags.None));
        Assert.Throws<ArgumentNullException>(() => client.SendDatagram(null, 1, 0, TransportSendFlags.None));
        Assert.Throws<ArgumentNullException>(() => client.SendDatagram(null, 2, 0, TransportSendFlags.None));
        Assert.Throws<ArgumentOutOfRangeException>(() => client.SendStream(TransportStreamId.None, null, -1, 0, TransportSendFlags.None));
        Assert.Throws<ArgumentNullException>(() => client.SendStream(TransportStreamId.None, null, 1, 0, TransportSendFlags.None));
    }
}
