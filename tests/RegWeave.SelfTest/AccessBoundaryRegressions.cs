using RegWeave.Core;
using RegWeave.Runtime;

internal static class AccessBoundaryRegressions
{
    public static void RawUnitAccess()
    {
        var catalog = CreateCatalog();
        using var transport = new CountingTransport();
        using var runtime = new ControllerRuntime(catalog, transport);
        Denied(() => runtime.WriteRaw(new("RO", 0, 1), new byte[] { 1, 0 }, stageOnly: true), "read-only");
        Denied(() => runtime.WriteRaw(new("RO", 0, 1), new byte[] { 1, 0 }), "read-only");
        Denied(() => runtime.ReadRaw(new("WO", 0, 1)), "write-only");
        Require(!runtime.Store.HasDirtyUnits("RO", 0, 1), "Rejected raw write changed desired state.");
        Require(transport.Calls == 0, "Denied raw operation reached transport.");
        runtime.WriteRaw(new("WO", 0, 1), new byte[] { 1, 0 }, stageOnly: true);
        Require(runtime.Store.HasDirtyUnits("WO", 0, 1), "Valid write-only staging was rejected.");
    }

    public static void RawBitAccess()
    {
        var catalog = CreateCatalog();
        using var transport = new CountingTransport();
        using var runtime = new ControllerRuntime(catalog, transport);
        Denied(() => runtime.WriteRawBits(new("RB", 0, 1), new byte[] { 1 }, stageOnly: true), "read-only");
        Denied(() => runtime.WriteRawBits(new("RB", 0, 1), new byte[] { 1 }), "read-only");
        Denied(() => runtime.ReadRawBits(new("WB", 0, 1)), "write-only");
        Require(!runtime.Store.HasDirtyBits("RB", 0, 1), "Denied bit operation dirtied cache.");
        Require(transport.Calls == 0, "Denied bit operation reached transport.");
        runtime.WriteRawBits(new("WB", 0, 1), new byte[] { 1 }, stageOnly: true);
        Require(runtime.Store.HasDirtyBits("WB", 0, 1), "Valid write-only bit staging failed.");
    }

    public static void ShadowStagingAccess()
    {
        var store = new RegisterShadowStore(CreateCatalog());
        var scalar = new RegisterBinding(new("RO", 0), BuiltInValueTypes.Int16, new(16, 1));
        var bit = new RegisterBinding(new("RO", 0), BuiltInValueTypes.Bit, new(16, 1), 0);
        Denied(() => store.StageUnits("RO", 0, new byte[] { 1, 0 }), "read-only");
        Denied(() => store.StageBinding(scalar, new byte[] { 1, 0 }), "read-only");
        Denied(() => store.StageWordBit(new("RO", 0), 0, true), "read-only");
        Denied(() => store.StageBoundBit(bit, true), "read-only");
        Denied(() => store.StageBits("RB", 0, 1, new byte[] { 1 }), "read-only");
        Require(!store.HasDirtyUnits("RO", 0, 1) && !store.HasDirtyBits("RB", 0, 1),
            "Rejected shadow staging changed pending state.");
    }

    public static void DisposedOperations()
    {
        var catalog = CreateCatalog();
        using var transport = new CountingTransport();
        var runtime = new ControllerRuntime(catalog, transport);
        var scalar = new RegisterBinding(new("RW", 0), BuiltInValueTypes.Int16, new(16, 1));
        var bit = new RegisterBinding(new("RW", 0), BuiltInValueTypes.Bit, new(16, 1), 0);
        runtime.Dispose();
        ExpectDisposed(() => runtime.Write(scalar, (short)1));
        ExpectDisposed(() => runtime.WriteBit(bit, true));
        ExpectDisposed(() => runtime.WriteRaw(new("RW", 0, 1), new byte[] { 1, 0 }, stageOnly: true));
        ExpectDisposed(() => runtime.WriteRawBits(new("WB", 0, 1), new byte[] { 1 }, stageOnly: true));
        ExpectDisposed(() => runtime.Read<short>(scalar));
        ExpectDisposed(() => runtime.ReadBit(bit));
        ExpectDisposed(() => runtime.ReadRaw(new("RW", 0, 1)));
        ExpectDisposed(() => runtime.ReadRawBits(new("WB", 0, 1)));
        ExpectDisposed(() => runtime.AddMonitor(new(scalar, MonitorMode.CyclicRead, TimeSpan.FromMilliseconds(10))));
        ExpectDisposed(() => runtime.AddMonitors(Array.Empty<RegisterMonitor>()));
        Require(!runtime.Store.HasDirtyUnits("RW", 0, 1), "Disposed operation changed staged state.");
    }

    private static RegisterAreaCatalog CreateCatalog()
    {
        var catalog = new RegisterAreaCatalog();
        catalog.Register(new("RO", RegisterAddressingMode.Unit, 16, 16, RegisterAccess.ReadOnly));
        catalog.Register(new("WO", RegisterAddressingMode.Unit, 16, 16, RegisterAccess.WriteOnly));
        catalog.Register(new("RW", RegisterAddressingMode.Unit, 16, 16));
        catalog.Register(new("RB", RegisterAddressingMode.Bit, 1, 16, RegisterAccess.ReadOnly));
        catalog.Register(new("WB", RegisterAddressingMode.Bit, 1, 16, RegisterAccess.WriteOnly));
        return catalog;
    }
    private static void Denied(Action action, string reason)
    {
        try { action(); }
        catch (InvalidOperationException ex) when (ex.Message.Contains(reason, StringComparison.Ordinal)) { return; }
        throw new InvalidOperationException($"Expected access denial: {reason}.");
    }
    private static void ExpectDisposed(Action action)
    {
        try { action(); }
        catch (ObjectDisposedException) { return; }
        throw new InvalidOperationException("Disposed operation was accepted.");
    }
    private static void Require(bool condition, string message)
    {
        if (!condition) throw new InvalidOperationException(message);
    }
    private sealed class CountingTransport : IRegisterTransport
    {
        public int Calls { get; private set; }
        public RegisterTransportCapabilities Capabilities { get; } = new(true, true, true, true);
        private IoResult Unexpected() { Calls++; return IoResult.Offline(); }
        public IoResult Open() => Unexpected();
        public IoResult Close() => IoResult.Ok();
        public IoResult Probe() => Unexpected();
        public IoResult Recover() => Unexpected();
        public IoResult Read(RegisterRange range, Span<byte> destination) => Unexpected();
        public IoResult Write(RegisterRange range, ReadOnlySpan<byte> source) => Unexpected();
        public IoResult ReadBits(RegisterBitRange range, Span<byte> destination) => Unexpected();
        public IoResult WriteBits(RegisterBitRange range, ReadOnlySpan<byte> source) => Unexpected();
        public void Dispose() { }
    }
}
