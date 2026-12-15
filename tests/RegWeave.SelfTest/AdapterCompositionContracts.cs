using RegWeave.Core;
using RegWeave.Devices;
using RegWeave.Transports;

internal static class AdapterCompositionContracts
{
    public static void AreaFactories()
    {
        var bits = RegisterAreaDescriptor.Bits("Bits", 64);
        var words = RegisterAreaDescriptor.Words("Words", 32);
        var bytes = RegisterAreaDescriptor.Bytes("Bytes", 4096);
        bits.Validate(); words.Validate(); bytes.Validate();
        Check(bits.Addressing == RegisterAddressingMode.Bit && bits.NativeUnitBits == 1 && bits.SupportsNativeBitAccess);
        Check(words.Addressing == RegisterAddressingMode.Unit && words.NativeUnitBits == 16 && !words.SupportsNativeBitAccess);
        Check(bytes.NativeUnitBits == 8 && bytes.Consistency == RegisterConsistency.BestEffort
            && bytes.MaxReadUnits == 4096 && bytes.MaxWriteUnits == 4096);
        var configured = words with { Access = RegisterAccess.ReadOnly, MaxReadUnits = 960, MaxWriteUnits = 960, ByteOrder = ByteOrder.Big };
        var catalog = new RegisterAreaCatalog(); catalog.Register(configured);
        Check(catalog["Words"] == configured && words.Access == RegisterAccess.ReadWrite && words.ByteOrder == ByteOrder.Little);
        Reject<ArgumentOutOfRangeException>(() => catalog.Register(bytes with { MaxReadUnits = 0 }));
        Reject<ArgumentOutOfRangeException>(() => RegisterAreaDescriptor.Bytes("Invalid", 0).Validate());
    }

    public static void TypedDefinitions()
    {
        var catalog = new RegisterAreaCatalog();
        catalog.Register(RegisterAreaDescriptor.Bits("Inputs", 32) with { Access = RegisterAccess.ReadOnly });
        catalog.Register(RegisterAreaDescriptor.Words("Words", 32) with { ByteOrder = ByteOrder.Big, UnitOrder = UnitOrder.HighUnitFirst });
        catalog.Register(RegisterAreaDescriptor.Bytes("Bytes", 64));
        using var concrete = new ControllerDevice("Typed composition", catalog, new InMemoryRegisterTransport(catalog));
        RegWeave.Runtime.IControllerDevice device = concrete;
        var ready = device.Define<bool>("Ready", "Inputs", 31);
        Check(ready.Access == RegisterAccess.ReadOnly && ready.Binding.PhysicalUnitCount == 1);
        var measured = device.Define<float>("Measured", "Words", 2);
        Check(measured.Binding.ValueType == BuiltInValueTypes.Real32 && measured.Binding.PhysicalUnitCount == 2
            && measured.Binding.Layout.ByteOrder == ByteOrder.Big && measured.Binding.Layout.UnitOrder == UnitOrder.HighUnitFirst);
        var counter = device.Define<ulong>("Counter", "Words", 4);
        Check(counter.Binding.PhysicalUnitCount == 4);
        var small = device.Define<byte>("Low byte", "Words", 8);
        Check(small.Binding.PhysicalUnitCount == 1 && small.Binding.ValueByteOffset == 1);
        var bit = device.Define<ushort>("Flags", "Words", 9).Bit(5);
        Check(bit.Binding.BitIndex == 5 && bit.Binding.PhysicalUnitCount == 1);
        var position = device.Define<double>("Position", "Bytes", 0);
        Check(position.Binding.PhysicalUnitCount == 8);
        var frame = device.Define<byte[]>("Frame", "Bytes", 8, layout: new(8, 16));
        var text = device.Define<string>("Text", "Bytes", 24, layout: new(8, 16));
        Check(frame.Binding.PhysicalUnitCount == 16 && text.Binding.PhysicalUnitCount == 16);
        Check(BuiltInValueTypes.For<short>() == BuiltInValueTypes.Int16 && BuiltInValueTypes.For<DateTime>() == BuiltInValueTypes.DateTime);
        Reject<NotSupportedException>(() => BuiltInValueTypes.For<Guid>());
        Reject<ArgumentException>(() => device.Define<string>("Unbounded text", "Bytes", 0));
        Reject<ArgumentException>(() => device.Define<byte[]>("Unbounded frame", "Bytes", 0));
        Reject<ArgumentOutOfRangeException>(() => device.Define<float>("Overflow", "Words", 31));
        Reject<InvalidOperationException>(() => device.Define<bool>("Forbidden", "Inputs", 0, RegisterAccess.ReadWrite));
        Check(concrete.Runtime.ScanPlan.Monitors.Count == 0); // Definitions do not start I/O or subscribe scans.
        device.Input(measured);
        device.Seal();
        Check(concrete.Runtime.ScanPlan.Snapshot().Reads.Single().UnitCount == 2);
    }

    private static void Reject<T>(Action operation) where T : Exception
    {
        try { operation(); } catch (T) { return; }
        throw new Exception("Expected " + typeof(T).Name);
    }
    private static void Check(bool value) { if (!value) throw new Exception("Adapter composition contract failed."); }
}
