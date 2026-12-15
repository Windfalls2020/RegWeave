using System.Buffers.Binary;
using RegWeave.Core;
using RegWeave.Devices;
using RegWeave.Transports;

internal static class NodeAdapterContracts
{
    private readonly record struct Address(uint Group, uint Offset, string Symbol);
    private sealed class Adapter : NodeRegisterTransport<Address>
    {
        public int Reads, Writes;
        public bool Short, Expired;
        public readonly Dictionary<Address, byte[]> Values = new();
        public Adapter(IEnumerable<(RegisterAreaDescriptor Area, Address Node)> nodes) : base(nodes) { }
        public override IoResult Open() => IoResult.Ok();
        public override IoResult Close() => IoResult.Ok();
        public override IoResult Probe() => Expired ? IoResult.Timeout() : IoResult.Ok();
        public override IoResult Recover() => IoResult.Ok();
        public override void Dispose() { }
        protected override IoResult ReadNode(Address node, Span<byte> destination)
        {
            Reads++;
            if (Expired) return IoResult.Timeout("Source watchdog expired.");
            Values[node].AsSpan().CopyTo(destination);
            return IoResult.Ok(Short ? destination.Length - 1 : destination.Length);
        }
        protected override IoResult WriteNode(Address node, ReadOnlySpan<byte> source)
        { Writes++; Values[node] = source.ToArray(); return IoResult.Ok(source.Length); }
    }
    private static void Check(bool ok) { if (!ok) throw new Exception("Node adapter contract failed."); }
    private static void Reject(Action action) { try { action(); } catch (ArgumentException) { return; } throw new Exception("Invalid node configuration accepted."); }
    public static void Run()
    {
        var a = new Address(1, 0, "Example.Speed"); var b = new Address(2, 0, "Example.Status");
        var area = RegisterAreaDescriptor.ForNode("Speed", 4);
        var status = area with { Id = "Status", Access = RegisterAccess.ReadOnly };
        Reject(() => new Adapter(new[] { (area, a), (status, a) }));
        Reject(() => new Adapter(new[] { (area, a), (area, b) }));
        Reject(() => new Adapter(new[] { (area with { MaxReadUnits = 2 }, a) }));
        Reject(() => new Adapter(Array.Empty<(RegisterAreaDescriptor, Address)>()));
        using var adapter = new Adapter(new[] { (area, a), (status, b) });
        adapter.Values[a] = new byte[4]; adapter.Values[b] = new byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(adapter.Values[a], 1234);
        var bytes = new byte[4];
        Check(adapter.Read(new("Speed", 0, 4), bytes).IsSuccess && BinaryPrimitives.ReadInt32LittleEndian(bytes) == 1234);
        Check(adapter.Read(new("Speed", 1, 3), bytes).Status == IoStatus.InvalidAddress);
        Check(adapter.Read(new("Missing", 0, 4), bytes).Status == IoStatus.InvalidAddress);
        Check(adapter.Read(new("Speed", 0, 4), new byte[3]).Status == IoStatus.InvalidAddress && adapter.Reads == 1);
        Check(adapter.Write(new("Status", 0, 4), bytes).Status == IoStatus.AccessDenied && adapter.Writes == 0);
        Check(adapter.ReadBits(new("Speed", 0, 1), bytes).Status == IoStatus.Unsupported);
        adapter.Short = true; Check(adapter.Read(new("Speed", 0, 4), bytes).Status == IoStatus.ProtocolError);
        adapter.Short = false; adapter.Expired = true; Check(adapter.Read(new("Speed", 0, 4), bytes).Status == IoStatus.Timeout);
        adapter.Expired = false;
        using var device = new ControllerDevice("Synthetic symbolic controller", adapter.Areas, adapter);
        var binding = device.Bind("Speed", 0, BuiltInValueTypes.Int32);
        var input = device.Input(new RegisterDefinition<int>("Speed", binding, RegisterAccess.ReadOnly));
        device.Start();
        Check(SpinWait.SpinUntil(() => input.TryRead(out var sample) && sample.IsGood && sample.Value == 1234, TimeSpan.FromSeconds(3)));
        device.Stop();
        var command = new byte[4]; BinaryPrimitives.WriteInt32LittleEndian(command, -9);
        Check(adapter.Write(new("Speed", 0, 4), command).IsSuccess && adapter.Writes == 1);
        Check(BinaryPrimitives.ReadInt32LittleEndian(adapter.Values[a]) == -9);
    }
}
