using System.Reflection;
using RegWeave.Core;
using RegWeave.Devices;
using RegWeave.Runtime;
using RegWeave.Transports;

internal static class CommercialApiRegressions
{
    public static void TypedDirectReadsAndRevisionReceipts() => CheckTypedAccessAsync().GetAwaiter().GetResult();

    public static void TypedBindingSupportsWriteOnlyAreas() => CheckWriteOnlyAreaAsync().GetAwaiter().GetResult();

    private static async Task CheckWriteOnlyAreaAsync()
    {
        var catalog = new RegisterAreaCatalog();
        catalog.Register(RegisterAreaDescriptor.Words("Setpoints", 16) with { Access = RegisterAccess.WriteOnly });
        await using var device = new ControllerDevice("Write-only endpoint fixture", catalog, new InMemoryRegisterTransport(catalog));
        var definition = device.Define<float>("Demand", "Setpoints", 4, layout: new(16, 2));

        Check(definition.Access == RegisterAccess.WriteOnly, "Definition did not keep the area's access.");
        bool rejected = false;
        try { device.Input(definition); }
        catch (InvalidOperationException) { rejected = true; }
        Check(rejected, "A write-only area admitted a cyclic read.");
        var output = device.Output(definition, OutputDeliveryPolicy.Command);
        Check(output.Observed is null, "A write-only output exposed a readback signal.");

        await device.StartAsync();
        await device.WaitForReadyAsync().WaitAsync(TimeSpan.FromSeconds(3));
        var write = await output.CommitStagedAsync(output.Stage(72.5f));
        Check(write.Result.Outcome == RegisterCommitOutcome.TransportSucceeded,
            "A full-width typed write could not reach the write-only area.");
        rejected = false;
        try { await device.ReadAsync(definition); }
        catch (InvalidOperationException) { rejected = true; }
        Check(rejected, "A write-only area admitted a direct read.");
    }

    private static async Task CheckTypedAccessAsync()
    {
        var catalog = new RegisterAreaCatalog();
        catalog.Register(RegisterAreaDescriptor.Words("Words", 128));
        catalog.Register(RegisterAreaDescriptor.Bytes("Bytes", 64));
        catalog.Register(RegisterAreaDescriptor.Words("Reports", 128));
        var peer = new InMemoryRegisterTransport(catalog);
        await using var device = new ControllerDevice("Typed process data fixture", catalog, peer);
        var lotSequence = device.Define<short>("LotSequenceNumber", "Words", 0x38);
        var command = device.Output(lotSequence, OutputDeliveryPolicy.Command);
        var request = device.Output(device.Define<byte>("CommandFlags", "Bytes", 20).Bit(0), OutputDeliveryPolicy.HeldState);
        var report = device.OutputBlock(device.Define<byte[]>("Report", "Reports", 0x38, layout: new(16, 2)));
        var lotField = report.CreateField(device.Define<short>("ReportLot", "Reports", 0x38));
        var slotField = report.CreateField(device.Define<short>("ReportSlot", "Reports", 0x39));
        var text = device.Define<string>("ProductID", "Bytes", 0, RegisterAccess.ReadOnly, new(8, 8));
        var writeOnly = device.Define<short>("WriteOnly", "Words", 0, RegisterAccess.WriteOnly);

        var first = command.Stage(123);
        var current = command.Stage(456);
        bool superseded = false;
        try { await command.CommitStagedAsync(first); }
        catch (InvalidOperationException) { superseded = true; }
        Check(superseded, "A superseded revision was submitted as the current write.");
        bool unreadable = false;
        try { await device.ReadAsync(writeOnly); }
        catch (InvalidOperationException) { unreadable = true; }
        Check(unreadable, "A write-only definition could be read.");
        var offline = await device.ReadAsync(lotSequence);
        Check(offline.Result.IsFinal && !offline.Result.HasValue, "An offline read manufactured a value.");

        await device.StartAsync();
        await device.WaitForReadyAsync().WaitAsync(TimeSpan.FromSeconds(3));
        var written = await command.CommitStagedAsync(current);
        Check(written.Result.Outcome == RegisterCommitOutcome.TransportSucceeded &&
            command.TryGetTransfer(current, out var transfer) && transfer.Outcome == OutputTransferOutcome.TransportSucceeded,
            "The exact revision did not retain its transport result.");
        var words = new byte[2];
        Check(peer.Read(new("Words", 0x38, 1), words).IsSuccess && words.AsSpan().SequenceEqual(new byte[] { 0xC8, 0x01 }),
            "The typed word did not retain its declared offset and wire bytes.");
        var direct = (await device.ReadAsync(lotSequence)).Result;
        Check(direct.IsFinal && direct.Quality == SignalQuality.Good && direct.HasValue && direct.Value == 456 &&
            direct.SignalId == lotSequence.Id && device.Runtime.ScanPlan.Monitors.Count == 0,
            "Definition-level read lost typed status or enrolled a cyclic monitor.");

        Check(peer.Write(new("Bytes", 0, 8), "PANEL01 "u8).IsSuccess, "Could not publish fixture text.");
        var validText = (await device.ReadAsync(text)).Result;
        Check(validText.HasValue && validText.Value == "PANEL01", "Space-padded text decoded incorrectly.");
        Check(peer.Write(new("Bytes", 0, 8), new byte[] { 255, 0, 0, 0, 0, 0, 0, 0 }).IsSuccess, "Could not publish malformed text.");
        var malformed = (await device.ReadAsync(text)).Result;
        Check(malformed.Result.IsSuccess && !malformed.HasValue && malformed.Quality == SignalQuality.InvalidData && device.IsConnected,
            "Invalid text was classified as a connection failure.");

        var payload = report.CreatePayload();
        lotField.Write(payload, 456);
        slotField.Write(payload, 21);
        report.Stage(payload);
        var block = await report.CommitAsync();
        var wire = new byte[4];
        Check(block.Outcome == RegisterCommitOutcome.TransportSucceeded && block.ConfirmedUnits == 2
            && peer.Read(new("Reports", 0x38, 2), wire).IsSuccess && wire.AsSpan().SequenceEqual(new byte[] { 0xC8, 0x01, 21, 0 }),
            "A typed two-field report did not preserve its contiguous word layout.");

        var next = request.Stage(true);
        Check(SpinWait.SpinUntil(() => request.TryGetTransfer(next, out var outcome) &&
            outcome.Outcome == OutputTransferOutcome.TransportSucceeded, 3000), "Held-state trigger outcome was unavailable.");
    }

    public static void QualificationProfilesRequireExplicitFiniteLimits()
    {
        const string valid = """
            {"DurationSeconds":12,"WarmupSeconds":2,"ItemsPerEndpoint":32,"CycleMilliseconds":5,
             "PublicationMilliseconds":10,"SlowObserverMilliseconds":40,"OutageEveryMilliseconds":3000,
             "OutageMilliseconds":100,"WriteDelayMilliseconds":2,"Acceptance":{
             "CaptureP99Microseconds":32768,"DispatchP99Milliseconds":250,"AcquisitionAgeP99Milliseconds":250,
             "RecoveryMilliseconds":2000,"CleanupMilliseconds":2000,"ManagedGrowthMiB":128,
             "PrivateGrowthMiB":128,"AllocatedMiBPerSecond":16,"MinimumCyclesPerSecond":10,"MinimumQualifiedFraction":0.95,
             "CpuPercentOfOneCore":200,"AcquisitionGapP99Milliseconds":1000}}
            """;
        string path = Path.Combine(Path.GetTempPath(), "regweave-profile-" + Guid.NewGuid().ToString("N") + ".json");
        try
        {
            File.WriteAllText(path, valid);
            var legacy = SoakQualification.ReadProfile(path);
            Check(legacy.ItemsPerEndpoint == 32 && legacy.Acceptance.CommandDispatchP99Milliseconds is null &&
                legacy.Acceptance.CommandProviderP99Milliseconds is null, "Explicit prior profile was rejected.");
            File.WriteAllText(path, valid.Replace("\"Acceptance\":{",
                "\"Acceptance\":{\"CommandDispatchP99Milliseconds\":200,\"CommandProviderP99Milliseconds\":50,"));
            var timed = SoakQualification.ReadProfile(path).Acceptance;
            Check(timed.CommandDispatchP99Milliseconds == 200 && timed.CommandProviderP99Milliseconds == 50,
                "Command timing limits were not retained independently.");
            foreach (string invalid in new[] {
                valid.Replace("\"CycleMilliseconds\":5,", ""),
                valid.Replace("\"DurationSeconds\":12", "\"DurationSeconds\":1"),
                valid.Replace("\"ItemsPerEndpoint\":32", "\"ItemsPerEndpoint\":10000000"),
                valid.Replace("\"Acceptance\":{", "\"Acceptance\":{\"Typo\":42,"),
                valid.Replace("\"CaptureP99Microseconds\":32768", "\"CaptureP99Microseconds\":0"),
                valid.Replace("\"Acceptance\":{", "\"Acceptance\":{\"CommandDispatchP99Milliseconds\":-1,"),
                valid.Replace("\"Acceptance\":{", "\"Acceptance\":{\"CommandProviderP99Milliseconds\":1e999,"),
                valid.Replace("\"MinimumQualifiedFraction\":0.95", "\"MinimumQualifiedFraction\":1.1"),
                valid.Replace("\"AllocatedMiBPerSecond\":16", "\"AllocatedMiBPerSecond\":1e999") })
            {
                File.WriteAllText(path, invalid);
                bool rejected = false;
                try { SoakQualification.ReadProfile(path); }
                catch (Exception error) when (error is InvalidDataException or System.Text.Json.JsonException) { rejected = true; }
                Check(rejected, "Incomplete, misspelled, unbounded or non-finite qualification profile was accepted.");
            }
        }
        finally { File.Delete(path); }
    }

    public static void ProviderNeutralBoundary()
    {
        var assembly = typeof(ControllerDevice).Assembly;
        Check(assembly.GetCustomAttribute<System.Runtime.Versioning.TargetFrameworkAttribute>()?.FrameworkName == ".NETCoreApp,Version=v8.0", "Core must target portable .NET 8.");
        Check(!assembly.GetReferencedAssemblies().Any(a => a.Name!.StartsWith("NModbus", StringComparison.Ordinal) || a.Name == "System.IO.Ports"), "Core includes a hardware driver dependency.");
        Check(!assembly.GetTypes().SelectMany(t => t.GetMethods(BindingFlags.Static | BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic)).Any(m => m.GetCustomAttribute<System.Runtime.InteropServices.DllImportAttribute>() != null), "Core contains native driver imports.");
        Check(!assembly.GetExportedTypes().Any(t => t.Name.Contains("Melsec", StringComparison.Ordinal) || t.Name.Contains("PowerPmac", StringComparison.Ordinal) || t.Name.Contains("Modbus", StringComparison.Ordinal)), "Core exposes application provider types.");
    }
    public static void CatalogComposition()
    {
        var catalog = new RegisterAreaCatalog();
        var area = new RegisterAreaDescriptor("W", RegisterAddressingMode.Unit, 16, 32);
        catalog.Register(area);
        catalog.Register(area with { });
        bool rejected = false;
        try { catalog.Register(area with { NativeUnitBits = 32 }); } catch (ArgumentException) { rejected = true; }
        Check(rejected && catalog["W"] == area, "Conflicting area registration replaced an existing definition.");
        rejected = false;
        try { catalog.RegisterRange(new[] { area with { Id = "Other" }, area with { NativeUnitBits = 32 } }); } catch (ArgumentException) { rejected = true; }
        Check(rejected && !catalog.TryGet("Other", out _), "Invalid area batch left partial registration behind.");
        catalog.Freeze();
        rejected = false;
        try { catalog.RegisterRange(Array.Empty<RegisterAreaDescriptor>()); } catch (InvalidOperationException) { rejected = true; }
        Check(rejected, "Frozen catalog still accepted registration.");
    }
    public static void SourceIndependentMap()
    {
        var definition = new RegisterDefinition<ushort>("Value",
            new(new("W", 0), BuiltInValueTypes.UInt16, new(16, 1)), RegisterAccess.ReadOnly);
        var catalog = new RegisterDefinitionCatalog(new[] { definition });
        var map = RegWeave.Configuration.RegisterMapDocument.Create(catalog,
            new Dictionary<string, RegWeave.Configuration.RegisterRecordLayout>());
        Check(map.SourceHash == "" && map.Station == 0, "Programmatic map required workbook provenance.");
        const string xml = "<RegisterMap Version='1'><Definition Id='Value' Area='W' Unit='0' Units='1' UnitBits='16' Type='UINT16' Access='ReadOnly' Group='Default' Description='Value' BitOffset='-1' BitCount='0'/></RegisterMap>";
        using var stream = new MemoryStream(System.Text.Encoding.UTF8.GetBytes(xml));
        var loaded = RegWeave.Configuration.RegisterMapDocument.Load(stream);
        Check(loaded.SourceHash == "" && loaded.Station == 0, "XML map required workbook provenance.");
    }

    public static void XmlMapBuiltInTypeCoverage()
    {
        var cases = new (string Name, Type Clr, int Bits, int Units)[] {
            ("BIT",typeof(bool),1,1), ("INT8",typeof(sbyte),8,1), ("UINT8",typeof(byte),8,1),
            ("INT16",typeof(short),16,1), ("UINT16",typeof(ushort),16,1), ("INT32",typeof(int),16,2),
            ("UINT32",typeof(uint),16,2), ("INT64",typeof(long),16,4), ("UINT64",typeof(ulong),16,4),
            ("REAL32",typeof(float),16,2), ("REAL64",typeof(double),16,4), ("DATETIME",typeof(DateTime),16,6),
            ("ASCII",typeof(string),8,16), ("BINARY",typeof(byte[]),8,16) };
        foreach (var item in cases)
        {
            string xml = $"<RegisterMap Version='1'><Definition Id='Point' Area='Area' Unit='0' Units='{item.Units}' UnitBits='{item.Bits}' Type='{item.Name}' Access='ReadOnly' Group='G' Description='Point' BitOffset='-1' BitCount='0'/></RegisterMap>";
            using var stream = new MemoryStream(System.Text.Encoding.UTF8.GetBytes(xml));
            var loaded = RegWeave.Configuration.RegisterMapDocument.Load(stream);
            Check(loaded.Catalog.Get("Point").ClrType == item.Clr, "XML type cannot represent a built-in definition: " + item.Name);
        }
    }

    public static void XmlMapSourceDiagnostics()
    {
        foreach (var (type, bits, units, access) in new[] { ("REAL64",16,1,"ReadOnly"),
            ("UINT16",16,1,"Operator"), ("UINT16",16,0,"ReadOnly"), ("Bogus",16,1,"ReadOnly") })
        {
            string xml = $"<RegisterMap Version='1'>\n\n<Definition Id='Pump.Speed' Area='W' Unit='0' Units='{units}' UnitBits='{bits}' Type='{type}' Access='{access}' Group='G' Description='Speed' BitOffset='-1' BitCount='0'/>\n</RegisterMap>";
            using var stream = new MemoryStream(System.Text.Encoding.UTF8.GetBytes(xml));
            try { RegWeave.Configuration.RegisterMapDocument.Load(stream); throw new Exception("Invalid XML declaration accepted."); }
            catch (InvalidDataException error)
            {
                Check(error.Message.Contains("Pump.Speed") && error.Message.Contains("line 3") && error.InnerException is not null,
                    "Schema diagnostics lost declaration identity/source location: " + error.Message);
            }
        }
        const string aliases = "<RegisterMap Version='1'>\n<Alias Name='BadAlias' Definition='Absent'/>\n<Definition Id='Valid' Area='W' Unit='0' Units='1' UnitBits='16' Type='UINT16' Access='ReadOnly' Group='G' Description='Valid' BitOffset='-1' BitCount='0'/>\n</RegisterMap>";
        using var input = new MemoryStream(System.Text.Encoding.UTF8.GetBytes(aliases));
        try { RegWeave.Configuration.RegisterMapDocument.Load(input); throw new Exception("Invalid alias accepted."); }
        catch (InvalidDataException error)
        { Check(error.Message.Contains("'RegisterMap', line 1") && error.Message.Contains("BadAlias"), "Cross-entry error blamed an unrelated valid field."); }
    }

    public static string PublicApi()
    {
        const BindingFlags flags = BindingFlags.Public | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly;
        return string.Join("\n", typeof(ControllerDevice).Assembly.GetExportedTypes().OrderBy(t => t.FullName, StringComparer.Ordinal)
            .SelectMany(type => new[] { "TYPE " + type.FullName + " : " + type.BaseType }
                .Concat(type.GetMembers(flags).Where(m => m is not MethodInfo method || !method.IsSpecialName)
                    .Select(member => "  " + member.MemberType + " " + member
                        + (member is FieldInfo { IsLiteral: true } field ? " = " + field.GetRawConstantValue() : ""))
                    .OrderBy(s => s, StringComparer.Ordinal)))) + "\n";
    }
    public static void ApiBaseline() => Check(File.ReadAllText(Path.Combine(AppContext.BaseDirectory,"PublicApi.txt")).Replace("\r\n","\n") == PublicApi(), "Public API changed without baseline review.");
    public static void BatchedComposition()
    {
        var catalog = new RegisterAreaCatalog();
        catalog.Register(new("W", RegisterAddressingMode.Unit, 16, 4096));
        using var concrete = new ControllerDevice("Batch", catalog, new InMemoryRegisterTransport(catalog));
        IControllerDevice device = concrete;
        var watch = System.Diagnostics.Stopwatch.StartNew();
        for (int i = 0; i < 1000; i++)
        {
            var definition = new RegisterDefinition<ushort>("Signal_"+i, new(new("W",i), BuiltInValueTypes.UInt16, new(16,1)),RegisterAccess.ReadOnly);
            var first = device.Input(definition,TimeSpan.FromMilliseconds(10),TimeSpan.FromSeconds(1));
            var alias = device.Input(new RegisterDefinition<ushort>("Alias_"+i, definition.Binding, RegisterAccess.ReadOnly),TimeSpan.FromMilliseconds(10),TimeSpan.FromSeconds(1));
            Check(ReferenceEquals(first, alias), "Physical aliases created duplicate input owners.");
        }
        Check(device.Runtime.ScanPlan.Monitors.Count == 0, "Inputs individually recompiled the scan plan before Seal.");
        device.Seal();
        Check(ReferenceEquals(device.Runtime.ScanPlan.Monitors, device.Runtime.ScanPlan.Monitors), "Unchanged monitor inspection allocates a fresh snapshot.");
        Check(device.Runtime.ScanPlan.Snapshot().Version == 1 && device.Runtime.ScanPlan.Monitors.Count == 1000, "Composition was not published in one batch.");
        Console.WriteLine($"METRIC: 1000 typed observations/aliases composed and sealed in {watch.Elapsed.TotalMilliseconds:F2} ms; host measurement only.");
    }
    public static void AsyncStopOwnership() => StopOwnershipAsync().GetAwaiter().GetResult();
    private static async Task StopOwnershipAsync()
    {
        var catalog = new RegisterAreaCatalog(); catalog.Register(new("W",RegisterAddressingMode.Unit,8,32));
        var provider = new Provider { Block = true };
        var device = new ControllerDevice("Blocked",catalog,provider,TimeSpan.FromMilliseconds(1),new ControllerRuntimeOptions { ShutdownTimeout=TimeSpan.FromMilliseconds(80) });
        device.Input(new RegisterDefinition<byte>("Input",new(new("W",0),BuiltInValueTypes.UInt8,new(8,1)),RegisterAccess.ReadOnly));
        await device.StartAsync();
        Check(provider.Entered.Wait(TimeSpan.FromSeconds(3)), "Provider never entered its read.");
        bool timedOut=false;
        try { await device.StopAsync(); } catch(OperationCanceledException) {timedOut=true;}
        Check(timedOut && provider.Closed==0 && provider.Disposed==0, "Caller timeout revoked active native ownership.");
        provider.Release.Set(); await device.StopAsync(); await device.DisposeAsync();
        Check(provider.Disposed==1, "Asynchronous cleanup did not release the provider exactly once.");
    }
    public static void AsyncDisposalRetry() => DisposalRetryAsync().GetAwaiter().GetResult();
    private static async Task DisposalRetryAsync()
    {
        var catalog=new RegisterAreaCatalog();catalog.Register(new("W",RegisterAddressingMode.Unit,8,1));
        var provider=new Provider {FailDispose=true};
        var device=new ControllerDevice("Retry",catalog,provider);
        bool failed=false;
        try{await device.DisposeAsync();}catch(TransportCleanupException){failed=true;}
        Check(failed,"Provider cleanup failure was hidden.");
        provider.FailDispose=false; await device.DisposeAsync();
        Check(provider.Disposed==2 && device.Runtime.IsDisposed,"Failed asynchronous cleanup could not be retried.");
    }
    private static void Check(bool value,string message){if(!value)throw new Exception(message);}
    private sealed class Provider : IRegisterTransport
    {
        public bool Block,FailDispose;
        public int Closed,Disposed;
        public ManualResetEventSlim Entered=new(),Release=new();
        public RegisterTransportCapabilities Capabilities {get;}=new();
        public IoResult Open()=>IoResult.Ok();
        public IoResult Close(){Interlocked.Increment(ref Closed);return IoResult.Ok();}
        public IoResult Probe()=>IoResult.Ok();
        public IoResult Recover()=>IoResult.Ok();
        public IoResult Read(RegisterRange range,Span<byte> bytes){Entered.Set();if(Block)Release.Wait();bytes.Clear();return IoResult.Ok(range.UnitCount);}
        public IoResult Write(RegisterRange range,ReadOnlySpan<byte> bytes)=>IoResult.Ok(range.UnitCount);
        public IoResult ReadBits(RegisterBitRange range,Span<byte> bytes)=>IoResult.Failed("Not supported");
        public IoResult WriteBits(RegisterBitRange range,ReadOnlySpan<byte> bytes)=>IoResult.Failed("Not supported");
        public void Dispose(){Interlocked.Increment(ref Disposed);if(FailDispose)throw new IOException("Injected disposal failure");}
    }
}
