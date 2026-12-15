using System.Reflection;

if (args is ["--write-environment", var environmentPath])
{
    var assembly = typeof(RegWeave.Devices.ControllerDevice).Assembly;
    File.WriteAllText(environmentPath, System.Text.Json.JsonSerializer.Serialize(new {
        Runtime = Environment.Version.ToString(),
        Framework = System.Runtime.InteropServices.RuntimeInformation.FrameworkDescription,
        OS = System.Runtime.InteropServices.RuntimeInformation.OSDescription,
        Architecture = System.Runtime.InteropServices.RuntimeInformation.ProcessArchitecture.ToString(),
        Environment.ProcessorCount, Assembly = assembly.Location,
        Sha256 = Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(File.ReadAllBytes(assembly.Location)))
    }, new System.Text.Json.JsonSerializerOptions { WriteIndented = true }));
    return;
}
if (args is ["--soak", var profile, var directory])
{
    Environment.ExitCode = SoakQualification.Run(profile, directory);
    return;
}
if (args is ["--measure-groups"])
{
    NativeAcquisitionContracts.MeasureGroupedNativeScale();
    return;
}
if (args is ["--measure-native"])
{
    NodeSessionContracts.MeasureNativeScale();
    return;
}
if (args is ["--write-api", var path])
{
    File.WriteAllText(path, CommercialApiRegressions.PublicApi());
    return;
}
bool nativeOnly = args is ["--native-lifecycle"];
bool acquisitionOnly = args is ["--native-acquisition"];
string? selectedGroup = args is ["--group", var name] ? name : null;
if (args.Length > 0 && !nativeOnly && !acquisitionOnly && selectedGroup is null) throw new ArgumentException("Use --soak <profile.json> <new-report-directory>, --write-api <path>, --measure-native, --measure-groups, --native-lifecycle, --native-acquisition, --group <type>, or run core regressions without arguments.");

var methods = Assembly.GetExecutingAssembly().GetTypes()
    .Where(type => type.DeclaringType is null && type.IsAbstract && type.IsSealed
        && (!nativeOnly || type.Name == nameof(NativeLifecycleContracts))
        && (!acquisitionOnly || type.Name == nameof(NativeAcquisitionContracts))
        && (selectedGroup is null || type.Name == selectedGroup)
        && (type.Name.EndsWith("Contracts", StringComparison.Ordinal) || type.Name.EndsWith("Regressions", StringComparison.Ordinal)))
    .SelectMany(type => type.GetMethods(BindingFlags.Public | BindingFlags.Static | BindingFlags.DeclaredOnly))
    .Where(method => method.ReturnType == typeof(void) && method.GetParameters().Length == 0
        && !method.Name.StartsWith("Measure", StringComparison.Ordinal))
    .OrderBy(method => method.DeclaringType!.Name, StringComparer.Ordinal)
    .ThenBy(method => method.Name, StringComparer.Ordinal)
    .ToArray();
if (methods.Length == 0) throw new ArgumentException("No matching contract groups.");

foreach (var method in methods)
{
    try { method.Invoke(null, null); }
    catch (TargetInvocationException error)
    {
        Console.Error.WriteLine($"FAIL {method.DeclaringType!.Name}.{method.Name}");
        System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(error.InnerException ?? error).Throw();
    }
    Console.WriteLine($"PASS {method.DeclaringType!.Name}.{method.Name}");
}
Console.WriteLine($"Core self-test passed: {methods.Length} groups; independent of application adapter sources.");
