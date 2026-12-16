#nullable enable
using System.Runtime.InteropServices;

// Vendor DLLs must be deployed with the application/library or installed in the system directory.
// Do not resolve native code from the process working directory or PATH.
[assembly: DefaultDllImportSearchPaths(DllImportSearchPath.ApplicationDirectory
    | DllImportSearchPath.AssemblyDirectory | DllImportSearchPath.System32)]
