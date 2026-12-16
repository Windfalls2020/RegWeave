# RegWeave samples

Run these from the repository root with the .NET 10 SDK selected by [global.json](../global.json). Each project is independent and uses simulated data when run as shown.

| Start here | What it demonstrates |
| --- | --- |
| [Quickstart](Quickstart) | Qualified cached reads, a cyclic task's input capture, UI-style observation, a guarded write with a receipt, direct readback, and a typed node batch |
| [MELSEC / CC-Link](Adapters/Melsec) | Native address areas, a contiguous typed report, explicit command delivery, and direct readback |
| [Power PMAC](Adapters/PowerPmac) | Typed user-memory bindings and conversion from element index to byte offset |
| [Modbus TCP and RTU](Adapters/Modbus) | Zero-based addressing, a two-word Float32, and a single transport owner for multiple serial units |
| [Shared memory](Adapters/SharedMemory) | A byte-addressed process image and typed values, with an optional heartbeat and cooperative synchronization in the adapter |

The examples include adapter source. For physical I/O, configure addresses, access, timeouts, and recovery for the actual device. MELSEC and Power PMAC require separately installed vendor libraries. Only the Modbus sample references NModbus and NModbus.Serial. These dependencies are outside the RegWeave runtime.

## Run against the published package

By default, the projects reference the RegWeave source in this checkout. To exercise the published binary, download the [rc.36 package from GitHub](https://github.com/Windfalls2020/RegWeave/releases/tag/v2.0.0-rc.36) into `./packages`, then run:

```sh
dotnet restore samples/Quickstart -p:UseReleasedRegWeave=true --source ./packages --source https://api.nuget.org/v3/index.json
dotnet run --project samples/Quickstart -c Release --no-restore -p:UseReleasedRegWeave=true
```

Substitute any adapter project path from the table to run it against the same package.
