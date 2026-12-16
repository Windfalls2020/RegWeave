#nullable enable
using System;
using System.Collections.Generic;
using System.Linq;
using RegWeave.Core;
using RegWeave.Devices;
using RegWeave.Runtime;
using RegWeave.Transports;

namespace RegWeave.Examples.Melsec;

/// <summary>Composes CC-Link station areas, transfer limits and a hardware or simulated transport.</summary>
[CLSCompliant(false)]
public sealed class MelsecControllerDevice : ControllerDevice
{
    private MelsecControllerDevice(string name, RegisterAreaCatalog catalog, IRegisterTransport transport, TimeSpan? scanInterval, ControllerRuntimeOptions? options)
        : base(name, catalog, transport, scanInterval, options) { }

    /// <summary>Creates a CC-Link endpoint with explicit channel/station routing and optional in-memory simulation.</summary>
    public static MelsecControllerDevice Create(
        string name,
        MelsecEndpoint endpoint,
        int bitCapacity = 102400,
        int wordCapacity = 102400,
        TimeSpan? scanInterval = null,
        int boardLedWordCount = 0,
        bool simulation = false,
        ControllerRuntimeOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        endpoint.Validate();
        if (boardLedWordCount is not (0 or 2 or 6))
            throw new ArgumentOutOfRangeException(nameof(boardLedWordCount), "Declare the CC-Link IE (2) or Ver.2 (6) board LED view.");
        var configs = new List<MelsecAreaConfig>
        {
            MelsecAreaConfig.Create(MelsecDeviceType.X, bitCapacity, endpoint.MaxWordTransferBytes),
            MelsecAreaConfig.Create(MelsecDeviceType.Y, bitCapacity, endpoint.MaxWordTransferBytes),
            MelsecAreaConfig.Create(MelsecDeviceType.B, bitCapacity, endpoint.MaxWordTransferBytes),
            MelsecAreaConfig.Create(MelsecDeviceType.W, wordCapacity, endpoint.MaxWordTransferBytes),
            MelsecAreaConfig.Create(MelsecDeviceType.Ww, wordCapacity, endpoint.MaxWordTransferBytes),
            MelsecAreaConfig.Create(MelsecDeviceType.Wr, wordCapacity, endpoint.MaxWordTransferBytes)
        };

        if (boardLedWordCount != 0)
        {
            var leds = RegisterAreaDescriptor.Words(MelsecAreas.BoardLed, boardLedWordCount) with
            {
                Access = RegisterAccess.ReadOnly, Consistency = RegisterConsistency.BlockAtomic,
                MaxReadUnits = boardLedWordCount, MaxWriteUnits = boardLedWordCount,
                Description = "Read-only local board LED information from mdBdLedRead."
            };
            configs.Add(new MelsecAreaConfig(leds, MelsecDeviceType.X, IsBoardLed: true));
        }

        var catalog = new RegisterAreaCatalog();
        catalog.RegisterRange(configs.Select(config => config.Descriptor));
        return new MelsecControllerDevice(name, catalog, simulation ? new InMemoryRegisterTransport(catalog) : new MelsecDataLinkTransport(endpoint, configs), scanInterval, options);
    }
}
