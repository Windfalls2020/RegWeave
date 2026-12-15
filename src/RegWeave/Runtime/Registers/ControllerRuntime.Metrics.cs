using System.Diagnostics.Metrics;
using System.Globalization;
using RegWeave.Core;

namespace RegWeave.Runtime;

/// <summary>A provider-reported failure at a physical range. Units are bits for bit-addressed areas.</summary>
public readonly record struct RangeFailureSignature(RegisterRange Range, bool IsWrite, IoStatus Status, long NativeCode,
    IoFailureScope Scope, bool WriteNotApplied);

/// <summary>Detached counts for admitted signatures and failures beyond the configured capacity.</summary>
public readonly record struct RangeFailureDiagnostics(KeyValuePair<RangeFailureSignature, long>[] Entries, long UntrackedCount);

public sealed partial class ControllerRuntime
{
    private Meter? _metrics;
    private long[]? _scanBuckets;
    private long _scanCount, _emptyScanPasses, _addressFailures, _uncertainSignalWrites;
    private long _providerReads, _providerWrites, _cyclicReadTimeoutDeferrals, _rejectedSignalWrites;
    private IoResult? _lastAddressFailure;
    private readonly Dictionary<RangeFailureSignature, long>? _rangeFailures;
    private long _untrackedRangeFailures;

    /// <summary>Copies bounded provider-returned range failures since endpoint creation. No payload or error message is retained.</summary>
    public RangeFailureDiagnostics GetRangeFailureDiagnostics()
    {
        if (_rangeFailures is not { } failures) return new([], 0);
        lock (failures) return new(failures.ToArray(), _untrackedRangeFailures);
    }

    private IoResult ObserveProviderResult(RegisterRange range, bool isWrite, IoResult result)
    {
        if (_rangeFailures is not { } failures || result.Status is IoStatus.Success or IoStatus.Busy or IoStatus.Cancelled)
            return result;

        var key = new RangeFailureSignature(range, isWrite, result.Status, result.NativeCode,
            result.FailureScope, isWrite && result.WriteNotApplied && result.UnitsTransferred == 0);
        lock (failures)
        {
            if (failures.TryGetValue(key, out long count)) failures[key] = count + 1;
            else if (failures.Count < _options.RangeFailureDiagnosticsCapacity) failures.Add(key, 1);
            else _untrackedRangeFailures++;
        }
        return result;
    }
    private long _timedWakes, _workSignalWakes, _immediatePasses;
    private long _directTimeoutsBeforeDispatch, _directTimeoutsAfterDispatch;
    private static readonly double[] ScanBounds = [0.0001, 0.0005, 0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, double.PositiveInfinity];

    /// <summary>Read/write failures explicitly isolated to a requested address.
    /// They do not count as endpoint reconnect attempts.</summary>
    public long AddressFailureCount => Interlocked.Read(ref _addressFailures);
    /// <summary>Most recent address-scoped result. A subsequent successful transfer does not erase this diagnostic.</summary>
    public IoResult? LastAddressFailure { get { lock (_lifecycleGate) return _lastAddressFailure; } }
    /// <summary>Typed signal/diagnostic write attempts with uncertain delivery.
    /// Raw escape-hatch and output-block receipts retain their own outcomes.</summary>
    public long UncertainSignalWriteCount => Interlocked.Read(ref _uncertainSignalWrites);
    /// <summary>Typed signal/diagnostic write dispatches for which the provider proved no units were applied.</summary>
    public long RejectedSignalWriteCount => Interlocked.Read(ref _rejectedSignalWrites);
    /// <summary>Timed-out cyclic read images deferred across endpoint recovery.</summary>
    public long CyclicReadTimeoutDeferralCount => Interlocked.Read(ref _cyclicReadTimeoutDeferrals);
    /// <summary>Completed scan passes, including failed passes; not a task-cycle count.</summary>
    public long ScanCount => Interlocked.Read(ref _scanCount);

    /// <summary>Scan passes that did not attempt any register reads or writes.</summary>
    public long EmptyScanPassCount => Interlocked.Read(ref _emptyScanPasses);
    /// <summary>Register read calls issued to the provider, including direct calls and failed transfers. Provider-internal operations are excluded.</summary>
    public long ProviderReadCount => Interlocked.Read(ref _providerReads);
    /// <summary>Register write calls issued to the provider, including direct and diagnostic calls and failed transfers.</summary>
    public long ProviderWriteCount => Interlocked.Read(ref _providerWrites);
    /// <summary>Worker waits completed by a positive timeout.</summary>
    public long TimedWakeCount => Interlocked.Read(ref _timedWakes);
    /// <summary>Worker waits released by an application or runtime work signal.</summary>
    public long WorkSignalWakeCount => Interlocked.Read(ref _workSignalWakes);
    /// <summary>Worker passes rescheduled immediately because work was due or commands remained queued.</summary>
    public long ImmediatePassCount => Interlocked.Read(ref _immediatePasses);
    /// <summary>Direct caller deadlines elapsed before the endpoint worker began executing the command.</summary>
    public long DirectTimeoutBeforeDispatchCount => Interlocked.Read(ref _directTimeoutsBeforeDispatch);
    /// <summary>Direct caller deadlines elapsed after the endpoint worker began executing the command. This does not establish delivery.</summary>
    public long DirectTimeoutAfterDispatchCount => Interlocked.Read(ref _directTimeoutsAfterDispatch);

    private void RecordDirectTimeout(bool dispatched)
    {
        Interlocked.Increment(ref _directTimeouts);
        if (dispatched) Interlocked.Increment(ref _directTimeoutsAfterDispatch);
        else Interlocked.Increment(ref _directTimeoutsBeforeDispatch);
    }

    private IoResult ReadProvider(RegisterRange range, Span<byte> destination)
    {
        Interlocked.Increment(ref _providerReads);
        return ObserveProviderResult(range, false, _transport.Read(range, destination));
    }

    private IoResult ReadProviderBits(RegisterBitRange range, Span<byte> destination)
    {
        Interlocked.Increment(ref _providerReads);
        return ObserveProviderResult(new(range.Area, range.StartBit, range.BitCount), false, _transport.ReadBits(range, destination));
    }

    private IoResult WriteProvider(RegisterRange range, ReadOnlySpan<byte> source)
    {
        Interlocked.Increment(ref _providerWrites);
        return ObserveProviderResult(range, true, _transport.Write(range, source));
    }

    private IoResult WriteProviderBits(RegisterBitRange range, ReadOnlySpan<byte> source)
    {
        Interlocked.Increment(ref _providerWrites);
        return ObserveProviderResult(new(range.Area, range.StartBit, range.BitCount), true, _transport.WriteBits(range, source));
    }

    private IoResult WriteProviderDiagnostic(RegisterBinding binding, ReadOnlySpan<byte> source)
    {
        Interlocked.Increment(ref _providerWrites);
        return ObserveProviderResult(new(binding.Address.Area, binding.Address.UnitIndex, binding.PhysicalUnitCount), true,
            _transport.WriteDiagnostic(binding, source));
    }

    private void InitializeMetrics()
    {
        if (_options.MetricsEndpointName is not { } name) return;
        _scanBuckets = new long[ScanBounds.Length];
        _metrics = new Meter("RegWeave.ControllerRuntime");
        var tag = new KeyValuePair<string, object?>("controller", name);
        _metrics.CreateObservableGauge("regweave.commands.pending", () => new Measurement<int>(PendingCommandCount, tag));
        _metrics.CreateObservableGauge("regweave.commands.outstanding", () => new Measurement<int>(OutstandingCommandCount, tag));
        _metrics.CreateObservableGauge("regweave.commands.queue_high_water", () => new Measurement<long>(CommandQueueHighWaterMark, tag));
        _metrics.CreateObservableCounter("regweave.commands.rejected", () => new Measurement<long>(RejectedCommandCount, tag));
        _metrics.CreateObservableCounter("regweave.commands.timeouts", () => new Measurement<long>(DirectOperationTimeoutCount, tag));
        _metrics.CreateObservableCounter("regweave.io.address_failures", () => new Measurement<long>(AddressFailureCount, tag));
        _metrics.CreateObservableCounter("regweave.signal.write_uncertain", () => new Measurement<long>(UncertainSignalWriteCount, tag));
        _metrics.CreateObservableCounter("regweave.signal.write_rejected", () => new Measurement<long>(RejectedSignalWriteCount, tag));
        _metrics.CreateObservableCounter("regweave.scan.timeout_deferrals", () => new Measurement<long>(CyclicReadTimeoutDeferralCount, tag));
        _metrics.CreateObservableCounter("regweave.scan.passes", () => new Measurement<long>(ScanCount, tag));
        _metrics.CreateObservableCounter("regweave.scan.empty_passes", () => new Measurement<long>(EmptyScanPassCount, tag));
        _metrics.CreateObservableCounter("regweave.worker.timed_wakes", () => new Measurement<long>(TimedWakeCount, tag));
        _metrics.CreateObservableCounter("regweave.worker.work_signal_wakes", () => new Measurement<long>(WorkSignalWakeCount, tag));
        _metrics.CreateObservableCounter("regweave.worker.immediate_passes", () => new Measurement<long>(ImmediatePassCount, tag));
        _metrics.CreateObservableCounter("regweave.io.read_calls", () => new Measurement<long>(ProviderReadCount, tag));
        _metrics.CreateObservableCounter("regweave.io.write_calls", () => new Measurement<long>(ProviderWriteCount, tag));
        _metrics.CreateObservableCounter("regweave.commands.timeouts_before_dispatch", () => new Measurement<long>(DirectTimeoutBeforeDispatchCount, tag));
        _metrics.CreateObservableCounter("regweave.commands.timeouts_after_dispatch", () => new Measurement<long>(DirectTimeoutAfterDispatchCount, tag));
        _metrics.CreateObservableCounter("regweave.scan.missed_periods", () => new Measurement<long>(MissedScanPeriods, tag));
        _metrics.CreateObservableGauge("regweave.scan.duration.max", () => new Measurement<double>(MaximumScanDuration.TotalSeconds, tag), "s");
        _metrics.CreateObservableGauge("regweave.scan.wake_lateness.max", () => new Measurement<double>(MaximumWakeLateness.TotalSeconds, tag), "s");
        // Bounded cumulative buckets are collected on the reader's thread. Recording
        // never invokes MeterListener/exporter code on the acquisition worker.
        _metrics.CreateObservableCounter("regweave.scan.duration.bucket", () => ReadScanBuckets(tag), "{pass}");
    }

    private IEnumerable<Measurement<long>> ReadScanBuckets(KeyValuePair<string, object?> endpoint)
    {
        long cumulative = 0;
        for (int i = 0; i < ScanBounds.Length; i++)
        {
            cumulative += Interlocked.Read(ref _scanBuckets![i]);
            yield return new(cumulative, endpoint, new("le", double.IsPositiveInfinity(ScanBounds[i])
                ? "+Inf" : ScanBounds[i].ToString("R", CultureInfo.InvariantCulture)));
        }
    }

    private void RecordScanDuration(long ticks, bool empty)
    {
        UpdateMaximum(ref _maximumScanDurationTicks, ticks);
        if (empty) Interlocked.Increment(ref _emptyScanPasses);
        Interlocked.Increment(ref _scanCount);
        if (_scanBuckets is not { } buckets) return;
        double seconds = Math.Max(0, ticks) / (double)_options.TimeProvider.TimestampFrequency;
        int index = 0;
        while (seconds > ScanBounds[index]) index++;
        Interlocked.Increment(ref buckets[index]);
    }
}
