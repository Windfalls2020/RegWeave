namespace RegWeave.Core;

/// <summary>Register Quality contract for typed register definition, transfer or endpoint composition.</summary>
public enum SignalQuality
{
    /// <summary>No qualified observation or desired state has been established.</summary>
    Uninitialized,
    /// <summary>Good value within the owning register, layout or provider contract.</summary>
    Good,
    /// <summary>An observation exceeded its configured freshness threshold.</summary>
    Stale,
    /// <summary>Communication Error value within the owning register, layout or provider contract.</summary>
    CommunicationError,
    /// <summary>Disconnected value within the owning register, layout or provider contract.</summary>
    Disconnected,
    /// <summary>Invalid Data value within the owning register, layout or provider contract.</summary>
    InvalidData,
    /// <summary>A value exists but its provider cannot establish normal reliability.
    /// IsGood remains false; ordinary control reads and guarded decisions reject it.</summary>
    Uncertain,
}
/// <summary>Register Observation Source contract for typed register definition, transfer or endpoint composition.</summary>
public enum SignalObservationSource
{
    /// <summary>None value within the owning register, layout or provider contract.</summary>
    None,
    /// <summary>Read Back value within the owning register, layout or provider contract.</summary>
    ReadBack,
    /// <summary>Write Echo value within the owning register, layout or provider contract.</summary>
    WriteEcho,
    /// <summary>Mixed value within the owning register, layout or provider contract.</summary>
    Mixed,
}

/// <summary>A coherent local observed-cache sample; it does not imply peer/controller atomicity.</summary>
public readonly struct SignalSample<T>
{
    private readonly T _value;
    private readonly ulong _sourceEpoch, _sourceSequence;
    internal SignalSample(T value, bool hasValue, SignalQuality quality, DateTimeOffset? updatedAt,
        TimeSpan? age, long version, long oldestVersion, SignalObservationSource source,
        DateTimeOffset? sourceTimestamp = null, DateTimeOffset? serverTimestamp = null, long? nativeStatusCode = null,
        ulong? sourceEpoch = null, ulong? sourceSequence = null, SignalUpdateKind updateKind = SignalUpdateKind.Value)
    {
        _value = value; HasValue = hasValue; Quality = quality; UpdatedAt = updatedAt;
        Age = age; Version = version; OldestVersion = oldestVersion; Source = source;
        SourceTimestamp = sourceTimestamp; ServerTimestamp = serverTimestamp; NativeStatusCode = nativeStatusCode;
        _sourceEpoch = sourceEpoch ?? 0; _sourceSequence = sourceSequence ?? 0; UpdateKind = updateKind;
    }
    /// <summary>Provider publication of one coherent observed value. Metadata is asserted by the provider, not proof of physical completion.</summary>
    public static SignalSample<T> FromReadBack(T value, DateTimeOffset observedAt, TimeSpan age, long version,
        SignalQuality quality = SignalQuality.Good)
    {
        if (version <= 0) throw new ArgumentOutOfRangeException(nameof(version));
        if (age < TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(age));
        if (!Enum.IsDefined(quality) || quality == SignalQuality.Uninitialized) throw new ArgumentOutOfRangeException(nameof(quality));
        return new(value, true, quality, observedAt, age, version, version, SignalObservationSource.ReadBack);
    }
    /// <summary>Provider status before any observation exists. A missing value cannot be Good.</summary>
    public static SignalSample<T> Unavailable(SignalQuality quality)
    {
        if (!Enum.IsDefined(quality) || quality == SignalQuality.Good) throw new ArgumentOutOfRangeException(nameof(quality));
        return new(default!, false, quality, null, null, 0, 0, SignalObservationSource.None);
    }
    /// <summary>Attaches provider metadata without changing local freshness or qualification. The adapter must already have mapped native status to Quality.</summary>
    public SignalSample<T> WithSourceMetadata(DateTimeOffset? sourceTimestamp, DateTimeOffset? serverTimestamp = null, long? nativeStatusCode = null)
        => new(_value, HasValue, Quality, UpdatedAt, Age, Version, OldestVersion, Source, sourceTimestamp, serverTimestamp, nativeStatusCode,
            SourceEpoch, SourceSequence, UpdateKind);

    /// <summary>Attach source continuity. Optional epoch/sequence must be supplied together. Epoch is a positive,
    /// adapter-normalized monotonically increasing per-item source lifetime; sequence is a per-item unsigned ordinal
    /// with modulo-2^64 rollover. Do not pass a shared protocol message counter as a per-item sequence.</summary>
    public SignalSample<T> WithContinuity(SignalUpdateKind kind, ulong? sourceEpoch = null, ulong? sourceSequence = null)
    {
        if ((kind & ~(SignalUpdateKind.Initial | SignalUpdateKind.Resynchronized | SignalUpdateKind.DataLoss | SignalUpdateKind.Replay
            | SignalUpdateKind.SchemaChanged | SignalUpdateKind.VerifiedUnchanged | SignalUpdateKind.Coalesced)) != 0)
            throw new ArgumentOutOfRangeException(nameof(kind));
        if (sourceEpoch.HasValue != sourceSequence.HasValue || sourceEpoch == 0)
            throw new ArgumentException("Supply a positive source epoch and its per-item sequence together.");
        if ((kind & SignalUpdateKind.VerifiedUnchanged) != 0
            && (kind & ~(SignalUpdateKind.VerifiedUnchanged | SignalUpdateKind.Coalesced)) != 0)
            throw new ArgumentException("Item verification cannot establish an initial value, replay, loss or resynchronization.", nameof(kind));
        return new(_value, HasValue, Quality, UpdatedAt, Age, Version, OldestVersion, Source, SourceTimestamp, ServerTimestamp,
            NativeStatusCode, sourceEpoch, sourceSequence, kind);
    }

    /// <summary>Provider proof that the previously qualified item value remains current. Contains no replacement value;
    /// a SubscriptionSignal consumes it only within the same uninterrupted acquisition/source lifetime.
    /// Age is the age of item verification at delivery. A connection keepalive cannot supply this proof.</summary>
    public static SignalSample<T> VerifiedUnchanged(DateTimeOffset verifiedAt, TimeSpan age, long version)
    {
        if (version <= 0) throw new ArgumentOutOfRangeException(nameof(version));
        if (age < TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(age));
        return new(default!, false, SignalQuality.Good, verifiedAt, age, version, version, SignalObservationSource.ReadBack,
            updateKind: SignalUpdateKind.VerifiedUnchanged);
    }

    /// <summary>Optional normalized producer lifetime, independent of the endpoint/decision generation.</summary>
    public ulong? SourceEpoch => _sourceEpoch == 0 ? null : _sourceEpoch;
    /// <summary>Optional per-item source ordinal, independent of local Version. Null means continuity cannot be inferred.</summary>
    public ulong? SourceSequence => _sourceEpoch == 0 ? null : _sourceSequence;
    /// <summary>Source continuity/verification evidence and optional local observation coalescing.</summary>
    public SignalUpdateKind UpdateKind { get; }
    internal bool IsVerification => !HasValue && Quality == SignalQuality.Good && Source == SignalObservationSource.ReadBack
        && (UpdateKind & SignalUpdateKind.VerifiedUnchanged) != 0 && Version > 0 && Version == OldestVersion && Age is not null;
    internal SignalSample<T> WithLocalCoalescing() => new(_value, HasValue, Quality, UpdatedAt, Age, Version, OldestVersion,
        Source, SourceTimestamp, ServerTimestamp, NativeStatusCode, SourceEpoch, SourceSequence, UpdateKind | SignalUpdateKind.Coalesced);
    /// <summary>Optional controller value timestamp; never a substitute for monotonic local freshness.</summary>
    public DateTimeOffset? SourceTimestamp { get; }
    /// <summary>Optional protocol server timestamp, distinct from local receipt time.</summary>
    public DateTimeOffset? ServerTimestamp { get; }
    /// <summary>Optional adapter-native status code for diagnostics. Use Quality for portable control decisions.</summary>
    public long? NativeStatusCode { get; }
    /// <summary>Whether any value is available; this alone does not imply qualified quality.</summary>
    public bool HasValue { get; }
    /// <summary>Published value; an unavailable sample throws rather than fabricating a default.</summary>
    public T Value => HasValue ? _value : throw new InvalidOperationException("This sample has no observed value.");
    /// <summary>Extracts any retained raw value, including stale/disconnected data.
    /// True means HasValue, not value eligibility. Use signal.TryGetValue for usable readback.</summary>
    public bool TryGetValue(out T value) { value = _value; return HasValue; }
    /// <summary>Qualification of the observation, including uninitialized, stale and communication failures.</summary>
    public SignalQuality Quality { get; }
    /// <summary>Whether the sample has a currently qualified observation.</summary>
    public bool IsGood => HasValue && Quality == SignalQuality.Good && (UpdateKind & SignalUpdateKind.Replay) == 0
        && ((UpdateKind & (SignalUpdateKind.DataLoss | SignalUpdateKind.SchemaChanged)) == 0
            || (UpdateKind & SignalUpdateKind.Resynchronized) != 0);
    internal bool IsReadable => IsGood && Source == SignalObservationSource.ReadBack && IsSinglePublication;
    internal SignalQuality ReadabilityQuality => HasValue && Quality == SignalQuality.Good && !IsReadable ? SignalQuality.InvalidData : Quality;
    /// <summary>Reported observation timestamp; freshness uses monotonic elapsed time.</summary>
    public DateTimeOffset? UpdatedAt { get; }
    /// <summary>Observed At value within the owning register, layout or provider contract.</summary>
    public DateTimeOffset? ObservedAt => Source == SignalObservationSource.ReadBack ? UpdatedAt : null;
    /// <summary>Monotonic elapsed age of the observed value.</summary>
    public TimeSpan? Age { get; }
    /// <summary>Newest provider publication contributing to this sample; compare only within the same publication domain.</summary>
    public long Version { get; }
    /// <summary>Oldest publication contributing to this sample; compare with Version for local coherence.</summary>
    public long OldestVersion { get; }
    /// <summary>Is Single Publication value within the owning register, layout or provider contract.</summary>
    public bool IsSinglePublication => HasValue && Version == OldestVersion;
    /// <summary>Whether the observation came from readback, write echo or mixed publications.</summary>
    public SignalObservationSource Source { get; }
}
