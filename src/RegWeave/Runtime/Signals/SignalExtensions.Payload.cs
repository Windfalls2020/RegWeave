using RegWeave.Codecs;
using RegWeave.Runtime;

namespace RegWeave.Core;

public static partial class SignalExtensions
{
    /// <summary>Copies observed bytes into caller-owned memory and returns their
    /// snapshot. The memory aliases destination until reused. Quality/coherence
    /// remain explicit; a small buffer is an argument error. Performs no I/O.</summary>
    public static SignalSample<ReadOnlyMemory<byte>> ReadSnapshot(this InputSignal<byte[]> signal,
        Memory<byte> destination)
    {
        ArgumentNullException.ThrowIfNull(signal);
        signal.Endpoint.TryCopySample(signal, destination, out var sample);
        return sample;
    }

    /// <summary>Composes a fixed-capacity codec once. Only coherent Good readback
    /// frames are decoded. Codecs must return detached values and retain no borrowed spans.</summary>
    public static ICachedSignal<T> Map<T>(this ICachedSignal<byte[]> signal, IPayloadCodec<T> codec, int maximumValueBytes = 1_048_576)
    {
        ValidateCodec(signal, codec);
        return signal is IObservableSignal<byte[]> observable
            ? new ObservableSignalProjection<byte[], T>(observable, null, codec, maximumValueBytes)
            : new SignalProjection<byte[], T>(signal, null, codec, maximumValueBytes);
    }

    /// <summary>Composes a codec view retaining the source's observation capability.</summary>
    public static IObservableSignal<T> Map<T>(this IObservableSignal<byte[]> signal, IPayloadCodec<T> codec, int maximumValueBytes = 1_048_576)
    { ValidateCodec(signal, codec); return new ObservableSignalProjection<byte[], T>(signal, null, codec, maximumValueBytes); }

    private static void ValidateCodec<T>(ICachedSignal<byte[]> signal, IPayloadCodec<T> codec)
    {
        ArgumentNullException.ThrowIfNull(signal); ArgumentNullException.ThrowIfNull(codec);
        if (codec.ByteCount <= 0 || signal is InputSignal<byte[]> frame && codec.ByteCount != frame.Definition.Binding.LogicalByteCount)
            throw new ArgumentException("Codec and signal capacities differ.", nameof(codec));
    }

    /// <summary>Encodes detached output intent before staging. Existing ownership,
    /// validation and recovery rules apply; staging is not transport completion.</summary>
    public static SignalStageResult StagePayload<T>(this IOutputSignal<byte[]> output, T value, IPayloadCodec<T> codec)
    {
        ArgumentNullException.ThrowIfNull(output); ArgumentNullException.ThrowIfNull(codec);
        if (codec.ByteCount <= 0 || output is OutputSignal<byte[]> frame && codec.ByteCount != frame.Definition.Binding.LogicalByteCount)
            throw new ArgumentException("Codec and signal capacities differ.", nameof(codec));
        var payload = new byte[codec.ByteCount];
        codec.Encode(value, payload);
        return output.Stage(payload);
    }
}
