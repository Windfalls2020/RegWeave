# Data types, payloads and protocol adapters

Signal consumer API updated for 2.0.0-rc.18, 2026-11-12.

## Release assessment

This is a provider-neutral register/value bridge with tested bounds, quality, ownership, reconnect and uncertain-write behavior. It remains a release candidate. No EtherNet/IP or OPC UA adapter is included or claimed qualified. Hardware, protocol interoperability, long-duration and platform acceptance are separate requirements. A DLL that compiles portably is not a universal certified controller stack.

Built-in typed signals support Boolean/bit, signed/unsigned 8/16/32/64-bit integers, Float32/Float64, ASCII string, byte arrays and a specified 12-byte DateTime representation. These are wire representations, not a promise to match a protocol's identically named type. Decimal, GUID, arrays, enums and structured records use an application payload codec or separately declared scalar fields. Do not serialize arbitrary object graphs or marshal native C# class layouts as industrial wire data.

## Strings

ASCII is a character encoding; STRING is a protocol/controller type whose representation must be specified. A STRING may use a byte/character count, maximum-length/current-length fields, terminator, padding, UTF-8 or UTF-16. There is deliberately no ambiguous universal STRING alias. The built-in ASCII path keeps its existing register unit/byte ordering and trailing padding rules, but now rejects non-ASCII bytes/characters and overflow rather than silently substituting/truncating.

For other text, bind a BINARY byte block and inject TextPayloadCodec. It supports strict explicit Encoding, fixed zero-padded text or unsigned 1/2/4-byte length prefixes, byte-order selection for the prefix, and encoded-byte capacity validation. No prefix means trailing NUL characters are padding; trailing spaces remain data. A prefix preserves the exact encoded content, including NULs. UTF-16/32 fixed-width capacities must contain complete code units. There is no BOM insertion. A PLC format with multiple header fields, character-count lengths, special terminators or nested strings requires its own IPayloadCodec<string>; the generic text codec does not pretend to implement those formats.

```csharp
var codec = new TextPayloadCodec(64, Encoding.UTF8, lengthPrefixBytes: 2);
var text = textBytes.Map(codec); // Compose once, then reuse.
SignalSample<string> observed = text.ReadSnapshot();
if (observed.IsGood) Display(observed.Value);
textOutputBytes.StagePayload("Inspection ready", codec);
```

textBytes/textOutputBytes above are InputSignal<byte[]>/OutputSignal<byte[]> bound to an explicitly sized BINARY definition. Physical byte/unit placement still follows that definition; the codec interprets the resulting logical byte block. A length prefix consumes part of the declared capacity. Encoding failures occur before staging any output.

## Injecting application data types

Implement IPayloadCodec<T> with exact ByteCount, Decode(ReadOnlySpan<byte>) and Encode(T, Span<byte>). Use immutable records/structs or return detached owned arrays. The codec must be bounded and thread-safe, must initialize padding on encode, and must never retain borrowed spans. Decode invalid lengths, enums, units or nonfinite physical values explicitly. Report malformed input using FormatException, ArgumentException or OverflowException; those become an unavailable InvalidData sample. Other programming exceptions propagate rather than being hidden as communication failures.

Map(codec) composes a reusable cached typed view and creates no monitor or native connection. Only coherent Good readback frames reach the decoder. ReadSnapshot preserves quality, source, timestamps, monotonic age and publication versions; TryGetValue exposes only a usable value. No local snapshot establishes controller/network atomicity. StagePayload(value, codec) encodes a detached block before staging it through the output owner. Successful staging is intent, not hardware transfer or peer acknowledgement. Compound commands still need explicit handshake/delivery policy.

This is an explicit projection over byte signals, not direct registration of InputSignal<MyRobotState>. It keeps physical ownership/aliasing independent of arbitrary CLR classes, avoids a global mutable codec registry and permits raw bytes during diagnostics. Existing RegisterRecordLayout remains useful for PLC_MAP-driven fields; a custom codec is appropriate for a fixed binary process image with physical-unit conversion.

Compose Map(codec) once. Ranged byte inputs use a borrowed pooled buffer and cache a detached decoded value per publication. Warm scalar and caller-buffer reads allocate no managed memory in the focused tests. Concurrent cold readers may decode the same version; codecs must be pure, thread-safe and bounded. Reference results may allocate when a new publication is decoded. StagePayload allocates an owned encoded block before staging. These ownership costs must not be described as universal zero-allocation behavior.

## EtherNet/IP implicit messages

The application adapter owns the scanner connection, assembly configuration, packet sequencing, requested packet interval, run/idle state and watchdog. Its receive callback publishes a bounded coherent latest process image under synchronization. Runtime Read copies a complete stable image and fails when the producer is disconnected, invalid or past a monotonic receive watchdog. Reading a cached image must not reset that watchdog. The runtime polling interval is not the network RPI. Do not create one new task or allocation per datagram or join the controller session from a UI thread.

A UR process image can be exposed as one byte area and decoded into an application-owned robot-state record with joint positions, velocities, IO and status. Field offsets, widths and units must come from the exact robot/assembly documentation; this library does not hard-code UR offsets. Use BinaryPrimitives and explicit unit conversion, not Marshal.PtrToStructure on arbitrary classes. Outputs require coherent assembly snapshots and connection-loss policy; repeating a cyclic output packet is not permission to replay a one-shot action.

## OPC UA nodes

An application adapter owns the secure session, trust/certificate policy, subscriptions, node IDs, access permissions, reconnect and protocol status handling. Compile stable configured node IDs into logical area/unit mappings. Heterogeneous/sparse nodes need not be represented as one contiguous atomic image. A subscription callback must retain source status and freshness; a successful read of a local cache must not turn an old or Bad value into a fresh Good observation.

The current transport interface reports transfer-level status/count and the runtime maintains local observation age. It does not expose a complete OPC UA DataValue, per-node StatusCode, source/server timestamps, methods, events, browsing or subscription API. A conservative adapter can reject unqualified nodes/blocks and enforce receive freshness, but that loses detailed source metadata. Native typed providers now have SignalSample<T>.WithSourceMetadata and SubscriptionSignal<T> for metadata and asynchronous observation lifetime (see NativeSubscriptions.md). The byte transport does not populate these fields; a real OPC UA adapter still requires end-to-end qualification. Calling the present bridge a fully implemented OPC UA client would be incorrect.

Primary protocol references: [UR EtherNet/IP guide](https://www.universal-robots.com/articles/ur/interface-communication/ethernet-ip-guide/), [OPC UA DataValue](https://reference.opcfoundation.org/specs/OPC-10000-4/7.11), [OPC UA encoding](https://reference.opcfoundation.org/specs/OPC-10000-6/full). The UR guide specifies Class 1 implicit messaging support; OPC UA preserves status and source/server timestamps beyond a bare CLR value. Protocol-specific implementations remain outside the reusable DLL.
