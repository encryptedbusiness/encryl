# ADR-0024: Protobuf is the only client event codec

Status: Accepted
Date: 2026-12-05
Deciders: sairash
Supersedes: ADR-0023
Related: ADR-0018 (protobuf event protocol), ADR-0020 (named event API)

## Context

ADR-0023 replaced the protobuf client codec with a hand-written Bebop codec. It
won decode by roughly 3.3x, because Bebop values are fixed-width and carry no
field tags. The cost was a bespoke wire layout: a one-byte presence bitmap per
record and a one-byte frame type, neither of which a generated Bebop codec
produces.

That cost did not stay in one place. Every client had to reimplement the
bitmap. The backend already speaks protobuf everywhere else: its control plane
is Connect + protobuf, its contracts are `buf`-generated proto3, and its
`tools/wsref` reference client carries a protobuf payload inside the native
`encryl.v2` envelope. A second, non-generated, non-standard client codec beside
that stack has no generated types, no schema registry entry, and no language
toolchain. It is a steady maintenance tax on every client change.

The native `encryl.v2` envelope stays. It is the 16-byte header
`version|kind|flags|eventID|requestID` followed by an opaque payload, and the
backend's realtime service and Rust client both use it today. This ADR changes
only the *alternative* client codec: the one a connection uses when it does not
offer `encryl.v2`.

## Decision

Protobuf is the only alternative client event codec. Bebop is removed.

The codec is hand-written in `protocol/` and stays zero-allocation on the hot
path. It follows the protobuf wire format exactly:

- `uint32`/`uint64` are varints; zero values are omitted (proto3 semantics).
- `string`/`bytes`/nested messages are key + length + payload.
- `bool` is a one-byte varint; enums are varints.
- Field tags are read and written by hand, so the codec is its own encoder and
  decoder without reflection.

The schema is `proto/encryl/protocol/v1/protocol.proto`. It is a normal proto3
file: any generated protobuf client can produce messages this server decodes,
and the Go test suite uses it as the oracle. The record shapes are unchanged
from ADR-0018: `Command` with a `oneof body`, `Reply` with a `oneof body` and an
optional `Error`, and `Push` with a `oneof body`.

### Negotiation

| Client offer | Encoding |
| ------------ | -------- |
| `Sec-WebSocket-Protocol: encryl.pb.v1` | Protobuf v1; the 101 response echoes the subprotocol. |
| `GET /ws?format=protobuf` (or `?protocol=protobuf`) | Protobuf v1; no subprotocol is echoed. |
| No subprotocol and no `format` | Protobuf v1 default; no subprotocol is echoed. |
| `Sec-WebSocket-Protocol: encryl.v2` | The native 16-byte envelope. |
| A protocol format plus `encryl.v2` | Rejected with 400. |
| Any other subprotocol or format | Rejected with 400. |

When a client offers both protobuf and native, the server prefers protobuf and
echoes that token.

### Framing

One WebSocket binary message is one or more varint-length-delimited protobuf
messages. The decoder bounds each message at `MaxMessageBytes` and each batch at
`MaxBatchMessages`, exactly as before.

## Consequences

- Clients offer `encryl.pb.v1`, use `?format=protobuf`, or omit the subprotocol.
- A generated protobuf client from any language is wire-compatible; it does not
  need a hand-written codec.
- The backend can reuse its existing protobuf toolchain for the client codec.
- Wire size grows versus Bebop by the presence-bitmap difference (roughly
  2.7–6.4%) and decode pays for tag walking. See
  `docs/benchmarks/2026-10-23-protobuf-protocol.md` for the protobuf numbers.
- The decoder is fuzzed (`FuzzDecodeCommands`).
- The reactor broadcast path still filters by `Slot.Encoding`; a mixed-encoding
  broadcast sends one frame per encoding, never one per recipient.

## Alternatives rejected

- **Keep Bebop.** The decode win is real, but a bespoke non-generated wire is a
  per-client tax and blocks generated clients. Reconsider only if a real
  bottleneck appears that protobuf cannot meet.
- **Official `google.golang.org/protobuf` on the hot path.** It allocates for
  bytes and strings. It remains the test oracle, not the runtime path.
- **Drop the native envelope too.** It is the live path for the backend's
  realtime service and the Rust client; changing it would be a coordinated
  break. It stays behind the same seamless seam.
