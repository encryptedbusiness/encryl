// Package protocol implements the encryl event protocol.
//
// Protobuf is the only client event codec. It uses varint-length-prefixed
// batches inside one WebSocket binary frame. The event core, rooms, and
// Self-Rooms stay shared with the native protocol.
//
//	cmds, err := protocol.DecodeCommands(payload)
//
// The schema is in proto/encryl/protocol/v1/protocol.proto. The codec is
// hand-written so the hot path decodes and encodes without allocating;
// payloads, room names, and event names alias the receive buffer.
package protocol
