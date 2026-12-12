// Package bus carries realtime frames between services over Redis pub/sub.
//
// A service that saves a row publishes a frame on a room channel. Every
// realtime process subscribed to that room decodes the frame and applies it to
// its local sockets. The bus is at-most-once: a lost frame is repaired when a
// client reconnects and reads the durable row, never by a stream ack on this
// path.
//
// The wire is a small binary header followed by the service protobuf body the
// client already decodes. Redis carries the frame as the body of a PUBLISH;
// there is no JSON or protobuf envelope around it.
package bus
