package bus

import (
	"encoding/binary"
	"errors"
)

// Version is the frame layout version. A receiver refuses any other value.
const Version byte = 1

// Op selects what a subscriber does with a frame.
type Op uint8

const (
	// OpEmit delivers the payload to the room as its catalog event. The event
	// id is the numeric encryl event id.
	OpEmit Op = 1
	// OpRevoke closes access. The payload is an application-defined revoke
	// body; the room names the sockets that must receive the change.
	OpRevoke Op = 2
)

const (
	headerLen = 10
	// maxFrameBytes bounds one frame end to end. A message body is capped at
	// 96 KiB by the reactor, so a frame twice that size is already hostile.
	maxFrameBytes = 2 << 20
)

var (
	// ErrShortFrame reports a frame smaller than its header.
	ErrShortFrame = errors.New("bus: frame is shorter than its header")
	// ErrBadVersion reports an unknown frame version.
	ErrBadVersion = errors.New("bus: unknown frame version")
	// ErrBadOp reports an unknown operation.
	ErrBadOp = errors.New("bus: unknown frame operation")
	// ErrFrameTooLarge reports a frame over maxFrameBytes.
	ErrFrameTooLarge = errors.New("bus: frame is too large")
)

// Frame is one publishable unit. The room is the Redis channel; the event id
// is encryl.EventIDForName of the catalog name. Payload is the protobuf body
// the socket decoder already understands.
type Frame struct {
	Op      Op
	Origin  uint16
	EventID uint32
	Room    string
	Payload []byte
}

// AppendFrame appends the encoded frame to dst and returns the extended slice.
// It never keeps a reference to f.Payload.
func AppendFrame(dst []byte, f Frame) ([]byte, error) {
	if len(f.Room) > 0xffff {
		return dst, ErrFrameTooLarge
	}
	start := len(dst)
	dst = append(dst,
		Version,
		byte(f.Op),
		0, 0,
		0, 0, 0, 0,
		0, 0,
	)
	binary.BigEndian.PutUint16(dst[start+2:], f.Origin)
	binary.BigEndian.PutUint32(dst[start+4:], f.EventID)
	binary.BigEndian.PutUint16(dst[start+8:], uint16(len(f.Room)))
	dst = append(dst, f.Room...)
	dst = append(dst, f.Payload...)
	if len(dst)-start > maxFrameBytes {
		return dst[:start], ErrFrameTooLarge
	}
	return dst, nil
}

// DecodeFrame decodes src into f. The returned Room and Payload alias src; a
// caller that keeps them must copy. DecodeFrame allocates one string for Room.
func DecodeFrame(src []byte, f *Frame) error {
	return DecodeFrameIntern(src, f, nil)
}

// DecodeFrameIntern is DecodeFrame with a room intern function. A warm ingest
// path passes the hub's intern method, so decoding a repeated room allocates
// nothing for the room string. intern receives a borrowed slice.
func roomBytes(src []byte) ([]byte, bool) {
	if len(src) < headerLen {
		return nil, false
	}
	n := int(binary.BigEndian.Uint16(src[8:10]))
	if headerLen+n > len(src) {
		return nil, false
	}
	return src[headerLen : headerLen+n], true
}

func DecodeFrameIntern(src []byte, f *Frame, intern func([]byte) string) error {
	if len(src) > maxFrameBytes {
		return ErrFrameTooLarge
	}
	if len(src) < headerLen {
		return ErrShortFrame
	}
	if src[0] != Version {
		return ErrBadVersion
	}
	op := Op(src[1])
	if op != OpEmit && op != OpRevoke {
		return ErrBadOp
	}
	roomLen := int(binary.BigEndian.Uint16(src[8:10]))
	if headerLen+roomLen > len(src) {
		return ErrShortFrame
	}
	f.Op = op
	f.Origin = binary.BigEndian.Uint16(src[2:4])
	f.EventID = binary.BigEndian.Uint32(src[4:8])
	room := src[headerLen : headerLen+roomLen]
	if intern != nil {
		f.Room = intern(room)
	} else {
		f.Room = string(room)
	}
	f.Payload = src[headerLen+roomLen:]
	return nil
}
