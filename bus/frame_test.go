package bus

import (
	"bytes"
	"errors"
	"strconv"
	"strings"
	"testing"
)

func TestFrameRoundTrip(t *testing.T) {
	cases := []Frame{
		{Op: OpEmit, Origin: 0, EventID: 1, Room: "usr:one", Payload: []byte("body")},
		{Op: OpRevoke, Origin: 65535, EventID: 0, Room: "prj:two", Payload: nil},
		{Op: OpEmit, Origin: 7, EventID: 0xffffffff, Room: "ch:three", Payload: bytes.Repeat([]byte("x"), 1024)},
	}
	for _, want := range cases {
		encoded, err := AppendFrame(nil, want)
		if err != nil {
			t.Fatal(err)
		}
		var got Frame
		if err := DecodeFrame(encoded, &got); err != nil {
			t.Fatal(err)
		}
		if got.Op != want.Op || got.Origin != want.Origin || got.EventID != want.EventID || got.Room != want.Room {
			t.Fatalf("got %+v, want %+v", got, want)
		}
		if !bytes.Equal(got.Payload, want.Payload) {
			t.Fatalf("payload %q, want %q", got.Payload, want.Payload)
		}
	}
}

func TestFrameRejectsBadInput(t *testing.T) {
	var f Frame
	if err := DecodeFrame([]byte{1, 1}, &f); !errors.Is(err, ErrShortFrame) {
		t.Fatalf("short: %v", err)
	}
	if err := DecodeFrame([]byte{9, 1, 0, 0, 0, 0, 0, 0, 0, 0}, &f); !errors.Is(err, ErrBadVersion) {
		t.Fatalf("version: %v", err)
	}
	if err := DecodeFrame([]byte{1, 99, 0, 0, 0, 0, 0, 0, 0, 0}, &f); !errors.Is(err, ErrBadOp) {
		t.Fatalf("op: %v", err)
	}
	if err := DecodeFrame([]byte{1, 1, 0, 0, 0, 0, 0, 0, 0, 4, 'a'}, &f); !errors.Is(err, ErrShortFrame) {
		t.Fatalf("room: %v", err)
	}
}

func TestReaderSkipsSubscribeAck(t *testing.T) {
	raw := "*3\r\n$9\r\nsubscribe\r\n$7\r\nusr:one\r\n:1\r\n" +
		"*3\r\n$7\r\nmessage\r\n$7\r\nusr:one\r\n$4\r\nbody\r\n"
	ch, pay, err := newRESPReader(strings.NewReader(raw)).nextMessage()
	if err != nil {
		t.Fatal(err)
	}
	if string(ch) != "usr:one" || string(pay) != "body" {
		t.Fatalf("channel %q payload %q", ch, pay)
	}
}

func TestRESPCommandEncoding(t *testing.T) {
	got := string(appendCommand(nil, "SUBSCRIBE", "usr:one"))
	want := "*2\r\n$9\r\nSUBSCRIBE\r\n$7\r\nusr:one\r\n"
	if got != want {
		t.Fatalf("subscribe = %q, want %q", got, want)
	}
	frame := Frame{Op: OpEmit, Room: "prj:one", Payload: []byte("abc")}
	body, err := AppendFrame(nil, frame)
	if err != nil {
		t.Fatal(err)
	}
	gotb, err := appendPublish(nil, frame)
	if err != nil {
		t.Fatal(err)
	}
	want = "*3\r\n$7\r\nPUBLISH\r\n$7\r\nprj:one\r\n$" + strconv.Itoa(len(body)) + "\r\n" + string(body) + "\r\n"
	if string(gotb) != want {
		t.Fatalf("publish = %q, want %q", gotb, want)
	}
}
