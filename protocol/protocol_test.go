package protocol

import (
	"bytes"
	"errors"
	"testing"
)

func TestGoldenSendFrame(t *testing.T) {
	cmd := Command{ID: 1, Kind: CommandSend, Send: Send{
		Event: EventRef{ID: 1024}, Payload: []byte("hi"),
	}}
	// field 1 (id) = 1, field 6 (send) nested: event.ID = 1024, payload = "hi".
	want := []byte{
		0x0d,       // varint body length 13
		0x08, 0x01, // id = 1
		0x32, 0x09, // field 6, length 9
		0x0a, 0x03, 0x08, 0x80, 0x08, // event: nested len 3, id = 1024
		0x12, 0x02, 'h', 'i', // payload = "hi"
	}
	if got := AppendFramedCommand(nil, &cmd); !bytes.Equal(got, want) {
		t.Fatalf("frame = % x, want % x", got, want)
	}
}

func TestCommandRoundTrips(t *testing.T) {
	tests := []Command{
		{ID: 1, Kind: CommandConnect, Connect: Connect{
			Token: []byte("token"), Client: []byte("go"), Version: []byte("1"),
			Subscriptions: [][]byte{[]byte("a"), []byte("b")},
		}},
		{ID: 2, Kind: CommandSubscribe, Subscribe: Subscribe{Room: []byte("room")}},
		{ID: 3, Kind: CommandUnsubscribe, Unsubscribe: Unsubscribe{RoomID: 9}},
		{ID: 4, Kind: CommandPublish, Publish: Publish{
			RoomID: 9, Event: EventRef{ID: 1024},
			Payload: []byte("hello"), RequestID: 11,
		}},
		{ID: 8, Kind: CommandPublish, Publish: Publish{
			Room: []byte("chat"), Event: EventRef{ID: 1024}, Payload: []byte("p"),
		}},
		{ID: 5, Kind: CommandSend, Send: Send{
			Event: EventRef{Name: []byte("chat")}, Payload: []byte("x"), RequestID: 12,
		}},
		{ID: 6, Kind: CommandAck, Ack: Ack{Token: 42, Payload: []byte("ok")}},
		{ID: 7, Kind: CommandPong},
	}
	for i := range tests {
		in := &tests[i]
		frame := AppendFramedCommand(nil, in)
		if got, want := len(frame), FramedCommandSize(in); got != want {
			t.Fatalf("command %d size = %d, want %d", i, got, want)
		}
		out, err := DecodeCommands(frame, nil)
		if err != nil {
			t.Fatalf("command %d: %v", i, err)
		}
		if len(out) != 1 || out[0].ID != in.ID || out[0].Kind != in.Kind {
			t.Fatalf("command %d = %+v", i, out)
		}
		switch in.Kind {
		case CommandPublish:
			p := out[0].Publish
			if string(p.Payload) != string(in.Publish.Payload) {
				t.Fatalf("publish payload = %+v", p)
			}
			if in.Publish.RoomID != 0 && (p.RoomID != in.Publish.RoomID || p.RequestID != in.Publish.RequestID) {
				t.Fatalf("publish = %+v", p)
			}
			if len(in.Publish.Room) != 0 && string(p.Room) != string(in.Publish.Room) {
				t.Fatalf("publish room = %+v", p)
			}
		case CommandSend:
			if string(out[0].Send.Event.Name) != "chat" || out[0].Send.RequestID != 12 {
				t.Fatalf("send = %+v", out[0].Send)
			}
		case CommandConnect:
			if len(out[0].Connect.Subscriptions) != 2 {
				t.Fatalf("connect = %+v", out[0].Connect)
			}
		case CommandAck:
			if out[0].Ack.Token != 42 || string(out[0].Ack.Payload) != "ok" {
				t.Fatalf("ack = %+v", out[0].Ack)
			}
		}
	}
}

func TestReplyAndPushRoundTrips(t *testing.T) {
	replies := []Reply{
		{ID: 1, Error: &Error{Code: CodeBadRequest, Message: []byte("bad"), Temporary: true}},
		{ID: 2, Kind: ReplyConnect, Connect: ConnectResult{
			ClientID: []byte("c"), PingSeconds: 25, Pong: true,
			Subscriptions: []SubscribeResult{{RoomID: 1, EventID: 2}},
		}},
		{ID: 3, Kind: ReplySubscribe, Subscribe: SubscribeResult{RoomID: 3, EventID: 4}},
		{ID: 4, Kind: ReplyPublish},
		{ID: 5, Kind: ReplyAck, Ack: AckResult{Payload: []byte("ok")}},
		{Kind: ReplyPush, Push: Push{Kind: PushEvent, Event: EventPush{
			RoomID: 5, Room: []byte("room"), EventID: 6, Payload: []byte("e"), RequestID: 7, Offset: 8,
		}}},
		{Kind: ReplyPush, Push: Push{Kind: PushMessage, Message: Message{
			EventID: 9, Payload: []byte("m"), RequestID: 10,
		}}},
		{Kind: ReplyPush, Push: Push{Kind: PushJoin, Join: Join{RoomID: 11}}},
		{Kind: ReplyPush, Push: Push{Kind: PushLeave, Leave: Leave{RoomID: 12}}},
		{Kind: ReplyPush, Push: Push{Kind: PushDisconnect, Disconnect: Disconnect{
			Code: 1000, Reason: []byte("bye"),
		}}},
		{Kind: ReplyPush, Push: Push{Kind: PushRequest, Request: Request{
			Token: 13, EventID: 14, Payload: []byte("r"),
		}}},
	}
	for i := range replies {
		in := &replies[i]
		frame := AppendFramedReply(nil, in)
		if got, want := len(frame), FramedReplySize(in); got != want {
			t.Fatalf("reply %d size = %d, want %d", i, got, want)
		}
		out, err := DecodeReplies(frame, nil)
		if err != nil {
			t.Fatalf("reply %d: %v", i, err)
		}
		if len(out) != 1 || out[0].ID != in.ID || out[0].Kind != in.Kind {
			t.Fatalf("reply %d = %+v", i, out)
		}
		if in.Kind == ReplyPush && out[0].Push.Kind != in.Push.Kind {
			t.Fatalf("push %d kind = %d, want %d", i, out[0].Push.Kind, in.Push.Kind)
		}
		if in.Error != nil {
			if out[0].Error == nil || string(out[0].Error.Message) != "bad" || !out[0].Error.Temporary {
				t.Fatalf("reply %d error = %+v", i, out[0].Error)
			}
		}
	}
}

func TestMalformedInput(t *testing.T) {
	if _, err := DecodeCommands(nil, nil); !errors.Is(err, ErrFraming) {
		t.Fatalf("empty = %v", err)
	}
	if _, err := DecodeCommands([]byte{0x80}, nil); !errors.Is(err, ErrFraming) {
		t.Fatalf("truncated varint = %v", err)
	}
	if _, err := DecodeCommands([]byte{0x05, 0x01}, nil); !errors.Is(err, ErrFraming) {
		t.Fatalf("truncated body = %v", err)
	}
	// A valid frame prefix with a truncated command body.
	if _, err := DecodeCommands([]byte{0x02, 0x01, 0x02}, nil); !errors.Is(err, ErrWire) {
		t.Fatalf("truncated command = %v", err)
	}
}

func TestPayloadAliasesFrame(t *testing.T) {
	in := Command{Kind: CommandPublish, Publish: Publish{
		Room: []byte("r"), Event: EventRef{ID: 1}, Payload: []byte("hello"),
	}}
	frame := AppendFramedCommand(nil, &in)
	out, err := DecodeCommands(frame, nil)
	if err != nil {
		t.Fatal(err)
	}
	payload := out[0].Publish.Payload
	frame[len(frame)-1] = 'X'
	if string(payload) != "hellX" {
		t.Fatalf("payload does not alias frame: %q", payload)
	}
}

func TestDecodePublishDoesNotAllocate(t *testing.T) {
	in := Command{ID: 1, Kind: CommandPublish, Publish: Publish{
		Room: []byte("chat"), Event: EventRef{ID: 1024}, Payload: make([]byte, 64),
	}}
	frame := AppendFramedCommand(nil, &in)
	var dst []Command
	dst, _ = DecodeCommands(frame, dst)
	dst = dst[:0]
	if allocs := testing.AllocsPerRun(1000, func() {
		dst, _ = DecodeCommands(frame, dst[:0])
	}); allocs != 0 {
		t.Fatalf("DecodeCommands allocated %.2f times", allocs)
	}
}

func TestEncodePushDoesNotAllocate(t *testing.T) {
	p := Push{Kind: PushEvent, Event: EventPush{
		Room: []byte("chat"), EventID: 1024, Payload: make([]byte, 64),
	}}
	buf := make([]byte, 0, FramedPushSize(&p))
	buf = AppendFramedPush(buf, &p)
	if allocs := testing.AllocsPerRun(1000, func() {
		buf = AppendFramedPush(buf[:0], &p)
	}); allocs != 0 {
		t.Fatalf("AppendFramedPush allocated %.2f times", allocs)
	}
}
