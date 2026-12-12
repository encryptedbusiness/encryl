package bus

import (
	"os"
	"testing"
	"time"
)

func TestRealRedisRoundTrip(t *testing.T) {
	addr := os.Getenv("BUS_REDIS_ADDR")
	if addr == "" {
		t.Skip("BUS_REDIS_ADDR is not set")
	}
	received := make(chan Frame, 1)
	subscriber, err := New(addr, 1, func(frame Frame) {
		frame.Payload = append([]byte(nil), frame.Payload...)
		received <- frame
	})
	if err != nil || subscriber == nil {
		t.Fatalf("subscriber %v", err)
	}
	publisher, err := NewPublisher(addr)
	if err != nil || publisher == nil {
		t.Fatalf("publisher %v", err)
	}
	subscriber.Start()
	publisher.Start()
	defer subscriber.Close()
	defer publisher.Close()
	subscriber.Subscribe("prj_test")
	time.Sleep(100 * time.Millisecond)
	publisher.PublishOne(Frame{Op: OpEmit, EventID: 7, Room: "prj_test", Payload: []byte("hello")})
	select {
	case frame := <-received:
		if frame.Room != "prj_test" || string(frame.Payload) != "hello" {
			t.Fatalf("frame %+v", frame)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no frame from real Redis")
	}
}
