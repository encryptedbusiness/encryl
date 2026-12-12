package bus_test

import (
	"testing"
	"time"

	"github.com/encryptedbusiness/encryl/bus"
	"github.com/encryptedbusiness/encryl/bus/bustest"
)

func waitFrame(t *testing.T, ch <-chan bus.Frame) bus.Frame {
	t.Helper()
	select {
	case frame := <-ch:
		return frame
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for a frame")
		return bus.Frame{}
	}
}

func TestPublishReachesSubscribedRoom(t *testing.T) {
	redis, err := bustest.New()
	if err != nil {
		t.Fatal(err)
	}
	defer redis.Close()

	got := make(chan bus.Frame, 4)
	hub, err := bus.New(redis.Addr(), 12, func(frame bus.Frame) {
		copied := frame
		copied.Payload = append([]byte(nil), frame.Payload...)
		got <- copied
	})
	if err != nil {
		t.Fatal(err)
	}
	hub.Start()
	defer hub.Close()
	hub.Subscribe("usr:one")
	hub.Subscribe("prj:two")

	// A subscribe is queued; publish after it has reached the fake so the
	// subscription is live.
	time.Sleep(50 * time.Millisecond)
	hub.Publish([]bus.Frame{
		{Op: bus.OpEmit, EventID: 1, Room: "usr:one", Payload: []byte("self")},
		{
			Op:      bus.OpEmit,
			Origin:  13,
			EventID: 42,
			Room:    "usr:one",
			Payload: []byte("hello"),
		},
	})

	frame := waitFrame(t, got)
	if frame.Op != bus.OpEmit || frame.Origin != 13 || frame.Room != "usr:one" || string(frame.Payload) != "hello" {
		t.Fatalf("frame %+v", frame)
	}
	if frame.EventID != 42 {
		t.Fatalf("event id %d", frame.EventID)
	}
}

func TestUnsubscribeStopsDelivery(t *testing.T) {
	redis, err := bustest.New()
	if err != nil {
		t.Fatal(err)
	}
	defer redis.Close()

	got := make(chan bus.Frame, 4)
	hub, err := bus.New(redis.Addr(), 1, func(frame bus.Frame) { got <- frame })
	if err != nil {
		t.Fatal(err)
	}
	hub.Start()
	defer hub.Close()
	hub.Subscribe("usr:one")
	time.Sleep(50 * time.Millisecond)
	hub.Unsubscribe("usr:one")
	time.Sleep(50 * time.Millisecond)

	hub.PublishOne(bus.Frame{Op: bus.OpEmit, Origin: 2, EventID: 1, Room: "usr:one", Payload: []byte("x")})
	select {
	case frame := <-got:
		t.Fatalf("received after unsubscribe: %+v", frame)
	case <-time.After(200 * time.Millisecond):
	}
}

func TestTwoShardsRouteByRoom(t *testing.T) {
	first, err := bustest.New()
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := bustest.New()
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()

	got := make(chan string, 8)
	addrs := first.Addr() + "," + second.Addr()
	hub, err := bus.New(addrs, 1, func(frame bus.Frame) { got <- frame.Room })
	if err != nil {
		t.Fatal(err)
	}
	hub.Start()
	defer hub.Close()
	hub.Subscribe("usr:first")
	hub.Subscribe("prj:second")
	time.Sleep(50 * time.Millisecond)

	hub.PublishOne(bus.Frame{Op: bus.OpEmit, Origin: 2, EventID: 1, Room: "usr:first"})
	hub.PublishOne(bus.Frame{Op: bus.OpEmit, Origin: 2, EventID: 1, Room: "prj:second"})
	seen := map[string]bool{}
	for i := 0; i < 2; i++ {
		select {
		case room := <-got:
			seen[room] = true
		case <-time.After(3 * time.Second):
			t.Fatal("timed out")
		}
	}
	if !seen["usr:first"] || !seen["prj:second"] {
		t.Fatalf("seen %v", seen)
	}
}
