package room

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func TestJoinLeaveSnapshot(t *testing.T) {
	d := New(4)
	a := Ref{Loop: 0, Slot: 1, Gen: 1}
	b := Ref{Loop: 0, Slot: 2, Gen: 1}
	if err := d.Join("general", a); err != nil {
		t.Fatal(err)
	}
	if err := d.Join("general", b); err != nil {
		t.Fatal(err)
	}
	if err := d.Join("general", a); err != nil {
		t.Fatalf("duplicate join: %v", err)
	}
	snap := d.SnapshotInto("general", nil)
	if len(snap) != 2 {
		t.Fatalf("snapshot = %v", snap)
	}
	d.Leave("general", a)
	snap = d.SnapshotInto("general", snap[:0])
	if len(snap) != 1 || snap[0] != b {
		t.Fatalf("snapshot after leave = %v", snap)
	}
	d.Leave("general", b)
	if snap := d.SnapshotInto("general", snap[:0]); len(snap) != 0 {
		t.Fatalf("empty room snapshot = %v", snap)
	}
	rooms, memberships := d.Counts()
	if rooms != 0 || memberships != 0 {
		t.Fatalf("counts = %d/%d", rooms, memberships)
	}
}

func TestJoinLimit(t *testing.T) {
	d := New(2)
	ref := Ref{Slot: 1, Gen: 1}
	if err := d.Join("a", ref); err != nil {
		t.Fatal(err)
	}
	if err := d.Join("b", ref); err != nil {
		t.Fatal(err)
	}
	if err := d.Join("c", ref); !errors.Is(err, ErrLimit) {
		t.Fatalf("err = %v, want ErrLimit", err)
	}
}

func TestRemoveConn(t *testing.T) {
	d := New(0)
	ref := Ref{Slot: 7, Gen: 3}
	_ = d.Join("a", ref)
	_ = d.Join("b", ref)
	d.RemoveConn(ref)
	if rooms, memberships := d.Counts(); rooms != 0 || memberships != 0 {
		t.Fatalf("counts = %d/%d", rooms, memberships)
	}
}

func TestRoomHooksFireOnEdges(t *testing.T) {
	var first, last []string
	d := NewSizedHooks(0, 0, 0, func(room string) {
		first = append(first, room)
	}, func(room string) {
		last = append(last, room)
	})
	a := Ref{Slot: 1, Gen: 1}
	b := Ref{Slot: 2, Gen: 1}

	_ = d.Join("a", a)
	_ = d.Join("a", a)
	_ = d.Join("a", b)
	if len(first) != 1 || first[0] != "a" {
		t.Fatalf("first = %v", first)
	}
	d.Leave("a", a)
	if len(last) != 0 {
		t.Fatalf("last after one of two left = %v", last)
	}
	d.Leave("a", b)
	if len(last) != 1 || last[0] != "a" {
		t.Fatalf("last = %v", last)
	}

	_ = d.Join("b", a)
	_ = d.Join("c", a)
	d.RemoveConn(a)
	if len(last) != 3 {
		t.Fatalf("last after RemoveConn = %v", last)
	}
}

func TestRoomHookLeaveWaitsForJoin(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	order := make(chan string, 2)
	d := NewSizedHooks(0, 0, 0, func(string) {
		once.Do(func() { close(entered) })
		<-release
		order <- "in"
	}, func(string) {
		order <- "out"
	})
	ref := Ref{Slot: 1, Gen: 1}
	go func() { _ = d.Join("a", ref) }()
	<-entered
	leaveDone := make(chan struct{})
	go func() {
		d.Leave("a", ref)
		close(leaveDone)
	}()
	select {
	case <-leaveDone:
		t.Fatal("leave finished while first-join was still running")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	select {
	case <-leaveDone:
	case <-time.After(2 * time.Second):
		t.Fatal("leave did not finish")
	}
	if <-order != "in" || <-order != "out" {
		t.Fatal("hook order inverted")
	}
}

func TestConcurrentJoinEmitClose(t *testing.T) {
	d := New(0)
	const workers = 16
	const rooms = 8
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			ref := Ref{Loop: uint16(w % 2), Slot: uint32(w), Gen: uint32(w + 1)}
			var scratch []Ref
			for r := 0; r < rooms; r++ {
				name := string(rune('a' + r))
				_ = d.Join(name, ref)
				scratch = d.SnapshotInto(name, scratch[:0])
				d.Leave(name, ref)
			}
		}(w)
	}
	wg.Wait()
	if rooms, memberships := d.Counts(); rooms != 0 || memberships != 0 {
		t.Fatalf("counts after storm = %d/%d", rooms, memberships)
	}
	for _, hub := range d.hubs {
		if n := hub.Size(); n != 0 {
			t.Fatalf("retained rooms = %d", n)
		}
	}
}

func TestEmptyRoomIsDropped(t *testing.T) {
	d := New(0)
	a := Ref{Slot: 1, Gen: 1}
	b := Ref{Slot: 2, Gen: 1}
	if err := d.Join("general", a); err != nil {
		t.Fatal(err)
	}
	if err := d.Join("general", b); err != nil {
		t.Fatal(err)
	}
	d.Leave("general", a)
	if _, ok := d.hub("general").Load("general"); !ok {
		t.Fatal("room dropped while a member remained")
	}
	d.Leave("general", b)
	if _, ok := d.hub("general").Load("general"); ok {
		t.Fatal("empty room retained after leave")
	}
	if err := d.Join("a", a); err != nil {
		t.Fatal(err)
	}
	if err := d.Join("b", a); err != nil {
		t.Fatal(err)
	}
	d.RemoveConn(a)
	for _, name := range []string{"a", "b", "general"} {
		if _, ok := d.hub(name).Load(name); ok {
			t.Fatalf("room %s retained", name)
		}
	}
}

func TestRejoinAfterDropIsFirstAgain(t *testing.T) {
	var n int
	d := NewSizedHooks(0, 0, 0, func(string) { n++ }, func(string) { n-- })
	ref := Ref{Slot: 1, Gen: 1}
	if err := d.Join("a", ref); err != nil {
		t.Fatal(err)
	}
	d.Leave("a", ref)
	if _, ok := d.hub("a").Load("a"); ok {
		t.Fatal("empty room retained")
	}
	if err := d.Join("a", ref); err != nil {
		t.Fatal(err)
	}
	d.Leave("a", ref)
	if n != 0 {
		t.Fatalf("hook balance = %d", n)
	}
	if _, ok := d.hub("a").Load("a"); ok {
		t.Fatal("empty room retained after rejoin")
	}
}

func TestJoinLimitDoesNotKeepEmptyRoom(t *testing.T) {
	d := New(1)
	ref := Ref{Slot: 1, Gen: 1}
	if err := d.Join("a", ref); err != nil {
		t.Fatal(err)
	}
	if err := d.Join("b", ref); !errors.Is(err, ErrLimit) {
		t.Fatalf("err = %v, want ErrLimit", err)
	}
	if _, ok := d.hub("b").Load("b"); ok {
		t.Fatal("rejected room retained")
	}
	if _, ok := d.hub("a").Load("a"); !ok {
		t.Fatal("accepted room missing")
	}
}

func TestConcurrentJoinLeaveDropsEmptyRooms(t *testing.T) {
	d := New(0)
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ref := Ref{Slot: uint32(i), Gen: 1}
			for n := 0; n < 100; n++ {
				if err := d.Join("hot", ref); err != nil {
					t.Errorf("join: %v", err)
					return
				}
				d.Leave("hot", ref)
			}
		}(i)
	}
	wg.Wait()
	if size := d.Size("hot"); size != 0 {
		t.Fatalf("hot size = %d", size)
	}
	if _, ok := d.hub("hot").Load("hot"); ok {
		t.Fatal("empty hot room retained")
	}
}

func TestConcurrentJoinLeaveHookBalance(t *testing.T) {
	var mu sync.Mutex
	balance := map[string]int{}
	d := NewSizedHooks(0, 0, 0, func(room string) {
		mu.Lock()
		balance[room]++
		mu.Unlock()
	}, func(room string) {
		mu.Lock()
		balance[room]--
		mu.Unlock()
	})
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ref := Ref{Slot: uint32(i), Gen: 1}
			for n := 0; n < 50; n++ {
				name := string(rune('a' + n%4))
				if err := d.Join(name, ref); err != nil {
					t.Errorf("join: %v", err)
					return
				}
				d.Leave(name, ref)
			}
		}(i)
	}
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	for name, n := range balance {
		if n != 0 {
			t.Fatalf("room %s hook balance = %d", name, n)
		}
	}
	for _, hub := range d.hubs {
		if n := hub.Size(); n != 0 {
			t.Fatalf("retained rooms = %d", n)
		}
	}
}

func TestSnapshotDoesNotAlias(t *testing.T) {
	d := New(0)
	ref := Ref{Slot: 1, Gen: 1}
	_ = d.Join("a", ref)
	snap := d.SnapshotInto("a", nil)
	snap[0] = Ref{Slot: 99}
	if got := d.SnapshotInto("a", nil); got[0] != ref {
		t.Fatalf("snapshot aliases internal state: %v", got)
	}
}

func TestRoomNamesCallbackMayJoin(t *testing.T) {
	d := New(0)
	ref := Ref{Slot: 1, Gen: 1}
	other := Ref{Slot: 2, Gen: 1}
	_ = d.Join("a", ref)

	// The callback runs without the directory lock, so it may mutate the
	// directory. Holding the lock here would deadlock this test.
	d.RoomNames(ref, func(name string) bool {
		if err := d.Join(name, other); err != nil {
			t.Errorf("Join in callback: %v", err)
		}
		return true
	})
	if n := d.Size("a"); n != 2 {
		t.Fatalf("room size = %d, want 2", n)
	}
}

func TestRoomNamesStops(t *testing.T) {
	d := New(0)
	ref := Ref{Slot: 1, Gen: 1}
	for _, name := range []string{"a", "b", "c"} {
		_ = d.Join(name, ref)
	}
	seen := 0
	d.RoomNames(ref, func(string) bool {
		seen++
		return false
	})
	if seen != 1 {
		t.Fatalf("callback ran %d times, want 1", seen)
	}
}
