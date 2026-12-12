package bus

import "testing"

// BenchmarkDecodeWarmRoom measures the ingest path before local fan-out: decode
// one frame, intern its room, and look up the room in a warm map. It guards
// against a later change that starts allocating or unmarshalling per event.
func BenchmarkDecodeWarmRoom(b *testing.B) {
	rooms := map[string]int{}
	sh := &shard{interned: make(map[string]string)}
	for _, room := range []string{"prj:one", "usr:one", "ch:one"} {
		rooms[room] = 1
		sh.interned[room] = room
	}
	intern := sh.intern
	frame, err := AppendFrame(nil, Frame{Op: OpEmit, Origin: 1, EventID: 42, Room: "prj:one", Payload: []byte("a small body")})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var f Frame
		if err := DecodeFrameIntern(frame, &f, intern); err != nil {
			b.Fatal(err)
		}
		if rooms[f.Room] == 0 {
			b.Fatal("room missing")
		}
	}
}
