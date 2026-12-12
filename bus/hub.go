package bus

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"net"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Handler receives one decoded frame from a subscribed room. The Frame and its
// payload are valid only for the call; a handler that retains either must copy.
type Handler func(Frame)

// Hub owns one TCP connection per Redis endpoint. A hub can publish, subscribe
// to rooms, or both. A hub with no addresses is nil and every method is a no-op.
type Hub struct {
	addrs   []string
	shards  []*shard
	nodeID  uint16
	stop    chan struct{}
	started atomic.Bool
	close   sync.Once
	wg      sync.WaitGroup

	internMu sync.Mutex
	interned map[string]string
}

// New returns a hub for the comma-separated Redis addresses. An empty address
// list returns a nil hub. nodeID is stamped on every frame this hub publishes;
// use 0 for a service that is not a realtime process. handler may be nil for a
// publish-only hub.
func New(addrs string, nodeID uint16, handler Handler) (*Hub, error) {
	parsed, err := parseAddrs(addrs)
	if err != nil {
		return nil, err
	}
	if len(parsed) == 0 {
		return nil, nil
	}
	if nodeID == 0 {
		nodeID = randomNodeID()
	}
	addrsList := make([]string, len(parsed))
	for i, endpoint := range parsed {
		addrsList[i] = endpoint.raw
	}
	h := &Hub{
		addrs:    addrsList,
		nodeID:   nodeID,
		stop:     make(chan struct{}),
		interned: make(map[string]string),
	}
	h.shards = make([]*shard, len(parsed))
	for i, endpoint := range parsed {
		h.shards[i] = &shard{
			network:     endpoint.network,
			addr:        endpoint.addr,
			hub:         h,
			rooms:       make(map[string]struct{}),
			roomWake:    make(chan struct{}, 1),
			publishWake: make(chan struct{}, 1),
			maxPending:  1 << 16,
		}
		if handler != nil {
			h.shards[i].handler.Store(handler)
		}
	}
	return h, nil
}

// NewPublisher returns a publish-only hub. Its frames carry origin 0, the
// origin of a service that owns rows but not sockets.
func NewPublisher(addrs string) (*Hub, error) {
	h, err := New(addrs, 0, nil)
	if err != nil || h == nil {
		return h, err
	}
	h.nodeID = 0
	return h, nil
}

// NodeID reports the id stamped on frames from this hub.
func (h *Hub) NodeID() uint16 {
	if h == nil {
		return 0
	}
	return h.nodeID
}

// Addrs reports the Redis endpoints in shard order.
func (h *Hub) Addrs() []string {
	if h == nil {
		return nil
	}
	return append([]string(nil), h.addrs...)
}

// Start opens the connections. It returns immediately; each shard reconnects
// on its own.
func (h *Hub) Start() {
	if h == nil || h.started.Swap(true) {
		return
	}
	for _, sh := range h.shards {
		h.wg.Add(1)
		go func(s *shard) {
			defer h.wg.Done()
			s.run(h.stop)
		}(sh)
	}
}

// Close stops the shard loops and waits for them to leave. It is safe to call
// more than once.
func (h *Hub) Close() {
	if h == nil {
		return
	}
	h.close.Do(func() { close(h.stop) })
	h.wg.Wait()
}

// SetHandler replaces the ingest handler. Call it before Start; a hub created
// with a nil handler can bind the reactor after the reactor exists.
func (h *Hub) SetHandler(handler Handler) {
	if h == nil {
		return
	}
	for _, sh := range h.shards {
		if handler != nil {
			sh.handler.Store(handler)
		}
	}
}

// Subscribe asks Redis for one room. The first local socket joining the room
// calls this; repeating it is free.
func (h *Hub) Subscribe(room string) {
	if h == nil || room == "" {
		return
	}
	h.shardFor(room).subscribe(room)
}

// Unsubscribe drops one room after its last local socket leaves.
func (h *Hub) Unsubscribe(room string) {
	if h == nil || room == "" {
		return
	}
	h.shardFor(room).unsubscribe(room)
	h.forget(room)
}

// Publish sends frames in one shard batch. It never blocks; a full shard queue
// drops and counts the frame, because the durable row repairs it on reconnect.
func (h *Hub) Publish(frames []Frame) {
	if h == nil || len(frames) == 0 {
		return
	}
	if len(h.shards) == 1 {
		h.shards[0].publishBatch(frames)
		return
	}
	grouped := make([][]Frame, len(h.shards))
	for _, frame := range frames {
		if frame.Room == "" {
			continue
		}
		index := int(fnv32(frame.Room)) % len(h.shards)
		grouped[index] = append(grouped[index], frame)
	}
	for i, group := range grouped {
		if len(group) > 0 {
			h.shards[i].publishBatch(group)
		}
	}
}

// PublishOne sends one frame.
func (h *Hub) PublishOne(f Frame) {
	if h == nil || f.Room == "" {
		return
	}
	h.shardFor(f.Room).publishBatch([]Frame{f})
}

// Dropped reports how many frames were discarded because a shard queue was
// full. It is a metric, not an error path.
func (h *Hub) Dropped() uint64 {
	if h == nil {
		return 0
	}
	var total uint64
	for _, sh := range h.shards {
		total += sh.dropped.Load()
	}
	return total
}

func (h *Hub) shardFor(room string) *shard {
	if len(h.shards) == 1 {
		return h.shards[0]
	}
	return h.shards[int(fnv32(room))%len(h.shards)]
}

// internBytes looks up a borrowed room without allocating a string on the warm
// path. A miss stores the copied string.
func (h *Hub) internBytes(room []byte) string {
	h.internMu.Lock()
	if value, ok := h.interned[string(room)]; ok {
		h.internMu.Unlock()
		return value
	}
	value := string(room)
	h.interned[value] = value
	h.internMu.Unlock()
	return value
}

func (h *Hub) forget(room string) {
	h.internMu.Lock()
	delete(h.interned, room)
	h.internMu.Unlock()
}

type endpoint struct {
	network string
	addr    string
	raw     string
}

func parseAddrs(raw string) ([]endpoint, error) {
	parts := strings.Split(raw, ",")
	out := make([]endpoint, 0, len(parts))
	for _, part := range parts {
		raw := strings.TrimSpace(part)
		if raw == "" {
			continue
		}
		part = raw
		switch {
		case strings.HasPrefix(part, "unix://"):
			path := strings.TrimPrefix(part, "unix://")
			out = append(out, endpoint{network: "unix", addr: path, raw: path})
		case strings.HasPrefix(part, "/"):
			out = append(out, endpoint{network: "unix", addr: part, raw: part})
		case strings.Contains(part, "://"):
			parsed, err := url.Parse(part)
			if err != nil {
				return nil, err
			}
			if parsed.Host == "" {
				return nil, errors.New("bus: redis address has no host")
			}
			out = append(out, endpoint{network: "tcp", addr: parsed.Host, raw: parsed.Host})
		default:
			out = append(out, endpoint{network: "tcp", addr: part, raw: part})
		}
	}
	return out, nil
}

func randomNodeID() uint16 {
	var buf [2]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return uint16(time.Now().UnixNano()) | 1
	}
	id := binary.BigEndian.Uint16(buf[:])
	if id == 0 {
		id = 1
	}
	return id
}

// fnv32 is FNV-1a, the same hash encryl uses for event ids.
func fnv32(value string) uint32 {
	const (
		offset = 2166136261
		prime  = 16777619
	)
	hash := uint32(offset)
	for i := 0; i < len(value); i++ {
		hash ^= uint32(value[i])
		hash *= prime
	}
	return hash
}

type commandKind uint8

const (
	cmdSubscribe commandKind = iota + 1
	cmdUnsubscribe
)

type command struct {
	kind commandKind
	room string
}

// shard owns two connections to one Redis endpoint. A connection in subscribe
// mode may not publish in RESP2, so subscription and publishing each get their
// own socket.
type shard struct {
	network    string
	addr       string
	handler    atomic.Value
	hub        *Hub
	maxPending int

	mu          sync.Mutex
	rooms       map[string]struct{}
	roomPending []command
	outbox      []Frame
	roomWake    chan struct{}
	publishWake chan struct{}
	dropped     atomic.Uint64
}

func (s *shard) subscribe(room string) {
	s.mu.Lock()
	if _, ok := s.rooms[room]; ok {
		s.mu.Unlock()
		return
	}
	s.rooms[room] = struct{}{}
	s.roomPending = append(s.roomPending, command{kind: cmdSubscribe, room: room})
	s.mu.Unlock()
	s.signalRoom()
}

func (s *shard) unsubscribe(room string) {
	s.mu.Lock()
	if _, ok := s.rooms[room]; !ok {
		s.mu.Unlock()
		return
	}
	delete(s.rooms, room)
	s.roomPending = append(s.roomPending, command{kind: cmdUnsubscribe, room: room})
	s.mu.Unlock()
	s.signalRoom()
}

func (s *shard) publishBatch(frames []Frame) {
	if len(frames) == 0 {
		return
	}
	s.mu.Lock()
	for _, f := range frames {
		if f.Room == "" {
			continue
		}
		if len(s.outbox) >= s.maxPending {
			s.dropped.Add(1)
			continue
		}
		s.outbox = append(s.outbox, Frame{
			Op:      f.Op,
			Origin:  f.Origin,
			EventID: f.EventID,
			Room:    f.Room,
			Payload: append([]byte(nil), f.Payload...),
		})
	}
	s.mu.Unlock()
	s.signalPublish()
}

func (s *shard) signalRoom() {
	select {
	case s.roomWake <- struct{}{}:
	default:
	}
}

func (s *shard) signalPublish() {
	select {
	case s.publishWake <- struct{}{}:
	default:
	}
}

func (s *shard) run(stop <-chan struct{}) {
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		s.runLoop(stop, true)
	}()
	go func() {
		defer wg.Done()
		s.runLoop(stop, false)
	}()
	wg.Wait()
}

func (s *shard) runLoop(stop <-chan struct{}, subscribe bool) {
	backoff := 50 * time.Millisecond
	for {
		select {
		case <-stop:
			return
		default:
		}
		conn, err := net.DialTimeout(s.network, s.addr, 3*time.Second)
		if err != nil {
			if !sleep(stop, backoff) {
				return
			}
			if backoff < 2*time.Second {
				backoff *= 2
			}
			continue
		}
		backoff = 50 * time.Millisecond
		if subscribe {
			err = s.serveSubscriptions(conn, stop)
		} else {
			err = s.servePublishes(conn, stop)
		}
		_ = conn.Close()
		if err != nil && !sleep(stop, 100*time.Millisecond) {
			return
		}
	}
}

func (s *shard) serveSubscriptions(conn net.Conn, stop <-chan struct{}) error {
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		s.read(conn)
	}()

	// A reconnect starts from the current room set. Room changes queued while
	// the connection was down are already reflected in s.rooms.
	s.mu.Lock()
	live := make(map[string]struct{}, len(s.rooms))
	var buf []byte
	for room := range s.rooms {
		live[room] = struct{}{}
		buf = appendCommand(buf, "SUBSCRIBE", room)
	}
	s.roomPending = nil
	s.mu.Unlock()
	if len(buf) > 0 {
		if err := writeAll(conn, buf); err != nil {
			return err
		}
	}

	for {
		select {
		case <-stop:
			return nil
		case <-readerDone:
			return errors.New("bus: redis connection closed")
		case <-s.roomWake:
			s.mu.Lock()
			pending := s.roomPending
			s.roomPending = nil
			s.mu.Unlock()
			if len(pending) == 0 {
				continue
			}
			buf := make([]byte, 0, 32*len(pending))
			for _, cmd := range pending {
				switch cmd.kind {
				case cmdSubscribe:
					if _, ok := live[cmd.room]; ok {
						continue
					}
					live[cmd.room] = struct{}{}
					buf = appendCommand(buf, "SUBSCRIBE", cmd.room)
				case cmdUnsubscribe:
					if _, ok := live[cmd.room]; !ok {
						continue
					}
					delete(live, cmd.room)
					buf = appendCommand(buf, "UNSUBSCRIBE", cmd.room)
				}
			}
			if len(buf) == 0 {
				continue
			}
			if err := writeAll(conn, buf); err != nil {
				return err
			}
		}
	}
}

func (s *shard) servePublishes(conn net.Conn, stop <-chan struct{}) error {
	// Frames queued while the connection was down are stale for live delivery.
	s.mu.Lock()
	s.outbox = nil
	s.mu.Unlock()
	for {
		select {
		case <-stop:
			return nil
		case <-s.publishWake:
			s.mu.Lock()
			frames := s.outbox
			s.outbox = nil
			s.mu.Unlock()
			if len(frames) == 0 {
				continue
			}
			buf := make([]byte, 0, 64*len(frames))
			for _, frame := range frames {
				encoded, err := AppendFrame(nil, frame)
				if err != nil {
					continue
				}
				buf = appendPublish(buf, frame.Room, encoded)
			}
			if len(buf) == 0 {
				continue
			}
			if err := writeAll(conn, buf); err != nil {
				return err
			}
		}
	}
}

func (s *shard) read(conn net.Conn) {
	r := newRESPReader(conn)
	for {
		value, err := r.readValue()
		if err != nil {
			return
		}
		parts, ok := value.([]any)
		if !ok || len(parts) != 3 {
			continue
		}
		kind, _ := parts[0].([]byte)
		if string(kind) != "message" {
			continue
		}
		channelBytes, _ := parts[1].([]byte)
		channel := string(channelBytes)
		payload, _ := parts[2].([]byte)
		var frame Frame
		if err := DecodeFrameIntern(payload, &frame, s.hub.internBytes); err != nil {
			continue
		}
		if frame.Room != channel {
			continue
		}
		if handler, ok := s.handler.Load().(Handler); ok {
			handler(frame)
		}
	}
}

func writeAll(conn net.Conn, buf []byte) error {
	_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	for len(buf) > 0 {
		n, err := conn.Write(buf)
		if err != nil {
			return err
		}
		buf = buf[n:]
	}
	return nil
}

func sleep(stop <-chan struct{}, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-stop:
		return false
	case <-timer.C:
		return true
	}
}
