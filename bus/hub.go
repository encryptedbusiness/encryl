package bus

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"net"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/encryptedbusiness/encryl/internal/fnv"
)

const (
	maxOutboxFrames = 512
	maxOutboxBytes  = 1 << 20
	maxRoomOps      = 4096
	cmdBatchBytes   = 16 << 10

	stateWant byte = 1
	stateLive byte = 2
	stateDrop byte = 3
)

// Handler receives one decoded frame. The frame's payload aliases a reusable
// read buffer and is valid only for the call.
type Handler func(Frame)

// Hub owns the connections to one Redis deployment. An empty address list
// returns a nil hub whose methods do nothing, which is the bus switched off.
type Hub struct {
	addrs   []string
	shards  []*shard
	nodeID  uint16
	stop    chan struct{}
	started atomic.Bool
	close   sync.Once
	wg      sync.WaitGroup
}

// New returns a hub for a comma-separated Redis address list. nodeID is
// stamped on frames published with origin 0 and is used to drop this
// process's own echo. Pass 0 to draw a random id. handler may be nil for a
// hub that only publishes; a nil handler does not open a subscription connection.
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
	h := &Hub{
		addrs:  make([]string, len(parsed)),
		nodeID: nodeID,
		stop:   make(chan struct{}),
		shards: make([]*shard, len(parsed)),
	}
	for i, endpoint := range parsed {
		h.addrs[i] = endpoint.raw
		h.shards[i] = newShard(h, endpoint)
		if handler != nil {
			h.shards[i].handler.Store(handler)
		}
	}
	return h, nil
}

// NewPublisher returns a publish-only hub. Published frames keep origin 0.
func NewPublisher(addrs string) (*Hub, error) {
	h, err := New(addrs, 0, nil)
	if h == nil {
		return nil, err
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

// Start dials each endpoint. A shard reconnects on its own.
func (h *Hub) Start() {
	if h == nil || !h.started.CompareAndSwap(false, true) {
		return
	}
	subscribe := h.shards[0].handler.Load() != nil
	for _, sh := range h.shards {
		h.wg.Add(1)
		go func(s *shard) {
			defer h.wg.Done()
			s.run(h.stop, subscribe)
		}(sh)
	}
}

// Close stops every shard and waits for it to leave.
func (h *Hub) Close() {
	if h == nil {
		return
	}
	h.close.Do(func() { close(h.stop) })
	h.wg.Wait()
}

// SetHandler installs the ingest handler. Call it before Start.
func (h *Hub) SetHandler(handler Handler) {
	if h == nil || handler == nil {
		return
	}
	for _, sh := range h.shards {
		sh.handler.Store(handler)
	}
}

// Subscribe requests one room. Repeating it is free.
func (h *Hub) Subscribe(room string) {
	if h == nil || room == "" {
		return
	}
	h.shardFor(room).subscribe(room)
}

// Unsubscribe drops one room.
func (h *Hub) Unsubscribe(room string) {
	if h == nil || room == "" {
		return
	}
	h.shardFor(room).unsubscribe(room)
}

// Publish queues frames. It does not block. A shard that is over its byte or
// frame cap drops the frame and counts it.
func (h *Hub) Publish(frames []Frame) {
	if h == nil || len(frames) == 0 {
		return
	}
	if len(h.shards) == 1 {
		h.shards[0].enqueue(frames)
		return
	}
	grouped := make([][]Frame, len(h.shards))
	for i := range frames {
		if frames[i].Room == "" {
			continue
		}
		index := int(fnv.Hash32(frames[i].Room)) % len(h.shards)
		grouped[index] = append(grouped[index], frames[i])
	}
	for i, group := range grouped {
		if len(group) > 0 {
			h.shards[i].enqueue(group)
		}
	}
}

// PublishOne queues one frame.
func (h *Hub) PublishOne(f Frame) {
	if h == nil || f.Room == "" {
		return
	}
	h.shardFor(f.Room).enqueueOne(f)
}

// Dropped reports frames discarded because a shard queue was full.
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
	return h.shards[int(fnv.Hash32(room))%len(h.shards)]
}

func newShard(h *Hub, endpoint endpoint) *shard {
	return &shard{
		hub:      h,
		network:  endpoint.network,
		addr:     endpoint.addr,
		rooms:    make(map[string]byte),
		interned: make(map[string]string),
		roomWake: make(chan struct{}, 1),
		pubWake:  make(chan struct{}, 1),
	}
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
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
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
			if parsed.Scheme != "redis" || parsed.Host == "" || parsed.User != nil {
				return nil, errors.New("bus: unsupported redis address")
			}
			host := parsed.Host
			if parsed.Port() == "" {
				host = net.JoinHostPort(parsed.Hostname(), "6379")
			}
			out = append(out, endpoint{network: "tcp", addr: host, raw: host})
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
		return 1
	}
	return id
}

// shard is one Redis endpoint. Subscriptions and publishes use separate
// connections: a RESP2 connection in subscribe mode cannot publish.
type shard struct {
	hub     *Hub
	network string
	addr    string
	handler atomic.Value

	subMu   sync.Mutex
	rooms   map[string]byte
	pending []roomOp
	resync  bool
	online  bool

	pubMu  sync.Mutex
	out    []byte
	spare  []byte
	frames int

	roomWake chan struct{}
	pubWake  chan struct{}
	dropped  atomic.Uint64
	cmdBuf   []byte

	internMu sync.Mutex
	interned map[string]string
}

type roomOp struct {
	room string
	sub  bool
}

func (s *shard) subscribe(room string)   { s.touch(room, true) }
func (s *shard) unsubscribe(room string) { s.touch(room, false) }

func (s *shard) touch(room string, sub bool) {
	s.subMu.Lock()
	st := s.rooms[room]
	if sub {
		if st == stateWant || st == stateLive {
			s.subMu.Unlock()
			return
		}
		s.rooms[room] = stateWant
	} else if st == 0 {
		s.subMu.Unlock()
		return
	} else {
		s.rooms[room] = stateDrop
	}
	signal := s.note(sub, room)
	s.subMu.Unlock()
	if signal {
		s.wake(s.roomWake)
	}
}

// note records one incremental op. Caller holds subMu. A down connection or a
// long queue drops the op list; the rooms map is rescanned on the next flush.
func (s *shard) note(sub bool, room string) bool {
	if !s.online || s.resync || len(s.pending) >= maxRoomOps {
		s.pending = nil
		s.resync = true
		return s.online
	}
	s.pending = append(s.pending, roomOp{room: room, sub: sub})
	return true
}

func (s *shard) enqueue(frames []Frame) {
	queued := false
	s.pubMu.Lock()
	for i := range frames {
		if s.encode(frames[i]) {
			queued = true
		}
	}
	s.pubMu.Unlock()
	if queued {
		s.wake(s.pubWake)
	}
}

func (s *shard) enqueueOne(f Frame) {
	s.pubMu.Lock()
	queued := s.encode(f)
	s.pubMu.Unlock()
	if queued {
		s.wake(s.pubWake)
	}
}

// encode appends one PUBLISH. Caller holds pubMu.
func (s *shard) encode(f Frame) bool {
	if f.Room == "" {
		return false
	}
	if s.hub.nodeID != 0 && f.Origin == 0 {
		f.Origin = s.hub.nodeID
	}
	if s.frames >= maxOutboxFrames {
		s.dropped.Add(1)
		return false
	}
	start := len(s.out)
	next, err := appendPublish(s.out, f)
	if err != nil || (start > 0 && len(next) > maxOutboxBytes) {
		s.out = s.out[:start]
		s.dropped.Add(1)
		return false
	}
	s.out = next
	s.frames++
	return true
}

func (s *shard) wake(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (s *shard) run(stop <-chan struct{}, subscribe bool) {
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		s.runLoop(stop, false)
	}()
	if subscribe {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.runLoop(stop, true)
		}()
	}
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
		prepareConn(conn)
		if subscribe {
			err = s.serveSubscriptions(conn, stop)
		} else {
			err = s.servePublishes(conn, stop)
		}
		_ = conn.Close()
		if errors.Is(err, errStop) || !sleep(stop, 100*time.Millisecond) {
			return
		}
	}
}

func prepareConn(conn net.Conn) {
	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		return
	}
	_ = tcp.SetKeepAlive(true)
	_ = tcp.SetKeepAlivePeriod(30 * time.Second)
}

func (s *shard) servePublishes(conn net.Conn, stop <-chan struct{}) error {
	done := make(chan struct{})
	go func() {
		defer close(done)
		discard(conn)
	}()
	defer func() {
		_ = conn.Close()
		<-done
	}()
	for {
		select {
		case <-stop:
			return errStop
		case <-done:
			return errors.New("bus: redis connection closed")
		case <-s.pubWake:
			if err := s.flushPub(conn); err != nil {
				return err
			}
		}
	}
}

func (s *shard) flushPub(conn net.Conn) error {
	s.pubMu.Lock()
	buf := s.out
	if s.spare != nil {
		s.out = s.spare[:0]
	} else {
		s.out = nil
	}
	s.spare = nil
	s.frames = 0
	s.pubMu.Unlock()
	if len(buf) == 0 {
		return nil
	}
	err := writeAll(conn, buf)
	s.pubMu.Lock()
	if cap(buf) > cap(s.spare) {
		s.spare = buf[:0]
	}
	s.pubMu.Unlock()
	return err
}

func (s *shard) serveSubscriptions(conn net.Conn, stop <-chan struct{}) error {
	s.prepareConnect()
	defer func() {
		s.subMu.Lock()
		s.online = false
		s.subMu.Unlock()
	}()
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.read(conn)
	}()
	defer func() {
		_ = conn.Close()
		<-done
	}()
	for {
		if err := s.flushSubs(conn); err != nil {
			return err
		}
		select {
		case <-stop:
			return errStop
		case <-done:
			return errors.New("bus: redis connection closed")
		case <-s.roomWake:
		}
	}
}

func (s *shard) prepareConnect() {
	s.subMu.Lock()
	var gone []string
	for room, st := range s.rooms {
		if st == stateDrop {
			gone = append(gone, room)
			delete(s.rooms, room)
			continue
		}
		s.rooms[room] = stateWant
	}
	s.pending = nil
	s.resync = true
	s.online = true
	s.subMu.Unlock()
	for _, room := range gone {
		s.forget(room)
	}
}

func (s *shard) flushSubs(conn net.Conn) error {
	s.subMu.Lock()
	resync := s.resync
	ops := s.pending
	s.pending = nil
	s.resync = false
	var subs, drops []string
	if resync {
		ops = nil
		for room, st := range s.rooms {
			switch st {
			case stateWant:
				subs = append(subs, room)
			case stateDrop:
				drops = append(drops, room)
			}
		}
	}
	s.subMu.Unlock()

	if resync {
		for _, room := range subs {
			if err := s.sendRoom(conn, room, true); err != nil {
				return err
			}
		}
		for _, room := range drops {
			if err := s.sendRoom(conn, room, false); err != nil {
				return err
			}
		}
		return s.flushCmd(conn)
	}
	for _, op := range ops {
		if err := s.sendRoom(conn, op.room, op.sub); err != nil {
			return err
		}
	}
	return s.flushCmd(conn)
}

func (s *shard) sendRoom(conn net.Conn, room string, sub bool) error {
	s.subMu.Lock()
	st := s.rooms[room]
	if sub {
		if st != stateWant {
			s.subMu.Unlock()
			return nil
		}
	} else if st != stateDrop {
		s.subMu.Unlock()
		return nil
	}
	s.subMu.Unlock()

	cmd := "UNSUBSCRIBE"
	if sub {
		cmd = "SUBSCRIBE"
	}
	if err := s.writeSub(conn, cmd, room); err != nil {
		return err
	}
	s.subMu.Lock()
	if sub {
		if s.rooms[room] == stateWant {
			s.rooms[room] = stateLive
		}
		s.subMu.Unlock()
		return nil
	}
	if s.rooms[room] != stateDrop {
		s.subMu.Unlock()
		return nil
	}
	delete(s.rooms, room)
	s.subMu.Unlock()
	s.forget(room)
	return nil
}

func (s *shard) writeSub(conn net.Conn, cmd, room string) error {
	s.cmdBuf = appendCommand(s.cmdBuf, cmd, room)
	if len(s.cmdBuf) < cmdBatchBytes {
		return nil
	}
	err := writeAll(conn, s.cmdBuf)
	s.cmdBuf = s.cmdBuf[:0]
	return err
}

func (s *shard) flushCmd(conn net.Conn) error {
	if len(s.cmdBuf) == 0 {
		return nil
	}
	err := writeAll(conn, s.cmdBuf)
	s.cmdBuf = s.cmdBuf[:0]
	return err
}

func (s *shard) read(conn net.Conn) {
	r := newRESPReader(conn)
	for {
		channel, payload, err := r.nextMessage()
		if err != nil {
			return
		}
		room, ok := roomBytes(payload)
		if !ok || !bytes.Equal(room, channel) {
			continue
		}
		var frame Frame
		if err := DecodeFrameIntern(payload, &frame, s.intern); err != nil {
			continue
		}
		if id := s.hub.nodeID; id != 0 && frame.Origin == id {
			continue
		}
		handler, _ := s.handler.Load().(Handler)
		if handler != nil {
			handler(frame)
		}
	}
}

func (s *shard) intern(room []byte) string {
	s.internMu.Lock()
	defer s.internMu.Unlock()
	if value, ok := s.interned[string(room)]; ok {
		return value
	}
	value := string(room)
	s.interned[value] = value
	return value
}

func (s *shard) forget(room string) {
	s.internMu.Lock()
	delete(s.interned, room)
	s.internMu.Unlock()
}

func discard(conn net.Conn) {
	buf := make([]byte, 32<<10)
	for {
		if _, err := conn.Read(buf); err != nil {
			return
		}
	}
}

func writeAll(conn net.Conn, buf []byte) error {
	if len(buf) == 0 {
		return nil
	}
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

var errStop = errors.New("bus: stopped")
