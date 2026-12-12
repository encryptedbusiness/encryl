// Package room implements the room directory used by Emit.
package room

import (
	"errors"
	"sync"

	connection "github.com/encryptedbusiness/encryl/connslab"
	"github.com/encryptedbusiness/encryl/internal/fnv"
	"github.com/puzpuzpuz/xsync/v4"
)

// ErrLimit is returned when a connection would exceed MaxRoomsPerConn.
var ErrLimit = errors.New("room: membership limit reached")

// Ref identifies a connection on a specific loop.
type Ref = connection.Ref

type roomEntry struct {
	name string
	mu   sync.RWMutex
	refs map[Ref]struct{}
}

const hubCount = 4

// connRooms is the compact per-connection membership record. Most connections
// join one or two rooms; a slice is much smaller than a map.
type connRooms struct {
	rooms []*roomEntry
}

// Directory owns room membership. The room map is lock-free for reads; each
// room entry has its own lock, so unrelated rooms do not contend.
type Directory struct {
	hubs []*xsync.Map[string, *roomEntry]

	mu           sync.Mutex
	members      map[Ref]connRooms
	slots        []connRooms
	slotCapacity int
	perLoop      uint32
	memberships  int
	maxPerConn   int

	// onFirst runs once when a room goes from zero members to one. onLast runs
	// once when the last member leaves. Both run off the directory locks.
	// hookMu orders those edges. hooked is nil until a callback is set, so a
	// directory with no hooks adds nothing to the per-room record.
	onFirst func(room string)
	onLast  func(room string)
	hookMu  sync.Mutex
	hooked  map[*roomEntry]struct{}
}

// New returns a directory. maxPerConn <= 0 disables the per-connection limit.
func newHubs(n int) []*xsync.Map[string, *roomEntry] {
	if n < 1 {
		n = 1
	}
	hubs := make([]*xsync.Map[string, *roomEntry], n)
	for i := range hubs {
		hubs[i] = xsync.NewMap[string, *roomEntry]()
	}
	return hubs
}

func New(maxPerConn int) *Directory {
	return &Directory{
		hubs:       newHubs(hubCount),
		members:    make(map[Ref]connRooms),
		maxPerConn: maxPerConn,
	}
}

// NewSized uses a dense per-slot membership table. It is the production
// constructor: one slice header per connection is smaller than a map entry.
func NewSized(maxPerConn int, perLoop uint32, maxSlots int) *Directory {
	if perLoop == 0 || maxSlots <= 0 {
		return New(maxPerConn)
	}
	return NewSizedHooks(maxPerConn, perLoop, maxSlots, nil, nil)
}

// NewSizedHooks is NewSized with first-join and last-leave callbacks. A caller
// uses it to mirror room membership to an external subscriber without polling
// the directory.
func NewSizedHooks(maxPerConn int, perLoop uint32, maxSlots int, onFirst, onLast func(room string)) *Directory {
	if perLoop == 0 || maxSlots <= 0 {
		d := New(maxPerConn)
		d.onFirst = onFirst
		d.onLast = onLast
		return d
	}
	return &Directory{
		hubs:         newHubs(hubCount),
		members:      make(map[Ref]connRooms),
		slotCapacity: maxSlots,
		perLoop:      perLoop,
		maxPerConn:   maxPerConn,
		onFirst:      onFirst,
		onLast:       onLast,
	}
}

func (d *Directory) hub(name string) *xsync.Map[string, *roomEntry] {
	if len(d.hubs) == 1 {
		return d.hubs[0]
	}
	return d.hubs[int(fnv.Hash32(name))%len(d.hubs)]
}

func (d *Directory) slotIndex(ref Ref) (int, bool) {
	if d.slots == nil || d.perLoop == 0 {
		return 0, false
	}
	idx := int(ref.Loop)*int(d.perLoop) + int(ref.Slot)
	return idx, idx >= 0 && idx < len(d.slots)
}

func (d *Directory) ensureSlots() {
	if d.slots == nil && d.slotCapacity > 0 {
		d.slots = make([]connRooms, d.slotCapacity)
	}
}

func (d *Directory) member(ref Ref) connRooms {
	if idx, ok := d.slotIndex(ref); ok {
		return d.slots[idx]
	}
	return d.members[ref]
}

func (d *Directory) setMember(ref Ref, set connRooms) {
	d.ensureSlots()
	if idx, ok := d.slotIndex(ref); ok {
		d.slots[idx] = set
		return
	}
	d.members[ref] = set
}

func (d *Directory) deleteMember(ref Ref) {
	if idx, ok := d.slotIndex(ref); ok {
		d.slots[idx] = connRooms{}
		return
	}
	delete(d.members, ref)
}

func (d *Directory) room(name string) (entry *roomEntry, created bool) {
	hub := d.hub(name)
	if entry, ok := hub.Load(name); ok {
		return entry, false
	}
	createdEntry := &roomEntry{name: name, refs: make(map[Ref]struct{}, 4)}
	entry, loaded := hub.LoadOrStore(name, createdEntry)
	return entry, !loaded
}

func roomIndex(rooms []*roomEntry, name string) int {
	for i, room := range rooms {
		if room.name == name {
			return i
		}
	}
	return -1
}

func (d *Directory) claim(entry *roomEntry) bool {
	actual, ok := d.hub(entry.name).Compute(entry.name, func(old *roomEntry, loaded bool) (*roomEntry, xsync.ComputeOp) {
		if loaded && old == entry {
			return old, xsync.CancelOp
		}
		if !loaded {
			return entry, xsync.UpdateOp
		}
		return old, xsync.CancelOp
	})
	return ok && actual == entry
}

func (d *Directory) drop(entry *roomEntry) {
	entry.mu.Lock()
	if len(entry.refs) != 0 {
		entry.mu.Unlock()
		return
	}
	d.hub(entry.name).Compute(entry.name, func(old *roomEntry, loaded bool) (*roomEntry, xsync.ComputeOp) {
		if loaded && old == entry {
			return nil, xsync.DeleteOp
		}
		return old, xsync.CancelOp
	})
	entry.mu.Unlock()
}

func (d *Directory) release(entry *roomEntry) {
	if d.hooks() {
		d.syncHook(entry)
	}
	d.drop(entry)
}

// Join adds a connection to a room. Joining twice is not an error.
func (d *Directory) Join(name string, ref Ref) error {
	for {
		entry, created := d.room(name)

		d.mu.Lock()
		set := d.member(ref)
		if roomIndex(set.rooms, name) >= 0 {
			d.mu.Unlock()
			if created {
				d.drop(entry)
			}
			return nil
		}
		if d.maxPerConn > 0 && len(set.rooms) >= d.maxPerConn {
			d.mu.Unlock()
			if created {
				d.drop(entry)
			}
			return ErrLimit
		}

		entry.mu.Lock()
		_, present := entry.refs[ref]
		if !present {
			entry.refs[ref] = struct{}{}
		}
		first := !present && len(entry.refs) == 1
		if !d.claim(entry) {
			if !present {
				delete(entry.refs, ref)
			}
			entry.mu.Unlock()
			d.mu.Unlock()
			continue
		}
		entry.mu.Unlock()

		set.rooms = append(set.rooms, entry)
		d.setMember(ref, set)
		d.memberships++
		d.mu.Unlock()
		if first && d.hooks() {
			d.syncHook(entry)
		}
		return nil
	}
}

// Leave removes a connection from a room. Leaving a room it is not in is not
// an error.
func (d *Directory) Leave(name string, ref Ref) {
	d.mu.Lock()
	set := d.member(ref)
	idx := roomIndex(set.rooms, name)
	if idx < 0 {
		d.mu.Unlock()
		return
	}
	entry := set.rooms[idx]
	set.rooms = append(set.rooms[:idx], set.rooms[idx+1:]...)
	if len(set.rooms) == 0 {
		d.deleteMember(ref)
	} else {
		d.setMember(ref, set)
	}
	d.memberships--
	d.mu.Unlock()

	entry.mu.Lock()
	delete(entry.refs, ref)
	empty := len(entry.refs) == 0
	entry.mu.Unlock()
	if empty {
		d.release(entry)
	}
}

// RemoveConn removes every membership for a connection. It is called from the
// owning loop's close path.
func (d *Directory) RemoveConn(ref Ref) {
	d.mu.Lock()
	set := d.member(ref)
	if len(set.rooms) == 0 {
		d.mu.Unlock()
		return
	}
	rooms := append([]*roomEntry(nil), set.rooms...)
	d.deleteMember(ref)
	d.memberships -= len(rooms)
	d.mu.Unlock()

	for _, entry := range rooms {
		entry.mu.Lock()
		delete(entry.refs, ref)
		empty := len(entry.refs) == 0
		entry.mu.Unlock()
		if empty {
			d.release(entry)
		}
	}
}

func (d *Directory) hooks() bool {
	return d.onFirst != nil || d.onLast != nil
}

// syncHook emits the empty/non-empty edges in order. A leave that lands while
// first-join is still running is delivered after it, not before. Callbacks
// run on the caller's goroutine, which is the connection's loop, and must not
// call Join, Leave, or RemoveConn.
func (d *Directory) syncHook(entry *roomEntry) {
	d.hookMu.Lock()
	defer d.hookMu.Unlock()
	if d.hooked == nil {
		d.hooked = make(map[*roomEntry]struct{})
	}
	for {
		entry.mu.Lock()
		empty := len(entry.refs) == 0
		entry.mu.Unlock()
		_, on := d.hooked[entry]
		if empty {
			if !on {
				return
			}
			delete(d.hooked, entry)
			if d.onLast != nil {
				d.onLast(entry.name)
			}
			continue
		}
		if on {
			return
		}
		d.hooked[entry] = struct{}{}
		if d.onFirst != nil {
			d.onFirst(entry.name)
		}
	}
}

// Counts returns the number of non-empty rooms and total memberships.
func (d *Directory) Counts() (rooms, memberships int) {
	d.mu.Lock()
	memberships = d.memberships
	d.mu.Unlock()

	for _, hub := range d.hubs {
		hub.Range(func(_ string, entry *roomEntry) bool {
			entry.mu.RLock()
			if len(entry.refs) != 0 {
				rooms++
			}
			entry.mu.RUnlock()
			return true
		})
	}
	return rooms, memberships
}
