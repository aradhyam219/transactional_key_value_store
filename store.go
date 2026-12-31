// Package kvstore provides a concurrent, transactional in-memory key-value store with optional per-key TTLs.
package kvstore

import (
	"errors"
	"sync"
	"time"
)

// ErrInvalidTTL is returned by SetTTL for a non-positive TTL; the key is left unchanged.
var ErrInvalidTTL = errors.New("kvstore: invalid TTL")

// ErrNilUpdateFunc is returned by Store.Update for a nil callback.
var ErrNilUpdateFunc = errors.New("kvstore: nil update function")

type entry struct {
	value     string
	expiresAt time.Time
	hasExpiry bool
}

func (e entry) expired(now time.Time) bool {
	return e.hasExpiry && !now.Before(e.expiresAt)
}

type pendingChange struct {
	entry
	deleted bool
}

// Store is a concurrent in-memory key-value store. The zero value is ready to use; do not copy a Store after first use.
type Store struct {
	mu      sync.RWMutex
	entries map[string]entry
	now     func() time.Time
}

// NewWithClock returns a Store using now for expiry times; nil means time.Now.
// now may be called concurrently, must be safe for concurrent use, and must not call back into the Store.
func NewWithClock(now func() time.Time) *Store {
	return &Store{entries: make(map[string]entry), now: now}
}

// clock must be called with s.mu held (read or write).
func (s *Store) clock() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
}

// put stores e under key, initializing the map. Caller must hold s.mu for writing.
func (s *Store) put(key string, e entry) {
	if s.entries == nil {
		s.entries = make(map[string]entry)
	}
	s.entries[key] = e
}

// Get returns the value for key. Expired entries are reported as not found.
func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	e, ok := s.entries[key]
	if !ok || !e.hasExpiry {
		return e.value, ok
	}
	if e.expired(s.clock()) {
		return "", false
	}
	return e.value, true
}

// Set stores value under key, clearing any TTL.
func (s *Store) Set(key, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.put(key, entry{value: value})
}

// Delete removes key, if present.
func (s *Store) Delete(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.entries, key)
}

// SetTTL stores value under key, expiring at now+ttl. A non-positive ttl returns ErrInvalidTTL and leaves key unchanged.
func (s *Store) SetTTL(key, value string, ttl time.Duration) error {
	if ttl <= 0 {
		return ErrInvalidTTL
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.put(key, entry{value: value, expiresAt: s.clock().Add(ttl), hasExpiry: true})
	return nil
}

// PurgeExpired removes expired entries and returns how many were removed.
func (s *Store) PurgeExpired() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.clock()
	removed := 0
	for key, e := range s.entries {
		if e.expired(now) {
			delete(s.entries, key)
			removed++
		}
	}
	return removed
}

// Update runs fn in a transaction serialized against all other Store operations by the store's single RWMutex, held for writing throughout.
//
// The clock is sampled exactly once at the start; all expiry decisions in the transaction use that instant.
// Tx writes are visible within the transaction. A nil error commits atomically; a non-nil error discards pending writes; a panic discards them and propagates after unlocking.
// fn must use only the Tx (calling Store methods would deadlock), from a single goroutine.
func (s *Store) Update(fn func(*Tx) error) error {
	if fn == nil {
		return ErrNilUpdateFunc
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	state := &txState{store: s, now: s.clock(), active: true}
	defer func() { // runs before unlock (LIFO), also on panic
		state.active = false
		state.pending = nil
		state.store = nil
	}()

	if err := fn(&Tx{state: state}); err != nil {
		return err
	}
	for key, p := range state.pending {
		if p.deleted {
			delete(s.entries, key)
		} else {
			s.put(key, p.entry)
		}
	}
	return nil
}

// Tx is a handle to a transaction created by Store.Update. It is valid only during the callback and only in the goroutine running it; copies share the same state. Every method panics on a zero, nil, or inactive (post-callback) Tx.
type Tx struct {
	state *txState
}

type txState struct {
	store   *Store
	now     time.Time
	pending map[string]pendingChange
	active  bool
}

func (tx *Tx) stateOrPanic() *txState {
	if tx == nil || tx.state == nil || !tx.state.active {
		panic("kvstore: inactive transaction")
	}
	return tx.state
}

func (st *txState) pendingForWrite() map[string]pendingChange {
	if st.pending == nil {
		st.pending = make(map[string]pendingChange)
	}
	return st.pending
}

// Get returns the value for key, reflecting this transaction's writes and deletes; expiry uses the transaction-start instant.
func (tx *Tx) Get(key string) (string, bool) {
	st := tx.stateOrPanic()

	if p, ok := st.pending[key]; ok {
		if p.deleted || p.expired(st.now) {
			return "", false
		}
		return p.value, true
	}
	e, ok := st.store.entries[key]
	if !ok || e.expired(st.now) {
		return "", false
	}
	return e.value, true
}

// Set stores value under key in the transaction, clearing any TTL.
func (tx *Tx) Set(key, value string) {
	st := tx.stateOrPanic()
	st.pendingForWrite()[key] = pendingChange{entry: entry{value: value}}
}

// Delete removes key in the transaction.
func (tx *Tx) Delete(key string) {
	st := tx.stateOrPanic()
	st.pendingForWrite()[key] = pendingChange{deleted: true}
}

// SetTTL stores value under key in the transaction, expiring at transaction-start+ttl. A non-positive ttl returns ErrInvalidTTL and leaves key unchanged in the transaction.
func (tx *Tx) SetTTL(key, value string, ttl time.Duration) error {
	st := tx.stateOrPanic()
	if ttl <= 0 {
		return ErrInvalidTTL
	}
	st.pendingForWrite()[key] = pendingChange{
		entry: entry{value: value, expiresAt: st.now.Add(ttl), hasExpiry: true},
	}
	return nil
}
