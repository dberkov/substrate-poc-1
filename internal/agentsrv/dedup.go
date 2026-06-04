package agentsrv

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"sync"
)

// registry deduplicates concurrent or repeated runs for the same
// (sessionID, input) pair. The first caller computes; later callers either
// join the in-flight wait or hit the cached result.
//
// Entries are never evicted — the lifetime is the actor process. That's
// intentional: gVisor snapshots preserve this map across suspend/resume so a
// broker reconnecting after a wake-up can fetch the same answer cheaply.
type registry struct {
	mu      sync.Mutex
	entries map[string]*entry
}

type entry struct {
	done   chan struct{}
	result string
	errMsg string
}

func newRegistry() *registry {
	return &registry{entries: make(map[string]*entry)}
}

// getOrCreate returns the entry for key. isNew is true iff this call created
// it, in which case the caller is responsible for eventually invoking
// complete(). Any concurrent caller for the same key gets isNew=false and
// should wait().
func (r *registry) getOrCreate(key string) (e *entry, isNew bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.entries[key]; ok {
		return existing, false
	}
	e = &entry{done: make(chan struct{})}
	r.entries[key] = e
	return e, true
}

// complete fills the result and unblocks all waiters. Safe to call only once
// per entry (the creator).
func (e *entry) complete(result, errMsg string) {
	e.result = result
	e.errMsg = errMsg
	close(e.done)
}

// wait blocks until the entry completes or ctx is cancelled. ok is false on
// ctx cancellation.
func (e *entry) wait(ctx context.Context) (result, errMsg string, ok bool) {
	select {
	case <-e.done:
		return e.result, e.errMsg, true
	case <-ctx.Done():
		return "", "", false
	}
}

// dedupKey is the canonical key for (sessionID, input). Short input hash keeps
// keys compact; collisions across distinct inputs in the same session would
// produce wrong cached answers, but 8 bytes (64 bits) is comfortably safe at
// POC scale.
func dedupKey(sessionID, input string) string {
	sum := sha256.Sum256([]byte(input))
	return sessionID + ":" + hex.EncodeToString(sum[:8])
}
