package fsm

import (
	"sync"

	fsmv1 "github.com/ampbase-io/fsm/gen/fsm/v1"
)

// storedObject is an object as storage has it: what a read answers, or an acknowledged write leaves.
type storedObject struct {
	body []byte
	etag string
}

// knownObjects is what an acquisition knows of its run's manifest and lock, so that the owner can write
// over the one and delete the other without reading it first. It is no authority on what is stored: an
// If-Match under a known ETag asks storage whether it still holds, and who is refused has to read.
//
// A known manifest is kept whole and with its ETag, so an ETag that matches says that what the write was
// worked out from is what it replaces. That is so where an ETag is a hash of the body and comes back with
// it, too, and none of a run's manifests does come back (docs/notes/etag-aba-audit.md).
//
// Each is taken by whoever uses it, and is known again only once a write of it is acknowledged or it is
// read: after a write that storage refused or did not answer, the next one reads.
type knownObjects struct {
	mu       sync.Mutex
	manifest storedObject
	retired  bool // the acquisition has no write to come, so no manifest is known again
	lockKey  string
	lockETag string
}

func (k *knownObjects) knowManifest(stored storedObject) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if !k.retired {
		k.manifest = stored
	}
}

// retire forgets the manifest for good: a caller may keep the run, and the acquisition with it, long after
// the lease has gone. The lock's ETag stays, for the cleanup of a run that finished.
func (k *knownObjects) retire() {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.manifest, k.retired = storedObject{}, true
}

// takeManifest returns the manifest and its ETag, or nil when it is not known.
func (a *acquisition) takeManifest() (*fsmv1.RunManifest, string) {
	a.mu.Lock()
	stored := a.manifest
	a.manifest = storedObject{}
	a.mu.Unlock()

	if stored.etag == "" {
		return nil, ""
	}
	manifest, err := parseManifest(a.version, stored.body)
	if err != nil {
		return nil, ""
	}
	return manifest, stored.etag
}

func (k *knownObjects) knowLock(key, etag string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.lockKey, k.lockETag = key, etag
}

// takeLock returns the ETag of the run's lock, or nothing when no lock is known under key.
func (k *knownObjects) takeLock(key string) string {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.lockKey != key {
		return ""
	}
	etag := k.lockETag
	k.lockKey, k.lockETag = "", ""
	return etag
}
