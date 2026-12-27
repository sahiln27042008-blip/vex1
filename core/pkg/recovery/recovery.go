package recovery

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const claimPrefix = "vex-chk://"

type leaseEntry struct {
	holder    string
	expiresNS int64
}

// ZeroHoldLeases provides strictly time-bounded local locks with passive expiry
// so a hung caller never blocks recovery indefinitely.
type ZeroHoldLeases struct {
	mu     sync.Mutex
	leases map[string]leaseEntry
}

// NewZeroHoldLeases creates a Zero-Hold Lease table.
func NewZeroHoldLeases() *ZeroHoldLeases {
	return &ZeroHoldLeases{leases: make(map[string]leaseEntry)}
}

// Acquire attempts to acquire a time-bounded lease. Expired leases are reclaimed passively.
func (z *ZeroHoldLeases) Acquire(key, holder string, ttl time.Duration) bool {
	if ttl <= 0 {
		ttl = 500 * time.Millisecond
	}
	now := time.Now().UnixNano()
	z.mu.Lock()
	defer z.mu.Unlock()
	if cur, ok := z.leases[key]; ok {
		if cur.expiresNS > now && cur.holder != holder {
			return false
		}
	}
	z.leases[key] = leaseEntry{holder: holder, expiresNS: now + ttl.Nanoseconds()}
	return true
}

// Release frees the lease if held by holder.
func (z *ZeroHoldLeases) Release(key, holder string) {
	z.mu.Lock()
	defer z.mu.Unlock()
	if cur, ok := z.leases[key]; ok && cur.holder == holder {
		delete(z.leases, key)
	}
}

// ClaimCheckStore offloads heavy recovery payloads exceeding maxInlineBytes
// to durable disk blobs and returns a compact X-VEX-Claim-Check pointer.
type ClaimCheckStore struct {
	dir            string
	maxInlineBytes int
	offloadedCount atomic.Uint64
	offloadedBytes atomic.Uint64
}

// NewClaimCheckStore creates a Claim-Check offloader backed by dir.
func NewClaimCheckStore(dir string, maxInlineBytes int) (*ClaimCheckStore, error) {
	if maxInlineBytes <= 0 {
		maxInlineBytes = 64 * 1024
	}
	if dir != "" {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return nil, err
		}
	}
	return &ClaimCheckStore{
		dir:            dir,
		maxInlineBytes: maxInlineBytes,
	}, nil
}

// MaybeOffload returns (claimCheckHeader, inlinePayload, offloaded, err).
// If len(payload) <= maxInlineBytes, it keeps payload inline without disk I/O.
func (c *ClaimCheckStore) MaybeOffload(payload []byte) (string, []byte, bool, error) {
	if c == nil || len(payload) <= c.maxInlineBytes || c.dir == "" {
		return "", payload, false, nil
	}
	sum := sha256.Sum256(payload)
	id := hex.EncodeToString(sum[:])
	path := filepath.Join(c.dir, id+".chk")
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		if err := os.WriteFile(path, payload, 0o640); err != nil {
			return "", nil, false, err
		}
	}
	c.offloadedCount.Add(1)
	c.offloadedBytes.Add(uint64(len(payload)))
	return claimPrefix + id, nil, true, nil
}

// Load retrieves an offloaded payload by X-VEX-Claim-Check pointer.
func (c *ClaimCheckStore) Load(pointer string) ([]byte, error) {
	if c == nil || c.dir == "" {
		return nil, errors.New("claim-check store disabled")
	}
	id := strings.TrimPrefix(pointer, claimPrefix)
	if len(id) != 64 {
		return nil, errors.New("invalid claim-check pointer")
	}
	return os.ReadFile(filepath.Join(c.dir, id+".chk"))
}

// Stats returns (offloadedCount, offloadedBytes).
func (c *ClaimCheckStore) Stats() (uint64, uint64) {
	if c == nil {
		return 0, 0
	}
	return c.offloadedCount.Load(), c.offloadedBytes.Load()
}
