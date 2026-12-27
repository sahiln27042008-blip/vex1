package vexd

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

type AttestMode string

const (
	AttestSync   AttestMode = "sync"
	AttestMerkle AttestMode = "merkle"
)

type Receipt struct {
	Seq             uint64       `json:"seq"`
	PrevReceiptHash string       `json:"prev_receipt_hash"`
	IntentKey       string       `json:"intent_key"`
	Trigger         string       `json:"trigger"`
	Resource        string       `json:"resource"`
	Action          string       `json:"action"`
	Epoch           uint64       `json:"epoch"`
	Status          EffectStatus `json:"status"`
	ReservedCost    uint64       `json:"reserved_cost"`
	ActualCost      uint64       `json:"actual_cost"`
	TimestampNs     int64        `json:"timestamp_ns"`
	NodeID          string       `json:"node_id"`
	SignatureHex    string       `json:"signature_hex"`
	BatchID         uint64       `json:"batch_id,omitempty"`
}

type MerkleProof struct {
	LeafHash  string   `json:"leaf_hash"`
	Seq       uint64   `json:"seq"`
	BatchID   uint64   `json:"batch_id"`
	BatchRoot string   `json:"batch_root"`
	AuditPath []string `json:"audit_path"`
	LeafIndex int      `json:"leaf_index"`
	BatchSig  string   `json:"batch_sig"`
}

type merkleBatch struct {
	id     uint64
	root   string
	sig    string
	leaves []string
	seqs   []uint64
}

func ReceiptHash(r Receipt) []byte {
	payload := fmt.Sprintf("%d|%s|%s|%s|%s|%s|%d|%s|%d|%d|%d|%s",
		r.Seq, r.PrevReceiptHash, r.IntentKey, r.Trigger, r.Resource, r.Action,
		r.Epoch, r.Status, r.ReservedCost, r.ActualCost, r.TimestampNs, r.NodeID)
	sum := sha256.Sum256([]byte(payload))
	return sum[:]
}

func hashPair(a, b []byte) []byte {
	h := sha256.New()
	h.Write(a)
	h.Write(b)
	return h.Sum(nil)
}

func buildMerkleRootAndPaths(leafHashes [][]byte) ([]byte, [][]string) {
	n := len(leafHashes)
	if n == 0 {
		return nil, nil
	}
	paths := make([][]string, n)
	level := make([][]byte, n)
	indices := make([]int, n)
	for i := 0; i < n; i++ {
		level[i] = leafHashes[i]
		indices[i] = i
	}
	for len(level) > 1 {
		if len(level)%2 == 1 {
			level = append(level, level[len(level)-1])
		}
		for i := 0; i < n; i++ {
			sib := indices[i] ^ 1
			paths[i] = append(paths[i], hex.EncodeToString(level[sib]))
			indices[i] = indices[i] / 2
		}
		next := make([][]byte, 0, len(level)/2)
		for j := 0; j < len(level); j += 2 {
			next = append(next, hashPair(level[j], level[j+1]))
		}
		level = next
	}
	return level[0], paths
}

// VerifyMerkleProof verifies a leaf's inclusion in a signed Merkle batch root.
func VerifyMerkleProof(pub ed25519.PublicKey, proof MerkleProof) error {
	rootBytes, err := hex.DecodeString(proof.BatchRoot)
	if err != nil {
		return err
	}
	sigBytes, err := hex.DecodeString(proof.BatchSig)
	if err != nil {
		return err
	}
	if !ed25519.Verify(pub, rootBytes, sigBytes) {
		return errors.New("merkle batch ed25519 signature invalid")
	}
	cur, err := hex.DecodeString(proof.LeafHash)
	if err != nil {
		return err
	}
	idx := proof.LeafIndex
	for _, sibHex := range proof.AuditPath {
		sib, err := hex.DecodeString(sibHex)
		if err != nil {
			return err
		}
		if idx%2 == 0 {
			cur = hashPair(cur, sib)
		} else {
			cur = hashPair(sib, cur)
		}
		idx /= 2
	}
	if hex.EncodeToString(cur) != proof.BatchRoot {
		return errors.New("merkle audit path does not match batch root")
	}
	return nil
}

// Attestor mints hash-chained causal receipts in either sync (per-call Ed25519) or merkle (batched Ed25519) mode.
type Attestor struct {
	mu           sync.Mutex
	priv         ed25519.PrivateKey
	pub          ed25519.PublicKey
	nodeID       string
	lastHash     string
	receipts     []Receipt
	mode         AttestMode
	merkleWindow time.Duration
	merkleSize   int
	pendingIdx   []int
	proofs       map[uint64]MerkleProof
	batchSeq     atomic.Uint64
	stopCh       chan struct{}
	closed       atomic.Bool
}

func NewAttestor(priv ed25519.PrivateKey, opts ...func(*Attestor)) (*Attestor, error) {
	var pub ed25519.PublicKey
	if priv == nil {
		var err error
		pub, priv, err = ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return nil, err
		}
	} else {
		pub = priv.Public().(ed25519.PublicKey)
	}
	h := sha256.Sum256(pub)
	a := &Attestor{
		priv:         priv,
		pub:          pub,
		nodeID:       hex.EncodeToString(h[:8]),
		lastHash:     hex.EncodeToString(make([]byte, 32)),
		mode:         AttestSync,
		merkleWindow: 3 * time.Millisecond,
		merkleSize:   256,
		proofs:       make(map[uint64]MerkleProof),
		stopCh:       make(chan struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(a)
		}
	}
	if a.mode == AttestMerkle {
		go a.merkleLoop()
	}
	return a, nil
}

func WithAttestMode(mode AttestMode, window time.Duration, batchSize int) func(*Attestor) {
	return func(a *Attestor) {
		if mode == AttestMerkle {
			a.mode = AttestMerkle
		}
		if window > 0 {
			a.merkleWindow = window
		}
		if batchSize > 0 {
			a.merkleSize = batchSize
		}
	}
}

func (a *Attestor) Close() {
	if a == nil {
		return
	}
	if a.closed.CompareAndSwap(false, true) {
		close(a.stopCh)
		if a.mode == AttestMerkle {
			a.FlushMerkle()
		}
	}
}

func (a *Attestor) NodeID() string               { return a.nodeID }
func (a *Attestor) PublicKey() ed25519.PublicKey { return a.pub }
func (a *Attestor) PublicKeyHex() string         { return hex.EncodeToString(a.pub) }
func (a *Attestor) MerkleBatchCount() uint64     { return a.batchSeq.Load() }

func (a *Attestor) Mint(intentKey, trigger, resource, action string, epoch uint64, status EffectStatus, reserved, actual uint64) (Receipt, string) {
	a.mu.Lock()
	r := Receipt{
		Seq:             uint64(len(a.receipts) + 1),
		PrevReceiptHash: a.lastHash,
		IntentKey:       intentKey,
		Trigger:         trigger,
		Resource:        resource,
		Action:          action,
		Epoch:           epoch,
		Status:          status,
		ReservedCost:    reserved,
		ActualCost:      actual,
		TimestampNs:     time.Now().UnixNano(),
		NodeID:          a.nodeID,
	}
	hashBytes := ReceiptHash(r)
	hashHex := hex.EncodeToString(hashBytes)
	a.lastHash = hashHex

	if a.mode == AttestSync {
		sig := ed25519.Sign(a.priv, hashBytes)
		r.SignatureHex = hex.EncodeToString(sig)
		a.receipts = append(a.receipts, r)
		a.mu.Unlock()
		return r, hashHex
	}

	idx := len(a.receipts)
	a.receipts = append(a.receipts, r)
	a.pendingIdx = append(a.pendingIdx, idx)
	shouldFlush := len(a.pendingIdx) >= a.merkleSize
	a.mu.Unlock()

	if shouldFlush {
		a.FlushMerkle()
	}
	return r, hashHex
}

func (a *Attestor) FlushMerkle() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.pendingIdx) == 0 {
		return
	}
	indices := a.pendingIdx
	a.pendingIdx = nil

	leaves := make([][]byte, len(indices))
	for i, ridx := range indices {
		leaves[i] = ReceiptHash(a.receipts[ridx])
	}
	root, paths := buildMerkleRootAndPaths(leaves)
	sig := ed25519.Sign(a.priv, root)
	sigHex := hex.EncodeToString(sig)
	rootHex := hex.EncodeToString(root)
	bid := a.batchSeq.Add(1)

	for i, ridx := range indices {
		a.receipts[ridx].BatchID = bid
		a.receipts[ridx].SignatureHex = sigHex
		seq := a.receipts[ridx].Seq
		a.proofs[seq] = MerkleProof{
			LeafHash:  hex.EncodeToString(leaves[i]),
			Seq:       seq,
			BatchID:   bid,
			BatchRoot: rootHex,
			AuditPath: paths[i],
			LeafIndex: i,
			BatchSig:  sigHex,
		}
	}
}

func (a *Attestor) merkleLoop() {
	ticker := time.NewTicker(a.merkleWindow)
	defer ticker.Stop()
	for {
		select {
		case <-a.stopCh:
			return
		case <-ticker.C:
			a.FlushMerkle()
		}
	}
}

func (a *Attestor) ProofForSeq(seq uint64) (MerkleProof, bool) {
	a.FlushMerkle()
	a.mu.Lock()
	defer a.mu.Unlock()
	p, ok := a.proofs[seq]
	return p, ok
}

func (a *Attestor) Receipts() []Receipt {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]Receipt, len(a.receipts))
	copy(out, a.receipts)
	return out
}

// VerifyReceiptChain verifies sequence continuity, SHA256 hash chaining, and Ed25519 signatures.
func VerifyReceiptChain(pub ed25519.PublicKey, receipts []Receipt) error {
	expectedPrev := hex.EncodeToString(make([]byte, 32))
	for i, r := range receipts {
		if r.Seq != uint64(i+1) {
			return fmt.Errorf("receipt seq mismatch at %d: got %d", i, r.Seq)
		}
		if r.PrevReceiptHash != expectedPrev {
			return fmt.Errorf("receipt hash chain broken at seq %d", r.Seq)
		}
		sig, err := hex.DecodeString(r.SignatureHex)
		if err != nil {
			return fmt.Errorf("invalid signature hex at seq %d: %w", r.Seq, err)
		}
		hashBytes := ReceiptHash(r)
		if !ed25519.Verify(pub, hashBytes, sig) {
			return errors.New("ed25519 signature verification failed")
		}
		expectedPrev = hex.EncodeToString(hashBytes)
	}
	return nil
}
