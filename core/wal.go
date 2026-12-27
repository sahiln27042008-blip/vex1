package vexd

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

type WALOp string

const (
	OpReserve          WALOp = "RESERVE"
	OpCommit           WALOp = "COMMIT"
	OpUnknown          WALOp = "UNKNOWN"
	OpReconcileCommit  WALOp = "RECONCILE_COMMIT"
	OpReconcileAbort   WALOp = "RECONCILE_ABORT"
	OpAbort            WALOp = "ABORT"
	OpPartition        WALOp = "PARTITION"
	OpRestore          WALOp = "RESTORE"
	OpReceiptTip       WALOp = "RECEIPT_TIP"
	OpCommittedCompact WALOp = "COMMITTED_COMPACT"
)

type WALRecord struct {
	Op       WALOp  `json:"op"`
	Key      string `json:"key,omitempty"`
	RootID   string `json:"root_id,omitempty"`
	ActorID  string `json:"actor_id,omitempty"`
	Epoch    uint64 `json:"epoch"`
	Reserved uint64 `json:"reserved,omitempty"`
	Actual   uint64 `json:"actual,omitempty"`
	Seq      uint64 `json:"seq,omitempty"`
	Hash     string `json:"hash,omitempty"`
	Trigger  string `json:"trigger,omitempty"`
	Resource string `json:"resource,omitempty"`
	Action   string `json:"action,omitempty"`
}

type WALConfig struct {
	BatchSize    int
	BatchWindow  time.Duration
	SegmentBytes int64
	CompactBytes int64
}

func DefaultWALConfig() WALConfig {
	return WALConfig{
		BatchSize:    64,
		BatchWindow:  350 * time.Microsecond,
		SegmentBytes: 16 * 1024 * 1024,
		CompactBytes: 32 * 1024 * 1024,
	}
}

type walWriteReq struct {
	data []byte
	done chan error
}

type WALMetrics struct {
	SyncCount      int64
	BatchCount     int64
	TotalBatchItems int64
	LastFlushNs    int64
	WriteBytes     int64
	Compactions    int64
}

// WAL is an append-only, group-commit, pre-allocated, fdatasync-backed write-ahead log.
type WAL struct {
	path         string
	cfg          WALConfig
	fileMu       sync.Mutex
	file         *os.File
	writePos     int64
	allocSize    int64
	ch           chan walWriteReq
	stopCh       chan struct{}
	closed       atomic.Bool
	wg           sync.WaitGroup
	syncCount    atomic.Int64
	batchCount   atomic.Int64
	batchItems   atomic.Int64
	lastFlushNs  atomic.Int64
	compactions  atomic.Int64
	compactHook  func() error
	injectSyncErr atomic.Bool
}

// OpenWAL opens (or creates) the WAL file, replays valid committed lines (ignoring pre-allocated zero tail),
// and starts the Group-Commit Writer goroutine.
func OpenWAL(path string, cfgs ...WALConfig) (*WAL, []WALRecord, error) {
	cfg := DefaultWALConfig()
	if len(cfgs) > 0 {
		if cfgs[0].BatchSize > 0 {
			cfg.BatchSize = cfgs[0].BatchSize
		}
		if cfgs[0].BatchWindow > 0 {
			cfg.BatchWindow = cfgs[0].BatchWindow
		}
		if cfgs[0].SegmentBytes > 0 {
			cfg.SegmentBytes = cfgs[0].SegmentBytes
		}
		if cfgs[0].CompactBytes > 0 {
			cfg.CompactBytes = cfgs[0].CompactBytes
		}
	}

	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, nil, fmt.Errorf("mkdir wal dir: %w", err)
		}
	}

	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, nil, fmt.Errorf("open wal: %w", err)
	}

	var records []WALRecord
	var validPos int64
	reader := bufio.NewReaderSize(f, 64*1024)
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			trimmed := bytes.TrimRight(line, "\r\n\x00")
			if len(trimmed) == 0 || line[0] == 0 {
				break
			}
			var rec WALRecord
			if jerr := json.Unmarshal(trimmed, &rec); jerr != nil {
				// Ignore incomplete trailing record after a crash.
				break
			}
			records = append(records, rec)
			validPos += int64(len(line))
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				_ = f.Close()
				return nil, nil, fmt.Errorf("scan wal: %w", err)
			}
			break
		}
	}

	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	allocSize := st.Size()
	if allocSize < validPos+cfg.SegmentBytes {
		target := ((validPos / cfg.SegmentBytes) + 1) * cfg.SegmentBytes
		if err := preallocateFile(f, target); err == nil {
			allocSize = target
		}
	}

	w := &WAL{
		path:      path,
		cfg:       cfg,
		file:      f,
		writePos:  validPos,
		allocSize: allocSize,
		ch:        make(chan walWriteReq, 4096),
		stopCh:    make(chan struct{}),
	}
	w.wg.Add(1)
	go w.groupCommitLoop()
	return w, records, nil
}

func (w *WAL) SetCompactHook(fn func() error) {
	w.fileMu.Lock()
	w.compactHook = fn
	w.fileMu.Unlock()
}

func (w *WAL) SetInjectSyncError(v bool) {
	w.injectSyncErr.Store(v)
}

func (w *WAL) Append(rec WALRecord) error {
	if w == nil {
		return nil
	}
	if w.closed.Load() {
		return errors.New("vex: wal closed")
	}
	data, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("marshal wal record: %w", err)
	}
	data = append(data, '\n')

	req := walWriteReq{
		data: data,
		done: make(chan error, 1),
	}
	select {
	case w.ch <- req:
	case <-w.stopCh:
		return errors.New("vex: wal closed")
	}
	return <-req.done
}

func (w *WAL) groupCommitLoop() {
	defer w.wg.Done()
	batch := make([]walWriteReq, 0, w.cfg.BatchSize)
	var buf bytes.Buffer

	for {
		// Wait for first item or shutdown
		select {
		case req, ok := <-w.ch:
			if !ok {
				return
			}
			batch = append(batch[:0], req)
		case <-w.stopCh:
			// Drain any remaining buffered items before exit
			w.drainRemaining()
			return
		}

		// Coalesce up to BatchSize or BatchWindow
		timer := time.NewTimer(w.cfg.BatchWindow)
	collect:
		for len(batch) < w.cfg.BatchSize {
			select {
			case req, ok := <-w.ch:
				if !ok {
					break collect
				}
				batch = append(batch, req)
			case <-timer.C:
				break collect
			}
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}

		w.flushBatch(batch, &buf)
	}
}

func (w *WAL) drainRemaining() {
	var batch []walWriteReq
	var buf bytes.Buffer
	for {
		select {
		case req := <-w.ch:
			batch = append(batch, req)
		default:
			if len(batch) > 0 {
				w.flushBatch(batch, &buf)
			}
			return
		}
	}
}

func (w *WAL) flushBatch(batch []walWriteReq, buf *bytes.Buffer) {
	buf.Reset()
	for _, r := range batch {
		buf.Write(r.data)
	}
	raw := buf.Bytes()

	t0 := time.Now()
	w.fileMu.Lock()
	var err error
	if w.injectSyncErr.Load() {
		err = errors.New("vex: injected wal sync failure")
	} else {
		if w.writePos+int64(len(raw)) > w.allocSize {
			nextAlloc := w.allocSize + w.cfg.SegmentBytes
			if nextAlloc < w.writePos+int64(len(raw)) {
				nextAlloc = w.writePos + int64(len(raw)) + w.cfg.SegmentBytes
			}
			if perr := preallocateFile(w.file, nextAlloc); perr == nil {
				w.allocSize = nextAlloc
			}
		}
		if _, werr := w.file.WriteAt(raw, w.writePos); werr != nil {
			err = fmt.Errorf("write wal: %w", werr)
		} else if serr := syncData(w.file); serr != nil {
			err = fmt.Errorf("sync wal: %w", serr)
		} else {
			w.writePos += int64(len(raw))
		}
	}
	needCompact := err == nil && w.cfg.CompactBytes > 0 && w.writePos >= w.cfg.CompactBytes && w.compactHook != nil
	hook := w.compactHook
	w.fileMu.Unlock()

	if err == nil {
		w.syncCount.Add(1)
		w.batchCount.Add(1)
		w.batchItems.Add(int64(len(batch)))
		w.lastFlushNs.Store(time.Since(t0).Nanoseconds())
	}

	for _, r := range batch {
		r.done <- err
		close(r.done)
	}

	if needCompact {
		_ = hook()
	}
}

// Compact atomically rewrites the WAL from a live state snapshot:
// temp file -> syncData -> os.Rename -> syncDir -> reopen.
func (w *WAL) Compact(snapshot []WALRecord) error {
	if w == nil {
		return nil
	}
	w.fileMu.Lock()
	defer w.fileMu.Unlock()

	tmpPath := w.path + ".compact.tmp"
	tf, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("open compact tmp: %w", err)
	}
	var newPos int64
	bw := bufio.NewWriterSize(tf, 64*1024)
	for _, rec := range snapshot {
		b, err := json.Marshal(rec)
		if err != nil {
			_ = tf.Close()
			_ = os.Remove(tmpPath)
			return err
		}
		b = append(b, '\n')
		if _, err := bw.Write(b); err != nil {
			_ = tf.Close()
			_ = os.Remove(tmpPath)
			return err
		}
		newPos += int64(len(b))
	}
	if err := bw.Flush(); err != nil {
		_ = tf.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := syncData(tf); err != nil {
		_ = tf.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	_ = tf.Close()

	_ = w.file.Close()
	if err := os.Rename(tmpPath, w.path); err != nil {
		// Reopen original if rename fails
		w.file, _ = os.OpenFile(w.path, os.O_CREATE|os.O_RDWR, 0o644)
		return fmt.Errorf("rename compact wal: %w", err)
	}
	_ = syncDir(filepath.Dir(w.path))

	nf, err := os.OpenFile(w.path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	alloc := ((newPos / w.cfg.SegmentBytes) + 1) * w.cfg.SegmentBytes
	_ = preallocateFile(nf, alloc)
	w.file = nf
	w.writePos = newPos
	w.allocSize = alloc
	w.compactions.Add(1)
	return nil
}

func (w *WAL) Metrics() WALMetrics {
	if w == nil {
		return WALMetrics{}
	}
	w.fileMu.Lock()
	wp := w.writePos
	w.fileMu.Unlock()
	return WALMetrics{
		SyncCount:       w.syncCount.Load(),
		BatchCount:      w.batchCount.Load(),
		TotalBatchItems: w.batchItems.Load(),
		LastFlushNs:     w.lastFlushNs.Load(),
		WriteBytes:      wp,
		Compactions:     w.compactions.Load(),
	}
}

func (w *WAL) Close() error {
	if w == nil || w.file == nil {
		return nil
	}
	if w.closed.CompareAndSwap(false, true) {
		close(w.stopCh)
		w.wg.Wait()
	}
	w.fileMu.Lock()
	defer w.fileMu.Unlock()
	return w.file.Close()
}
