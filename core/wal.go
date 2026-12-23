package vexd

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

type WALOp string

const (
	OpReserve         WALOp = "RESERVE"
	OpCommit          WALOp = "COMMIT"
	OpUnknown         WALOp = "UNKNOWN"
	OpReconcileCommit WALOp = "RECONCILE_COMMIT"
	OpReconcileAbort  WALOp = "RECONCILE_ABORT"
	OpAbort           WALOp = "ABORT"
	OpPartition       WALOp = "PARTITION"
	OpRestore         WALOp = "RESTORE"
)

type WALRecord struct {
	Op       WALOp  `json:"op"`
	Key      string `json:"key,omitempty"`
	RootID   string `json:"root_id,omitempty"`
	Epoch    uint64 `json:"epoch"`
	Reserved uint64 `json:"reserved,omitempty"`
	Actual   uint64 `json:"actual,omitempty"`
}

// WAL is an append-only, fsync-backed write-ahead log.
type WAL struct {
	mu   sync.Mutex
	file *os.File
}

// OpenWAL opens (or creates) the WAL file and replays all valid committed lines.
// A partial trailing line from an unclean crash is safely ignored.
func OpenWAL(path string) (*WAL, []WALRecord, error) {
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, nil, fmt.Errorf("mkdir wal dir: %w", err)
		}
	}

	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, nil, fmt.Errorf("open wal: %w", err)
	}

	var records []WALRecord
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var rec WALRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			// Ignore incomplete trailing record after a crash.
			break
		}
		records = append(records, rec)
	}
	if err := scanner.Err(); err != nil && !errors.Is(err, os.ErrClosed) {
		_ = f.Close()
		return nil, nil, fmt.Errorf("scan wal: %w", err)
	}

	return &WAL{file: f}, records, nil
}

// Append writes a single WALRecord and fsyncs before returning.
func (w *WAL) Append(rec WALRecord) error {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	data, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("marshal wal record: %w", err)
	}
	data = append(data, '\n')
	if _, err := w.file.Write(data); err != nil {
		return fmt.Errorf("write wal: %w", err)
	}
	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("sync wal: %w", err)
	}
	return nil
}

func (w *WAL) Close() error {
	if w == nil || w.file == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.file.Close()
}
