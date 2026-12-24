package vexd

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
)

var (
	ErrInvalidAction = errors.New("vex: action violates bounded alphabet [a-z0-9_.:-]{1,64}")
)

const DefaultMaxCanonicalBodyBytes = 64 * 1024 // 64 KB

var digestBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 32*1024)
		return &b
	},
}

// IsTier0Read returns true for pure read requests (GET/HEAD) and VEX observability endpoints,
// which bypass WAL, fsync, escrow, and Ed25519 signing.
func IsTier0Read(r *http.Request) bool {
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		return true
	}
	return false
}

// ValidateAction enforces a bounded, injection-safe action alphabet: [a-z0-9_.:-]{1,64}.
func ValidateAction(action string) error {
	if len(action) == 0 || len(action) > 64 {
		return ErrInvalidAction
	}
	for i := 0; i < len(action); i++ {
		c := action[i]
		isLower := c >= 'a' && c <= 'z'
		isDigit := c >= '0' && c <= '9'
		isPunct := c == '_' || c == '.' || c == ':' || c == '-'
		if !isLower && !isDigit && !isPunct {
			return ErrInvalidAction
		}
	}
	return nil
}

// CanonicalizeBody normalizes JSON bodies (sorted keys, stripped whitespace, preserved numbers)
// up to DefaultMaxCanonicalBodyBytes. Non-JSON or larger bodies are returned trimmed/as-is.
func CanonicalizeBody(raw []byte) []byte {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil
	}
	if len(trimmed) <= DefaultMaxCanonicalBodyBytes && (trimmed[0] == '{' || trimmed[0] == '[') {
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.UseNumber()
		var val any
		if err := dec.Decode(&val); err == nil && !dec.More() {
			if canon, err := json.Marshal(val); err == nil {
				return canon
			}
		}
	}
	return trimmed
}

// ComputeBodyDigest computes a SHA-256 body digest:
// - If body <= maxCanonicalBytes and valid JSON, canonicalizes keys/whitespace first.
// - If body > maxCanonicalBytes, hashes raw bytes using a pooled buffer (zero full-JSON map allocs).
func ComputeBodyDigest(raw []byte, maxCanonicalBytes int) [32]byte {
	if maxCanonicalBytes <= 0 {
		maxCanonicalBytes = DefaultMaxCanonicalBodyBytes
	}
	if len(raw) <= maxCanonicalBytes {
		canon := CanonicalizeBody(raw)
		if len(canon) == 0 {
			return [32]byte{}
		}
		return sha256.Sum256(canon)
	}
	return sha256.Sum256(raw)
}

// StreamBodyDigest streams r into a temp buffer/hasher without JSON parsing when Content-Length > maxCanonicalBytes,
// or reads into memory when <= maxCanonicalBytes for canonical JSON hashing.
func HashAndCaptureBody(r io.Reader, maxCanonicalBytes int) ([]byte, [32]byte, bool, error) {
	if r == nil {
		return nil, [32]byte{}, false, nil
	}
	if maxCanonicalBytes <= 0 {
		maxCanonicalBytes = DefaultMaxCanonicalBodyBytes
	}
	bufPtr := digestBufPool.Get().(*[]byte)
	buf := *bufPtr
	defer digestBufPool.Put(bufPtr)

	var captured bytes.Buffer
	h := sha256.New()
	var total int64
	exceeded := false

	for {
		n, err := r.Read(buf)
		if n > 0 {
			total += int64(n)
			if !exceeded && total <= int64(maxCanonicalBytes) {
				captured.Write(buf[:n])
			} else {
				if !exceeded && captured.Len() > 0 {
					h.Write(captured.Bytes())
					captured.Reset()
				}
				exceeded = true
				h.Write(buf[:n])
			}
		}
		if err != nil {
			if err == io.EOF {
				break
			}
			return nil, [32]byte{}, false, err
		}
	}

	if total == 0 {
		return nil, [32]byte{}, false, nil
	}
	if !exceeded {
		raw := captured.Bytes()
		return raw, ComputeBodyDigest(raw, maxCanonicalBytes), true, nil
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return nil, sum, false, nil
}

// ComputeCanonicalIntentKey hashes (trigger, resource, action, epoch, canonicalBody).
func ComputeCanonicalIntentKey(trigger, resource, action string, epoch uint64, body []byte) (string, error) {
	if err := ValidateAction(strings.ToLower(action)); err != nil {
		return "", err
	}
	var bodySum [32]byte
	hasBody := len(bytes.TrimSpace(body)) > 0
	if hasBody {
		bodySum = ComputeBodyDigest(body, DefaultMaxCanonicalBodyBytes)
	}
	return ComputeIntentKeyFromDigest(trigger, resource, action, epoch, bodySum, hasBody)
}

func ComputeIntentKeyFromDigest(trigger, resource, action string, epoch uint64, bodySum [32]byte, hasBody bool) (string, error) {
	lowerAct := strings.ToLower(action)
	if err := ValidateAction(lowerAct); err != nil {
		return "", err
	}
	h := sha256.New()
	h.Write([]byte(trigger))
	h.Write([]byte{0})
	h.Write([]byte(resource))
	h.Write([]byte{0})
	h.Write([]byte(lowerAct))
	h.Write([]byte{0})
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], epoch)
	h.Write(buf[:])
	if hasBody {
		h.Write([]byte{0})
		h.Write(bodySum[:])
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
