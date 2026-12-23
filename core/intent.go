package vexd

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
)

var (
	ErrInvalidAction = errors.New("vex: action violates bounded alphabet [a-z0-9_.:-]{1,64}")
)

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

// CanonicalizeBody normalizes JSON bodies (sorted keys, stripped whitespace, preserved numbers).
// Non-JSON or empty bodies are trimmed/hashed deterministically.
func CanonicalizeBody(raw []byte) []byte {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil
	}
	if trimmed[0] == '{' || trimmed[0] == '[' {
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.UseNumber()
		var val any
		if err := dec.Decode(&val); err == nil {
			// Ensure no trailing garbage after JSON value.
			if !dec.More() {
				if canon, err := json.Marshal(val); err == nil {
					return canon
				}
			}
		}
	}
	return trimmed
}

// ComputeCanonicalIntentKey hashes (trigger, resource, action, epoch, canonicalBody).
func ComputeCanonicalIntentKey(trigger, resource, action string, epoch uint64, body []byte) (string, error) {
	if err := ValidateAction(strings.ToLower(action)); err != nil {
		return "", err
	}
	canonBody := CanonicalizeBody(body)
	h := sha256.New()
	h.Write([]byte(trigger))
	h.Write([]byte{0})
	h.Write([]byte(resource))
	h.Write([]byte{0})
	h.Write([]byte(strings.ToLower(action)))
	h.Write([]byte{0})
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], epoch)
	h.Write(buf[:])
	if len(canonBody) > 0 {
		h.Write([]byte{0})
		bodySum := sha256.Sum256(canonBody)
		h.Write(bodySum[:])
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
