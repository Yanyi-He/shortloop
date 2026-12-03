// Package cursor issues opaque, tamper-proof pagination cursors.
//
// A cursor is base64url(JSON) + "." + base64url(HMAC-SHA256). It carries the keyset position,
// a snapshot cutoff and the query binding (filters, viewer), so a cursor cannot be replayed
// against a different query or forged to skip visibility checks.
package cursor

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"strings"
	"time"

	"github.com/Yanyi-He/shortloop/internal/platform/errs"
)

type Signer struct {
	Key    []byte
	MaxAge time.Duration
}

type envelope struct {
	Purpose  string          `json:"p"`
	IssuedMS int64           `json:"t"`
	Body     json.RawMessage `json:"b"`
}

var b64 = base64.RawURLEncoding

func (s Signer) mac(data []byte) []byte {
	m := hmac.New(sha256.New, s.Key)
	m.Write(data)
	return m.Sum(nil)
}

// Sign encodes v for one purpose (e.g. "feed.latest").
func (s Signer) Sign(purpose string, v any) string {
	body, _ := json.Marshal(v)
	data, _ := json.Marshal(envelope{Purpose: purpose, IssuedMS: time.Now().UnixMilli(), Body: body})
	return b64.EncodeToString(data) + "." + b64.EncodeToString(s.mac(data))
}

// Open verifies and decodes a cursor; any problem is the same recoverable error.
func (s Signer) Open(purpose, token string, v any) error {
	bad := errs.Invalid("invalid_cursor", "Refresh to continue.")
	head, sig, ok := strings.Cut(token, ".")
	if !ok || len(token) > 2048 {
		return bad
	}
	data, err1 := b64.DecodeString(head)
	mac, err2 := b64.DecodeString(sig)
	if err1 != nil || err2 != nil || !hmac.Equal(mac, s.mac(data)) {
		return bad
	}
	var env envelope
	if json.Unmarshal(data, &env) != nil || env.Purpose != purpose {
		return bad
	}
	age := time.Since(time.UnixMilli(env.IssuedMS))
	if s.MaxAge > 0 && (age > s.MaxAge || age < -time.Minute) {
		return bad
	}
	if json.Unmarshal(env.Body, v) != nil {
		return bad
	}
	return nil
}
