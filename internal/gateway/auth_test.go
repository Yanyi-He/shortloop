package gateway

import (
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const secret = "test-only-secret-at-least-32-bytes-long"

func token(t *testing.T, method jwt.SigningMethod, key any, mutate func(jwt.MapClaims)) string {
	t.Helper()
	c := jwt.MapClaims{"sub": "42", "iss": "coan", "aud": "shortloop", "exp": time.Now().Add(5 * time.Minute).Unix(),
		"name": "maple", "display_name": "Maple", "mod": true}
	if mutate != nil {
		mutate(c)
	}
	s, err := jwt.NewWithClaims(method, c).SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	return "Bearer " + s
}

func TestVerifier(t *testing.T) {
	v := &Verifier{HS256Secret: []byte(secret), Issuer: "coan", Audience: "shortloop"}
	got, err := v.Verify(token(t, jwt.SigningMethodHS256, []byte(secret), nil))
	if err != nil || got.UserId != 42 || !got.Moderator || got.DisplayName != "Maple" {
		t.Fatalf("valid token rejected: %+v %v", got, err)
	}
	cases := map[string]string{
		"wrong key":      token(t, jwt.SigningMethodHS256, []byte("another-secret-that-is-32-bytes-long!"), nil),
		"wrong audience": token(t, jwt.SigningMethodHS256, []byte(secret), func(c jwt.MapClaims) { c["aud"] = "coan" }),
		"wrong issuer":   token(t, jwt.SigningMethodHS256, []byte(secret), func(c jwt.MapClaims) { c["iss"] = "evil" }),
		"expired":        token(t, jwt.SigningMethodHS256, []byte(secret), func(c jwt.MapClaims) { c["exp"] = time.Now().Add(-time.Hour).Unix() }),
		"no expiry":      token(t, jwt.SigningMethodHS256, []byte(secret), func(c jwt.MapClaims) { delete(c, "exp") }),
		"long-lived":     token(t, jwt.SigningMethodHS256, []byte(secret), func(c jwt.MapClaims) { c["exp"] = time.Now().Add(24 * time.Hour).Unix() }),
		"bad subject":    token(t, jwt.SigningMethodHS256, []byte(secret), func(c jwt.MapClaims) { c["sub"] = "admin" }),
		"alg none":       token(t, jwt.SigningMethodNone, jwt.UnsafeAllowNoneSignatureType, nil),
		"not bearer":     "Basic abc",
	}
	for name, header := range cases {
		if _, err := v.Verify(header); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
