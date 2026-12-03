package gateway

import (
	"crypto/rsa"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/Yanyi-He/shortloop/kitex_gen/base"
)

// Verifier checks access tokens issued by the identity provider (COAN). The gateway is the
// only component that parses tokens; services receive a verified base.Viewer.
type Verifier struct {
	HS256Secret []byte
	RS256Key    *rsa.PublicKey
	Issuer      string
	Audience    string
}

type claims struct {
	Username    string `json:"name"`
	DisplayName string `json:"display_name"`
	Avatar      string `json:"avatar"`
	Moderator   bool   `json:"mod"`
	jwt.RegisteredClaims
}

var errNoToken = errors.New("no token")

func (v *Verifier) Verify(header string) (*base.Viewer, error) {
	raw, ok := strings.CutPrefix(header, "Bearer ")
	if !ok || raw == "" {
		return nil, errNoToken
	}
	methods := []string{}
	if len(v.HS256Secret) > 0 {
		methods = append(methods, "HS256")
	}
	if v.RS256Key != nil {
		methods = append(methods, "RS256")
	}
	c := &claims{}
	_, err := jwt.ParseWithClaims(raw, c, func(t *jwt.Token) (any, error) {
		switch t.Method.Alg() {
		case "HS256":
			return v.HS256Secret, nil
		case "RS256":
			return v.RS256Key, nil
		}
		return nil, errors.New("unexpected algorithm")
	},
		jwt.WithValidMethods(methods), // pins algorithms: no "none", no HS/RS confusion
		jwt.WithIssuer(v.Issuer),
		jwt.WithAudience(v.Audience),
		jwt.WithExpirationRequired(),
		jwt.WithLeeway(30*time.Second),
	)
	if err != nil {
		return nil, err
	}
	id, err := strconv.ParseInt(c.Subject, 10, 64)
	if err != nil || id <= 0 {
		return nil, errors.New("invalid subject")
	}
	if c.ExpiresAt.Sub(time.Now()) > 30*time.Minute {
		return nil, errors.New("token lifetime too long") // only short-lived delegated tokens
	}
	return &base.Viewer{UserId: id, Username: trim(c.Username, 150), DisplayName: trim(c.DisplayName, 150),
		Avatar: trim(c.Avatar, 500), Moderator: c.Moderator}, nil
}

func trim(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[:n])
	}
	return s
}
