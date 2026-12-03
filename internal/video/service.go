// Package video owns video metadata, resumable uploads, processing jobs, moderation and
// playback authorization. It is the only writer of the sl_video schema.
package video

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/Yanyi-He/shortloop/internal/platform/cursor"
	"github.com/Yanyi-He/shortloop/internal/platform/errs"
	"github.com/Yanyi-He/shortloop/internal/platform/objstore"
	"github.com/Yanyi-He/shortloop/kitex_gen/base"
)

type Settings struct {
	PartSize         int64
	MaxSourceBytes   int64
	MaxActiveUploads int
	MaxAttempts      int
	LeaseSeconds     int
	MaxDurationMS    int32
	UploadTTL        time.Duration
	PlaybackTTL      time.Duration
	Categories       map[string]bool
	ContentTypes     map[string]bool
	Languages        map[string]bool
}

func DefaultSettings() Settings {
	return Settings{
		PartSize:         8 << 20,
		MaxSourceBytes:   256 << 20,
		MaxActiveUploads: 5,
		MaxAttempts:      3,
		LeaseSeconds:     90,
		MaxDurationMS:    180_000,
		UploadTTL:        24 * time.Hour,
		PlaybackTTL:      30 * time.Minute,
		Categories:       map[string]bool{"community": true, "life": true, "language": true, "careers": true},
		ContentTypes:     map[string]bool{"video/mp4": true, "video/quicktime": true, "video/webm": true},
		Languages:        map[string]bool{"en": true, "zh": true, "bilingual": true},
	}
}

type Service struct {
	DB      *sql.DB
	Store   objstore.Store
	Cursors cursor.Signer
	S       Settings
	Now     func() time.Time
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now().UTC()
	}
	return time.Now().UTC()
}

func requireViewer(v *base.Viewer) error {
	if v == nil || v.UserId <= 0 {
		return errs.New(401, "not_authenticated", "Sign in to continue.")
	}
	return nil
}

func fingerprint(v any) string {
	data, _ := json.Marshal(v)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// UpsertUser keeps the creator projection current. Last writer wins; names are display data.
func (s *Service) UpsertUser(ctx context.Context, v *base.Viewer) error {
	if err := requireViewer(v); err != nil {
		return err
	}
	_, err := s.DB.ExecContext(ctx, `INSERT INTO users (id, username, display_name, avatar, updated_at) VALUES (?, ?, ?, ?, ?)
		ON DUPLICATE KEY UPDATE username = VALUES(username), display_name = VALUES(display_name), avatar = VALUES(avatar), updated_at = VALUES(updated_at)`,
		v.UserId, trim(v.Username, 150), trim(v.DisplayName, 150), trim(v.Avatar, 500), s.now())
	return err
}

func trim(s string, n int) string {
	r := []rune(s)
	if len(r) > n {
		return string(r[:n])
	}
	return s
}

func (s *Service) creators(ctx context.Context, ids []int64) (map[int64]*base.Creator, error) {
	out := map[int64]*base.Creator{}
	if len(ids) == 0 {
		return out, nil
	}
	seen := map[int64]bool{}
	args := []any{}
	for _, id := range ids {
		if !seen[id] {
			seen[id] = true
			args = append(args, id)
		}
	}
	rows, err := s.DB.QueryContext(ctx, `SELECT id, username, display_name, avatar FROM users WHERE id IN (`+placeholders(len(args))+`)`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		c := &base.Creator{}
		if err := rows.Scan(&c.Id, &c.Username, &c.DisplayName, &c.Avatar); err != nil {
			return nil, err
		}
		out[c.Id] = c
	}
	for id := range seen {
		if out[id] == nil {
			out[id] = &base.Creator{Id: id}
		}
	}
	return out, rows.Err()
}
