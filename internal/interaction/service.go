// Package interaction owns likes, follows, comments and reports (the sl_interaction schema).
package interaction

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"embed"
	"encoding/hex"
	"errors"
	"io/fs"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/Yanyi-He/shortloop/internal/platform/cursor"
	"github.com/Yanyi-He/shortloop/internal/platform/db"
	"github.com/Yanyi-He/shortloop/internal/platform/errs"
	"github.com/Yanyi-He/shortloop/internal/platform/mq"
	"github.com/Yanyi-He/shortloop/internal/platform/outbox"
	"github.com/Yanyi-He/shortloop/kitex_gen/base"
	igen "github.com/Yanyi-He/shortloop/kitex_gen/interaction"
)

//go:embed migrations/*.sql
var migrations embed.FS

func Migrations() fs.FS {
	sub, _ := fs.Sub(migrations, "migrations")
	return sub
}

// VideoInfo is what interactions need to know about a video.
type VideoInfo struct {
	Published bool
	CreatorID int64
}

// Catalog answers "is this video published, and whose is it?" (VideoService in production).
type Catalog interface {
	Lookup(ctx context.Context, ids []string) (map[string]VideoInfo, error)
}

type Service struct {
	DB       *sql.DB
	Counters *Counters
	Catalog  Catalog
	Cursors  cursor.Signer

	mu    sync.Mutex
	cache map[string]cached // short-lived publication cache; removal latency is bounded by ttl
}

type cached struct {
	info VideoInfo
	at   time.Time
}

const catalogTTL = 15 * time.Second

var idPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func auth(v *base.Viewer) error {
	if v == nil || v.UserId <= 0 {
		return errs.New(401, "not_authenticated", "Sign in to continue.")
	}
	return nil
}

func (s *Service) published(ctx context.Context, id string) (VideoInfo, error) {
	if !idPattern.MatchString(id) {
		return VideoInfo{}, errs.NotFound("Video not found.")
	}
	s.mu.Lock()
	if s.cache == nil {
		s.cache = map[string]cached{}
	}
	if c, ok := s.cache[id]; ok && time.Since(c.at) < catalogTTL {
		s.mu.Unlock()
		if !c.info.Published {
			return VideoInfo{}, errs.NotFound("Video not found.")
		}
		return c.info, nil
	}
	s.mu.Unlock()
	infos, err := s.Catalog.Lookup(ctx, []string{id})
	if err != nil {
		return VideoInfo{}, err
	}
	info := infos[id]
	s.mu.Lock()
	if len(s.cache) > 50_000 {
		s.cache = map[string]cached{} // crude bound; entries are cheap to refetch
	}
	s.cache[id] = cached{info: info, at: time.Now()}
	s.mu.Unlock()
	if !info.Published {
		return VideoInfo{}, errs.NotFound("Video not found.")
	}
	return info, nil
}

func emit(ctx context.Context, tx *sql.Tx, key, kind string, data map[string]any) error {
	_, err := outbox.Emit(ctx, tx, mq.TopicInteraction, key, kind, data, time.Time{})
	return err
}

// SetLike uses desired-state semantics (PUT/DELETE), never a toggle, so retries are safe.
func (s *Service) SetLike(ctx context.Context, r *igen.SetLikeReq) (*igen.SetLikeResp, error) {
	if err := auth(r.Viewer); err != nil {
		return nil, err
	}
	info, err := s.published(ctx, r.VideoId)
	if err != nil {
		return nil, err
	}
	changed := false
	err = db.Tx(ctx, s.DB, func(tx *sql.Tx) error {
		var res sql.Result
		var err error
		if r.Liked {
			res, err = tx.ExecContext(ctx, `INSERT IGNORE INTO likes (video_id, user_id, created_at) VALUES (?, ?, ?)`, r.VideoId, r.Viewer.UserId, time.Now().UTC())
		} else {
			res, err = tx.ExecContext(ctx, `DELETE FROM likes WHERE video_id = ? AND user_id = ?`, r.VideoId, r.Viewer.UserId)
		}
		if err != nil {
			return err
		}
		n, _ := res.RowsAffected()
		changed = n > 0
		if !changed {
			return nil
		}
		kind, delta := "like.set", 1
		if !r.Liked {
			kind, delta = "like.unset", -1
		}
		return emit(ctx, tx, r.VideoId, kind, map[string]any{"video_id": r.VideoId, "user_id": r.Viewer.UserId,
			"creator_id": info.CreatorID, "delta": delta})
	})
	if err != nil {
		return nil, err
	}
	counts, _ := s.Counters.Read(ctx, []string{r.VideoId})
	n := counts[r.VideoId].Likes
	if changed { // the counter consumer has not applied our event yet; show the caller its own write
		if r.Liked {
			n++
		} else if n > 0 {
			n--
		}
	}
	return &igen.SetLikeResp{Liked: r.Liked, LikeCount: n}, nil
}

func (s *Service) SetFollow(ctx context.Context, r *igen.SetFollowReq) error {
	if err := auth(r.Viewer); err != nil {
		return err
	}
	if r.CreatorId <= 0 {
		return errs.NotFound("Creator not found.")
	}
	if r.CreatorId == r.Viewer.UserId {
		return errs.Invalid("cannot_follow_self", "You cannot follow yourself.")
	}
	return db.Tx(ctx, s.DB, func(tx *sql.Tx) error {
		var res sql.Result
		var err error
		if r.Followed {
			res, err = tx.ExecContext(ctx, `INSERT IGNORE INTO follows (user_id, creator_id, created_at) VALUES (?, ?, ?)`, r.Viewer.UserId, r.CreatorId, time.Now().UTC())
		} else {
			res, err = tx.ExecContext(ctx, `DELETE FROM follows WHERE user_id = ? AND creator_id = ?`, r.Viewer.UserId, r.CreatorId)
		}
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return nil
		}
		kind := "follow.set"
		if !r.Followed {
			kind = "follow.unset"
		}
		return emit(ctx, tx, itoa(r.CreatorId), kind, map[string]any{"user_id": r.Viewer.UserId, "creator_id": r.CreatorId})
	})
}

func digest(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (s *Service) AddComment(ctx context.Context, r *igen.AddCommentReq) (*igen.Comment, error) {
	if err := auth(r.Viewer); err != nil {
		return nil, err
	}
	body := strings.TrimSpace(r.Body)
	if body == "" || utf8.RuneCountInString(body) > 1200 {
		return nil, errs.Invalid("invalid_comment", "Comments are 1–1200 characters.")
	}
	if len(r.IdempotencyKey) < 8 || len(r.IdempotencyKey) > 80 {
		return nil, errs.Invalid("invalid_idempotency_key", "An Idempotency-Key of 8–80 characters is required.")
	}
	if _, err := s.published(ctx, r.VideoId); err != nil {
		return nil, err
	}
	fp := digest(r.VideoId, body)
	var out *igen.Comment
	err := db.Tx(ctx, s.DB, func(tx *sql.Tx) error {
		id := uuid.Must(uuid.NewV7()).String()
		now := time.Now().UTC()
		res, err := tx.ExecContext(ctx, `INSERT IGNORE INTO comments (id, video_id, author_id, author_username, author_display_name, author_avatar, body,
			idempotency_key, fingerprint, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, id, r.VideoId, r.Viewer.UserId, r.Viewer.Username,
			r.Viewer.DisplayName, r.Viewer.Avatar, body, r.IdempotencyKey, fp, now)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			var existing string
			var created time.Time
			if err = tx.QueryRowContext(ctx, `SELECT id, fingerprint, created_at FROM comments WHERE author_id = ? AND idempotency_key = ?`,
				r.Viewer.UserId, r.IdempotencyKey).Scan(&id, &existing, &created); err != nil {
				return err
			}
			if existing != fp {
				return errs.Conflict("idempotency_conflict", "This Idempotency-Key was already used for another comment.")
			}
			now = created
		} else if err = emit(ctx, tx, r.VideoId, "comment.added", map[string]any{"video_id": r.VideoId, "comment_id": id,
			"user_id": r.Viewer.UserId, "delta": 1}); err != nil {
			return err
		}
		out = &igen.Comment{Id: id, VideoId: r.VideoId, Body: body, CreatedAtMs: now.UnixMilli(),
			Author: &base.Creator{Id: r.Viewer.UserId, Username: r.Viewer.Username, DisplayName: r.Viewer.DisplayName, Avatar: r.Viewer.Avatar}}
		return nil
	})
	return out, err
}

func (s *Service) RemoveComment(ctx context.Context, r *igen.RemoveCommentReq) error {
	if err := auth(r.Viewer); err != nil {
		return err
	}
	if !idPattern.MatchString(r.CommentId) {
		return errs.NotFound("Comment not found.")
	}
	return db.Tx(ctx, s.DB, func(tx *sql.Tx) error {
		var author int64
		var video string
		var removed sql.NullTime
		err := tx.QueryRowContext(ctx, `SELECT author_id, video_id, removed_at FROM comments WHERE id = ? FOR UPDATE`, r.CommentId).Scan(&author, &video, &removed)
		if errors.Is(err, sql.ErrNoRows) {
			return errs.NotFound("Comment not found.")
		}
		if err != nil {
			return err
		}
		if author != r.Viewer.UserId && !r.Viewer.Moderator {
			return errs.Forbidden("You cannot remove this comment.")
		}
		if removed.Valid {
			return nil
		}
		if _, err = tx.ExecContext(ctx, `UPDATE comments SET removed_at = ? WHERE id = ?`, time.Now().UTC(), r.CommentId); err != nil {
			return err
		}
		return emit(ctx, tx, video, "comment.removed", map[string]any{"video_id": video, "comment_id": r.CommentId,
			"user_id": r.Viewer.UserId, "delta": -1})
	})
}

type commentCursor struct {
	AtUS int64  `json:"a"`
	ID   string `json:"i"`
	V    string `json:"v"`
}

func (s *Service) ListComments(ctx context.Context, r *igen.ListCommentsReq) (*igen.CommentPage, error) {
	if !idPattern.MatchString(r.VideoId) {
		return nil, errs.NotFound("Video not found.")
	}
	limit := int(r.Limit)
	if limit <= 0 || limit > 50 {
		limit = 20
	}
	q := `SELECT id, author_id, author_username, author_display_name, author_avatar, body, created_at FROM comments
		WHERE video_id = ? AND removed_at IS NULL`
	args := []any{r.VideoId}
	if r.Cursor != "" {
		var c commentCursor
		if err := s.Cursors.Open("comments", r.Cursor, &c); err != nil {
			return nil, err
		}
		if c.V != r.VideoId {
			return nil, errs.Invalid("invalid_cursor", "Refresh to continue.")
		}
		at := time.UnixMicro(c.AtUS).UTC()
		q += ` AND (created_at < ? OR (created_at = ? AND id < ?))`
		args = append(args, at, at, c.ID)
	}
	rows, err := s.DB.QueryContext(ctx, q+` ORDER BY created_at DESC, id DESC LIMIT ?`, append(args, limit+1)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	page := &igen.CommentPage{Comments: []*igen.Comment{}}
	var times []time.Time
	for rows.Next() {
		c := &igen.Comment{VideoId: r.VideoId, Author: &base.Creator{}}
		var at time.Time
		if err := rows.Scan(&c.Id, &c.Author.Id, &c.Author.Username, &c.Author.DisplayName, &c.Author.Avatar, &c.Body, &at); err != nil {
			return nil, err
		}
		c.CreatedAtMs = at.UnixMilli()
		page.Comments = append(page.Comments, c)
		times = append(times, at)
	}
	if len(page.Comments) > limit {
		page.Comments = page.Comments[:limit]
		last := page.Comments[limit-1]
		page.NextCursor = s.Cursors.Sign("comments", commentCursor{AtUS: times[limit-1].UnixMicro(), ID: last.Id, V: r.VideoId})
	}
	return page, rows.Err()
}

func (s *Service) Report(ctx context.Context, r *igen.ReportReq) error {
	if err := auth(r.Viewer); err != nil {
		return err
	}
	reason := strings.TrimSpace(r.Reason)
	if reason == "" || utf8.RuneCountInString(reason) > 500 {
		return errs.Invalid("invalid_reason", "Tell us briefly what is wrong (up to 500 characters).")
	}
	if _, err := s.published(ctx, r.VideoId); err != nil {
		return err
	}
	return db.Tx(ctx, s.DB, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `INSERT IGNORE INTO reports (video_id, reporter_id, reason, created_at) VALUES (?, ?, ?, ?)`,
			r.VideoId, r.Viewer.UserId, reason, time.Now().UTC())
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return nil
		}
		var total int64
		if err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM reports WHERE video_id = ?`, r.VideoId).Scan(&total); err != nil {
			return err
		}
		return emit(ctx, tx, r.VideoId, "video.reported", map[string]any{"video_id": r.VideoId, "reporter_id": r.Viewer.UserId, "reports": total})
	})
}

func (s *Service) MGetStats(ctx context.Context, r *igen.MGetStatsReq) (*igen.MGetStatsResp, error) {
	if len(r.VideoIds) > 200 || len(r.CreatorIds) > 200 {
		return nil, errs.Invalid("too_many_ids", "Request at most 200 items.")
	}
	out := &igen.MGetStatsResp{Stats: map[string]*igen.VideoStats{}, Following: map[int64]bool{}}
	ids := make([]string, 0, len(r.VideoIds))
	for _, id := range r.VideoIds {
		if idPattern.MatchString(id) {
			ids = append(ids, id)
			out.Stats[id] = &igen.VideoStats{}
		}
	}
	counts, err := s.Counters.Read(ctx, ids)
	if err != nil {
		return nil, err
	}
	for id, n := range counts {
		out.Stats[id].LikeCount, out.Stats[id].CommentCount = n.Likes, n.Comments
	}
	if r.ViewerId <= 0 {
		return out, nil
	}
	if len(ids) > 0 {
		args := []any{r.ViewerId}
		for _, id := range ids {
			args = append(args, id)
		}
		rows, err := s.DB.QueryContext(ctx, `SELECT video_id FROM likes WHERE user_id = ? AND video_id IN (`+marks(len(ids))+`)`, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id string
			if rows.Scan(&id) == nil {
				out.Stats[id].ViewerLiked = true
			}
		}
		rows.Close()
	}
	if len(r.CreatorIds) > 0 {
		args := []any{r.ViewerId}
		for _, id := range r.CreatorIds {
			args = append(args, id)
			out.Following[id] = false
		}
		rows, err := s.DB.QueryContext(ctx, `SELECT creator_id FROM follows WHERE user_id = ? AND creator_id IN (`+marks(len(r.CreatorIds))+`)`, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id int64
			if rows.Scan(&id) == nil {
				out.Following[id] = true
			}
		}
		rows.Close()
	}
	return out, nil
}

func (s *Service) Followees(ctx context.Context, r *igen.FolloweesReq) (*igen.FolloweesResp, error) {
	limit := int(r.Limit)
	if limit <= 0 || limit > 2000 {
		limit = 500
	}
	rows, err := s.DB.QueryContext(ctx, `SELECT creator_id FROM follows WHERE user_id = ? ORDER BY created_at DESC LIMIT ?`, r.UserId, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := &igen.FolloweesResp{CreatorIds: []int64{}}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out.CreatorIds = append(out.CreatorIds, id)
	}
	return out, rows.Err()
}

func (s *Service) Followers(ctx context.Context, r *igen.FollowersReq) (*igen.FollowersResp, error) {
	limit := int(r.Limit)
	if limit <= 0 || limit > 5000 {
		limit = 1000
	}
	out := &igen.FollowersResp{UserIds: []int64{}}
	if err := s.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM follows WHERE creator_id = ?`, r.CreatorId).Scan(&out.Total); err != nil {
		return nil, err
	}
	rows, err := s.DB.QueryContext(ctx, `SELECT user_id FROM follows WHERE creator_id = ? AND user_id > ? ORDER BY user_id LIMIT ?`,
		r.CreatorId, r.AfterUserId, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out.UserIds = append(out.UserIds, id)
	}
	return out, rows.Err()
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }
