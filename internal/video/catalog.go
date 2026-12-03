package video

import (
	"context"
	"database/sql"
	"errors"
	"regexp"
	"time"

	"github.com/Yanyi-He/shortloop/internal/platform/db"
	"github.com/Yanyi-He/shortloop/internal/platform/errs"
	"github.com/Yanyi-He/shortloop/internal/platform/mq"
	"github.com/Yanyi-He/shortloop/internal/platform/outbox"
	"github.com/Yanyi-He/shortloop/kitex_gen/base"
	vgen "github.com/Yanyi-He/shortloop/kitex_gen/video"
)

var uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func validID(id string) bool { return uuidPattern.MatchString(id) }

// Transition applies an owner or moderator action and announces it on the lifecycle topic.
// Every action is idempotent: repeating it in the target state is a no-op success.
func (s *Service) Transition(ctx context.Context, r *vgen.TransitionReq) (*vgen.Video, error) {
	if err := requireViewer(r.Viewer); err != nil {
		return nil, err
	}
	if !validID(r.VideoId) {
		return nil, errs.NotFound("Video not found.")
	}
	if len([]rune(r.Note)) > 500 {
		return nil, errs.Invalid("invalid_note", "The note is too long.")
	}
	var out *videoRow
	err := db.Tx(ctx, s.DB, func(tx *sql.Tx) error {
		v, err := scanVideo(tx.QueryRowContext(ctx, `SELECT `+videoColumns+` FROM videos WHERE id = ? FOR UPDATE`, r.VideoId))
		if errors.Is(err, sql.ErrNoRows) {
			return errs.NotFound("Video not found.")
		}
		if err != nil {
			return err
		}
		out = v
		owner := v.CreatorID == r.Viewer.UserId
		if !owner && !r.Viewer.Moderator {
			return errs.NotFound("Video not found.") // do not reveal other creators' drafts
		}
		was := v.State
		now := s.now()
		switch r.Action {
		case "submit":
			if !owner {
				return errs.Forbidden("Only the creator can submit this video.")
			}
			if v.State == StatePendingReview {
				return nil
			}
			if v.State != StateReady && v.State != StateRejected {
				return errs.Conflict("invalid_video_state", "Finish processing before submitting for review.")
			}
			v.State, v.ReviewNote = StatePendingReview, ""
		case "withdraw":
			if !owner {
				return errs.Forbidden("Only the creator can withdraw this video.")
			}
			if v.State == StateWithdrawn {
				return nil
			}
			v.State = StateWithdrawn
		case "approve", "reject", "remove":
			if !r.Viewer.Moderator {
				return errs.Forbidden("A moderator must review this video.")
			}
			if r.Action == "approve" && v.State == StatePublished {
				return nil
			}
			if r.Action == "remove" && v.State == StateWithdrawn {
				return nil
			}
			if r.Action != "remove" && v.State != StatePendingReview {
				return errs.Conflict("invalid_video_state", "This video is not awaiting review.")
			}
			switch r.Action {
			case "approve":
				v.State = StatePublished
				v.PublishedAt = sql.NullTime{Time: now, Valid: true}
			case "reject":
				v.State = StateRejected
			default:
				v.State = StateWithdrawn
			}
			v.ReviewNote = r.Note
			if _, err = tx.ExecContext(ctx, `UPDATE videos SET reviewed_by = ? WHERE id = ?`, r.Viewer.UserId, v.ID); err != nil {
				return err
			}
		default:
			return errs.Invalid("invalid_action", "Unknown action.")
		}
		if _, err = tx.ExecContext(ctx, `UPDATE videos SET state = ?, review_note = ?, published_at = ?, updated_at = ? WHERE id = ?`,
			v.State, v.ReviewNote, v.PublishedAt, now, v.ID); err != nil {
			return err
		}
		payload := map[string]any{"video_id": v.ID, "creator_id": v.CreatorID, "actor_id": r.Viewer.UserId, "from": was, "to": v.State,
			"category": v.Category, "language": v.Language, "duration_ms": v.DurationMS}
		eventType := "video." + r.Action
		switch {
		case v.State == StatePublished && was != StatePublished:
			eventType = "video.published"
			payload["published_at_ms"] = v.PublishedAt.Time.UnixMilli()
		case was == StatePublished && v.State != StatePublished:
			eventType = "video.unpublished" // feeds, caches and indexes must drop it now
		}
		_, err = outbox.Emit(ctx, tx, mq.TopicLifecycle, v.ID, eventType, payload, time.Time{})
		return err
	})
	if err != nil {
		return nil, err
	}
	return out.toAPI(), nil
}

type pageCursor struct {
	AtUS     int64  `json:"a"`
	ID       string `json:"i"`
	CutoffMS int64  `json:"c"`
	Binding  string `json:"b"`
}

func pageLimit(n int32) int {
	if n <= 0 || n > 50 {
		return 20
	}
	return int(n)
}

func (s *Service) page(ctx context.Context, purpose, binding, cursorToken string, limit int,
	query func(cutoff time.Time, after *pageCursor) (*sql.Rows, error), at func(*videoRow) time.Time) (*vgen.VideoPage, error) {
	cutoff := s.now()
	var after *pageCursor
	if cursorToken != "" {
		var c pageCursor
		if err := s.Cursors.Open(purpose, cursorToken, &c); err != nil {
			return nil, err
		}
		if c.Binding != binding {
			return nil, errs.Invalid("invalid_cursor", "Refresh to continue.")
		}
		cutoff, after = time.UnixMilli(c.CutoffMS).UTC(), &c
	}
	rows, err := query(cutoff, after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var vids []*videoRow
	for rows.Next() {
		v, err := scanVideo(rows)
		if err != nil {
			return nil, err
		}
		vids = append(vids, v)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	page := &vgen.VideoPage{Videos: []*vgen.Video{}}
	if len(vids) > limit {
		last := vids[limit-1]
		vids = vids[:limit]
		page.NextCursor = s.Cursors.Sign(purpose, pageCursor{AtUS: at(last).UnixMicro(), ID: last.ID, CutoffMS: cutoff.UnixMilli(), Binding: binding})
	}
	ids := make([]int64, 0, len(vids))
	for _, v := range vids {
		ids = append(ids, v.CreatorID)
	}
	if page.Creators, err = s.creators(ctx, ids); err != nil {
		return nil, err
	}
	for _, v := range vids {
		page.Videos = append(page.Videos, s.decorate(ctx, v))
	}
	return page, nil
}

// decorate adds a signed poster URL for videos that have one.
func (s *Service) decorate(ctx context.Context, v *videoRow) *vgen.Video {
	out := v.toAPI()
	if v.OutputPrefix != "" {
		if url, err := s.Store.PresignGet(ctx, v.posterKey(), s.S.PlaybackTTL); err == nil {
			out.PosterUrl = url
		}
	}
	return out
}

// Keyset positions use microseconds; cursors store the exact column value.
func afterArgs(c *pageCursor) (time.Time, string) { return time.UnixMicro(c.AtUS).UTC(), c.ID }

func (s *Service) ListPublished(ctx context.Context, r *vgen.ListReq) (*vgen.VideoPage, error) {
	if r.Category != "" && !s.S.Categories[r.Category] {
		return nil, errs.Invalid("invalid_category", "Unknown topic.")
	}
	limit := pageLimit(r.Limit)
	return s.page(ctx, "videos.published", "c="+r.Category, r.Cursor, limit, func(cutoff time.Time, after *pageCursor) (*sql.Rows, error) {
		q := `SELECT ` + videoColumns + ` FROM videos WHERE live_at IS NOT NULL AND live_at <= ?`
		args := []any{cutoff}
		if r.Category != "" {
			q += ` AND category = ?`
			args = append(args, r.Category)
		}
		if after != nil {
			t, id := afterArgs(after)
			q += ` AND (live_at < ? OR (live_at = ? AND id < ?))`
			args = append(args, t, t, id)
		}
		q += ` ORDER BY live_at DESC, id DESC LIMIT ?`
		return s.DB.QueryContext(ctx, q, append(args, limit+1)...)
	}, func(v *videoRow) time.Time { return v.LiveAt.Time })
}

func (s *Service) ListMine(ctx context.Context, r *vgen.ListReq) (*vgen.VideoPage, error) {
	if err := requireViewer(r.Viewer); err != nil {
		return nil, err
	}
	limit := pageLimit(r.Limit)
	page, err := s.page(ctx, "videos.mine", "u="+itoa(r.Viewer.UserId), r.Cursor, limit, func(cutoff time.Time, after *pageCursor) (*sql.Rows, error) {
		q := `SELECT ` + videoColumns + ` FROM videos WHERE creator_id = ? AND created_at <= ?`
		args := []any{r.Viewer.UserId, cutoff}
		if after != nil {
			t, id := afterArgs(after)
			q += ` AND (created_at < ? OR (created_at = ? AND id < ?))`
			args = append(args, t, t, id)
		}
		q += ` ORDER BY created_at DESC, id DESC LIMIT ?`
		return s.DB.QueryContext(ctx, q, append(args, limit+1)...)
	}, func(v *videoRow) time.Time { return v.CreatedAt })
	if err != nil {
		return nil, err
	}
	return page, s.attachJobs(ctx, page)
}

func (s *Service) ReviewQueue(ctx context.Context, r *vgen.ListReq) (*vgen.VideoPage, error) {
	if err := requireViewer(r.Viewer); err != nil {
		return nil, err
	}
	if !r.Viewer.Moderator {
		return nil, errs.Forbidden("Moderators only.")
	}
	limit := pageLimit(r.Limit)
	// Oldest first, so nobody waits behind newer submissions.
	return s.page(ctx, "videos.review", "review", r.Cursor, limit, func(_ time.Time, after *pageCursor) (*sql.Rows, error) {
		q := `SELECT ` + videoColumns + ` FROM videos WHERE state = ?`
		args := []any{StatePendingReview}
		if after != nil {
			t, id := afterArgs(after)
			q += ` AND (updated_at > ? OR (updated_at = ? AND id > ?))`
			args = append(args, t, t, id)
		}
		q += ` ORDER BY updated_at, id LIMIT ?`
		return s.DB.QueryContext(ctx, q, append(args, limit+1)...)
	}, func(v *videoRow) time.Time { return v.UpdatedAt })
}

func (s *Service) attachJobs(ctx context.Context, page *vgen.VideoPage) error {
	if len(page.Videos) == 0 {
		return nil
	}
	args := make([]any, 0, len(page.Videos))
	byID := map[string]*vgen.Video{}
	for _, v := range page.Videos {
		args = append(args, v.Id)
		byID[v.Id] = v
	}
	rows, err := s.DB.QueryContext(ctx, `SELECT j.video_id, j.state, j.attempts, j.error_code FROM processing_jobs j
		JOIN videos v ON v.id = j.video_id AND v.generation = j.generation WHERE j.video_id IN (`+placeholders(len(args))+`)`, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		j := &vgen.JobStatus{}
		if err := rows.Scan(&id, &j.State, &j.Attempts, &j.ErrorCode); err != nil {
			return err
		}
		byID[id].Job = j
	}
	return rows.Err()
}

// MGetVideos is the hydration call used by the feed service. Unknown IDs are omitted.
func (s *Service) MGetVideos(ctx context.Context, r *vgen.MGetVideosReq) (*vgen.VideoPage, error) {
	page := &vgen.VideoPage{Videos: []*vgen.Video{}, Creators: map[int64]*base.Creator{}}
	if len(r.Ids) == 0 {
		return page, nil
	}
	if len(r.Ids) > 200 {
		return nil, errs.Invalid("too_many_ids", "Request at most 200 videos.")
	}
	args := make([]any, 0, len(r.Ids))
	for _, id := range r.Ids {
		if validID(id) {
			args = append(args, id)
		}
	}
	if len(args) == 0 {
		return page, nil
	}
	q := `SELECT ` + videoColumns + ` FROM videos WHERE id IN (` + placeholders(len(args)) + `)`
	if r.PublishedOnly {
		q += ` AND state = 'published'`
	}
	rows, err := s.DB.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var creators []int64
	for rows.Next() {
		v, err := scanVideo(rows)
		if err != nil {
			return nil, err
		}
		out := s.decorate(ctx, v)
		if r.WithPlayback && v.State == StatePublished {
			for _, x := range v.Renditions {
				if url, err := s.Store.PresignGet(ctx, x.key(v.OutputPrefix), s.S.PlaybackTTL); err == nil {
					out.Renditions = append(out.Renditions, &vgen.Rendition{Name: x.Name, Width: x.Width, Height: x.Height,
						Bitrate: x.Bitrate, Codec: x.Codec, Bytes: x.Bytes, Url: url})
				}
			}
		}
		page.Videos = append(page.Videos, out)
		creators = append(creators, v.CreatorID)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	page.Creators, err = s.creators(ctx, creators)
	return page, err
}

// GetPlayback authorizes playback once and returns directly signed MP4 URLs for every
// rendition. Segments never pass through the API: one signature per view, CDN-style.
func (s *Service) GetPlayback(ctx context.Context, r *vgen.UploadRef) (*vgen.Playback, error) {
	if !validID(r.VideoId) {
		return nil, errs.NotFound("Video not found.")
	}
	viewer := cleanViewer(r.Viewer)
	v, err := scanVideo(s.DB.QueryRowContext(ctx, `SELECT `+videoColumns+` FROM videos WHERE id = ?`, r.VideoId))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, errs.NotFound("Video not found.")
	}
	if err != nil {
		return nil, err
	}
	if v.State != StatePublished {
		allowed := viewer.UserId > 0 && (v.CreatorID == viewer.UserId || viewer.Moderator) && previewStates[v.State]
		if !allowed {
			return nil, errs.NotFound("Video not found.")
		}
	}
	if v.OutputPrefix == "" || len(v.Renditions) == 0 {
		return nil, errs.NotFound("Video not found.")
	}
	out := &vgen.Playback{Renditions: []*vgen.Rendition{}, ExpiresAtMs: s.now().Add(s.S.PlaybackTTL).UnixMilli()}
	for _, x := range v.Renditions {
		url, err := s.Store.PresignGet(ctx, x.key(v.OutputPrefix), s.S.PlaybackTTL)
		if err != nil {
			return nil, err
		}
		out.Renditions = append(out.Renditions, &vgen.Rendition{Name: x.Name, Width: x.Width, Height: x.Height, Bitrate: x.Bitrate,
			Codec: x.Codec, Bytes: x.Bytes, Url: url})
	}
	if out.PosterUrl, err = s.Store.PresignGet(ctx, v.posterKey(), s.S.PlaybackTTL); err != nil {
		return nil, err
	}
	return out, nil
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [24]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}
