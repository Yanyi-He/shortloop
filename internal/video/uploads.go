package video

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/Yanyi-He/shortloop/internal/platform/db"
	"github.com/Yanyi-He/shortloop/internal/platform/errs"
	"github.com/Yanyi-He/shortloop/internal/platform/mq"
	"github.com/Yanyi-He/shortloop/internal/platform/objstore"
	"github.com/Yanyi-He/shortloop/internal/platform/outbox"
	"github.com/Yanyi-He/shortloop/kitex_gen/base"
	vgen "github.com/Yanyi-He/shortloop/kitex_gen/video"
)

// Resumable multipart uploads. Storage calls never run inside a database transaction:
// each storage operation is bracketed by a short "operation lease" so retries and
// concurrent requests cannot interleave, and a crash mid-operation is recoverable.

type uploadRow struct {
	VideoID, IdempotencyKey, Fingerprint, UploadID, ContentType string
	CreatorID                                                   int64
	PartSize                                                    int64
	ExpiresAt                                                   time.Time
	OperationToken                                              sql.NullString
	OperationExpiresAt, CompletedAt, AbortedAt                  sql.NullTime
}

const uploadColumns = `video_id, creator_id, idempotency_key, fingerprint, upload_id, content_type, part_size, expires_at,
	operation_token, operation_expires_at, completed_at, aborted_at`

func scanUpload(s scanner) (*uploadRow, error) {
	var u uploadRow
	err := s.Scan(&u.VideoID, &u.CreatorID, &u.IdempotencyKey, &u.Fingerprint, &u.UploadID, &u.ContentType, &u.PartSize,
		&u.ExpiresAt, &u.OperationToken, &u.OperationExpiresAt, &u.CompletedAt, &u.AbortedAt)
	return &u, err
}

func (s *Service) validateStart(r *vgen.StartUploadReq) error {
	switch {
	case len(r.IdempotencyKey) < 8 || len(r.IdempotencyKey) > 80:
		return errs.Invalid("invalid_idempotency_key", "An Idempotency-Key of 8–80 characters is required.")
	case len([]rune(r.Title)) == 0 || len([]rune(r.Title)) > 160:
		return errs.Invalid("invalid_title", "Give the video a title of up to 160 characters.")
	case len([]rune(r.Description)) > 2000:
		return errs.Invalid("invalid_description", "The description is too long.")
	case !s.S.Categories[r.Category]:
		return errs.Invalid("invalid_category", "Choose a topic.")
	case !s.S.Languages[r.Language]:
		return errs.Invalid("invalid_language", "Choose a language.")
	case !s.S.ContentTypes[r.ContentType]:
		return errs.Invalid("unsupported_type", "Upload an MP4, MOV or WebM file.")
	case r.SourceBytes <= 0 || r.SourceBytes > s.S.MaxSourceBytes:
		return errs.Invalid("source_too_large", fmt.Sprintf("Videos can be up to %d MB.", s.S.MaxSourceBytes>>20))
	}
	return nil
}

func partCount(bytes, size int64) int64 { return (bytes + size - 1) / size }

func (s *Service) describe(ctx context.Context, u *uploadRow, state string, sourceBytes int64, withParts bool) (*vgen.UploadSession, error) {
	out := &vgen.UploadSession{
		VideoId: u.VideoID, State: state, PartSize: int32(u.PartSize), PartCount: int32(partCount(sourceBytes, u.PartSize)),
		ExpiresAtMs: u.ExpiresAt.UnixMilli(), Completed: u.CompletedAt.Valid, Aborted: u.AbortedAt.Valid, Parts: []*vgen.UploadedPart{},
	}
	if withParts && u.UploadID != "" && !u.CompletedAt.Valid && !u.AbortedAt.Valid {
		// Resume state comes from storage, never from the browser.
		parts, err := s.Store.ListParts(ctx, "sources/"+u.VideoID+"/original", u.UploadID)
		if err != nil {
			return nil, err
		}
		for _, p := range parts {
			out.Parts = append(out.Parts, &vgen.UploadedPart{Number: p.Number, Etag: p.ETag, Bytes: p.Bytes})
		}
	}
	return out, nil
}

// claimOperation takes a 60 s lease on an upload row; the caller must hold the row lock.
func (s *Service) claimOperation(ctx context.Context, tx *sql.Tx, u *uploadRow) (string, error) {
	now := s.now()
	if u.OperationExpiresAt.Valid && u.OperationExpiresAt.Time.After(now) {
		return "", errs.Conflict("upload_in_progress", "The upload is being updated. Try again shortly.")
	}
	token := uuid.NewString()
	_, err := tx.ExecContext(ctx, `UPDATE upload_sessions SET operation_token = ?, operation_expires_at = ?, updated_at = ? WHERE video_id = ?`,
		token, now.Add(time.Minute), now, u.VideoID)
	return token, err
}

func (s *Service) releaseOperation(videoID, token string) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, _ = s.DB.ExecContext(ctx, `UPDATE upload_sessions SET operation_expires_at = ? WHERE video_id = ? AND operation_token = ?`, s.now(), videoID, token)
}

func (s *Service) StartUpload(ctx context.Context, r *vgen.StartUploadReq) (*vgen.UploadSession, error) {
	if err := requireViewer(r.Viewer); err != nil {
		return nil, err
	}
	if err := s.validateStart(r); err != nil {
		return nil, err
	}
	if err := s.UpsertUser(ctx, r.Viewer); err != nil {
		return nil, err
	}
	digest := fingerprint([]any{r.Title, r.Description, r.Category, r.Language, r.ContentType, r.SourceBytes})
	var u *uploadRow
	var token string
	var done *vgen.UploadSession
	err := db.Tx(ctx, s.DB, func(tx *sql.Tx) error {
		done, u, token = nil, nil, ""
		// Serialize admission per creator only: lock the creator's projection row.
		if _, err := tx.ExecContext(ctx, `SELECT id FROM users WHERE id = ? FOR UPDATE`, r.Viewer.UserId); err != nil {
			return err
		}
		existing, err := scanUpload(tx.QueryRowContext(ctx, `SELECT `+uploadColumns+` FROM upload_sessions WHERE creator_id = ? AND idempotency_key = ? FOR UPDATE`,
			r.Viewer.UserId, r.IdempotencyKey))
		switch {
		case err == nil:
			if existing.Fingerprint != digest {
				return errs.Conflict("idempotency_conflict", "This Idempotency-Key was used for a different upload.")
			}
			if existing.AbortedAt.Valid {
				return errs.Conflict("upload_closed", "This upload was cancelled. Start a new upload.")
			}
			if !existing.ExpiresAt.After(s.now()) {
				return errs.Conflict("upload_expired", "This upload expired. Start a new upload.")
			}
			if existing.UploadID != "" || existing.CompletedAt.Valid {
				var state string
				if err := tx.QueryRowContext(ctx, `SELECT state FROM videos WHERE id = ?`, existing.VideoID).Scan(&state); err != nil {
					return err
				}
				done, err = s.describe(ctx, existing, state, r.SourceBytes, false)
				return err
			}
			u = existing
		case errors.Is(err, sql.ErrNoRows):
			var active int
			if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM videos WHERE creator_id = ? AND state IN (?, ?, ?, ?)`,
				r.Viewer.UserId, activeStates[0], activeStates[1], activeStates[2], activeStates[3]).Scan(&active); err != nil {
				return err
			}
			if active >= s.S.MaxActiveUploads {
				return errs.TooMany("upload_capacity", "Finish an active upload before starting another.")
			}
			id := uuid.Must(uuid.NewV7()).String() // time-ordered: B-tree inserts stay append-mostly
			now := s.now()
			if _, err := tx.ExecContext(ctx, `INSERT INTO videos (id, creator_id, title, description, category, language, state, source_key,
				source_bytes, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
				id, r.Viewer.UserId, r.Title, r.Description, r.Category, r.Language, StateInitializing, "sources/"+id+"/original",
				r.SourceBytes, now, now); err != nil {
				return err
			}
			u = &uploadRow{VideoID: id, CreatorID: r.Viewer.UserId, IdempotencyKey: r.IdempotencyKey, Fingerprint: digest,
				ContentType: r.ContentType, PartSize: s.S.PartSize, ExpiresAt: now.Add(s.S.UploadTTL)}
			if _, err := tx.ExecContext(ctx, `INSERT INTO upload_sessions (video_id, creator_id, idempotency_key, fingerprint, content_type,
				part_size, expires_at, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
				u.VideoID, u.CreatorID, u.IdempotencyKey, u.Fingerprint, u.ContentType, u.PartSize, u.ExpiresAt, now, now); err != nil {
				return err
			}
		default:
			return err
		}
		token, err = s.claimOperation(ctx, tx, u)
		return err
	})
	if err != nil || done != nil {
		return done, err
	}
	handle, err := s.Store.BeginMultipart(ctx, "sources/"+u.VideoID+"/original", u.ContentType)
	if err != nil {
		s.releaseOperation(u.VideoID, token)
		return nil, err
	}
	err = db.Tx(ctx, s.DB, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `UPDATE upload_sessions SET upload_id = ?, operation_expires_at = NULL, updated_at = ?
			WHERE video_id = ? AND operation_token = ? AND aborted_at IS NULL`, handle, s.now(), u.VideoID, token)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			// Our lease was superseded; this storage handle is an orphan the bucket lifecycle removes.
			return errs.Conflict("upload_in_progress", "Upload initialization expired. Resume the upload.")
		}
		_, err = tx.ExecContext(ctx, `UPDATE videos SET state = ?, updated_at = ? WHERE id = ? AND state = ?`, StateUploading, s.now(), u.VideoID, StateInitializing)
		return err
	})
	if err != nil {
		return nil, err
	}
	u.UploadID = handle
	return s.describe(ctx, u, StateUploading, r.SourceBytes, false)
}

func (s *Service) ownedUpload(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, viewer *base.Viewer, videoID string, lock bool) (*uploadRow, *videoRow, error) {
	suffix := ""
	if lock {
		suffix = " FOR UPDATE"
	}
	u, err := scanUpload(q.QueryRowContext(ctx, `SELECT `+uploadColumns+` FROM upload_sessions WHERE video_id = ? AND creator_id = ?`+suffix, videoID, viewer.UserId))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, errs.NotFound("Upload not found.") // foreign uploads are indistinguishable from missing ones
	}
	if err != nil {
		return nil, nil, err
	}
	v, err := scanVideo(q.QueryRowContext(ctx, `SELECT `+videoColumns+` FROM videos WHERE id = ?`+suffix, videoID))
	return u, v, err
}

func (s *Service) GetUpload(ctx context.Context, r *vgen.UploadRef) (*vgen.UploadSession, error) {
	if err := requireViewer(r.Viewer); err != nil {
		return nil, err
	}
	u, v, err := s.ownedUpload(ctx, s.DB, r.Viewer, r.VideoId, false)
	if err != nil {
		return nil, err
	}
	return s.describe(ctx, u, v.State, v.SourceBytes, true)
}

func (s *Service) writable(u *uploadRow) error {
	if u.AbortedAt.Valid || u.CompletedAt.Valid || !u.ExpiresAt.After(s.now()) {
		return errs.Conflict("upload_closed", "This upload is closed or expired.")
	}
	if u.UploadID == "" {
		return errs.Conflict("upload_in_progress", "Upload initialization is still in progress.")
	}
	return nil
}

func (s *Service) SignParts(ctx context.Context, r *vgen.SignPartsReq) ([]*vgen.SignedPart, error) {
	if err := requireViewer(r.Viewer); err != nil {
		return nil, err
	}
	if len(r.Numbers) == 0 || len(r.Numbers) > 32 {
		return nil, errs.Invalid("invalid_part", "Request between 1 and 32 parts at a time.")
	}
	u, v, err := s.ownedUpload(ctx, s.DB, r.Viewer, r.VideoId, false)
	if err != nil {
		return nil, err
	}
	if err = s.writable(u); err != nil {
		return nil, err
	}
	total := partCount(v.SourceBytes, u.PartSize)
	out := make([]*vgen.SignedPart, 0, len(r.Numbers))
	for _, n := range r.Numbers {
		if n < 1 || int64(n) > total {
			return nil, errs.Invalid("invalid_part", "Invalid part number.")
		}
		url, err := s.Store.PresignPart(ctx, v.SourceKey, u.UploadID, n, 15*time.Minute)
		if err != nil {
			return nil, err
		}
		out = append(out, &vgen.SignedPart{Number: n, Url: url})
	}
	return out, nil
}

func (s *Service) CompleteUpload(ctx context.Context, r *vgen.CompleteUploadReq) (*vgen.Video, error) {
	if err := requireViewer(r.Viewer); err != nil {
		return nil, err
	}
	var u *uploadRow
	var v *videoRow
	var token string
	var finished *videoRow
	err := db.Tx(ctx, s.DB, func(tx *sql.Tx) error {
		var err error
		finished = nil
		u, v, err = s.ownedUpload(ctx, tx, r.Viewer, r.VideoId, true)
		if err != nil {
			return err
		}
		if u.CompletedAt.Valid {
			finished = v // a retried completion is a harmless success
			return nil
		}
		if err = s.writable(u); err != nil {
			return err
		}
		expected := partCount(v.SourceBytes, u.PartSize)
		if int64(len(r.Parts)) != expected {
			return errs.Invalid("invalid_parts", "Supply every part in ascending order.")
		}
		for i, p := range r.Parts {
			if p.Number != int32(i+1) || p.Etag == "" || len(p.Etag) > 102 {
				return errs.Invalid("invalid_parts", "Supply every part in ascending order.")
			}
		}
		token, err = s.claimOperation(ctx, tx, u)
		return err
	})
	if err != nil {
		return nil, err
	}
	if finished != nil {
		return finished.toAPI(), nil
	}
	// HEAD first: it recovers a multipart completion that succeeded in storage but whose
	// response was lost before we recorded it.
	head, err := s.Store.Head(ctx, v.SourceKey)
	if err == nil && head == nil {
		parts := make([]objstore.Part, len(r.Parts))
		for i, p := range r.Parts {
			parts[i] = objstore.Part{Number: p.Number, ETag: p.Etag}
		}
		if err = s.Store.CompleteMultipart(ctx, v.SourceKey, u.UploadID, parts); err == nil {
			head, err = s.Store.Head(ctx, v.SourceKey)
		}
	}
	if err == nil && (head == nil || head.Bytes != v.SourceBytes) {
		err = errs.Invalid("source_size_mismatch", "The uploaded file does not match the declared size.")
	}
	if err != nil {
		s.releaseOperation(u.VideoID, token)
		return nil, err
	}
	err = db.Tx(ctx, s.DB, func(tx *sql.Tx) error {
		finished = nil
		var current sql.NullString
		var completed sql.NullTime
		if err := tx.QueryRowContext(ctx, `SELECT operation_token, completed_at FROM upload_sessions WHERE video_id = ? FOR UPDATE`, u.VideoID).
			Scan(&current, &completed); err != nil {
			return err
		}
		locked, err := scanVideo(tx.QueryRowContext(ctx, `SELECT `+videoColumns+` FROM videos WHERE id = ? FOR UPDATE`, u.VideoID))
		if err != nil {
			return err
		}
		if completed.Valid {
			finished = locked
			return nil
		}
		if current.String != token {
			return errs.Conflict("upload_in_progress", "Upload operation was superseded.")
		}
		if locked.State != StateUploading {
			return errs.Conflict("upload_closed", "This video was withdrawn.")
		}
		now := s.now()
		if _, err = tx.ExecContext(ctx, `UPDATE videos SET state = ?, source_etag = ?, updated_at = ? WHERE id = ?`, StateQueued, head.ETag, now, u.VideoID); err != nil {
			return err
		}
		jobID := uuid.Must(uuid.NewV7()).String()
		// The unique (video_id, generation) key makes a second job for the same upload impossible.
		if _, err = tx.ExecContext(ctx, `INSERT INTO processing_jobs (id, video_id, generation, state, available_at, last_enqueued_at, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, jobID, u.VideoID, locked.Generation, JobQueued, now, now, now, now); err != nil {
			return err
		}
		if err = s.enqueue(ctx, tx, jobID, u.VideoID, locked.Generation, now); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE upload_sessions SET completed_at = ?, operation_expires_at = NULL, updated_at = ? WHERE video_id = ?`, now, now, u.VideoID); err != nil {
			return err
		}
		locked.State, locked.SourceETag = StateQueued, head.ETag
		finished = locked
		return nil
	})
	if err != nil {
		return nil, err
	}
	return finished.toAPI(), nil
}

func (s *Service) AbortUpload(ctx context.Context, r *vgen.UploadRef) error {
	if err := requireViewer(r.Viewer); err != nil {
		return err
	}
	var u *uploadRow
	var v *videoRow
	var token string
	var done bool
	err := db.Tx(ctx, s.DB, func(tx *sql.Tx) error {
		var err error
		u, v, err = s.ownedUpload(ctx, tx, r.Viewer, r.VideoId, true)
		if err != nil {
			return err
		}
		if u.AbortedAt.Valid {
			done = true
			return nil
		}
		if u.CompletedAt.Valid {
			return errs.Conflict("upload_closed", "This upload has already completed.")
		}
		token, err = s.claimOperation(ctx, tx, u)
		return err
	})
	if err != nil || done {
		return err
	}
	if u.UploadID != "" {
		if err = s.Store.AbortMultipart(ctx, v.SourceKey, u.UploadID); err != nil {
			s.releaseOperation(u.VideoID, token)
			return err
		}
	}
	return db.Tx(ctx, s.DB, func(tx *sql.Tx) error {
		now := s.now()
		res, err := tx.ExecContext(ctx, `UPDATE upload_sessions SET aborted_at = ?, operation_expires_at = NULL, updated_at = ? WHERE video_id = ? AND operation_token = ?`,
			now, now, u.VideoID, token)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return errs.Conflict("upload_in_progress", "Upload operation was superseded.")
		}
		_, err = tx.ExecContext(ctx, `UPDATE videos SET state = ?, updated_at = ? WHERE id = ?`, StateWithdrawn, now, u.VideoID)
		return err
	})
}

func (s *Service) enqueue(ctx context.Context, tx *sql.Tx, jobID, videoID string, generation int64, at time.Time) error {
	_, err := outbox.Emit(ctx, tx, mq.TopicJobs, videoID, "video.processing.requested",
		map[string]any{"job_id": jobID, "video_id": videoID, "generation": generation}, at)
	return err
}
