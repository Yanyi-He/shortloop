package video

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/Yanyi-He/shortloop/internal/platform/db"
	"github.com/Yanyi-He/shortloop/internal/platform/errs"
	"github.com/Yanyi-He/shortloop/internal/platform/mq"
	"github.com/Yanyi-He/shortloop/internal/platform/outbox"
	vgen "github.com/Yanyi-He/shortloop/kitex_gen/video"
)

// Durable processing leases. Kafka only says "look at job X"; the jobs table is the source
// of truth. Every claim increments lease_version (a fencing token); heartbeats, completion and
// failure must present the current version before the lease expires, so a worker that was
// paused or partitioned can never commit over its successor.

type jobRow struct {
	ID, VideoID, State, ErrorCode string
	Generation                    int64
	Attempts                      int
	LeaseVersion                  int64
	LeaseExpiresAt                sql.NullTime
	AvailableAt                   time.Time
}

func lockJob(ctx context.Context, tx *sql.Tx, id string) (*jobRow, error) {
	var j jobRow
	err := tx.QueryRowContext(ctx, `SELECT id, video_id, state, error_code, generation, attempts, lease_version, lease_expires_at, available_at
		FROM processing_jobs WHERE id = ? FOR UPDATE`, id).
		Scan(&j.ID, &j.VideoID, &j.State, &j.ErrorCode, &j.Generation, &j.Attempts, &j.LeaseVersion, &j.LeaseExpiresAt, &j.AvailableAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, errs.NotFound("Job not found.")
	}
	return &j, err
}

func (s *Service) checkLease(j *jobRow, version int64) error {
	if j.State != JobProcessing || j.LeaseVersion != version || !j.LeaseExpiresAt.Valid || !j.LeaseExpiresAt.Time.After(s.now()) {
		return errs.Conflict("stale_lease", "Processing lease is stale.")
	}
	return nil
}

func outputPrefix(videoID, jobID string, version int64) string {
	return fmt.Sprintf("processed/%s/%s/%d/", videoID, jobID, version)
}

func (s *Service) ClaimJob(ctx context.Context, r *vgen.ClaimJobReq) (*vgen.Claim, error) {
	var claim *vgen.Claim
	err := db.Tx(ctx, s.DB, func(tx *sql.Tx) error {
		claim = &vgen.Claim{Acquired: false}
		j, err := lockJob(ctx, tx, r.JobId)
		if err != nil {
			return err
		}
		v, err := scanVideo(tx.QueryRowContext(ctx, `SELECT `+videoColumns+` FROM videos WHERE id = ? FOR UPDATE`, j.VideoID))
		if err != nil {
			return err
		}
		now := s.now()
		switch {
		case j.State == JobSucceeded || j.State == JobFailed,
			v.State != StateQueued && v.State != StateProcessing,
			v.Generation != j.Generation:
			return nil // terminal or superseded: acknowledge and drop the message
		case j.State == JobProcessing && j.LeaseExpiresAt.Valid && j.LeaseExpiresAt.Time.After(now):
			return nil // a live lease exists; the recovery sweep owns it if that worker dies
		case j.AvailableAt.After(now):
			return nil // backoff not elapsed; the sweep re-enqueues when it is
		case j.Attempts >= s.S.MaxAttempts:
			return s.fail(ctx, tx, j, "attempts_exhausted")
		}
		j.Attempts++
		j.LeaseVersion++
		if _, err = tx.ExecContext(ctx, `UPDATE processing_jobs SET state = ?, attempts = ?, lease_version = ?, lease_expires_at = ?, updated_at = ? WHERE id = ?`,
			JobProcessing, j.Attempts, j.LeaseVersion, now.Add(time.Duration(s.S.LeaseSeconds)*time.Second), now, j.ID); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE videos SET state = ?, updated_at = ? WHERE id = ?`, StateProcessing, now, v.ID); err != nil {
			return err
		}
		claim = &vgen.Claim{Acquired: true, JobId: j.ID, VideoId: v.ID, LeaseVersion: j.LeaseVersion, LeaseSeconds: int32(s.S.LeaseSeconds),
			SourceKey: v.SourceKey, SourceEtag: v.SourceETag, SourceBytes: v.SourceBytes, OutputPrefix: outputPrefix(v.ID, j.ID, j.LeaseVersion),
			MaxDurationMs: s.S.MaxDurationMS}
		return nil
	})
	return claim, err
}

func (s *Service) Heartbeat(ctx context.Context, r *vgen.LeaseReq) error {
	return db.Tx(ctx, s.DB, func(tx *sql.Tx) error {
		j, err := lockJob(ctx, tx, r.JobId)
		if err != nil {
			return err
		}
		if err = s.checkLease(j, r.LeaseVersion); err != nil {
			return err
		}
		var state string
		var generation int64
		if err = tx.QueryRowContext(ctx, `SELECT state, generation FROM videos WHERE id = ?`, j.VideoID).Scan(&state, &generation); err != nil {
			return err
		}
		if state != StateProcessing || generation != j.Generation {
			return errs.Conflict("stale_lease", "The video is no longer processing.") // e.g. withdrawn mid-encode
		}
		_, err = tx.ExecContext(ctx, `UPDATE processing_jobs SET lease_expires_at = ?, updated_at = ? WHERE id = ?`,
			s.now().Add(time.Duration(s.S.LeaseSeconds)*time.Second), s.now(), j.ID)
		return err
	})
}

var renditionName = regexp.MustCompile(`^[1-9][0-9]{1,3}p(-hevc)?$`)

func validateResult(r *vgen.CompleteJobReq, max int32) error {
	if r.DurationMs < 1 || r.DurationMs > max || r.Width < 16 || r.Width > 4096 || r.Height < 16 || r.Height > 4096 ||
		len(r.Renditions) == 0 || len(r.Renditions) > 6 || r.Quality == nil || len(r.Quality.SourceSha256) != 64 {
		return errs.Invalid("invalid_result", "Processing result is incomplete.")
	}
	for _, x := range r.Renditions {
		if !renditionName.MatchString(x.Name) || x.Width < 16 || x.Height < 16 || x.Bitrate < 1 || x.Bytes < 1 ||
			(x.Codec != "h264" && x.Codec != "hevc") {
			return errs.Invalid("invalid_result", "Invalid rendition metadata.")
		}
	}
	return nil
}

func (s *Service) CompleteJob(ctx context.Context, r *vgen.CompleteJobReq) error {
	if err := validateResult(r, s.S.MaxDurationMS); err != nil {
		return err
	}
	var videoID string
	if err := s.DB.QueryRowContext(ctx, `SELECT video_id FROM processing_jobs WHERE id = ?`, r.JobId).Scan(&videoID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return errs.NotFound("Job not found.")
		}
		return err
	}
	prefix := outputPrefix(videoID, r.JobId, r.LeaseVersion)
	if r.OutputPrefix != prefix {
		return errs.Conflict("invalid_output", "The output belongs to another processing attempt.")
	}
	// Verify artifacts exist before taking locks; storage calls never run under a row lock.
	for _, x := range r.Renditions {
		head, err := s.Store.Head(ctx, prefix+x.Name+".mp4")
		if err != nil {
			return err
		}
		if head == nil || head.Bytes != x.Bytes {
			return errs.Conflict("incomplete_output", "A rendition is missing or truncated.")
		}
	}
	if head, err := s.Store.Head(ctx, prefix+"poster.jpg"); err != nil || head == nil {
		if err != nil {
			return err
		}
		return errs.Conflict("incomplete_output", "The poster is missing.")
	}
	renditions := make([]rendition, len(r.Renditions))
	for i, x := range r.Renditions {
		renditions[i] = rendition{Name: x.Name, Width: x.Width, Height: x.Height, Bitrate: x.Bitrate, Codec: x.Codec, Bytes: x.Bytes}
	}
	rJSON, _ := json.Marshal(renditions)
	warnings := r.Quality.Warnings
	if warnings == nil {
		warnings = []string{}
	}
	qJSON, _ := json.Marshal(quality{SourceSHA256: r.Quality.SourceSha256, BlackSeconds: r.Quality.BlackSeconds,
		SilenceSeconds: r.Quality.SilenceSeconds, Warnings: warnings})
	return db.Tx(ctx, s.DB, func(tx *sql.Tx) error {
		j, err := lockJob(ctx, tx, r.JobId)
		if err != nil {
			return err
		}
		if j.State == JobSucceeded && j.LeaseVersion == r.LeaseVersion {
			return nil // completion retried after a lost response
		}
		if err = s.checkLease(j, r.LeaseVersion); err != nil {
			return err
		}
		var state string
		var generation int64
		if err = tx.QueryRowContext(ctx, `SELECT state, generation FROM videos WHERE id = ? FOR UPDATE`, j.VideoID).Scan(&state, &generation); err != nil {
			return err
		}
		if state != StateProcessing || generation != j.Generation {
			return errs.Conflict("stale_lease", "The video is no longer processing.")
		}
		now := s.now()
		if _, err = tx.ExecContext(ctx, `UPDATE videos SET state = ?, output_prefix = ?, duration_ms = ?, width = ?, height = ?, renditions = ?, quality = ?, updated_at = ?
			WHERE id = ?`, StateReady, prefix, r.DurationMs, r.Width, r.Height, string(rJSON), string(qJSON), now, j.VideoID); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE processing_jobs SET state = ?, finished_at = ?, lease_expires_at = NULL, error_code = '', updated_at = ? WHERE id = ?`,
			JobSucceeded, now, now, j.ID); err != nil {
			return err
		}
		_, err = outbox.Emit(ctx, tx, mq.TopicLifecycle, j.VideoID, "video.processing.completed",
			map[string]any{"video_id": j.VideoID, "job_id": j.ID}, time.Time{})
		return err
	})
}

var errorCode = regexp.MustCompile(`^[a-z_]{1,60}$`)

func (s *Service) FailJob(ctx context.Context, r *vgen.LeaseReq) error {
	code := r.ErrorCode
	if !errorCode.MatchString(code) {
		code = "processing_failed" // never persist free-form worker text
	}
	return db.Tx(ctx, s.DB, func(tx *sql.Tx) error {
		j, err := lockJob(ctx, tx, r.JobId)
		if err != nil {
			return err
		}
		if j.LeaseVersion == r.LeaseVersion && (j.State == JobQueued || j.State == JobFailed) {
			return nil // already recorded
		}
		if err = s.checkLease(j, r.LeaseVersion); err != nil {
			return err
		}
		return s.fail(ctx, tx, j, code)
	})
}

// fail either schedules a retry with exponential backoff or, once attempts are exhausted,
// marks the job and video failed and dead-letters it for operators.
func (s *Service) fail(ctx context.Context, tx *sql.Tx, j *jobRow, code string) error {
	now := s.now()
	if j.Attempts >= s.S.MaxAttempts {
		if _, err := tx.ExecContext(ctx, `UPDATE processing_jobs SET state = ?, error_code = ?, finished_at = ?, lease_expires_at = NULL, updated_at = ? WHERE id = ?`,
			JobFailed, code, now, now, j.ID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE videos SET state = ?, updated_at = ? WHERE id = ? AND state IN (?, ?)`,
			StateFailed, now, j.VideoID, StateQueued, StateProcessing); err != nil {
			return err
		}
		_, err := outbox.Emit(ctx, tx, mq.TopicDeadLetter, j.VideoID, "video.processing.exhausted",
			map[string]any{"job_id": j.ID, "video_id": j.VideoID, "error_code": code, "attempts": j.Attempts}, time.Time{})
		return err
	}
	backoff := time.Duration(min(300, 5<<max(0, j.Attempts-1))) * time.Second
	if _, err := tx.ExecContext(ctx, `UPDATE processing_jobs SET state = ?, error_code = ?, available_at = ?, last_enqueued_at = ?, lease_expires_at = NULL, updated_at = ? WHERE id = ?`,
		JobQueued, code, now.Add(backoff), now, now, j.ID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE videos SET state = ?, updated_at = ? WHERE id = ? AND state = ?`, StateQueued, now, j.VideoID, StateProcessing); err != nil {
		return err
	}
	return s.enqueue(ctx, tx, j.ID, j.VideoID, j.Generation, now.Add(backoff))
}

// RecoverJobs repairs work independently of Kafka offsets: expired leases are failed (and
// retried), and queued jobs whose message may have been consumed early are re-enqueued.
// SKIP LOCKED lets every replica run the sweep without coordination.
func (s *Service) RecoverJobs(ctx context.Context, limit int) (int, error) {
	recovered := 0
	err := db.Tx(ctx, s.DB, func(tx *sql.Tx) error {
		recovered = 0
		rows, err := tx.QueryContext(ctx, `SELECT id FROM processing_jobs WHERE state = ? AND lease_expires_at <= ? ORDER BY lease_expires_at LIMIT ? FOR UPDATE SKIP LOCKED`,
			JobProcessing, s.now(), limit)
		if err != nil {
			return err
		}
		ids := collect(rows)
		for _, id := range ids {
			j, err := lockJob(ctx, tx, id)
			if err != nil {
				return err
			}
			if err = s.fail(ctx, tx, j, "lease_expired"); err != nil {
				return err
			}
			recovered++
		}
		return nil
	})
	if err != nil {
		return recovered, err
	}
	err = db.Tx(ctx, s.DB, func(tx *sql.Tx) error {
		now := s.now()
		rows, err := tx.QueryContext(ctx, `SELECT id, video_id, generation FROM processing_jobs WHERE state = ? AND available_at <= ? AND last_enqueued_at <= ?
			ORDER BY available_at LIMIT ? FOR UPDATE SKIP LOCKED`, JobQueued, now, now.Add(-2*time.Minute), limit)
		if err != nil {
			return err
		}
		type q struct {
			id, video string
			gen       int64
		}
		var batch []q
		for rows.Next() {
			var x q
			if err := rows.Scan(&x.id, &x.video, &x.gen); err != nil {
				rows.Close()
				return err
			}
			batch = append(batch, x)
		}
		rows.Close()
		for _, x := range batch {
			if err := s.enqueue(ctx, tx, x.id, x.video, x.gen, now); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `UPDATE processing_jobs SET last_enqueued_at = ?, updated_at = ? WHERE id = ?`, now, now, x.id); err != nil {
				return err
			}
			recovered++
		}
		return nil
	})
	return recovered, err
}

func collect(rows *sql.Rows) []string {
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if rows.Scan(&id) == nil {
			ids = append(ids, id)
		}
	}
	return ids
}
