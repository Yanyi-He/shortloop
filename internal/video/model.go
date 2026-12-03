package video

import (
	"database/sql"
	"encoding/json"
	"strings"
	"time"

	"github.com/Yanyi-He/shortloop/kitex_gen/base"
	vgen "github.com/Yanyi-He/shortloop/kitex_gen/video"
)

// Video states. The full machine:
//
//	initializing → uploading → queued ⇄ processing → ready → pending_review → published
//	                                         ↓                    ↓    ↑           ↓
//	                                       failed              rejected ─┘     withdrawn
//
// The owner may withdraw at any point; moderators approve, reject or remove.
const (
	StateInitializing  = "initializing"
	StateUploading     = "uploading"
	StateQueued        = "queued"
	StateProcessing    = "processing"
	StateReady         = "ready"
	StatePendingReview = "pending_review"
	StatePublished     = "published"
	StateRejected      = "rejected"
	StateFailed        = "failed"
	StateWithdrawn     = "withdrawn"

	JobQueued     = "queued"
	JobProcessing = "processing"
	JobSucceeded  = "succeeded"
	JobFailed     = "failed"
)

var activeStates = []string{StateInitializing, StateUploading, StateQueued, StateProcessing}

// previewStates may be played by the creator and moderators before publication.
var previewStates = map[string]bool{StateReady: true, StatePendingReview: true, StateRejected: true}

type rendition struct {
	Name    string `json:"name"`
	Width   int32  `json:"width"`
	Height  int32  `json:"height"`
	Bitrate int32  `json:"bitrate"`
	Codec   string `json:"codec"`
	Bytes   int64  `json:"bytes"`
}

type quality struct {
	SourceSHA256   string   `json:"source_sha256"`
	BlackSeconds   float64  `json:"black_seconds"`
	SilenceSeconds float64  `json:"silence_seconds"`
	Warnings       []string `json:"warnings"`
}

type videoRow struct {
	ID           string
	CreatorID    int64
	Title        string
	Description  string
	Category     string
	Language     string
	State        string
	Generation   int64
	SourceKey    string
	SourceETag   string
	SourceBytes  int64
	DurationMS   int32
	Width        int32
	Height       int32
	OutputPrefix string
	Renditions   []rendition
	Quality      quality
	PublishedAt  sql.NullTime
	ReviewNote   string
	CreatedAt    time.Time
	UpdatedAt    time.Time
	LiveAt       sql.NullTime
}

const videoColumns = `id, creator_id, title, description, category, language, state, generation, source_key, source_etag,
	source_bytes, duration_ms, width, height, output_prefix, renditions, quality, published_at, review_note, created_at, updated_at, live_at`

type scanner interface{ Scan(...any) error }

func scanVideo(s scanner) (*videoRow, error) {
	var v videoRow
	var renditions, q []byte
	if err := s.Scan(&v.ID, &v.CreatorID, &v.Title, &v.Description, &v.Category, &v.Language, &v.State, &v.Generation,
		&v.SourceKey, &v.SourceETag, &v.SourceBytes, &v.DurationMS, &v.Width, &v.Height, &v.OutputPrefix, &renditions, &q,
		&v.PublishedAt, &v.ReviewNote, &v.CreatedAt, &v.UpdatedAt, &v.LiveAt); err != nil {
		return nil, err
	}
	if len(renditions) > 0 {
		_ = json.Unmarshal(renditions, &v.Renditions)
	}
	if len(q) > 0 {
		_ = json.Unmarshal(q, &v.Quality)
	}
	return &v, nil
}

func ms(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

func (v *videoRow) toAPI() *vgen.Video {
	out := &vgen.Video{
		Id: v.ID, CreatorId: v.CreatorID, Title: v.Title, Description: v.Description, Category: v.Category,
		Language: v.Language, State: v.State, DurationMs: v.DurationMS, Width: v.Width, Height: v.Height,
		CreatedAtMs: ms(v.CreatedAt), ReviewNote: v.ReviewNote, QualityWarnings: v.Quality.Warnings, SourceBytes: v.SourceBytes,
	}
	if v.PublishedAt.Valid {
		out.PublishedAtMs = v.PublishedAt.Time.UnixMilli()
	}
	if out.QualityWarnings == nil {
		out.QualityWarnings = []string{}
	}
	return out
}

func (v *videoRow) posterKey() string { return v.OutputPrefix + "poster.jpg" }

func (r rendition) key(prefix string) string { return prefix + r.Name + ".mp4" }

func cleanViewer(v *base.Viewer) *base.Viewer {
	if v == nil {
		return &base.Viewer{}
	}
	return v
}

func placeholders(n int) string {
	return strings.TrimSuffix(strings.Repeat("?,", n), ",")
}
