//go:build integration

package video

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Yanyi-He/shortloop/internal/platform/cursor"
	"github.com/Yanyi-He/shortloop/internal/platform/errs"
	"github.com/Yanyi-He/shortloop/internal/testutil"
	"github.com/Yanyi-He/shortloop/kitex_gen/base"
	vgen "github.com/Yanyi-He/shortloop/kitex_gen/video"
)

type clock struct{ t atomic.Int64 }

func (c *clock) now() time.Time          { return time.UnixMicro(c.t.Load()).UTC() }
func (c *clock) advance(d time.Duration) { c.t.Add(d.Microseconds()) }

func setup(t *testing.T) (*Service, *testutil.Store, *clock) {
	conn := testutil.MySQL(t, Migrations())
	store := testutil.NewStore()
	c := &clock{}
	c.t.Store(time.Now().UTC().Truncate(time.Millisecond).UnixMicro())
	s := &Service{DB: conn, Store: store, Cursors: cursor.Signer{Key: []byte("test-cursor-key"), MaxAge: time.Hour}, S: DefaultSettings(), Now: c.now}
	s.S.PartSize = 5 << 20
	return s, store, c
}

var creator = &base.Viewer{UserId: 11, Username: "creator", DisplayName: "Creator"}
var moderator = &base.Viewer{UserId: 99, Username: "mod", Moderator: true}

func startUpload(t *testing.T, s *Service, store *testutil.Store, size int64, key string) *vgen.UploadSession {
	t.Helper()
	up, err := s.StartUpload(context.Background(), &vgen.StartUploadReq{Viewer: creator, IdempotencyKey: key, Title: "Clip", Category: "life",
		Language: "en", ContentType: "video/mp4", SourceBytes: size})
	if err != nil {
		t.Fatal(err)
	}
	for n := int32(1); n <= up.PartCount; n++ {
		part := s.S.PartSize
		if int64(n) == int64(up.PartCount) {
			part = size - s.S.PartSize*int64(up.PartCount-1)
		}
		store.PutPart("up-sources/"+up.VideoId+"/original", n, part)
	}
	return up
}

func parts(n int32) []*vgen.UploadedPart {
	out := make([]*vgen.UploadedPart, n)
	for i := range out {
		out[i] = &vgen.UploadedPart{Number: int32(i + 1), Etag: "etag"}
	}
	return out
}

func count(t *testing.T, db *sql.DB, q string, args ...any) int {
	t.Helper()
	var n int
	if err := db.QueryRow(q, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// Twenty clients race to complete the same upload (double clicks, retries after timeouts).
// Exactly one processing job and one job event may exist afterwards.
func TestConcurrentCompletionCreatesExactlyOneJob(t *testing.T) {
	s, store, _ := setup(t)
	store.Delay = 20 * time.Millisecond
	up := startUpload(t, s, store, 12<<20, "race-complete-1")
	var wg sync.WaitGroup
	var ok, busy atomic.Int32
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := s.CompleteUpload(context.Background(), &vgen.CompleteUploadReq{Viewer: creator, VideoId: up.VideoId, Parts: parts(up.PartCount)})
			switch {
			case err == nil:
				ok.Add(1)
			case errs.Is(err, "upload_in_progress"):
				busy.Add(1)
			default:
				t.Errorf("unexpected error: %v", err)
			}
		}()
	}
	wg.Wait()
	if n := count(t, s.DB, `SELECT COUNT(*) FROM processing_jobs WHERE video_id = ?`, up.VideoId); n != 1 {
		t.Fatalf("%d jobs, want 1", n)
	}
	if n := count(t, s.DB, `SELECT COUNT(*) FROM outbox WHERE topic = 'sl.video.jobs.v1' AND msg_key = ?`, up.VideoId); n != 1 {
		t.Fatalf("%d job events, want 1", n)
	}
	if ok.Load() == 0 {
		t.Fatal("no completion succeeded")
	}
	t.Logf("succeeded=%d told-to-retry=%d storage-completes=%d", ok.Load(), busy.Load(), store.Completes)
}

func TestIdempotentStart(t *testing.T) {
	s, store, _ := setup(t)
	a := startUpload(t, s, store, 1<<20, "idem-key-0001")
	b := startUpload(t, s, store, 1<<20, "idem-key-0001")
	if a.VideoId != b.VideoId {
		t.Fatal("same key created two uploads")
	}
	_, err := s.StartUpload(context.Background(), &vgen.StartUploadReq{Viewer: creator, IdempotencyKey: "idem-key-0001", Title: "Other",
		Category: "life", Language: "en", ContentType: "video/mp4", SourceBytes: 1 << 20})
	if !errs.Is(err, "idempotency_conflict") {
		t.Fatalf("reused key with a different body: %v", err)
	}
}

func queued(t *testing.T, s *Service, store *testutil.Store, key string) (videoID, jobID string) {
	up := startUpload(t, s, store, 1<<20, key)
	if _, err := s.CompleteUpload(context.Background(), &vgen.CompleteUploadReq{Viewer: creator, VideoId: up.VideoId, Parts: parts(up.PartCount)}); err != nil {
		t.Fatal(err)
	}
	if err := s.DB.QueryRow(`SELECT id FROM processing_jobs WHERE video_id = ?`, up.VideoId).Scan(&jobID); err != nil {
		t.Fatal(err)
	}
	return up.VideoId, jobID
}

func TestConcurrentClaimsHaveOneWinner(t *testing.T) {
	s, store, _ := setup(t)
	_, job := queued(t, s, store, "claim-race-001")
	var wg sync.WaitGroup
	var winners atomic.Int32
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := s.ClaimJob(context.Background(), &vgen.ClaimJobReq{JobId: job})
			if err != nil {
				t.Errorf("claim: %v", err)
				return
			}
			if c.Acquired {
				winners.Add(1)
			}
		}()
	}
	wg.Wait()
	if winners.Load() != 1 {
		t.Fatalf("%d workers acquired the lease, want 1", winners.Load())
	}
}

func result(c *vgen.Claim, store *testutil.Store) *vgen.CompleteJobReq {
	store.Put(c.OutputPrefix+"360p.mp4", 1000)
	store.Put(c.OutputPrefix+"poster.jpg", 10)
	return &vgen.CompleteJobReq{JobId: c.JobId, LeaseVersion: c.LeaseVersion, OutputPrefix: c.OutputPrefix, DurationMs: 8000, Width: 360, Height: 640,
		Renditions: []*vgen.Rendition{{Name: "360p", Width: 360, Height: 640, Bitrate: 1000, Codec: "h264", Bytes: 1000}},
		Quality:    &vgen.Quality{SourceSha256: fmt.Sprintf("%064d", 0), Warnings: []string{}}}
}

// A worker that stalls past its lease must not be able to commit over its successor.
func TestStaleWorkerIsFenced(t *testing.T) {
	s, store, clk := setup(t)
	video, job := queued(t, s, store, "fence-test-001")
	first, err := s.ClaimJob(context.Background(), &vgen.ClaimJobReq{JobId: job})
	if err != nil || !first.Acquired {
		t.Fatal("first claim failed", err)
	}
	clk.advance(time.Duration(s.S.LeaseSeconds+1) * time.Second) // worker 1 is paused (GC, network partition…)
	if n, err := s.RecoverJobs(context.Background(), 10); err != nil || n != 1 {
		t.Fatalf("recovery: n=%d err=%v", n, err)
	}
	clk.advance(10 * time.Second) // retry backoff
	second, err := s.ClaimJob(context.Background(), &vgen.ClaimJobReq{JobId: job})
	if err != nil || !second.Acquired || second.LeaseVersion != first.LeaseVersion+1 {
		t.Fatalf("second claim: %+v %v", second, err)
	}
	if err = s.Heartbeat(context.Background(), &vgen.LeaseReq{JobId: job, LeaseVersion: first.LeaseVersion}); !errs.Is(err, "stale_lease") {
		t.Fatalf("stale heartbeat accepted: %v", err)
	}
	if err = s.CompleteJob(context.Background(), result(first, store)); !errs.Is(err, "stale_lease") {
		t.Fatalf("stale completion accepted: %v", err)
	}
	if err = s.CompleteJob(context.Background(), result(second, store)); err != nil {
		t.Fatal(err)
	}
	if err = s.CompleteJob(context.Background(), result(second, store)); err != nil {
		t.Fatalf("retried completion must be idempotent: %v", err)
	}
	var state, prefix string
	_ = s.DB.QueryRow(`SELECT state, output_prefix FROM videos WHERE id = ?`, video).Scan(&state, &prefix)
	if state != StateReady || prefix != second.OutputPrefix {
		t.Fatalf("video state=%s prefix=%s", state, prefix)
	}
}

func TestAttemptsAreBoundedAndDeadLettered(t *testing.T) {
	s, store, clk := setup(t)
	video, job := queued(t, s, store, "exhaust-test-1")
	for i := 0; i < s.S.MaxAttempts; i++ {
		c, err := s.ClaimJob(context.Background(), &vgen.ClaimJobReq{JobId: job})
		if err != nil || !c.Acquired {
			t.Fatalf("attempt %d not claimed: %v", i, err)
		}
		if err = s.FailJob(context.Background(), &vgen.LeaseReq{JobId: job, LeaseVersion: c.LeaseVersion, ErrorCode: "encode_failed"}); err != nil {
			t.Fatal(err)
		}
		clk.advance(10 * time.Minute)
	}
	var state string
	_ = s.DB.QueryRow(`SELECT state FROM videos WHERE id = ?`, video).Scan(&state)
	if state != StateFailed {
		t.Fatalf("video state %s, want failed", state)
	}
	if n := count(t, s.DB, `SELECT COUNT(*) FROM outbox WHERE topic = 'sl.video.deadletter.v1'`); n != 1 {
		t.Fatalf("%d dead letters, want 1", n)
	}
}

// Keyset pagination must not skip or repeat videos when new ones are published between pages,
// including ties on published_at.
func TestPublishedPagingIsStableUnderInserts(t *testing.T) {
	s, store, clk := setup(t)
	publish := func(n int) {
		for i := 0; i < n; i++ {
			vid, job := queued(t, s, store, fmt.Sprintf("page-%d-%d", clk.t.Load(), i))
			c, _ := s.ClaimJob(context.Background(), &vgen.ClaimJobReq{JobId: job})
			if err := s.CompleteJob(context.Background(), result(c, store)); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Transition(context.Background(), &vgen.TransitionReq{Viewer: creator, VideoId: vid, Action: "submit"}); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Transition(context.Background(), &vgen.TransitionReq{Viewer: moderator, VideoId: vid, Action: "approve"}); err != nil {
				t.Fatal(err)
			}
			if i%3 == 2 {
				clk.advance(time.Millisecond) // groups of three share a timestamp
			}
		}
	}
	s.S.MaxActiveUploads = 1000
	publish(23)
	seen := map[string]bool{}
	cursorToken := ""
	for page := 0; ; page++ {
		res, err := s.ListPublished(context.Background(), &vgen.ListReq{Cursor: cursorToken, Limit: 5})
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range res.Videos {
			if seen[v.Id] {
				t.Fatalf("video %s repeated on page %d", v.Id, page)
			}
			seen[v.Id] = true
		}
		if page == 1 {
			clk.advance(time.Second)
			publish(4) // newer videos must not leak into this snapshot
		}
		if res.NextCursor == "" {
			break
		}
		cursorToken = res.NextCursor
	}
	if len(seen) != 23 {
		t.Fatalf("paged %d videos, want the 23 in the snapshot", len(seen))
	}
}
