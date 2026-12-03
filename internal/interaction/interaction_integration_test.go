//go:build integration

package interaction

import (
	"context"
	"database/sql"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/Yanyi-He/shortloop/internal/platform/cursor"
	"github.com/Yanyi-He/shortloop/internal/platform/outbox"
	"github.com/Yanyi-He/shortloop/internal/testutil"
	"github.com/Yanyi-He/shortloop/kitex_gen/base"
	igen "github.com/Yanyi-He/shortloop/kitex_gen/interaction"
)

type catalog struct{}

func (catalog) Lookup(_ context.Context, ids []string) (map[string]VideoInfo, error) {
	out := map[string]VideoInfo{}
	for _, id := range ids {
		out[id] = VideoInfo{Published: true, CreatorID: 1}
	}
	return out, nil
}

const video = "01a23d8c-cc89-7af1-a466-34efc3b38ed4"

func setup(t *testing.T) *Service {
	conn := testutil.MySQL(t, Migrations())
	r := testutil.Redis(t)
	return &Service{DB: conn, Counters: &Counters{Redis: r, DB: conn}, Catalog: catalog{}, Cursors: cursor.Signer{Key: []byte("k"), MaxAge: time.Hour}}
}

// drain applies outbox events to the counters as the stream consumer does, twice, to show
// that redelivery cannot double-count.
func drain(t *testing.T, s *Service) {
	rows, err := s.DB.Query(`SELECT payload FROM outbox ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	var envs []outbox.Envelope
	for rows.Next() {
		var raw []byte
		_ = rows.Scan(&raw)
		var env outbox.Envelope
		_ = json.Unmarshal(raw, &env)
		envs = append(envs, env)
	}
	rows.Close()
	for pass := 0; pass < 2; pass++ {
		for _, env := range envs {
			var d struct {
				VideoID string `json:"video_id"`
				Delta   int64  `json:"delta"`
			}
			_ = json.Unmarshal(env.Data, &d)
			field := "likes"
			if env.EventType == "comment.added" || env.EventType == "comment.removed" {
				field = "comments"
			}
			if _, err := s.Counters.Apply(context.Background(), env.EventID, d.VideoID, field, d.Delta); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func likes(t *testing.T, db *sql.DB) int {
	var n int
	_ = db.QueryRow(`SELECT COUNT(*) FROM likes WHERE video_id = ?`, video).Scan(&n)
	return n
}

func TestLikesUnderConcurrency(t *testing.T) {
	s := setup(t)
	ctx := context.Background()
	var wg sync.WaitGroup
	// One user double-tapping 30 times concurrently, plus 200 distinct users liking at once.
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := s.SetLike(ctx, &igen.SetLikeReq{Viewer: &base.Viewer{UserId: 7}, VideoId: video, Liked: true}); err != nil {
				t.Error(err)
			}
		}()
	}
	for u := int64(1000); u < 1200; u++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := s.SetLike(ctx, &igen.SetLikeReq{Viewer: &base.Viewer{UserId: u}, VideoId: video, Liked: true}); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if n := likes(t, s.DB); n != 201 {
		t.Fatalf("%d like rows, want 201", n)
	}
	var events int
	_ = s.DB.QueryRow(`SELECT COUNT(*) FROM outbox WHERE topic = 'sl.interaction.v1'`).Scan(&events)
	if events != 201 {
		t.Fatalf("%d like events, want 201 (one per state change)", events)
	}
	drain(t, s)
	got, _ := s.Counters.Read(ctx, []string{video})
	if got[video].Likes != 201 {
		t.Fatalf("counter = %d after redelivery, want 201", got[video].Likes)
	}
	// Unlikes, then a reconciliation pass: the exact recount agrees with the fast path.
	for u := int64(1000); u < 1050; u++ {
		_, _ = s.SetLike(ctx, &igen.SetLikeReq{Viewer: &base.Viewer{UserId: u}, VideoId: video, Liked: false})
	}
	drain(t, s)
	got, _ = s.Counters.Read(ctx, []string{video})
	if got[video].Likes != 151 {
		t.Fatalf("counter = %d, want 151", got[video].Likes)
	}
	s.Counters.Redis.HSet(ctx, counterKey(video), "likes", 999) // simulate drift (e.g. a lost event)
	s.Counters.Redis.SAdd(ctx, dirtyKey, video)
	if _, err := s.Counters.Reconcile(ctx, 100); err != nil {
		t.Fatal(err)
	}
	got, _ = s.Counters.Read(ctx, []string{video})
	if got[video].Likes != 151 {
		t.Fatalf("reconciliation left %d, want 151", got[video].Likes)
	}
}

func TestCommentIdempotency(t *testing.T) {
	s := setup(t)
	ctx := context.Background()
	v := &base.Viewer{UserId: 5, Username: "u"}
	var wg sync.WaitGroup
	ids := make(chan string, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := s.AddComment(ctx, &igen.AddCommentReq{Viewer: v, VideoId: video, IdempotencyKey: "same-key-123", Body: "hello"})
			if err != nil {
				t.Error(err)
				return
			}
			ids <- c.Id
		}()
	}
	wg.Wait()
	close(ids)
	first := ""
	for id := range ids {
		if first == "" {
			first = id
		}
		if id != first {
			t.Fatal("retries returned different comments")
		}
	}
	if _, err := s.AddComment(ctx, &igen.AddCommentReq{Viewer: v, VideoId: video, IdempotencyKey: "same-key-123", Body: "different"}); err == nil {
		t.Fatal("key reuse with a different body was accepted")
	}
	var n int
	_ = s.DB.QueryRow(`SELECT COUNT(*) FROM comments`).Scan(&n)
	if n != 1 {
		t.Fatalf("%d comments stored, want 1", n)
	}
}
