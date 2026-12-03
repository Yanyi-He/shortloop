// Command loadgen benchmarks the feed and simulates viewers so the online ranker has
// something to learn.
//
//	loadgen catalog -n 5000    clone published videos into a synthetic catalogue (same media files,
//	                           new IDs, random topic/creator) and publish them through the outbox
//	loadgen run -users 2000 -concurrency 200 -duration 10m
//
// Simulated viewers have hidden preferences (one favourite topic, a few favourite creators).
// They "watch" what the feed serves and complete, like or follow with probabilities driven
// by those preferences, and report events exactly like the web client. Per-minute output
// shows latency percentiles and whether personalisation is learned: the share of served
// videos in each viewer's favourite topic starts near 25% (4 topics) and should rise.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"

	"github.com/Yanyi-He/shortloop/internal/apiclient"
)

var topics = []string{"community", "life", "language", "careers"}

func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: loadgen catalog|run [flags]")
	}
	switch os.Args[1] {
	case "catalog":
		catalog(os.Args[2:])
	case "run":
		run(os.Args[2:])
	default:
		log.Fatal("usage: loadgen catalog|run [flags]")
	}
}

func catalog(args []string) {
	fs := flag.NewFlagSet("catalog", flag.ExitOnError)
	n := fs.Int("n", 5000, "videos to create")
	creators := fs.Int("creators", 300, "distinct synthetic creators")
	dsn := fs.String("dsn", "root:shortloop-root-dev@tcp(127.0.0.1:13306)/sl_video?parseTime=true&loc=UTC", "sl_video DSN")
	_ = fs.Parse(args)
	db, err := sql.Open("mysql", *dsn)
	if err != nil {
		log.Fatal(err)
	}
	type src struct {
		prefix, renditions, quality string
		dur, w, h                   int
	}
	rows, err := db.Query(`SELECT output_prefix, CAST(renditions AS CHAR), CAST(quality AS CHAR), duration_ms, width, height FROM videos WHERE state = 'published' AND renditions IS NOT NULL`)
	if err != nil {
		log.Fatal(err)
	}
	var sources []src
	for rows.Next() {
		var s src
		if err := rows.Scan(&s.prefix, &s.renditions, &s.quality, &s.dur, &s.w, &s.h); err != nil {
			log.Fatal(err)
		}
		sources = append(sources, s)
	}
	rows.Close()
	if len(sources) == 0 {
		log.Fatal("no published videos to clone; run `go run ./cmd/seed` first")
	}
	for c := 0; c < *creators; c++ {
		_, _ = db.Exec(`INSERT IGNORE INTO users (id, username, display_name, avatar, updated_at) VALUES (?, ?, ?, '', UTC_TIMESTAMP(6))`,
			500000+c, fmt.Sprintf("sim_creator_%d", c), fmt.Sprintf("Sim creator %d", c))
	}
	start := time.Now().UTC().Add(-time.Duration(*n) * time.Second)
	for i := 0; i < *n; i++ {
		s := sources[i%len(sources)]
		id := uuid.Must(uuid.NewV7()).String()
		creator := 500000 + rand.IntN(*creators)
		topic := topics[(creator+i%3)%len(topics)] // creators lean towards one topic, like real ones
		pub := start.Add(time.Duration(i) * time.Second)
		if _, err := db.Exec(`INSERT INTO videos (id, creator_id, title, description, category, language, state, source_key, source_etag, source_bytes,
			duration_ms, width, height, output_prefix, renditions, quality, published_at, created_at, updated_at)
			VALUES (?, ?, ?, 'Synthetic catalogue entry for load tests.', ?, 'en', 'published', ?, '"sim"', 1, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			id, creator, fmt.Sprintf("Sample load-test clip %d", i), topic, "sources/"+id+"/original", s.dur, s.w, s.h, s.prefix,
			s.renditions, s.quality, pub, pub, pub); err != nil {
			log.Fatal(err)
		}
		data, _ := json.Marshal(map[string]any{"video_id": id, "creator_id": creator, "category": topic, "language": "en",
			"duration_ms": s.dur, "published_at_ms": pub.UnixMilli(), "from": "pending_review", "to": "published"})
		env, _ := json.Marshal(map[string]any{"schema_version": 1, "event_id": uuid.NewString(), "event_type": "video.published",
			"occurred_at_ms": pub.UnixMilli(), "data": json.RawMessage(data)})
		if _, err := db.Exec(`INSERT INTO outbox (event_id, topic, msg_key, payload, created_at, available_at) VALUES (?, 'sl.video.lifecycle.v1', ?, ?, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))`,
			uuid.NewString(), id, string(env)); err != nil {
			log.Fatal(err)
		}
		if (i+1)%1000 == 0 {
			fmt.Printf("%d videos\n", i+1)
		}
	}
	fmt.Printf("catalogue ready: %d videos from %d creators\n", *n, *creators)
}

type viewer struct {
	id        int64
	token     string
	device    string
	favTopic  string
	favCreate map[int64]bool
}

type stats struct {
	mu        sync.Mutex
	latencies []time.Duration
	served    int
	matched   int
	completes int
	likes     int
	errors    int
	requests  int
}

func (s *stats) reset() *stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := &stats{latencies: s.latencies, served: s.served, matched: s.matched, completes: s.completes, likes: s.likes, errors: s.errors, requests: s.requests}
	s.latencies, s.served, s.matched, s.completes, s.likes, s.errors, s.requests = nil, 0, 0, 0, 0, 0, 0
	return out
}

func pct(d []time.Duration, p float64) time.Duration {
	if len(d) == 0 {
		return 0
	}
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	return d[min(len(d)-1, int(float64(len(d))*p))]
}

func run(args []string) {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	api := fs.String("api", "http://localhost:18080/v1", "gateway base URL")
	secret := fs.String("secret", "local-only-shortloop-delegation-secret-32b", "delegation secret")
	users := fs.Int("users", 2000, "simulated viewers")
	concurrency := fs.Int("concurrency", 100, "concurrent sessions")
	duration := fs.Duration("duration", 5*time.Minute, "test duration")
	engage := fs.Bool("engage", true, "send events and likes (false = pure feed-read benchmark)")
	rps := fs.Float64("rps", 0, "open-loop arrival rate of sessions per second (0 = closed loop with -concurrency workers)")
	_ = fs.Parse(args)
	c := apiclient.New(*api, *secret)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *duration)
	defer cancel()

	pop := make([]*viewer, *users)
	for i := range pop {
		id := int64(800000 + i)
		v := &viewer{id: id, token: c.Token(id, "sim_viewer_"+strconv.Itoa(i), false), device: uuid.NewString(),
			favTopic: topics[rand.IntN(len(topics))], favCreate: map[int64]bool{}}
		for k := 0; k < 5; k++ {
			v.favCreate[int64(500000+rand.IntN(300))] = true
		}
		pop[i] = v
	}
	st := &stats{}
	var total atomic.Int64
	go func() {
		t := time.NewTicker(time.Minute)
		defer t.Stop()
		minute := 0
		fmt.Println("min  req/s   p50     p95     p99     err%   fav-topic%  complete%  like%")
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				minute++
				s := st.reset()
				served := max(1, s.served)
				fmt.Printf("%3d  %6.0f  %-6s  %-6s  %-6s  %5.2f  %9.1f  %9.1f  %5.1f\n", minute, float64(s.requests)/60,
					pct(s.latencies, .5).Round(time.Millisecond/10), pct(s.latencies, .95).Round(time.Millisecond/10), pct(s.latencies, .99).Round(time.Millisecond/10),
					100*float64(s.errors)/float64(max(1, s.requests)), 100*float64(s.matched)/float64(served),
					100*float64(s.completes)/float64(served), 100*float64(s.likes)/float64(served))
			}
		}
	}()
	var wg sync.WaitGroup
	if *rps > 0 {
		// Open loop: sessions arrive on a schedule whether or not earlier ones finished, and
		// latency is measured from the scheduled start, so a slow server cannot hide its
		// queueing delay (no coordinated omission). -concurrency caps sessions in flight;
		// arrivals beyond the cap are counted as errors.
		inflight := make(chan struct{}, *concurrency)
		interval := time.Duration(float64(time.Second) / *rps)
		next := time.Now()
		for ctx.Err() == nil {
			next = next.Add(interval)
			time.Sleep(time.Until(next))
			scheduled := next
			select {
			case inflight <- struct{}{}:
				wg.Add(1)
				go func() {
					defer wg.Done()
					defer func() { <-inflight }()
					session(ctx, c, pop[rand.IntN(len(pop))], st, *engage, scheduled)
					total.Add(1)
				}()
			default:
				st.mu.Lock()
				st.requests++
				st.errors++
				st.mu.Unlock()
			}
		}
	} else {
		for w := 0; w < *concurrency; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for ctx.Err() == nil {
					session(ctx, c, pop[rand.IntN(len(pop))], st, *engage, time.Now())
					total.Add(1)
				}
			}()
		}
	}
	wg.Wait()
	fmt.Printf("done: %d sessions\n", total.Load())
}

type feedItem struct {
	Video struct {
		ID        string `json:"id"`
		CreatorID int64  `json:"creator_id"`
		Category  string `json:"category"`
		Duration  int64  `json:"duration_ms"`
	} `json:"video"`
}

// session: one feed request, then watch the page like a person would.
func session(ctx context.Context, c *apiclient.Client, v *viewer, st *stats, engage bool, start time.Time) {
	var page struct {
		Items     []feedItem `json:"items"`
		RequestID string     `json:"request_id"`
	}
	err := c.Do(apiclient.Request{Method: "GET", Path: "/feed?mode=recommend&limit=8", Token: v.token, Device: v.device}, &page)
	lat := time.Since(start)
	st.mu.Lock()
	st.requests++
	if err != nil {
		st.errors++
		st.mu.Unlock()
		if ctx.Err() == nil {
			time.Sleep(100 * time.Millisecond)
		}
		return
	}
	st.latencies = append(st.latencies, lat)
	st.mu.Unlock()
	if !engage {
		return
	}
	now := time.Now().UnixMilli()
	var events []map[string]any
	for _, it := range page.Items {
		match := it.Video.Category == v.favTopic
		fav := v.favCreate[it.Video.CreatorID]
		pComplete, pLike, pFollow := 0.12, 0.01, 0.002
		if match {
			pComplete, pLike = 0.65, 0.08
		}
		if fav {
			pComplete, pLike, pFollow = pComplete+0.2, pLike+0.1, 0.05
		}
		events = append(events, map[string]any{"event_id": uuid.NewString(), "video_id": it.Video.ID, "request_id": page.RequestID,
			"kind": "play", "ttff_ms": 120 + rand.IntN(200), "occurred_at_ms": now})
		completed := rand.Float64() < pComplete
		liked := rand.Float64() < pLike
		if completed {
			events = append(events, map[string]any{"event_id": uuid.NewString(), "video_id": it.Video.ID, "request_id": page.RequestID,
				"kind": "complete", "watched_ms": it.Video.Duration, "duration_ms": it.Video.Duration, "occurred_at_ms": now + it.Video.Duration})
		}
		if liked {
			_ = c.Do(apiclient.Request{Method: "PUT", Path: "/videos/" + it.Video.ID + "/like?request_id=" + page.RequestID, Token: v.token, Device: v.device}, nil)
		}
		if rand.Float64() < pFollow {
			_ = c.Do(apiclient.Request{Method: "PUT", Path: fmt.Sprintf("/creators/%d/follow?video_id=%s&request_id=%s", it.Video.CreatorID, it.Video.ID, page.RequestID),
				Token: v.token, Device: v.device}, nil)
		}
		st.mu.Lock()
		st.served++
		if match {
			st.matched++
		}
		if completed {
			st.completes++
		}
		if liked {
			st.likes++
		}
		st.mu.Unlock()
	}
	if len(events) > 0 {
		_ = c.Do(apiclient.Request{Method: "POST", Path: "/events", Token: v.token, Device: v.device, Body: map[string]any{"events": events}}, nil)
	}
}
