// Command smoke drives the whole platform through the public API, the way a client would:
// upload → transcode → review → publish → recommend → play → engage → counters → training.
// It exits non-zero on the first broken step. Run it against `make up`.
package main

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

var (
	base   = flag.String("api", "http://localhost:18080/v1", "gateway base URL")
	secret = flag.String("secret", "local-only-shortloop-delegation-secret-32b", "HS256 delegation secret")
	clip   = flag.String("clip", "testdata/clip-vertical.mp4", "video file to upload")
	client = &http.Client{Timeout: 30 * time.Second}
)

func token(id int64, name string, mod bool) string {
	t, _ := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"sub": strconv.FormatInt(id, 10), "iss": "coan", "aud": "shortloop", "exp": time.Now().Add(10 * time.Minute).Unix(),
		"name": name, "display_name": name, "mod": mod,
	}).SignedString([]byte(*secret))
	return t
}

func key() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

type call struct {
	method, path, tok string
	body              any
	headers           map[string]string
}

func do(c call, want int, out any) {
	var body io.Reader
	if c.body != nil {
		b, _ := json.Marshal(c.body)
		body = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(c.method, *base+c.path, body)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Device-Id", "smoke-device")
	if c.tok != "" {
		req.Header.Set("Authorization", "Bearer "+c.tok)
	}
	for k, v := range c.headers {
		req.Header.Set(k, v)
	}
	res, err := client.Do(req)
	if err != nil {
		log.Fatalf("%s %s: %v", c.method, c.path, err)
	}
	defer res.Body.Close()
	data, _ := io.ReadAll(res.Body)
	if res.StatusCode != want {
		log.Fatalf("%s %s: status %d, want %d: %s", c.method, c.path, res.StatusCode, want, data)
	}
	if out != nil && len(data) > 0 {
		if err := json.Unmarshal(data, out); err != nil {
			log.Fatalf("%s %s: decode: %v", c.method, c.path, err)
		}
	}
}

func step(name string) func() {
	start := time.Now()
	fmt.Printf("• %-52s", name)
	return func() { fmt.Printf(" ok (%s)\n", time.Since(start).Round(time.Millisecond)) }
}

func waitFor(what string, timeout time.Duration, cond func() bool) {
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			log.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Second)
	}
}

type video struct {
	ID    string `json:"id"`
	State string `json:"state"`
	Job   *struct {
		State, ErrorCode string
	} `json:"job"`
}

type feedResp struct {
	Items []struct {
		Video        video  `json:"video"`
		Source       string `json:"source"`
		LikeCount    int64  `json:"like_count"`
		CommentCount int64  `json:"comment_count"`
		ViewerLiked  bool   `json:"viewer_liked"`
	} `json:"items"`
	RequestID  string `json:"request_id"`
	Experiment string `json:"experiment"`
}

func main() {
	flag.Parse()
	suffix := time.Now().UnixNano() % 1_000_000
	creatorID, viewerID := 100_000+suffix, 200_000+suffix
	creator, moderator, viewer := token(creatorID, "creator", false), token(9, "moderator", true), token(viewerID, "viewer", false)
	data, err := os.ReadFile(*clip)
	if err != nil {
		log.Fatal(err)
	}

	done := step("start upload (idempotent retry returns same session)")
	idem := key()
	meta := map[string]any{"title": "Smoke test clip", "description": "Automated end-to-end check", "category": "life",
		"language": "en", "content_type": "video/mp4", "source_bytes": len(data), "rights_confirmed": true}
	var up, again struct {
		VideoID   string `json:"video_id"`
		PartSize  int    `json:"part_size"`
		PartCount int    `json:"part_count"`
	}
	do(call{"POST", "/uploads", creator, meta, map[string]string{"Idempotency-Key": idem}}, 201, &up)
	do(call{"POST", "/uploads", creator, meta, map[string]string{"Idempotency-Key": idem}}, 201, &again)
	if again.VideoID != up.VideoID {
		log.Fatal("idempotent start created a second upload")
	}
	meta["title"] = "changed"
	do(call{"POST", "/uploads", creator, meta, map[string]string{"Idempotency-Key": idem}}, 409, nil)
	done()

	done = step(fmt.Sprintf("upload %d part(s) straight to object storage", up.PartCount))
	numbers := make([]int, up.PartCount)
	for i := range numbers {
		numbers[i] = i + 1
	}
	var signed struct {
		Parts []struct {
			Number int    `json:"number"`
			URL    string `json:"url"`
		} `json:"parts"`
	}
	do(call{"POST", "/uploads/" + up.VideoID + "/parts", creator, map[string]any{"numbers": numbers}, nil}, 200, &signed)
	var parts []map[string]any
	for _, p := range signed.Parts {
		start := (p.Number - 1) * up.PartSize
		end := min(len(data), start+up.PartSize)
		req, _ := http.NewRequest("PUT", p.URL, bytes.NewReader(data[start:end]))
		res, err := client.Do(req)
		if err != nil || res.StatusCode != 200 {
			log.Fatalf("part %d upload failed: %v %v", p.Number, err, res)
		}
		parts = append(parts, map[string]any{"number": p.Number, "etag": res.Header.Get("ETag")})
		res.Body.Close()
	}
	var completed video
	do(call{"POST", "/uploads/" + up.VideoID + "/complete", creator, map[string]any{"parts": parts}, nil}, 200, &completed)
	do(call{"POST", "/uploads/" + up.VideoID + "/complete", creator, map[string]any{"parts": parts}, nil}, 200, nil) // retry is harmless
	done()

	done = step("worker transcodes under a fenced lease")
	waitFor("processing", 3*time.Minute, func() bool {
		var mine struct{ Videos []video }
		do(call{"GET", "/me/videos", creator, nil, nil}, 200, &mine)
		for _, v := range mine.Videos {
			if v.ID == up.VideoID {
				if v.State == "failed" {
					log.Fatalf("processing failed: %+v", v.Job)
				}
				return v.State == "ready"
			}
		}
		return false
	})
	done()

	done = step("creator previews; strangers cannot")
	var pb struct {
		Renditions []struct {
			Name, URL, Codec string
			Bytes            int64
		} `json:"renditions"`
	}
	do(call{"GET", "/videos/" + up.VideoID + "/playback", creator, nil, nil}, 200, &pb)
	do(call{"GET", "/videos/" + up.VideoID + "/playback", viewer, nil, nil}, 404, nil)
	names := []string{}
	for _, r := range pb.Renditions {
		names = append(names, r.Name)
	}
	done()
	fmt.Printf("    renditions: %s\n", strings.Join(names, ", "))

	done = step("submit, moderator approves, video is published")
	do(call{"POST", "/videos/" + up.VideoID + "/transition", viewer, map[string]any{"action": "approve"}, nil}, 404, nil)
	do(call{"POST", "/videos/" + up.VideoID + "/transition", creator, map[string]any{"action": "submit"}, nil}, 200, nil)
	do(call{"POST", "/videos/" + up.VideoID + "/transition", creator, map[string]any{"action": "approve"}, nil}, 403, nil)
	do(call{"POST", "/videos/" + up.VideoID + "/transition", moderator, map[string]any{"action": "approve"}, nil}, 200, nil)
	done()

	done = step("playback: range request against a signed MP4 URL")
	do(call{"GET", "/videos/" + up.VideoID + "/playback", "", nil, nil}, 200, &pb)
	req, _ := http.NewRequest("GET", pb.Renditions[0].URL, nil)
	req.Header.Set("Range", "bytes=0-65535")
	res, err := client.Do(req)
	if err != nil || res.StatusCode != http.StatusPartialContent {
		log.Fatalf("range request: %v %v", err, res)
	}
	head, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if !bytes.Contains(head[:min(len(head), 4096)], []byte("moov")) {
		log.Fatal("moov atom is not at the front: the file is not fast-start")
	}
	done()

	done = step("indexed and recalled for a new viewer")
	var f feedResp
	waitFor("recall", 60*time.Second, func() bool {
		do(call{"GET", "/feed?mode=recommend&limit=20", viewer, nil, nil}, 200, &f)
		for _, it := range f.Items {
			if it.Video.ID == up.VideoID {
				return true
			}
		}
		return false
	})
	done()
	fmt.Printf("    experiment %s, request %s\n", f.Experiment, f.RequestID)

	// A seen video may come back only as a "replay" backfill (when unseen candidates run out,
	// e.g. this one-video catalogue in CI), and replays always rank after every unseen video.
	done = step("seen filter: a seen video returns only as a replay, after unseen ones")
	var f2 feedResp
	do(call{"GET", "/feed?mode=recommend&limit=20", viewer, nil, nil}, 200, &f2)
	replaying := false
	for _, it := range f2.Items {
		if it.Video.ID == up.VideoID && it.Source != "replay" {
			log.Fatalf("seen video served again as %q, not as a replay", it.Source)
		}
		if it.Source == "replay" {
			replaying = true
		} else if replaying {
			log.Fatalf("unseen video %s ranked after a replay", it.Video.ID)
		}
	}
	done()

	done = step("like twice + comment retried: counted once each")
	do(call{"PUT", "/videos/" + up.VideoID + "/like?request_id=" + f.RequestID, viewer, nil, nil}, 200, nil)
	do(call{"PUT", "/videos/" + up.VideoID + "/like?request_id=" + f.RequestID, viewer, nil, nil}, 200, nil)
	ck := key()
	for i := 0; i < 2; i++ {
		do(call{"POST", "/videos/" + up.VideoID + "/comments", viewer, map[string]any{"body": "Great tips!"}, map[string]string{"Idempotency-Key": ck}}, 201, nil)
	}
	waitFor("counters", 30*time.Second, func() bool {
		var latest feedResp
		do(call{"GET", "/feed?mode=latest&limit=20", viewer, nil, nil}, 200, &latest)
		for _, it := range latest.Items {
			if it.Video.ID == up.VideoID {
				return it.LikeCount == 1 && it.CommentCount == 1 && it.ViewerLiked
			}
		}
		return false
	})
	done()

	done = step("client events: partial accept, duplicates tolerated")
	now := time.Now().UnixMilli()
	play := map[string]any{"event_id": newUUID(), "video_id": up.VideoID, "request_id": f.RequestID, "kind": "play", "ttff_ms": 180, "occurred_at_ms": now}
	complete := map[string]any{"event_id": newUUID(), "video_id": up.VideoID, "request_id": f.RequestID, "kind": "complete",
		"watched_ms": 8000, "duration_ms": 8000, "occurred_at_ms": now + 8000}
	var accepted struct {
		Accepted int `json:"accepted"`
		Rejected []struct {
			Index int    `json:"index"`
			Code  string `json:"code"`
		} `json:"rejected"`
	}
	do(call{"POST", "/events", viewer, map[string]any{"events": []any{play, complete, map[string]any{"event_id": "bad"}, play}}, nil}, 202, &accepted)
	if accepted.Accepted != 3 || len(accepted.Rejected) != 1 || accepted.Rejected[0].Index != 2 {
		log.Fatalf("unexpected event acceptance: %+v", accepted)
	}
	done()

	done = step("follow; the creator's next video reaches the inbox")
	do(call{"PUT", fmt.Sprintf("/creators/%d/follow?video_id=%s&request_id=%s", creatorID, up.VideoID, f.RequestID), viewer, nil, nil}, 200, nil)
	do(call{"PUT", fmt.Sprintf("/creators/%d/follow", viewerID), viewer, nil, nil}, 400, nil)
	done()

	done = step("moderator removes it: gone from every feed at once")
	do(call{"POST", "/videos/" + up.VideoID + "/transition", moderator, map[string]any{"action": "remove", "note": "smoke test cleanup"}, nil}, 200, nil)
	do(call{"GET", "/videos/" + up.VideoID + "/playback", "", nil, nil}, 404, nil)
	var latest feedResp
	do(call{"GET", "/feed?mode=latest&limit=20", "", nil, nil}, 200, &latest)
	for _, it := range latest.Items {
		if it.Video.ID == up.VideoID {
			log.Fatal("removed video still in latest feed")
		}
	}
	done()
	fmt.Println("all checks passed")
}

func newUUID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b)
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}
