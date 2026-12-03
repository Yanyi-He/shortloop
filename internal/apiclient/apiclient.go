// Package apiclient is a small client for the public API, used by the seed and load tools.
package apiclient

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

type Client struct {
	Base   string
	Secret string
	HTTP   *http.Client
}

func New(base, secret string) *Client {
	return &Client{Base: base, Secret: secret, HTTP: &http.Client{Timeout: 60 * time.Second,
		Transport: &http.Transport{MaxIdleConnsPerHost: 512, MaxConnsPerHost: 0, IdleConnTimeout: 90 * time.Second}}}
}

// Token mints a delegated token the way COAN does (for local tools only).
func (c *Client) Token(id int64, name string, mod bool) string {
	t, _ := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"sub": strconv.FormatInt(id, 10), "iss": "coan", "aud": "shortloop", "exp": time.Now().Add(25 * time.Minute).Unix(),
		"name": name, "display_name": name, "mod": mod,
	}).SignedString([]byte(c.Secret))
	return t
}

func Key() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

type Request struct {
	Method, Path, Token, Device string
	Body                         any
	Headers                      map[string]string
}

type StatusError struct {
	Status int
	Body   string
}

func (e *StatusError) Error() string { return fmt.Sprintf("status %d: %s", e.Status, e.Body) }

func (c *Client) Do(r Request, out any) error {
	var body io.Reader
	if r.Body != nil {
		b, _ := json.Marshal(r.Body)
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequest(r.Method, c.Base+r.Path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if r.Token != "" {
		req.Header.Set("Authorization", "Bearer "+r.Token)
	}
	if r.Device != "" {
		req.Header.Set("X-Device-Id", r.Device)
	}
	for k, v := range r.Headers {
		req.Header.Set(k, v)
	}
	res, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	data, _ := io.ReadAll(res.Body)
	if res.StatusCode >= 300 {
		return &StatusError{Status: res.StatusCode, Body: string(data)}
	}
	if out != nil && len(data) > 0 {
		return json.Unmarshal(data, out)
	}
	return nil
}

type Meta struct {
	Title, Description, Category, Language string
}

// Upload runs the full resumable multipart protocol with three parts in flight.
func (c *Client) Upload(token, path string, m Meta) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	var up struct {
		VideoID   string `json:"video_id"`
		PartSize  int    `json:"part_size"`
		PartCount int    `json:"part_count"`
	}
	if err = c.Do(Request{Method: "POST", Path: "/uploads", Token: token, Headers: map[string]string{"Idempotency-Key": Key()},
		Body: map[string]any{"title": m.Title, "description": m.Description, "category": m.Category, "language": m.Language,
			"content_type": "video/mp4", "source_bytes": len(data), "rights_confirmed": true}}, &up); err != nil {
		return "", err
	}
	etags := make([]string, up.PartCount)
	var wg sync.WaitGroup
	errs := make(chan error, up.PartCount)
	sem := make(chan struct{}, 3)
	for n := 1; n <= up.PartCount; n++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			var signed struct {
				Parts []struct{ URL string } `json:"parts"`
			}
			if err := c.Do(Request{Method: "POST", Path: "/uploads/" + up.VideoID + "/parts", Token: token, Body: map[string]any{"numbers": []int{n}}}, &signed); err != nil {
				errs <- err
				return
			}
			start := (n - 1) * up.PartSize
			req, _ := http.NewRequest("PUT", signed.Parts[0].URL, bytes.NewReader(data[start:min(len(data), start+up.PartSize)]))
			res, err := c.HTTP.Do(req)
			if err != nil || res.StatusCode != 200 {
				errs <- fmt.Errorf("part %d: %v", n, err)
				return
			}
			res.Body.Close()
			etags[n-1] = res.Header.Get("ETag")
		}()
	}
	wg.Wait()
	close(errs)
	if err := <-errs; err != nil {
		return "", err
	}
	parts := make([]map[string]any, up.PartCount)
	for i, e := range etags {
		parts[i] = map[string]any{"number": i + 1, "etag": e}
	}
	return up.VideoID, c.Do(Request{Method: "POST", Path: "/uploads/" + up.VideoID + "/complete", Token: token, Body: map[string]any{"parts": parts}}, nil)
}

// WaitReady polls the creator's library until the video is processed.
func (c *Client) WaitReady(token, id string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var mine struct {
			Videos []struct{ ID, State string } `json:"videos"`
		}
		if err := c.Do(Request{Method: "GET", Path: "/me/videos?limit=50", Token: token}, &mine); err != nil {
			return err
		}
		for _, v := range mine.Videos {
			if v.ID == id {
				switch v.State {
				case "ready":
					return nil
				case "failed":
					return fmt.Errorf("processing failed for %s", id)
				}
			}
		}
		time.Sleep(time.Second)
	}
	return fmt.Errorf("timed out waiting for %s", id)
}

func (c *Client) Publish(creator, moderator, id string) error {
	if err := c.Do(Request{Method: "POST", Path: "/videos/" + id + "/transition", Token: creator, Body: map[string]any{"action": "submit"}}, nil); err != nil {
		return err
	}
	return c.Do(Request{Method: "POST", Path: "/videos/" + id + "/transition", Token: moderator, Body: map[string]any{"action": "approve"}}, nil)
}
