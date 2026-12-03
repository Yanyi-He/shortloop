// Package media transcodes one fenced job attempt with bounded bytes, time and subprocesses.
// Ported from the COAN media worker; the output is now progressive MP4 renditions (the
// format short-video players preload), produced in a single decode pass.
package media

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

var (
	ErrInvalidSource = errors.New("invalid_source")
	ErrResourceLimit = errors.New("resource_limit")
)

// cappedBuffer bounds subprocess output; raw diagnostics never reach logs or the API.
type cappedBuffer struct {
	bytes.Buffer
	limit int
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	if b.Len()+len(p) > b.limit {
		return 0, ErrResourceLimit
	}
	return b.Buffer.Write(p)
}

// Runner executes a command; tests substitute a fake.
type Runner func(ctx context.Context, name string, args ...string) (stdout, stderr []byte, err error)

// Exec runs a media tool with argument arrays (never a shell), a scrubbed environment so
// storage and broker credentials are not inherited by the parser, and capped output.
func Exec(ctx context.Context, name string, args ...string) ([]byte, []byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.WaitDelay = 3 * time.Second
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "LANG=C", "HOME=/nonexistent"}
	stdout := &cappedBuffer{limit: 1 << 20}
	stderr := &cappedBuffer{limit: 256 << 10}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	err := cmd.Run()
	return stdout.Bytes(), stderr.Bytes(), err
}

type probeDocument struct {
	Format struct {
		Duration string `json:"duration"`
		Name     string `json:"format_name"`
	} `json:"format"`
	Streams []struct {
		Type      string `json:"codec_type"`
		Width     int    `json:"width"`
		Height    int    `json:"height"`
		FrameRate string `json:"r_frame_rate"`
		SideData  []struct {
			Rotation float64 `json:"rotation"`
		} `json:"side_data_list"`
	} `json:"streams"`
}

type Info struct {
	Width, Height int
	DurationMS    int64
	FPS           float64
	HasAudio      bool
}

// ParseProbe validates the real container, never the declared MIME type.
func ParseProbe(data []byte, maxDurationMS int64) (Info, error) {
	var doc probeDocument
	if json.Unmarshal(data, &doc) != nil {
		return Info{}, ErrInvalidSource
	}
	name := doc.Format.Name
	if !strings.Contains(name, "mp4") && !strings.Contains(name, "mov") && !strings.Contains(name, "matroska") && !strings.Contains(name, "webm") {
		return Info{}, ErrInvalidSource
	}
	seconds, err := strconv.ParseFloat(doc.Format.Duration, 64)
	if err != nil || math.IsNaN(seconds) || math.IsInf(seconds, 0) || seconds <= 0 || seconds*1000 > float64(maxDurationMS) {
		return Info{}, ErrInvalidSource
	}
	info := Info{DurationMS: int64(seconds * 1000), FPS: 30}
	for _, s := range doc.Streams {
		if s.Type == "audio" {
			info.HasAudio = true
		}
		if s.Type == "video" && info.Width == 0 {
			info.Width, info.Height = s.Width, s.Height
			for _, side := range s.SideData {
				if math.Mod(math.Abs(side.Rotation), 180) == 90 {
					info.Width, info.Height = info.Height, info.Width
					break
				}
			}
			if n, d, ok := strings.Cut(s.FrameRate, "/"); ok {
				num, _ := strconv.ParseFloat(n, 64)
				den, _ := strconv.ParseFloat(d, 64)
				if den > 0 {
					info.FPS = num / den
				}
			}
			if info.FPS > 120 {
				return Info{}, ErrResourceLimit
			}
		}
	}
	if info.Width < 16 || info.Height < 16 || info.Width > 4096 || info.Height > 4096 || info.Width*info.Height > 4096*2160 {
		return Info{}, ErrResourceLimit
	}
	return info, nil
}

func Probe(ctx context.Context, run Runner, source string, maxDurationMS int64) (Info, error) {
	out, _, err := run(ctx, "ffprobe", "-v", "error", "-protocol_whitelist", "file", "-show_format", "-show_streams", "-of", "json", source)
	if err != nil {
		return Info{}, ErrInvalidSource
	}
	return ParseProbe(out, maxDurationMS)
}
