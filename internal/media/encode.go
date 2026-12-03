package media

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

// Rung is one output rendition.
type Rung struct {
	Name          string
	Width, Height int
	MaxRate       int // bits/s cap; CRF decides the actual rate below it
	Codec         string
}

// Ladder picks renditions by the short edge, so vertical video keeps its orientation, and
// never upscales. Short-video clients choose a rung per network and screen at play time.
func Ladder(info Info, hevc bool) []Rung {
	short := min(info.Width, info.Height)
	type step struct{ edge, rate int }
	steps := []step{{360, 700_000}, {540, 1_200_000}, {720, 2_000_000}, {1080, 4_000_000}}
	var out []Rung
	for _, s := range steps {
		if s.edge > short {
			break
		}
		out = append(out, rung(info, s.edge, s.rate, "h264"))
	}
	if len(out) == 0 {
		out = append(out, rung(info, short/2*2, 600_000, "h264"))
	}
	if hevc {
		// HEVC at the top rung only: ~30–40% fewer bytes for the same quality on devices that
		// decode it in hardware; others fall back to H.264.
		top := out[len(out)-1]
		h := rung(info, min(info.Width, info.Height, top.Width, top.Height), top.MaxRate*7/10, "hevc")
		h.Width, h.Height = top.Width, top.Height
		out = append(out, h)
	}
	return out
}

func rung(info Info, edge, rate int, codec string) Rung {
	w, h := edge, edge
	if info.Width >= info.Height {
		w = int(float64(info.Width)*float64(edge)/float64(info.Height)) / 2 * 2
	} else {
		h = int(float64(info.Height)*float64(edge)/float64(info.Width)) / 2 * 2
	}
	name := fmt.Sprintf("%dp", edge)
	if codec == "hevc" {
		name += "-hevc"
	}
	return Rung{Name: name, Width: w, Height: h, MaxRate: rate, Codec: codec}
}

// EncodeArgs builds one ffmpeg invocation that decodes once and encodes every rung:
// split → scale per rung → x264/x265 with CRF under a VBV cap → fast-start MP4 (moov atom
// first, so playback starts after the first range request and preloading a prefix works).
// Keyframes every 2 s keep seeking cheap.
func EncodeArgs(source, outDir string, info Info, rungs []Rung) []string {
	var graph strings.Builder
	fmt.Fprintf(&graph, "[0:v]split=%d", len(rungs))
	for i := range rungs {
		fmt.Fprintf(&graph, "[s%d]", i)
	}
	for i, r := range rungs {
		fmt.Fprintf(&graph, ";[s%d]scale=%d:%d:flags=lanczos,setsar=1,format=yuv420p[v%d]", i, r.Width, r.Height, i)
	}
	args := []string{"-nostdin", "-y", "-v", "error", "-protocol_whitelist", "file", "-i", source,
		"-filter_complex", graph.String(), "-filter_threads", "2"}
	gop := strconv.Itoa(int(math.Round(info.FPS * 2)))
	for i, r := range rungs {
		args = append(args, "-map", fmt.Sprintf("[v%d]", i), "-map", "0:a:0?")
		if r.Codec == "hevc" {
			args = append(args, "-c:v", "libx265", "-preset", "fast", "-crf", "28", "-tag:v", "hvc1",
				"-x265-params", "log-level=error:keyint="+gop+":min-keyint="+gop+":scenecut=0")
		} else {
			args = append(args, "-c:v", "libx264", "-preset", "veryfast", "-profile:v", "high", "-crf", "23",
				"-g", gop, "-keyint_min", gop, "-sc_threshold", "0")
		}
		rate := strconv.Itoa(r.MaxRate)
		args = append(args, "-maxrate", rate, "-bufsize", strconv.Itoa(r.MaxRate*2), "-threads", "2",
			"-c:a", "aac", "-b:a", "96k", "-ac", "2", "-movflags", "+faststart",
			filepath.Join(outDir, r.Name+".mp4"))
	}
	return args
}

func PosterArgs(source, out string, info Info) []string {
	w := min(info.Width, 720) / 2 * 2
	h := int(float64(w)*float64(info.Height)/float64(info.Width)) / 2 * 2
	at := math.Min(float64(info.DurationMS)/3000, 1)
	return []string{"-nostdin", "-y", "-v", "error", "-protocol_whitelist", "file", "-ss", fmt.Sprintf("%.3f", at),
		"-i", source, "-frames:v", "1", "-vf", fmt.Sprintf("scale=%d:%d", w, h), "-q:v", "3", out}
}

type Quality struct {
	BlackSeconds, SilenceSeconds float64
	Warnings                     []string
}

var (
	blackDuration   = regexp.MustCompile(`black_duration:([0-9.]+)`)
	silenceDuration = regexp.MustCompile(`silence_duration: ([0-9.]+)`)
)

func QualityArgs(source string, info Info) []string {
	args := []string{"-nostdin", "-v", "info", "-nostats", "-protocol_whitelist", "file", "-i", source,
		"-vf", "blackdetect=d=1:pix_th=0.10"}
	if info.HasAudio {
		args = append(args, "-af", "silencedetect=n=-45dB:d=2")
	}
	return append(args, "-f", "null", "-")
}

// ParseQuality turns filter diagnostics into review warnings. These are hints for the human
// moderator, not content moderation.
func ParseQuality(diagnostics string, info Info) Quality {
	q := Quality{Warnings: []string{}}
	for _, m := range blackDuration.FindAllStringSubmatch(diagnostics, -1) {
		n, _ := strconv.ParseFloat(m[1], 64)
		q.BlackSeconds += n
	}
	for _, m := range silenceDuration.FindAllStringSubmatch(diagnostics, -1) {
		n, _ := strconv.ParseFloat(m[1], 64)
		q.SilenceSeconds += n
	}
	seconds := float64(info.DurationMS) / 1000
	if q.BlackSeconds > seconds*0.15 {
		q.Warnings = append(q.Warnings, "black_frames")
	}
	if q.SilenceSeconds > seconds*0.5 {
		q.Warnings = append(q.Warnings, "extended_silence")
	}
	if !info.HasAudio {
		q.Warnings = append(q.Warnings, "no_audio")
	}
	return q
}

// Output is one encoded file ready for upload.
type Output struct {
	Rung  Rung
	Path  string
	Bytes int64
}

func Encode(ctx context.Context, run Runner, source, outDir string, info Info, rungs []Rung) ([]Output, error) {
	if _, _, err := run(ctx, "ffmpeg", EncodeArgs(source, outDir, info, rungs)...); err != nil {
		return nil, fmt.Errorf("encode_failed: %w", err)
	}
	out := make([]Output, 0, len(rungs))
	for _, r := range rungs {
		path := filepath.Join(outDir, r.Name+".mp4")
		st, err := os.Stat(path)
		if err != nil || st.Size() == 0 {
			return nil, fmt.Errorf("encode_failed: missing %s", r.Name)
		}
		out = append(out, Output{Rung: r, Path: path, Bytes: st.Size()})
	}
	return out, nil
}
