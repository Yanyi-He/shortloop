package media

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cloudwego/kitex/client/callopt"
	"github.com/segmentio/kafka-go"

	"github.com/Yanyi-He/shortloop/internal/platform/errs"
	"github.com/Yanyi-He/shortloop/internal/platform/outbox"
	vgen "github.com/Yanyi-He/shortloop/kitex_gen/video"
)

func probeJSON(format string, w, h int, rotation float64, duration string, audio bool) []byte {
	streams := []map[string]any{{"codec_type": "video", "width": w, "height": h, "r_frame_rate": "30/1",
		"side_data_list": []map[string]any{{"rotation": rotation}}}}
	if audio {
		streams = append(streams, map[string]any{"codec_type": "audio"})
	}
	b, _ := json.Marshal(map[string]any{"format": map[string]any{"format_name": format, "duration": duration}, "streams": streams})
	return b
}

func TestParseProbe(t *testing.T) {
	info, err := ParseProbe(probeJSON("mov,mp4,m4a", 1920, 1080, -90, "12.5", true), 180_000)
	if err != nil || info.Width != 1080 || info.Height != 1920 || info.DurationMS != 12_500 || !info.HasAudio {
		t.Fatalf("rotated phone video parsed wrong: %+v %v", info, err)
	}
	for name, doc := range map[string][]byte{
		"not video":    probeJSON("png_pipe", 100, 100, 0, "1", false),
		"too long":     probeJSON("mp4", 1280, 720, 0, "181", true),
		"zero length":  probeJSON("mp4", 1280, 720, 0, "0", true),
		"huge frame":   probeJSON("mp4", 8000, 8000, 0, "5", true),
		"garbage json": []byte("{"),
	} {
		if _, err := ParseProbe(doc, 180_000); err == nil {
			t.Errorf("%s: expected rejection", name)
		}
	}
}

func TestLadderNeverUpscalesAndKeepsOrientation(t *testing.T) {
	rungs := Ladder(Info{Width: 1080, Height: 1920}, true)
	names := []string{}
	for _, r := range rungs {
		names = append(names, r.Name)
		if r.Width > 1080 || r.Height > 1920 || r.Width%2 != 0 || r.Height%2 != 0 || r.Height < r.Width {
			t.Fatalf("bad rung %+v", r)
		}
	}
	if strings.Join(names, ",") != "360p,540p,720p,1080p,1080p-hevc" {
		t.Fatalf("ladder = %v", names)
	}
	if small := Ladder(Info{Width: 320, Height: 240}, false); len(small) != 1 || small[0].Height != 240 {
		t.Fatalf("tiny source should get one native rung, got %+v", small)
	}
}

func TestEncodeArgsSinglePassFastStart(t *testing.T) {
	info := Info{Width: 1280, Height: 720, FPS: 30, DurationMS: 10_000}
	args := strings.Join(EncodeArgs("/w/source", "/w/out", info, Ladder(info, false)), " ")
	for _, want := range []string{"split=3", "-movflags +faststart", "-g 60", "-protocol_whitelist file", "/w/out/720p.mp4"} {
		if !strings.Contains(args, want) {
			t.Errorf("encode args missing %q", want)
		}
	}
	if strings.Count(args, " -i ") != 1 {
		t.Errorf("source must be decoded once")
	}
}

func TestParseQuality(t *testing.T) {
	q := ParseQuality("black_duration:2.5 ... black_duration:1.0 silence_duration: 6.0", Info{DurationMS: 10_000, HasAudio: true})
	if q.BlackSeconds != 3.5 || q.SilenceSeconds != 6 || strings.Join(q.Warnings, ",") != "black_frames,extended_silence" {
		t.Fatalf("quality = %+v", q)
	}
}

type fakeControl struct {
	claim                 *vgen.Claim
	claimErr, completeErr error
	completed, failed     atomic.Int32
	failCode              string
	heartbeats            atomic.Int32
}

func (f *fakeControl) ClaimJob(context.Context, *vgen.ClaimJobReq, ...callopt.Option) (*vgen.Claim, error) {
	return f.claim, f.claimErr
}
func (f *fakeControl) Heartbeat(context.Context, *vgen.LeaseReq, ...callopt.Option) error {
	f.heartbeats.Add(1)
	return nil
}
func (f *fakeControl) CompleteJob(context.Context, *vgen.CompleteJobReq, ...callopt.Option) error {
	f.completed.Add(1)
	return f.completeErr
}
func (f *fakeControl) FailJob(_ context.Context, r *vgen.LeaseReq, _ ...callopt.Option) error {
	f.failed.Add(1)
	f.failCode = r.ErrorCode
	return nil
}

type fakePipeline struct{ err error }

func (p fakePipeline) Process(context.Context, *vgen.Claim) (*vgen.CompleteJobReq, error) {
	return &vgen.CompleteJobReq{}, p.err
}

const job = "0193a6f4-1111-7000-8000-000000000001"

func claimed() *vgen.Claim {
	return &vgen.Claim{Acquired: true, JobId: job, LeaseVersion: 1, LeaseSeconds: 30}
}

func TestHandleOutcomes(t *testing.T) {
	ok := &fakeControl{claim: claimed()}
	if err := (&Worker{Control: ok, Pipeline: fakePipeline{}}).Handle(context.Background(), job); err != nil || ok.completed.Load() != 1 {
		t.Fatalf("success path: err=%v completed=%d", err, ok.completed.Load())
	}
	bad := &fakeControl{claim: claimed()}
	if err := (&Worker{Control: bad, Pipeline: fakePipeline{err: ErrInvalidSource}}).Handle(context.Background(), job); err != nil ||
		bad.failed.Load() != 1 || bad.failCode != "invalid_source" {
		t.Fatalf("failure must be reported with a sanitized code, got %q", bad.failCode)
	}
	taken := &fakeControl{claim: &vgen.Claim{Acquired: false}}
	if err := (&Worker{Control: taken, Pipeline: fakePipeline{}}).Handle(context.Background(), job); err != nil || taken.completed.Load() != 0 {
		t.Fatalf("unacquired claim must be a no-op")
	}
	staleDone := &fakeControl{claim: claimed(), completeErr: errs.Conflict("stale_lease", "stale")}
	err := (&Worker{Control: staleDone, Pipeline: fakePipeline{}}).Handle(context.Background(), job)
	if !stale(err) {
		t.Fatalf("stale completion should surface as stale_lease, got %v", err)
	}
}

type fakeReader struct {
	msgs      []kafka.Message
	committed []int64
}

func (r *fakeReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	if len(r.msgs) == 0 {
		<-ctx.Done()
		return kafka.Message{}, ctx.Err()
	}
	m := r.msgs[0]
	r.msgs = r.msgs[1:]
	return m, nil
}
func (r *fakeReader) CommitMessages(_ context.Context, m ...kafka.Message) error {
	for _, x := range m {
		r.committed = append(r.committed, x.Offset)
	}
	return nil
}

func jobMessage(offset int64) kafka.Message {
	data, _ := json.Marshal(map[string]any{"job_id": job})
	env, _ := json.Marshal(outbox.Envelope{SchemaVersion: 1, EventID: "e", EventType: "video.processing.requested", Data: data})
	return kafka.Message{Offset: offset, Value: env}
}

// The control plane being down must not pin the partition forever (Codex's worker retried
// indefinitely): after the retry budget the offset is committed and the DB sweep takes over.
func TestConsumeCommitsAfterRetryBudget(t *testing.T) {
	down := &fakeControl{claimErr: errors.New("control plane unavailable")}
	r := &fakeReader{msgs: []kafka.Message{jobMessage(1), {Offset: 2, Value: []byte("poison")}}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	w := &Worker{Control: down, Pipeline: fakePipeline{}, ControlRetries: 1}
	_ = w.Consume(ctx, r)
	if len(r.committed) != 2 || r.committed[0] != 1 || r.committed[1] != 2 {
		t.Fatalf("committed offsets = %v, want [1 2]", r.committed)
	}
}
