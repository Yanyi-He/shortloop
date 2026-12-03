package media

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/cloudwego/kitex/client/callopt"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/segmentio/kafka-go"

	"github.com/Yanyi-He/shortloop/internal/platform/errs"
	"github.com/Yanyi-He/shortloop/internal/platform/outbox"
	vgen "github.com/Yanyi-He/shortloop/kitex_gen/video"
)

// Control is the job control plane (VideoService).
type Control interface {
	ClaimJob(ctx context.Context, req *vgen.ClaimJobReq, opts ...callopt.Option) (*vgen.Claim, error)
	Heartbeat(ctx context.Context, req *vgen.LeaseReq, opts ...callopt.Option) error
	CompleteJob(ctx context.Context, req *vgen.CompleteJobReq, opts ...callopt.Option) error
	FailJob(ctx context.Context, req *vgen.LeaseReq, opts ...callopt.Option) error
}

type Processor interface {
	Process(ctx context.Context, c *vgen.Claim) (*vgen.CompleteJobReq, error)
}

type Worker struct {
	Control  Control
	Pipeline Processor
	Outcomes *prometheus.CounterVec
	Duration prometheus.Observer
	Active   prometheus.Gauge
	// ControlRetries bounds how long one message may hold its partition when the control
	// plane is down. After that the offset is committed anyway: the jobs table is the source
	// of truth and the recovery sweep re-enqueues anything unfinished.
	ControlRetries int
}

func stale(err error) bool { return errs.Is(err, "stale_lease") }

// ParseJob validates a jobs-topic envelope and returns the job ID.
func ParseJob(value []byte) (string, error) {
	var env outbox.Envelope
	if json.Unmarshal(value, &env) != nil || env.SchemaVersion != 1 || env.EventType != "video.processing.requested" {
		return "", errors.New("invalid_envelope")
	}
	var d struct {
		JobID string `json:"job_id"`
	}
	if json.Unmarshal(env.Data, &d) != nil || len(d.JobID) != 36 || strings.Count(d.JobID, "-") != 4 {
		return "", errors.New("invalid_job_id")
	}
	return d.JobID, nil
}

type Reader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
}

// Consume processes messages one at a time per reader; run several readers for parallelism
// (bounded by partition count). Offsets are committed only after the job is resolved or the
// retry budget is spent.
func (w *Worker) Consume(ctx context.Context, r Reader) error {
	for {
		msg, err := r.FetchMessage(ctx)
		if err != nil {
			return err
		}
		jobID, err := ParseJob(msg.Value)
		if err != nil {
			slog.Warn("poison job message dropped", "partition", msg.Partition, "offset", msg.Offset)
		} else {
			for attempt := 0; ; attempt++ {
				err = w.Handle(ctx, jobID)
				if err == nil || stale(err) || ctx.Err() != nil || attempt >= w.ControlRetries {
					break
				}
				wait := time.Duration(min(30, 1<<min(attempt, 5))) * time.Second
				slog.Warn("job attempt unresolved; retrying", "job_id", jobID, "retry", attempt, "wait", wait.String())
				select {
				case <-ctx.Done():
				case <-time.After(wait):
				}
			}
		}
		if ctx.Err() != nil {
			return ctx.Err() // do not commit work interrupted by shutdown
		}
		if err := r.CommitMessages(ctx, msg); err != nil {
			return err
		}
	}
}

// Handle claims, processes and reports one job. A nil error means the job needs nothing more
// from this message (done, failed and recorded, or owned by someone else).
func (w *Worker) Handle(parent context.Context, jobID string) error {
	claim, err := w.Control.ClaimJob(parent, &vgen.ClaimJobReq{JobId: jobID})
	if err != nil {
		return err
	}
	if !claim.Acquired {
		return nil
	}
	if claim.LeaseSeconds < 15 || claim.LeaseVersion < 1 || claim.JobId != jobID {
		return errors.New("invalid_claim")
	}
	ctx, cancel := context.WithCancel(parent)
	beat := make(chan struct{})
	defer func() { cancel(); <-beat }()
	go func() {
		defer close(beat)
		t := time.NewTicker(time.Duration(claim.LeaseSeconds) * time.Second / 3)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if err := w.Control.Heartbeat(ctx, &vgen.LeaseReq{JobId: jobID, LeaseVersion: claim.LeaseVersion}); err != nil && ctx.Err() == nil {
					slog.Warn("lease lost; cancelling attempt", "job_id", jobID)
					cancel() // a lost lease stops the encode; the output path is fenced anyway
					return
				}
			}
		}
	}()
	if w.Active != nil {
		w.Active.Inc()
		defer w.Active.Dec()
	}
	started := time.Now()
	result, err := w.Pipeline.Process(ctx, claim)
	if w.Duration != nil {
		w.Duration.Observe(time.Since(started).Seconds())
	}
	if parent.Err() != nil {
		return parent.Err() // shutting down: leave the lease to expire and the sweep to retry
	}
	if err == nil && ctx.Err() == nil {
		err = w.Control.CompleteJob(ctx, result)
		if err == nil {
			w.outcome("ready")
		}
		return err
	}
	code := "processing_failed"
	switch {
	case ctx.Err() != nil:
		code = "lease_lost"
	case errors.Is(err, ErrInvalidSource):
		code = "invalid_source"
	case errors.Is(err, ErrResourceLimit):
		code = "resource_limit"
	}
	report, stop := context.WithTimeout(parent, 15*time.Second)
	defer stop()
	if err = w.Control.FailJob(report, &vgen.LeaseReq{JobId: jobID, LeaseVersion: claim.LeaseVersion, ErrorCode: code}); err == nil {
		w.outcome(code)
	}
	return err
}

func (w *Worker) outcome(label string) {
	if w.Outcomes != nil {
		w.Outcomes.WithLabelValues(label).Inc()
	}
}
