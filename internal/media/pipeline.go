package media

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	vgen "github.com/Yanyi-He/shortloop/kitex_gen/video"
)

const (
	MaxSourceBytes    int64 = 256 << 20
	MaxWorkspaceBytes int64 = 768 << 20
	MaxArtifacts            = 16
)

// Objects is the subset of the S3 client the pipeline uses.
type Objects interface {
	GetObject(ctx context.Context, in *s3.GetObjectInput, opts ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	PutObject(ctx context.Context, in *s3.PutObjectInput, opts ...func(*s3.Options)) (*s3.PutObjectOutput, error)
}

type Pipeline struct {
	S3      Objects
	Bucket  string
	Scratch string
	Run     Runner
	HEVC    bool
	Timeout time.Duration
}

// Process runs one claimed attempt end to end and returns the completion request.
// Every artifact is uploaded before the result is returned; the API verifies them again.
func (p *Pipeline) Process(parent context.Context, c *vgen.Claim) (*vgen.CompleteJobReq, error) {
	if c.SourceBytes <= 0 || c.SourceBytes > MaxSourceBytes || c.SourceKey != "sources/"+c.VideoId+"/original" ||
		c.OutputPrefix != fmt.Sprintf("processed/%s/%s/%d/", c.VideoId, c.JobId, c.LeaseVersion) {
		return nil, ErrInvalidSource
	}
	timeout := p.Timeout
	if timeout == 0 {
		timeout = 10 * time.Minute
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	work, err := os.MkdirTemp(p.Scratch, "sl-job-")
	if err != nil {
		return nil, ErrResourceLimit
	}
	defer os.RemoveAll(work)
	stopGuard := guard(ctx, cancel, work)
	defer stopGuard()

	source := filepath.Join(work, "source")
	digest, err := p.download(ctx, c, source)
	if err != nil {
		return nil, err
	}
	info, err := Probe(ctx, p.Run, source, int64(c.MaxDurationMs))
	if err != nil {
		return nil, err
	}
	out := filepath.Join(work, "out")
	if err = os.Mkdir(out, 0o700); err != nil {
		return nil, err
	}
	outputs, err := Encode(ctx, p.Run, source, out, info, Ladder(info, p.HEVC))
	if err != nil {
		return nil, err
	}
	poster := filepath.Join(out, "poster.jpg")
	if _, _, err = p.Run(ctx, "ffmpeg", PosterArgs(source, poster, info)...); err != nil {
		return nil, errors.New("poster_failed")
	}
	_, diag, err := p.Run(ctx, "ffmpeg", QualityArgs(source, info)...)
	if err != nil {
		return nil, errors.New("quality_failed")
	}
	q := ParseQuality(string(diag), info)
	if err = checkWorkspace(work); err != nil {
		return nil, err
	}

	result := &vgen.CompleteJobReq{JobId: c.JobId, LeaseVersion: c.LeaseVersion, OutputPrefix: c.OutputPrefix,
		DurationMs: int32(info.DurationMS), Width: int32(info.Width), Height: int32(info.Height),
		Quality: &vgen.Quality{SourceSha256: digest, BlackSeconds: q.BlackSeconds, SilenceSeconds: q.SilenceSeconds, Warnings: q.Warnings}}
	for _, o := range outputs {
		if err = p.put(ctx, c.OutputPrefix+o.Rung.Name+".mp4", o.Path, "video/mp4"); err != nil {
			return nil, err
		}
		result.Renditions = append(result.Renditions, &vgen.Rendition{Name: o.Rung.Name, Width: int32(o.Rung.Width), Height: int32(o.Rung.Height),
			Bitrate: int32(o.Bytes * 8 * 1000 / max(1, info.DurationMS)), Codec: o.Rung.Codec, Bytes: o.Bytes})
	}
	if err = p.put(ctx, c.OutputPrefix+"poster.jpg", poster, "image/jpeg"); err != nil {
		return nil, err
	}
	return result, nil
}

func (p *Pipeline) download(ctx context.Context, c *vgen.Claim, path string) (string, error) {
	res, err := p.S3.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(p.Bucket), Key: aws.String(c.SourceKey), IfMatch: aws.String(c.SourceEtag)})
	if err != nil {
		return "", errors.New("source_unavailable")
	}
	defer res.Body.Close()
	if res.ContentLength == nil || *res.ContentLength != c.SourceBytes {
		return "", ErrInvalidSource
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, h), io.LimitReader(res.Body, c.SourceBytes+1))
	if err != nil || n != c.SourceBytes {
		return "", ErrInvalidSource
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func (p *Pipeline) put(ctx context.Context, key, path, contentType string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	// Output paths are versioned by job and lease, so objects are immutable and CDN-cacheable.
	_, err = p.S3.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(p.Bucket), Key: aws.String(key), Body: f,
		ContentType: aws.String(contentType), CacheControl: aws.String("public, max-age=31536000, immutable")})
	if err != nil {
		return errors.New("artifact_upload_failed")
	}
	return nil
}

// guard cancels the attempt if the workspace exceeds its byte or file budget. A container
// tmpfs quota backs this cooperative check.
func guard(ctx context.Context, cancel context.CancelFunc, root string) func() {
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(500 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-t.C:
				if checkWorkspace(root) != nil {
					cancel()
					return
				}
			}
		}
	}()
	return func() { close(done) }
}

func checkWorkspace(root string) error {
	var total int64
	files := 0
	return filepath.WalkDir(root, func(_ string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if d.Type()&os.ModeSymlink != 0 {
			return ErrInvalidSource
		}
		files++
		st, err := d.Info()
		if err != nil {
			return err
		}
		total += st.Size()
		if total > MaxWorkspaceBytes || files > MaxArtifacts {
			return ErrResourceLimit
		}
		return nil
	})
}
