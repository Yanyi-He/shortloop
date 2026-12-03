// Package gateway is the public HTTP edge (CloudWeGo Hertz): authentication, rate limiting,
// request validation and fan-in to the Kitex services. It holds no business state.
package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/bytedance/sonic"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/route"
	"github.com/cloudwego/kitex/pkg/kerrors"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"

	"github.com/Yanyi-He/shortloop/internal/events"
	"github.com/Yanyi-He/shortloop/internal/platform/errs"
	"github.com/Yanyi-He/shortloop/internal/platform/mq"
	"github.com/Yanyi-He/shortloop/kitex_gen/base"
	"github.com/Yanyi-He/shortloop/kitex_gen/feed"
	"github.com/Yanyi-He/shortloop/kitex_gen/feed/feedservice"
	"github.com/Yanyi-He/shortloop/kitex_gen/interaction"
	"github.com/Yanyi-He/shortloop/kitex_gen/interaction/interactionservice"
	"github.com/Yanyi-He/shortloop/kitex_gen/video"
	"github.com/Yanyi-He/shortloop/kitex_gen/video/videoservice"
)

type EventSink interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
}

type Gateway struct {
	// Inflight caps concurrent requests (nil = unlimited). When full, requests are shed at
	// once: queueing past the client's timeout only converts overload into collapse.
	Inflight    chan struct{}
	Shed        interface{ Inc() }
	Auth        *Verifier
	Limiter     *Limiter
	Redis       redis.UniversalClient
	Video       videoservice.Client
	Interaction interactionservice.Client
	Feed        feedservice.Client
	Events      EventSink
}

const viewerKey = "viewer"

func viewer(c *app.RequestContext) *base.Viewer {
	if v, ok := c.Get(viewerKey); ok {
		return v.(*base.Viewer)
	}
	return nil
}

func fail(c *app.RequestContext, status int, code, message string) {
	c.AbortWithStatusJSON(status, map[string]any{"error": map[string]string{"code": code, "message": message}})
}

// respond maps service results to HTTP. Typed domain errors keep their status; transport
// failures become 503 so clients retry; anything else is a logged 500.
func respond(c *app.RequestContext, status int, body any, err error) {
	if err == nil {
		if body == nil {
			c.Status(http.StatusNoContent)
			return
		}
		c.JSON(status, body)
		return
	}
	if se, ok := errs.As(err); ok {
		code := int(se.HttpStatus)
		if code < 400 || code > 599 {
			code = http.StatusBadRequest
		}
		fail(c, code, se.Code, se.Message)
		return
	}
	if errors.Is(err, kerrors.ErrRPCTimeout) || errors.Is(err, kerrors.ErrGetConnection) || errors.Is(err, kerrors.ErrRemoteOrNetwork) {
		fail(c, http.StatusServiceUnavailable, "unavailable", "Please try again shortly.")
		return
	}
	slog.Error("request failed", "path", string(c.Path()), "request_id", string(c.Response.Header.Peek("X-Request-Id")), "error", err.Error())
	fail(c, http.StatusInternalServerError, "internal", "Something went wrong.")
}

func (g *Gateway) Register(r *route.RouterGroup) {
	read, write, upload := g.limit("read"), g.limit("write"), g.limit("upload")
	r.Use(g.requestID, g.admit, g.authenticate)

	r.GET("/feed", read, g.getFeed)
	r.GET("/videos/:id/playback", read, g.playback)
	r.GET("/videos/:id/comments", read, g.listComments)
	r.POST("/events", g.limit("events"), g.ingestEvents)

	auth := r.Group("", g.requireUser)
	auth.PUT("/videos/:id/like", write, g.setLike(true))
	auth.DELETE("/videos/:id/like", write, g.setLike(false))
	auth.PUT("/creators/:id/follow", write, g.setFollow(true))
	auth.DELETE("/creators/:id/follow", write, g.setFollow(false))
	auth.POST("/videos/:id/comments", write, g.addComment)
	auth.DELETE("/comments/:id", write, g.removeComment)
	auth.POST("/videos/:id/report", write, g.report)
	auth.POST("/videos/:id/transition", write, g.transition)
	auth.GET("/me/videos", read, g.mine)
	auth.GET("/review", read, g.review)
	auth.POST("/uploads", upload, g.startUpload)
	auth.GET("/uploads/:id", read, g.getUpload)
	auth.POST("/uploads/:id/parts", write, g.signParts)
	auth.POST("/uploads/:id/complete", write, g.completeUpload)
	auth.DELETE("/uploads/:id", write, g.abortUpload)
}

func (g *Gateway) admit(ctx context.Context, c *app.RequestContext) {
	if g.Inflight == nil {
		c.Next(ctx)
		return
	}
	select {
	case g.Inflight <- struct{}{}:
		defer func() { <-g.Inflight }()
		c.Next(ctx)
	default:
		if g.Shed != nil {
			g.Shed.Inc()
		}
		c.Response.Header.Set("Retry-After", "1")
		fail(c, http.StatusServiceUnavailable, "overloaded", "Busy right now. Try again in a moment.")
	}
}

func (g *Gateway) requestID(ctx context.Context, c *app.RequestContext) {
	id := string(c.GetHeader("X-Request-Id"))
	if len(id) == 0 || len(id) > 64 {
		id = uuid.NewString()
	}
	c.Response.Header.Set("X-Request-Id", id)
	c.Next(ctx)
}

// authenticate attaches a viewer when a valid token is present. Public routes still work
// without one; an invalid token is rejected rather than silently downgraded.
func (g *Gateway) authenticate(ctx context.Context, c *app.RequestContext) {
	header := string(c.GetHeader("Authorization"))
	if header == "" {
		c.Next(ctx)
		return
	}
	v, err := g.Auth.Verify(header)
	if err != nil {
		fail(c, http.StatusUnauthorized, "invalid_token", "Your session expired. Sign in again.")
		return
	}
	c.Set(viewerKey, v)
	g.syncProfile(ctx, v)
	c.Next(ctx)
}

// syncProfile refreshes the creator projection at most once per hour per distinct profile.
func (g *Gateway) syncProfile(ctx context.Context, v *base.Viewer) {
	sum := sha256.Sum256([]byte(v.Username + "\x00" + v.DisplayName + "\x00" + v.Avatar))
	key := "gw:profile:" + strconv.FormatInt(v.UserId, 10) + ":" + hex.EncodeToString(sum[:8])
	fresh, err := g.Redis.SetNX(ctx, key, 1, time.Hour).Result()
	if err != nil || !fresh {
		return
	}
	if err = g.Video.UpsertUser(ctx, v); err != nil {
		g.Redis.Del(ctx, key) // retry on the next request
	}
}

func (g *Gateway) requireUser(ctx context.Context, c *app.RequestContext) {
	if viewer(c) == nil {
		fail(c, http.StatusUnauthorized, "not_authenticated", "Sign in to continue.")
		return
	}
	c.Next(ctx)
}

func clientIP(c *app.RequestContext) string {
	// Behind a trusted proxy (the COAN BFF or an ingress), the first forwarded hop is the client.
	if fwd := string(c.GetHeader("X-Forwarded-For")); fwd != "" {
		ip, _, _ := strings.Cut(fwd, ",")
		return strings.TrimSpace(ip)
	}
	return c.ClientIP()
}

func (g *Gateway) limit(class string) app.HandlerFunc {
	return func(ctx context.Context, c *app.RequestContext) {
		actor := "ip:" + clientIP(c)
		if v := viewer(c); v != nil {
			actor = "u:" + strconv.FormatInt(v.UserId, 10)
		}
		ok, retry, err := g.Limiter.Allow(ctx, class, actor)
		if err != nil {
			if class == "read" || class == "events" {
				c.Next(ctx) // fail open for reads: a Redis blip must not take the feed down
				return
			}
			fail(c, http.StatusServiceUnavailable, "rate_limit_unavailable", "Please try again shortly.")
			return
		}
		if !ok {
			c.Response.Header.Set("Retry-After", strconv.Itoa(int(retry.Seconds())+1))
			fail(c, http.StatusTooManyRequests, "rate_limited", "Too many requests. Slow down a little.")
			return
		}
		c.Next(ctx)
	}
}

func bind(c *app.RequestContext, dst any) bool {
	body := c.Request.Body()
	if len(body) == 0 || len(body) > 256<<10 {
		fail(c, http.StatusBadRequest, "invalid_body", "Invalid request body.")
		return false
	}
	if err := sonic.Unmarshal(body, dst); err != nil {
		fail(c, http.StatusBadRequest, "invalid_body", "Invalid request body.")
		return false
	}
	return true
}

func queryInt(c *app.RequestContext, name string) int32 {
	n, _ := strconv.Atoi(c.Query(name))
	return int32(n)
}

func (g *Gateway) getFeed(ctx context.Context, c *app.RequestContext) {
	req := &feed.FeedReq{Mode: c.Query("mode"), Category: c.Query("category"), Cursor: c.Query("cursor"),
		Limit: queryInt(c, "limit"), DeviceId: string(c.GetHeader("X-Device-Id"))}
	if v := viewer(c); v != nil {
		req.ViewerId = v.UserId
	}
	resp, err := g.Feed.GetFeed(ctx, req)
	if err == nil {
		c.Response.Header.Set("Cache-Control", "private, no-store")
	}
	respond(c, http.StatusOK, resp, err)
}

func (g *Gateway) playback(ctx context.Context, c *app.RequestContext) {
	resp, err := g.Video.GetPlayback(ctx, &video.UploadRef{Viewer: viewer(c), VideoId: c.Param("id")})
	respond(c, http.StatusOK, resp, err)
}

func (g *Gateway) listComments(ctx context.Context, c *app.RequestContext) {
	resp, err := g.Interaction.ListComments(ctx, &interaction.ListCommentsReq{VideoId: c.Param("id"), Cursor: c.Query("cursor"), Limit: queryInt(c, "limit")})
	respond(c, http.StatusOK, resp, err)
}

// emit records a server-observed engagement in the client event stream, so the trainer
// learns from likes and follows without trusting the client to report them.
func (g *Gateway) emit(ctx context.Context, v *base.Viewer, kind, videoID, requestID string) {
	if videoID == "" {
		return
	}
	now := time.Now().UnixMilli()
	vk := "u:" + strconv.FormatInt(v.UserId, 10)
	body, _ := sonic.Marshal(events.ClientEvent{EventID: uuid.NewString(), ViewerKey: vk, UserID: v.UserId, VideoID: videoID,
		RequestID: requestID, Kind: kind, OccurredAtMS: now, ReceivedAtMS: now})
	if err := g.Events.WriteMessages(ctx, kafka.Message{Topic: mq.TopicEvents, Key: []byte(vk), Value: body}); err != nil {
		slog.Warn("engagement event dropped", "error", err.Error())
	}
}

func (g *Gateway) setLike(liked bool) app.HandlerFunc {
	return func(ctx context.Context, c *app.RequestContext) {
		v := viewer(c)
		resp, err := g.Interaction.SetLike(ctx, &interaction.SetLikeReq{Viewer: v, VideoId: c.Param("id"), Liked: liked})
		if err == nil {
			kind := "like"
			if !liked {
				kind = "unlike"
			}
			g.emit(ctx, v, kind, c.Param("id"), c.Query("request_id"))
		}
		respond(c, http.StatusOK, resp, err)
	}
}

func (g *Gateway) setFollow(followed bool) app.HandlerFunc {
	return func(ctx context.Context, c *app.RequestContext) {
		v := viewer(c)
		id, perr := strconv.ParseInt(c.Param("id"), 10, 64)
		if perr != nil {
			fail(c, http.StatusNotFound, "not_found", "Creator not found.")
			return
		}
		err := g.Interaction.SetFollow(ctx, &interaction.SetFollowReq{Viewer: v, CreatorId: id, Followed: followed})
		if err == nil && followed {
			g.emit(ctx, v, "follow", c.Query("video_id"), c.Query("request_id"))
		}
		respond(c, http.StatusOK, map[string]bool{"following": followed}, err)
	}
}

func (g *Gateway) addComment(ctx context.Context, c *app.RequestContext) {
	var in struct {
		Body string `json:"body"`
	}
	if !bind(c, &in) {
		return
	}
	resp, err := g.Interaction.AddComment(ctx, &interaction.AddCommentReq{Viewer: viewer(c), VideoId: c.Param("id"),
		IdempotencyKey: string(c.GetHeader("Idempotency-Key")), Body: in.Body})
	respond(c, http.StatusCreated, resp, err)
}

func (g *Gateway) removeComment(ctx context.Context, c *app.RequestContext) {
	respond(c, 0, nil, g.Interaction.RemoveComment(ctx, &interaction.RemoveCommentReq{Viewer: viewer(c), CommentId: c.Param("id")}))
}

func (g *Gateway) report(ctx context.Context, c *app.RequestContext) {
	var in struct {
		Reason string `json:"reason"`
	}
	if !bind(c, &in) {
		return
	}
	respond(c, http.StatusAccepted, map[string]bool{"received": true},
		g.Interaction.Report(ctx, &interaction.ReportReq{Viewer: viewer(c), VideoId: c.Param("id"), Reason: in.Reason}))
}

func (g *Gateway) transition(ctx context.Context, c *app.RequestContext) {
	var in struct {
		Action string `json:"action"`
		Note   string `json:"note"`
	}
	if !bind(c, &in) {
		return
	}
	resp, err := g.Video.Transition(ctx, &video.TransitionReq{Viewer: viewer(c), VideoId: c.Param("id"), Action: in.Action, Note: in.Note})
	respond(c, http.StatusOK, resp, err)
}

func (g *Gateway) mine(ctx context.Context, c *app.RequestContext) {
	resp, err := g.Video.ListMine(ctx, &video.ListReq{Viewer: viewer(c), Cursor: c.Query("cursor"), Limit: queryInt(c, "limit")})
	respond(c, http.StatusOK, resp, err)
}

func (g *Gateway) review(ctx context.Context, c *app.RequestContext) {
	resp, err := g.Video.ReviewQueue(ctx, &video.ListReq{Viewer: viewer(c), Cursor: c.Query("cursor"), Limit: queryInt(c, "limit")})
	respond(c, http.StatusOK, resp, err)
}

func (g *Gateway) startUpload(ctx context.Context, c *app.RequestContext) {
	var in struct {
		Title           string `json:"title"`
		Description     string `json:"description"`
		Category        string `json:"category"`
		Language        string `json:"language"`
		ContentType     string `json:"content_type"`
		SourceBytes     int64  `json:"source_bytes"`
		RightsConfirmed bool   `json:"rights_confirmed"`
	}
	if !bind(c, &in) {
		return
	}
	if !in.RightsConfirmed {
		fail(c, http.StatusBadRequest, "rights_required", "Confirm you have permission to share this video.")
		return
	}
	resp, err := g.Video.StartUpload(ctx, &video.StartUploadReq{Viewer: viewer(c), IdempotencyKey: string(c.GetHeader("Idempotency-Key")),
		Title: in.Title, Description: in.Description, Category: in.Category, Language: in.Language, ContentType: in.ContentType, SourceBytes: in.SourceBytes})
	respond(c, http.StatusCreated, resp, err)
}

func (g *Gateway) getUpload(ctx context.Context, c *app.RequestContext) {
	resp, err := g.Video.GetUpload(ctx, &video.UploadRef{Viewer: viewer(c), VideoId: c.Param("id")})
	respond(c, http.StatusOK, resp, err)
}

func (g *Gateway) signParts(ctx context.Context, c *app.RequestContext) {
	var in struct {
		Numbers []int32 `json:"numbers"`
	}
	if !bind(c, &in) {
		return
	}
	resp, err := g.Video.SignParts(ctx, &video.SignPartsReq{Viewer: viewer(c), VideoId: c.Param("id"), Numbers: in.Numbers})
	respond(c, http.StatusOK, map[string]any{"parts": resp}, err)
}

func (g *Gateway) completeUpload(ctx context.Context, c *app.RequestContext) {
	var in struct {
		Parts []*video.UploadedPart `json:"parts"`
	}
	if !bind(c, &in) {
		return
	}
	if len(in.Parts) == 0 || len(in.Parts) > 64 {
		fail(c, http.StatusBadRequest, "invalid_parts", "Supply every uploaded part.")
		return
	}
	resp, err := g.Video.CompleteUpload(ctx, &video.CompleteUploadReq{Viewer: viewer(c), VideoId: c.Param("id"), Parts: in.Parts})
	respond(c, http.StatusOK, resp, err)
}

func (g *Gateway) abortUpload(ctx context.Context, c *app.RequestContext) {
	respond(c, 0, nil, g.Video.AbortUpload(ctx, &video.UploadRef{Viewer: viewer(c), VideoId: c.Param("id")}))
}

// ingestEvents accepts a batch of client playback observations and writes them straight to
// Kafka; there is no database on this path. Invalid items are rejected individually.
func (g *Gateway) ingestEvents(ctx context.Context, c *app.RequestContext) {
	var in struct {
		Events []events.ClientEvent `json:"events"`
	}
	if !bind(c, &in) {
		return
	}
	if len(in.Events) == 0 || len(in.Events) > 50 {
		fail(c, http.StatusBadRequest, "invalid_batch", "Send 1–50 events at a time.")
		return
	}
	now := time.Now().UnixMilli()
	vk := ""
	var uid int64
	if v := viewer(c); v != nil {
		uid, vk = v.UserId, "u:"+strconv.FormatInt(v.UserId, 10)
	} else if d := string(c.GetHeader("X-Device-Id")); d != "" && len(d) <= 64 {
		vk = "d:" + d
	}
	if vk == "" {
		fail(c, http.StatusBadRequest, "missing_device", "A device identifier is required.")
		return
	}
	type rejection struct {
		Index int    `json:"index"`
		Code  string `json:"code"`
	}
	rejected := []rejection{}
	msgs := make([]kafka.Message, 0, len(in.Events))
	for i, ev := range in.Events {
		code := ""
		switch {
		case uuid.Validate(ev.EventID) != nil:
			code = "invalid_event_id"
		case uuid.Validate(ev.VideoID) != nil:
			code = "invalid_video_id"
		case !events.Kinds[ev.Kind] || ev.Kind == "like" || ev.Kind == "unlike" || ev.Kind == "follow":
			code = "invalid_kind" // engagement comes from the server-side write path, not the client
		case ev.OccurredAtMS < now-24*3600_000 || ev.OccurredAtMS > now+5*60_000:
			code = "invalid_time"
		case ev.WatchedMS < 0 || ev.WatchedMS > 600_000 || ev.StallMS < 0 || ev.TTFFMS < 0 || ev.TTFFMS > 60_000:
			code = "invalid_measure"
		}
		if code != "" {
			rejected = append(rejected, rejection{Index: i, Code: code})
			continue
		}
		// Identity comes from the token or device header, never from the body.
		ev.ViewerKey, ev.UserID, ev.ReceivedAtMS = vk, uid, now
		body, _ := sonic.Marshal(ev)
		msgs = append(msgs, kafka.Message{Topic: mq.TopicEvents, Key: []byte(vk), Value: body})
	}
	if len(msgs) > 0 {
		if err := g.Events.WriteMessages(ctx, msgs...); err != nil {
			fail(c, http.StatusServiceUnavailable, "events_unavailable", "Please retry these events later.")
			return
		}
	}
	c.JSON(http.StatusAccepted, map[string]any{"accepted": len(msgs), "rejected": rejected})
}
