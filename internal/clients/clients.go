// Package clients builds Kitex clients for service-to-service calls.
package clients

import (
	"context"
	"log/slog"
	"os"

	"github.com/Yanyi-He/shortloop/internal/interaction"
	"github.com/Yanyi-He/shortloop/internal/platform/config"
	"github.com/Yanyi-He/shortloop/internal/platform/obs"
	"github.com/Yanyi-He/shortloop/kitex_gen/feed/feedservice"
	"github.com/Yanyi-He/shortloop/kitex_gen/interaction/interactionservice"
	vgen "github.com/Yanyi-He/shortloop/kitex_gen/video"
	"github.com/Yanyi-He/shortloop/kitex_gen/video/videoservice"
)

func must[T any](c T, err error) T {
	if err != nil {
		slog.Error("kitex client", "error", err.Error())
		os.Exit(1)
	}
	return c
}

func Video(caller string) videoservice.Client {
	return must(videoservice.NewClient("video", obs.KitexClient(caller, "video", config.String("VIDEO_ADDR", "127.0.0.1:8801"))...))
}

func Interaction(caller string) interactionservice.Client {
	return must(interactionservice.NewClient("interaction", obs.KitexClient(caller, "interaction", config.String("INTERACTION_ADDR", "127.0.0.1:8802"))...))
}

func Feed(caller string) feedservice.Client {
	return must(feedservice.NewClient("feed", obs.KitexClient(caller, "feed", config.String("FEED_ADDR", "127.0.0.1:8803"))...))
}

// VideoCatalog adapts VideoService to interaction.Catalog.
type VideoCatalog struct{ Client videoservice.Client }

func (c VideoCatalog) Lookup(ctx context.Context, ids []string) (map[string]interaction.VideoInfo, error) {
	page, err := c.Client.MGetVideos(ctx, &vgen.MGetVideosReq{Ids: ids, PublishedOnly: false})
	if err != nil {
		return nil, err
	}
	out := make(map[string]interaction.VideoInfo, len(page.Videos))
	for _, v := range page.Videos {
		out[v.Id] = interaction.VideoInfo{Published: v.State == "published", CreatorID: v.CreatorId}
	}
	return out, nil
}
