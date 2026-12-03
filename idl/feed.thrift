namespace go feed

include "base.thrift"
include "video.thrift"

struct FeedReq {
    1: i64 viewer_id            // 0 for anonymous viewers
    2: string mode              // recommend | following | latest
    3: string category
    4: string cursor
    5: i32 limit
    6: string device_id         // stable anonymous id for bucketing and dedupe
}

struct FeedItem {
    1: video.Video video
    2: base.Creator creator
    3: i64 like_count
    4: i64 comment_count
    5: bool viewer_liked
    6: bool viewer_following
    7: string source            // recall channel, for logging and debugging
    8: double score
}

struct FeedResp {
    1: list<FeedItem> items
    2: string next_cursor
    3: string request_id         // joins impressions with later playback events
    4: string experiment         // bucket label, e.g. "rank:v1/b"
}

service FeedService {
    FeedResp GetFeed(1: FeedReq req) throws (1: base.ServiceError err)
}
