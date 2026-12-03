namespace go interaction

include "base.thrift"

struct SetLikeReq {
    1: base.Viewer viewer
    2: string video_id
    3: bool liked
}

struct SetLikeResp {
    1: bool liked
    2: i64 like_count
}

struct SetFollowReq {
    1: base.Viewer viewer
    2: i64 creator_id
    3: bool followed
}

struct Comment {
    1: string id
    2: string video_id
    3: base.Creator author
    4: string body
    5: i64 created_at_ms
}

struct AddCommentReq {
    1: base.Viewer viewer
    2: string video_id
    3: string idempotency_key
    4: string body
}

struct RemoveCommentReq {
    1: base.Viewer viewer
    2: string comment_id
}

struct ListCommentsReq {
    1: string video_id
    2: string cursor
    3: i32 limit
}

struct CommentPage {
    1: list<Comment> comments
    2: string next_cursor
}

struct ReportReq {
    1: base.Viewer viewer
    2: string video_id
    3: string reason
}

struct VideoStats {
    1: i64 like_count
    2: i64 comment_count
    3: bool viewer_liked
}

struct MGetStatsReq {
    1: i64 viewer_id
    2: list<string> video_ids
    3: list<i64> creator_ids
}

struct MGetStatsResp {
    1: map<string, VideoStats> stats
    2: map<i64, bool> following
}

struct FolloweesReq {
    1: i64 user_id
    2: i32 limit
}

struct FolloweesResp {
    1: list<i64> creator_ids
}

struct FollowersReq {
    1: i64 creator_id
    2: i64 after_user_id
    3: i32 limit
}

struct FollowersResp {
    1: list<i64> user_ids
    2: i64 total
}

service InteractionService {
    SetLikeResp SetLike(1: SetLikeReq req) throws (1: base.ServiceError err)
    void SetFollow(1: SetFollowReq req) throws (1: base.ServiceError err)
    Comment AddComment(1: AddCommentReq req) throws (1: base.ServiceError err)
    void RemoveComment(1: RemoveCommentReq req) throws (1: base.ServiceError err)
    CommentPage ListComments(1: ListCommentsReq req) throws (1: base.ServiceError err)
    void Report(1: ReportReq req) throws (1: base.ServiceError err)
    MGetStatsResp MGetStats(1: MGetStatsReq req) throws (1: base.ServiceError err)
    FolloweesResp Followees(1: FolloweesReq req) throws (1: base.ServiceError err)
    // Paged follower scan for feed fan-out on publish.
    FollowersResp Followers(1: FollowersReq req) throws (1: base.ServiceError err)
}
