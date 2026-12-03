namespace go video

include "base.thrift"

struct Rendition {
    1: string name        // e.g. "720p" or "720p-hevc"
    2: i32 width
    3: i32 height
    4: i32 bitrate        // bits per second, as encoded
    5: string codec       // "h264" | "hevc"
    6: i64 bytes
    7: string url         // filled only in playback responses: a short-lived signed URL
}

struct JobStatus {
    1: string state
    2: i32 attempts
    3: string error_code
}

struct Video {
    1: string id
    2: i64 creator_id
    3: string title
    4: string description
    5: string category
    6: string language
    7: string state
    8: i32 duration_ms
    9: i32 width
    10: i32 height
    11: i64 published_at_ms
    12: i64 created_at_ms
    13: string review_note
    14: list<string> quality_warnings
    15: optional JobStatus job
    16: i64 source_bytes
    17: string poster_url
    18: list<Rendition> renditions  // signed play URLs, only when requested (feed hydration)
}

struct VideoPage {
    1: list<Video> videos
    2: map<i64, base.Creator> creators
    3: string next_cursor
}

struct UploadedPart {
    1: i32 number
    2: string etag
    3: i64 bytes
}

struct UploadSession {
    1: string video_id
    2: string state
    3: i32 part_size
    4: i32 part_count
    5: i64 expires_at_ms
    6: bool completed
    7: bool aborted
    8: list<UploadedPart> parts
}

struct StartUploadReq {
    1: base.Viewer viewer
    2: string idempotency_key
    3: string title
    4: string description
    5: string category
    6: string language
    7: string content_type
    8: i64 source_bytes
}

struct UploadRef {
    1: base.Viewer viewer
    2: string video_id
}

struct SignPartsReq {
    1: base.Viewer viewer
    2: string video_id
    3: list<i32> numbers
}

struct SignedPart {
    1: i32 number
    2: string url
}

struct CompleteUploadReq {
    1: base.Viewer viewer
    2: string video_id
    3: list<UploadedPart> parts
}

struct TransitionReq {
    1: base.Viewer viewer
    2: string video_id
    3: string action      // submit | withdraw | approve | reject | remove
    4: string note
}

struct ListReq {
    1: base.Viewer viewer
    2: string cursor
    3: i32 limit
    4: string category
}

struct MGetVideosReq {
    1: list<string> ids
    2: bool published_only
    3: bool with_playback    // inline signed URLs, like a short-video feed's play_addr
}

struct Playback {
    1: list<Rendition> renditions
    2: string poster_url
    3: i64 expires_at_ms
}

struct ClaimJobReq {
    1: string job_id
}

struct Claim {
    1: bool acquired
    2: string job_id
    3: string video_id
    4: i64 lease_version
    5: i32 lease_seconds
    6: string source_key
    7: string source_etag
    8: i64 source_bytes
    9: string output_prefix
    10: i32 max_duration_ms
}

struct LeaseReq {
    1: string job_id
    2: i64 lease_version
    3: string error_code  // fail only
}

struct Quality {
    1: string source_sha256
    2: double black_seconds
    3: double silence_seconds
    4: list<string> warnings
}

struct CompleteJobReq {
    1: string job_id
    2: i64 lease_version
    3: string output_prefix
    4: i32 duration_ms
    5: i32 width
    6: i32 height
    7: list<Rendition> renditions
    8: Quality quality
}

service VideoService {
    // Identity projection: the gateway keeps creator names current.
    void UpsertUser(1: base.Viewer viewer) throws (1: base.ServiceError err)

    UploadSession StartUpload(1: StartUploadReq req) throws (1: base.ServiceError err)
    UploadSession GetUpload(1: UploadRef req) throws (1: base.ServiceError err)
    list<SignedPart> SignParts(1: SignPartsReq req) throws (1: base.ServiceError err)
    Video CompleteUpload(1: CompleteUploadReq req) throws (1: base.ServiceError err)
    void AbortUpload(1: UploadRef req) throws (1: base.ServiceError err)

    Video Transition(1: TransitionReq req) throws (1: base.ServiceError err)
    VideoPage ListMine(1: ListReq req) throws (1: base.ServiceError err)
    VideoPage ReviewQueue(1: ListReq req) throws (1: base.ServiceError err)
    VideoPage ListPublished(1: ListReq req) throws (1: base.ServiceError err)
    VideoPage MGetVideos(1: MGetVideosReq req) throws (1: base.ServiceError err)
    Playback GetPlayback(1: UploadRef req) throws (1: base.ServiceError err)

    // Worker control plane. Every mutation is fenced by lease_version.
    Claim ClaimJob(1: ClaimJobReq req) throws (1: base.ServiceError err)
    void Heartbeat(1: LeaseReq req) throws (1: base.ServiceError err)
    void CompleteJob(1: CompleteJobReq req) throws (1: base.ServiceError err)
    void FailJob(1: LeaseReq req) throws (1: base.ServiceError err)
}
