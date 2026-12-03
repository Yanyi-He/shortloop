namespace go base

// Identity forwarded by the gateway after it has verified the caller's token.
// Downstream services never parse tokens themselves.
struct Viewer {
    1: i64 user_id
    2: string username
    3: string display_name
    4: string avatar
    5: bool moderator
}

struct Creator {
    1: i64 id
    2: string username
    3: string display_name
    4: string avatar
}

// Domain errors cross service boundaries as typed exceptions so the gateway can map
// them to HTTP without string matching.
exception ServiceError {
    1: required string code
    2: required string message
    3: i32 http_status = 400
}
