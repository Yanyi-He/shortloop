// Package events defines the client-log and impression records shared by the gateway,
// feed service, stream processor and the ClickHouse schema.
package events

// ClientEvent is one playback or engagement observation reported by a client.
// Client observations are untrusted: they feed ranking and QoE metrics, never billing.
type ClientEvent struct {
	EventID      string `json:"event_id"`
	ViewerKey    string `json:"viewer_key"` // "u:<id>" or "d:<device>"
	UserID       int64  `json:"user_id"`
	SessionID    string `json:"session_id"`
	RequestID    string `json:"request_id"` // the feed response that surfaced the video
	VideoID      string `json:"video_id"`
	Kind         string `json:"kind"` // play | progress | complete | pause | like | unlike | follow | share | stall | error
	WatchedMS    int64  `json:"watched_ms"`
	DurationMS   int64  `json:"duration_ms"`
	TTFFMS       int64  `json:"ttff_ms"`  // time to first frame
	StallMS      int64  `json:"stall_ms"` // rebuffering
	Rendition    string `json:"rendition"`
	OccurredAtMS int64  `json:"occurred_at_ms"`
	ReceivedAtMS int64  `json:"received_at_ms"`
}

// Impression records what the ranker served, with the exact features it used, so the trainer
// can join it with later client events without recomputing features (no training/serving skew).
type Impression struct {
	RequestID  string     `json:"request_id"`
	ViewerKey  string     `json:"viewer_key"`
	UserID     int64      `json:"user_id"`
	VideoID    string     `json:"video_id"`
	CreatorID  int64      `json:"creator_id"`
	Category   string     `json:"category"`
	Position   int        `json:"position"`
	Source     string     `json:"source"`
	Score      float64    `json:"score"`
	Preds      [3]float64 `json:"preds"`
	Experiment string     `json:"experiment"`
	Features   []uint64   `json:"features"`
	ServedAtMS int64      `json:"served_at_ms"`
}

var Kinds = map[string]bool{"play": true, "progress": true, "complete": true, "pause": true, "like": true,
	"unlike": true, "follow": true, "share": true, "stall": true, "error": true}
