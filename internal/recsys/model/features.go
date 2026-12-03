package model

import (
	"hash/fnv"
	"math"
	"strconv"
)

// Hash maps a feature name and values to a 64-bit ID. 64-bit FNV-1a makes accidental
// collisions negligible at this scale (~1e-7 at a million features), which is what lets the
// parameter table be keyed by ID directly.
func Hash(parts ...string) uint64 {
	h := fnv.New64a()
	for i, p := range parts {
		if i > 0 {
			h.Write([]byte{0x1f})
		}
		h.Write([]byte(p))
	}
	return h.Sum64()
}

func itoa(n int) string { return strconv.Itoa(n) }

// Context is everything the ranker knows about one (viewer, video) pair at serving time.
// The same struct is logged with the impression and replayed by the trainer, so training
// sees exactly the features serving used (no training/serving skew).
type Context struct {
	ViewerKey   string
	VideoID     string
	CreatorID   int64
	Category    string
	Language    string
	DurationMS  int64
	AgeHours    float64
	Source      string
	Plays       float64
	Finishes    float64
	Likes       float64
	CatAffinity float64 // viewer's decayed affinity to this category
	CreAffinity float64 // viewer's decayed affinity to this creator
	Follows     bool
	Hour        int
}

func bucket(x float64, edges ...float64) string {
	for i, e := range edges {
		if x < e {
			return strconv.Itoa(i)
		}
	}
	return strconv.Itoa(len(edges))
}

// rate is a smoothed ratio with a Beta prior, so new videos are not judged on 2 plays.
func rate(k, n, prior, strength float64) float64 { return (k + prior*strength) / (n + strength) }

// Features turns a Context into sparse binary feature IDs.
func Features(c Context) []uint64 {
	creator := strconv.FormatInt(c.CreatorID, 10)
	fin := rate(c.Finishes, c.Plays, 0.3, 20)
	like := rate(c.Likes, c.Plays, 0.03, 50)
	f := []uint64{
		Hash("bias"),
		Hash("vid", c.VideoID), // item memorisation: needs the collisionless table
		Hash("creator", creator),
		Hash("cat", c.Category),
		Hash("lang", c.Language),
		Hash("src", c.Source),
		Hash("age", bucket(c.AgeHours, 1, 6, 24, 72, 168)),
		Hash("dur", bucket(float64(c.DurationMS)/1000, 15, 30, 60, 120)),
		Hash("vfin", bucket(fin, 0.1, 0.2, 0.3, 0.45, 0.6, 0.75)),
		Hash("vlike", bucket(like, 0.01, 0.02, 0.04, 0.08, 0.15)),
		Hash("vplays", bucket(math.Log2(1+c.Plays), 2, 4, 6, 8, 10, 13)),
		Hash("hour", strconv.Itoa(c.Hour/3)),
		Hash("src×vfin", c.Source, bucket(fin, 0.2, 0.4, 0.6)),
	}
	if c.ViewerKey != "" {
		f = append(f,
			Hash("ucat", c.Category, bucket(c.CatAffinity, 0.5, 2, 5, 10)),
			Hash("ucre", bucket(c.CreAffinity, 0.5, 2, 5)),
			// High-cardinality personal crosses: exactly what frequency filtering and expiry are for.
			Hash("ux", c.ViewerKey, c.Category),
			Hash("uxc", c.ViewerKey, creator),
		)
		if c.Follows {
			f = append(f, Hash("follows"))
		}
	}
	return f
}
