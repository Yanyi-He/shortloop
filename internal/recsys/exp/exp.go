// Package exp assigns viewers to experiment variants with stable, layered hash bucketing.
// Each layer hashes (layer name, viewer key) independently, so experiments in different
// layers are orthogonal, the way large A/B platforms run many experiments on one population.
package exp

import (
	"hash/fnv"
)

type Variant struct {
	Name    string
	Percent int // share of traffic, variants in a layer sum to 100
	// Ranking objective: score = WFinish·p(finish) + WLike·p(like) + WFollow·p(follow).
	WFinish, WLike, WFollow float64
	// Explore is the share of each page reserved for the new-video traffic pools.
	Explore float64
}

type Layer struct {
	Name     string
	Variants []Variant
}

func (l Layer) Assign(viewerKey string) Variant {
	h := fnv.New32a()
	h.Write([]byte(l.Name))
	h.Write([]byte{0})
	h.Write([]byte(viewerKey))
	slot := int(h.Sum32() % 100)
	acc := 0
	for _, v := range l.Variants {
		acc += v.Percent
		if slot < acc {
			return v
		}
	}
	return l.Variants[len(l.Variants)-1]
}

// RankLayer is the default ranking experiment: does weighting likes over completion help?
var RankLayer = Layer{Name: "rank", Variants: []Variant{
	{Name: "rank:v1/a", Percent: 50, WFinish: 1.0, WLike: 2.0, WFollow: 4.0, Explore: 0.2},
	{Name: "rank:v1/b", Percent: 50, WFinish: 1.5, WLike: 1.0, WFollow: 2.0, Explore: 0.1},
}}
