package feed

import (
	"math"
	"sort"
)

// Candidate is one video moving through recall → rank → rerank.
type Candidate struct {
	ID       string
	Source   string
	Recall   float64 // channel-local score, used only to break ties
	Creator  int64
	Category string
	Explore  bool // from a new-video traffic pool
	Features []uint64
	Preds    [3]float64
	Score    float64
}

// sourcePriority decides which channel "owns" a candidate recalled by several channels.
var sourcePriority = map[string]int{"follow": 0, "itemcf": 1, "interest": 2, "boost": 3, "hot": 4, "fresh": 5, "latest": 6, "replay": 7}

const (
	PrerankMain    = 160
	PrerankExplore = 40
)

// Prerank keeps the best unseen candidates by channel priority then recall score, plus a
// bounded number of exploration candidates, and a few seen ones as backfill.
func Prerank(cands []Candidate, seen map[string]bool, main, explore int) []Candidate {
	sort.SliceStable(cands, func(i, j int) bool {
		pi, pj := sourcePriority[cands[i].Source], sourcePriority[cands[j].Source]
		if pi != pj {
			return pi < pj
		}
		return cands[i].Recall > cands[j].Recall
	})
	out := make([]Candidate, 0, main+explore+20)
	nm, ne, ns := 0, 0, 0
	for _, c := range cands {
		switch {
		case seen[c.ID]:
			if ns < 20 {
				out = append(out, c)
				ns++
			}
		case c.Explore:
			if ne < explore {
				out = append(out, c)
				ne++
			}
		default:
			if nm < main {
				out = append(out, c)
				nm++
			}
		}
	}
	return out
}

// Merge deduplicates candidates, keeping the highest-priority source for each video.
func Merge(lists ...[]Candidate) []Candidate {
	best := map[string]Candidate{}
	order := []string{}
	for _, list := range lists {
		for _, c := range list {
			old, ok := best[c.ID]
			if !ok {
				order = append(order, c.ID)
				best[c.ID] = c
				continue
			}
			if sourcePriority[c.Source] < sourcePriority[old.Source] {
				c.Explore = c.Explore || old.Explore
				best[c.ID] = c
			}
		}
	}
	out := make([]Candidate, 0, len(order))
	for _, id := range order {
		out = append(out, best[id])
	}
	return out
}

// Rerank turns a score-sorted list into a page:
//   - diversity: no creator twice within a window of 3, at most half the page per category;
//   - exploration: reserve ⌈explore·n⌉ slots for traffic-pool videos at spread-out positions.
func Rerank(cands []Candidate, n int, explore float64) []Candidate {
	sort.SliceStable(cands, func(i, j int) bool {
		if cands[i].Score != cands[j].Score {
			return cands[i].Score > cands[j].Score
		}
		return cands[i].Recall > cands[j].Recall
	})
	var main, pool []Candidate
	for _, c := range cands {
		if c.Explore {
			pool = append(pool, c)
		} else {
			main = append(main, c)
		}
	}
	slots := int(math.Ceil(explore * float64(n)))
	exploreAt := map[int]bool{}
	for i := 0; i < slots && i < len(pool); i++ {
		exploreAt[2+i*(n/max(1, slots))] = true // e.g. n=10, 2 slots → positions 2 and 7
	}
	page := make([]Candidate, 0, n)
	perCat := map[string]int{}
	used := map[string]bool{}
	catCap := (n + 1) / 2
	ok := func(c Candidate, strict bool) bool {
		if used[c.ID] {
			return false
		}
		if !strict {
			return true
		}
		if perCat[c.Category] >= catCap {
			return false
		}
		for k := len(page) - 1; k >= 0 && k >= len(page)-2; k-- {
			if page[k].Creator == c.Creator {
				return false
			}
		}
		return true
	}
	take := func(list []Candidate, strict bool) bool {
		for _, c := range list {
			if ok(c, strict) {
				page = append(page, c)
				used[c.ID] = true
				perCat[c.Category]++
				return true
			}
		}
		return false
	}
	for len(page) < n {
		pos := len(page)
		var placed bool
		if exploreAt[pos] {
			placed = take(pool, true) || take(pool, false)
		}
		if !placed {
			// Relax diversity only when nothing else fits, so short candidate lists still fill a page.
			placed = take(main, true) || take(pool, true) || take(main, false) || take(pool, false)
		}
		if !placed {
			break
		}
	}
	return page
}
