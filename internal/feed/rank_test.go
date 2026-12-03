package feed

import (
	"fmt"
	"testing"
)

func TestMergeKeepsHighestPrioritySource(t *testing.T) {
	got := Merge(
		[]Candidate{{ID: "a", Source: "hot"}, {ID: "b", Source: "hot"}},
		[]Candidate{{ID: "a", Source: "follow"}, {ID: "c", Source: "fresh", Explore: true}},
	)
	if len(got) != 3 || got[0].Source != "follow" {
		t.Fatalf("merge = %+v", got)
	}
}

func TestRerankDiversityAndExploration(t *testing.T) {
	var cands []Candidate
	for i := 0; i < 30; i++ {
		cands = append(cands, Candidate{ID: fmt.Sprint("m", i), Creator: int64(i % 3), Category: []string{"life", "careers"}[i%2], Score: float64(100 - i)})
	}
	for i := 0; i < 5; i++ {
		cands = append(cands, Candidate{ID: fmt.Sprint("x", i), Creator: int64(100 + i), Category: "language", Explore: true, Score: 1})
	}
	page := Rerank(cands, 10, 0.2)
	if len(page) != 10 {
		t.Fatalf("page has %d items", len(page))
	}
	explore, perCat := 0, map[string]int{}
	for i, c := range page {
		if c.Explore {
			explore++
		}
		perCat[c.Category]++
		for k := max(0, i-2); k < i; k++ {
			if page[k].Creator == c.Creator {
				t.Fatalf("creator %d repeated within window at %d", c.Creator, i)
			}
		}
	}
	if explore != 2 {
		t.Fatalf("explore slots = %d, want 2", explore)
	}
	for c, n := range perCat {
		if n > 5 {
			t.Fatalf("category %s has %d of 10", c, n)
		}
	}
}

func TestRerankFillsFromShortLists(t *testing.T) {
	cands := []Candidate{{ID: "a", Creator: 1, Category: "life", Score: 3}, {ID: "b", Creator: 1, Category: "life", Score: 2}}
	if page := Rerank(cands, 10, 0.2); len(page) != 2 {
		t.Fatalf("expected both candidates despite diversity rules, got %d", len(page))
	}
}

func TestPrerankBoundsWork(t *testing.T) {
	var cands []Candidate
	seen := map[string]bool{}
	for i := 0; i < 600; i++ {
		c := Candidate{ID: fmt.Sprint(i), Source: []string{"hot", "latest", "fresh", "itemcf"}[i%4], Recall: float64(i)}
		c.Explore = c.Source == "fresh"
		if i%10 == 0 {
			seen[c.ID] = true
		}
		cands = append(cands, c)
	}
	out := Prerank(cands, seen, PrerankMain, PrerankExplore)
	explore, seenN := 0, 0
	for _, c := range out {
		if c.Explore && !seen[c.ID] {
			explore++
		}
		if seen[c.ID] {
			seenN++
		}
	}
	if len(out) > PrerankMain+PrerankExplore+20 || explore > PrerankExplore || seenN > 20 {
		t.Fatalf("prerank kept %d (explore %d, seen %d)", len(out), explore, seenN)
	}
	if out[0].Source != "itemcf" {
		t.Fatalf("highest-priority channel should lead, got %s", out[0].Source)
	}
}
