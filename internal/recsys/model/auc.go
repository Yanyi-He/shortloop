package model

import "sort"

// AUC computes ROC AUC with tie handling (Mann–Whitney U).
func AUC(scores []float64, labels []bool) float64 {
	n := len(scores)
	idx := make([]int, n)
	for i := range idx {
		idx[i] = i
	}
	sort.Slice(idx, func(a, b int) bool { return scores[idx[a]] < scores[idx[b]] })
	var pos, neg, rankSum float64
	for i := 0; i < n; {
		j := i
		for j < n && scores[idx[j]] == scores[idx[i]] {
			j++
		}
		avg := float64(i+j+1) / 2 // average 1-based rank of the tie group
		for k := i; k < j; k++ {
			if labels[idx[k]] {
				rankSum += avg
				pos++
			} else {
				neg++
			}
		}
		i = j
	}
	if pos == 0 || neg == 0 {
		return 0.5
	}
	return (rankSum - pos*(pos+1)/2) / (pos * neg)
}

// GAUC is the impression-weighted mean of per-user AUC, skipping users with one class only.
// It is the offline metric short-video rankers are usually judged by, because a global AUC
// rewards separating active from inactive users rather than ordering one user's feed.
func GAUC(groups []string, scores []float64, labels []bool) float64 {
	type bucket struct {
		s []float64
		l []bool
	}
	by := map[string]*bucket{}
	for i, g := range groups {
		b := by[g]
		if b == nil {
			b = &bucket{}
			by[g] = b
		}
		b.s = append(b.s, scores[i])
		b.l = append(b.l, labels[i])
	}
	var num, den float64
	for _, b := range by {
		var p bool
		var q bool
		for _, l := range b.l {
			p = p || l
			q = q || !l
		}
		if !p || !q {
			continue
		}
		w := float64(len(b.s))
		num += w * AUC(b.s, b.l)
		den += w
	}
	if den == 0 {
		return 0.5
	}
	return num / den
}
