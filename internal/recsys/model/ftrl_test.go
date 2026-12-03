package model

import (
	"bytes"
	"math/rand/v2"
	"testing"
	"time"
)

func TestAUC(t *testing.T) {
	if got := AUC([]float64{0.1, 0.4, 0.35, 0.8}, []bool{false, false, true, true}); got != 0.75 {
		t.Fatalf("AUC = %v, want 0.75", got)
	}
	if got := AUC([]float64{0.5, 0.5}, []bool{true, false}); got != 0.5 {
		t.Fatalf("tied AUC = %v, want 0.5", got)
	}
}

// A synthetic world: each user prefers one of 5 categories. The model must learn the
// user×category cross feature from a stream, i.e. personalisation, not just popularity.
func TestLearnsPersonalisedSignal(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	l := NewLearner(DefaultParams())
	now := time.Unix(1_800_000_000, 0)
	pref := make([]int, 200)
	for u := range pref {
		pref[u] = rng.IntN(5)
	}
	var scores []float64
	var labels []bool
	var groups []string
	for i := 0; i < 60_000; i++ {
		u, c := rng.IntN(200), rng.IntN(5)
		p := 0.1
		if c == pref[u] {
			p = 0.7
		}
		y := rng.Float64() < p
		f := []uint64{Hash("bias"), Hash("cat", itoa(c)), Hash("ux", itoa(u), itoa(c))}
		var lab [Tasks]float64
		if y {
			lab[TaskFinish] = 1
		}
		pred := l.Update(f, lab, now)
		if i > 40_000 { // progressive validation on the tail
			scores = append(scores, pred[TaskFinish])
			labels = append(labels, y)
			groups = append(groups, itoa(u))
		}
	}
	// Bayes-optimal AUC for this world is ~0.779 (P(c=pref|y=1)=0.636, P(c=pref|y=0)=0.077);
	// a popularity-only model scores 0.5 because every category is equally popular.
	if auc := AUC(scores, labels); auc < 0.76 {
		t.Fatalf("progressive AUC %.3f; the user×category cross was not learned", auc)
	}
	if g := GAUC(groups, scores, labels); g < 0.74 {
		t.Fatalf("GAUC %.3f too low", g)
	}
}

func TestFrequencyFilterAndExpiry(t *testing.T) {
	p := DefaultParams()
	p.MinCount, p.TTL = 3, time.Hour
	l := NewLearner(p)
	now := time.Unix(1_800_000_000, 0)
	rare := Hash("vid", "rare")
	l.Update([]uint64{rare}, [Tasks]float64{1, 0, 0}, now)
	l.Update([]uint64{rare}, [Tasks]float64{1, 0, 0}, now)
	if params, cands := l.Size(); params != 0 || cands != 1 {
		t.Fatalf("feature admitted before MinCount: params=%d candidates=%d", params, cands)
	}
	l.Update([]uint64{rare}, [Tasks]float64{1, 0, 0}, now)
	if params, _ := l.Size(); params != 1 {
		t.Fatalf("feature not admitted at MinCount")
	}
	if removed := l.Evict(now.Add(2 * time.Hour)); removed != 1 {
		t.Fatalf("expired feature not evicted, removed=%d", removed)
	}
}

func TestMaxEntriesBound(t *testing.T) {
	p := DefaultParams()
	p.MinCount, p.MaxEntries = 1, 10
	l := NewLearner(p)
	now := time.Now()
	for i := 0; i < 50; i++ {
		l.Update([]uint64{uint64(i)}, [Tasks]float64{}, now)
	}
	l.Evict(now)
	if params, _ := l.Size(); params > 10 {
		t.Fatalf("table has %d entries, bound is 10", params)
	}
}

func TestSnapshotAndCheckpointRoundTrip(t *testing.T) {
	p := DefaultParams()
	p.MinCount = 1
	l := NewLearner(p)
	now := time.Now()
	f := []uint64{Hash("bias"), Hash("cat", "life")}
	for i := 0; i < 500; i++ {
		l.Update(f, [Tasks]float64{1, 0, 1}, now)
	}
	snap := l.Snapshot(7)
	var buf bytes.Buffer
	if err := snap.Encode(&buf); err != nil {
		t.Fatal(err)
	}
	got, err := Decode(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if got.Version != 7 || got.Predict(f) != snap.Predict(f) {
		t.Fatalf("snapshot round trip changed predictions")
	}
	if want := l.Predict(f); snap.Predict(f)[TaskFinish]-want[TaskFinish] > 1e-6 {
		t.Fatalf("serving and training disagree")
	}
	buf.Reset()
	if err = l.Checkpoint(&buf); err != nil {
		t.Fatal(err)
	}
	restored := NewLearner(p)
	if err = restored.Restore(&buf); err != nil {
		t.Fatal(err)
	}
	if restored.Predict(f) != l.Predict(f) || restored.Samples != 500 {
		t.Fatalf("checkpoint restore lost state")
	}
}
