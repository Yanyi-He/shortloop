// Package model is a real-time multi-task ranking model in the spirit of ByteDance's Monolith
// (Liu et al., "Monolith: Real Time Recommendation System With Collisionless Embedding Table",
// RecSys ORSUM 2022):
//
//   - Collisionless parameter table: features are full 64-bit IDs in a hash map, never folded
//     modulo a fixed size, so two features never share a parameter.
//   - Frequency filtering: a feature gets parameters only after it has been seen MinCount times;
//     long-tail IDs that appear once never consume memory.
//   - Expirable parameters: features unseen for TTL are evicted, bounding memory as IDs churn.
//   - Online training: parameters update from streaming samples and are published to serving
//     as snapshots every few seconds.
//
// The learner is FTRL-Proximal logistic regression (McMahan et al., KDD 2013) with one head per
// task (finish, like, follow) sharing the feature space. This is a wide model, not Monolith's
// deep model; the parameter-table mechanics are the part reproduced here.
package model

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"sort"
	"sync"
	"time"
)

const Tasks = 3

const (
	TaskFinish = iota
	TaskLike
	TaskFollow
)

var TaskNames = [Tasks]string{"finish", "like", "follow"}

type Params struct {
	Alpha, Beta, L1, L2 float64
	MinCount            uint32        // frequency filter
	TTL                 time.Duration // parameter expiry
	MaxEntries          int           // hard memory bound
}

func DefaultParams() Params {
	return Params{Alpha: 0.05, Beta: 1, L1: 0.5, L2: 1, MinCount: 3, TTL: 14 * 24 * time.Hour, MaxEntries: 2_000_000}
}

type entry struct {
	z, n     [Tasks]float32
	count    uint32
	lastSeen uint32 // unix minutes
}

// Learner holds full training state. Safe for one writer and concurrent snapshotters.
type Learner struct {
	P          Params
	mu         sync.RWMutex
	table      map[uint64]*entry
	candidates map[uint64]uint32 // features below MinCount: counts only
	Samples    uint64
}

func NewLearner(p Params) *Learner {
	return &Learner{P: p, table: map[uint64]*entry{}, candidates: map[uint64]uint32{}}
}

func minutes(t time.Time) uint32 { return uint32(t.Unix() / 60) }

func (l *Learner) weight(e *entry, t int) float64 {
	z := float64(e.z[t])
	if math.Abs(z) <= l.P.L1 {
		return 0
	}
	sign := 1.0
	if z < 0 {
		sign = -1
	}
	return -(z - sign*l.P.L1) / ((l.P.Beta+math.Sqrt(float64(e.n[t])))/l.P.Alpha + l.P.L2)
}

func sigmoid(x float64) float64 {
	x = math.Max(-35, math.Min(35, x))
	return 1 / (1 + math.Exp(-x))
}

// Predict scores features with current training state (used for progressive validation).
func (l *Learner) Predict(features []uint64) [Tasks]float64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var logits [Tasks]float64
	for _, f := range features {
		if e := l.table[f]; e != nil {
			for t := 0; t < Tasks; t++ {
				logits[t] += l.weight(e, t)
			}
		}
	}
	var out [Tasks]float64
	for t := range out {
		out[t] = sigmoid(logits[t])
	}
	return out
}

// Update trains on one sample and returns the pre-update predictions, so callers can
// measure progressive-validation AUC without a separate test pass.
func (l *Learner) Update(features []uint64, labels [Tasks]float64, now time.Time) [Tasks]float64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	stamp := minutes(now)
	active := make([]*entry, 0, len(features))
	for _, f := range features {
		e := l.table[f]
		if e == nil {
			c := l.candidates[f] + 1
			if c < l.P.MinCount {
				l.candidates[f] = c
				continue
			}
			delete(l.candidates, f)
			e = &entry{count: c}
			l.table[f] = e
		}
		e.count++
		e.lastSeen = stamp
		active = append(active, e)
	}
	var pred [Tasks]float64
	for t := 0; t < Tasks; t++ {
		var logit float64
		for _, e := range active {
			logit += l.weight(e, t)
		}
		pred[t] = sigmoid(logit)
		g := pred[t] - labels[t] // gradient of log loss w.r.t. logit, binary features
		for _, e := range active {
			n := float64(e.n[t])
			sigma := (math.Sqrt(n+g*g) - math.Sqrt(n)) / l.P.Alpha
			e.z[t] += float32(g - sigma*l.weight(e, t))
			e.n[t] = float32(n + g*g)
		}
	}
	l.Samples++
	return pred
}

// Evict drops expired parameters and stale candidates, then enforces MaxEntries by
// removing the least frequently seen features. Returns entries removed.
func (l *Learner) Evict(now time.Time) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	cutoff := minutes(now.Add(-l.P.TTL))
	removed := 0
	for f, e := range l.table {
		if e.lastSeen < cutoff {
			delete(l.table, f)
			removed++
		}
	}
	if len(l.candidates) > l.P.MaxEntries {
		l.candidates = map[uint64]uint32{} // counts are cheap to rebuild
	}
	if over := len(l.table) - l.P.MaxEntries; over > 0 {
		type kv struct {
			f uint64
			c uint32
		}
		all := make([]kv, 0, len(l.table))
		for f, e := range l.table {
			all = append(all, kv{f, e.count})
		}
		sort.Slice(all, func(i, j int) bool { return all[i].c < all[j].c })
		for _, x := range all[:over] {
			delete(l.table, x.f)
			removed++
		}
	}
	return removed
}

func (l *Learner) Size() (params, candidates int) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.table), len(l.candidates)
}

// Snapshot builds the serving model: only nonzero weights, which FTRL's L1 keeps sparse.
func (l *Learner) Snapshot(version uint64) *Serving {
	l.mu.RLock()
	defer l.mu.RUnlock()
	s := &Serving{Version: version, Weights: make(map[uint64][Tasks]float32, len(l.table)/2)}
	for f, e := range l.table {
		var w [Tasks]float32
		nonzero := false
		for t := 0; t < Tasks; t++ {
			w[t] = float32(l.weight(e, t))
			nonzero = nonzero || w[t] != 0
		}
		if nonzero {
			s.Weights[f] = w
		}
	}
	return s
}

// Serving is an immutable, read-only model for the feed service.
type Serving struct {
	Version uint64
	Weights map[uint64][Tasks]float32
}

func (s *Serving) Predict(features []uint64) [Tasks]float64 {
	var logits [Tasks]float64
	if s != nil {
		for _, f := range features {
			if w, ok := s.Weights[f]; ok {
				for t := 0; t < Tasks; t++ {
					logits[t] += float64(w[t])
				}
			}
		}
	}
	var out [Tasks]float64
	for t := range out {
		out[t] = sigmoid(logits[t])
	}
	return out
}

var magic = [4]byte{'S', 'L', 'M', '1'}

// Encode writes a compact little-endian snapshot: magic, version, count, then (id, w[3]).
func (s *Serving) Encode(w io.Writer) error {
	b := bufio.NewWriter(w)
	if _, err := b.Write(magic[:]); err != nil {
		return err
	}
	_ = binary.Write(b, binary.LittleEndian, s.Version)
	_ = binary.Write(b, binary.LittleEndian, uint64(len(s.Weights)))
	for f, ws := range s.Weights {
		_ = binary.Write(b, binary.LittleEndian, f)
		_ = binary.Write(b, binary.LittleEndian, ws)
	}
	return b.Flush()
}

func Decode(r io.Reader) (*Serving, error) {
	b := bufio.NewReader(r)
	var m [4]byte
	if _, err := io.ReadFull(b, m[:]); err != nil || m != magic {
		return nil, errors.New("not a shortloop model snapshot")
	}
	s := &Serving{}
	var n uint64
	if err := binary.Read(b, binary.LittleEndian, &s.Version); err != nil {
		return nil, err
	}
	if err := binary.Read(b, binary.LittleEndian, &n); err != nil || n > 50_000_000 {
		return nil, errors.New("corrupt model snapshot")
	}
	s.Weights = make(map[uint64][Tasks]float32, n)
	for i := uint64(0); i < n; i++ {
		var f uint64
		var w [Tasks]float32
		if err := binary.Read(b, binary.LittleEndian, &f); err != nil {
			return nil, err
		}
		if err := binary.Read(b, binary.LittleEndian, &w); err != nil {
			return nil, err
		}
		s.Weights[f] = w
	}
	return s, nil
}

// Checkpoint serializes full learner state (z, n, counts) so training resumes after restarts.
func (l *Learner) Checkpoint(w io.Writer) error {
	l.mu.RLock()
	defer l.mu.RUnlock()
	b := bufio.NewWriter(w)
	_, _ = b.Write([]byte("SLC1"))
	_ = binary.Write(b, binary.LittleEndian, l.Samples)
	_ = binary.Write(b, binary.LittleEndian, uint64(len(l.table)))
	for f, e := range l.table {
		_ = binary.Write(b, binary.LittleEndian, record{ID: f, Z: e.z, N: e.n, Count: e.count, LastSeen: e.lastSeen})
	}
	return b.Flush()
}

// record is the fixed-size on-disk form of one parameter entry.
type record struct {
	ID       uint64
	Z, N     [Tasks]float32
	Count    uint32
	LastSeen uint32
}

func (l *Learner) Restore(r io.Reader) error {
	b := bufio.NewReader(r)
	var m [4]byte
	if _, err := io.ReadFull(b, m[:]); err != nil || string(m[:]) != "SLC1" {
		return errors.New("not a learner checkpoint")
	}
	var samples, n uint64
	if err := binary.Read(b, binary.LittleEndian, &samples); err != nil {
		return err
	}
	if err := binary.Read(b, binary.LittleEndian, &n); err != nil || n > 50_000_000 {
		return errors.New("corrupt checkpoint")
	}
	table := make(map[uint64]*entry, n)
	for i := uint64(0); i < n; i++ {
		var r record
		if err := binary.Read(b, binary.LittleEndian, &r); err != nil {
			return err
		}
		table[r.ID] = &entry{z: r.Z, n: r.N, count: r.Count, lastSeen: r.LastSeen}
	}
	l.mu.Lock()
	l.table, l.Samples = table, samples
	l.mu.Unlock()
	return nil
}
