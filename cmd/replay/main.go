// Command replay evaluates the online ranker offline on a public short-video log
// (KuaiRand, Gao et al., CIKM 2022: https://kuairand.com), in time order, with progressive
// validation: every impression is scored before the model learns from it, which is how an
// online learner is actually judged.
//
// It reports AUC and GAUC (per-user AUC weighted by impressions) for finish (long view),
// like and follow, against a baseline that sees only popularity features. Both runs share
// the feature code the feed service uses, so the numbers describe the deployed model.
//
//	go run ./cmd/replay -log data/log_standard_4_08_to_4_21_1k.csv -videos data/video_features_basic_1k.csv
package main

import (
	"bufio"
	"encoding/csv"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Yanyi-He/shortloop/internal/recsys/model"
)

type videoInfo struct {
	author   int64
	tag      string
	duration int64
}

type counts struct{ plays, finishes, likes float64 }

func open(path string) (*csv.Reader, map[string]int, io.Closer) {
	f, err := os.Open(path)
	if err != nil {
		log.Fatal(err)
	}
	r := csv.NewReader(bufio.NewReaderSize(f, 1<<20))
	r.ReuseRecord = true
	header, err := r.Read()
	if err != nil {
		log.Fatal(err)
	}
	cols := map[string]int{}
	for i, h := range header {
		cols[strings.TrimSpace(h)] = i
	}
	return r, cols, f
}

func need(cols map[string]int, names ...string) {
	for _, n := range names {
		if _, ok := cols[n]; !ok {
			log.Fatalf("column %q missing; expected the KuaiRand schema", n)
		}
	}
}

func num(rec []string, cols map[string]int, name string) float64 {
	i, ok := cols[name]
	if !ok || i >= len(rec) {
		return 0
	}
	x, _ := strconv.ParseFloat(rec[i], 64)
	return x
}

type eval struct {
	scores [model.Tasks][]float64
	labels [model.Tasks][]bool
	groups []string
}

func (e *eval) add(user string, pred, lab [model.Tasks]float64) {
	e.groups = append(e.groups, user)
	for t := 0; t < model.Tasks; t++ {
		e.scores[t] = append(e.scores[t], pred[t])
		e.labels[t] = append(e.labels[t], lab[t] > 0)
	}
}

func main() {
	logPath := flag.String("log", "", "KuaiRand interaction log CSV")
	videoPath := flag.String("videos", "", "KuaiRand video_features_basic CSV")
	limit := flag.Int("limit", 0, "stop after N rows (0 = all)")
	warmup := flag.Float64("warmup", 0.2, "fraction of the stream used only for training")
	flag.Parse()
	if *logPath == "" || *videoPath == "" {
		log.Fatal("both -log and -videos are required")
	}

	videos := map[string]videoInfo{}
	vr, vc, vf := open(*videoPath)
	need(vc, "video_id", "author_id")
	for {
		rec, err := vr.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			log.Fatal(err)
		}
		tag := "none"
		if i, ok := vc["tag"]; ok && i < len(rec) && rec[i] != "" {
			tag = strings.Split(rec[i], ",")[0]
		}
		author, _ := strconv.ParseInt(rec[vc["author_id"]], 10, 64)
		videos[rec[vc["video_id"]]] = videoInfo{author: author, tag: tag, duration: int64(num(rec, vc, "video_duration"))}
	}
	vf.Close()

	// Count rows first so the warm-up boundary is a fraction of the stream.
	lr, lc, lf := open(*logPath)
	need(lc, "user_id", "video_id", "time_ms", "is_like", "is_follow", "long_view")
	total := 0
	for {
		if _, err := lr.Read(); err != nil {
			break
		}
		total++
		if *limit > 0 && total >= *limit {
			break
		}
	}
	lf.Close()

	full := model.NewLearner(model.DefaultParams())
	base := model.NewLearner(model.DefaultParams())
	var fullEval, baseEval eval
	stats := map[string]*counts{}
	affinity := map[string]float64{} // user|tag and user|author, decayed by count only
	lr, lc, lf = open(*logPath)
	defer lf.Close()
	start := time.Now()
	for row := 0; row < total; row++ {
		rec, err := lr.Read()
		if err != nil {
			break
		}
		user, vid := rec[lc["user_id"]], rec[lc["video_id"]]
		v := videos[vid]
		at := time.UnixMilli(int64(num(rec, lc, "time_ms")))
		st := stats[vid]
		if st == nil {
			st = &counts{}
			stats[vid] = st
		}
		author := strconv.FormatInt(v.author, 10)
		ctx := model.Context{ViewerKey: "u:" + user, VideoID: vid, CreatorID: v.author, Category: v.tag, Language: "zh",
			DurationMS: v.duration, AgeHours: 24, Source: "log", Plays: st.plays, Finishes: st.finishes, Likes: st.likes,
			CatAffinity: affinity[user+"|t|"+v.tag], CreAffinity: affinity[user+"|a|"+author], Hour: at.UTC().Hour()}
		labels := [model.Tasks]float64{num(rec, lc, "long_view"), num(rec, lc, "is_like"), num(rec, lc, "is_follow")}
		// Baseline: item popularity and context only, no personal or item-ID features.
		baseCtx := ctx
		baseCtx.ViewerKey, baseCtx.VideoID, baseCtx.CreatorID = "", "", 0
		pf := full.Update(model.Features(ctx), labels, at)
		pb := base.Update(model.Features(baseCtx), labels, at)
		if float64(row) >= *warmup*float64(total) {
			fullEval.add(user, pf, labels)
			baseEval.add(user, pb, labels)
		}
		st.plays++
		st.finishes += labels[0]
		st.likes += labels[1]
		if labels[0] > 0 || labels[1] > 0 {
			affinity[user+"|t|"+v.tag] += 1 + 2*labels[1]
			affinity[user+"|a|"+author] += 1 + 2*labels[1]
		}
		if row%500_000 == 0 && row > 0 {
			full.Evict(at)
			base.Evict(at)
			fmt.Fprintf(os.Stderr, "%d/%d rows\n", row, total)
		}
	}
	params, _ := full.Size()
	fmt.Printf("KuaiRand replay: %d impressions (%d evaluated after %.0f%% warm-up), %d users, %d videos, %s\n",
		total, len(fullEval.groups), *warmup*100, len(distinct(fullEval.groups)), len(stats), time.Since(start).Round(time.Second))
	fmt.Printf("collisionless table: %d admitted parameters\n\n", params)
	fmt.Println("task     positives  AUC base  AUC model  GAUC base  GAUC model")
	for t := 0; t < model.Tasks; t++ {
		pos := 0
		for _, l := range fullEval.labels[t] {
			if l {
				pos++
			}
		}
		fmt.Printf("%-8s %9d  %8.4f  %9.4f  %9.4f  %10.4f\n", model.TaskNames[t], pos,
			model.AUC(baseEval.scores[t], baseEval.labels[t]), model.AUC(fullEval.scores[t], fullEval.labels[t]),
			model.GAUC(baseEval.groups, baseEval.scores[t], baseEval.labels[t]), model.GAUC(fullEval.groups, fullEval.scores[t], fullEval.labels[t]))
	}
}

func distinct(xs []string) map[string]bool {
	m := map[string]bool{}
	for _, x := range xs {
		m[x] = true
	}
	return m
}
