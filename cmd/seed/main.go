// Command seed publishes the synthetic clips in testdata/samples through the real pipeline
// (upload → transcode → review → publish). Every title is marked "Sample" so demo content is
// never mistaken for real community videos.
package main

import (
	"flag"
	"fmt"
	"log"
	"path/filepath"
	"sort"
	"time"

	"github.com/Yanyi-He/shortloop/internal/apiclient"
)

func main() {
	api := flag.String("api", "http://localhost:18080/v1", "gateway base URL")
	secret := flag.String("secret", "local-only-shortloop-delegation-secret-32b", "HS256 delegation secret")
	dir := flag.String("dir", "testdata/samples", "directory of .mp4 clips")
	flag.Parse()
	c := apiclient.New(*api, *secret)
	files, _ := filepath.Glob(filepath.Join(*dir, "*.mp4"))
	sort.Strings(files)
	if len(files) == 0 {
		log.Fatalf("no clips in %s (run `make samples`)", *dir)
	}
	moderator := c.Token(1, "sample-moderator", true)
	categories := []string{"community", "life", "language", "careers"}
	type creator struct {
		id   int64
		name string
	}
	creators := []creator{{9001, "Sample Studio A"}, {9002, "Sample Studio B"}, {9003, "Sample Studio C"}}
	for i, f := range files {
		cr := creators[i%len(creators)]
		tok := c.Token(cr.id, cr.name, false)
		start := time.Now()
		id, err := c.Upload(tok, f, apiclient.Meta{
			Title:       fmt.Sprintf("Sample clip %d · 示例视频", i+1),
			Description: "Synthetic test pattern used to demonstrate the feed. 用于演示的合成画面。",
			Category:    categories[i%len(categories)], Language: "bilingual",
		})
		if err != nil {
			log.Fatalf("%s: %v", f, err)
		}
		if err = c.WaitReady(tok, id, 5*time.Minute); err != nil {
			log.Fatal(err)
		}
		if err = c.Publish(tok, moderator, id); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("published %s (%s) in %s\n", filepath.Base(f), id, time.Since(start).Round(100*time.Millisecond))
	}
}
