//go:build integration

package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Yanyi-He/shortloop/internal/testutil"
)

func TestSeenFilterMatchesMarkSeen(t *testing.T) {
	s := &Store{R: testutil.Redis(t)}
	ctx := context.Background()
	now := time.Now()
	var shown, other []string
	for i := 0; i < 400; i++ {
		shown = append(shown, fmt.Sprintf("01a23d8c-0000-7000-8000-%012d", i))
		other = append(other, fmt.Sprintf("01a23d8c-1111-7000-8000-%012d", i))
	}
	if err := s.MarkSeen(ctx, "u:1", shown[:200], now.Add(-24*time.Hour)); err != nil { // yesterday
		t.Fatal(err)
	}
	if err := s.MarkSeen(ctx, "u:1", shown[200:], now); err != nil {
		t.Fatal(err)
	}
	seen, err := s.Seen(ctx, "u:1", append(append([]string{}, shown...), other...), now)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range shown {
		if !seen[id] {
			t.Fatalf("%s marked but not seen (false negative)", id)
		}
	}
	fp := 0
	for _, id := range other {
		if seen[id] {
			fp++
		}
	}
	if fp > 2 {
		t.Fatalf("%d false positives in 400 at 400 items per filter", fp)
	}
	if empty, _ := s.Seen(ctx, "u:2", shown, now); len(empty) != 0 {
		t.Fatal("unrelated viewer has seen items")
	}
}
