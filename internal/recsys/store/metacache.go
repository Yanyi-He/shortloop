package store

import (
	"context"
	"sync"
	"time"
)

// MetaCache is a process-local read-through cache for video meta. Meta is immutable once a
// video is published; removals are enforced at hydration (published_only), so a stale entry
// can at worst cost one wasted candidate slot for ttl.
type MetaCache struct {
	Store *Store
	TTL   time.Duration
	Max   int

	mu      sync.RWMutex
	entries map[string]metaEntry
}

type metaEntry struct {
	meta    Meta
	ok      bool
	expires time.Time
}

func (c *MetaCache) Get(ctx context.Context, ids []string) (map[string]Meta, error) {
	now := time.Now()
	out := make(map[string]Meta, len(ids))
	var missing []string
	c.mu.RLock()
	for _, id := range ids {
		if e, hit := c.entries[id]; hit && now.Before(e.expires) {
			if e.ok {
				out[id] = e.meta
			}
			continue
		}
		missing = append(missing, id)
	}
	c.mu.RUnlock()
	if len(missing) == 0 {
		return out, nil
	}
	fetched, err := c.Store.Meta(ctx, missing)
	if err != nil {
		return out, err
	}
	c.mu.Lock()
	if c.entries == nil || len(c.entries) > c.Max {
		c.entries = make(map[string]metaEntry, c.Max/2) // cheap reset; entries refill on demand
	}
	for _, id := range missing {
		m, ok := fetched[id]
		ttl := c.TTL
		if !ok {
			ttl = 5 * time.Second // negative entries expire fast so new publications appear quickly
		}
		c.entries[id] = metaEntry{meta: m, ok: ok, expires: now.Add(ttl)}
		if ok {
			out[id] = m
		}
	}
	c.mu.Unlock()
	return out, nil
}

// Forget drops an entry (on unpublish) so this process stops recalling it at once.
func (c *MetaCache) Forget(id string) {
	c.mu.Lock()
	delete(c.entries, id)
	c.mu.Unlock()
}
