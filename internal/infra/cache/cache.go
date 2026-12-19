// Package cache is a sharded in-memory cache with a TTL, LRU eviction and
// single-flight loading.
package cache

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"sync"
	"time"
)

// Results of a lookup, the label of tripgo.cache.requests.
const (
	ResultHit    = "hit"
	ResultMiss   = "miss"   // this call went to the source
	ResultShared = "shared" // this call waited for another call that went to the source
)

// Reasons an entry leaves the cache, the label of tripgo.cache.evictions.
const (
	EvictCapacity    = "capacity"
	EvictExpired     = "expired"
	EvictInvalidated = "invalidated"
)

// Observer receives what happens in the cache; the hooks are called outside
// the shard locks.
type Observer interface {
	Request(ctx context.Context, result string)
	Eviction(ctx context.Context, reason string)
}

type noopObserver struct{}

func (noopObserver) Request(context.Context, string)  {}
func (noopObserver) Eviction(context.Context, string) {}

// Config describes a cache.
type Config struct {
	// Shards is the number of independent buckets. A key belongs to the shard
	// its hash points to, and only that shard's mutex is taken for it.
	Shards int
	// TTL is how long an entry lives after it was stored.
	TTL time.Duration
	// MaxEntries is the capacity of the whole cache; each shard gets an equal
	// part of it and evicts its least recently used entry when full.
	MaxEntries int
	// CleanupInterval is the period of the background sweep of expired entries.
	CleanupInterval time.Duration
	// Observer is optional.
	Observer Observer
	// Now is for tests; nil means time.Now.
	Now func() time.Time
}

// Cache maps string keys to values of type V. It is safe for concurrent use.
//
// One mutex over the whole cache would make every lookup of every trip wait in
// one line, because even a hit changes the LRU order and so needs the lock for
// writing. With N shards, lookups of different keys mostly take different
// locks and run in parallel; only keys of one shard wait for each other.
type Cache[V any] struct {
	shards   []*shard[V]
	seed     maphash.Seed
	ttl      time.Duration
	now      func() time.Time
	observer Observer

	stop     chan struct{}
	stopOnce sync.Once
	done     chan struct{}
	interval time.Duration
}

type shard[V any] struct {
	mu       sync.Mutex
	capacity int
	items    map[string]*list.Element // key -> element of lru, whose value is *entry
	lru      *list.List               // front is the most recently used
	inflight map[string]*call[V]
}

type entry[V any] struct {
	key     string
	value   V
	expires time.Time
}

// call is one load of a key that other callers may be waiting for.
type call[V any] struct {
	done  chan struct{}
	value V
	err   error
	// stale is set when the key was invalidated while the load was running:
	// the loaded value may predate the change and must not be stored.
	stale bool
}

// New builds a cache and starts its cleanup goroutine. Close stops it.
func New[V any](cfg Config) (*Cache[V], error) {
	switch {
	case cfg.Shards < 1:
		return nil, errors.New("cache: shards must be at least 1")
	case cfg.TTL <= 0:
		return nil, errors.New("cache: ttl must be positive")
	case cfg.MaxEntries < cfg.Shards:
		return nil, fmt.Errorf("cache: max entries (%d) must be at least the number of shards (%d)", cfg.MaxEntries, cfg.Shards)
	case cfg.CleanupInterval <= 0:
		return nil, errors.New("cache: cleanup interval must be positive")
	}

	c := &Cache[V]{
		shards:   make([]*shard[V], cfg.Shards),
		seed:     maphash.MakeSeed(),
		ttl:      cfg.TTL,
		now:      cfg.Now,
		observer: cfg.Observer,
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
		interval: cfg.CleanupInterval,
	}
	if c.now == nil {
		c.now = time.Now
	}
	if c.observer == nil {
		c.observer = noopObserver{}
	}
	perShard := (cfg.MaxEntries + cfg.Shards - 1) / cfg.Shards
	for i := range c.shards {
		c.shards[i] = &shard[V]{
			capacity: perShard,
			items:    make(map[string]*list.Element),
			lru:      list.New(),
			inflight: make(map[string]*call[V]),
		}
	}

	go c.janitor()
	return c, nil
}

// Close stops the cleanup goroutine and waits for it. It is safe to call twice.
func (c *Cache[V]) Close() {
	c.stopOnce.Do(func() { close(c.stop) })
	<-c.done
}

func (c *Cache[V]) shardOf(key string) *shard[V] {
	return c.shards[maphash.String(c.seed, key)%uint64(len(c.shards))]
}

// Get returns the stored value if it is there and has not expired. It does not
// load anything.
func (c *Cache[V]) Get(ctx context.Context, key string) (V, bool) {
	s := c.shardOf(key)
	s.mu.Lock()
	v, ok, expired := s.get(key, c.now())
	s.mu.Unlock()

	if expired {
		c.observer.Eviction(ctx, EvictExpired)
	}
	return v, ok
}

// get must be called with the shard lock held.
func (s *shard[V]) get(key string, now time.Time) (value V, ok, expired bool) {
	el, found := s.items[key]
	if !found {
		return value, false, false
	}
	e := el.Value.(*entry[V])
	if !now.Before(e.expires) {
		s.remove(el)
		return value, false, true
	}
	s.lru.MoveToFront(el)
	return e.value, true, false
}

func (s *shard[V]) remove(el *list.Element) {
	delete(s.items, el.Value.(*entry[V]).key)
	s.lru.Remove(el)
}

// put must be called with the shard lock held; it reports whether it evicted.
func (s *shard[V]) put(key string, value V, expires time.Time) (evicted bool) {
	if el, ok := s.items[key]; ok {
		e := el.Value.(*entry[V])
		e.value, e.expires = value, expires
		s.lru.MoveToFront(el)
		return false
	}
	if s.lru.Len() >= s.capacity {
		s.remove(s.lru.Back())
		evicted = true
	}
	s.items[key] = s.lru.PushFront(&entry[V]{key: key, value: value, expires: expires})
	return evicted
}

// Set stores value under key.
func (c *Cache[V]) Set(ctx context.Context, key string, value V) {
	s := c.shardOf(key)
	s.mu.Lock()
	evicted := s.put(key, value, c.now().Add(c.ttl))
	s.mu.Unlock()

	if evicted {
		c.observer.Eviction(ctx, EvictCapacity)
	}
}

// Invalidate removes the key. A load of this key that is running right now is
// cut loose: its result goes to its own callers, but is not stored, and the
// next lookup starts a fresh load instead of joining it. Without that, a load
// that read the old row before a commit could put the old value back right
// after the invalidation, and it would live there until the TTL.
func (c *Cache[V]) Invalidate(ctx context.Context, key string) {
	s := c.shardOf(key)
	s.mu.Lock()
	removed := false
	if el, ok := s.items[key]; ok {
		s.remove(el)
		removed = true
	}
	if cl, ok := s.inflight[key]; ok {
		cl.stale = true
		delete(s.inflight, key)
	}
	s.mu.Unlock()

	if removed {
		c.observer.Eviction(ctx, EvictInvalidated)
	}
}

// GetOrLoad returns the cached value, or calls load to get it. Of any number
// of concurrent misses on one key exactly one calls load (single-flight); the
// others wait for its result and share it, including its error. An error is
// never stored.
//
// The load runs with the values of the context of the caller that started it,
// but without its cancellation: that caller hanging up must not fail the other
// callers waiting for the same result. Every caller still stops waiting when
// its own ctx ends. Bound the load with the timeouts of the source it reads.
func (c *Cache[V]) GetOrLoad(ctx context.Context, key string, load func(ctx context.Context) (V, error)) (V, error) {
	s := c.shardOf(key)

	s.mu.Lock()
	v, ok, expired := s.get(key, c.now())
	if ok {
		s.mu.Unlock()
		c.observer.Request(ctx, ResultHit)
		return v, nil
	}
	if expired {
		defer c.observer.Eviction(ctx, EvictExpired)
	}

	if cl, running := s.inflight[key]; running {
		s.mu.Unlock()
		c.observer.Request(ctx, ResultShared)
		select {
		case <-cl.done:
			return cl.value, cl.err
		case <-ctx.Done():
			var zero V
			return zero, ctx.Err()
		}
	}

	cl := &call[V]{done: make(chan struct{})}
	s.inflight[key] = cl
	s.mu.Unlock()
	c.observer.Request(ctx, ResultMiss)

	return c.lead(ctx, s, key, cl, load)
}

// lead runs the load for the callers of cl and publishes the result.
func (c *Cache[V]) lead(ctx context.Context, s *shard[V], key string, cl *call[V], load func(context.Context) (V, error)) (V, error) {
	finished := false
	defer func() {
		if finished {
			return
		}
		// load panicked: wake the waiters with an error, then let the panic go on.
		cl.err = errors.New("cache: loader panicked")
		c.finish(ctx, s, key, cl)
	}()

	cl.value, cl.err = load(context.WithoutCancel(ctx))
	finished = true
	c.finish(ctx, s, key, cl)
	return cl.value, cl.err
}

func (c *Cache[V]) finish(ctx context.Context, s *shard[V], key string, cl *call[V]) {
	s.mu.Lock()
	evicted := false
	if s.inflight[key] == cl {
		delete(s.inflight, key)
	}
	if cl.err == nil && !cl.stale {
		evicted = s.put(key, cl.value, c.now().Add(c.ttl))
	}
	s.mu.Unlock()
	close(cl.done)

	if evicted {
		c.observer.Eviction(ctx, EvictCapacity)
	}
}

// Len is the number of stored entries, expired ones that the sweep has not
// reached yet included.
func (c *Cache[V]) Len() int {
	n := 0
	for _, s := range c.shards {
		s.mu.Lock()
		n += s.lru.Len()
		s.mu.Unlock()
	}
	return n
}

// janitor is the one goroutine of the cache. It sweeps the shards one by one
// every interval, so expired entries of keys nobody asks for again do not stay
// in memory forever.
func (c *Cache[V]) janitor() {
	defer close(c.done)

	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()
	for {
		select {
		case <-c.stop:
			return
		case <-ticker.C:
			c.Sweep(context.Background())
		}
	}
}

// Sweep removes the expired entries now. The janitor calls it on a timer;
// tests call it directly. Only one shard is locked at a time.
func (c *Cache[V]) Sweep(ctx context.Context) {
	now := c.now()
	for _, s := range c.shards {
		s.mu.Lock()
		removed := 0
		for el := s.lru.Back(); el != nil; {
			prev := el.Prev()
			if !now.Before(el.Value.(*entry[V]).expires) {
				s.remove(el)
				removed++
			}
			el = prev
		}
		s.mu.Unlock()

		for range removed {
			c.observer.Eviction(ctx, EvictExpired)
		}
	}
}
