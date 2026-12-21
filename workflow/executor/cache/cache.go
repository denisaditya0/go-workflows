package cache

import (
	"context"
	"reflect"
	"sync"
	"time"

	"github.com/denisaditya0/go-workflows/v2/engine/core"
	"github.com/denisaditya0/go-workflows/v2/engine/metrics"
	metrickeys "github.com/denisaditya0/go-workflows/v2/engine/metrics/keys"
	"github.com/denisaditya0/go-workflows/v2/workflow/executor"
	"github.com/jellydator/ttlcache/v3"
)

type lruCache struct {
	mc metrics.Client
	c  *ttlcache.Cache[string, *cacheEntry]

	// mu protects entries (the key -> entry map used to coordinate eviction
	// with in-use entries) and serializes changes to the underlying ttlcache.
	mu      sync.Mutex
	entries map[string]*cacheEntry
}

var (
	_ executor.Cache          = (*lruCache)(nil)
	_ executor.AcquiringCache = (*lruCache)(nil)
)

// cacheEntry owns a cached WorkflowExecutor and ref-counts tasks currently
// using it. Eviction marks the entry evicted and defers Close until the last
// in-flight task releases it, so a TTL or capacity sweep cannot kill an
// executor mid-ExecuteTask.
type cacheEntry struct {
	exec executor.WorkflowExecutor

	mu      sync.Mutex
	refs    int
	evicted bool
	closed  bool
}

func newCacheEntry(exec executor.WorkflowExecutor) *cacheEntry {
	return &cacheEntry{exec: exec}
}

// tryAcquire pins the entry unless it has already been evicted.
func (e *cacheEntry) tryAcquire() bool {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.evicted {
		return false
	}

	e.refs++
	return true
}

// acquire pins a freshly created entry that is not yet visible to the cache.
func (e *cacheEntry) acquire() {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.refs++
}

// release unpins the entry, closing the executor if eviction was deferred while
// it was in use.
func (e *cacheEntry) release() {
	e.mu.Lock()
	e.refs--
	closeNow := e.evicted && e.refs <= 0 && !e.closed
	if closeNow {
		e.closed = true
	}
	e.mu.Unlock()

	if closeNow {
		e.exec.Close()
	}
}

// evict marks the entry removed from the cache. It closes the executor
// immediately when no task is using it, otherwise the last release closes it.
func (e *cacheEntry) evict() {
	e.mu.Lock()
	already := e.evicted
	e.evicted = true
	closeNow := !already && e.refs <= 0 && !e.closed
	if closeNow {
		e.closed = true
	}
	e.mu.Unlock()

	if closeNow {
		e.exec.Close()
	}
}

func releaseOnce(entry *cacheEntry) func() {
	var once sync.Once
	return func() {
		once.Do(entry.release)
	}
}

func NewWorkflowExecutorLRUCache(mc metrics.Client, size int, expiration time.Duration) *lruCache {
	c := ttlcache.New(
		ttlcache.WithCapacity[string, *cacheEntry](uint64(size)),
		ttlcache.WithTTL[string, *cacheEntry](expiration),
	)

	lc := &lruCache{
		mc:      mc,
		c:       c,
		entries: make(map[string]*cacheEntry),
	}

	c.OnEviction(func(ctx context.Context, er ttlcache.EvictionReason, i *ttlcache.Item[string, *cacheEntry]) {
		entry := i.Value()
		key := i.Key()

		lc.mu.Lock()
		if lc.entries[key] == entry {
			delete(lc.entries, key)
		}
		entryCount := len(lc.entries)
		lc.mu.Unlock()

		if entry != nil {
			entry.evict()
		}

		lc.mc.Gauge(metrickeys.WorkflowInstanceCacheSize, metrics.Tags{}, int64(entryCount))

		reason := ""
		switch er {
		case ttlcache.EvictionReasonExpired:
			reason = "expired"
		case ttlcache.EvictionReasonCapacityReached:
			reason = "capacity"
		}

		lc.mc.Counter(metrickeys.WorkflowInstanceCacheEviction, metrics.Tags{metrickeys.EvictionReason: reason}, 1)
	})

	return lc
}

// Acquire returns a cached executor pinned against eviction, or creates and
// stores one. The returned release function must be called when the task is
// done using the executor.
func (lc *lruCache) Acquire(
	ctx context.Context,
	instance *core.WorkflowInstance,
	create func() (executor.WorkflowExecutor, error),
) (executor.WorkflowExecutor, func(), error) {
	key := getKey(instance)

	lc.mu.Lock()
	if item := lc.c.Get(key); item != nil {
		entry := item.Value()
		if entry != nil && entry.tryAcquire() {
			lc.mu.Unlock()
			return entry.exec, releaseOnce(entry), nil
		}
	}
	lc.mu.Unlock()

	exec, err := create()
	if err != nil {
		return nil, nil, err
	}

	// Pin the new entry before publishing it so a concurrent eviction cannot
	// close the executor while the task is about to use it.
	entry := newCacheEntry(exec)
	entry.acquire()

	lc.mu.Lock()
	// Another goroutine may have populated the cache while we were creating.
	if item := lc.c.Get(key); item != nil {
		existing := item.Value()
		if existing != nil && existing.tryAcquire() {
			lc.mu.Unlock()

			// Discard the executor we created but did not use. Skip the close
			// when create returned the executor that is already cached: closing
			// it would kill the executor the task is about to use.
			if !sameExecutor(entry.exec, existing.exec) {
				entry.evict()
				entry.release()
			}

			return existing.exec, releaseOnce(existing), nil
		}
	}

	// Drop any stale entry still tracked under this key (e.g. one whose
	// expiration callback has not run yet).
	if old := lc.entries[key]; old != nil && old != entry {
		old.evict()
	}

	lc.entries[key] = entry
	lc.c.Set(key, entry, ttlcache.DefaultTTL)
	size := len(lc.entries)
	lc.mu.Unlock()

	lc.mc.Gauge(metrickeys.WorkflowInstanceCacheSize, metrics.Tags{}, int64(size))

	return entry.exec, releaseOnce(entry), nil
}

// Get returns the cached executor for instance, if any. It does not pin the
// executor: a concurrent TTL or capacity eviction may close it as soon as Get
// returns. Code that is about to call ExecuteTask must use Acquire instead, or
// it can race with Close.
// PinUntil implements executor.Pinner: it extends a cached entry's TTL so the
// executor survives until the next task is due (bounded by the caller's window).
// Capacity eviction still wins, and a missing entry is a no-op.
func (lc *lruCache) PinUntil(ctx context.Context, instance *core.WorkflowInstance, until time.Time) error {
	key := getKey(instance)
	ttl := time.Until(until)
	if ttl <= 0 {
		return nil
	}

	lc.mu.Lock()
	defer lc.mu.Unlock()

	item := lc.c.Get(key)
	if item == nil {
		return nil
	}

	entry := item.Value()
	if entry == nil {
		return nil
	}

	// Re-set with the explicit TTL. Set updates the existing item in place, so no
	// eviction callback fires and the executor stays alive.
	lc.c.Set(key, entry, ttl)

	return nil
}

func (lc *lruCache) Get(ctx context.Context, instance *core.WorkflowInstance) (executor.WorkflowExecutor, bool, error) {
	item := lc.c.Get(getKey(instance))
	if item != nil {
		if entry := item.Value(); entry != nil {
			return entry.exec, true, nil
		}
	}

	return nil, false, nil
}

func (lc *lruCache) Store(ctx context.Context, instance *core.WorkflowInstance, exec executor.WorkflowExecutor) error {
	key := getKey(instance)

	lc.mu.Lock()
	if existing := lc.entries[key]; existing != nil && sameExecutor(existing.exec, exec) {
		// Refresh the TTL without replacing the entry (replacing would evict
		// and close the executor).
		lc.c.Set(key, existing, ttlcache.DefaultTTL)
		size := len(lc.entries)
		lc.mu.Unlock()

		lc.mc.Gauge(metrickeys.WorkflowInstanceCacheSize, metrics.Tags{}, int64(size))

		return nil
	}

	entry := newCacheEntry(exec)
	old := lc.entries[key]
	lc.entries[key] = entry
	lc.c.Set(key, entry, ttlcache.DefaultTTL)
	size := len(lc.entries)
	lc.mu.Unlock()

	if old != nil {
		old.evict()
	}

	lc.mc.Gauge(metrickeys.WorkflowInstanceCacheSize, metrics.Tags{}, int64(size))

	return nil
}

func (lc *lruCache) Evict(ctx context.Context, instance *core.WorkflowInstance) error {
	key := getKey(instance)

	lc.mu.Lock()
	entry := lc.entries[key]
	if entry != nil {
		delete(lc.entries, key)
	}
	lc.c.Delete(key)
	size := len(lc.entries)
	lc.mu.Unlock()

	if entry != nil {
		entry.evict()
	}

	lc.mc.Gauge(metrickeys.WorkflowInstanceCacheSize, metrics.Tags{}, int64(size))

	return nil
}

func (lc *lruCache) StartEviction(ctx context.Context) {
	go lc.c.Start()

	<-ctx.Done()

	lc.c.Stop()
}

// sameExecutor reports whether a and b refer to the same executor value. It
// avoids a panic when the dynamic executor type is not comparable.
func sameExecutor(a, b executor.WorkflowExecutor) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}

	va, vb := reflect.ValueOf(a), reflect.ValueOf(b)
	if va.Type() != vb.Type() {
		return false
	}
	if va.Type().Comparable() {
		return a == b
	}

	return false
}
