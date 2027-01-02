package media

import (
	"bytes"
	"container/list"
	"io"
	"strconv"
	"sync"
	"sync/atomic"

	"golang.org/x/sync/singleflight"
)

type Cache struct {
	inner    Storage
	maxBytes int64
	maxEntry int

	mu         sync.Mutex
	totalBytes int64
	epoch      uint64
	lru        *list.List
	items      map[cacheKey]*list.Element
	byKey      map[string]map[cacheKey]struct{}

	hits   atomic.Int64
	misses atomic.Int64
	sf     singleflight.Group
}

type cacheKey struct {
	key    string
	offset int64
	limit  int
}

type cacheEntry struct {
	key   cacheKey
	keyID string
	data  []byte
}

func NewCache(inner Storage, maxBytes int64, maxEntry int) *Cache {
	if inner == nil || maxBytes <= 0 {
		return nil
	}
	if maxEntry <= 0 {
		maxEntry = 2 << 20
	}
	return &Cache{
		inner:    inner,
		maxBytes: maxBytes,
		maxEntry: maxEntry,
		lru:      list.New(),
		items:    make(map[cacheKey]*list.Element),
		byKey:    make(map[string]map[cacheKey]struct{}),
	}
}

func (c *Cache) Close() error {
	c.mu.Lock()
	c.totalBytes = 0
	c.epoch++
	c.lru.Init()
	clear(c.items)
	clear(c.byKey)
	c.mu.Unlock()
	if closer, ok := c.inner.(interface{ Close() error }); ok {
		return closer.Close()
	}
	return nil
}

func (c *Cache) Read(key string, offset int64, limit int) ([]byte, bool) {
	ck := cacheKey{key: key, offset: offset, limit: limit}

	c.mu.Lock()
	if el, ok := c.items[ck]; ok {
		entry := el.Value.(*cacheEntry)
		c.lru.MoveToFront(el)
		data := entry.data
		c.mu.Unlock()
		c.hits.Add(1)
		return data, true
	}
	epoch := c.epoch
	c.mu.Unlock()

	c.misses.Add(1)
	sfKey := key + ":" + strconv.FormatInt(offset, 10) + ":" + strconv.Itoa(limit)
	v, err, _ := c.sf.Do(sfKey, func() (any, error) {
		c.mu.Lock()
		if el, ok := c.items[ck]; ok {
			entry := el.Value.(*cacheEntry)
			c.lru.MoveToFront(el)
			data := entry.data
			c.mu.Unlock()
			return data, nil
		}
		c.mu.Unlock()
		data, found := c.inner.Read(key, offset, limit)
		if !found {
			return nil, nil
		}
		if limit > 0 && len(data) <= c.maxEntry && int64(len(data)) <= c.maxBytes {
			c.mu.Lock()
			if epoch == c.epoch {
				c.insertLocked(ck, key, data)
			}
			c.mu.Unlock()
		}
		return data, nil
	})
	if err != nil || v == nil {
		return nil, false
	}
	return v.([]byte), true
}

func (c *Cache) Size(key string) (int64, bool) {
	return c.inner.Size(key)
}

func (c *Cache) Write(key string, data []byte) error {
	return c.WriteReader(key, bytes.NewReader(data), int64(len(data)))
}

func (c *Cache) WriteReader(key string, r io.Reader, size int64) error {
	c.invalidate(key)
	err := c.inner.WriteReader(key, r, size)
	c.invalidate(key)
	return err
}

func (c *Cache) Delete(key string) error {
	c.invalidate(key)
	err := c.inner.Delete(key)
	c.invalidate(key)
	return err
}

func (c *Cache) invalidate(key string) {
	c.mu.Lock()
	c.invalidateLocked(key)
	c.mu.Unlock()
}

func (c *Cache) invalidateLocked(key string) {
	for ck := range c.byKey[key] {
		if el, ok := c.items[ck]; ok {
			c.removeElementLocked(el)
		}
	}
	delete(c.byKey, key)
	c.epoch++
}

func (c *Cache) insertLocked(ck cacheKey, key string, data []byte) {
	if el, ok := c.items[ck]; ok {
		entry := el.Value.(*cacheEntry)
		c.totalBytes += int64(len(data)) - int64(len(entry.data))
		entry.data = data
		c.lru.MoveToFront(el)
	} else {
		entry := &cacheEntry{key: ck, keyID: key, data: data}
		el := c.lru.PushFront(entry)
		c.items[ck] = el
		set := c.byKey[key]
		if set == nil {
			set = make(map[cacheKey]struct{}, 1)
			c.byKey[key] = set
		}
		set[ck] = struct{}{}
		c.totalBytes += int64(len(data))
	}
	for c.totalBytes > c.maxBytes {
		back := c.lru.Back()
		if back == nil {
			break
		}
		c.removeElementLocked(back)
	}
}

func (c *Cache) removeElementLocked(el *list.Element) {
	entry := el.Value.(*cacheEntry)
	c.lru.Remove(el)
	delete(c.items, entry.key)
	if set := c.byKey[entry.keyID]; set != nil {
		delete(set, entry.key)
		if len(set) == 0 {
			delete(c.byKey, entry.keyID)
		}
	}
	c.totalBytes -= int64(len(entry.data))
}
