package rpc

import (
	"context"
	"strconv"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/Monster-Box/Baigram/database"
)

const mediaCacheTTL = 5 * time.Minute

type photoCache struct {
	mu    sync.Mutex
	items map[int64]photoCacheEntry
	epoch uint64
	sf    singleflight.Group
}

type photoCacheEntry struct {
	photo   *database.Photo
	expires time.Time
}

func newPhotoCache() *photoCache {
	return &photoCache{items: make(map[int64]photoCacheEntry)}
}

func (c *photoCache) get(ctx context.Context, st *database.Store, id int64) (*database.Photo, error) {
	c.mu.Lock()
	if e, ok := c.items[id]; ok && time.Now().Before(e.expires) {
		p := e.photo
		c.mu.Unlock()
		return p, nil
	}
	c.mu.Unlock()
	v, err, _ := c.sf.Do(strconv.FormatInt(id, 10), func() (any, error) {
		c.mu.Lock()
		if e, ok := c.items[id]; ok && time.Now().Before(e.expires) {
			p := e.photo
			c.mu.Unlock()
			return p, nil
		}
		epoch := c.epoch
		c.mu.Unlock()
		p, err := st.GetLivePhoto(ctx, id)
		if err != nil {
			return nil, err
		}
		c.mu.Lock()
		if epoch == c.epoch {
			if len(c.items) >= 4096 {
				c.pruneLocked()
			}
			c.items[id] = photoCacheEntry{photo: p, expires: time.Now().Add(mediaCacheTTL)}
		}
		c.mu.Unlock()
		return p, nil
	})
	if err != nil {
		return nil, err
	}
	return v.(*database.Photo), nil
}

func (c *photoCache) invalidate(id int64) {
	c.mu.Lock()
	c.epoch++
	delete(c.items, id)
	c.mu.Unlock()
}

func (c *photoCache) pruneLocked() {
	now := time.Now()
	for id, e := range c.items {
		if now.After(e.expires) {
			delete(c.items, id)
		}
	}
	for id := range c.items {
		if len(c.items) < 4096 {
			break
		}
		delete(c.items, id)
	}
}

type userPhotoCache struct {
	mu    sync.Mutex
	items map[int64]userPhotoEntry
	epoch uint64
}

type userPhotoEntry struct {
	photoID int64
	expires time.Time
}

func newUserPhotoCache() *userPhotoCache {
	return &userPhotoCache{items: make(map[int64]userPhotoEntry)}
}

func (c *userPhotoCache) invalidate(id int64) {
	c.mu.Lock()
	c.epoch++
	delete(c.items, id)
	c.mu.Unlock()
}

// documentCache caches immutable document metadata so each upload.getFile chunk
// does not hit the documents table. Bounded by entry count with TTL; mutations
// (discard) invalidate explicitly.
type documentCache struct {
	mu    sync.Mutex
	items map[int64]documentCacheEntry
	epoch uint64
	sf    singleflight.Group
}

type documentCacheEntry struct {
	doc     *database.Document
	expires time.Time
}

const (
	documentCacheTTL   = 5 * time.Minute
	documentCacheLimit = 8192
)

func newDocumentCache() *documentCache {
	return &documentCache{items: make(map[int64]documentCacheEntry)}
}

func (c *documentCache) get(ctx context.Context, st *database.Store, id int64) (*database.Document, error) {
	c.mu.Lock()
	if e, ok := c.items[id]; ok && time.Now().Before(e.expires) {
		doc := e.doc
		c.mu.Unlock()
		return doc, nil
	}
	c.mu.Unlock()
	v, err, _ := c.sf.Do(strconv.FormatInt(id, 10), func() (any, error) {
		c.mu.Lock()
		if e, ok := c.items[id]; ok && time.Now().Before(e.expires) {
			doc := e.doc
			c.mu.Unlock()
			return doc, nil
		}
		epoch := c.epoch
		c.mu.Unlock()
		doc, err := st.GetDocument(ctx, id)
		if err != nil {
			return nil, err
		}
		c.mu.Lock()
		if epoch == c.epoch {
			if len(c.items) >= documentCacheLimit {
				now := time.Now()
				for k, e := range c.items {
					if now.After(e.expires) {
						delete(c.items, k)
					}
				}
				for k := range c.items {
					if len(c.items) < documentCacheLimit {
						break
					}
					delete(c.items, k)
				}
			}
			c.items[id] = documentCacheEntry{doc: doc, expires: time.Now().Add(documentCacheTTL)}
		}
		c.mu.Unlock()
		return doc, nil
	})
	if err != nil {
		return nil, err
	}
	return v.(*database.Document), nil
}

func (c *documentCache) invalidate(id int64) {
	c.mu.Lock()
	c.epoch++
	delete(c.items, id)
	c.mu.Unlock()
}

// blobCache caches file_blobs location_key -> object_key metadata, merging
// concurrent first accesses via singleflight (one DB read per location_key).
type blobCache struct {
	mu    sync.Mutex
	items map[string]blobCacheEntry
	epoch uint64
	sf    singleflight.Group
}

type blobCacheEntry struct {
	blob    *database.FileBlob
	expires time.Time
}

const (
	blobCacheTTL   = 5 * time.Minute
	blobCacheLimit = 16384
)

func newBlobCache() *blobCache {
	return &blobCache{items: make(map[string]blobCacheEntry)}
}

func (c *blobCache) get(ctx context.Context, st *database.Store, locationKey string) (*database.FileBlob, error) {
	c.mu.Lock()
	if e, ok := c.items[locationKey]; ok && time.Now().Before(e.expires) {
		blob := e.blob
		c.mu.Unlock()
		return blob, nil
	}
	c.mu.Unlock()
	v, err, _ := c.sf.Do(locationKey, func() (any, error) {
		c.mu.Lock()
		if e, ok := c.items[locationKey]; ok && time.Now().Before(e.expires) {
			blob := e.blob
			c.mu.Unlock()
			return blob, nil
		}
		epoch := c.epoch
		c.mu.Unlock()
		blob, err := st.GetFileBlob(ctx, locationKey)
		if err != nil {
			return nil, err
		}
		c.mu.Lock()
		if epoch == c.epoch {
			if len(c.items) >= blobCacheLimit {
				now := time.Now()
				for k, e := range c.items {
					if now.After(e.expires) {
						delete(c.items, k)
					}
				}
				for k := range c.items {
					if len(c.items) < blobCacheLimit {
						break
					}
					delete(c.items, k)
				}
			}
			c.items[locationKey] = blobCacheEntry{blob: blob, expires: time.Now().Add(blobCacheTTL)}
		}
		c.mu.Unlock()
		return blob, nil
	})
	if err != nil {
		return nil, err
	}
	return v.(*database.FileBlob), nil
}

func (c *blobCache) invalidate(locationKey string) {
	c.mu.Lock()
	c.epoch++
	delete(c.items, locationKey)
	c.mu.Unlock()
}
