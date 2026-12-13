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
	sf    singleflight.Group
}

type userPhotoEntry struct {
	photoID int64
	expires time.Time
}

func newUserPhotoCache() *userPhotoCache {
	return &userPhotoCache{items: make(map[int64]userPhotoEntry)}
}

func (c *userPhotoCache) get(ctx context.Context, st *database.Store, id int64) (int64, error) {
	c.mu.Lock()
	if e, ok := c.items[id]; ok && time.Now().Before(e.expires) {
		photoID := e.photoID
		c.mu.Unlock()
		return photoID, nil
	}
	c.mu.Unlock()
	v, err, _ := c.sf.Do(strconv.FormatInt(id, 10), func() (any, error) {
		c.mu.Lock()
		if e, ok := c.items[id]; ok && time.Now().Before(e.expires) {
			photoID := e.photoID
			c.mu.Unlock()
			return photoID, nil
		}
		epoch := c.epoch
		c.mu.Unlock()
		photoID, err := st.GetUserPhotoID(ctx, id)
		if err != nil {
			return nil, err
		}
		c.mu.Lock()
		if epoch == c.epoch {
			if len(c.items) >= 4096 {
				c.pruneLocked()
			}
			c.items[id] = userPhotoEntry{photoID: photoID, expires: time.Now().Add(mediaCacheTTL)}
		}
		c.mu.Unlock()
		return photoID, nil
	})
	if err != nil {
		return 0, err
	}
	return v.(int64), nil
}

func (c *userPhotoCache) invalidate(id int64) {
	c.mu.Lock()
	c.epoch++
	delete(c.items, id)
	c.mu.Unlock()
}

func (c *userPhotoCache) pruneLocked() {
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
