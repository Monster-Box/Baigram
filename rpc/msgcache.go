package rpc

import (
	"context"
	"strconv"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/Monster-Box/Baigram/database"
)

const (
	hotHistoryTTL   = 60 * time.Second
	hotHistoryLimit = 50
	hotCacheEntries = 8192
)

type convKey struct {
	user    int64
	peer    int64
	authKey string
}

type historyEntry struct {
	msgs    []database.Message
	expires time.Time
}

type historyCache struct {
	mu    sync.Mutex
	items map[convKey]historyEntry
	sf    singleflight.Group
}

func newHistoryCache() *historyCache {
	return &historyCache{items: make(map[convKey]historyEntry)}
}

func (c *historyCache) get(ctx context.Context, st *database.Store, userID, peerID int64) ([]database.Message, error) {
	authKey := database.MessageAuthKey(ctx)
	key := convKey{user: userID, peer: peerID, authKey: authKey}
	c.mu.Lock()
	if e, ok := c.items[key]; ok && time.Now().Before(e.expires) {
		msgs := e.msgs
		c.mu.Unlock()
		return msgs, nil
	}
	c.mu.Unlock()

	v, err, _ := c.sf.Do(strconv.FormatInt(userID, 10)+":"+strconv.FormatInt(peerID, 10)+":"+authKey, func() (any, error) {
		c.mu.Lock()
		if e, ok := c.items[key]; ok && time.Now().Before(e.expires) {
			c.mu.Unlock()
			return e, nil
		}
		c.mu.Unlock()
		msgs, err := st.GetHistoryPage(ctx, userID, peerID, 0, 0, 0, hotHistoryLimit)
		if err != nil {
			return nil, err
		}
		e := historyEntry{msgs: msgs, expires: time.Now().Add(hotHistoryTTL)}
		c.mu.Lock()
		if len(c.items) >= hotCacheEntries {
			c.pruneLocked()
		}
		c.items[key] = e
		c.mu.Unlock()
		return e, nil
	})
	if err != nil {
		return nil, err
	}
	return v.(historyEntry).msgs, nil
}

func (c *historyCache) invalidate(userID, peerID int64) {
	c.mu.Lock()
	for k := range c.items {
		if k.user == userID && k.peer == peerID {
			delete(c.items, k)
		}
	}
	c.mu.Unlock()
}

func (c *historyCache) pruneLocked() {
	now := time.Now()
	for k, e := range c.items {
		if now.After(e.expires) {
			delete(c.items, k)
		}
	}
	for k := range c.items {
		if len(c.items) < hotCacheEntries {
			break
		}
		delete(c.items, k)
	}
}

type dialogsEntry struct {
	tops    []database.Message
	expires time.Time
}

type dialogsCache struct {
	mu    sync.Mutex
	items map[int64]dialogsEntry
}

func newDialogsCache() *dialogsCache {
	return &dialogsCache{items: make(map[int64]dialogsEntry)}
}

func (c *dialogsCache) invalidate(userID int64) {
	c.mu.Lock()
	delete(c.items, userID)
	c.mu.Unlock()
}
