package rpc

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/gotd/td/tg"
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

const (
	dialogSnapshotTTL     = 30 * time.Second
	dialogSnapshotMaxSize = 20000
)

type dialogSnapshotKey struct {
	userID        int64
	folderID      int
	limit         int
	excludePinned bool
	authKey       string
}

type dialogSnapshot struct {
	dialogs  []tg.DialogClass
	messages []tg.MessageClass
	chats    []tg.ChatClass
	users    []tg.UserClass
	hash     int64
	total    int
	expires  time.Time
}

type dialogsCache struct {
	mu        sync.Mutex
	snapshots map[dialogSnapshotKey]dialogSnapshot
}

func newDialogsCache() *dialogsCache {
	return &dialogsCache{snapshots: make(map[dialogSnapshotKey]dialogSnapshot)}
}

func (c *dialogsCache) invalidate(userID int64) {
	c.mu.Lock()
	for k := range c.snapshots {
		if k.userID == userID {
			delete(c.snapshots, k)
		}
	}
	c.mu.Unlock()
}

// invalidateAll drops every snapshot; used when a change can affect other
// users' view of this peer (privacy rules, profile data).
func (c *dialogsCache) invalidateAll() {
	c.mu.Lock()
	clear(c.snapshots)
	c.mu.Unlock()
}

// getSnapshot returns a cached first-page dialog list for the user. The cache
// is invalidated on every local dialog-affecting mutation and expires after a
// short TTL to bound cross-user profile changes.
func (c *dialogsCache) getSnapshot(userID int64, folderID, limit int, excludePinned bool, authKey string) (dialogSnapshot, bool) {
	key := dialogSnapshotKey{userID: userID, folderID: folderID, limit: limit, excludePinned: excludePinned, authKey: authKey}
	c.mu.Lock()
	snap, ok := c.snapshots[key]
	if ok && time.Now().Before(snap.expires) {
		c.mu.Unlock()
		return snap, true
	}
	if ok {
		delete(c.snapshots, key)
	}
	c.mu.Unlock()
	return dialogSnapshot{}, false
}

func (c *dialogsCache) putSnapshot(userID int64, folderID, limit int, excludePinned bool, authKey string, snap dialogSnapshot) {
	snap.expires = time.Now().Add(dialogSnapshotTTL)
	c.mu.Lock()
	if len(c.snapshots) >= dialogSnapshotMaxSize {
		now := time.Now()
		for k, v := range c.snapshots {
			if now.After(v.expires) {
				delete(c.snapshots, k)
			}
		}
		for k := range c.snapshots {
			if len(c.snapshots) < dialogSnapshotMaxSize {
				break
			}
			delete(c.snapshots, k)
		}
	}
	c.snapshots[dialogSnapshotKey{userID: userID, folderID: folderID, limit: limit, excludePinned: excludePinned, authKey: authKey}] = snap
	c.mu.Unlock()
}
