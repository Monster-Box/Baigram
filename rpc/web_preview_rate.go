package rpc

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/Monster-Box/Baigram/database"
)

const (
	webPreviewUserRateMax    = 30
	webPreviewUserRateWindow = time.Minute
	webPreviewRateMaxEntries = 8192
)

type webPreviewRateEntry struct {
	start time.Time
	count int
}

// webPreviewRateLimiter is a bounded fallback for isolated stores that do not
// have Redis configured (for example, unit-test stores). Production uses the
// Redis-backed shared sliding window in allowWebPreviewRequest.
type webPreviewRateLimiter struct {
	mu      sync.Mutex
	entries map[int64]webPreviewRateEntry
	lastGC  time.Time
}

func (l *webPreviewRateLimiter) take(userID int64, now time.Time) (bool, int) {
	if userID == 0 {
		return false, int(webPreviewUserRateWindow / time.Second)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.entries == nil {
		l.entries = make(map[int64]webPreviewRateEntry)
	}
	entry, ok := l.entries[userID]
	if !ok && len(l.entries) >= webPreviewRateMaxEntries || now.Sub(l.lastGC) >= webPreviewUserRateWindow {
		for id, existing := range l.entries {
			if now.Sub(existing.start) >= webPreviewUserRateWindow {
				delete(l.entries, id)
			}
		}
		l.lastGC = now
		entry, ok = l.entries[userID]
	}
	if !ok && len(l.entries) >= webPreviewRateMaxEntries {
		return false, int(webPreviewUserRateWindow / time.Second)
	}
	if !ok || now.Sub(entry.start) >= webPreviewUserRateWindow {
		l.entries[userID] = webPreviewRateEntry{start: now, count: 1}
		return true, 0
	}
	if entry.count >= webPreviewUserRateMax {
		remaining := webPreviewUserRateWindow - now.Sub(entry.start)
		retry := int((remaining + time.Second - 1) / time.Second)
		if retry < 1 {
			retry = 1
		}
		return false, retry
	}
	entry.count++
	l.entries[userID] = entry
	return true, 0
}

func (d *Dispatcher) allowWebPreviewRequest(ctx context.Context, st *database.Store, userID int64) error {
	if st != nil && st.Redis != nil {
		return d.allowUserRate(ctx, st, "webpreview", userID, webPreviewUserRateMax)
	}
	ok, retry := d.webPreviewRate.take(userID, time.Now())
	if ok {
		return nil
	}
	return authErr(420, "FLOOD_WAIT_"+strconv.Itoa(retry))
}
