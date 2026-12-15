package rpc

import (
	"time"
)

const (
	defaultCallRequestLimit  = 10
	defaultCallRequestWindow = time.Minute
	maxCallRateEntries       = 8192
)

type callRateWindow struct {
	start time.Time
	count int
}

func (d *Dispatcher) SetCallRequestLimit(limit int, window time.Duration) {
	d.callRateMu.Lock()
	if limit > 0 {
		d.callRequestLimit = limit
	}
	if window > 0 {
		d.callRequestWindow = window
	}
	d.callRate = make(map[int64]callRateWindow)
	d.callRateLastSweep = time.Time{}
	d.callRateMu.Unlock()
}

func (d *Dispatcher) allowCallRequest(userID int64) (bool, int) {
	if userID == 0 {
		return true, 0
	}
	now := time.Now()
	if d.callNow != nil {
		now = d.callNow()
	}
	d.callRateMu.Lock()
	defer d.callRateMu.Unlock()
	if d.callRate == nil {
		d.callRate = make(map[int64]callRateWindow)
	}
	limit := d.callRequestLimit
	if limit <= 0 {
		return true, 0
	}
	window := d.callRequestWindow
	if window <= 0 {
		window = defaultCallRequestWindow
	}
	entry, ok := d.callRate[userID]
	if !ok && len(d.callRate) >= maxCallRateEntries {
		if now.Sub(d.callRateLastSweep) >= window {
			for id, existing := range d.callRate {
				if now.Sub(existing.start) >= window {
					delete(d.callRate, id)
				}
			}
			d.callRateLastSweep = now
		}
		if len(d.callRate) >= maxCallRateEntries {
			for id := range d.callRate {
				delete(d.callRate, id)
				break
			}
		}
	}
	if !ok || now.Sub(entry.start) >= window {
		d.callRate[userID] = callRateWindow{start: now, count: 1}
		return true, 0
	}
	if entry.count >= limit {
		remaining := window - now.Sub(entry.start)
		retry := int((remaining + time.Second - 1) / time.Second)
		if retry < 1 {
			retry = 1
		}
		return false, retry
	}
	entry.count++
	d.callRate[userID] = entry
	return true, 0
}
