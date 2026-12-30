package rpc

import (
	"sync/atomic"
	"time"

	"github.com/gotd/td/bin"
)

const (
	pushLaneCount = 32
	pushLaneDepth = 8192
)

// push lanes serialize updates per user (uid % 32) on bounded worker queues so
// heavy fanout (group sends, large updates) runs off the RPC handler goroutine.
// Lanes are opt-in via SetAsyncPush so unit tests stay deterministic inline.
func (d *Dispatcher) initPushLanes() {
	if !d.pushAsync.Load() {
		return
	}
	d.pushLaneOnce.Do(func() {
		d.pushLanes = make([]chan func(), pushLaneCount)
		for i := range d.pushLanes {
			ch := make(chan func(), pushLaneDepth)
			d.pushLanes[i] = ch
			go func() {
				for job := range ch {
					job()
					pushJobs.Add(1)
				}
			}()
		}
		go func() {
			ticker := time.NewTicker(5 * time.Second)
			defer ticker.Stop()
			for range ticker.C {
				depths := make([]int, len(d.pushLanes))
				for i, ch := range d.pushLanes {
					depths[i] = len(ch)
				}
				d.log.Info("rpc: push lanes", "depths", depths, "jobs", pushJobs.Load(), "inline", pushInline.Load())
			}
		}()
	})
}

// SetAsyncPush enables bounded per-user async push lanes. Call before serving.
func (d *Dispatcher) SetAsyncPush(enabled bool) {
	d.pushAsync.Store(enabled)
	if enabled {
		d.initPushLanes()
	}
}

func (d *Dispatcher) asyncPushEnabled() bool { return d.pushAsync.Load() && len(d.pushLanes) > 0 }

var (
	pushJobs   atomic.Int64
	pushInline atomic.Int64
)

func (d *Dispatcher) asyncPush(uid int64, fn func()) {
	if fn == nil {
		return
	}
	if !d.asyncPushEnabled() {
		fn()
		return
	}
	ch := d.pushLanes[uint64(uid)&uint64(pushLaneCount-1)]
	select {
	case ch <- fn:
	default:
		pushInline.Add(1)
		fn()
	}
}

// pushToUserAsync routes a push through the per-user async lane when enabled;
// the fallback (tests, disabled lanes) stays synchronous.
func (d *Dispatcher) pushToUserAsync(userID int64, obj bin.Object) {
	if d.push == nil || obj == nil {
		return
	}
	if !d.asyncPushEnabled() {
		d.push(userID, obj)
		return
	}
	d.asyncPush(userID, func() { d.push(userID, obj) })
}
