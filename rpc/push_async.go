package rpc

import (
	"sync/atomic"
	"time"
)

const (
	pushLaneCount = 32
	pushLaneDepth = 8192
)

// pushAsyncEnabled stays false: async lanes build a multi-second backlog under burst; inline keeps latency bounded.
const pushAsyncEnabled = false

func (d *Dispatcher) initPushLanes() {
	if !pushAsyncEnabled {
		return
	}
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
}

var (
	pushJobs   atomic.Int64
	pushInline atomic.Int64
)

func (d *Dispatcher) asyncPush(uid int64, fn func()) {
	if fn == nil {
		return
	}
	if len(d.pushLanes) == 0 {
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
