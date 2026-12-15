package rpc

import (
	"context"
	"time"
)

func (d *Dispatcher) RunPhoneExpiry(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			d.PhoneExpiryOnce(ctx)
		}
	}
}

func (d *Dispatcher) PhoneExpiryOnce(ctx context.Context) {
	if d.calls == nil {
		return
	}
	now := time.Now()
	if d.callNow != nil {
		now = d.callNow()
	}
	expired := d.calls.ExpireCalls(ctx, now)
	if len(expired) == 0 {
		return
	}
	st := d.store
	for _, call := range expired {
		d.pushPhoneCallDiscardedBoth(ctx, st, call)
		d.sendPhoneCallServiceMessage(ctx, st, call)
		d.log.Info("phone call expired", "call_id", call.ID, "reason", string(call.DiscardReason))
	}
}
