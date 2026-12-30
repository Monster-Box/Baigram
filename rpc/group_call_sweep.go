package rpc

import (
	"context"
	"errors"
	"time"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/sfu"
)

const (
	defaultGroupCallSweepInterval = 10 * time.Second
	defaultGroupCallCheckTTL      = 45 * time.Second
)

// RunGroupCallSweeper periodically removes group call participants whose keepalive expired.
func (d *Dispatcher) RunGroupCallSweeper(ctx context.Context, interval, checkTTL time.Duration) {
	if interval <= 0 {
		interval = defaultGroupCallSweepInterval
	}
	if checkTTL <= 0 {
		checkTTL = defaultGroupCallCheckTTL
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			d.SweepGroupCallsOnce(ctx, checkTTL)
		}
	}
}

// SweepGroupCallsOnce performs one sweep pass.
func (d *Dispatcher) SweepGroupCallsOnce(ctx context.Context, checkTTL time.Duration) {
	if d.store == nil {
		return
	}
	if checkTTL <= 0 {
		checkTTL = defaultGroupCallCheckTTL
	}
	now := d.groupCallClockNow()
	cutoff := now - int(checkTTL/time.Second)
	muts, err := d.store.SweepStaleGroupCallParticipants(ctx, cutoff, now, 100)
	if err != nil {
		d.log.Warn("sweep group call participants", "err", err)
		return
	}
	for _, mut := range muts {
		_ = d.sfuService().Leave(ctx, mut.Call.ID, mut.Participant.UserID, sfu.EndpointMain)
		if mut.Call.Conference() {
			if !mut.Call.Active() {
				_ = d.sfuService().CloseRoom(ctx, mut.Call.ID)
			}
			d.groupCallMutationFanout(ctx, d.store, nil, nil, mut)
			d.log.Info("conference call participant swept", "call_id", mut.Call.ID, "user_id", mut.Participant.UserID)
			continue
		}
		group, members, err := d.store.GetBasicGroup(ctx, mut.Call.CreatorUserID, mut.Call.ChatID)
		if err != nil {
			if errors.Is(err, database.ErrBasicGroupNotFound) || errors.Is(err, database.ErrBasicGroupNotMember) {
				continue
			}
			d.log.Warn("sweep group call group lookup", "call_id", mut.Call.ID, "err", err)
			continue
		}
		d.groupCallMutationFanout(ctx, d.store, group, members, mut)
		d.log.Info("group call participant swept", "call_id", mut.Call.ID, "user_id", mut.Participant.UserID)
	}
}
