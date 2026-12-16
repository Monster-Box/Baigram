package rpc

import (
	"context"
	"time"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

const (
	scheduledDispatchBatch   = 100
	scheduledDispatchLease   = 60
	scheduledDispatchTick    = time.Second
	scheduledDispatchMaxIdle = 5 * time.Second
)

func (d *Dispatcher) RunScheduled(ctx context.Context) {
	if d.store == nil {
		return
	}
	delay := scheduledDispatchTick
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		if d.dispatchScheduledOnce(ctx) {
			delay = scheduledDispatchTick
			timer.Reset(0)
			continue
		}
		timer.Reset(delay)
		if delay < scheduledDispatchMaxIdle {
			delay *= 2
			if delay > scheduledDispatchMaxIdle {
				delay = scheduledDispatchMaxIdle
			}
		}
	}
}

func (d *Dispatcher) dispatchScheduledOnce(ctx context.Context) bool {
	st := d.store
	if st == nil {
		return false
	}
	now := int(time.Now().Unix())
	active := false
	due, err := st.ClaimDueScheduledMessages(ctx, now, scheduledDispatchBatch, scheduledDispatchLease)
	if err != nil {
		d.log.Warn("scheduled: claim due", "err", err)
	} else {
		for _, item := range due {
			d.deliverScheduled(ctx, st, item, now)
			active = true
		}
	}
	d.onlineSweepMu.Lock()
	cursor := d.onlineSweepCursor
	d.onlineSweepMu.Unlock()
	peers, err := st.ScheduledOnlinePeerIDs(ctx, cursor, scheduledDispatchBatch)
	if err != nil {
		d.log.Warn("scheduled: online peers", "err", err)
		return active
	}
	next := int64(0)
	if len(peers) == scheduledDispatchBatch {
		next = peers[len(peers)-1]
	}
	d.onlineSweepMu.Lock()
	d.onlineSweepCursor = next
	d.onlineSweepMu.Unlock()
	for _, peerID := range peers {
		if d.liveConn == nil || !d.liveConn(peerID) {
			continue
		}
		items, err := st.ClaimOnlineScheduledMessages(ctx, peerID, now, scheduledDispatchBatch, scheduledDispatchLease)
		if err != nil {
			d.log.Warn("scheduled: claim online", "peer", peerID, "err", err)
			continue
		}
		for _, item := range items {
			d.deliverScheduled(ctx, st, item, now)
			active = true
		}
	}
	return active
}

func (d *Dispatcher) dispatchOnlineScheduledFor(peerID int64) {
	st := d.store
	if st == nil || peerID == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	now := int(time.Now().Unix())
	items, err := st.ClaimOnlineScheduledMessages(ctx, peerID, now, scheduledDispatchBatch, scheduledDispatchLease)
	if err != nil {
		d.log.Warn("scheduled: claim online trigger", "peer", peerID, "err", err)
		return
	}
	for _, item := range items {
		d.deliverScheduled(ctx, st, item, now)
	}
}

func (d *Dispatcher) deliverScheduled(ctx context.Context, st *database.Store, item database.ScheduledMessage, now int) {
	peer, err := st.GetUserByID(ctx, item.PeerID)
	if err != nil || peer == nil {
		_ = st.ReleaseScheduledMessage(ctx, item.OwnerID, item.ID, "peer unavailable", now)
		return
	}
	reply := item.Reply
	if !d.replyStillAllowed(ctx, st, item.OwnerID, reply) {
		reply = database.ReplyInfo{}
	}
	if err := d.recheckScheduledForward(ctx, st, item.OwnerID, &item); err != nil {
		if voicePrivacyForbidden(err) {
			if _, derr := st.DeleteScheduledMessages(ctx, item.OwnerID, item.PeerID, []int{item.ID}, now); derr == nil {
				del := deleteScheduledUpdate(&tg.PeerUser{UserID: item.PeerID}, []int{item.ID}, nil, now)
				d.pushToUser(item.OwnerID, del)
			} else {
				_ = st.ReleaseScheduledMessage(ctx, item.OwnerID, item.ID, derr.Error(), now)
			}
			d.log.Info("scheduled: dropped voice message forbidden by privacy", "owner", item.OwnerID, "id", item.ID)
			return
		}
		_ = st.ReleaseScheduledMessage(ctx, item.OwnerID, item.ID, err.Error(), now)
		d.log.Warn("scheduled: recheck forward", "owner", item.OwnerID, "id", item.ID, "err", err)
		return
	}
	msg, _, _, err := d.sendPrivateMessage(ctx, st, item.OwnerID, peer, privateSend{
		text: item.Text, silent: item.Silent, reply: reply,
		forward: item.Forward, forwardSourceID: item.ForwardSourceID,
		forwardSourcePeerID: item.ForwardSourcePeerID, forwardDropCaptions: item.ForwardDropCaptions,
		forwardDropAuthor: item.ForwardDropAuthor, forwardSourceGroupID: item.ForwardSourceGroupID,
		randomID: item.RandomID, date: now,
		mediaKind: item.MediaKind, mediaID: item.MediaID, mediaFlags: item.MediaFlags,
		groupedID: item.GroupedID, entities: item.Entities,
	})
	if err != nil {
		_ = st.ReleaseScheduledMessage(ctx, item.OwnerID, item.ID, err.Error(), now)
		d.log.Warn("scheduled: deliver", "owner", item.OwnerID, "id", item.ID, "err", err)
		return
	}
	if err := st.MarkScheduledMessageSent(ctx, item.OwnerID, item.ID, msg.ID, now); err != nil {
		d.log.Warn("scheduled: mark sent", "owner", item.OwnerID, "id", item.ID, "err", err)
		return
	}
	del := deleteScheduledUpdate(&tg.PeerUser{UserID: item.PeerID}, []int{item.ID}, []int{int(msg.ID)}, now)
	d.pushToUser(item.OwnerID, del)
}
