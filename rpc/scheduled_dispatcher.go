package rpc

import (
	"context"
	"time"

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

func (d *Dispatcher) dropScheduled(ctx context.Context, st *database.Store, item database.ScheduledMessage, now int, reason string) {
	if _, derr := st.DeleteScheduledMessages(ctx, item.OwnerID, item.PeerID, []int{item.ID}, now); derr == nil {
		del := deleteScheduledUpdate(scheduledPeerTL(item.PeerID), []int{item.ID}, nil, now)
		d.pushToUser(item.OwnerID, del)
	} else {
		_ = st.ReleaseScheduledMessage(ctx, item.OwnerID, item.ID, derr.Error(), now)
	}
	d.log.Info("scheduled: dropped", "owner", item.OwnerID, "id", item.ID, "reason", reason)
}

func (d *Dispatcher) deliverScheduled(ctx context.Context, st *database.Store, item database.ScheduledMessage, now int) {
	var user *database.User
	var group *database.BasicGroup
	var members []database.BasicGroupMember
	if isBasicGroupPeerID(item.PeerID) {
		g, ms, err := st.GetBasicGroup(ctx, item.OwnerID, item.PeerID)
		if err != nil {
			// The owner is no longer a member (or the group was deleted):
			// the scheduled message can never be delivered.
			d.dropScheduled(ctx, st, item, now, "group unavailable")
			return
		}
		group, members = g, ms
		required := uint64(database.BasicGroupBanViewMessages | database.BasicGroupBanSendMessages | database.BasicGroupBanSendPlain)
		if item.MediaKind != "" {
			required = database.BasicGroupBanViewMessages | database.BasicGroupBanSendMessages | database.BasicGroupBanSendMedia
		}
		if !basicGroupMemberCan(group, members, item.OwnerID, required) {
			_ = st.ReleaseScheduledMessage(ctx, item.OwnerID, item.ID, "CHAT_WRITE_FORBIDDEN", now)
			d.log.Warn("scheduled: group permission denied", "owner", item.OwnerID, "id", item.ID, "chat_id", item.PeerID)
			return
		}
	} else {
		peer, err := st.GetUserByID(ctx, item.PeerID)
		if err != nil || peer == nil {
			_ = st.ReleaseScheduledMessage(ctx, item.OwnerID, item.ID, "peer unavailable", now)
			return
		}
		user = peer
	}
	reply := item.Reply
	if !d.replyStillAllowed(ctx, st, item.OwnerID, reply) {
		reply = database.ReplyInfo{}
	}
	if err := d.recheckScheduledForward(ctx, st, item.OwnerID, &item); err != nil {
		if voicePrivacyForbidden(err) {
			d.dropScheduled(ctx, st, item, now, "voice message forbidden by privacy")
			return
		}
		_ = st.ReleaseScheduledMessage(ctx, item.OwnerID, item.ID, err.Error(), now)
		d.log.Warn("scheduled: recheck forward", "owner", item.OwnerID, "id", item.ID, "err", err)
		return
	}
	p := privateSend{
		text: item.Text, silent: item.Silent, reply: reply,
		forward: item.Forward, forwardSourceID: item.ForwardSourceID,
		forwardSourcePeerID: item.ForwardSourcePeerID, forwardDropCaptions: item.ForwardDropCaptions,
		forwardDropAuthor: item.ForwardDropAuthor, forwardSourceGroupID: item.ForwardSourceGroupID,
		randomID: item.RandomID, date: now,
		mediaKind: item.MediaKind, mediaID: item.MediaID, mediaFlags: item.MediaFlags,
		groupedID: item.GroupedID, entities: item.Entities,
	}
	mediaID, cleanupDice, err := d.prepareScheduledDice(ctx, st, item.OwnerID, item.RandomID, item.MediaKind, item.MediaID)
	if err != nil {
		_ = st.ReleaseScheduledMessage(ctx, item.OwnerID, item.ID, err.Error(), now)
		d.log.Warn("scheduled: prepare dice", "owner", item.OwnerID, "id", item.ID, "err", err)
		return
	}
	p.mediaID = mediaID
	var sentID int64
	if group != nil {
		upd, err := d.sendBasicGroupMessage(ctx, st, item.OwnerID, group, members, p)
		if err != nil {
			if cleanupDice != nil {
				cleanupDice()
			}
			_ = st.ReleaseScheduledMessage(ctx, item.OwnerID, item.ID, err.Error(), now)
			d.log.Warn("scheduled: deliver group", "owner", item.OwnerID, "id", item.ID, "err", err)
			return
		}
		sentID = sentMessageIDFromUpdates(upd)
		if sentID == 0 {
			_ = st.ReleaseScheduledMessage(ctx, item.OwnerID, item.ID, "sent message missing", now)
			d.log.Warn("scheduled: deliver group missing message id", "owner", item.OwnerID, "id", item.ID)
			return
		}
		d.pushUpdatesExceptCurrent(ctx, item.OwnerID, upd)
	} else {
		msg, _, _, err := d.sendPrivateMessage(ctx, st, item.OwnerID, user, p)
		if err != nil {
			if cleanupDice != nil {
				cleanupDice()
			}
			_ = st.ReleaseScheduledMessage(ctx, item.OwnerID, item.ID, err.Error(), now)
			d.log.Warn("scheduled: deliver", "owner", item.OwnerID, "id", item.ID, "err", err)
			return
		}
		sentID = msg.ID
	}
	if err := st.MarkScheduledMessageSent(ctx, item.OwnerID, item.ID, sentID, now); err != nil {
		d.log.Warn("scheduled: mark sent", "owner", item.OwnerID, "id", item.ID, "err", err)
		return
	}
	del := deleteScheduledUpdate(scheduledPeerTL(item.PeerID), []int{item.ID}, []int{int(sentID)}, now)
	d.pushToUser(item.OwnerID, del)
}
