package rpc

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/Monster-Box/Baigram/database"
)

const maxForwardMessageIDs = 100

type forwardPlan struct {
	randomID             int64
	sourceID             int
	source               database.Message
	forward              database.MessageForward
	forwardSourceID      int64
	forwardSourcePeerID  int64
	forwardDropCaptions  bool
	forwardDropAuthor    bool
	forwardSourceGroupID int64
	text                 string
	entities             []byte
	mediaFlags           int
	groupedID            int64
	existing             *database.Message
	existingScheduled    *database.ScheduledMessage
}

func registerForwardHandler(d *Dispatcher) {
	if err := d.table.Add(layerx.SymMessagesForwardMessages, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesForwardMessagesRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		if len(req.ID) == 0 {
			return nil, authErr(400, "MESSAGE_IDS_EMPTY")
		}
		if len(req.RandomID) == 0 {
			return nil, authErr(400, "RANDOM_ID_EMPTY")
		}
		ids, randomIDs, ok := normalizeForwardMessageVectors(req.ID, req.RandomID)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		if len(ids) > maxForwardMessageIDs {
			return nil, authErr(400, "LIMIT_INVALID")
		}
		if req.ScheduleRepeatPeriod != 0 {
			return nil, authErr(400, "SCHEDULE_DATE_INVALID")
		}
		if req.QuickReplyShortcut != nil {
			return nil, authErr(400, "SHORTCUT_INVALID")
		}
		if req.Effect != 0 {
			return nil, authErr(400, "EFFECT_ID_INVALID")
		}
		if req.VideoTimestamp != 0 {
			return nil, authErr(400, "MEDIA_INVALID")
		}
		if _, ok := req.GetSuggestedPost(); ok {
			return nil, authErr(400, "SUGGESTED_POST_PEER_INVALID")
		}
		if req.AllowPaidStars < 0 {
			return nil, authErr(400, "STARS_AMOUNT_INVALID")
		}
		if req.AllowPaidStars > 0 || req.AllowPaidFloodskip {
			return nil, authErr(406, "PAYMENT_UNSUPPORTED")
		}
		if topID, ok := req.GetTopMsgID(); ok && topID != 0 && topID != -1 {
			return nil, authErr(400, "REPLY_MESSAGE_ID_INVALID")
		}
		if sendAs, ok := req.GetSendAs(); ok && sendAs != nil {
			switch v := sendAs.(type) {
			case *tg.InputPeerSelf:
			case *tg.InputPeerUser:
				if v.UserID != viewerID {
					return nil, authErr(400, "SEND_AS_PEER_INVALID")
				}
			default:
				return nil, authErr(400, "SEND_AS_PEER_INVALID")
			}
		}

		seenRandomIDs := make(map[int64]struct{}, len(randomIDs))
		for i, id := range ids {
			if id <= 0 || id > math.MaxInt32 || randomIDs[i] == 0 {
				return nil, authErr(400, "MESSAGE_ID_INVALID")
			}
			if _, dup := seenRandomIDs[randomIDs[i]]; dup {
				return nil, authErr(500, "RANDOM_ID_DUPLICATE")
			}
			seenRandomIDs[randomIDs[i]] = struct{}{}
		}

		target, err := d.resolveSendTarget(ctx, st, viewerID, req.ToPeer, 0)
		if err != nil {
			return nil, err
		}
		toPeerID := target.id()
		if target.group != nil && req.ScheduleDate == scheduleUntilOnline {
			return nil, authErr(400, tg.ErrScheduleDateInvalid)
		}

		now := int(time.Now().Unix())
		scheduled := req.ScheduleDate != 0 && (req.ScheduleDate == scheduleUntilOnline || req.ScheduleDate > now+scheduleImmediateWindow)
		sendWhenOnline := scheduled && req.ScheduleDate == scheduleUntilOnline
		if err := validateForwardReplyInput(req.ReplyTo); err != nil {
			return nil, err
		}
		rawSourcePeerID, sourcePeerKnown, err := forwardSourcePeerID(viewerID, req.FromPeer)
		if err != nil {
			return nil, err
		}

		plans := make([]forwardPlan, len(ids))
		absent := make([]int, 0, len(ids))
		for i := range ids {
			plans[i].randomID = randomIDs[i]
			plans[i].sourceID = ids[i]
			if scheduled {
				existing, ok, err := st.FindScheduledByRandomID(ctx, viewerID, randomIDs[i])
				if err != nil {
					return nil, err
				}
				if ok {
					if !forwardScheduledReplayMatches(existing, toPeerID, int64(ids[i]), rawSourcePeerID, sourcePeerKnown, req, viewerID, req.ScheduleDate, sendWhenOnline) {
						return nil, authErr(500, "RANDOM_ID_DUPLICATE")
					}
					if err := verifyForwardReplayGroup(ctx, st, viewerID, rawSourcePeerID, sourcePeerKnown, int64(ids[i]), existing.ForwardSourceGroupID); err != nil {
						return nil, err
					}
					msg := existing
					plans[i].existingScheduled = &msg
					plans[i].forwardSourceGroupID = existing.ForwardSourceGroupID
					continue
				}
				existingMsg, ok, err := st.FindMessageByRandomID(ctx, viewerID, randomIDs[i])
				if err != nil {
					return nil, err
				}
				if ok && existingMsg != nil {
					if !forwardReplayMatches(existingMsg, toPeerID, int64(ids[i]), rawSourcePeerID, sourcePeerKnown, req, viewerID) {
						return nil, authErr(500, "RANDOM_ID_DUPLICATE")
					}
					if err := verifyForwardReplayGroup(ctx, st, viewerID, rawSourcePeerID, sourcePeerKnown, int64(ids[i]), existingMsg.ForwardSourceGroupID); err != nil {
						return nil, err
					}
					hidden, err := st.MessageHiddenFor(ctx, viewerID, existingMsg.ID)
					if err != nil {
						return nil, err
					}
					if hidden {
						return nil, authErr(500, "RANDOM_ID_DUPLICATE")
					}
					plans[i].existing = existingMsg
					plans[i].forwardSourceGroupID = existingMsg.ForwardSourceGroupID
					continue
				}
				absent = append(absent, i)
				continue
			}
			existing, ok, err := st.FindMessageByRandomID(ctx, viewerID, randomIDs[i])
			if err != nil {
				return nil, err
			}
			if ok && existing != nil {
				if !forwardReplayMatches(existing, toPeerID, int64(ids[i]), rawSourcePeerID, sourcePeerKnown, req, viewerID) {
					return nil, authErr(500, "RANDOM_ID_DUPLICATE")
				}
				if err := verifyForwardReplayGroup(ctx, st, viewerID, rawSourcePeerID, sourcePeerKnown, int64(ids[i]), existing.ForwardSourceGroupID); err != nil {
					return nil, err
				}
				hidden, err := st.MessageHiddenFor(ctx, viewerID, existing.ID)
				if err != nil {
					return nil, err
				}
				if hidden {
					return nil, authErr(500, "RANDOM_ID_DUPLICATE")
				}
				plans[i].existing = existing
				plans[i].forwardSourceGroupID = existing.ForwardSourceGroupID
				continue
			}
			pending, ok, err := st.FindScheduledByRandomID(ctx, viewerID, randomIDs[i])
			if err != nil {
				return nil, err
			}
			if ok && pending.ID != 0 {
				return nil, authErr(500, "RANDOM_ID_DUPLICATE")
			}
			absent = append(absent, i)
		}

		var reply database.ReplyInfo
		if len(absent) > 0 {
			reply, err = d.parseForwardReply(ctx, st, viewerID, toPeerID, req.ReplyTo)
			if err != nil {
				return nil, err
			}
			absentIDs := make([]int, len(absent))
			for j, idx := range absent {
				absentIDs[j] = ids[idx]
			}
			fromPeerID, sources, err := d.resolveForwardSources(ctx, st, viewerID, req.FromPeer, absentIDs)
			if err != nil {
				return nil, err
			}
			for j := range sources {
				src := &sources[j]
				if src.ServiceAction != 0 || (src.Text == "" && src.MediaKind == "") {
					return nil, authErr(400, "MESSAGE_ID_INVALID")
				}
				if src.MediaFlags&database.MediaFlagNoForwards != 0 {
					return nil, authErr(406, "CHAT_FORWARDS_RESTRICTED")
				}
				protected, err := d.forwardSourceProtected(ctx, st, src)
				if err != nil {
					return nil, err
				}
				if protected {
					return nil, authErr(406, "CHAT_FORWARDS_RESTRICTED")
				}
				idx := absent[j]
				plan := &plans[idx]
				plan.source = *src
				plan.forwardSourceID = int64(ids[idx])
				plan.forwardSourcePeerID = fromPeerID
				plan.forwardDropCaptions = req.DropMediaCaptions
				plan.forwardSourceGroupID = src.GroupedID
				plan.forwardDropAuthor = req.DropAuthor
				if req.DropAuthor {
					if toPeerID == viewerID {
						fwd := database.MessageForward{
							Date:           src.Date,
							SavedFromID:    fromPeerID,
							SavedFromMsgID: src.ID,
							SavedOut:       src.FromID == viewerID,
						}
						if !src.Forward.Empty() && src.FromID != 0 {
							name, err := forwardAuthorName(ctx, st, src.FromID)
							if err != nil {
								return nil, err
							}
							fwd.SavedFromUserID = src.FromID
							fwd.SavedFromUserName = name
							fwd.SavedDate = src.Date
						}
						plan.forward = fwd
					}
				} else {
					fwd := src.Forward
					if fwd.Empty() {
						fwd = database.MessageForward{FromID: src.FromID, Date: src.Date}
					}
					if fwd.FromID != 0 {
						allowed, err := d.forwardAuthorLinkAllowed(ctx, st, fwd.FromID, viewerID)
						if err != nil {
							return nil, err
						}
						if !allowed {
							name := fwd.FromName
							if name == "" {
								name, err = forwardAuthorName(ctx, st, fwd.FromID)
								if err != nil {
									return nil, err
								}
							}
							fwd.FromID = 0
							fwd.FromName = name
						}
					}
					if toPeerID == viewerID {
						fwd.SavedFromID = fromPeerID
						fwd.SavedFromMsgID = src.ID
						fwd.SavedOut = src.FromID == viewerID
						if !src.Forward.Empty() && src.FromID != 0 {
							name, err := forwardAuthorName(ctx, st, src.FromID)
							if err != nil {
								return nil, err
							}
							fwd.SavedFromUserID = src.FromID
							fwd.SavedFromUserName = name
							fwd.SavedDate = src.Date
						}
					} else {
						fwd.SavedFromID = 0
						fwd.SavedFromMsgID = 0
						fwd.SavedOut = false
						fwd.SavedFromUserID = 0
						fwd.SavedFromUserName = ""
						fwd.SavedDate = 0
					}
					plan.forward = fwd
				}
				plan.text = src.Text
				plan.entities = src.Entities
				if req.DropMediaCaptions && src.MediaKind != "" {
					plan.text = ""
					plan.entities = nil
				}
				plan.mediaFlags = src.MediaFlags
				if req.Noforwards {
					plan.mediaFlags |= database.MediaFlagNoForwards
				}
			}

			for _, idx := range absent {
				plan := &plans[idx]
				if target.group != nil {
					required := uint64(database.BasicGroupBanSendPlain)
					if plan.source.MediaKind != "" {
						required = database.BasicGroupBanSendMedia
					}
					if !basicGroupMemberCan(target.group, target.members, viewerID, required) {
						return nil, authErr(403, "CHAT_WRITE_FORBIDDEN")
					}
				} else if plan.source.MediaKind != "" {
					if err := d.checkVoicePrivacy(ctx, st, viewerID, toPeerID, plan.mediaFlags); err != nil {
						return nil, err
					}
				}
			}
			if scheduled {
				active, err := st.CountActiveScheduled(ctx, viewerID, toPeerID)
				if err != nil {
					return nil, err
				}
				if active+len(absent) > maxScheduledPerPeer {
					return nil, authErr(400, "SCHEDULE_TOO_MUCH")
				}
			}

			groupTargets := make(map[int64]int64)
			groupCounts := make(map[int64]int)
			groupSeeds := make(map[int64]int64)
			for i := range plans {
				gid := plans[i].forwardSourceGroupID
				if gid == 0 {
					continue
				}
				groupCounts[gid]++
				if seed, ok := groupSeeds[gid]; !ok || plans[i].randomID < seed {
					groupSeeds[gid] = plans[i].randomID
				}
				if plans[i].existing != nil && plans[i].existing.GroupedID != 0 {
					groupTargets[gid] = plans[i].existing.GroupedID
				}
				if plans[i].existingScheduled != nil && plans[i].existingScheduled.GroupedID != 0 {
					groupTargets[gid] = plans[i].existingScheduled.GroupedID
				}
			}
			for _, idx := range absent {
				gid := plans[idx].forwardSourceGroupID
				if gid == 0 {
					continue
				}
				target := groupTargets[gid]
				if target == 0 && groupCounts[gid] > 1 {
					target = forwardGroupedID(gid, toPeerID, groupSeeds[gid])
					groupTargets[gid] = target
				}
				plans[idx].groupedID = target
			}
		}

		// Check the whole batch before scheduling any item, including replays.
		if req.ScheduleDate != 0 {
			for _, plan := range plans {
				kind := plan.source.MediaKind
				if plan.existing != nil {
					kind = plan.existing.MediaKind
				} else if plan.existingScheduled != nil {
					kind = plan.existingScheduled.MediaKind
				}
				if kind == database.MediaKindDice {
					return nil, authErr(400, tg.ErrScheduleDateInvalid)
				}
			}
		}
		combined := &tg.Updates{
			Updates: []tg.UpdateClass{},
			Users:   []tg.UserClass{},
			Chats:   []tg.ChatClass{},
			Date:    now,
			Seq:     0,
		}
		createdScheduled := make([]int, 0, len(absent))
		for i := range plans {
			plan := &plans[i]
			if plan.existing != nil {
				upd, err := d.replayMessageUpdates(ctx, st, viewerID, plan.existing)
				if err != nil {
					return nil, err
				}
				mergeForwardUpdates(combined, upd)
				continue
			}
			if plan.existingScheduled != nil {
				upd, err := d.scheduledMessageUpdates(ctx, st, viewerID, *plan.existingScheduled, plan.randomID, now)
				if err != nil {
					return nil, err
				}
				mergeForwardUpdates(combined, upd)
				continue
			}
			if scheduled {
				upd, err := d.scheduleOutgoing(ctx, st, viewerID, toPeerID, scheduledSend{
					randomID: plan.randomID, text: plan.text, silent: req.Silent, reply: reply,
					forward: plan.forward, forwardSourceID: plan.forwardSourceID,
					forwardSourcePeerID: plan.forwardSourcePeerID, forwardDropCaptions: plan.forwardDropCaptions,
					forwardDropAuthor: plan.forwardDropAuthor, forwardSourceGroupID: plan.forwardSourceGroupID,
					mediaKind: plan.source.MediaKind, mediaID: plan.source.MediaID,
					mediaFlags: plan.mediaFlags, groupedID: plan.groupedID,
					scheduleDate: req.ScheduleDate, entities: plan.entities,
				}, now)
				if err != nil {
					if len(createdScheduled) > 0 {
						_, _ = st.DeleteScheduledMessages(ctx, viewerID, toPeerID, createdScheduled, now)
					}
					return nil, err
				}
				if id := scheduledIDFromUpdates(upd); id > 0 {
					createdScheduled = append(createdScheduled, id)
				}
				mergeForwardUpdates(combined, upd)
				continue
			}
			upd, err := d.sendToTarget(ctx, st, viewerID, target, privateSend{
				text: plan.text, silent: req.Silent, reply: reply,
				forward: plan.forward, forwardSourceID: plan.forwardSourceID,
				forwardSourcePeerID: plan.forwardSourcePeerID, forwardDropCaptions: plan.forwardDropCaptions,
				forwardDropAuthor: plan.forwardDropAuthor, forwardSourceGroupID: plan.forwardSourceGroupID,
				randomID: plan.randomID, date: now,
				mediaKind: plan.source.MediaKind, mediaID: plan.source.MediaID,
				mediaFlags: plan.mediaFlags, groupedID: plan.groupedID, entities: plan.entities,
			})
			if err != nil {
				return nil, err
			}
			mergeForwardUpdates(combined, upd)
		}
		return combined, nil
	}); err != nil {
		d.log.Warn("rpc: register forwardMessages", "err", err)
	}
}

func (d *Dispatcher) parseForwardReply(ctx context.Context, st *database.Store, viewerID, toPeerID int64, input tg.InputReplyToClass) (database.ReplyInfo, error) {
	reply, err := d.parseReplyTo(ctx, st, viewerID, toPeerID, input)
	if err == nil {
		return reply, nil
	}
	var rpcErr *tgerr.Error
	if errors.As(err, &rpcErr) && rpcErr.Message == "CHAT_FORWARDS_RESTRICTED" {
		return database.ReplyInfo{}, authErr(406, "CHAT_FORWARDS_RESTRICTED")
	}
	return database.ReplyInfo{}, err
}

func chatPeerID(peer tg.InputPeerClass) int64 {
	if v, ok := peer.(*tg.InputPeerChat); ok {
		return v.ChatID
	}
	return 0
}

func forwardSourcePeerID(viewerID int64, fromPeer tg.InputPeerClass) (int64, bool, error) {
	if fromPeer == nil {
		return 0, false, authErr(400, "PEER_ID_INVALID")
	}
	switch v := fromPeer.(type) {
	case *tg.InputPeerSelf:
		return viewerID, true, nil
	case *tg.InputPeerUser:
		if v.UserID <= 0 {
			return 0, false, authErr(400, "PEER_ID_INVALID")
		}
		return v.UserID, true, nil
	case *tg.InputPeerChat:
		chatID, ok := basicGroupLocalID(v.ChatID)
		if !ok {
			return 0, false, authErr(400, "PEER_ID_INVALID")
		}
		return chatID, true, nil
	case *tg.InputPeerEmpty:
		return 0, false, nil
	default:
		return 0, false, authErr(400, "PEER_ID_INVALID")
	}
}

func validateForwardReplyInput(input tg.InputReplyToClass) error {
	if input == nil {
		return nil
	}
	switch req := input.(type) {
	case *tg.InputReplyToStory:
		if req.StoryID <= 0 || req.StoryID > maxStoryID {
			return authErr(400, "STORY_ID_INVALID")
		}
		return nil
	case *tg.InputReplyToMonoForum:
		return authErr(400, "REPLY_TO_MONOFORUM_PEER_INVALID")
	case *tg.InputReplyToMessage:
		if req.Zero() {
			return nil
		}
		if _, ok := req.GetMonoforumPeerID(); ok {
			return authErr(400, "REPLY_TO_MONOFORUM_PEER_INVALID")
		}
		if _, ok := req.GetTodoItemID(); ok {
			return authErr(400, "REPLY_MESSAGE_ID_INVALID")
		}
		if _, ok := req.GetPollOption(); ok {
			return authErr(400, "POLL_OPTION_INVALID")
		}
		if _, ok := req.GetQuoteRich(); ok {
			return authErr(400, "QUOTE_TEXT_INVALID")
		}
		if topID, ok := req.GetTopMsgID(); ok && topID != 0 {
			return authErr(400, "REPLY_MESSAGE_ID_INVALID")
		}
		if req.ReplyToMsgID <= 0 || req.ReplyToMsgID > math.MaxInt32 {
			return authErr(400, "REPLY_MESSAGE_ID_INVALID")
		}
		return nil
	default:
		return authErr(400, "REPLY_TO_INVALID")
	}
}

func verifyForwardReplayGroup(ctx context.Context, st *database.Store, viewerID, sourcePeerID int64, sourcePeerKnown bool, sourceID, storedGroupID int64) error {
	if !sourcePeerKnown {
		return nil
	}
	msg, err := st.GetMessageInConv(ctx, viewerID, sourcePeerID, sourceID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if msg.GroupedID != storedGroupID {
		return authErr(500, "RANDOM_ID_DUPLICATE")
	}
	return nil
}

func scheduledIDFromUpdates(upd *tg.Updates) int {
	if upd == nil {
		return 0
	}
	for _, item := range upd.Updates {
		if v, ok := item.(*tg.UpdateNewScheduledMessage); ok {
			if msg, ok := v.Message.(*tg.Message); ok {
				return msg.ID
			}
		}
	}
	return 0
}

func forwardReplayMatches(existing *database.Message, toPeerID, sourceID, sourcePeerID int64, sourcePeerKnown bool, req *tg.MessagesForwardMessagesRequest, viewerID int64) bool {
	if existing.ToID != toPeerID || existing.ForwardSourceID != sourceID {
		return false
	}
	if sourcePeerKnown && existing.ForwardSourcePeerID != sourcePeerID {
		return false
	}
	if existing.ForwardDropCaptions != req.DropMediaCaptions {
		return false
	}
	if existing.Silent != req.Silent {
		return false
	}
	if !sameReplyInput(viewerID, toPeerID, req.ReplyTo, existing.Reply) {
		return false
	}
	if existing.ForwardDropAuthor != req.DropAuthor {
		return false
	}
	return (existing.MediaFlags&database.MediaFlagNoForwards != 0) == req.Noforwards
}

func forwardScheduledReplayMatches(existing database.ScheduledMessage, toPeerID, sourceID, sourcePeerID int64, sourcePeerKnown bool, req *tg.MessagesForwardMessagesRequest, viewerID int64, scheduleDate int, sendWhenOnline bool) bool {
	if existing.PeerID != toPeerID || existing.ForwardSourceID != sourceID {
		return false
	}
	if sourcePeerKnown && existing.ForwardSourcePeerID != sourcePeerID {
		return false
	}
	if existing.ForwardDropCaptions != req.DropMediaCaptions {
		return false
	}
	if existing.Silent != req.Silent {
		return false
	}
	if !sameReplyInput(viewerID, toPeerID, req.ReplyTo, existing.Reply) {
		return false
	}
	if existing.ForwardDropAuthor != req.DropAuthor {
		return false
	}
	if existing.ScheduleDate != scheduleDate || existing.SendWhenOnline != sendWhenOnline {
		return false
	}
	return (existing.MediaFlags&database.MediaFlagNoForwards != 0) == req.Noforwards
}

func normalizeForwardMessageVectors(ids []int, randomIDs []int64) ([]int, []int64, bool) {
	if len(ids) == 0 || len(randomIDs) == 0 {
		return nil, nil, false
	}
	if len(ids) == len(randomIDs) {
		return ids, randomIDs, true
	}
	if len(ids) < len(randomIDs) {
		return nil, nil, false
	}
	compact := make([]int, 0, len(randomIDs))
	runLength := 0
	for i, id := range ids {
		if i == 0 || id != ids[i-1] {
			compact = append(compact, id)
			runLength = 1
			continue
		}
		runLength++
		if runLength > 2 {
			return nil, nil, false
		}
	}
	if len(compact) != len(randomIDs) {
		return nil, nil, false
	}
	return compact, randomIDs, true
}

func (d *Dispatcher) forwardSourceProtected(ctx context.Context, st *database.Store, src *database.Message) (bool, error) {
	if src.ToID <= database.BasicGroupIDStart && src.ToID > -1000000000000 {
		return st.IsBasicGroupNoForwards(ctx, src.ToID)
	}
	return false, nil
}

func (d *Dispatcher) resolveForwardSources(ctx context.Context, st *database.Store, viewerID int64, fromPeer tg.InputPeerClass, ids []int) (int64, []database.Message, error) {
	if fromPeer == nil {
		return 0, nil, authErr(400, "PEER_ID_INVALID")
	}
	if _, ok := fromPeer.(*tg.InputPeerEmpty); ok {
		return d.forwardSourcesFromEmptyPeer(ctx, st, viewerID, ids)
	}
	if chatID, ok := basicGroupLocalID(chatPeerID(fromPeer)); ok {
		group, err := st.GetBasicGroupViewer(ctx, viewerID, chatID)
		if err != nil {
			return 0, nil, basicGroupError(err)
		}
		if !basicGroupRoleCan(group, group.ViewerRole, database.BasicGroupBanViewMessages) {
			return 0, nil, authErr(400, "CHAT_RESTRICTED")
		}
		out := make([]database.Message, len(ids))
		for i, id := range ids {
			msg, err := st.GetVisibleMessage(ctx, viewerID, int64(id))
			if errors.Is(err, sql.ErrNoRows) {
				return 0, nil, authErr(400, "MESSAGE_ID_INVALID")
			}
			if err != nil {
				return 0, nil, err
			}
			if msg.ToID != chatID {
				return 0, nil, authErr(400, "MESSAGE_ID_INVALID")
			}
			out[i] = *msg
		}
		return chatID, out, nil
	}
	fromUser, err := resolvePeerUser(ctx, st, fromPeer, viewerID)
	if err != nil {
		return 0, nil, err
	}
	out := make([]database.Message, len(ids))
	for i, id := range ids {
		msg, err := st.GetMessageInConv(ctx, viewerID, fromUser.ID, int64(id))
		if errors.Is(err, sql.ErrNoRows) {
			return 0, nil, authErr(400, "MESSAGE_ID_INVALID")
		}
		if err != nil {
			return 0, nil, err
		}
		out[i] = *msg
	}
	return fromUser.ID, out, nil
}

func (d *Dispatcher) forwardSourcesFromEmptyPeer(ctx context.Context, st *database.Store, viewerID int64, ids []int) (int64, []database.Message, error) {
	rawIDs := make([]int64, len(ids))
	for i, id := range ids {
		rawIDs[i] = int64(id)
	}
	msgs, err := st.GetMessagesInConv(ctx, viewerID, rawIDs)
	if err != nil {
		return 0, nil, err
	}
	byID := make(map[int64]database.Message, len(msgs))
	for i := range msgs {
		byID[msgs[i].ID] = msgs[i]
	}
	out := make([]database.Message, 0, len(ids))
	var fromPeerID int64
	for _, id := range ids {
		msg, ok := byID[int64(id)]
		if !ok {
			return 0, nil, authErr(400, "MESSAGE_ID_INVALID")
		}
		peerID := msg.FromID
		if msg.ToID <= database.BasicGroupIDStart && msg.ToID > -1000000000000 {
			peerID = msg.ToID
		} else if msg.FromID == viewerID {
			peerID = msg.ToID
		}
		if peerID == 0 {
			return 0, nil, authErr(400, "MESSAGE_ID_INVALID")
		}
		if fromPeerID == 0 {
			fromPeerID = peerID
		} else if fromPeerID != peerID {
			return 0, nil, authErr(400, "MESSAGE_ID_INVALID")
		}
		out = append(out, msg)
	}
	return fromPeerID, out, nil
}

func forwardGroupedID(original, toPeerID, seed int64) int64 {
	var buf [24]byte
	binary.LittleEndian.PutUint64(buf[0:8], uint64(original))
	binary.LittleEndian.PutUint64(buf[8:16], uint64(toPeerID))
	binary.LittleEndian.PutUint64(buf[16:24], uint64(seed))
	sum := sha256.Sum256(buf[:])
	id := int64(binary.LittleEndian.Uint64(sum[:8]) & 0x7fffffffffffffff)
	if id == 0 {
		id = 1
	}
	return id
}

func (d *Dispatcher) forwardAuthorLinkAllowed(ctx context.Context, st *database.Store, ownerID, viewerID int64) (bool, error) {
	if ownerID == viewerID {
		return true, nil
	}
	var rules []database.PrivacyRule
	if d.privacy != nil {
		all, err := d.privacy.get(ctx, st, ownerID)
		if err != nil {
			return false, err
		}
		rules = all[database.PrivacyKeyForwards]
		if len(rules) == 0 {
			rules = database.DefaultPrivacyRules(database.PrivacyKeyForwards)
		}
	} else {
		var err error
		rules, err = st.GetPrivacyRules(ctx, ownerID, database.PrivacyKeyForwards)
		if err != nil {
			return false, err
		}
	}
	vc := d.viewerContactsFor(ctx, st, viewerID)
	return database.EvaluatePrivacyRules(rules, viewerID, vc.isSavedBy(ownerID)), nil
}

func forwardAuthorName(ctx context.Context, st *database.Store, userID int64) (string, error) {
	u, err := st.GetUserByID(ctx, userID)
	if errors.Is(err, sql.ErrNoRows) || u == nil {
		return "Deleted Account", nil
	}
	if err != nil {
		return "", err
	}
	name := strings.TrimSpace(strings.TrimSpace(u.FirstName) + " " + strings.TrimSpace(u.LastName))
	if name == "" {
		return "Deleted Account", nil
	}
	return name, nil
}

func forwardHeaderTL(f database.MessageForward, includeSaved bool) *tg.MessageFwdHeader {
	if f.Empty() {
		return nil
	}
	header := &tg.MessageFwdHeader{Date: f.Date}
	if f.FromID != 0 {
		header.SetFromID(&tg.PeerUser{UserID: f.FromID})
	}
	if f.FromName != "" {
		header.SetFromName(f.FromName)
	}
	if includeSaved {
		if f.SavedOut {
			header.SetSavedOut(true)
		}
		if f.SavedFromID != 0 {
			if f.SavedFromID <= database.BasicGroupIDStart && f.SavedFromID > -1000000000000 {
				header.SetSavedFromPeer(&tg.PeerChat{ChatID: -f.SavedFromID})
			} else {
				header.SetSavedFromPeer(&tg.PeerUser{UserID: f.SavedFromID})
			}
		}
		if f.SavedFromMsgID != 0 {
			header.SetSavedFromMsgID(int(f.SavedFromMsgID))
		}
		if f.SavedFromUserID != 0 {
			header.SetSavedFromID(&tg.PeerUser{UserID: f.SavedFromUserID})
		}
		if f.SavedFromUserName != "" {
			header.SetSavedFromName(f.SavedFromUserName)
		}
		if f.SavedDate != 0 {
			header.SetSavedDate(f.SavedDate)
		}
	}
	if header.Zero() {
		return nil
	}
	return header
}

func (d *Dispatcher) appendForwardUsers(ctx context.Context, st *database.Store, users []tg.UserClass, viewerID int64, msgs ...database.Message) []tg.UserClass {
	ids := make([]int64, 0, len(msgs))
	for i := range msgs {
		ids = append(ids, forwardUserIDs(msgs[i], viewerID)...)
	}
	return d.appendUserIDs(ctx, st, users, viewerID, ids)
}

func forwardUserIDs(m database.Message, viewerID int64) []int64 {
	ids := make([]int64, 0, 4)
	if m.Forward.FromID != 0 {
		ids = append(ids, m.Forward.FromID)
	}
	if m.FromID == viewerID && m.ToID == viewerID {
		if m.Forward.SavedFromID != 0 {
			ids = append(ids, m.Forward.SavedFromID)
		}
		if m.Forward.SavedFromUserID != 0 {
			ids = append(ids, m.Forward.SavedFromUserID)
		}
	}
	return ids
}

func mergeForwardUpdates(dst, src *tg.Updates) {
	if src == nil {
		return
	}
	if src.Date > dst.Date {
		dst.Date = src.Date
	}
	dst.Updates = append(dst.Updates, src.Updates...)
	dst.Users = mergeUsers(dst.Users, src.Users)
	dst.Chats = mergeChats(dst.Chats, src.Chats)
}
