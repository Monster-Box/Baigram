package rpc

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/phone"
)

func phoneCallErr(err error) error {
	switch {
	case errors.Is(err, phone.ErrInvalidPeer):
		return authErr(400, "CALL_PEER_INVALID")
	case errors.Is(err, phone.ErrCallAccepted):
		return authErr(400, "CALL_ALREADY_ACCEPTED")
	case errors.Is(err, phone.ErrCallEnded):
		return authErr(400, "CALL_ALREADY_DECLINED")
	case errors.Is(err, phone.ErrTooManyCalls):
		return authErr(400, "CALL_OCCUPY_FAILED")
	case errors.Is(err, phone.ErrLayerRange):
		return authErr(400, "CALL_PROTOCOL_LAYER_INVALID")
	case errors.Is(err, phone.ErrLayerNoOverlap):
		return authErr(400, "CALL_PROTOCOL_COMPAT_LAYER_INVALID")
	case errors.Is(err, phone.ErrBadProtocol):
		return authErr(400, "CALL_PROTOCOL_FLAGS_INVALID")
	default:
		return authErr(500, "INTERNAL")
	}
}

func phoneSessionRefFromContext(ctx context.Context) phone.SessionRef {
	if meta, ok := presenceMetaFromContext(ctx); ok {
		return phone.SessionRef{RawAuthKeyID: meta.rawAuthKeyID, SessionID: meta.sessionID}
	}
	if sess := rpcSession(ctx); sess != nil && sess.AuthKey != nil {
		var raw [8]byte
		copy(raw[:], sess.AuthKey.AuthKeyIDBytes())
		return phone.SessionRef{RawAuthKeyID: raw, SessionID: sess.ID}
	}
	return phone.SessionRef{}
}

func registerPhoneHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymMessagesGetDhConfig, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesGetDhConfigRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		if _, err := requireUser(ctx); err != nil {
			return nil, err
		}
		random, err := phone.DHRandomBytes(req.RandomLength)
		if err != nil {
			return nil, err
		}
		if req.Version == phone.CallDHVersion {
			return &tg.MessagesDhConfigNotModified{Random: random}, nil
		}
		return &tg.MessagesDhConfig{
			G:       phone.DHGenerator,
			P:       phone.DHModulus(),
			Version: phone.CallDHVersion,
			Random:  random,
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register getDhConfig", "err", err)
	}

	if err := d.table.Add(layerx.SymPhoneRequestCall, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneRequestCallRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		callerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		if ok, retry := d.allowCallRequest(callerID); !ok {
			return nil, authErr(420, "FLOOD_WAIT_"+strconv.Itoa(retry))
		}
		callee, err := resolveUserRef(ctx, st, req.UserID, callerID)
		if err != nil {
			return nil, err
		}
		if callee.ID == 0 || callee.ID == callerID {
			return nil, authErr(400, "USER_ID_INVALID")
		}
		// 机器人不支持语音/视频通话，直接拒绝
		if isVenueBotID(callee.ID) {
			return nil, authErr(403, "USER_PRIVACY_RESTRICTED")
		}
		allowed, err := d.canViewPrivacy(ctx, st, callee.ID, callerID, database.PrivacyKeyPhoneCall)
		if err != nil {
			return nil, authErr(500, "INTERNAL")
		}
		if !allowed {
			rules, _ := st.GetPrivacyRules(ctx, callee.ID, database.PrivacyKeyPhoneCall)
			d.log.Debug("phone call denied by privacy", "caller", callerID, "callee", callee.ID, "rules", rules)
			return nil, authErr(403, "USER_PRIVACY_RESTRICTED")
		}
		call, created, err := d.calls.StartCall(ctx, callerID, phone.CallRequest{
			CalleeID:          callee.ID,
			RandomID:          int64(req.RandomID),
			GAHash:            append([]byte(nil), req.GAHash...),
			Video:             req.Video,
			Protocol:          phoneCallProtocolFromTL(req.Protocol),
			CallerDevice:      phoneSessionRefFromContext(ctx),
			PrivacyP2P:        d.phoneCallPrivacyP2P(ctx, st, callerID, callee.ID),
			CallerConnections: d.phoneRelayConnections(callerID),
			CalleeConnections: d.phoneRelayConnections(callee.ID),
		})
		if err != nil {
			return nil, phoneCallErr(err)
		}
		if created {
			d.pushPhoneCall(ctx, st, call.ParticipantID, call, "phone call requested")
		}
		return &tg.PhonePhoneCall{
			PhoneCall: tgPhoneCallForViewer(call, callerID),
			Users:     d.phoneCallUsers(ctx, st, callerID, call),
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register requestCall", "err", err)
	}

	if err := d.table.Add(layerx.SymPhoneReceivedCall, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneReceivedCallRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		userID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		call, transitioned, err := d.calls.MarkRinging(ctx, userID, req.Peer.ID, req.Peer.AccessHash)
		if err != nil {
			return nil, phoneCallErr(err)
		}
		if transitioned {
			d.pushPhoneCallToDevice(ctx, st, call.AdminID, call.CallerDevice, call, "phone call ringing")
		}
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register receivedCall", "err", err)
	}

	if err := d.table.Add(layerx.SymPhoneAcceptCall, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneAcceptCallRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		userID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		call, err := d.calls.AnswerCall(ctx, userID, req.Peer.ID, req.Peer.AccessHash,
			append([]byte(nil), req.GB...), phoneCallProtocolFromTL(req.Protocol), phoneSessionRefFromContext(ctx))
		if err != nil {
			d.log.Warn("phone accept call failed",
				"call_id", req.Peer.ID,
				"err", err,
				"gb_len", len(req.GB),
				"udp_p2p", req.Protocol.UDPP2P,
				"udp_reflector", req.Protocol.UDPReflector,
				"min_layer", req.Protocol.MinLayer,
				"max_layer", req.Protocol.MaxLayer,
				"library_versions", req.Protocol.LibraryVersions,
			)
			return nil, phoneCallErr(err)
		}
		d.pushPhoneCall(ctx, st, call.AdminID, call, "phone call accepted")
		d.pushPhoneCallStopRinging(ctx, st, call)
		return &tg.PhonePhoneCall{
			PhoneCall: tgPhoneCallForViewer(call, userID),
			Users:     d.phoneCallUsers(ctx, st, userID, call),
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register acceptCall", "err", err)
	}

	if err := d.table.Add(layerx.SymPhoneConfirmCall, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneConfirmCallRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		userID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		privacyP2P := false
		if snapshot, found := d.calls.Snapshot(ctx, req.Peer.ID, req.Peer.AccessHash); found && snapshot.State == phone.StateAccepted && userID == snapshot.AdminID {
			privacyP2P = d.phoneCallPrivacyP2P(ctx, st, snapshot.AdminID, snapshot.ParticipantID)
		}
		call, forcedDiscard, err := d.calls.FinishHandshake(ctx, userID, req.Peer.ID, req.Peer.AccessHash,
			append([]byte(nil), req.GA...), req.KeyFingerprint, phoneCallProtocolFromTL(req.Protocol), privacyP2P)
		if err != nil {
			if forcedDiscard {
				d.pushPhoneCallDiscardedBoth(ctx, st, call)
				d.sendPhoneCallServiceMessage(ctx, st, call)
				return nil, authErr(400, "CALL_PEER_INVALID")
			}
			return nil, phoneCallErr(err)
		}
		d.pushPhoneCall(ctx, st, call.ParticipantID, call, "phone call confirmed")
		return &tg.PhonePhoneCall{
			PhoneCall: tgPhoneCallForViewer(call, userID),
			Users:     d.phoneCallUsers(ctx, st, userID, call),
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register confirmCall", "err", err)
	}

	if err := d.table.Add(layerx.SymPhoneDiscardCall, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneDiscardCallRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		userID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		reason := phoneCallDiscardReasonFromTL(req.Reason)
		reasonSlug := phoneCallDiscardReasonSlugFromTL(req.Reason)
		if reason == phone.DiscardReasonMigrateConference {
			if reasonSlug == "" {
				return nil, authErr(400, "GROUPCALL_INVALID")
			}
			conf, found, err := st.GetGroupCallBySlug(ctx, reasonSlug)
			if err != nil {
				return nil, authErr(500, "INTERNAL")
			}
			if !found || !conf.Conference() || !conf.Active() {
				return nil, authErr(400, "GROUPCALL_INVALID")
			}
		}
		call, already, err := d.calls.HangupWithSlug(ctx, userID, req.Peer.ID, req.Peer.AccessHash, reason, reasonSlug, req.Duration)
		if err != nil {
			return nil, phoneCallErr(err)
		}
		if !already {
			d.pushPhoneCallDiscardedBoth(ctx, st, call)
			if reason != phone.DiscardReasonMigrateConference {
				d.sendPhoneCallServiceMessage(ctx, st, call)
			}
		}
		return d.phoneCallUpdates(ctx, st, call, userID), nil
	}); err != nil {
		d.log.Warn("rpc: register discardCall", "err", err)
	}

	if err := d.table.Add(layerx.SymPhoneSendSignalingData, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneSendSignalingDataRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		userID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		if max := d.callSignalingMaxBytes; max > 0 && len(req.Data) > max {
			return nil, authErr(400, "DATA_INVALID")
		}
		_, err = d.calls.ForwardSignal(ctx, userID, req.Peer.ID, req.Peer.AccessHash, len(req.Data), func(peerUserID int64, peerDevice phone.SessionRef) {
			d.pushPhoneSignalingData(ctx, st, peerUserID, peerDevice, req.Peer.ID, req.Data)
		})
		if err != nil {
			return nil, phoneCallErr(err)
		}
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register sendSignalingData", "err", err)
	}

	if err := d.table.Add(layerx.SymPhoneSetCallRating, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneSetCallRatingRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		userID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		if req.Rating < 1 || req.Rating > 5 {
			return nil, authErr(400, "BAD_REQUEST")
		}
		comment := strings.TrimSpace(req.Comment)
		if !utf8.ValidString(comment) || utf8.RuneCountInString(comment) > 1000 {
			return nil, authErr(400, "BAD_REQUEST")
		}
		for _, r := range comment {
			if r == '\n' || r == '\r' || r == '\t' {
				continue
			}
			if unicode.IsControl(r) || (r >= 0x202a && r <= 0x202e) || (r >= 0x2066 && r <= 0x2069) ||
				r == 0x200e || r == 0x200f || r == 0x061c || r == 0x2028 || r == 0x2029 || r == 0xfeff {
				return nil, authErr(400, "BAD_REQUEST")
			}
		}
		if err := d.recordCallRating(ctx, st, userID, req.Peer.ID, req.Peer.AccessHash, req.Rating, comment, req.UserInitiative); err != nil {
			return nil, err
		}
		return &tg.Updates{
			Updates: []tg.UpdateClass{},
			Users:   []tg.UserClass{},
			Chats:   []tg.ChatClass{},
			Date:    int(time.Now().Unix()),
			Seq:     0,
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register setCallRating", "err", err)
	}

	if err := d.table.Add(layerx.SymPhoneSaveCallDebug, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneSaveCallDebugRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		if _, err := requireUser(ctx); err != nil {
			return nil, err
		}
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register saveCallDebug", "err", err)
	}

	if err := d.table.Add(layerx.SymPhoneGetCallConfig, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		if _, ok := m.Obj().(*tg.PhoneGetCallConfigRequest); !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		if _, err := requireUser(ctx); err != nil {
			return nil, err
		}
		return &tg.DataJSON{Data: "{}"}, nil
	}); err != nil {
		d.log.Warn("rpc: register getCallConfig", "err", err)
	}
}
