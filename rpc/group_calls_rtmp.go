package rpc

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/livestream"
)

type rtmpConnectionParams struct {
	Stream        bool   `json:"stream"`
	Rtmp          bool   `json:"rtmp"`
	RtmpStreamURL string `json:"rtmp_stream_url,omitempty"`
	RtmpStreamKey string `json:"rtmp_stream_key,omitempty"`
}

func buildRtmpConnectionParams(url, key string) (string, error) {
	p := rtmpConnectionParams{Stream: true, Rtmp: true, RtmpStreamURL: url, RtmpStreamKey: key}
	out, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	return string(out), nil
}

func (d *Dispatcher) registerGroupCallRTMPHandlers() {
	if err := d.table.Add(layerx.SymPhoneGetGroupCallStreamChannels, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneGetGroupCallStreamChannelsRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneGetGroupCallStreamChannels(ctx, req.Call)
	}); err != nil {
		d.log.Warn("rpc: register getGroupCallStreamChannels", "err", err)
	}
	if err := d.table.Add(layerx.SymPhoneGetGroupCallStreamRtmpURL, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneGetGroupCallStreamRtmpURLRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneGetGroupCallStreamRtmpURL(ctx, req)
	}); err != nil {
		d.log.Warn("rpc: register getGroupCallStreamRtmpUrl", "err", err)
	}
}

func (d *Dispatcher) rtmpIngestURL() string {
	if d.rtmpIngestAddr != "" {
		return d.rtmpIngestAddr
	}
	return "rtmp://127.0.0.1:2400/live"
}

func (d *Dispatcher) groupCallRtmpKey(ctx context.Context, st *database.Store, chatID int64, rotate bool, now int) (string, error) {
	if !rotate {
		key, found, err := st.GetGroupCallRtmpStreamKey(ctx, chatID)
		if err != nil {
			return "", err
		}
		if found {
			return key, nil
		}
	}
	var buf [24]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	key := fmt.Sprintf("%d_%x", -chatID, buf)
	if err := st.SetGroupCallRtmpStreamKey(ctx, chatID, key, now); err != nil {
		return "", err
	}
	return key, nil
}

// VerifyRtmpStreamKey validates an RTMP stream key and returns the basic group's local chat ID.
func (d *Dispatcher) VerifyRtmpStreamKey(ctx context.Context, key string) (int64, bool, error) {
	if d.store == nil {
		return 0, false, errors.New("store unavailable")
	}
	sep := strings.IndexByte(key, '_')
	if sep <= 0 {
		return 0, false, nil
	}
	wireID, err := strconv.ParseInt(key[:sep], 10, 64)
	if err != nil || wireID <= 0 {
		return 0, false, nil
	}
	chatID, ok := basicGroupLocalID(wireID)
	if !ok {
		return 0, false, nil
	}
	stored, found, err := d.store.GetGroupCallRtmpStreamKey(ctx, chatID)
	if err != nil {
		return 0, false, err
	}
	if !found || subtle.ConstantTimeCompare([]byte(stored), []byte(key)) != 1 {
		return 0, false, nil
	}
	return chatID, true, nil
}

func (d *Dispatcher) joinRtmpGroupCall(ctx context.Context, scope *groupCallScope, req *tg.PhoneJoinGroupCallRequest) (layerx.Out, error) {
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	if max := d.groupCallMaxParticipants; max > 0 && scope.call.ParticipantsCount >= max {
		if p, found, _ := st.GetGroupCallParticipant(ctx, scope.call.ID, scope.userID); !found || p.Left {
			return nil, authErr(403, "GROUPCALL_FORBIDDEN")
		}
	}
	joinAs := req.JoinAs
	if joinAs == nil {
		joinAs = d.groupCallDefaultJoinAs(ctx, st, scope.userID, scope.call.ChatID)
	}
	joinAsChatID, err := groupCallJoinAsChatID(scope, joinAs)
	if err != nil {
		return nil, err
	}
	now := d.groupCallClockNow()
	ssrc := int64(0)
	if _, s, err := parseGroupCallJoinPayload(req.Params.Data); err == nil {
		ssrc = s
	}
	if ssrc == 0 {
		ssrc = randomGroupCallSSRC()
	}
	mut, err := st.JoinGroupCall(ctx, database.JoinGroupCallRequest{
		CallID:       scope.call.ID,
		UserID:       scope.userID,
		JoinAsChatID: joinAsChatID,
		SSRC:         ssrc,
		Muted:        true,
		IsAdmin:      false,
		Now:          now,
	})
	if err != nil {
		return nil, groupCallErr(err)
	}
	var url, key string
	if scope.canManage() {
		if k, kerr := d.groupCallRtmpKey(ctx, st, scope.call.ChatID, false, now); kerr == nil {
			key = k
			url = d.rtmpIngestURL()
		}
	}
	params, err := buildRtmpConnectionParams(url, key)
	if err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	group := d.groupCallMutationFanout(ctx, st, scope.group, scope.members, mut)
	out := d.groupCallUpdateContainer(ctx, st, group, scope.members, scope.userID, []tg.UpdateClass{
		&tg.UpdateGroupCallParticipants{
			Call:         &tg.InputGroupCall{ID: mut.Call.ID, AccessHash: mut.Call.AccessHash},
			Participants: tgGroupCallParticipants([]database.GroupCallParticipant{mut.Participant}, scope.userID),
			Version:      mut.Call.Version,
		},
	}, []int64{scope.userID})
	out.Updates = append(out.Updates, d.groupCallUpdateFor(scope.call.ChatID, mut.Call, scope.userID, scope.canManage()))
	out.Updates = append(out.Updates, &tg.UpdateGroupCallConnection{Params: tg.DataJSON{Data: params}})
	return out, nil
}

func (d *Dispatcher) onPhoneGetGroupCallStreamRtmpURL(ctx context.Context, req *tg.PhoneGetGroupCallStreamRtmpURLRequest) (layerx.Out, error) {
	userID, err := requireUser(ctx)
	if err != nil {
		return nil, err
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	chatID, ok := basicGroupPeerID(req.Peer)
	if !ok {
		return nil, authErr(400, "PEER_ID_INVALID")
	}
	group, members, err := st.GetBasicGroup(ctx, userID, chatID)
	if err != nil {
		if errors.Is(err, database.ErrBasicGroupNotFound) || errors.Is(err, database.ErrBasicGroupNotMember) {
			return nil, authErr(400, "PEER_ID_INVALID")
		}
		return nil, authErr(500, "INTERNAL")
	}
	role := basicGroupMemberRole(members, userID)
	if role != "owner" && role != "admin" {
		return nil, authErr(400, "CHAT_ADMIN_REQUIRED")
	}
	now := d.groupCallClockNow()
	key, err := d.groupCallRtmpKey(ctx, st, group.ID, req.Revoke, now)
	if err != nil {
		return nil, groupCallErr(err)
	}
	if req.Revoke && d.liveStreams != nil {
		d.liveStreams.DropChannel(group.ID)
	}
	return &tg.PhoneGroupCallStreamRtmpURL{URL: d.rtmpIngestURL(), Key: key}, nil
}

func (d *Dispatcher) onPhoneGetGroupCallStreamChannels(ctx context.Context, in tg.InputGroupCallClass) (layerx.Out, error) {
	scope, err := d.groupCallScopeFrom(ctx, in)
	if err != nil {
		return nil, err
	}
	out := &tg.PhoneGroupCallStreamChannels{Channels: []tg.GroupCallStreamChannel{}}
	if !scope.call.RtmpStream || d.liveStreams == nil {
		return out, nil
	}
	for _, ch := range d.liveStreams.StreamChannels(scope.call.ChatID) {
		out.Channels = append(out.Channels, tg.GroupCallStreamChannel{
			Channel:         ch.Channel,
			Scale:           ch.Scale,
			LastTimestampMs: ch.LastTimestampMs,
		})
	}
	return out, nil
}

func (d *Dispatcher) onUploadGetGroupCallStream(ctx context.Context, loc *tg.InputGroupCallStream, offset, limit int64) (layerx.Out, error) {
	if d.liveStreams == nil {
		return nil, authErr(404, "NOT_FOUND")
	}
	scope, err := d.groupCallScopeFrom(ctx, loc.Call)
	if err != nil {
		return nil, err
	}
	if !scope.call.RtmpStream {
		return nil, authErr(400, "GROUPCALL_INVALID")
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	if _, _, err := st.TouchParticipant(ctx, scope.call.ID, scope.userID, d.groupCallClockNow()); err != nil {
		d.log.Debug("live stream viewer touch", "call_id", scope.call.ID, "err", err)
	}
	part, err := d.liveStreams.StreamPart(scope.call.ChatID, loc.TimeMs, loc.Scale)
	switch {
	case errors.Is(err, livestream.ErrLiveStreamPartNotReady):
		return nil, authErr(400, "TIME_TOO_BIG")
	case errors.Is(err, livestream.ErrLiveStreamPartExpired), errors.Is(err, livestream.ErrLiveStreamNoStream):
		return nil, authErr(400, "STREAM_TIMESTAMP_EXPIRED")
	case err != nil:
		return nil, authErr(500, "INTERNAL")
	}
	if offset >= int64(len(part)) {
		return &tg.UploadFile{Type: &tg.StorageFileUnknown{}, Bytes: []byte{}}, nil
	}
	end := offset + limit
	if end > int64(len(part)) {
		end = int64(len(part))
	}
	return &tg.UploadFile{Type: &tg.StorageFileUnknown{}, Mtime: 0, Bytes: part[offset:end]}, nil
}
