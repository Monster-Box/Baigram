package rpc

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/livestream"
	"github.com/Monster-Box/Baigram/sfu"
)

const (
	maxGroupCallTitleLength    = 128
	groupCallUnmutedVideoLimit = 30
	maxInviteToGroupCallUsers  = 10
)

type liveStreamsService interface {
	StreamChannels(chatID int64) []livestream.LiveStreamChannel
	StreamPart(chatID int64, timeMs int64, scale int) ([]byte, error)
	DropChannel(chatID int64)
}

func (d *Dispatcher) SetSFU(s sfu.Service) {
	if s != nil {
		d.sfu = s
	}
}

func (d *Dispatcher) SetLiveStreams(l liveStreamsService) {
	d.liveStreams = l
}

func (d *Dispatcher) SetGroupCallConfig(maxParticipants int, rtmpIngestURL string, streamDCID int) {
	d.groupCallMaxParticipants = maxParticipants
	d.rtmpIngestAddr = strings.TrimSpace(rtmpIngestURL)
	if streamDCID > 0 {
		d.groupCallStreamDCID = streamDCID
	}
}

func (d *Dispatcher) SetGroupCallClock(fn func() time.Time) {
	if fn != nil {
		d.groupCallNow = fn
	}
}

func (d *Dispatcher) groupCallClockNow() int {
	if d.groupCallNow != nil {
		return int(d.groupCallNow().Unix())
	}
	return int(time.Now().Unix())
}

func (d *Dispatcher) sfuService() sfu.Service {
	if d.sfu == nil {
		return sfu.Disabled()
	}
	return d.sfu
}

func groupCallErr(err error) error {
	switch {
	case errors.Is(err, database.ErrGroupCallInvalid):
		return authErr(400, "GROUPCALL_INVALID")
	case errors.Is(err, database.ErrGroupCallDiscarded):
		return authErr(400, "GROUPCALL_ALREADY_DISCARDED")
	case errors.Is(err, database.ErrGroupCallAlreadyStarted):
		return authErr(400, "GROUPCALL_ALREADY_STARTED")
	case errors.Is(err, database.ErrGroupCallSSRCDuplicate):
		return authErr(400, "GROUPCALL_SSRC_DUPLICATE_MUCH")
	case errors.Is(err, database.ErrGroupCallNotJoined):
		return authErr(400, "GROUPCALL_JOIN_MISSING")
	case errors.Is(err, database.ErrConferenceChainInvalid):
		return authErr(400, "CONF_WRITE_CHAIN_INVALID")
	default:
		return authErr(500, "INTERNAL")
	}
}

type groupCallScope struct {
	userID  int64
	call    database.GroupCall
	group   *database.BasicGroup
	members []database.BasicGroupMember
}

func (s *groupCallScope) canManage() bool {
	if s.call.Conference() {
		return s.userID != 0 && s.userID == s.call.CreatorUserID
	}
	if s.group == nil {
		return false
	}
	role := basicGroupMemberRole(s.members, s.userID)
	return role == "owner" || role == "admin"
}

func (d *Dispatcher) conferenceCallCanAccess(ctx context.Context, st *database.Store, callID, userID int64) (bool, error) {
	recipients, err := st.ConferenceRecipients(ctx, callID)
	if err != nil {
		return false, err
	}
	for _, id := range recipients {
		if id == userID {
			return true, nil
		}
	}
	return false, nil
}

func (d *Dispatcher) groupCallScopeFrom(ctx context.Context, in tg.InputGroupCallClass) (*groupCallScope, error) {
	userID, err := requireUser(ctx)
	if err != nil {
		return nil, err
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	var call database.GroupCall
	var found bool
	allowBySlug := false
	switch v := in.(type) {
	case *tg.InputGroupCall:
		if v == nil {
			return nil, authErr(400, "GROUPCALL_INVALID")
		}
		call, found, err = st.GetGroupCall(ctx, v.ID)
		if err != nil {
			return nil, authErr(500, "INTERNAL")
		}
		if !found || call.AccessHash != v.AccessHash {
			return nil, authErr(400, "GROUPCALL_INVALID")
		}
	case *tg.InputGroupCallSlug:
		if v == nil || v.Slug == "" {
			return nil, authErr(400, "GROUPCALL_INVALID")
		}
		call, found, err = st.GetGroupCallBySlug(ctx, v.Slug)
		if err != nil {
			return nil, authErr(500, "INTERNAL")
		}
		if !found || !call.Conference() {
			return nil, authErr(400, "GROUPCALL_INVALID")
		}
		allowBySlug = true
	case *tg.InputGroupCallInviteMessage:
		if v == nil || v.MsgID <= 0 {
			return nil, authErr(400, "GROUPCALL_INVALID")
		}
		call, _, found, err = st.GetGroupCallByInviteMessage(ctx, userID, int64(v.MsgID))
		if err != nil {
			return nil, authErr(500, "INTERNAL")
		}
		if !found || !call.Conference() {
			return nil, authErr(400, "GROUPCALL_INVALID")
		}
	default:
		return nil, authErr(400, "GROUPCALL_INVALID")
	}
	if call.Conference() {
		if !allowBySlug {
			allowed, err := d.conferenceCallCanAccess(ctx, st, call.ID, userID)
			if err != nil {
				return nil, authErr(500, "INTERNAL")
			}
			if !allowed {
				return nil, authErr(403, "GROUPCALL_FORBIDDEN")
			}
		}
		return &groupCallScope{userID: userID, call: call}, nil
	}
	group, members, err := st.GetBasicGroup(ctx, userID, call.ChatID)
	if err != nil {
		if errors.Is(err, database.ErrBasicGroupNotFound) || errors.Is(err, database.ErrBasicGroupNotMember) {
			return nil, authErr(403, "GROUPCALL_FORBIDDEN")
		}
		return nil, authErr(500, "INTERNAL")
	}
	if !basicGroupMemberCan(group, members, userID, database.BasicGroupBanViewMessages) {
		return nil, authErr(403, "GROUPCALL_FORBIDDEN")
	}
	return &groupCallScope{userID: userID, call: call, group: group, members: members}, nil
}

func normalizeGroupCallTitle(raw string) (string, bool) {
	if !utf8.ValidString(raw) {
		return "", false
	}
	title := strings.TrimSpace(raw)
	if utf8.RuneCountInString(title) > maxGroupCallTitleLength {
		return "", false
	}
	return title, true
}

func randomPositiveInt64() (int64, error) {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return 0, err
	}
	v := int64(binary.BigEndian.Uint64(buf[:]) & 0x7fffffffffffffff)
	if v == 0 {
		v = 1
	}
	return v, nil
}

func randomGroupCallSSRC() int64 {
	var buf [4]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return 1
	}
	v := int64(binary.BigEndian.Uint32(buf[:]))
	if v == 0 {
		v = 1
	}
	return v
}

// ---- TL conversion ----

func (d *Dispatcher) tgGroupCall(call database.GroupCall, viewerUserID int64, canManage bool) tg.GroupCallClass {
	if !call.Active() {
		return &tg.GroupCallDiscarded{ID: call.ID, AccessHash: call.AccessHash, Duration: call.Duration}
	}
	out := &tg.GroupCall{
		JoinMuted:                call.JoinMuted,
		CanChangeJoinMuted:       canManage,
		MessagesEnabled:          call.MessagesEnabled,
		CanChangeMessagesEnabled: canManage,
		Creator:                  call.CreatorUserID == viewerUserID && viewerUserID != 0,
		CanStartVideo:            true,
		ID:                       call.ID,
		AccessHash:               call.AccessHash,
		ParticipantsCount:        call.ParticipantsCount,
		UnmutedVideoLimit:        groupCallUnmutedVideoLimit,
		Version:                  call.Version,
	}
	if call.SendPaidMessagesStars > 0 {
		out.SetSendPaidMessagesStars(call.SendPaidMessagesStars)
	}
	if call.RtmpStream {
		out.RtmpStream = true
		out.ListenersHidden = true
		dc := d.groupCallStreamDCID
		if dc <= 0 {
			dc = serverDC
		}
		out.SetStreamDCID(dc)
	}
	if call.ScheduleDate > 0 {
		out.SetScheduleDate(call.ScheduleDate)
		out.ScheduleStartSubscribed = call.ScheduleStartSubscribed
	}
	if call.Title != "" {
		out.SetTitle(call.Title)
	}
	if call.RecordVideoActive {
		out.SetRecordVideoActive(true)
	}
	if call.RecordStartDate > 0 {
		out.SetRecordStartDate(call.RecordStartDate)
	}
	if call.Conference() {
		out.Conference = true
		link := call.InviteLink
		if slug := call.InviteSlug; slug != "" {
			link = conferenceInviteLink(slug)
		}
		if link != "" {
			out.SetInviteLink(link)
		}
	}
	return out
}

func tgGroupCallParticipant(p database.GroupCallParticipant, viewerUserID int64) tg.GroupCallParticipant {
	var peer tg.PeerClass = &tg.PeerUser{UserID: p.UserID}
	if p.JoinAsChatID != 0 {
		peer = &tg.PeerChat{ChatID: -p.JoinAsChatID}
	}
	out := tg.GroupCallParticipant{
		Muted:         p.Muted,
		Left:          p.Left,
		CanSelfUnmute: !p.MutedByAdmin,
		Self:          p.UserID == viewerUserID,
		Peer:          peer,
		Date:          p.JoinDate,
		Source:        int(int32(uint32(p.SSRC))),
	}
	if p.Left {
		out.CanSelfUnmute = false
	} else {
		out.VideoJoined = true
	}
	if p.ActiveDate > 0 {
		out.SetActiveDate(p.ActiveDate)
	}
	if p.VolumeByAdmin > 0 {
		out.VolumeByAdmin = true
		out.SetVolume(p.VolumeByAdmin)
	}
	if p.RaiseHandRating > 0 {
		out.SetRaiseHandRating(p.RaiseHandRating)
	}
	if !p.Left {
		if st, ok := decodeVideoState(p.VideoJSON); ok && st.Active {
			out.SetVideo(*tgParticipantVideo(st, false))
		}
		if st, ok := decodeVideoState(p.PresentationJSON); ok && st.Active {
			out.SetPresentation(*tgParticipantVideo(st, true))
		}
	}
	return out
}

func tgGroupCallParticipants(rows []database.GroupCallParticipant, viewerUserID int64) []tg.GroupCallParticipant {
	out := make([]tg.GroupCallParticipant, 0, len(rows))
	for _, p := range rows {
		out = append(out, tgGroupCallParticipant(p, viewerUserID))
	}
	return out
}

func applyParticipantOverride(p tg.GroupCallParticipant, ov database.GroupCallParticipantOverride) tg.GroupCallParticipant {
	p.SetMin(true)
	if ov.MutedByYou {
		p.SetMutedByYou(true)
	}
	if ov.Volume > 0 {
		p.SetVolume(ov.Volume)
	}
	return p
}

// ---- join JSON (uplink) ----

type groupCallJoinPayload struct {
	SSRC         int32                  `json:"ssrc"`
	Ufrag        string                 `json:"ufrag"`
	Pwd          string                 `json:"pwd"`
	Fingerprints []groupCallFingerprint `json:"fingerprints"`
	SsrcGroups   []groupCallSsrcGroup   `json:"ssrc-groups,omitempty"`
}

type groupCallFingerprint struct {
	Hash        string `json:"hash"`
	Fingerprint string `json:"fingerprint"`
	Setup       string `json:"setup"`
}

type groupCallSsrcGroup struct {
	Semantics string  `json:"semantics"`
	Sources   []int64 `json:"sources"`
}

func parseGroupCallJoinPayload(data string) (sfu.ClientOffer, int64, error) {
	var payload groupCallJoinPayload
	if err := json.Unmarshal([]byte(data), &payload); err != nil {
		return sfu.ClientOffer{}, 0, fmt.Errorf("parse join payload: %w", err)
	}
	if payload.Ufrag == "" || payload.Pwd == "" || payload.SSRC == 0 {
		return sfu.ClientOffer{}, 0, fmt.Errorf("join payload missing ssrc/ufrag/pwd")
	}
	offer := sfu.ClientOffer{
		AudioSSRC: uint32(payload.SSRC),
		Ufrag:     payload.Ufrag,
		Pwd:       payload.Pwd,
	}
	for _, fp := range payload.Fingerprints {
		if fp.Hash == "sha-256" {
			offer.FingerprintSHA256 = fp.Fingerprint
			break
		}
	}
	if offer.FingerprintSHA256 == "" {
		return sfu.ClientOffer{}, 0, fmt.Errorf("join payload missing sha-256 fingerprint")
	}
	for _, g := range payload.SsrcGroups {
		sg := sfu.SsrcGroup{Semantics: g.Semantics, Sources: make([]uint32, 0, len(g.Sources))}
		for _, src := range g.Sources {
			sg.Sources = append(sg.Sources, uint32(int32(src)))
		}
		offer.SsrcGroups = append(offer.SsrcGroups, sg)
	}
	return offer, int64(offer.AudioSSRC), nil
}

type participantVideoState struct {
	Endpoint     string               `json:"endpoint"`
	SourceGroups []groupCallSsrcGroup `json:"source_groups,omitempty"`
	Active       bool                 `json:"active"`
	Paused       bool                 `json:"paused,omitempty"`
	AudioSource  int64                `json:"audio_source,omitempty"`
}

func encodeVideoState(st participantVideoState) []byte {
	out, err := json.Marshal(st)
	if err != nil {
		return nil
	}
	return out
}

func decodeVideoState(raw []byte) (participantVideoState, bool) {
	if len(raw) == 0 {
		return participantVideoState{}, false
	}
	var st participantVideoState
	if err := json.Unmarshal(raw, &st); err != nil || st.Endpoint == "" {
		return participantVideoState{}, false
	}
	return st, true
}

func tgParticipantVideo(st participantVideoState, withAudioSource bool) *tg.GroupCallParticipantVideo {
	out := &tg.GroupCallParticipantVideo{
		Paused:   st.Paused,
		Endpoint: st.Endpoint,
	}
	for _, g := range st.SourceGroups {
		sg := tg.GroupCallParticipantVideoSourceGroup{Semantics: g.Semantics}
		for _, src := range g.Sources {
			sg.Sources = append(sg.Sources, int(int32(uint32(src))))
		}
		out.SourceGroups = append(out.SourceGroups, sg)
	}
	if withAudioSource && st.AudioSource != 0 {
		out.SetAudioSource(int(int32(uint32(st.AudioSource))))
	}
	return out
}

func groupCallSsrcGroupsFromOffer(offer sfu.ClientOffer) []groupCallSsrcGroup {
	out := make([]groupCallSsrcGroup, 0, len(offer.SsrcGroups))
	for _, g := range offer.SsrcGroups {
		sg := groupCallSsrcGroup{Semantics: g.Semantics, Sources: make([]int64, 0, len(g.Sources))}
		for _, src := range g.Sources {
			sg.Sources = append(sg.Sources, int64(int32(src)))
		}
		out = append(out, sg)
	}
	return out
}

func groupCallEndpointID(kind sfu.EndpointKind, audioSSRC uint32) string {
	if kind == sfu.EndpointPresentation {
		return fmt.Sprintf("presentation-%d", audioSSRC)
	}
	return fmt.Sprintf("audio-%d", audioSSRC)
}

// ---- downlink JSON (updateGroupCallConnection.params) ----

func videoRtcpFbs() []map[string]any {
	return []map[string]any{
		{"type": "goog-remb"},
		{"type": "transport-cc"},
		{"type": "ccm", "subtype": "fir"},
		{"type": "nack"},
		{"type": "nack", "subtype": "pli"},
	}
}

func buildGroupCallConnectionParams(answer sfu.ServerAnswer, endpoint string) (string, error) {
	candidates := make([]map[string]any, 0, len(answer.Candidates))
	for i, c := range answer.Candidates {
		candidates = append(candidates, map[string]any{
			"component":  "1",
			"protocol":   c.Protocol,
			"port":       strconv.Itoa(c.Port),
			"ip":         c.IP,
			"type":       c.Type,
			"priority":   "2130706431",
			"foundation": "1",
			"generation": "0",
			"network":    "1",
			"id":         fmt.Sprintf("c%d", i+1),
		})
	}
	params := map[string]any{
		"transport": map[string]any{
			"ufrag": answer.Ufrag,
			"pwd":   answer.Pwd,
			"fingerprints": []map[string]any{{
				"hash":        "sha-256",
				"fingerprint": answer.FingerprintSHA256,
				"setup":       "active",
			}},
			"candidates": candidates,
		},
		"video": map[string]any{
			"endpoint": endpoint,
			"payload-types": []map[string]any{
				{"id": 100, "name": "VP8", "clockrate": 90000, "channels": 0,
					"parameters": map[string]any{}, "rtcp-fbs": videoRtcpFbs()},
				{"id": 101, "name": "rtx", "clockrate": 90000, "channels": 0,
					"parameters": map[string]any{"apt": "100"}, "rtcp-fbs": []map[string]any{}},
				{"id": 102, "name": "VP9", "clockrate": 90000, "channels": 0,
					"parameters": map[string]any{}, "rtcp-fbs": videoRtcpFbs()},
				{"id": 103, "name": "rtx", "clockrate": 90000, "channels": 0,
					"parameters": map[string]any{"apt": "102"}, "rtcp-fbs": []map[string]any{}},
			},
			"rtp-hdrexts": []map[string]any{
				{"id": 1, "uri": "urn:ietf:params:rtp-hdrext:ssrc-audio-level"},
				{"id": 2, "uri": "http://www.webrtc.org/experiments/rtp-hdrext/abs-send-time"},
				{"id": 3, "uri": "http://www.ietf.org/id/draft-holmer-rmcat-transport-wide-cc-extensions-01"},
				{"id": 13, "uri": "urn:3gpp:video-orientation"},
			},
			"server_sources": []int64{},
		},
	}
	out, err := json.Marshal(params)
	if err != nil {
		return "", fmt.Errorf("marshal connection params: %w", err)
	}
	return string(out), nil
}

// ---- update containers / fan-out ----

func (d *Dispatcher) groupCallUsers(ctx context.Context, st *database.Store, viewerID int64, ids []int64) []tg.UserClass {
	return d.usersTLByIDs(ctx, st, viewerID, ids)
}

func (d *Dispatcher) groupCallChatForViewer(group *database.BasicGroup, members []database.BasicGroupMember, viewerID int64) *tg.Chat {
	return basicGroupChatTL(group, viewerID, len(members), basicGroupMemberRole(members, viewerID))
}

func (d *Dispatcher) groupCallUpdateContainer(ctx context.Context, st *database.Store, group *database.BasicGroup, members []database.BasicGroupMember, viewerID int64, updates []tg.UpdateClass, userIDs []int64) *tg.Updates {
	chats := []tg.ChatClass{}
	if group != nil {
		chats = append(chats, d.groupCallChatForViewer(group, members, viewerID))
	}
	return &tg.Updates{
		Updates: updates,
		Users:   d.groupCallUsers(ctx, st, viewerID, userIDs),
		Chats:   chats,
		Date:    d.groupCallClockNow(),
		Seq:     0,
	}
}

func groupCallPeer(chatID int64) tg.PeerClass {
	return &tg.PeerChat{ChatID: -chatID}
}

func (d *Dispatcher) groupCallUpdateFor(chatID int64, call database.GroupCall, viewerID int64, canManage bool) *tg.UpdateGroupCall {
	update := &tg.UpdateGroupCall{Call: d.tgGroupCall(call, viewerID, canManage)}
	if chatID != 0 {
		update.SetPeer(groupCallPeer(chatID))
	}
	return update
}

func (d *Dispatcher) groupCallScheduleSubscriberSet(ctx context.Context, st *database.Store, call database.GroupCall) map[int64]struct{} {
	if call.ScheduleDate == 0 {
		return nil
	}
	ids, err := st.ListGroupCallScheduleSubscribers(ctx, call.ID)
	if err != nil {
		return nil
	}
	out := make(map[int64]struct{}, len(ids))
	for _, id := range ids {
		out[id] = struct{}{}
	}
	return out
}

func (d *Dispatcher) applyGroupCallScheduleSubscription(ctx context.Context, st *database.Store, call database.GroupCall, viewerID int64) database.GroupCall {
	if call.ScheduleDate == 0 || viewerID == 0 {
		return call
	}
	ids, err := st.ListGroupCallScheduleSubscribers(ctx, call.ID)
	if err != nil {
		return call
	}
	for _, id := range ids {
		if id == viewerID {
			call.ScheduleStartSubscribed = true
			break
		}
	}
	return call
}

// pushGroupCallUpdate pushes updateGroupCall to every online member.
func (d *Dispatcher) pushGroupCallUpdate(ctx context.Context, st *database.Store, group *database.BasicGroup, members []database.BasicGroupMember, call database.GroupCall) {
	if call.Conference() {
		d.pushConferenceGroupCallUpdate(ctx, st, call)
		return
	}
	if group == nil {
		return
	}
	subscribed := d.groupCallScheduleSubscriberSet(ctx, st, call)
	for _, member := range members {
		viewerCall := call
		if subscribed != nil {
			_, viewerCall.ScheduleStartSubscribed = subscribed[member.UserID]
		}
		update := d.groupCallUpdateFor(group.ID, viewerCall, member.UserID, false)
		out := d.groupCallUpdateContainer(ctx, st, group, members, member.UserID, []tg.UpdateClass{update}, []int64{call.CreatorUserID})
		d.pushToUserAsync(member.UserID, out)
	}
}

// pushGroupCallParticipantsUpdate pushes the participant increment to every online member.
func (d *Dispatcher) pushGroupCallParticipantsUpdate(ctx context.Context, st *database.Store, group *database.BasicGroup, members []database.BasicGroupMember, call database.GroupCall, rows []database.GroupCallParticipant) {
	if len(rows) == 0 {
		return
	}
	if call.Conference() {
		d.pushConferenceGroupCallParticipantsUpdate(ctx, st, call, rows)
		return
	}
	if group == nil {
		return
	}
	userIDs := make([]int64, 0, len(rows))
	for _, p := range rows {
		userIDs = append(userIDs, p.UserID)
	}
	for _, member := range members {
		update := &tg.UpdateGroupCallParticipants{
			Call:         &tg.InputGroupCall{ID: call.ID, AccessHash: call.AccessHash},
			Participants: tgGroupCallParticipants(rows, member.UserID),
			Version:      call.Version,
		}
		out := d.groupCallUpdateContainer(ctx, st, group, members, member.UserID, []tg.UpdateClass{update}, userIDs)
		d.pushToUserAsync(member.UserID, out)
	}
}

func (d *Dispatcher) pushGroupCallChatState(ctx context.Context, st *database.Store, group *database.BasicGroup, members []database.BasicGroupMember) {
	if group == nil {
		return
	}
	for _, member := range members {
		chat := d.groupCallChatForViewer(group, members, member.UserID)
		out := &tg.Updates{
			Updates: []tg.UpdateClass{&tg.UpdateChat{ChatID: chat.ID}},
			Chats:   []tg.ChatClass{chat},
			Date:    d.groupCallClockNow(),
		}
		d.pushToUserAsync(member.UserID, out)
	}
}

// pushGroupCallServiceMessage pushes a started/ended/invite service message to every member with per-member pts.
func (d *Dispatcher) pushGroupCallServiceMessage(ctx context.Context, st *database.Store, group *database.BasicGroup, members []database.BasicGroupMember, msg *database.Message, ptsByUser map[int64]int) {
	if group == nil || msg == nil {
		return
	}
	for _, member := range members {
		pts, ok := ptsByUser[member.UserID]
		if !ok {
			continue
		}
		update := &tg.UpdateNewMessage{Message: d.messageTL(ctx, st, msg, member.UserID), Pts: pts, PtsCount: 1}
		out := d.groupCallUpdateContainer(ctx, st, group, members, member.UserID, []tg.UpdateClass{update}, []int64{msg.FromID})
		out.Date = msg.Date
		d.history.invalidate(member.UserID, group.ID)
		d.dialogs.invalidate(member.UserID)
		d.pushToUserAsync(member.UserID, out)
	}
}

// groupCallMutationFanout pushes a participant change and refreshes the chat call flags when call_not_empty flips.
func (d *Dispatcher) groupCallMutationFanout(ctx context.Context, st *database.Store, group *database.BasicGroup, members []database.BasicGroupMember, mut database.GroupCallMutation) *database.BasicGroup {
	if mut.Call.Conference() {
		d.pushGroupCallParticipantsUpdate(ctx, st, nil, nil, mut.Call, []database.GroupCallParticipant{mut.Participant})
		d.pushGroupCallUpdate(ctx, st, nil, nil, mut.Call)
		return nil
	}
	if group == nil {
		return group
	}
	d.pushGroupCallParticipantsUpdate(ctx, st, group, members, mut.Call, []database.GroupCallParticipant{mut.Participant})
	wantNotEmpty := mut.Call.Active() && mut.Call.ParticipantsCount > 0
	if group.CallNotEmpty != wantNotEmpty {
		if mut.Call.Active() {
			_ = st.SetBasicGroupActiveCall(ctx, group.ID, mut.Call.ID, mut.Call.AccessHash, wantNotEmpty)
		} else {
			_ = st.SetBasicGroupActiveCall(ctx, group.ID, 0, 0, false)
		}
		group.CallNotEmpty = wantNotEmpty
		if !mut.Call.Active() {
			group.ActiveCallID = 0
			group.ActiveCallAccessHash = 0
		}
		d.pushGroupCallUpdate(ctx, st, group, members, mut.Call)
		d.pushGroupCallChatState(ctx, st, group, members)
	} else {
		d.pushGroupCallUpdate(ctx, st, group, members, mut.Call)
	}
	return group
}

func groupCallServicePayload(call database.GroupCall, duration, scheduleDate int, users []int64) string {
	payload := map[string]any{
		"call_id":     call.ID,
		"access_hash": call.AccessHash,
	}
	if duration > 0 {
		payload["duration"] = duration
	}
	if scheduleDate > 0 {
		payload["schedule_date"] = scheduleDate
	}
	if len(users) > 0 {
		payload["users"] = users
	}
	raw, _ := json.Marshal(payload)
	return string(raw)
}

// groupCallJoinAsChatID resolves joinGroupCall.join_as: self -> 0, the group itself when the viewer is an admin -> group.ID.
func groupCallJoinAsChatID(scope *groupCallScope, joinAs tg.InputPeerClass) (int64, error) {
	switch v := joinAs.(type) {
	case nil, *tg.InputPeerSelf, *tg.InputPeerEmpty:
		return 0, nil
	case *tg.InputPeerUser:
		if v.UserID == scope.userID {
			return 0, nil
		}
	case *tg.InputPeerChat:
		if scope.group != nil && v.ChatID == -scope.group.ID && scope.canManage() {
			return scope.group.ID, nil
		}
	}
	return 0, authErr(400, "JOIN_AS_PEER_INVALID")
}

func (d *Dispatcher) groupCallDefaultJoinAs(ctx context.Context, st *database.Store, userID, chatID int64) tg.InputPeerClass {
	peerType, peerID, found, err := st.GetGroupCallDefaultJoinAs(ctx, userID, chatID)
	if err != nil || !found {
		return nil
	}
	switch peerType {
	case "user":
		if peerID == userID {
			return &tg.InputPeerSelf{}
		}
	case "chat":
		if peerID == chatID {
			return &tg.InputPeerChat{ChatID: -chatID}
		}
	}
	return nil
}

// ---- core handlers ----

func registerGroupCallHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymPhoneCreateGroupCall, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneCreateGroupCallRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneCreateGroupCall(ctx, req)
	}); err != nil {
		d.log.Warn("rpc: register createGroupCall", "err", err)
	}
	if err := d.table.Add(layerx.SymPhoneJoinGroupCall, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneJoinGroupCallRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneJoinGroupCall(ctx, req)
	}); err != nil {
		d.log.Warn("rpc: register joinGroupCall", "err", err)
	}
	if err := d.table.Add(layerx.SymPhoneLeaveGroupCall, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneLeaveGroupCallRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneLeaveGroupCall(ctx, req)
	}); err != nil {
		d.log.Warn("rpc: register leaveGroupCall", "err", err)
	}
	if err := d.table.Add(layerx.SymPhoneDiscardGroupCall, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneDiscardGroupCallRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneDiscardGroupCall(ctx, req.Call)
	}); err != nil {
		d.log.Warn("rpc: register discardGroupCall", "err", err)
	}
	if err := d.table.Add(layerx.SymPhoneGetGroupCall, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneGetGroupCallRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneGetGroupCall(ctx, req)
	}); err != nil {
		d.log.Warn("rpc: register getGroupCall", "err", err)
	}
	if err := d.table.Add(layerx.SymPhoneGetGroupParticipants, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneGetGroupParticipantsRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneGetGroupParticipants(ctx, req)
	}); err != nil {
		d.log.Warn("rpc: register getGroupParticipants", "err", err)
	}
	if err := d.table.Add(layerx.SymPhoneCheckGroupCall, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhoneCheckGroupCallRequest)
		if !ok || req == nil {
			return nil, authErr(400, "BAD_REQUEST")
		}
		return d.onPhoneCheckGroupCall(ctx, req)
	}); err != nil {
		d.log.Warn("rpc: register checkGroupCall", "err", err)
	}
	d.registerGroupCallEditHandlers()
	d.registerGroupCallScheduledHandlers()
	d.registerGroupCallRTMPHandlers()
	d.registerConferenceCallHandlers()
	d.registerGroupCallMessageHandlers()
}

func (d *Dispatcher) onPhoneCreateGroupCall(ctx context.Context, req *tg.PhoneCreateGroupCallRequest) (layerx.Out, error) {
	actorID, err := requireUser(ctx)
	if err != nil {
		return nil, err
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	now := d.groupCallClockNow()
	scheduleDate, _ := req.GetScheduleDate()
	if scheduleDate < 0 || (scheduleDate > 0 && scheduleDate <= now) {
		return nil, authErr(400, "SCHEDULE_DATE_INVALID")
	}
	if scheduleDate > now+8*24*3600 {
		return nil, authErr(400, "SCHEDULE_DATE_TOO_LATE")
	}
	chatID, ok := basicGroupPeerID(req.Peer)
	if !ok {
		return nil, authErr(400, "PEER_ID_INVALID")
	}
	group, members, err := st.GetBasicGroup(ctx, actorID, chatID)
	if err != nil {
		if errors.Is(err, database.ErrBasicGroupNotFound) || errors.Is(err, database.ErrBasicGroupNotMember) {
			return nil, authErr(400, "PEER_ID_INVALID")
		}
		return nil, authErr(500, "INTERNAL")
	}
	if !basicGroupMemberCan(group, members, actorID, database.BasicGroupBanViewMessages) {
		return nil, authErr(400, "PEER_ID_INVALID")
	}
	role := basicGroupMemberRole(members, actorID)
	if role != "owner" && role != "admin" {
		return nil, authErr(400, "CHAT_ADMIN_REQUIRED")
	}
	title, validTitle := normalizeGroupCallTitle(req.Title)
	if !validTitle {
		return nil, authErr(400, "TITLE_INVALID")
	}
	if title == "" {
		title = group.Title
	}
	if title == "" {
		return nil, authErr(400, "TITLE_INVALID")
	}
	id, err := randomPositiveInt64()
	if err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	accessHash, err := randomPositiveInt64()
	if err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	call, err := st.CreateGroupCall(ctx, database.GroupCall{
		ID:            id,
		AccessHash:    accessHash,
		ChatID:        chatID,
		CreatorUserID: actorID,
		Title:         title,
		RtmpStream:    req.RtmpStream,
		JoinMuted:     req.RtmpStream,
		ScheduleDate:  scheduleDate,
		Version:       1,
		CreatedAt:     now,
	})
	if err != nil {
		return nil, groupCallErr(err)
	}
	action := database.ServiceActionGroupCall
	if scheduleDate > 0 {
		action = database.ServiceActionGroupCallScheduled
	}
	service, ptsByUser, svcErr := st.AddBasicGroupServiceMessagePayload(ctx, actorID, chatID, action, groupCallServicePayload(call, 0, scheduleDate, nil), now)
	if svcErr != nil {
		d.log.Warn("group call service message", "chat_id", chatID, "err", svcErr)
	} else {
		_ = st.SetGroupCallStartedMessageID(ctx, call.ID, service.ID)
	}
	group, members, err = st.GetBasicGroup(ctx, actorID, chatID)
	if err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	d.pushGroupCallUpdate(ctx, st, group, members, call)
	if service != nil {
		d.pushGroupCallServiceMessage(ctx, st, group, members, service, ptsByUser)
	}
	updates := []tg.UpdateClass{d.groupCallUpdateFor(chatID, call, actorID, true)}
	if service != nil {
		updates = append(updates, &tg.UpdateNewMessage{Message: d.messageTL(ctx, st, service, actorID), Pts: ptsByUser[actorID], PtsCount: 1})
	}
	out := d.groupCallUpdateContainer(ctx, st, group, members, actorID, updates, []int64{actorID})
	if service != nil {
		out.Date = service.Date
	}
	d.history.invalidate(actorID, chatID)
	d.dialogs.invalidate(actorID)
	return out, nil
}

func (d *Dispatcher) onPhoneJoinGroupCall(ctx context.Context, req *tg.PhoneJoinGroupCallRequest) (layerx.Out, error) {
	scope, err := d.groupCallScopeFrom(ctx, req.Call)
	if err != nil {
		return nil, err
	}
	if !scope.call.Active() {
		return nil, authErr(400, "GROUPCALL_ALREADY_DISCARDED")
	}
	if scope.call.RtmpStream {
		return d.joinRtmpGroupCall(ctx, scope, req)
	}
	joinAs := req.JoinAs
	if joinAs == nil {
		st, _ := authStore(d)
		if st != nil {
			joinAs = d.groupCallDefaultJoinAs(ctx, st, scope.userID, scope.call.ChatID)
		}
	}
	joinAsChatID, err := groupCallJoinAsChatID(scope, joinAs)
	if err != nil {
		return nil, err
	}
	offer, ssrc, err := parseGroupCallJoinPayload(req.Params.Data)
	if err != nil {
		return nil, authErr(400, "GROUPCALL_INVALID")
	}
	if max := d.groupCallMaxParticipants; max > 0 && scope.call.ParticipantsCount >= max {
		st, _ := authStore(d)
		if st != nil {
			if p, found, _ := st.GetGroupCallParticipant(ctx, scope.call.ID, scope.userID); !found || p.Left {
				return nil, authErr(403, "GROUPCALL_FORBIDDEN")
			}
		}
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	now := d.groupCallClockNow()
	var publicKey []byte
	if pk, ok := req.GetPublicKey(); ok {
		publicKey = append([]byte(nil), pk[:]...)
	}
	var joinBlock []byte
	if block, ok := req.GetBlock(); ok {
		joinBlock = append([]byte(nil), block...)
	}
	endpoint := groupCallEndpointID(sfu.EndpointMain, offer.AudioSSRC)
	videoState := participantVideoState{
		Endpoint:     endpoint,
		SourceGroups: groupCallSsrcGroupsFromOffer(offer),
		Active:       !req.VideoStopped && len(offer.SsrcGroups) > 0,
	}
	mut, err := st.JoinGroupCall(ctx, database.JoinGroupCallRequest{
		CallID:       scope.call.ID,
		UserID:       scope.userID,
		JoinAsChatID: joinAsChatID,
		SSRC:         ssrc,
		Muted:        req.Muted,
		IsAdmin:      scope.canManage(),
		VideoJSON:    encodeVideoState(videoState),
		PublicKey:    publicKey,
		JoinBlock:    joinBlock,
		Now:          now,
	})
	if err != nil {
		return nil, groupCallErr(err)
	}
	answer, err := d.sfuService().Join(ctx, scope.call.ID, scope.userID, sfu.EndpointMain, offer)
	if err != nil {
		_, _ = st.LeaveGroupCall(ctx, scope.call.ID, scope.userID, now)
		d.log.Warn("group call sfu join", "call_id", scope.call.ID, "err", err)
		return nil, authErr(500, "INTERNAL")
	}
	params, err := buildGroupCallConnectionParams(answer, endpoint)
	if err != nil {
		_ = d.sfuService().Leave(ctx, scope.call.ID, scope.userID, sfu.EndpointMain)
		_, _ = st.LeaveGroupCall(ctx, scope.call.ID, scope.userID, now)
		return nil, authErr(500, "INTERNAL")
	}
	var conferenceJoinBlock database.GroupCallChainBlock
	hasConferenceJoinBlock := false
	if mut.Call.Conference() && len(joinBlock) > 0 {
		block, err := st.AppendGroupCallChainBlock(ctx, database.GroupCallChainBlock{
			CallID:       scope.call.ID,
			SubChainID:   0,
			Offset:       -1,
			AuthorUserID: scope.userID,
			Block:        joinBlock,
			CreatedAt:    now,
		})
		if err != nil {
			_ = d.sfuService().Leave(ctx, scope.call.ID, scope.userID, sfu.EndpointMain)
			_, _ = st.LeaveGroupCall(ctx, scope.call.ID, scope.userID, now)
			return nil, groupCallErr(err)
		}
		conferenceJoinBlock = block
		hasConferenceJoinBlock = true
	}
	group := d.groupCallMutationFanout(ctx, st, scope.group, scope.members, mut)
	out := d.groupCallUpdateContainer(ctx, st, group, scope.members, scope.userID, []tg.UpdateClass{
		&tg.UpdateGroupCallParticipants{
			Call:         &tg.InputGroupCall{ID: mut.Call.ID, AccessHash: mut.Call.AccessHash},
			Participants: tgGroupCallParticipants([]database.GroupCallParticipant{mut.Participant}, scope.userID),
			Version:      mut.Call.Version,
		},
	}, []int64{scope.userID})
	out.Updates = append(out.Updates, &tg.UpdateGroupCallConnection{Params: tg.DataJSON{Data: params}})
	out.Updates = append(out.Updates, d.groupCallUpdateFor(scope.call.ChatID, mut.Call, scope.userID, scope.canManage()))
	if hasConferenceJoinBlock {
		nextOffset := conferenceJoinBlock.Offset + 1
		blocks := [][]byte{conferenceJoinBlock.Block}
		d.pushConferenceChainBlocks(ctx, st, mut.Call, conferenceJoinBlock.SubChainID, blocks, nextOffset)
		out.Updates = append(out.Updates, conferenceChainBlocksUpdate(mut.Call, conferenceJoinBlock.SubChainID, blocks, nextOffset))
	}
	return out, nil
}

func (d *Dispatcher) onPhoneLeaveGroupCall(ctx context.Context, req *tg.PhoneLeaveGroupCallRequest) (layerx.Out, error) {
	scope, err := d.groupCallScopeFrom(ctx, req.Call)
	if err != nil {
		return nil, err
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	now := d.groupCallClockNow()
	mut, err := st.LeaveGroupCall(ctx, scope.call.ID, scope.userID, now)
	if errors.Is(err, database.ErrGroupCallNotJoined) {
		return d.groupCallUpdateContainer(ctx, st, scope.group, scope.members, scope.userID,
			[]tg.UpdateClass{d.groupCallUpdateFor(scope.call.ChatID, scope.call, scope.userID, scope.canManage())},
			[]int64{scope.call.CreatorUserID}), nil
	}
	if err != nil {
		return nil, groupCallErr(err)
	}
	_ = d.sfuService().Leave(ctx, scope.call.ID, scope.userID, sfu.EndpointMain)
	if mut.Call.Conference() && !mut.Call.Active() {
		_ = d.sfuService().CloseRoom(ctx, mut.Call.ID)
	}
	group := d.groupCallMutationFanout(ctx, st, scope.group, scope.members, mut)
	out := d.groupCallUpdateContainer(ctx, st, group, scope.members, scope.userID, []tg.UpdateClass{
		&tg.UpdateGroupCallParticipants{
			Call:         &tg.InputGroupCall{ID: mut.Call.ID, AccessHash: mut.Call.AccessHash},
			Participants: tgGroupCallParticipants([]database.GroupCallParticipant{mut.Participant}, scope.userID),
			Version:      mut.Call.Version,
		},
	}, []int64{scope.userID})
	if mut.Call.Conference() && !mut.Call.Active() {
		out.Updates = append(out.Updates, d.groupCallUpdateFor(0, mut.Call, scope.userID, scope.userID == mut.Call.CreatorUserID))
	}
	return out, nil
}

func (d *Dispatcher) onPhoneDiscardGroupCall(ctx context.Context, in tg.InputGroupCallClass) (layerx.Out, error) {
	scope, err := d.groupCallScopeFrom(ctx, in)
	if err != nil {
		return nil, err
	}
	if !scope.canManage() {
		return nil, authErr(400, "CHAT_ADMIN_REQUIRED")
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	now := d.groupCallClockNow()
	call, _, err := st.DiscardGroupCall(ctx, scope.call.ID, now)
	if err != nil {
		return nil, groupCallErr(err)
	}
	_ = d.sfuService().CloseRoom(ctx, call.ID)
	if call.Conference() {
		d.pushConferenceGroupCallUpdate(ctx, st, call)
		return d.groupCallUpdateContainer(ctx, st, nil, nil, scope.userID,
			[]tg.UpdateClass{d.groupCallUpdateFor(0, call, scope.userID, true)},
			[]int64{scope.userID, call.CreatorUserID}), nil
	}
	if call.RtmpStream && d.liveStreams != nil {
		d.liveStreams.DropChannel(scope.call.ChatID)
	}
	group, members, err := st.GetBasicGroup(ctx, scope.userID, scope.call.ChatID)
	if err != nil {
		return nil, authErr(500, "INTERNAL")
	}
	service, ptsByUser, svcErr := st.AddBasicGroupServiceMessagePayload(ctx, scope.userID, scope.call.ChatID,
		database.ServiceActionGroupCall, groupCallServicePayload(call, call.Duration, 0, nil), now)
	if svcErr != nil {
		d.log.Warn("group call ended service message", "chat_id", scope.call.ChatID, "err", svcErr)
	}
	d.pushGroupCallUpdate(ctx, st, group, members, call)
	d.pushGroupCallChatState(ctx, st, group, members)
	if service != nil {
		d.pushGroupCallServiceMessage(ctx, st, group, members, service, ptsByUser)
	}
	updates := []tg.UpdateClass{d.groupCallUpdateFor(scope.call.ChatID, call, scope.userID, true)}
	if service != nil {
		updates = append(updates, &tg.UpdateNewMessage{Message: d.messageTL(ctx, st, service, scope.userID), Pts: ptsByUser[scope.userID], PtsCount: 1})
	}
	out := d.groupCallUpdateContainer(ctx, st, group, members, scope.userID, updates, []int64{scope.userID})
	if service != nil {
		out.Date = service.Date
	}
	d.history.invalidate(scope.userID, scope.call.ChatID)
	d.dialogs.invalidate(scope.userID)
	return out, nil
}

func (d *Dispatcher) onPhoneGetGroupCall(ctx context.Context, req *tg.PhoneGetGroupCallRequest) (layerx.Out, error) {
	scope, err := d.groupCallScopeFrom(ctx, req.Call)
	if err != nil {
		return nil, err
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	limit := req.Limit
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	page, err := st.ListGroupCallParticipants(ctx, scope.call.ID, "", limit)
	if err != nil {
		return nil, groupCallErr(err)
	}
	userIDs := make([]int64, 0, len(page.Participants)+1)
	userIDs = append(userIDs, scope.call.CreatorUserID)
	for _, p := range page.Participants {
		userIDs = append(userIDs, p.UserID)
	}
	call := d.applyGroupCallScheduleSubscription(ctx, st, scope.call, scope.userID)
	chats := []tg.ChatClass{}
	if scope.group != nil {
		chats = append(chats, d.groupCallChatForViewer(scope.group, scope.members, scope.userID))
	}
	return &tg.PhoneGroupCall{
		Call:                   d.tgGroupCall(call, scope.userID, scope.canManage()),
		Participants:           tgGroupCallParticipants(page.Participants, scope.userID),
		ParticipantsNextOffset: page.NextOffset,
		Chats:                  chats,
		Users:                  d.groupCallUsers(ctx, st, scope.userID, userIDs),
	}, nil
}

func (d *Dispatcher) onPhoneGetGroupParticipants(ctx context.Context, req *tg.PhoneGetGroupParticipantsRequest) (layerx.Out, error) {
	scope, err := d.groupCallScopeFrom(ctx, req.Call)
	if err != nil {
		return nil, err
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	limit := req.Limit
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	page, err := st.ListGroupCallParticipants(ctx, scope.call.ID, req.Offset, limit)
	if err != nil {
		return nil, groupCallErr(err)
	}
	userIDs := make([]int64, 0, len(page.Participants)+1)
	userIDs = append(userIDs, scope.call.CreatorUserID)
	for _, p := range page.Participants {
		userIDs = append(userIDs, p.UserID)
	}
	chats := []tg.ChatClass{}
	if scope.group != nil {
		chats = append(chats, d.groupCallChatForViewer(scope.group, scope.members, scope.userID))
	}
	return &tg.PhoneGroupParticipants{
		Count:        page.Count,
		Participants: tgGroupCallParticipants(page.Participants, scope.userID),
		NextOffset:   page.NextOffset,
		Chats:        chats,
		Users:        d.groupCallUsers(ctx, st, scope.userID, userIDs),
		Version:      page.Version,
	}, nil
}

func (d *Dispatcher) onPhoneCheckGroupCall(ctx context.Context, req *tg.PhoneCheckGroupCallRequest) (layerx.Out, error) {
	scope, err := d.groupCallScopeFrom(ctx, req.Call)
	if err != nil {
		return nil, err
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	now := d.groupCallClockNow()
	active, joined, err := st.TouchParticipant(ctx, scope.call.ID, scope.userID, now)
	if err != nil {
		return nil, groupCallErr(err)
	}
	if !joined {
		return groupCallSourceVector{}, nil
	}
	activeSet := make(map[int]struct{}, len(active))
	for _, ssrc := range active {
		activeSet[int(int32(uint32(ssrc)))] = struct{}{}
	}
	if p, found, err := st.GetGroupCallParticipant(ctx, scope.call.ID, scope.userID); err == nil && found && !p.Left {
		if state, ok := decodeVideoState(p.PresentationJSON); ok && state.Active {
			if state.AudioSource != 0 {
				activeSet[int(int32(uint32(state.AudioSource)))] = struct{}{}
			}
			for _, g := range state.SourceGroups {
				for _, src := range g.Sources {
					activeSet[int(int32(uint32(src)))] = struct{}{}
				}
			}
		}
	}
	out := make([]int, 0, len(req.Sources))
	for _, src := range req.Sources {
		if _, ok := activeSet[src]; ok {
			out = append(out, src)
		}
	}
	return groupCallSourceVector(out), nil
}

// groupCallSourceVector encodes a vector of TL int values (phone.checkGroupCall result).
type groupCallSourceVector []int

func (v groupCallSourceVector) Encode(b *bin.Buffer) error {
	b.PutVectorHeader(len(v))
	for _, src := range v {
		b.PutInt(src)
	}
	return nil
}

func (groupCallSourceVector) Decode(*bin.Buffer) error {
	return errors.New("rpc: groupCallSourceVector decode")
}

func (v groupCallSourceVector) EncodeResult(c layerx.Call, out *bin.Buffer) error {
	plan := c.ResultPlan()
	prim, ok := plan.Prim()
	if !plan.Valid() || plan.Kind() != layerx.ResultVectorPrimitive || !ok || prim != layerx.PrimitiveInt {
		return layerx.ErrMismatch
	}
	return v.Encode(out)
}
