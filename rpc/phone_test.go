package rpc

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
	"github.com/Monster-Box/Baigram/phone"
	gotdmt "github.com/gotd/td/mt"
)

type phonePushRecord struct {
	userID     int64
	authKeyHex string
	sessionID  int64
	obj        bin.Object
}

type phonePushLog struct {
	mu      sync.Mutex
	user    []phonePushRecord
	session []phonePushRecord
	except  []phonePushRecord
}

func (l *phonePushLog) add(list *[]phonePushRecord, rec phonePushRecord) {
	l.mu.Lock()
	*list = append(*list, rec)
	l.mu.Unlock()
}

func (l *phonePushLog) reset() {
	l.mu.Lock()
	l.user = nil
	l.session = nil
	l.except = nil
	l.mu.Unlock()
}

func (l *phonePushLog) snapshot(list *[]phonePushRecord) []phonePushRecord {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]phonePushRecord(nil), *list...)
}

func (l *phonePushLog) userPushes() []phonePushRecord {
	return l.snapshot(&l.user)
}

func (l *phonePushLog) sessionPushes() []phonePushRecord {
	return l.snapshot(&l.session)
}

func (l *phonePushLog) exceptPushes() []phonePushRecord {
	return l.snapshot(&l.except)
}

func enablePhoneRelay(t *testing.T, env *phoneTestEnv) {
	t.Helper()
	relay, err := phone.NewRelay(phone.RelayConfig{
		ListenPort:   0,
		PublicIP:     "127.0.0.1",
		MinRelayPort: 12500,
		MaxRelayPort: 12999,
	})
	if err != nil {
		t.Fatalf("start relay: %v", err)
	}
	t.Cleanup(func() { _ = relay.Stop() })
	env.d.SetPhoneService(phone.NewCallService(phone.Config{}, phone.UseRelay(relay)))
}

type phoneTestEnv struct {
	t      *testing.T
	st     *database.Store
	d      *Dispatcher
	log    *phonePushLog
	caller *database.User
	callee *database.User
	other  *database.User

	callerSess  *mtp.Session
	callerOther *mtp.Session
	calleeSess  *mtp.Session
	calleeOther *mtp.Session
	otherSess   *mtp.Session
}

const (
	phoneTestCallerSession = int64(101)
	phoneTestCallerOther   = int64(102)
	phoneTestCalleeSession = int64(202)
	phoneTestCalleeOther   = int64(203)
	phoneTestOtherSession  = int64(303)
)

func newPhoneTestEnv(t *testing.T) *phoneTestEnv {
	t.Helper()
	st := openTestStore(t)
	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetStore(st)
	log := &phonePushLog{}
	d.SetPusher(func(userID int64, obj bin.Object) int {
		log.add(&log.user, phonePushRecord{userID: userID, obj: obj})
		return 1
	})
	d.SetSessionPusher(func(userID int64, authKeyHex string, sessionID int64, obj bin.Object) int {
		log.add(&log.session, phonePushRecord{userID: userID, authKeyHex: authKeyHex, sessionID: sessionID, obj: obj})
		return 1
	})
	d.SetSessionExcluder(func(userID int64, authKeyHex string, sessionID int64, obj bin.Object) int {
		log.add(&log.except, phonePushRecord{userID: userID, authKeyHex: authKeyHex, sessionID: sessionID, obj: obj})
		return 1
	})
	env := &phoneTestEnv{
		t:      t,
		st:     st,
		d:      d,
		log:    log,
		caller: newTestUser(t, st, "PCaller"),
		callee: newTestUser(t, st, "PCallee"),
		other:  newTestUser(t, st, "POther"),
	}
	env.callerSess = authorizedTestSession(t, d, env.caller.ID)
	env.callerOther = authorizedTestSession(t, d, env.caller.ID)
	env.calleeSess = authorizedTestSession(t, d, env.callee.ID)
	env.calleeOther = authorizedTestSession(t, d, env.callee.ID)
	env.otherSess = authorizedTestSession(t, d, env.other.ID)
	return env
}

func phoneTestAuthKeyHex(sess *mtp.Session) string {
	if sess == nil || sess.AuthKey == nil {
		return ""
	}
	return sess.AuthKey.AuthKeyIDHex()
}

func callPhoneRPC(t *testing.T, d *Dispatcher, sess *mtp.Session, sessionID int64, req bin.Object) (layerx.Out, error) {
	t.Helper()
	var b bin.Buffer
	if err := req.Encode(&b); err != nil {
		t.Fatalf("encode request: %v", err)
	}
	taken, err := d.table.TakeOpt(layerx.L228, &b, layerx.Opts{})
	if err != nil {
		t.Fatalf("take request: %v", err)
	}
	ctx := withRPCSession(context.Background(), sess)
	ctx = withPresenceSession(ctx, sess, &mtp.Envelope{SessionID: sessionID})
	return d.table.Serve(ctx, taken)
}

func mustPhoneRPC(t *testing.T, d *Dispatcher, sess *mtp.Session, sessionID int64, req bin.Object) layerx.Out {
	t.Helper()
	out, err := callPhoneRPC(t, d, sess, sessionID, req)
	if err != nil {
		t.Fatalf("rpc %T: %v", req, err)
	}
	return out
}

func requirePhoneRPCError(t *testing.T, err error, code int, message string) {
	t.Helper()
	var rpcErr *tgerr.Error
	if !errors.As(err, &rpcErr) {
		t.Fatalf("error=%v, want rpc error %d %s", err, code, message)
	}
	if int(rpcErr.Code) != code || rpcErr.Message != message {
		t.Fatalf("error=%d %s, want %d %s", rpcErr.Code, rpcErr.Message, code, message)
	}
}

func phoneTestProtocol(versions ...string) tg.PhoneCallProtocol {
	if len(versions) == 0 {
		versions = []string{"11.0.0", "9.0.0"}
	}
	p := tg.PhoneCallProtocol{
		MinLayer:        65,
		MaxLayer:        92,
		LibraryVersions: append([]string(nil), versions...),
	}
	p.SetUDPP2P(true)
	p.SetUDPReflector(true)
	return p
}

func phoneTestGA(seed byte) (ga, hash []byte) {
	ga = make([]byte, 256)
	for i := range ga {
		ga[i] = byte(int(seed) + i)
	}
	sum := sha256.Sum256(ga)
	return ga, sum[:]
}

func phoneTestGB(seed byte) []byte {
	gb := make([]byte, 256)
	for i := range gb {
		gb[i] = byte(int(seed)*3 + i + 1)
	}
	return gb
}

func phoneCallFromPush(t *testing.T, rec phonePushRecord) tg.PhoneCallClass {
	t.Helper()
	updates, ok := rec.obj.(*tg.Updates)
	if !ok {
		t.Fatalf("push obj is %T, want *tg.Updates", rec.obj)
	}
	for _, u := range updates.Updates {
		if v, ok := u.(*tg.UpdatePhoneCall); ok {
			return v.PhoneCall
		}
	}
	t.Fatalf("push has no updatePhoneCall: %#v", updates.Updates)
	return nil
}

func phoneCallPushes(records []phonePushRecord) []phonePushRecord {
	out := make([]phonePushRecord, 0, len(records))
	for _, rec := range records {
		updates, ok := rec.obj.(*tg.Updates)
		if !ok {
			continue
		}
		for _, u := range updates.Updates {
			if _, ok := u.(*tg.UpdatePhoneCall); ok {
				out = append(out, rec)
				break
			}
		}
	}
	return out
}

func (e *phoneTestEnv) request(callerSess *mtp.Session, callerSessionID int64, callee *database.User, randomID int, gaHash []byte, video bool) *tg.PhoneCallWaiting {
	e.t.Helper()
	out := mustPhoneRPC(e.t, e.d, callerSess, callerSessionID, &tg.PhoneRequestCallRequest{
		Video:    video,
		UserID:   &tg.InputUser{UserID: callee.ID, AccessHash: callee.AccessHash},
		RandomID: randomID,
		GAHash:   gaHash,
		Protocol: phoneTestProtocol(),
	})
	res, ok := out.(*tg.PhonePhoneCall)
	if !ok {
		e.t.Fatalf("requestCall returned %T", out)
	}
	waiting, ok := res.PhoneCall.(*tg.PhoneCallWaiting)
	if !ok {
		e.t.Fatalf("requestCall phoneCall=%T, want waiting", res.PhoneCall)
	}
	if len(res.Users) != 2 {
		e.t.Fatalf("requestCall users=%d, want 2", len(res.Users))
	}
	return waiting
}

func TestPhoneCallHappyPath(t *testing.T) {
	env := newPhoneTestEnv(t)
	enablePhoneRelay(t, env)
	ctx := context.Background()
	if err := env.st.UpsertContact(ctx, env.caller.ID, env.callee.ID, "C", "", int(time.Now().Unix())); err != nil {
		t.Fatal(err)
	}
	if err := env.st.UpsertContact(ctx, env.callee.ID, env.caller.ID, "C", "", int(time.Now().Unix())); err != nil {
		t.Fatal(err)
	}
	ga, gaHash := phoneTestGA(3)
	gb := phoneTestGB(7)

	waiting := env.request(env.callerSess, phoneTestCallerSession, env.callee, 42, gaHash, true)
	if waiting.Video != true || waiting.AdminID != env.caller.ID || waiting.ParticipantID != env.callee.ID {
		t.Fatalf("waiting call=%+v", waiting)
	}
	callID, accessHash := waiting.ID, waiting.AccessHash

	pushes := phoneCallPushes(env.log.userPushes())
	if len(pushes) != 1 || pushes[0].userID != env.callee.ID {
		t.Fatalf("request pushes=%+v, want one to callee", env.log.userPushes())
	}
	requested, ok := phoneCallFromPush(t, pushes[0]).(*tg.PhoneCallRequested)
	if !ok {
		t.Fatalf("callee push=%T, want requested", phoneCallFromPush(t, pushes[0]))
	}
	if string(requested.GAHash) != string(gaHash) || !requested.Video {
		t.Fatalf("requested payload=%+v", requested)
	}
	env.log.reset()

	out := mustPhoneRPC(t, env.d, env.calleeSess, phoneTestCalleeSession, &tg.PhoneReceivedCallRequest{
		Peer: tg.InputPhoneCall{ID: callID, AccessHash: accessHash},
	})
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("receivedCall returned %T", out)
	}
	sessionPushes := env.log.sessionPushes()
	if len(sessionPushes) != 1 {
		t.Fatalf("receivedCall session pushes=%+v", sessionPushes)
	}
	if sessionPushes[0].userID != env.caller.ID || sessionPushes[0].authKeyHex != phoneTestAuthKeyHex(env.callerSess) || sessionPushes[0].sessionID != phoneTestCallerSession {
		t.Fatalf("receivedCall target=%+v", sessionPushes[0])
	}
	ringing, ok := phoneCallFromPush(t, sessionPushes[0]).(*tg.PhoneCallWaiting)
	if !ok || ringing.ReceiveDate == 0 {
		t.Fatalf("caller ringing push=%+v", phoneCallFromPush(t, sessionPushes[0]))
	}
	env.log.reset()

	if _, err := callPhoneRPC(t, env.d, env.calleeOther, phoneTestCalleeOther, &tg.PhoneReceivedCallRequest{
		Peer: tg.InputPhoneCall{ID: callID, AccessHash: accessHash},
	}); err != nil {
		t.Fatalf("duplicate receivedCall: %v", err)
	}
	if len(env.log.sessionPushes()) != 0 {
		t.Fatalf("duplicate receivedCall pushed again: %+v", env.log.sessionPushes())
	}

	acceptOut := mustPhoneRPC(t, env.d, env.calleeSess, phoneTestCalleeSession, &tg.PhoneAcceptCallRequest{
		Peer:     tg.InputPhoneCall{ID: callID, AccessHash: accessHash},
		GB:       gb,
		Protocol: phoneTestProtocol(),
	})
	acceptRes, ok := acceptOut.(*tg.PhonePhoneCall)
	if !ok {
		t.Fatalf("acceptCall returned %T", acceptOut)
	}
	if _, ok := acceptRes.PhoneCall.(*tg.PhoneCallWaiting); !ok {
		t.Fatalf("acceptCall callee view=%T, want waiting", acceptRes.PhoneCall)
	}
	userPushes := phoneCallPushes(env.log.userPushes())
	if len(userPushes) != 1 || userPushes[0].userID != env.caller.ID {
		t.Fatalf("accept user pushes=%+v", userPushes)
	}
	accepted, ok := phoneCallFromPush(t, userPushes[0]).(*tg.PhoneCallAccepted)
	if !ok || string(accepted.GB) != string(gb) {
		t.Fatalf("accept caller push=%T", phoneCallFromPush(t, userPushes[0]))
	}
	if len(accepted.Protocol.LibraryVersions) != 1 || accepted.Protocol.LibraryVersions[0] != "9.0.0" {
		t.Fatalf("negotiated versions=%v", accepted.Protocol.LibraryVersions)
	}
	exceptPushes := env.log.exceptPushes()
	if len(exceptPushes) != 1 || exceptPushes[0].userID != env.callee.ID || exceptPushes[0].sessionID != phoneTestCalleeSession {
		t.Fatalf("stop ringing pushes=%+v", exceptPushes)
	}
	stop, ok := phoneCallFromPush(t, exceptPushes[0]).(*tg.PhoneCallDiscarded)
	if !ok {
		t.Fatalf("stop ringing payload=%T", phoneCallFromPush(t, exceptPushes[0]))
	}
	if _, hasReason := stop.GetReason(); hasReason || stop.NeedRating || stop.NeedDebug {
		t.Fatalf("stop ringing payload flags: %+v", stop)
	}
	env.log.reset()

	confirmOut := mustPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneConfirmCallRequest{
		Peer:           tg.InputPhoneCall{ID: callID, AccessHash: accessHash},
		GA:             ga,
		KeyFingerprint: 0xCAFE,
		Protocol:       phoneTestProtocol(),
	})
	confirmRes, ok := confirmOut.(*tg.PhonePhoneCall)
	if !ok {
		t.Fatalf("confirmCall returned %T", confirmOut)
	}
	callerView, ok := confirmRes.PhoneCall.(*tg.PhoneCall)
	if !ok || string(callerView.GAOrB) != string(gb) || !callerView.P2PAllowed {
		t.Fatalf("confirm caller view=%T %+v", confirmRes.PhoneCall, confirmRes.PhoneCall)
	}
	if len(callerView.Connections) != 2 {
		t.Fatalf("connections=%d, want 2", len(callerView.Connections))
	}
	stun, ok := callerView.Connections[0].(*tg.PhoneConnectionWebrtc)
	if !ok || !stun.Stun || stun.Turn {
		t.Fatalf("connection[0]=%T %+v", callerView.Connections[0], callerView.Connections[0])
	}
	turnConn, ok := callerView.Connections[1].(*tg.PhoneConnectionWebrtc)
	if !ok || !turnConn.Turn || turnConn.Stun || !strings.HasSuffix(turnConn.Username, ":"+formatUserID(env.caller.ID)) {
		t.Fatalf("connection[1]=%T %+v", callerView.Connections[1], callerView.Connections[1])
	}
	userPushes = phoneCallPushes(env.log.userPushes())
	if len(userPushes) != 1 || userPushes[0].userID != env.callee.ID {
		t.Fatalf("confirm pushes=%+v", userPushes)
	}
	calleeView, ok := phoneCallFromPush(t, userPushes[0]).(*tg.PhoneCall)
	if !ok || string(calleeView.GAOrB) != string(ga) || calleeView.KeyFingerprint != 0xCAFE {
		t.Fatalf("confirm callee push=%T", phoneCallFromPush(t, userPushes[0]))
	}
	if len(calleeView.Connections) != 2 {
		t.Fatalf("callee connections=%d, want 2", len(calleeView.Connections))
	}
	calleeTurn, ok := calleeView.Connections[1].(*tg.PhoneConnectionWebrtc)
	if !ok || !calleeTurn.Turn || !strings.HasSuffix(calleeTurn.Username, ":"+formatUserID(env.callee.ID)) {
		t.Fatalf("callee connection[1]=%T %+v", calleeView.Connections[1], calleeView.Connections[1])
	}
	if calleeTurn.Username == turnConn.Username || calleeTurn.Password == turnConn.Password {
		t.Fatalf("caller and callee must not share TURN credentials: caller=%+v callee=%+v", turnConn, calleeTurn)
	}
	env.log.reset()

	if _, err := callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneSendSignalingDataRequest{
		Peer: tg.InputPhoneCall{ID: callID, AccessHash: accessHash},
		Data: []byte("sdp-offer"),
	}); err != nil {
		t.Fatalf("sendSignalingData caller: %v", err)
	}
	sessionPushes = env.log.sessionPushes()
	if len(sessionPushes) != 1 || sessionPushes[0].authKeyHex != phoneTestAuthKeyHex(env.calleeSess) || sessionPushes[0].sessionID != phoneTestCalleeSession {
		t.Fatalf("signaling push=%+v", sessionPushes)
	}
	sigUpdates, ok := sessionPushes[0].obj.(*tg.Updates)
	if !ok {
		t.Fatalf("signaling obj=%T", sessionPushes[0].obj)
	}
	sig, ok := sigUpdates.Updates[0].(*tg.UpdatePhoneCallSignalingData)
	if !ok || sig.PhoneCallID != callID || string(sig.Data) != "sdp-offer" {
		t.Fatalf("signaling payload=%+v", sigUpdates.Updates[0])
	}
	env.log.reset()

	if _, err := callPhoneRPC(t, env.d, env.calleeSess, phoneTestCalleeSession, &tg.PhoneSendSignalingDataRequest{
		Peer: tg.InputPhoneCall{ID: callID, AccessHash: accessHash},
		Data: []byte("sdp-answer"),
	}); err != nil {
		t.Fatalf("sendSignalingData callee: %v", err)
	}
	sessionPushes = env.log.sessionPushes()
	if len(sessionPushes) != 1 || sessionPushes[0].authKeyHex != phoneTestAuthKeyHex(env.callerSess) || sessionPushes[0].sessionID != phoneTestCallerSession {
		t.Fatalf("reverse signaling push=%+v", sessionPushes)
	}
	env.log.reset()

	calleeState := mustPhoneRPC(t, env.d, env.calleeSess, phoneTestCalleeSession, &tg.UpdatesGetStateRequest{}).(*tg.UpdatesState)
	discardOut := mustPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneDiscardCallRequest{
		Peer:     tg.InputPhoneCall{ID: callID, AccessHash: accessHash},
		Duration: 42,
		Reason:   &tg.PhoneCallDiscardReasonHangup{},
	})
	upd, ok := discardOut.(*tg.Updates)
	if !ok || len(upd.Updates) != 1 {
		t.Fatalf("discard result=%T", discardOut)
	}
	discarded, ok := upd.Updates[0].(*tg.UpdatePhoneCall).PhoneCall.(*tg.PhoneCallDiscarded)
	if !ok {
		t.Fatalf("discard payload=%T", upd.Updates[0])
	}
	if d, _ := discarded.GetDuration(); d != 42 {
		t.Fatalf("discard duration=%d", d)
	}
	if !discarded.NeedRating || discarded.NeedDebug {
		t.Fatalf("answered discard need flags=%v/%v", discarded.NeedRating, discarded.NeedDebug)
	}
	exceptPushes = env.log.exceptPushes()
	if len(exceptPushes) != 2 || exceptPushes[0].userID != env.caller.ID || exceptPushes[1].userID != env.callee.ID {
		t.Fatalf("discard except pushes=%+v", exceptPushes)
	}
	if len(phoneCallPushes(env.log.userPushes())) != 0 {
		t.Fatalf("discard should push through except hook, got user pushes %+v", env.log.userPushes())
	}

	msg, err := phoneLatestServiceMessage(t, env.st, env.caller.ID, env.callee.ID)
	if err != nil {
		t.Fatalf("service message: %v", err)
	}
	action := env.d.serviceActionTL(ctx, env.st, msg, env.caller.ID)
	callAction, ok := action.(*tg.MessageActionPhoneCall)
	if !ok {
		t.Fatalf("service action=%T", action)
	}
	if callAction.CallID != callID {
		t.Fatalf("service action callID=%d want %d", callAction.CallID, callID)
	}
	if _, ok := callAction.Reason.(*tg.PhoneCallDiscardReasonHangup); !ok {
		t.Fatalf("service action reason=%T", callAction.Reason)
	}
	if d, _ := callAction.GetDuration(); d != 42 {
		t.Fatalf("service action duration=%d", d)
	}
	if !callAction.Video {
		t.Fatal("service action must be video")
	}
	waitForCondition(t, 2*time.Second, func() bool {
		seen := make(map[int64]bool, 2)
		for _, rec := range env.log.userPushes() {
			updates, ok := rec.obj.(*tg.Updates)
			if !ok {
				continue
			}
			for _, u := range updates.Updates {
				nm, ok := u.(*tg.UpdateNewMessage)
				if !ok {
					continue
				}
				svc, ok := nm.Message.(*tg.MessageService)
				if !ok {
					continue
				}
				if _, ok := svc.Action.(*tg.MessageActionPhoneCall); ok {
					seen[rec.userID] = true
				}
			}
		}
		return seen[env.caller.ID] && seen[env.callee.ID]
	})
	histOut := mustPhoneRPC(t, env.d, env.calleeSess, phoneTestCalleeSession, &tg.MessagesGetHistoryRequest{
		Peer:  inputPeerOf(env.caller),
		Limit: 10,
	})
	historySlice, ok := histOut.(*tg.MessagesMessagesSlice)
	if !ok {
		t.Fatalf("getHistory returned %T", histOut)
	}
	historyFound := false
	for _, item := range historySlice.Messages {
		svc, ok := item.(*tg.MessageService)
		if !ok {
			continue
		}
		act, ok := svc.Action.(*tg.MessageActionPhoneCall)
		if ok && act.CallID == callID {
			historyFound = true
		}
	}
	if !historyFound {
		t.Fatalf("getHistory did not return phone call service message: %#v", historySlice.Messages)
	}
	diffOut := mustPhoneRPC(t, env.d, env.calleeSess, phoneTestCalleeSession, &tg.UpdatesGetDifferenceRequest{Pts: calleeState.Pts})
	diff, ok := diffOut.(*tg.UpdatesDifference)
	if !ok {
		t.Fatalf("getDifference returned %T", diffOut)
	}
	diffFound := false
	for _, item := range diff.NewMessages {
		svc, ok := item.(*tg.MessageService)
		if !ok {
			continue
		}
		act, ok := svc.Action.(*tg.MessageActionPhoneCall)
		if ok && act.CallID == callID {
			diffFound = true
		}
	}
	if !diffFound {
		t.Fatalf("getDifference did not return phone call service message: %#v", diff.NewMessages)
	}

	env.log.reset()
	if _, err := callPhoneRPC(t, env.d, env.calleeSess, phoneTestCalleeSession, &tg.PhoneDiscardCallRequest{
		Peer:   tg.InputPhoneCall{ID: callID, AccessHash: accessHash},
		Reason: &tg.PhoneCallDiscardReasonBusy{},
	}); err != nil {
		t.Fatalf("idempotent discard: %v", err)
	}
	if len(env.log.exceptPushes()) != 0 || len(env.log.userPushes()) != 0 {
		t.Fatalf("idempotent discard re-pushed: except=%+v user=%+v", env.log.exceptPushes(), env.log.userPushes())
	}
}

func formatUserID(id int64) string {
	return strconvFormatInt(id)
}

func strconvFormatInt(v int64) string {
	if v == 0 {
		return "0"
	}
	neg := v < 0
	if neg {
		v = -v
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

func phoneLatestServiceMessage(t *testing.T, st *database.Store, fromID, toID int64) (*database.Message, error) {
	t.Helper()
	var id int64
	err := st.DB.QueryRowContext(context.Background(),
		`SELECT id FROM messages WHERE from_id=? AND to_id=? AND service_action=? ORDER BY id DESC LIMIT 1`,
		fromID, toID, phoneActionPhoneCall).Scan(&id)
	if err != nil {
		return nil, err
	}
	return st.GetMessageInConv(context.Background(), fromID, toID, id)
}

func TestPhoneCallCrossUserDenial(t *testing.T) {
	env := newPhoneTestEnv(t)
	ga, gaHash := phoneTestGA(5)
	gb := phoneTestGB(9)
	waiting := env.request(env.callerSess, phoneTestCallerSession, env.callee, 77, gaHash, false)
	peer := tg.InputPhoneCall{ID: waiting.ID, AccessHash: waiting.AccessHash}
	env.log.reset()

	_, err := callPhoneRPC(t, env.d, env.otherSess, phoneTestOtherSession, &tg.PhoneReceivedCallRequest{Peer: peer})
	requirePhoneRPCError(t, err, 400, "CALL_PEER_INVALID")
	_, err = callPhoneRPC(t, env.d, env.otherSess, phoneTestOtherSession, &tg.PhoneAcceptCallRequest{Peer: peer, GB: gb, Protocol: phoneTestProtocol()})
	requirePhoneRPCError(t, err, 400, "CALL_PEER_INVALID")
	_, err = callPhoneRPC(t, env.d, env.otherSess, phoneTestOtherSession, &tg.PhoneConfirmCallRequest{Peer: peer, GA: ga, Protocol: phoneTestProtocol()})
	requirePhoneRPCError(t, err, 400, "CALL_PEER_INVALID")
	_, err = callPhoneRPC(t, env.d, env.otherSess, phoneTestOtherSession, &tg.PhoneSendSignalingDataRequest{Peer: peer, Data: []byte("x")})
	requirePhoneRPCError(t, err, 400, "CALL_PEER_INVALID")
	_, err = callPhoneRPC(t, env.d, env.otherSess, phoneTestOtherSession, &tg.PhoneDiscardCallRequest{Peer: peer, Reason: &tg.PhoneCallDiscardReasonHangup{}})
	requirePhoneRPCError(t, err, 400, "CALL_PEER_INVALID")

	_, err = callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneAcceptCallRequest{Peer: peer, GB: gb, Protocol: phoneTestProtocol()})
	requirePhoneRPCError(t, err, 400, "CALL_PEER_INVALID")
	_, err = callPhoneRPC(t, env.d, env.calleeSess, phoneTestCalleeSession, &tg.PhoneConfirmCallRequest{Peer: peer, GA: ga, Protocol: phoneTestProtocol()})
	requirePhoneRPCError(t, err, 400, "CALL_PEER_INVALID")
	_, err = callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneReceivedCallRequest{Peer: peer})
	requirePhoneRPCError(t, err, 400, "CALL_PEER_INVALID")

	wrongHash := tg.InputPhoneCall{ID: waiting.ID, AccessHash: waiting.AccessHash + 1}
	_, err = callPhoneRPC(t, env.d, env.calleeSess, phoneTestCalleeSession, &tg.PhoneAcceptCallRequest{Peer: wrongHash, GB: gb, Protocol: phoneTestProtocol()})
	requirePhoneRPCError(t, err, 400, "CALL_PEER_INVALID")

	if len(env.log.userPushes()) != 0 || len(env.log.sessionPushes()) != 0 || len(env.log.exceptPushes()) != 0 {
		t.Fatalf("denied attempts pushed something: user=%+v session=%+v except=%+v", env.log.userPushes(), env.log.sessionPushes(), env.log.exceptPushes())
	}
	if _, err := callPhoneRPC(t, env.d, env.calleeSess, phoneTestCalleeSession, &tg.PhoneAcceptCallRequest{Peer: peer, GB: gb, Protocol: phoneTestProtocol()}); err != nil {
		t.Fatalf("legit accept after denied attempts: %v", err)
	}
}

func TestPhoneCallRequestAuthorizationAndValidation(t *testing.T) {
	env := newPhoneTestEnv(t)
	_, gaHash := phoneTestGA(11)
	ctx := context.Background()

	if err := env.st.SetPrivacyRules(ctx, env.callee.ID, database.PrivacyKeyPhoneCall, []database.PrivacyRule{{Kind: database.PrivacyDisallowAll}}); err != nil {
		t.Fatal(err)
	}
	env.d.invalidatePrivacy(env.callee.ID)
	_, err := callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneRequestCallRequest{
		UserID:   &tg.InputUser{UserID: env.callee.ID, AccessHash: env.callee.AccessHash},
		RandomID: 1,
		GAHash:   gaHash,
		Protocol: phoneTestProtocol(),
	})
	requirePhoneRPCError(t, err, 403, "USER_PRIVACY_RESTRICTED")

	if err := env.st.SetPrivacyRules(ctx, env.callee.ID, database.PrivacyKeyPhoneCall, []database.PrivacyRule{{Kind: database.PrivacyAllowAll}}); err != nil {
		t.Fatal(err)
	}
	env.d.invalidatePrivacy(env.callee.ID)

	_, err = callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneRequestCallRequest{
		UserID:   &tg.InputUser{UserID: env.caller.ID, AccessHash: env.caller.AccessHash},
		RandomID: 2,
		GAHash:   gaHash,
		Protocol: phoneTestProtocol(),
	})
	requirePhoneRPCError(t, err, 400, "USER_ID_INVALID")

	_, err = callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneRequestCallRequest{
		UserID:   &tg.InputUser{UserID: env.callee.ID, AccessHash: env.callee.AccessHash + 1},
		RandomID: 3,
		GAHash:   gaHash,
		Protocol: phoneTestProtocol(),
	})
	requirePhoneRPCError(t, err, 400, "USER_ID_INVALID")

	badProto := phoneTestProtocol("9.0.0")
	badProto.MinLayer, badProto.MaxLayer = 90, 80
	_, err = callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneRequestCallRequest{
		UserID:   &tg.InputUser{UserID: env.callee.ID, AccessHash: env.callee.AccessHash},
		RandomID: 4,
		GAHash:   gaHash,
		Protocol: badProto,
	})
	requirePhoneRPCError(t, err, 400, "CALL_PROTOCOL_LAYER_INVALID")

	oldProto := phoneTestProtocol("9.0.0")
	oldProto.MinLayer, oldProto.MaxLayer = 40, 64
	_, err = callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneRequestCallRequest{
		UserID:   &tg.InputUser{UserID: env.callee.ID, AccessHash: env.callee.AccessHash},
		RandomID: 5,
		GAHash:   gaHash,
		Protocol: oldProto,
	})
	requirePhoneRPCError(t, err, 400, "CALL_PROTOCOL_COMPAT_LAYER_INVALID")

	noFlags := tg.PhoneCallProtocol{MinLayer: 65, MaxLayer: 92, LibraryVersions: []string{"9.0.0"}}
	_, err = callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneRequestCallRequest{
		UserID:   &tg.InputUser{UserID: env.callee.ID, AccessHash: env.callee.AccessHash},
		RandomID: 6,
		GAHash:   gaHash,
		Protocol: noFlags,
	})
	requirePhoneRPCError(t, err, 400, "CALL_PROTOCOL_FLAGS_INVALID")

	noVersions := phoneTestProtocol()
	noVersions.LibraryVersions = nil
	_, err = callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneRequestCallRequest{
		UserID:   &tg.InputUser{UserID: env.callee.ID, AccessHash: env.callee.AccessHash},
		RandomID: 7,
		GAHash:   gaHash[:31],
		Protocol: noVersions,
	})
	requirePhoneRPCError(t, err, 400, "CALL_PROTOCOL_FLAGS_INVALID")

	svc := phone.NewCallService(phone.Config{UserCallLimit: 1})
	env.d.SetPhoneService(svc)
	env.request(env.callerSess, phoneTestCallerSession, env.callee, 8, gaHash, false)
	_, err = callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneRequestCallRequest{
		UserID:   &tg.InputUser{UserID: env.callee.ID, AccessHash: env.callee.AccessHash},
		RandomID: 9,
		GAHash:   gaHash,
		Protocol: phoneTestProtocol(),
	})
	requirePhoneRPCError(t, err, 400, "CALL_OCCUPY_FAILED")
}

func TestPhoneCallCloseAndMismatchFlow(t *testing.T) {
	env := newPhoneTestEnv(t)
	_, gaHash := phoneTestGA(13)
	gbZero := make([]byte, 256)
	waiting := env.request(env.callerSess, phoneTestCallerSession, env.callee, 21, gaHash, false)
	peer := tg.InputPhoneCall{ID: waiting.ID, AccessHash: waiting.AccessHash}

	_, err := callPhoneRPC(t, env.d, env.calleeSess, phoneTestCalleeSession, &tg.PhoneAcceptCallRequest{
		Peer: peer, GB: gbZero, Protocol: phoneTestProtocol(),
	})
	requirePhoneRPCError(t, err, 400, "CALL_PROTOCOL_FLAGS_INVALID")

	gb := phoneTestGB(5)
	if _, err := callPhoneRPC(t, env.d, env.calleeSess, phoneTestCalleeSession, &tg.PhoneAcceptCallRequest{
		Peer: peer, GB: gb, Protocol: phoneTestProtocol(),
	}); err != nil {
		t.Fatalf("accept: %v", err)
	}
	env.log.reset()

	wrongGA, _ := phoneTestGA(99)
	_, err = callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneConfirmCallRequest{
		Peer: peer, GA: wrongGA, KeyFingerprint: 1, Protocol: phoneTestProtocol(),
	})
	requirePhoneRPCError(t, err, 400, "CALL_PEER_INVALID")
	except := phoneCallPushes(env.log.exceptPushes())
	if len(except) != 2 {
		t.Fatalf("mismatch discard pushes=%+v", env.log.exceptPushes())
	}
	for _, rec := range except {
		view, ok := phoneCallFromPush(t, rec).(*tg.PhoneCallDiscarded)
		if !ok {
			t.Fatalf("mismatch push payload=%T", phoneCallFromPush(t, rec))
		}
		reason, ok := view.GetReason()
		if !ok {
			t.Fatalf("mismatch push missing reason")
		}
		if _, ok := reason.(*tg.PhoneCallDiscardReasonDisconnect); !ok {
			t.Fatalf("mismatch reason=%T, want disconnect", reason)
		}
	}
	if _, err := phoneLatestServiceMessage(t, env.st, env.caller.ID, env.callee.ID); err != nil {
		t.Fatalf("mismatch discard must record service message: %v", err)
	}
	env.log.reset()
	_, err = callPhoneRPC(t, env.d, env.calleeSess, phoneTestCalleeSession, &tg.PhoneDiscardCallRequest{
		Peer: peer, Reason: &tg.PhoneCallDiscardReasonHangup{},
	})
	if err != nil {
		t.Fatalf("discard terminal call: %v", err)
	}
}

func TestPhoneCallIdempotentRandomIDAndTooManySessions(t *testing.T) {
	env := newPhoneTestEnv(t)
	_, gaHash := phoneTestGA(17)
	first := env.request(env.callerSess, phoneTestCallerSession, env.callee, 55, gaHash, false)
	env.log.reset()
	second := env.request(env.callerSess, phoneTestCallerSession, env.callee, 55, gaHash, false)
	if first.ID != second.ID || first.AccessHash != second.AccessHash {
		t.Fatalf("idempotent request returned different calls: %+v vs %+v", first, second)
	}
	if len(phoneCallPushes(env.log.userPushes())) != 0 {
		t.Fatalf("idempotent requestCall must not re-ring callee: %+v", env.log.userPushes())
	}
}

func TestPhoneP2PGateAndTurnConnections(t *testing.T) {
	env := newPhoneTestEnv(t)
	ctx := context.Background()
	// default allow_all applies to everyone even without contacts
	if !env.d.phoneCallPrivacyP2P(ctx, env.st, env.caller.ID, env.callee.ID) {
		t.Fatal("default phone_p2p allow_all must allow P2P")
	}
	setP2P := func(userID int64, rules []database.PrivacyRule) {
		t.Helper()
		if err := env.st.SetPrivacyRules(ctx, userID, database.PrivacyKeyPhoneP2P, rules); err != nil {
			t.Fatal(err)
		}
		env.d.invalidatePrivacy(userID)
	}
	setP2P(env.callee.ID, []database.PrivacyRule{{Kind: database.PrivacyDisallowAll}})
	if env.d.phoneCallPrivacyP2P(ctx, env.st, env.caller.ID, env.callee.ID) {
		t.Fatal("callee disallow_all must deny P2P")
	}
	// disallow_all with caller in allow_users exception
	setP2P(env.callee.ID, []database.PrivacyRule{
		{Kind: database.PrivacyAllowUsers, UserIDs: []int64{env.caller.ID}},
		{Kind: database.PrivacyDisallowAll},
	})
	if !env.d.phoneCallPrivacyP2P(ctx, env.st, env.caller.ID, env.callee.ID) {
		t.Fatal("allow_users exception must allow P2P")
	}
	// allow_contacts only applies to callee's contacts
	setP2P(env.callee.ID, []database.PrivacyRule{{Kind: database.PrivacyAllowContacts}})
	if env.d.phoneCallPrivacyP2P(ctx, env.st, env.caller.ID, env.callee.ID) {
		t.Fatal("allow_contacts must deny non-contact")
	}
	if err := env.st.UpsertContact(ctx, env.callee.ID, env.caller.ID, "C", "", int(time.Now().Unix())); err != nil {
		t.Fatal(err)
	}
	env.d.invalidateContacts(env.callee.ID, env.caller.ID)
	if !env.d.phoneCallPrivacyP2P(ctx, env.st, env.caller.ID, env.callee.ID) {
		t.Fatal("allow_contacts must allow callee contact")
	}
	// both sides must allow
	setP2P(env.caller.ID, []database.PrivacyRule{{Kind: database.PrivacyDisallowAll}})
	if env.d.phoneCallPrivacyP2P(ctx, env.st, env.caller.ID, env.callee.ID) {
		t.Fatal("caller disallow_all must deny P2P")
	}
	setP2P(env.caller.ID, []database.PrivacyRule{{Kind: database.PrivacyAllowAll}})
	setP2P(env.callee.ID, []database.PrivacyRule{{Kind: database.PrivacyAllowAll}})
	env.d.SetCallForceRelay(true)
	if env.d.phoneCallPrivacyP2P(ctx, env.st, env.caller.ID, env.callee.ID) {
		t.Fatal("force relay must deny P2P")
	}
	env.d.SetCallForceRelay(false)
	if env.d.phoneCallPrivacyP2P(ctx, env.st, env.caller.ID, env.caller.ID) {
		t.Fatal("self call must deny P2P")
	}

	if conns := env.d.phoneRelayConnections(env.caller.ID); len(conns) != 0 {
		t.Fatalf("disabled turn connections=%+v", conns)
	}
	enablePhoneRelay(t, env)
	conns := env.d.phoneRelayConnections(env.caller.ID)
	if len(conns) != 2 || !conns[0].Stun || conns[0].Turn || !conns[1].Turn || conns[1].Stun {
		t.Fatalf("turn connections=%+v", conns)
	}
	if !strings.HasSuffix(conns[1].Username, ":"+formatUserID(env.caller.ID)) || conns[1].Password == "" {
		t.Fatalf("turn creds=%+v", conns[1])
	}
}

func TestPhoneExpiryRecordsMissedCall(t *testing.T) {
	env := newPhoneTestEnv(t)
	now := time.Now()
	clockFn := func() time.Time { return now }
	svc := phone.NewCallService(phone.Config{RingWindow: 10 * time.Second}, phone.UseClock(clockFn))
	env.d.SetPhoneService(svc)
	env.d.SetPhoneClock(clockFn)
	_, gaHash := phoneTestGA(23)
	waiting := env.request(env.callerSess, phoneTestCallerSession, env.callee, 91, gaHash, false)
	env.log.reset()

	now = now.Add(11 * time.Second)
	env.d.PhoneExpiryOnce(context.Background())
	expiredPushes := phoneCallPushes(env.log.userPushes())
	if len(expiredPushes) != 2 {
		t.Fatalf("expiry pushes=%+v", env.log.userPushes())
	}
	for _, rec := range expiredPushes {
		view, ok := phoneCallFromPush(t, rec).(*tg.PhoneCallDiscarded)
		if !ok {
			t.Fatalf("expiry payload=%T", phoneCallFromPush(t, rec))
		}
		reason, _ := view.GetReason()
		if _, ok := reason.(*tg.PhoneCallDiscardReasonMissed); !ok {
			t.Fatalf("expiry reason=%T, want missed", reason)
		}
	}
	msg, err := phoneLatestServiceMessage(t, env.st, env.caller.ID, env.callee.ID)
	if err != nil {
		t.Fatalf("expiry service message: %v", err)
	}
	action, ok := env.d.serviceActionTL(context.Background(), env.st, msg, env.caller.ID).(*tg.MessageActionPhoneCall)
	if !ok || action.CallID != waiting.ID {
		t.Fatalf("expiry action=%T", env.d.serviceActionTL(context.Background(), env.st, msg, env.caller.ID))
	}
	if _, ok := action.Reason.(*tg.PhoneCallDiscardReasonMissed); !ok {
		t.Fatalf("expiry action reason=%T", action.Reason)
	}

	ga, gaHash2 := phoneTestGA(29)
	gb := phoneTestGB(6)
	w2 := env.request(env.callerSess, phoneTestCallerSession, env.callee, 92, gaHash2, true)
	peer := tg.InputPhoneCall{ID: w2.ID, AccessHash: w2.AccessHash}
	if _, err := callPhoneRPC(t, env.d, env.calleeSess, phoneTestCalleeSession, &tg.PhoneAcceptCallRequest{Peer: peer, GB: gb, Protocol: phoneTestProtocol()}); err != nil {
		t.Fatal(err)
	}
	if _, err := callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneConfirmCallRequest{Peer: peer, GA: ga, Protocol: phoneTestProtocol()}); err != nil {
		t.Fatal(err)
	}
	env.log.reset()
	now = now.Add(2 * time.Minute)
	env.d.PhoneExpiryOnce(context.Background())
	if len(phoneCallPushes(env.log.userPushes())) != 0 {
		t.Fatalf("confirmed call must not expire: %+v", env.log.userPushes())
	}
}

func TestPhoneDhConfigSignalingLimitAndMisc(t *testing.T) {
	env := newPhoneTestEnv(t)
	out := mustPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.MessagesGetDhConfigRequest{Version: 0, RandomLength: 32})
	cfg, ok := out.(*tg.MessagesDhConfig)
	if !ok {
		t.Fatalf("getDhConfig=%T", out)
	}
	if cfg.G != 3 || cfg.Version != phone.CallDHVersion || len(cfg.P) != 256 || len(cfg.Random) != 32 {
		t.Fatalf("dh config invalid: g=%d version=%d p=%d random=%d", cfg.G, cfg.Version, len(cfg.P), len(cfg.Random))
	}
	out = mustPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.MessagesGetDhConfigRequest{Version: phone.CallDHVersion, RandomLength: 8})
	if _, ok := out.(*tg.MessagesDhConfigNotModified); !ok {
		t.Fatalf("cached getDhConfig=%T", out)
	}
	out = mustPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneGetCallConfigRequest{})
	if dj, ok := out.(*tg.DataJSON); !ok || dj.Data != "{}" {
		t.Fatalf("getCallConfig=%T", out)
	}
	out = mustPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneSaveCallDebugRequest{
		Peer: tg.InputPhoneCall{ID: 1, AccessHash: 2}, Debug: tg.DataJSON{Data: "{}"},
	})
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("saveCallDebug=%T", out)
	}
	_, err := callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneSetCallRatingRequest{
		Peer: tg.InputPhoneCall{ID: 1, AccessHash: 2}, Rating: 5,
	})
	requirePhoneRPCError(t, err, 400, "CALL_PEER_INVALID")

	_, gaHash := phoneTestGA(31)
	gb := phoneTestGB(8)
	w := env.request(env.callerSess, phoneTestCallerSession, env.callee, 101, gaHash, false)
	peer := tg.InputPhoneCall{ID: w.ID, AccessHash: w.AccessHash}
	if _, err := callPhoneRPC(t, env.d, env.calleeSess, phoneTestCalleeSession, &tg.PhoneAcceptCallRequest{Peer: peer, GB: gb, Protocol: phoneTestProtocol()}); err != nil {
		t.Fatal(err)
	}
	env.d.SetCallSignalingMaxBytes(8)
	_, err = callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneSendSignalingDataRequest{
		Peer: peer, Data: []byte("123456789"),
	})
	requirePhoneRPCError(t, err, 400, "DATA_INVALID")
	if _, err := callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneSendSignalingDataRequest{
		Peer: peer, Data: []byte("12345678"),
	}); err != nil {
		t.Fatalf("signaling at limit: %v", err)
	}

	env.d.SetCallForceRelay(true)
	_, err = callPhoneRPC(t, env.d, env.calleeSess, phoneTestCalleeSession, &tg.PhoneDiscardCallRequest{
		Peer: peer, Reason: &tg.PhoneCallDiscardReasonMigrateConferenceCall{Slug: "x"},
	})
	requirePhoneRPCError(t, err, 400, "GROUPCALL_INVALID")
}

func TestPhoneServiceActionRoundTrip(t *testing.T) {
	cases := []struct {
		reason phone.DiscardReason
		want   tg.PhoneCallDiscardReasonClass
		dur    int
		video  bool
	}{
		{phone.DiscardReasonMissed, &tg.PhoneCallDiscardReasonMissed{}, 0, false},
		{phone.DiscardReasonDisconnect, &tg.PhoneCallDiscardReasonDisconnect{}, 33, true},
		{phone.DiscardReasonHangup, &tg.PhoneCallDiscardReasonHangup{}, 600, true},
		{phone.DiscardReasonBusy, &tg.PhoneCallDiscardReasonBusy{}, 0, false},
		{phone.DiscardReasonMigrateConference, &tg.PhoneCallDiscardReasonMigrateConferenceCall{}, 9, true},
	}
	for _, tc := range cases {
		call := phone.Call{Video: tc.video, DiscardReason: tc.reason, Duration: tc.dur}
		action := decodePhoneCallServiceAction(encodePhoneCallServiceAction(call), 12345)
		if action.CallID != 12345 || action.Video != tc.video {
			t.Fatalf("round trip %s: %+v", tc.reason, action)
		}
		if got, ok := action.GetDuration(); tc.dur == 0 && ok || tc.dur > 0 && got != tc.dur {
			t.Fatalf("round trip %s duration=%d ok=%v want %d", tc.reason, got, ok, tc.dur)
		}
		gotReason, ok := action.GetReason()
		if !ok {
			t.Fatalf("round trip %s missing reason", tc.reason)
		}
		if gotReason.TypeName() != tc.want.TypeName() {
			t.Fatalf("round trip %s reason=%s want %s", tc.reason, gotReason.TypeName(), tc.want.TypeName())
		}
	}
}

func TestPhoneHandlersRequireLogin(t *testing.T) {
	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	out := callHandle(t, d, &mtp.Session{}, layerx.SymPhoneRequestCall, &tg.PhoneRequestCallRequest{
		UserID:   &tg.InputUser{UserID: 1, AccessHash: 1},
		RandomID: 1,
		GAHash:   make([]byte, 32),
		Protocol: phoneTestProtocol(),
	})
	if code := rpcErrorCode(out); code != 401 {
		t.Fatalf("unauth requestCall code=%d, want 401", code)
	}
	if msg := rpcErrorMessage(out); msg != "AUTH_KEY_UNREGISTERED" {
		t.Fatalf("unauth requestCall message=%q", msg)
	}
}

func TestPhoneConfirmRecomputesP2PPrivacy(t *testing.T) {
	env := newPhoneTestEnv(t)
	ctx := context.Background()
	now := int(time.Now().Unix())
	if err := env.st.UpsertContact(ctx, env.caller.ID, env.callee.ID, "C", "", now); err != nil {
		t.Fatal(err)
	}
	if err := env.st.UpsertContact(ctx, env.callee.ID, env.caller.ID, "C", "", now); err != nil {
		t.Fatal(err)
	}
	ga, gaHash := phoneTestGA(41)
	gb := phoneTestGB(11)
	waiting := env.request(env.callerSess, phoneTestCallerSession, env.callee, 501, gaHash, false)
	peer := tg.InputPhoneCall{ID: waiting.ID, AccessHash: waiting.AccessHash}
	if _, err := callPhoneRPC(t, env.d, env.calleeSess, phoneTestCalleeSession, &tg.PhoneAcceptCallRequest{
		Peer: peer, GB: gb, Protocol: phoneTestProtocol(),
	}); err != nil {
		t.Fatalf("accept: %v", err)
	}
	if err := env.st.SetPrivacyRules(ctx, env.callee.ID, database.PrivacyKeyPhoneP2P, []database.PrivacyRule{{Kind: database.PrivacyDisallowAll}}); err != nil {
		t.Fatal(err)
	}
	env.d.invalidatePrivacy(env.callee.ID)
	out := mustPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneConfirmCallRequest{
		Peer: peer, GA: ga, KeyFingerprint: 7, Protocol: phoneTestProtocol(),
	})
	res, ok := out.(*tg.PhonePhoneCall)
	if !ok {
		t.Fatalf("confirm returned %T", out)
	}
	view, ok := res.PhoneCall.(*tg.PhoneCall)
	if !ok {
		t.Fatalf("confirm phoneCall=%T", res.PhoneCall)
	}
	if view.P2PAllowed {
		t.Fatal("confirm must recompute phone_p2p privacy and deny P2P")
	}
}

func TestPhoneRequestCallRateLimited(t *testing.T) {
	env := newPhoneTestEnv(t)
	now := time.Unix(1700000000, 0)
	clockFn := func() time.Time { return now }
	env.d.SetPhoneClock(clockFn)
	svc := phone.NewCallService(phone.Config{UserCallLimit: 10}, phone.UseClock(clockFn))
	env.d.SetPhoneService(svc)
	env.d.SetCallRequestLimit(2, time.Minute)
	_, gaHash := phoneTestGA(43)
	send := func(randomID int) error {
		_, err := callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneRequestCallRequest{
			UserID:   &tg.InputUser{UserID: env.callee.ID, AccessHash: env.callee.AccessHash},
			RandomID: randomID,
			GAHash:   gaHash,
			Protocol: phoneTestProtocol(),
		})
		return err
	}
	if err := send(601); err != nil {
		t.Fatalf("request 1: %v", err)
	}
	if err := send(602); err != nil {
		t.Fatalf("request 2: %v", err)
	}
	err := send(603)
	requirePhoneRPCError(t, err, 420, "FLOOD_WAIT_60")
	now = now.Add(61 * time.Second)
	if err := send(604); err != nil {
		t.Fatalf("request after window: %v", err)
	}
}

func callPhoneHandle(t *testing.T, d *Dispatcher, sess *mtp.Session, sessionID int64, sym layerx.Sym, req bin.Object) layerx.Out {
	t.Helper()
	ctor, ok := layerx.Ctor(layerx.L228, sym)
	if !ok {
		t.Fatalf("no ctor for %s", layerx.SymName(sym))
	}
	var b bin.Buffer
	if err := req.Encode(&b); err != nil {
		t.Fatalf("encode %s: %v", layerx.SymName(sym), err)
	}
	out, err := d.Handle(context.Background(), sess, &mtp.Envelope{SessionID: sessionID}, 123, ctor, b.Buf)
	if err != nil {
		t.Fatalf("handle %s: %v", layerx.SymName(sym), err)
	}
	if len(out) < 12 || binary.LittleEndian.Uint32(out[0:4]) != gotdmt.RPCResultTypeID {
		code := rpcErrorCode(out)
		msg := rpcErrorMessage(out)
		if code != 0 {
			t.Fatalf("handle %s rpc error %d %s", layerx.SymName(sym), code, msg)
		}
		t.Fatalf("handle %s short/bad result: %x", layerx.SymName(sym), out)
	}
	obj, err := layerx.Get(&bin.Buffer{Buf: out[12:]}, layerx.L228)
	if err != nil {
		t.Fatalf("decode %s response: %v", layerx.SymName(sym), err)
	}
	return obj
}

func TestPhoneCallHandlePathAndPresenceAnchor(t *testing.T) {
	env := newPhoneTestEnv(t)
	enablePhoneRelay(t, env)
	ga, gaHash := phoneTestGA(47)
	gb := phoneTestGB(13)

	reqOut := callPhoneHandle(t, env.d, env.callerSess, phoneTestCallerSession, layerx.SymPhoneRequestCall, &tg.PhoneRequestCallRequest{
		Video:    true,
		UserID:   &tg.InputUser{UserID: env.callee.ID, AccessHash: env.callee.AccessHash},
		RandomID: 701,
		GAHash:   gaHash,
		Protocol: phoneTestProtocol(),
	})
	reqRes, ok := reqOut.(*tg.PhonePhoneCall)
	if !ok {
		t.Fatalf("handle requestCall response=%T", reqOut)
	}
	waiting, ok := reqRes.PhoneCall.(*tg.PhoneCallWaiting)
	if !ok {
		t.Fatalf("handle requestCall phoneCall=%T", reqRes.PhoneCall)
	}
	peer := tg.InputPhoneCall{ID: waiting.ID, AccessHash: waiting.AccessHash}
	env.log.reset()

	recvOut := callPhoneHandle(t, env.d, env.calleeSess, phoneTestCalleeSession, layerx.SymPhoneReceivedCall, &tg.PhoneReceivedCallRequest{Peer: peer})
	if _, ok := recvOut.(*tg.BoolTrue); !ok {
		t.Fatalf("handle receivedCall response=%T", recvOut)
	}
	sessionPushes := env.log.sessionPushes()
	if len(sessionPushes) != 1 {
		t.Fatalf("handle receivedCall session pushes=%+v", sessionPushes)
	}
	if sessionPushes[0].userID != env.caller.ID || sessionPushes[0].authKeyHex != phoneTestAuthKeyHex(env.callerSess) || sessionPushes[0].sessionID != phoneTestCallerSession {
		t.Fatalf("handle receivedCall anchor=%+v", sessionPushes[0])
	}
	if v, ok := phoneCallFromPush(t, sessionPushes[0]).(*tg.PhoneCallWaiting); !ok || v.ReceiveDate == 0 {
		t.Fatalf("handle receivedCall push=%T", phoneCallFromPush(t, sessionPushes[0]))
	}
	env.log.reset()

	acceptOut := callPhoneHandle(t, env.d, env.calleeSess, phoneTestCalleeSession, layerx.SymPhoneAcceptCall, &tg.PhoneAcceptCallRequest{
		Peer: peer, GB: gb, Protocol: phoneTestProtocol(),
	})
	if _, ok := acceptOut.(*tg.PhonePhoneCall); !ok {
		t.Fatalf("handle acceptCall response=%T", acceptOut)
	}
	env.log.reset()

	confirmOut := callPhoneHandle(t, env.d, env.callerSess, phoneTestCallerSession, layerx.SymPhoneConfirmCall, &tg.PhoneConfirmCallRequest{
		Peer: peer, GA: ga, KeyFingerprint: 9, Protocol: phoneTestProtocol(),
	})
	confirmRes, ok := confirmOut.(*tg.PhonePhoneCall)
	if !ok {
		t.Fatalf("handle confirmCall response=%T", confirmOut)
	}
	if _, ok := confirmRes.PhoneCall.(*tg.PhoneCall); !ok {
		t.Fatalf("handle confirmCall phoneCall=%T", confirmRes.PhoneCall)
	}
	env.log.reset()

	discardOut := callPhoneHandle(t, env.d, env.callerSess, phoneTestCallerSession, layerx.SymPhoneDiscardCall, &tg.PhoneDiscardCallRequest{
		Peer: peer, Duration: 3, Reason: &tg.PhoneCallDiscardReasonHangup{},
	})
	upd, ok := discardOut.(*tg.Updates)
	if !ok || len(upd.Updates) != 1 {
		t.Fatalf("handle discardCall response=%T", discardOut)
	}
	if _, ok := upd.Updates[0].(*tg.UpdatePhoneCall).PhoneCall.(*tg.PhoneCallDiscarded); !ok {
		t.Fatalf("handle discard payload=%T", upd.Updates[0])
	}
}

func TestPhoneRateLimitMapHardBounded(t *testing.T) {
	env := newPhoneTestEnv(t)
	now := time.Unix(1700000000, 0)
	env.d.SetPhoneClock(func() time.Time { return now })
	env.d.SetCallRequestLimit(1, time.Minute)
	for i := 0; i < maxCallRateEntries+500; i++ {
		ok, _ := env.d.allowCallRequest(int64(1000000 + i))
		if !ok {
			t.Fatalf("fresh user %d rejected", i)
		}
	}
	env.d.callRateMu.Lock()
	n := len(env.d.callRate)
	env.d.callRateMu.Unlock()
	if n > maxCallRateEntries {
		t.Fatalf("rate map size=%d exceeds hard cap %d", n, maxCallRateEntries)
	}
}

func TestPhoneHistoryRecordsEveryCall(t *testing.T) {
	env := newPhoneTestEnv(t)
	ctx := context.Background()
	for i := 0; i < 6; i++ {
		env.d.sendPhoneCallServiceMessage(ctx, env.st, phone.Call{
			ID:            int64(9500 + i),
			AdminID:       env.caller.ID,
			ParticipantID: env.callee.ID,
			State:         phone.StateDiscarded,
			DiscardReason: phone.DiscardReasonHangup,
			Duration:      1,
		})
	}
	var n int
	if err := env.st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM messages WHERE from_id=? AND to_id=? AND service_action=?`,
		env.caller.ID, env.callee.ID, phoneActionPhoneCall).Scan(&n); err != nil {
		t.Fatalf("count service messages: %v", err)
	}
	if n != 6 {
		t.Fatalf("service messages=%d, want 6", n)
	}
}

func TestPhoneConfirmedMaxDurationCleansRegistry(t *testing.T) {
	env := newPhoneTestEnv(t)
	now := time.Unix(1700000000, 0)
	clockFn := func() time.Time { return now }
	svc := phone.NewCallService(phone.Config{
		RingWindow:        10 * time.Second,
		CallDurationLimit: 5 * time.Second,
		UserCallLimit:     1,
	}, phone.UseClock(clockFn))
	env.d.SetPhoneService(svc)
	env.d.SetPhoneClock(clockFn)
	ga, gaHash := phoneTestGA(51)
	gb := phoneTestGB(15)
	waiting := env.request(env.callerSess, phoneTestCallerSession, env.callee, 801, gaHash, false)
	peer := tg.InputPhoneCall{ID: waiting.ID, AccessHash: waiting.AccessHash}
	if _, err := callPhoneRPC(t, env.d, env.calleeSess, phoneTestCalleeSession, &tg.PhoneAcceptCallRequest{Peer: peer, GB: gb, Protocol: phoneTestProtocol()}); err != nil {
		t.Fatalf("accept: %v", err)
	}
	if _, err := callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneConfirmCallRequest{Peer: peer, GA: ga, KeyFingerprint: 1, Protocol: phoneTestProtocol()}); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	env.log.reset()
	now = now.Add(6 * time.Second)
	env.d.PhoneExpiryOnce(context.Background())
	pushes := phoneCallPushes(env.log.userPushes())
	if len(pushes) != 2 {
		t.Fatalf("max duration expiry pushes=%+v", env.log.userPushes())
	}
	for _, rec := range pushes {
		view, ok := phoneCallFromPush(t, rec).(*tg.PhoneCallDiscarded)
		if !ok {
			t.Fatalf("max duration payload=%T", phoneCallFromPush(t, rec))
		}
		reason, _ := view.GetReason()
		if _, ok := reason.(*tg.PhoneCallDiscardReasonDisconnect); !ok {
			t.Fatalf("max duration reason=%T, want disconnect", reason)
		}
	}
	_, gaHash2 := phoneTestGA(53)
	_ = env.request(env.callerSess, phoneTestCallerSession, env.callee, 802, gaHash2, false)
}

func establishPhoneCall(t *testing.T, env *phoneTestEnv, randomID int) (tg.InputPhoneCall, []byte) {
	t.Helper()
	ga, gaHash := phoneTestGA(byte(randomID))
	gb := phoneTestGB(byte(randomID + 7))
	waiting := env.request(env.callerSess, phoneTestCallerSession, env.callee, randomID, gaHash, false)
	peer := tg.InputPhoneCall{ID: waiting.ID, AccessHash: waiting.AccessHash}
	if _, err := callPhoneRPC(t, env.d, env.calleeSess, phoneTestCalleeSession, &tg.PhoneAcceptCallRequest{
		Peer: peer, GB: gb, Protocol: phoneTestProtocol(),
	}); err != nil {
		t.Fatalf("accept: %v", err)
	}
	if _, err := callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneConfirmCallRequest{
		Peer: peer, GA: ga, KeyFingerprint: 2, Protocol: phoneTestProtocol(),
	}); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	env.log.reset()
	return peer, ga
}

func TestPhoneSignalingPerSenderRateBudget(t *testing.T) {
	env := newPhoneTestEnv(t)
	now := time.Unix(1700000000, 0)
	clockFn := func() time.Time { return now }
	svc := phone.NewCallService(phone.Config{SignalRateLimit: 2, SignalByteLimit: 1024}, phone.UseClock(clockFn))
	env.d.SetPhoneService(svc)
	env.d.SetPhoneClock(clockFn)
	peer, _ := establishPhoneCall(t, env, 811)
	send := func(sess *mtp.Session, sid int64, data string) {
		if _, err := callPhoneRPC(t, env.d, sess, sid, &tg.PhoneSendSignalingDataRequest{Peer: peer, Data: []byte(data)}); err != nil {
			t.Fatalf("signal: %v", err)
		}
	}
	send(env.callerSess, phoneTestCallerSession, "a")
	send(env.callerSess, phoneTestCallerSession, "b")
	if got := len(env.log.sessionPushes()); got != 2 {
		t.Fatalf("caller signals forwarded=%d, want 2", got)
	}
	send(env.callerSess, phoneTestCallerSession, "c")
	if got := len(env.log.sessionPushes()); got != 2 {
		t.Fatalf("caller over-budget signal forwarded, total=%d", got)
	}
	send(env.calleeSess, phoneTestCalleeSession, "d")
	if got := len(env.log.sessionPushes()); got != 3 {
		t.Fatalf("callee should have independent budget, total=%d", got)
	}
	if last := env.log.sessionPushes()[2]; last.userID != env.caller.ID {
		t.Fatalf("callee signal target=%+v, want caller", last)
	}
}

func TestPhoneSignalingPerSenderByteBudget(t *testing.T) {
	env := newPhoneTestEnv(t)
	now := time.Unix(1700000000, 0)
	clockFn := func() time.Time { return now }
	svc := phone.NewCallService(phone.Config{SignalRateLimit: 50, SignalByteLimit: 10}, phone.UseClock(clockFn))
	env.d.SetPhoneService(svc)
	env.d.SetPhoneClock(clockFn)
	peer, _ := establishPhoneCall(t, env, 821)
	send := func(sess *mtp.Session, sid int64, data string) {
		if _, err := callPhoneRPC(t, env.d, sess, sid, &tg.PhoneSendSignalingDataRequest{Peer: peer, Data: []byte(data)}); err != nil {
			t.Fatalf("signal: %v", err)
		}
	}
	send(env.callerSess, phoneTestCallerSession, "123456")
	send(env.callerSess, phoneTestCallerSession, "123456")
	if got := len(env.log.sessionPushes()); got != 1 {
		t.Fatalf("caller over-byte-budget forwarded, total=%d", got)
	}
	send(env.calleeSess, phoneTestCalleeSession, "654321")
	if got := len(env.log.sessionPushes()); got != 2 {
		t.Fatalf("callee byte budget must be independent, total=%d", got)
	}
}

func TestPhoneMiscHandlersThroughHandle(t *testing.T) {
	env := newPhoneTestEnv(t)
	out := callPhoneHandle(t, env.d, env.callerSess, phoneTestCallerSession, layerx.SymMessagesGetDhConfig, &tg.MessagesGetDhConfigRequest{Version: 0, RandomLength: 16})
	cfg, ok := out.(*tg.MessagesDhConfig)
	if !ok || cfg.G != 3 || cfg.Version != phone.CallDHVersion || len(cfg.Random) != 16 {
		t.Fatalf("handle getDhConfig=%T %+v", out, out)
	}
	out = callPhoneHandle(t, env.d, env.callerSess, phoneTestCallerSession, layerx.SymMessagesGetDhConfig, &tg.MessagesGetDhConfigRequest{Version: phone.CallDHVersion, RandomLength: 4})
	if _, ok := out.(*tg.MessagesDhConfigNotModified); !ok {
		t.Fatalf("handle cached getDhConfig=%T", out)
	}
	out = callPhoneHandle(t, env.d, env.callerSess, phoneTestCallerSession, layerx.SymPhoneGetCallConfig, &tg.PhoneGetCallConfigRequest{})
	if dj, ok := out.(*tg.DataJSON); !ok || dj.Data != "{}" {
		t.Fatalf("handle getCallConfig=%T", out)
	}
	out = callPhoneHandle(t, env.d, env.callerSess, phoneTestCallerSession, layerx.SymPhoneSaveCallDebug, &tg.PhoneSaveCallDebugRequest{
		Peer: tg.InputPhoneCall{ID: 1, AccessHash: 2}, Debug: tg.DataJSON{Data: "{}"},
	})
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("handle saveCallDebug=%T", out)
	}
	peer, _ := establishPhoneCall(t, env, 502)
	if _, err := callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneDiscardCallRequest{
		Peer: peer, Reason: &tg.PhoneCallDiscardReasonHangup{},
	}); err != nil {
		t.Fatalf("handle discardCall: %v", err)
	}
	out = callPhoneHandle(t, env.d, env.callerSess, phoneTestCallerSession, layerx.SymPhoneSetCallRating, &tg.PhoneSetCallRatingRequest{
		Peer: peer, Rating: 5,
	})
	if _, ok := out.(*tg.Updates); !ok {
		t.Fatalf("handle setCallRating=%T", out)
	}
}

func TestPhoneSetCallRatingPersistsAndAuthorizes(t *testing.T) {
	env := newPhoneTestEnv(t)
	ctx := context.Background()

	_, waitHash := phoneTestGA(99)
	waiting := env.request(env.callerSess, phoneTestCallerSession, env.callee, 500, waitHash, false)
	waitPeer := tg.InputPhoneCall{ID: waiting.ID, AccessHash: waiting.AccessHash}
	waitDiscard, err := callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneDiscardCallRequest{
		Peer: waitPeer, Reason: &tg.PhoneCallDiscardReasonHangup{},
	})
	if err != nil {
		t.Fatalf("discard unanswered: %v", err)
	}
	waitUpdates, ok := waitDiscard.(*tg.Updates)
	if !ok || len(waitUpdates.Updates) != 1 {
		t.Fatalf("unanswered discard=%T", waitDiscard)
	}
	waitDiscarded, ok := waitUpdates.Updates[0].(*tg.UpdatePhoneCall).PhoneCall.(*tg.PhoneCallDiscarded)
	if !ok || waitDiscarded.NeedRating || waitDiscarded.NeedDebug {
		t.Fatalf("unanswered discard payload=%T need=%v", waitUpdates.Updates[0], waitDiscarded != nil && waitDiscarded.NeedRating)
	}
	_, err = callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneSetCallRatingRequest{
		Peer: waitPeer, Rating: 5, Comment: "never answered",
	})
	requirePhoneRPCError(t, err, 400, "CALL_PEER_INVALID")

	peer, _ := establishPhoneCall(t, env, 501)

	_, err = callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneSetCallRatingRequest{
		Peer: peer, Rating: 5, Comment: "too early",
	})
	requirePhoneRPCError(t, err, 400, "CALL_PEER_INVALID")

	if _, err := callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneDiscardCallRequest{
		Peer: peer, Duration: 42, Reason: &tg.PhoneCallDiscardReasonHangup{},
	}); err != nil {
		t.Fatalf("discard: %v", err)
	}

	_, err = callPhoneRPC(t, env.d, env.otherSess, phoneTestOtherSession, &tg.PhoneSetCallRatingRequest{
		Peer: peer, Rating: 5, Comment: "not mine",
	})
	requirePhoneRPCError(t, err, 400, "CALL_PEER_INVALID")

	_, err = callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneSetCallRatingRequest{
		Peer: tg.InputPhoneCall{ID: peer.ID, AccessHash: peer.AccessHash + 1}, Rating: 5,
	})
	requirePhoneRPCError(t, err, 400, "CALL_PEER_INVALID")

	for _, bad := range []int{0, 6} {
		_, err = callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneSetCallRatingRequest{
			Peer: peer, Rating: bad,
		})
		requirePhoneRPCError(t, err, 400, "BAD_REQUEST")
	}
	_, err = callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneSetCallRatingRequest{
		Peer: peer, Rating: 5, Comment: strings.Repeat("x", 1001),
	})
	requirePhoneRPCError(t, err, 400, "BAD_REQUEST")
	for _, badComment := range []string{
		"bad\x01char", "bad\u0085char", "bad\x7fchar", "bad‮char",
		"bad⁦char", "bad\ufeffchar", "bad char", string([]byte{0xff, 0xfe}),
	} {
		_, err = callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneSetCallRatingRequest{
			Peer: peer, Rating: 5, Comment: badComment,
		})
		requirePhoneRPCError(t, err, 400, "BAD_REQUEST")
	}

	out, err := callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneSetCallRatingRequest{
		Peer: peer, Rating: 5, Comment: "great #test",
	})
	if err != nil {
		t.Fatalf("caller rating: %v", err)
	}
	if _, ok := out.(*tg.Updates); !ok {
		t.Fatalf("setCallRating=%T", out)
	}
	var rating, peerID, duration int64
	var comment string
	if err := env.st.DB.QueryRowContext(ctx,
		`SELECT rating, comment, peer_id, duration FROM call_ratings WHERE call_id=? AND user_id=?`,
		peer.ID, env.caller.ID,
	).Scan(&rating, &comment, &peerID, &duration); err != nil {
		t.Fatalf("query caller rating: %v", err)
	}
	if rating != 5 || comment != "great #test" || peerID != env.callee.ID || duration != 42 {
		t.Fatalf("caller rating row=%d %q peer=%d dur=%d", rating, comment, peerID, duration)
	}

	if _, err := callPhoneRPC(t, env.d, env.calleeSess, phoneTestCalleeSession, &tg.PhoneSetCallRatingRequest{
		Peer: peer, Rating: 4, Comment: "ok 👍\U0001F468‍\U0001F469‍\U0001F467",
	}); err != nil {
		t.Fatalf("callee rating: %v", err)
	}
	if err := env.st.DB.QueryRowContext(ctx,
		`SELECT peer_id FROM call_ratings WHERE call_id=? AND user_id=?`, peer.ID, env.callee.ID,
	).Scan(&peerID); err != nil {
		t.Fatalf("query callee rating: %v", err)
	}
	if peerID != env.caller.ID {
		t.Fatalf("callee rating peer=%d", peerID)
	}

	if _, err := callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneSetCallRatingRequest{
		Peer: peer, Rating: 2, Comment: "update",
	}); err != nil {
		t.Fatalf("caller re-rating: %v", err)
	}
	var count int
	if err := env.st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*), MAX(rating), MAX(comment) FROM call_ratings WHERE call_id=? AND user_id=?`,
		peer.ID, env.caller.ID,
	).Scan(&count, &rating, &comment); err != nil {
		t.Fatalf("query re-rating: %v", err)
	}
	if count != 1 || rating != 2 || comment != "update" {
		t.Fatalf("re-rating count=%d rating=%d comment=%q", count, rating, comment)
	}

	env.d.SetPhoneService(phone.NewCallService(phone.Config{}))
	_, err = callPhoneRPC(t, env.d, env.otherSess, phoneTestOtherSession, &tg.PhoneSetCallRatingRequest{
		Peer: peer, Rating: 5, Comment: "db fallback not mine",
	})
	requirePhoneRPCError(t, err, 400, "CALL_PEER_INVALID")
	_, err = callPhoneRPC(t, env.d, env.calleeSess, phoneTestCalleeSession, &tg.PhoneSetCallRatingRequest{
		Peer: tg.InputPhoneCall{ID: peer.ID, AccessHash: peer.AccessHash + 1}, Rating: 5,
	})
	requirePhoneRPCError(t, err, 400, "CALL_PEER_INVALID")
	unansweredID := time.Now().UnixNano()
	if _, err := env.st.DB.ExecContext(ctx, `
		INSERT INTO call_records (call_id, access_hash, caller_id, callee_id, video, duration, date, start_date, ended_at)
		VALUES (?,?,?,?,?,?,?,?,?)`,
		unansweredID, 777, env.caller.ID, env.callee.ID, 0, 0, 1700000000, 0, 1700000010); err != nil {
		t.Fatalf("insert unanswered call record: %v", err)
	}
	_, err = callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneSetCallRatingRequest{
		Peer: tg.InputPhoneCall{ID: unansweredID, AccessHash: 777}, Rating: 5,
	})
	requirePhoneRPCError(t, err, 400, "CALL_PEER_INVALID")
	if _, err := callPhoneRPC(t, env.d, env.calleeSess, phoneTestCalleeSession, &tg.PhoneSetCallRatingRequest{
		Peer: peer, Rating: 3, Comment: "after restart",
	}); err != nil {
		t.Fatalf("rating after memory reset: %v", err)
	}
	if err := env.st.DB.QueryRowContext(ctx,
		`SELECT rating, comment FROM call_ratings WHERE call_id=? AND user_id=?`, peer.ID, env.callee.ID,
	).Scan(&rating, &comment); err != nil {
		t.Fatalf("query fallback rating: %v", err)
	}
	if rating != 3 || comment != "after restart" {
		t.Fatalf("fallback rating=%d %q", rating, comment)
	}
}

func TestPhoneHangupDurationClamped(t *testing.T) {
	env := newPhoneTestEnv(t)
	peer, _ := establishPhoneCall(t, env, 601)
	out, err := callPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.PhoneDiscardCallRequest{
		Peer: peer, Duration: 9999999, Reason: &tg.PhoneCallDiscardReasonHangup{},
	})
	if err != nil {
		t.Fatalf("discard: %v", err)
	}
	upd, ok := out.(*tg.Updates)
	if !ok || len(upd.Updates) != 1 {
		t.Fatalf("discard result=%T", out)
	}
	discarded, ok := upd.Updates[0].(*tg.UpdatePhoneCall).PhoneCall.(*tg.PhoneCallDiscarded)
	if !ok {
		t.Fatalf("discard payload=%T", upd.Updates[0])
	}
	if d, _ := discarded.GetDuration(); d != 21600 {
		t.Fatalf("clamped duration=%d", d)
	}
	var stored int
	if err := env.st.DB.QueryRowContext(context.Background(),
		`SELECT duration FROM call_records WHERE call_id=?`, peer.ID,
	).Scan(&stored); err != nil {
		t.Fatalf("query call record: %v", err)
	}
	if stored != 21600 {
		t.Fatalf("stored duration=%d", stored)
	}
}

func TestPhoneUserFullCallFlags(t *testing.T) {
	env := newPhoneTestEnv(t)
	ctx := context.Background()
	getFull := func() *tg.UserFull {
		t.Helper()
		out := mustPhoneRPC(t, env.d, env.callerSess, phoneTestCallerSession, &tg.UsersGetFullUserRequest{
			ID: &tg.InputUser{UserID: env.callee.ID, AccessHash: env.callee.AccessHash},
		})
		res, ok := out.(*tg.UsersUserFull)
		if !ok {
			t.Fatalf("getFullUser=%T", out)
		}
		return &res.FullUser
	}

	full := getFull()
	if !full.PhoneCallsAvailable || !full.VideoCallsAvailable || full.PhoneCallsPrivate {
		t.Fatalf("default call flags = available:%v video:%v private:%v, want true/true/false",
			full.PhoneCallsAvailable, full.VideoCallsAvailable, full.PhoneCallsPrivate)
	}

	if err := env.st.SetPrivacyRules(ctx, env.callee.ID, database.PrivacyKeyPhoneCall, []database.PrivacyRule{{Kind: database.PrivacyDisallowAll}}); err != nil {
		t.Fatal(err)
	}
	if err := env.st.SetPrivacyRules(ctx, env.callee.ID, database.PrivacyKeyPhoneP2P, []database.PrivacyRule{{Kind: database.PrivacyDisallowAll}}); err != nil {
		t.Fatal(err)
	}
	env.d.invalidatePrivacy(env.callee.ID)

	full = getFull()
	// 能力位恒真，隐私拦截由 phone_calls_private 表达
	if !full.PhoneCallsAvailable || !full.VideoCallsAvailable || !full.PhoneCallsPrivate {
		t.Fatalf("restricted call flags = available:%v video:%v private:%v, want true/true/true",
			full.PhoneCallsAvailable, full.VideoCallsAvailable, full.PhoneCallsPrivate)
	}
}
