package gateway

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/mt"

	"github.com/Monster-Box/Baigram/clientcompat"
	"github.com/Monster-Box/Baigram/mtp"
)

const (
	maxHTTPBody       = 16 << 20
	maxHTTPHandshakes = 4096
	httpHandshakeTTL  = 5 * time.Minute
	httpWaitTypeID    = mt.HTTPWaitRequestTypeID
)

var httpPaths = []string{"/api", "/apiw1", "/apiw1_test", "/apiw1_premium"}

type httpHandshakeState struct {
	mu sync.Mutex
	st *mtp.HandshakeState
	at time.Time
}

type httpResponse struct {
	body    []byte
	content bool
}

func (d *v1Dispatch) HTTPTransport(body []byte) ([]byte, error) {
	if len(body) < 8 {
		return nil, errors.New("gateway: short http mtproto frame")
	}
	d.log.Debug("http: request", "auth_key_id", fmt.Sprintf("%x", body[:8]), "bytes", len(body))
	if isUnencryptedPayload(body) {
		return d.httpUnencrypted(body)
	}
	return d.httpEncrypted(body)
}

func (d *v1Dispatch) httpUnencrypted(body []byte) ([]byte, error) {
	if d.handshake == nil {
		return nil, errors.New("gateway: handshake unavailable")
	}
	frame, err := mtp.ReadFrame(body)
	if err != nil {
		return nil, err
	}
	if frame.Type != mtp.FrameTypeUnencrypted {
		return nil, errors.New("gateway: expected unencrypted frame")
	}
	b := bin.Buffer{Buf: frame.Body}
	if len(frame.Body) < 4 {
		return nil, errors.New("gateway: short plaintext body")
	}
	ctor := binary.LittleEndian.Uint32(frame.Body)
	ignored, err := d.handleHandshakeCompat(ctor, clientcompat.TransportHTTP, false)
	if err != nil {
		return nil, err
	}
	if ignored {
		d.log.Debug("http: handshake frame ignored by client compat", "ctor", fmt.Sprintf("0x%08x", ctor))
		return nil, nil
	}

	switch ctor {
	case mt.ReqPqMultiRequestTypeID, mt.ReqPqRequestTypeID:
		var nonce []byte
		if ctor == mt.ReqPqMultiRequestTypeID {
			var req mt.ReqPqMultiRequest
			if err := req.Decode(&b); err != nil {
				return nil, err
			}
			nonce = req.Nonce[:]
		} else {
			var req mt.ReqPqRequest
			if err := req.Decode(&b); err != nil {
				return nil, err
			}
			nonce = req.Nonce[:]
		}
		st := &mtp.HandshakeState{}
		res, err := d.handshake.ReqPQ(st, nonce)
		if err != nil {
			return nil, err
		}
		d.putHTTPHandshake(st.Nonce, st)
		return mtp.WritePlainFrame(mtp.NewMsgID(), res.Encode()), nil

	case mt.ReqDHParamsRequestTypeID:
		var req mt.ReqDHParamsRequest
		if err := req.Decode(&b); err != nil {
			return nil, err
		}
		hs := d.getHTTPHandshake(req.Nonce[:])
		if hs == nil {
			return nil, errors.New("gateway: http handshake state not found")
		}
		hs.mu.Lock()
		res, _, err := d.handshake.ReqDHParams(hs.st, &mtp.ReqDHInput{
			Nonce:                req.Nonce[:],
			ServerNonce:          req.ServerNonce[:],
			P:                    req.P,
			Q:                    req.Q,
			PublicKeyFingerprint: req.PublicKeyFingerprint,
			EncryptedData:        req.EncryptedData,
		})
		hs.mu.Unlock()
		if err != nil {
			return nil, err
		}
		return mtp.WritePlainFrame(mtp.NewMsgID(), res.Encode()), nil

	case mt.SetClientDHParamsRequestTypeID:
		var req mt.SetClientDHParamsRequest
		if err := req.Decode(&b); err != nil {
			return nil, err
		}
		hs := d.getHTTPHandshake(req.Nonce[:])
		if hs == nil {
			return nil, errors.New("gateway: http handshake state not found")
		}
		hs.mu.Lock()
		res, err := d.handshake.SetClientDHParams(hs.st, &mtp.SetDHInput{
			Nonce:         req.Nonce[:],
			ServerNonce:   req.ServerNonce[:],
			EncryptedData: req.EncryptedData,
		})
		hs.mu.Unlock()
		if err != nil {
			return nil, err
		}
		info := mtp.NewAuthKeyInfoWithSalt(hs.st.AuthKeyID, hs.st.AuthKey, hs.st.AuthKeyType, hs.st.ServerSalt)
		if info == nil {
			return nil, errors.New("gateway: bad http auth key")
		}
		if info.AuthKeyType != mtp.AuthKeyTypePerm && info.ExpiresIn > 0 {
			info.ExpiresAt = time.Now().Unix() + int64(info.ExpiresIn)
		}
		if _, err := d.sessions.RegisterAuthKey(info); err != nil {
			if _, getErr := d.sessions.GetSessionByAuthKeyIDInt(hs.st.AuthKeyID); getErr != nil {
				return nil, err
			}
		}
		d.delHTTPHandshake(req.Nonce[:])
		d.log.Debug("http: handshake done", "auth_key_id", fmt.Sprintf("%x", hs.st.AuthKeyID))
		return mtp.WritePlainFrame(mtp.NewMsgID(), res.Encode()), nil
	}
	return nil, nil
}

func (d *v1Dispatch) httpEncrypted(body []byte) ([]byte, error) {
	if d.sessions == nil {
		return nil, errors.New("gateway: sessions unavailable")
	}
	authKeyID := body[:8]
	sess, err := d.sessions.GetSessionByAuthKeyID(authKeyID)
	if err != nil {
		d.metrics.AuthKeyNotFound.Add(1)
		return mtp.ProtoError(404), nil
	}
	d.log.Debug("http: encrypted", "auth_key_id", fmt.Sprintf("%x", authKeyID), "user", sess.UserID())
	if sess.AuthKey != nil && sess.AuthKey.Unavailable(time.Now()) {
		d.metrics.AuthKeyNotFound.Add(1)
		d.sessions.RemoveSession(authKeyID)
		return mtp.ProtoError(404), nil
	}

	env, _, err := sess.DecryptIncomingFrame(body)
	if err != nil {
		if env == nil {
			return nil, err
		}
		if errors.Is(err, mtp.ErrBadServerSalt) {
			var b bin.Buffer
			(&mt.BadServerSalt{
				BadMsgID:      env.MsgID,
				BadMsgSeqno:   int(env.SeqNo),
				ErrorCode:     48,
				NewServerSalt: sess.ServerSalt(),
			}).Encode(&b)
			return d.packHTTPResponses(sess, env, []httpResponse{{body: b.Buf}})
		}
		if errors.Is(err, mtp.ErrDuplicateMsgID) {
			if cached := sess.LookupRPCResult(env.SessionID, env.MsgID); cached != nil {
				d.metrics.ReplayHits.Add(1)
				return d.packHTTPResponses(sess, env, []httpResponse{{body: cached, content: true}})
			}
			d.metrics.ReplayMisses.Add(1)
			return nil, nil
		}
		if errors.Is(err, mtp.ErrMsgIDMonotonic) {
			if cached := sess.LookupRPCResult(env.SessionID, env.MsgID); cached != nil {
				d.metrics.ReplayHits.Add(1)
				return d.packHTTPResponses(sess, env, []httpResponse{{body: cached, content: true}})
			}
			return d.packHTTPResponses(sess, env, []httpResponse{{body: mtp.BadMsg(env.MsgID, env.SeqNo, 16)}})
		}
		return nil, err
	}

	budget := int64(maxDecompressedBytesPerFrame)
	ctor, declaredLayer, payload, initInfo, haveInit, err := mtp.UnwrapWithBudgetLayerInit(env.Body, &budget)
	if err != nil {
		return nil, err
	}
	if haveInit && sess != nil {
		sess.SetDeviceInfo(initInfo)
	}
	if declaredLayer > 0 && sess != nil {
		sess.SetLayer(declaredLayer)
	}
	if ctor != httpWaitTypeID {
		if code := checkIncomingMessageShape(time.Now(), env.MsgID, env.SeqNo, ctor); code != 0 {
			return d.packHTTPResponses(sess, env, []httpResponse{{body: mtp.BadMsg(env.MsgID, env.SeqNo, int32(code))}})
		}
	}

	var responses []httpResponse
	if sess.MarkHTTPSessionCreated() {
		responses = append(responses, httpResponse{body: mtp.SessionCreated(env.MsgID, mtp.NewSalt(), sess.ServerSalt()), content: true})
	}
	if mtp.IsContent(env.SeqNo) && ctor != mt.MsgContainerTypeID {
		responses = append(responses, httpResponse{body: mtp.Ack([]int64{env.MsgID})})
	}
	msgBudget := maxMessagesPerFrame
	if err := d.httpHandleBody(sess, env, env.MsgID, ctor, payload, 0, &budget, &msgBudget, &responses); err != nil {
		return nil, err
	}
	return d.packHTTPResponses(sess, env, responses)
}

func (d *v1Dispatch) httpHandleBody(
	sess *mtp.Session,
	env *mtp.Envelope,
	msgID int64,
	ctor uint32,
	body []byte,
	depth int,
	budget *int64,
	msgBudget *int,
	responses *[]httpResponse,
) error {
	if depth > maxMessageNestingDepth {
		return fmt.Errorf("%w: %d", errMessageNestingTooDeep, depth)
	}
	*msgBudget--
	if *msgBudget < 0 {
		return errMessageBudgetExceeded
	}
	if len(body) < 4 {
		return errors.New("gateway: http body too short")
	}

	switch ctor {
	case httpWaitTypeID:
		select {
		case <-time.After(httpWaitDelay(body)):
		case <-d.ctx.Done():
		}
		w := mtp.NewTLWriter(16)
		w.WriteUint32(httpWaitTypeID)
		w.WriteInt32(0)
		w.WriteInt32(0)
		w.WriteInt32(0)
		*responses = append(*responses, httpResponse{body: w.Bytes()})
		return nil

	case mt.MsgContainerTypeID:
		return d.httpHandleContainer(sess, env, body[4:], depth, budget, msgBudget, responses)

	case mt.PingRequestTypeID, mt.PingDelayDisconnectRequestTypeID:
		var pingID int64
		if ctor == mt.PingRequestTypeID {
			var req mt.PingRequest
			if err := req.Decode(&bin.Buffer{Buf: body}); err != nil {
				return err
			}
			pingID = req.PingID
		} else {
			var req mt.PingDelayDisconnectRequest
			if err := req.Decode(&bin.Buffer{Buf: body}); err != nil {
				return err
			}
			pingID = req.PingID
		}
		*responses = append(*responses, httpResponse{body: mtp.Pong(msgID, pingID)})
		return nil

	case mt.MsgsAckTypeID:
		return nil

	case mt.MsgsStateReqTypeID:
		var req mt.MsgsStateReq
		if err := req.Decode(&bin.Buffer{Buf: body}); err != nil {
			return err
		}
		if len(req.MsgIDs) > maxMessageStateIdentifiers {
			return fmt.Errorf("gateway: too many msgs_state ids %d", len(req.MsgIDs))
		}
		var b bin.Buffer
		if err := (&mt.MsgsStateInfo{ReqMsgID: msgID, Info: bytes.Repeat([]byte{4}, len(req.MsgIDs))}).Encode(&b); err != nil {
			return err
		}
		*responses = append(*responses, httpResponse{body: b.Buf})
		return nil

	case mt.GetFutureSaltsRequestTypeID:
		var req mt.GetFutureSaltsRequest
		if err := req.Decode(&bin.Buffer{Buf: body}); err != nil {
			return err
		}
		now := int(time.Now().Unix())
		var b bin.Buffer
		if err := (&mt.FutureSalts{
			ReqMsgID: msgID,
			Now:      now,
			Salts:    []mt.FutureSalt{{ValidSince: now - 300, ValidUntil: now + 24*60*60, Salt: sess.ServerSalt()}},
		}).Encode(&b); err != nil {
			return err
		}
		*responses = append(*responses, httpResponse{body: mtp.RPCResult(msgID, b.Buf), content: true})
		return nil

	default:
		if d.rpc == nil {
			*responses = append(*responses, httpResponse{body: mtp.RPCResult(msgID, mtp.RPCError(404, "NOT_FOUND")), content: true})
			return nil
		}
		cached, inflight, owner := sess.BeginRPC(env.SessionID, msgID)
		if !owner {
			if cached != nil {
				d.metrics.ReplayHits.Add(1)
				*responses = append(*responses, httpResponse{body: cached, content: true})
			} else if inflight {
				d.metrics.ReplayMisses.Add(1)
			}
			return nil
		}
		var layer int32
		if sess != nil {
			layer = sess.Layer()
		}
		result, err := dispatchRPC(d.ctx, d.rpc, sess, layer, env, msgID, ctor, body)
		if err != nil {
			d.metrics.RPCFailed.Add(1)
			sess.AbortRPC(env.SessionID, msgID)
			result = mtp.RPCResult(msgID, mtp.RPCError(500, "INTERNAL"))
		} else {
			if result == nil {
				d.metrics.RPCFailed.Add(1)
				result = mtp.RPCResult(msgID, mtp.RPCError(404, "NOT_FOUND"))
			} else {
				d.metrics.RPCCompleted.Add(1)
			}
			sess.FinishRPC(env.SessionID, msgID, result)
		}
		*responses = append(*responses, httpResponse{body: result, content: true})
		return nil
	}
}

func (d *v1Dispatch) httpHandleContainer(
	sess *mtp.Session,
	env *mtp.Envelope,
	data []byte,
	depth int,
	budget *int64,
	msgBudget *int,
	responses *[]httpResponse,
) error {
	r := mtp.NewTLReader(data)
	count, err := r.ReadInt32()
	if err != nil {
		return err
	}
	if count < 0 || count > maxMessagesPerContainer {
		return fmt.Errorf("gateway: bad http container count %d", count)
	}
	if maxBySize := int32(len(data) / 16); count > maxBySize {
		count = maxBySize
	}
	var acked []int64
	for i := int32(0); i < count; i++ {
		innerMsgID, err := r.ReadInt64()
		if err != nil {
			break
		}
		innerSeq, err := r.ReadInt32()
		if err != nil {
			break
		}
		n, err := r.ReadInt32()
		if err != nil || n < 0 {
			break
		}
		inner, err := r.ReadNBytes(int(n))
		if err != nil {
			break
		}
		innerCtor, innerLayer, innerBody, err := mtp.UnwrapWithBudgetLayer(inner, budget)
		if err != nil {
			return err
		}
		if innerLayer > 0 && sess != nil {
			sess.SetLayer(innerLayer)
		}
		if innerCtor != httpWaitTypeID {
			if code := checkIncomingMessageShape(time.Now(), innerMsgID, innerSeq, innerCtor); code != 0 {
				*responses = append(*responses, httpResponse{body: mtp.BadMsg(innerMsgID, innerSeq, int32(code))})
				continue
			}
		}
		if innerCtor != mt.MsgsAckTypeID {
			acked = append(acked, innerMsgID)
		}
		if err := d.httpHandleBody(sess, env, innerMsgID, innerCtor, innerBody, depth+1, budget, msgBudget, responses); err != nil {
			return err
		}
	}
	if len(acked) > 0 {
		*responses = append(*responses, httpResponse{body: mtp.Ack(acked)})
	}
	return nil
}

func httpWaitDelay(body []byte) time.Duration {
	if len(body) >= 12 {
		waitAfter := int32(binary.LittleEndian.Uint32(body[8:12]))
		if waitAfter > 0 {
			if waitAfter > 25 {
				waitAfter = 25
			}
			return time.Duration(waitAfter) * time.Second
		}
	}
	return 10 * time.Second
}

func (d *v1Dispatch) packHTTPResponses(sess *mtp.Session, env *mtp.Envelope, responses []httpResponse) ([]byte, error) {
	if len(responses) == 0 {
		return nil, nil
	}
	if len(responses) == 1 {
		r := responses[0]
		seq := sess.NextSeqNo(env.SessionID)
		if !r.content {
			seq = sess.NextSeqNoNonContent(env.SessionID)
		}
		return sess.EncryptPush(sess.ServerSalt(), env.SessionID, mtp.NewMsgID(), seq, r.body)
	}
	msgs := make([]mtp.ContainerMessage, 0, len(responses))
	for _, r := range responses {
		seq := sess.NextSeqNo(env.SessionID)
		if !r.content {
			seq = sess.NextSeqNoNonContent(env.SessionID)
		}
		msgs = append(msgs, mtp.ContainerMessage{MsgID: mtp.NewMsgID(), SeqNo: seq, Body: r.body})
	}
	container := mtp.PackContainer(msgs)
	seq := sess.NextSeqNoNonContent(env.SessionID)
	return sess.EncryptPush(sess.ServerSalt(), env.SessionID, mtp.NewMsgID(), seq, container)
}

func (d *v1Dispatch) putHTTPHandshake(nonce []byte, st *mtp.HandshakeState) {
	d.httpHSMu.Lock()
	defer d.httpHSMu.Unlock()
	now := time.Now()
	for k, v := range d.httpHS {
		if now.Sub(v.at) > httpHandshakeTTL {
			delete(d.httpHS, k)
		}
	}
	if len(d.httpHS) >= maxHTTPHandshakes {
		for k := range d.httpHS {
			delete(d.httpHS, k)
			break
		}
	}
	d.httpHS[hex.EncodeToString(nonce)] = &httpHandshakeState{st: st, at: now}
}

func (d *v1Dispatch) getHTTPHandshake(nonce []byte) *httpHandshakeState {
	d.httpHSMu.Lock()
	defer d.httpHSMu.Unlock()
	key := hex.EncodeToString(nonce)
	hs, ok := d.httpHS[key]
	if !ok {
		return nil
	}
	if time.Since(hs.at) > httpHandshakeTTL {
		delete(d.httpHS, key)
		return nil
	}
	return hs
}

func (d *v1Dispatch) delHTTPHandshake(nonce []byte) {
	d.httpHSMu.Lock()
	delete(d.httpHS, hex.EncodeToString(nonce))
	d.httpHSMu.Unlock()
}

func (s *Server) handleHTTPTransport(w http.ResponseWriter, r *http.Request) {
	s.metrics.HTTPRequests.Add(1)
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Headers", "origin, content-type")
	w.Header().Set("Access-Control-Allow-Methods", "POST, OPTIONS")
	w.Header().Set("Access-Control-Max-Age", "1728000")
	w.Header().Set("Cache-Control", "no-store")
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != http.MethodPost {
		s.metrics.HTTPErrors.Add(1)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxHTTPBody))
	if err != nil {
		s.metrics.HTTPErrors.Add(1)
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	resp, err := s.dispatch.HTTPTransport(body)
	if err != nil {
		s.metrics.HTTPErrors.Add(1)
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.WriteHeader(http.StatusOK)
	if len(resp) > 0 {
		_, _ = w.Write(resp)
	}
}
