package gateway

import (
	"bytes"
	"fmt"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/mt"

	"github.com/Monster-Box/Baigram/mtp"
)

func (d *v1Dispatch) queueAcknowledgement(c *Conn, sess *mtp.Session, env *mtp.Envelope, msgID int64) error {
	return d.queueAcknowledgements(c, sess, env, []int64{msgID})
}

func (d *v1Dispatch) queueAcknowledgements(c *Conn, sess *mtp.Session, env *mtp.Envelope, ids []int64) error {
	if len(ids) == 0 {
		return nil
	}
	var b bin.Buffer
	(&mt.MsgsAck{MsgIDs: ids}).Encode(&b)

	seq := sess.NextSeqNoNonContent(env.SessionID)
	enc, err := sess.EncryptPush(sess.ServerSalt(), env.SessionID, mtp.NewMsgID(), seq, b.Buf)
	if err != nil {
		return err
	}
	return c.SendControl(enc)
}

// handleBody routes one already unwrapped body. ctor comes from mtp.Unwrap.
// handleGetFutureSalts answers the query gotd sends right after key exchange.
func (d *v1Dispatch) handleGetFutureSalts(c *Conn, sess *mtp.Session, env *mtp.Envelope, msgID int64, body []byte) error {
	var req mt.GetFutureSaltsRequest
	if err := req.Decode(&bin.Buffer{Buf: body}); err != nil {
		return err
	}
	//fix: gotd dedups by salt value, one long-lived salt is enough
	now := int(time.Now().Unix())
	salts := []mt.FutureSalt{{
		ValidSince: now - 300,
		ValidUntil: now + 24*60*60,
		Salt:       sess.ServerSalt(),
	}}
	var b bin.Buffer
	if err := (&mt.FutureSalts{ReqMsgID: msgID, Now: now, Salts: salts}).Encode(&b); err != nil {
		return err
	}
	enc, err := sess.EncryptResponse(env, mtp.RPCResult(msgID, b.Buf))
	if err != nil {
		return err
	}
	return c.Send(enc)
}

// handleMsgsStateReq keeps desktop from retransmitting everything.
func (d *v1Dispatch) handleMsgsStateReq(c *Conn, sess *mtp.Session, env *mtp.Envelope, msgID int64, body []byte) error {
	var req mt.MsgsStateReq
	if err := req.Decode(&bin.Buffer{Buf: body}); err != nil {
		return err
	}
	if len(req.MsgIDs) > maxMessageStateIdentifiers {
		return fmt.Errorf("gateway: too many msgs_state ids %d", len(req.MsgIDs))
	}
	//msgStateReceived = 4
	info := bytes.Repeat([]byte{4}, len(req.MsgIDs))
	var b bin.Buffer
	if err := (&mt.MsgsStateInfo{ReqMsgID: msgID, Info: info}).Encode(&b); err != nil {
		return err
	}
	enc, err := sess.EncryptResponse(env, b.Buf)
	if err != nil {
		return err
	}
	return c.Send(enc)
}

func (d *v1Dispatch) resendCachedResults(c *Conn, sess *mtp.Session, env *mtp.Envelope, msgIDs []int64) bool {
	sent := false
	for _, id := range msgIDs {
		cached := sess.LookupRPCResult(env.SessionID, id)
		if cached == nil {
			continue
		}
		d.metrics.ReplayHits.Add(1)
		enc, err := sess.EncryptResponse(env, cached)
		if err != nil {
			d.log.Debug("gateway: resend cached result", "conn", c.ID(), "msg_id", id, "err", err)
			continue
		}
		if err := c.Send(enc); err == nil {
			sent = true
		}
	}
	return sent
}

func (d *v1Dispatch) handleMsgsResendReq(c *Conn, body []byte) error {
	var req mt.MsgResendReq
	if err := req.Decode(&bin.Buffer{Buf: body}); err != nil {
		return err
	}
	if len(req.MsgIDs) > maxMessageStateIdentifiers {
		return fmt.Errorf("gateway: too many msgs_resend ids %d", len(req.MsgIDs))
	}
	for _, id := range req.MsgIDs {
		enc := c.sentFrame(id)
		if enc == nil {
			continue
		}
		if err := c.Send(enc); err != nil {
			return err
		}
	}
	return nil
}
