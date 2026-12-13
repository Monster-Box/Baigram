package gateway

import (
	"encoding/binary"
	"fmt"
	"time"

	"github.com/gotd/td/mt"
	"github.com/gotd/td/proto"

	"github.com/Monster-Box/Baigram/mtp"
)

func (d *v1Dispatch) queueBadMessageNotice(c *Conn, sess *mtp.Session, env *mtp.Envelope, code int) error {
	enc, err := sess.EncryptResponse(env, mtp.BadMsg(env.MsgID, env.SeqNo, int32(code)))
	if err != nil {
		return err
	}
	return c.SendControl(enc)
}

func checkIncomingMessageShape(now time.Time, msgID int64, seqNo int32, ctor uint32) int {
	if msgID <= 0 || uint32(msgID) == 0 || proto.MessageID(msgID).Type() != proto.MessageFromClient {
		return errorCodeMessageIdInvalidBits
	}
	t := proto.MessageID(msgID).Time()
	if t.Before(now.Add(-300 * time.Second)) {
		return errorCodeMessageIdTooLow
	}
	if t.After(now.Add(30 * time.Second)) {
		return errorCodeMessageIdTooHigh
	}
	switch ctor {
	case mt.MsgContainerTypeID, mt.MsgsAckTypeID, mt.MsgCopyTypeID:
		if seqNo%2 != 0 {
			return errorCodeSequenceNotEven
		}
	case mt.PingRequestTypeID, mt.PingDelayDisconnectRequestTypeID,
		mt.GetFutureSaltsRequestTypeID, mt.MsgsStateReqTypeID,
		mt.MsgResendReqTypeID, mt.MsgsAllInfoTypeID, mt.MsgsStateInfoTypeID,
		mt.DestroySessionRequestTypeID, mt.HTTPWaitRequestTypeID,
		mt.RPCDropAnswerRequestTypeID, mt.BadMsgNotificationTypeID,
		mt.BadServerSaltTypeID, mt.MsgDetailedInfoTypeID,
		mt.MsgNewDetailedInfoTypeID:
		//fix: these may be content or service, both seqno parities are legal
	default:
		// rpc calls are content related; clients must use odd seqno
		if seqNo%2 == 0 {
			return errorCodeSequenceNotOdd
		}
	}
	return 0
}

// logicalMinID returns the smallest logical msg id in a frame.
func logicalMinID(fallback int64, ctor uint32, body []byte, budget *int64, depth int) int64 {
	if ctor != mt.MsgContainerTypeID || depth > maxMessageNestingDepth || len(body) < 4 {
		return fallback
	}
	r := mtp.NewTLReader(body[4:])
	count, err := r.ReadInt32()
	if err != nil || count < 0 || count > maxMessagesPerContainer {
		return fallback
	}
	minID := fallback
	seen := false
	for i := int32(0); i < count; i++ {
		id, err := r.ReadInt64()
		if err != nil {
			break
		}
		if _, err := r.ReadInt32(); err != nil {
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
		ic, ib, err := mtp.UnwrapWithBudget(inner, budget)
		if err != nil {
			break
		}
		candidate := id
		if ic == mt.MsgContainerTypeID {
			candidate = logicalMinID(id, ic, ib, budget, depth+1)
		}
		if !seen || candidate < minID {
			minID = candidate
			seen = true
		}
	}
	return minID
}

// handleContainer acks inner ids only, one msgs_ack for the whole batch.
func (d *v1Dispatch) handleContainer(c *Conn, sess *mtp.Session, env *mtp.Envelope, data []byte, depth int, budget *int64, msgBudget *int) error {
	r := mtp.NewTLReader(data)
	count, err := r.ReadInt32()
	if err != nil {
		return err
	}
	if count < 0 || count > maxMessagesPerContainer {
		return fmt.Errorf("gateway: bad container count %d", count)
	}
	// each entry needs at least 16 bytes of header, ignore a lying count
	if maxBySize := int32(len(data) / 16); count > maxBySize {
		count = maxBySize
	}

	var acked []int64
	flushAcks := func() error {
		if len(acked) == 0 {
			return nil
		}
		if err := d.queueAcknowledgements(c, sess, env, acked); err != nil {
			return err
		}
		acked = acked[:0]
		return nil
	}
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

		innerCtor, innerLayer, innerBody, initInfo, haveInit, err := mtp.UnwrapWithBudgetLayerInit(inner, budget)
		if err != nil {
			return err
		}
		if haveInit && sess != nil {
			sess.SetDeviceInfo(initInfo)
		}
		if innerLayer > 0 && sess != nil {
			sess.SetLayer(innerLayer)
		}
		if code := checkIncomingMessageShape(time.Now(), innerMsgID, innerSeq, innerCtor); code != 0 {
			return d.queueBadMessageNotice(c, sess, env, code)
		}
		if innerCtor != mt.MsgsAckTypeID {
			acked = append(acked, innerMsgID)
			if len(acked) >= maxAckedIDsPerBatch {
				if err := flushAcks(); err != nil {
					return err
				}
			}
		}
		// rpc_result inside the container must name the inner msg id
		if err := d.handleBody(c, sess, env, innerMsgID, innerCtor, innerBody, depth+1, budget, msgBudget); err != nil {
			return err
		}
	}
	return flushAcks()
}

func containerMsgIDs(data []byte) []int64 {
	r := mtp.NewTLReader(data)
	count, err := r.ReadInt32()
	if err != nil || count < 0 || count > maxMessagesPerContainer {
		return nil
	}
	if maxBySize := int32(len(data) / 16); count > maxBySize {
		count = maxBySize
	}
	ids := make([]int64, 0, count)
	for i := int32(0); i < count; i++ {
		id, err := r.ReadInt64()
		if err != nil {
			break
		}
		if _, err := r.ReadInt32(); err != nil {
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
		if len(inner) >= 4 && binary.LittleEndian.Uint32(inner) == mt.MsgsAckTypeID {
			continue
		}
		ids = append(ids, id)
	}
	return ids
}
