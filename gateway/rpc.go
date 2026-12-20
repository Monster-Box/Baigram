package gateway

import (
	"context"
	"fmt"
	"runtime/debug"

	"github.com/Monster-Box/Baigram/mtp"
)

type rpcJob struct {
	sess  *mtp.Session
	env   *mtp.Envelope
	layer int32
	msgID int64
	ctor  uint32
	body  []byte
}

func dispatchRPC(ctx context.Context, r RPCDispatcher, sess *mtp.Session, layer int32, env *mtp.Envelope, msgID int64, ctor uint32, body []byte) ([]byte, error) {
	if lr, ok := r.(layeredRPCDispatcher); ok {
		return lr.HandleAtLayer(ctx, sess, layer, env, msgID, ctor, body)
	}
	return r.Handle(ctx, sess, env, msgID, ctor, body)
}

func (d *v1Dispatch) enqueueRPC(c *Conn, sess *mtp.Session, env *mtp.Envelope, msgID int64, ctor uint32, body []byte) error {
	var layer int32
	if sess != nil {
		layer = sess.Layer()
	}
	job := rpcJob{sess: sess, env: env, layer: layer, msgID: msgID, ctor: ctor, body: body}
	n := int64(len(body))
	c.setScheduler(d.sched)
	if !d.sched.reserveBytes(n) {
		d.metrics.RPCQueueRejected.Add(1)
		d.runRPC(c.rpcCtx, c, job)
		return nil
	}
	schedule, ok, closed := c.pushRPC(job, n)
	if !ok {
		d.metrics.RPCQueueRejected.Add(1)
		d.sched.releaseBytes(n)
		if closed {
			sess.AbortRPC(env.SessionID, msgID)
			return ErrConnectionClosed
		}
		d.runRPC(c.rpcCtx, c, job)
		return nil
	}
	d.metrics.RPCQueued.Add(1)
	if schedule {
		d.sched.ensureStarted()
		d.sched.enqueue(c)
	}
	return nil
}

func (d *v1Dispatch) runRPC(ctx context.Context, c *Conn, job rpcJob) {
	d.metrics.RPCRunning.Add(1)
	defer d.metrics.RPCRunning.Add(-1)
	defer func() {
		if r := recover(); r != nil {
			d.metrics.RPCPanics.Add(1)
			job.sess.AbortRPC(job.env.SessionID, job.msgID)
			d.log.Error("rpc: handler panic", "conn", c.ID(),
				"ctor", fmt.Sprintf("0x%08x", job.ctor), "panic", r, "stack", string(debug.Stack()))
			d.sendRPCResult(c, job, mtp.RPCResult(job.msgID, mtp.RPCError(500, "INTERNAL")))
		}
	}()
	result, err := dispatchRPC(ctx, d.rpc, job.sess, job.layer, job.env, job.msgID, job.ctor, job.body)
	if err != nil {
		d.metrics.RPCFailed.Add(1)
		job.sess.AbortRPC(job.env.SessionID, job.msgID)
		d.log.Debug("rpc: handle error", "conn", c.ID(),
			"ctor", fmt.Sprintf("0x%08x", job.ctor), "err", err)
		result = mtp.RPCResult(job.msgID, mtp.RPCError(500, "INTERNAL"))
	} else {
		if result == nil {
			d.metrics.RPCFailed.Add(1)
			result = mtp.RPCResult(job.msgID, mtp.RPCError(404, "NOT_FOUND"))
		} else {
			d.metrics.RPCCompleted.Add(1)
		}
		job.sess.FinishRPC(job.env.SessionID, job.msgID, result)
	}
	d.sendRPCResult(c, job, result)
}

func (d *v1Dispatch) sendRPCResult(c *Conn, job rpcJob, result []byte) {
	enc, msgID, err := job.sess.EncryptResponseWithID(job.env, result)
	if err != nil {
		return
	}
	c.trackSentFrame(msgID, enc)
	if err := c.Send(enc); err != nil {
		c.ackSentFrames([]int64{msgID})
		return
	}
}
