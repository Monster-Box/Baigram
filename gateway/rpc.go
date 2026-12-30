package gateway

import (
	"context"
	"fmt"
	"runtime/debug"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/mtp"
)

// maxPendingPerAuth bounds queued+running RPCs per auth key, matching the
// reference admission ledger. Excess requests are rejected with the official
// Telegram transient error instead of running inline on the reader goroutine.
const (
	maxPendingPerAuth = 2048
	rpcBusyError      = "WORKER_BUSY_TOO_LONG_RETRY"
)

type rpcJob struct {
	sess  *mtp.Session
	env   *mtp.Envelope
	layer int32
	msgID int64
	ctor  uint32
	body  []byte

	sched   *rpcScheduler
	bulk    bool
	authKey int64
	counted bool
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
	bulk := ctor == tg.UploadGetFileRequestTypeID
	sched := d.sched
	if bulk && d.bulkSched != nil {
		sched = d.bulkSched
	}
	// The reader reuses c.plainBuf for the next frame, so a queued body must
	// own its bytes (reference: dispatch copies the RPC body for the same reason).
	job := rpcJob{
		sess: sess, env: env, layer: layer, msgID: msgID, ctor: ctor,
		body: append([]byte(nil), body...), sched: sched, bulk: bulk,
	}
	if sess != nil && sess.AuthKey != nil {
		job.authKey = sess.AuthKey.AuthKeyID
	}
	c.setSchedulers(d.sched, d.bulkSched, d.dropRPCJob)
	n := int64(len(job.body))
	if !d.reserveAuthPending(job.authKey) {
		d.metrics.RPCQueueRejected.Add(1)
		d.rejectRPC(c, job)
		return nil
	}
	job.counted = true
	if !sched.reserveBytes(n) {
		d.metrics.RPCQueueRejected.Add(1)
		d.releaseAuthPending(job.authKey)
		d.rejectRPC(c, job)
		return nil
	}
	schedule, ok, closed := c.pushRPC(job, n)
	if !ok {
		d.metrics.RPCQueueRejected.Add(1)
		sched.releaseBytes(n)
		d.releaseAuthPending(job.authKey)
		if closed {
			sess.AbortRPC(env.SessionID, msgID)
			return ErrConnectionClosed
		}
		d.rejectRPC(c, job)
		return nil
	}
	d.metrics.RPCQueued.Add(1)
	if schedule {
		sched.ensureStarted()
		sched.enqueue(c)
	}
	return nil
}

func (d *v1Dispatch) reserveAuthPending(authKey int64) bool {
	if authKey == 0 {
		return true
	}
	d.authPendingMu.Lock()
	defer d.authPendingMu.Unlock()
	if d.authPending == nil {
		d.authPending = make(map[int64]int)
	}
	if d.authPending[authKey] >= maxPendingPerAuth {
		return false
	}
	d.authPending[authKey]++
	return true
}

func (d *v1Dispatch) releaseAuthPending(authKey int64) {
	if authKey == 0 {
		return
	}
	d.authPendingMu.Lock()
	if n := d.authPending[authKey]; n > 1 {
		d.authPending[authKey] = n - 1
	} else {
		delete(d.authPending, authKey)
	}
	d.authPendingMu.Unlock()
}

// dropRPCJob releases the admission slot of a queued RPC that will never run
// because its connection closed before the scheduler picked it up.
func (d *v1Dispatch) dropRPCJob(job rpcJob) {
	if job.counted {
		d.releaseAuthPending(job.authKey)
	}
}

// rejectRPC answers admission pressure with the official transient 500 error.
func (d *v1Dispatch) rejectRPC(c *Conn, job rpcJob) {
	job.sess.AbortRPC(job.env.SessionID, job.msgID)
	d.sendRPCResult(c, job, mtp.RPCResult(job.msgID, mtp.RPCError(500, rpcBusyError)))
}

func (d *v1Dispatch) runRPC(ctx context.Context, c *Conn, job rpcJob) {
	d.metrics.RPCRunning.Add(1)
	defer d.metrics.RPCRunning.Add(-1)
	if job.counted {
		defer d.releaseAuthPending(job.authKey)
	}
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
		if job.bulk {
			// File chunks are large and re-read cheaply; keep them out of the
			// plaintext replay cache (reference replays via a descriptor).
			job.sess.FinishRPCNoCache(job.env.SessionID, job.msgID)
		} else {
			job.sess.FinishRPC(job.env.SessionID, job.msgID, result)
		}
	}
	d.sendRPCResult(c, job, result)
}

func (d *v1Dispatch) sendRPCResult(c *Conn, job rpcJob, result []byte) {
	enc, msgID, err := job.sess.EncryptResponseWithID(job.env, result)
	if err != nil {
		return
	}
	if job.bulk {
		// Large file chunks go to the isolated bulk lane and are not retained
		// in the per-conn resend cache (64MB/conn ceiling stays for small frames).
		if err := c.SendBulk(enc); err != nil {
			c.ackSentFrames([]int64{msgID})
		}
		return
	}
	c.trackSentFrame(msgID, enc)
	if err := c.Send(enc); err != nil {
		c.ackSentFrames([]int64{msgID})
		return
	}
}
