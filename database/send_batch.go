package database

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/go-sql-driver/mysql"
)

var errStoreClosed = errors.New("database: store closed")

// Group commit for private sends: concurrent SendMessageExPts calls are
// collected by 8 workers (up to 32 tasks or 8ms) and committed in one MySQL
// transaction, cutting fsyncs by an order of magnitude under load while keeping
// per-send latency bounded by the flush window.
const (
	sendBatchWorkers = 8
	sendBatchMax     = 32
	sendBatchWait    = 8 * time.Millisecond
	sendBatchQueue   = 8192
)

type sendBatchTask struct {
	ctx  context.Context
	req  SendMessageRequest
	res  *SendMessageResult
	err  error
	done chan struct{}
}

func (s *Store) startSendBatcher() {
	if s.sendCh != nil {
		return
	}
	s.sendCh = make(chan *sendBatchTask, sendBatchQueue)
	s.sendDone = make(chan struct{})
	for i := 0; i < sendBatchWorkers; i++ {
		go s.sendBatchWorker()
	}
}

func (s *Store) stopSendBatcher() {
	if s.sendCh == nil {
		return
	}
	s.closeSendOnce.Do(func() {
		close(s.sendDone)
		for {
			select {
			case t := <-s.sendCh:
				t.err = errStoreClosed
				close(t.done)
			default:
				return
			}
		}
	})
}

func (s *Store) sendMessageExPtsBatched(ctx context.Context, req SendMessageRequest) (*SendMessageResult, error) {
	t := &sendBatchTask{ctx: ctx, req: req, done: make(chan struct{})}
	select {
	case <-s.sendDone:
		return nil, errStoreClosed
	default:
	}
	select {
	case s.sendCh <- t:
	case <-s.sendDone:
		return nil, errStoreClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case <-t.done:
		return t.res, t.err
	case <-s.sendDone:
		return nil, errStoreClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *Store) sendBatchWorker() {
	for {
		var t *sendBatchTask
		select {
		case <-s.sendDone:
			return
		case t = <-s.sendCh:
		}
		if t == nil {
			return
		}
		batch := make([]*sendBatchTask, 0, sendBatchMax)
		batch = append(batch, t)
		timer := time.NewTimer(sendBatchWait)
	collect:
		for len(batch) < sendBatchMax {
			select {
			case nt := <-s.sendCh:
				if nt == nil {
					break collect
				}
				batch = append(batch, nt)
			case <-s.sendDone:
				break collect
			case <-timer.C:
				break collect
			}
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		s.runSendBatch(batch)
	}
}

func (s *Store) runSendBatch(batch []*sendBatchTask) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(batch[0].ctx), 30*time.Second)
	defer cancel()

	finish := func() {
		for _, t := range batch {
			close(t.done)
		}
	}
	failAll := func(err error) {
		for _, t := range batch {
			if t.res == nil && t.err == nil {
				t.err = err
			}
		}
		finish()
	}

	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		failAll(err)
		return
	}
	defer tx.Rollback()

	for i, t := range batch {
		sp := "send_sp_" + strconv.Itoa(i)
		if _, err := tx.ExecContext(ctx, "SAVEPOINT "+sp); err != nil {
			t.err = err
			continue
		}
		if t.req.RandomID != 0 {
			existing, ok, err := messageByRandomIDTx(ctx, tx, t.req.FromID, t.req.RandomID)
			if err != nil {
				_, _ = tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+sp)
				t.err = err
				continue
			}
			if ok {
				if !sameSendRequest(existing, t.req) {
					t.err = ErrRandomIDDuplicate
				} else {
					t.res = &SendMessageResult{Message: existing, Dup: true}
				}
				_, _ = tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+sp)
				continue
			}
		}
		res, err := s.sendMessageExPtsTx(ctx, tx, t.req)
		if err != nil {
			_, _ = tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+sp)
			var me *mysql.MySQLError
			if errors.As(err, &me) && me.Number == 1062 && t.req.RandomID != 0 {
				existing, ok, qerr := s.messageByRandomID(ctx, t.req.FromID, t.req.RandomID)
				if qerr == nil && !ok {
					existing, ok, qerr = messageByRandomIDTx(ctx, tx, t.req.FromID, t.req.RandomID)
				}
				if qerr == nil && ok {
					if !sameSendRequest(existing, t.req) {
						t.err = ErrRandomIDDuplicate
					} else {
						t.res = &SendMessageResult{Message: existing, Dup: true}
					}
					continue
				}
				if qerr != nil {
					t.err = qerr
					continue
				}
			}
			t.err = err
			continue
		}
		t.res = res
		_, _ = tx.ExecContext(ctx, "RELEASE SAVEPOINT "+sp)
	}

	if err := tx.Commit(); err != nil {
		for _, t := range batch {
			if t.res != nil {
				t.res = nil
				t.err = err
			}
		}
	}
	finish()
}
