package database

import (
	"context"
	"sync"
	"testing"
	"time"
)

func cleanupSendBatchUsers(t *testing.T, st *Store, ids ...int64) {
	t.Helper()
	t.Cleanup(func() {
		c := context.Background()
		for _, id := range ids {
			_, _ = st.DB.ExecContext(c, `DELETE FROM messages WHERE from_id=? OR to_id=?`, id, id)
			_, _ = st.DB.ExecContext(c, `DELETE FROM user_state WHERE user_id=?`, id)
			_, _ = st.DB.ExecContext(c, `DELETE FROM user_updates WHERE user_id=?`, id)
			_, _ = st.DB.ExecContext(c, `DELETE FROM dialog_read WHERE owner_id=?`, id)
		}
	})
}

func TestSendMessageBatchConcurrent(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	sender := authTestUser(t, st)
	owner := authTestUser(t, st)
	cleanupSendBatchUsers(t, st, sender.ID, owner.ID)
	now := int(time.Now().Unix())

	const n = 32
	var wg sync.WaitGroup
	ids := make([]int64, n)
	pts := make([]int, n)
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			res, err := st.SendMessageExPts(ctx, SendMessageRequest{
				FromID: sender.ID, ToID: owner.ID, Text: "batch", Date: now + i,
			})
			if err != nil {
				errs[i] = err
				return
			}
			ids[i] = res.Message.ID
			pts[i] = res.SenderPts
		}(i)
	}
	wg.Wait()
	seenID := make(map[int64]bool, n)
	seenPts := make(map[int]bool, n)
	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Fatalf("send %d: %v", i, errs[i])
		}
		if seenID[ids[i]] {
			t.Fatalf("duplicate message id %d", ids[i])
		}
		seenID[ids[i]] = true
		if seenPts[pts[i]] {
			t.Fatalf("duplicate sender pts %d", pts[i])
		}
		seenPts[pts[i]] = true
	}
}

func TestSendMessageBatchDuplicateRandomID(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	sender := authTestUser(t, st)
	owner := authTestUser(t, st)
	cleanupSendBatchUsers(t, st, sender.ID, owner.ID)
	now := int(time.Now().Unix())
	randomID := int64(918273645)

	var wg sync.WaitGroup
	results := make([]*SendMessageResult, 2)
	errs := make([]error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			res, err := st.SendMessageExPts(ctx, SendMessageRequest{
				FromID: sender.ID, ToID: owner.ID, Text: "dup", Date: now, RandomID: randomID,
			})
			results[i], errs[i] = res, err
		}(i)
	}
	wg.Wait()
	for i := 0; i < 2; i++ {
		if errs[i] != nil {
			t.Fatalf("send %d: %v", i, errs[i])
		}
	}
	if results[0].Message.ID != results[1].Message.ID {
		t.Fatalf("duplicate random id produced two messages: %d vs %d", results[0].Message.ID, results[1].Message.ID)
	}
	if !results[0].Dup && !results[1].Dup {
		t.Fatal("one of the duplicate sends must be marked Dup")
	}
}
