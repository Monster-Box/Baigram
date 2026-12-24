package database

import (
	"context"
	"testing"
	"time"
)

func TestDeleteMessagesSkipsMessageInvisibleToAuthKey(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	sender := authTestUser(t, st)
	owner := authTestUser(t, st)
	visibleKey := authTestKeyID(t)
	hiddenKey := authTestKeyID(t)
	now := int(time.Now().Unix())

	res, err := st.SendMessageExPts(ctx, SendMessageRequest{
		FromID: sender.ID, ToID: owner.ID, Text: "restricted", Date: now,
		VisibleForAuthKeys: []string{visibleKey},
	})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	msgID := res.Message.ID
	t.Cleanup(func() {
		c := context.Background()
		_, _ = st.DB.ExecContext(c, `DELETE FROM messages WHERE id=?`, msgID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM message_auth_key_visible WHERE message_id=?`, msgID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM message_auth_key_hidden WHERE message_id=?`, msgID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM message_hidden WHERE message_id=?`, msgID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM dialog_read WHERE owner_id=?`, owner.ID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM user_state WHERE user_id IN (?,?)`, owner.ID, sender.ID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM user_updates WHERE user_id IN (?,?)`, owner.ID, sender.ID)
	})

	exists := func() bool {
		t.Helper()
		var n int
		if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM messages WHERE id=?`, msgID).Scan(&n); err != nil {
			t.Fatalf("count messages: %v", err)
		}
		return n == 1
	}

	hiddenCtx := WithMessageAuthKey(ctx, hiddenKey)
	if out, err := st.DeleteMessagesTx(hiddenCtx, owner.ID, []int64{msgID}, true, now+1); err != nil || len(out.Deleted) != 0 {
		t.Fatalf("hidden key revoke delete = %+v err=%v, want no-op", out, err)
	}
	if !exists() {
		t.Fatal("hidden key deleted a message it cannot see")
	}
	if out, err := st.DeleteMessagesTx(hiddenCtx, owner.ID, []int64{msgID}, false, now+2); err != nil || len(out.Deleted) != 0 {
		t.Fatalf("hidden key hide = %+v err=%v, want no-op", out, err)
	}
	var hiddenRows int
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM message_hidden WHERE user_id=? AND message_id=?`, owner.ID, msgID).Scan(&hiddenRows); err != nil {
		t.Fatalf("count message_hidden: %v", err)
	}
	if hiddenRows != 0 {
		t.Fatal("hidden key was able to mark an invisible message hidden")
	}

	if out, err := st.DeleteMessagesTx(WithMessageAuthKey(ctx, visibleKey), owner.ID, []int64{msgID}, true, now+3); err != nil || len(out.Deleted) != 1 {
		t.Fatalf("visible key revoke delete = %+v err=%v, want 1 deleted", out, err)
	}
	if exists() {
		t.Fatal("message survived revoke delete by the visible key")
	}
	// The visibility rows stay so getDifference can suppress the delete event
	// for devices the message was restricted away from.
	var visRows int
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM message_auth_key_visible WHERE message_id=?`, msgID).Scan(&visRows); err != nil {
		t.Fatalf("count visible rows: %v", err)
	}
	if visRows != 1 {
		t.Fatalf("visible rows = %d, want 1", visRows)
	}
}

func TestConversationExistsIgnoresRestrictedToUnownedKeys(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	a := authTestUser(t, st)
	b := authTestUser(t, st)
	goneKey := authTestKeyID(t)
	now := int(time.Now().Unix())

	res, err := st.SendMessageExPts(ctx, SendMessageRequest{
		FromID: a.ID, ToID: b.ID, Text: "only for a gone device", Date: now,
		VisibleForAuthKeys: []string{goneKey},
	})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	msgID := res.Message.ID
	t.Cleanup(func() {
		c := context.Background()
		_, _ = st.DB.ExecContext(c, `DELETE FROM messages WHERE id=?`, msgID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM message_auth_key_visible WHERE message_id=?`, msgID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM user_updates WHERE user_id IN (?,?)`, a.ID, b.ID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM user_state WHERE user_id IN (?,?)`, a.ID, b.ID)
	})

	if exists, err := st.ConversationExists(ctx, a.ID, b.ID); err != nil || exists {
		t.Fatalf("ConversationExists with restricted-to-gone-key message = %v err=%v, want false", exists, err)
	}
	if _, err := st.UpsertAuthorization(ctx, Authorization{AuthKeyID: goneKey, UserID: a.ID}); err != nil {
		t.Fatalf("upsert authorization: %v", err)
	}
	if exists, err := st.ConversationExists(ctx, a.ID, b.ID); err != nil || !exists {
		t.Fatalf("ConversationExists after key is owned = %v err=%v, want true", exists, err)
	}
}

func TestDeletedUnreadCorrectionIgnoresInvisibleRestrictedMessages(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	sender := authTestUser(t, st)
	owner := authTestUser(t, st)
	goneKey := authTestKeyID(t)
	now := int(time.Now().Unix())

	ghost, err := st.SendMessageExPts(ctx, SendMessageRequest{
		FromID: sender.ID, ToID: owner.ID, Text: "ghost", Date: now,
		VisibleForAuthKeys: []string{goneKey},
	})
	if err != nil {
		t.Fatalf("send ghost: %v", err)
	}
	real, err := st.SendMessageExPts(ctx, SendMessageRequest{
		FromID: sender.ID, ToID: owner.ID, Text: "real", Date: now + 1,
	})
	if err != nil {
		t.Fatalf("send real: %v", err)
	}
	t.Cleanup(func() {
		c := context.Background()
		_, _ = st.DB.ExecContext(c, `DELETE FROM messages WHERE id IN (?,?)`, ghost.Message.ID, real.Message.ID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM message_auth_key_visible WHERE message_id=?`, ghost.Message.ID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM dialog_read WHERE owner_id=?`, owner.ID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM user_updates WHERE user_id IN (?,?)`, owner.ID, sender.ID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM user_state WHERE user_id IN (?,?)`, owner.ID, sender.ID)
	})

	out, err := st.DeleteMessagesTx(ctx, owner.ID, []int64{real.Message.ID}, true, now+2)
	if err != nil {
		t.Fatalf("delete real: %v", err)
	}
	if len(out.ReadCorrections) != 1 || out.ReadCorrections[0].MaxID != int(real.Message.ID) {
		t.Fatalf("read corrections = %+v, want boundary %d (ghost must not pin it)", out.ReadCorrections, real.Message.ID)
	}
}

func TestReadStateClampsBoundaryForAuthKey(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	sender := authTestUser(t, st)
	owner := authTestUser(t, st)
	visibleKey := authTestKeyID(t)
	hiddenKey := authTestKeyID(t)
	now := int(time.Now().Unix())

	mVisible, err := st.SendMessageExPts(ctx, SendMessageRequest{
		FromID: sender.ID, ToID: owner.ID, Text: "visible", Date: now,
	})
	if err != nil {
		t.Fatalf("send visible: %v", err)
	}
	mHidden, err := st.SendMessageExPts(ctx, SendMessageRequest{
		FromID: sender.ID, ToID: owner.ID, Text: "restricted", Date: now + 1,
		VisibleForAuthKeys: []string{visibleKey},
	})
	if err != nil {
		t.Fatalf("send restricted: %v", err)
	}
	t.Cleanup(func() {
		c := context.Background()
		_, _ = st.DB.ExecContext(c, `DELETE FROM messages WHERE id IN (?,?)`, mVisible.Message.ID, mHidden.Message.ID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM message_auth_key_visible WHERE message_id=?`, mHidden.Message.ID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM dialog_read WHERE owner_id=?`, owner.ID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM user_updates WHERE user_id IN (?,?)`, owner.ID, sender.ID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM user_state WHERE user_id IN (?,?)`, owner.ID, sender.ID)
	})
	if _, err := st.DB.ExecContext(ctx,
		`INSERT INTO dialog_read (owner_id, peer_id, read_inbox_max_id, read_outbox_max_id) VALUES (?,?,?,?)
		 ON DUPLICATE KEY UPDATE read_inbox_max_id=VALUES(read_inbox_max_id), read_outbox_max_id=VALUES(read_outbox_max_id)`,
		owner.ID, sender.ID, mHidden.Message.ID, mHidden.Message.ID); err != nil {
		t.Fatalf("seed dialog_read: %v", err)
	}

	inbox, outbox, err := st.ReadState(WithMessageAuthKey(ctx, visibleKey), owner.ID, sender.ID)
	if err != nil || inbox != mHidden.Message.ID || outbox != mHidden.Message.ID {
		t.Fatalf("visible key read state = %d/%d err=%v, want %d/%d", inbox, outbox, err, mHidden.Message.ID, mHidden.Message.ID)
	}
	inbox, outbox, err = st.ReadState(WithMessageAuthKey(ctx, hiddenKey), owner.ID, sender.ID)
	if err != nil || inbox != mVisible.Message.ID || outbox != mVisible.Message.ID {
		t.Fatalf("hidden key read state = %d/%d err=%v, want clamped %d/%d", inbox, outbox, err, mVisible.Message.ID, mVisible.Message.ID)
	}
}

func TestCleanupOrphanMessageVisibility(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	sender := authTestUser(t, st)
	owner := authTestUser(t, st)
	visibleKey := authTestKeyID(t)
	now := int(time.Now().Unix())

	orphan, err := st.SendMessageExPts(ctx, SendMessageRequest{
		FromID: sender.ID, ToID: owner.ID, Text: "orphan", Date: now,
		VisibleForAuthKeys: []string{visibleKey},
	})
	if err != nil {
		t.Fatalf("send orphan: %v", err)
	}
	referenced, err := st.SendMessageExPts(ctx, SendMessageRequest{
		FromID: sender.ID, ToID: owner.ID, Text: "referenced", Date: now + 1,
		VisibleForAuthKeys: []string{visibleKey},
	})
	if err != nil {
		t.Fatalf("send referenced: %v", err)
	}
	t.Cleanup(func() {
		c := context.Background()
		_, _ = st.DB.ExecContext(c, `DELETE FROM messages WHERE id IN (?,?)`, orphan.Message.ID, referenced.Message.ID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM message_auth_key_visible WHERE message_id IN (?,?)`, orphan.Message.ID, referenced.Message.ID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM user_updates WHERE user_id IN (?,?)`, owner.ID, sender.ID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM user_state WHERE user_id IN (?,?)`, owner.ID, sender.ID)
	})
	// Simulate deleted messages: drop the message rows. For the orphan, also
	// drop every update-log reference; for the referenced one keep them.
	if _, err := st.DB.ExecContext(ctx, `DELETE FROM messages WHERE id IN (?,?)`, orphan.Message.ID, referenced.Message.ID); err != nil {
		t.Fatalf("delete messages: %v", err)
	}
	if _, err := st.DB.ExecContext(ctx, `DELETE FROM user_updates WHERE message_id=?`, orphan.Message.ID); err != nil {
		t.Fatalf("delete orphan updates: %v", err)
	}

	if _, err := st.CleanupOrphanMessageVisibility(ctx, 10000); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
	count := func(id int64) int {
		t.Helper()
		var n int
		if err := st.DB.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM message_auth_key_visible WHERE message_id=?`, id).Scan(&n); err != nil {
			t.Fatalf("count visibility rows: %v", err)
		}
		return n
	}
	if n := count(orphan.Message.ID); n != 0 {
		t.Fatalf("orphan visibility rows=%d, want 0", n)
	}
	if n := count(referenced.Message.ID); n != 1 {
		t.Fatalf("update-log referenced visibility rows=%d, want 1", n)
	}
}

func TestEnsureHistoryTTLSchemaClearsOfficialAutoDelete(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	sender := authTestUser(t, st)
	official := authTestUser(t, st)
	// Use an arbitrary pair to avoid clobbering the real 777000 account; the
	// cleanup targets OfficialServiceUserID specifically, so seed directly
	// with a test user standing in for the official account is not possible.
	// Instead seed the real official id only if no user row conflicts.
	_ = sender
	_ = official
	a, b := historyTTLPair(official.ID, OfficialServiceUserID)
	if _, err := st.DB.ExecContext(ctx,
		`INSERT INTO chat_history_ttl (user_a, user_b, ttl_period) VALUES (?,?,?)
		 ON DUPLICATE KEY UPDATE ttl_period=VALUES(ttl_period)`, a, b, 86400); err != nil {
		t.Fatalf("seed chat_history_ttl: %v", err)
	}
	now := int(time.Now().Unix())
	res, err := st.SendMessageExPts(ctx, SendMessageRequest{
		FromID: OfficialServiceUserID, ToID: official.ID, Text: "old ttl msg", Date: now, TTLPeriod: 86400,
	})
	if err != nil {
		t.Fatalf("send official message: %v", err)
	}
	t.Cleanup(func() {
		c := context.Background()
		_, _ = st.DB.ExecContext(c, `DELETE FROM chat_history_ttl WHERE user_a=? AND user_b=?`, a, b)
		_, _ = st.DB.ExecContext(c, `DELETE FROM messages WHERE id=?`, res.Message.ID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM user_updates WHERE user_id IN (?,?)`, official.ID, OfficialServiceUserID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM user_state WHERE user_id IN (?,?)`, official.ID, OfficialServiceUserID)
	})

	if err := st.ensureHistoryTTLSchema(ctx); err != nil {
		t.Fatalf("ensureHistoryTTLSchema: %v", err)
	}
	var n int
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM chat_history_ttl WHERE user_a=? AND user_b=?`, a, b).Scan(&n); err != nil {
		t.Fatalf("count chat_history_ttl: %v", err)
	}
	if n != 0 {
		t.Fatalf("chat_history_ttl rows for official=%d, want 0", n)
	}
	var ttlPeriod int
	var expiresAt int64
	if err := st.DB.QueryRowContext(ctx,
		`SELECT ttl_period, expires_at FROM messages WHERE id=?`, res.Message.ID).Scan(&ttlPeriod, &expiresAt); err != nil {
		t.Fatalf("read message ttl: %v", err)
	}
	if ttlPeriod != 0 || expiresAt != 0 {
		t.Fatalf("official message ttl_period=%d expires_at=%d, want 0/0", ttlPeriod, expiresAt)
	}
}
