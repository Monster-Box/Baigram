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
