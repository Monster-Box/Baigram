package rpc

import (
	"context"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func TestDeleteMessagesPushRespectsVisibleKeys(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	ctx := context.Background()

	u := newTestUser(t, st, "PushU")
	sender := newTestUser(t, st, "PushS")

	visibleSess := newAuthTestSession(t)
	visibleSess.SetUserID(u.ID)
	visibleKey := normalizeKeyHex(visibleSess.AuthKey.AuthKeyIDHex())

	now := int(time.Now().Unix())
	sent, err := st.SendMessageExPts(ctx, database.SendMessageRequest{
		FromID: sender.ID, ToID: u.ID, Text: "restricted", Date: now,
		VisibleForAuthKeys: []string{visibleKey},
	})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	msgID := sent.Message.ID
	t.Cleanup(func() {
		c := context.Background()
		_, _ = st.DB.ExecContext(c, `DELETE FROM message_auth_key_visible WHERE message_id=?`, msgID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM message_auth_key_hidden WHERE message_id=?`, msgID)
	})

	var broadcastCalls int
	var pushedKeys []string
	d.SetPusher(func(userID int64, obj bin.Object) int {
		broadcastCalls++
		return 1
	})
	d.SetKeyPusher(func(userID int64, keys []string, obj bin.Object) int {
		pushedKeys = append(pushedKeys, keys...)
		return len(keys)
	})

	if _, err := callRPCAsErr(t, d, visibleSess, &tg.MessagesDeleteMessagesRequest{
		ID: []int{int(msgID)}, Revoke: true,
	}); err != nil {
		t.Fatalf("deleteMessages: %v", err)
	}
	if broadcastCalls != 0 {
		t.Fatalf("broadcast push called %d times for a restricted message, want 0", broadcastCalls)
	}
	if len(pushedKeys) == 0 {
		t.Fatal("no key-targeted push for the visible device")
	}
	for _, k := range pushedKeys {
		if k != visibleKey {
			t.Fatalf("pushed to key %s, want only %s", k, visibleKey)
		}
	}
}

func TestDeleteMessagesPushFiltersPerDeviceAndKeepsPtsCount(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	ctx := context.Background()

	u := newTestUser(t, st, "PushGrpU")
	sender := newTestUser(t, st, "PushGrpS")

	sessK1 := newAuthTestSession(t)
	sessK1.SetUserID(sender.ID)
	sessK2 := newAuthTestSession(t)
	sessK2.SetUserID(sender.ID)
	k1 := normalizeKeyHex(sessK1.AuthKey.AuthKeyIDHex())
	k2 := normalizeKeyHex(sessK2.AuthKey.AuthKeyIDHex())

	now := int(time.Now().Unix())
	sent1, err := st.SendMessageExPts(ctx, database.SendMessageRequest{
		FromID: sender.ID, ToID: u.ID, Text: "only k1", Date: now,
		VisibleForAuthKeys: []string{k1},
	})
	if err != nil {
		t.Fatalf("send 1: %v", err)
	}
	sent2, err := st.SendMessageExPts(ctx, database.SendMessageRequest{
		FromID: sender.ID, ToID: u.ID, Text: "k1 and k2", Date: now,
		VisibleForAuthKeys: []string{k1, k2},
	})
	if err != nil {
		t.Fatalf("send 2: %v", err)
	}
	id1, id2 := sent1.Message.ID, sent2.Message.ID
	t.Cleanup(func() {
		c := context.Background()
		_, _ = st.DB.ExecContext(c, `DELETE FROM message_auth_key_visible WHERE message_id IN (?,?)`, id1, id2)
		_, _ = st.DB.ExecContext(c, `DELETE FROM message_auth_key_hidden WHERE message_id IN (?,?)`, id1, id2)
		_, _ = st.DB.ExecContext(c, `DELETE FROM messages WHERE id IN (?,?)`, id1, id2)
	})

	type keyPush struct {
		userID int64
		key    string
		ids    []int
		pts    int
		ptsCnt int
	}
	var broadcasts int
	var keyPushes []keyPush
	d.SetPusher(func(userID int64, obj bin.Object) int {
		broadcasts++
		return 1
	})
	d.SetKeyPusher(func(userID int64, keys []string, obj bin.Object) int {
		updates, ok := obj.(*tg.Updates)
		if !ok {
			return 0
		}
		for _, upd := range updates.Updates {
			del, ok := upd.(*tg.UpdateDeleteMessages)
			if !ok {
				continue
			}
			for _, key := range keys {
				keyPushes = append(keyPushes, keyPush{
					userID: userID, key: key, ids: append([]int(nil), del.Messages...),
					pts: del.Pts, ptsCnt: del.PtsCount,
				})
			}
		}
		return len(keys)
	})

	callRPCAs(t, d, sessK1, &tg.MessagesDeleteMessagesRequest{
		ID: []int{int(id1), int(id2)}, Revoke: true,
	})
	if broadcasts != 0 {
		t.Fatalf("broadcast push called %d times for restricted ids, want 0", broadcasts)
	}
	got := map[string][]int{}
	ptsCnt := map[string]int{}
	for _, p := range keyPushes {
		if p.userID != sender.ID {
			continue
		}
		got[p.key] = p.ids
		ptsCnt[p.key] = p.ptsCnt
	}
	if len(got[k1]) != 2 || len(got[k2]) != 1 || got[k2][0] != int(id2) {
		t.Fatalf("per-key delete pushes = %+v, want %s:[both] %s:[%d]", got, k1, k2, id2)
	}
	for _, key := range []string{k1, k2} {
		if ptsCnt[key] != 2 {
			t.Fatalf("PtsCount for %s = %d, want 2 (total server pts increments)", key, ptsCnt[key])
		}
	}
}

func TestSweepExpiredMessagesPushRespectsVisibility(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "SweepVisA")
	bob := newTestUser(t, st, "SweepVisB")
	visibleSess := newAuthTestSession(t)
	visibleSess.SetUserID(bob.ID)
	visibleKey := normalizeKeyHex(visibleSess.AuthKey.AuthKeyIDHex())

	now := int(time.Now().Unix())
	sent, err := st.SendMessageExPts(ctx, database.SendMessageRequest{
		FromID: alice.ID, ToID: bob.ID, Text: "expiring restricted", Date: now,
		VisibleForAuthKeys: []string{visibleKey},
	})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	msgID := sent.Message.ID
	t.Cleanup(func() {
		c := context.Background()
		_, _ = st.DB.ExecContext(c, `DELETE FROM message_auth_key_visible WHERE message_id=?`, msgID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM message_auth_key_hidden WHERE message_id=?`, msgID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM messages WHERE id=?`, msgID)
	})
	if _, err := st.DB.ExecContext(ctx, `UPDATE messages SET expires_at=? WHERE id=?`, now-10, msgID); err != nil {
		t.Fatalf("backdate expires_at: %v", err)
	}

	var broadcasts int
	type keyPush struct {
		userID int64
		key    string
	}
	var keyPushes []keyPush
	d.SetPusher(func(userID int64, obj bin.Object) int {
		broadcasts++
		return 1
	})
	d.SetKeyPusher(func(userID int64, keys []string, obj bin.Object) int {
		for _, k := range keys {
			keyPushes = append(keyPushes, keyPush{userID: userID, key: k})
		}
		return len(keys)
	})

	n, err := d.SweepExpiredMessages(ctx)
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if n != 1 {
		t.Fatalf("swept = %d, want 1", n)
	}
	if broadcasts != 0 {
		t.Fatalf("broadcast push called %d times for restricted expired message, want 0", broadcasts)
	}
	pushedToBob := false
	for _, p := range keyPushes {
		if p.key != visibleKey {
			t.Fatalf("sweep push targeted key %s, want only %s", p.key, visibleKey)
		}
		if p.userID == bob.ID {
			pushedToBob = true
		}
	}
	if !pushedToBob {
		t.Fatal("sweep pushed nothing to the visible device's user")
	}
}

func TestPinPushAndServiceMessageRespectVisibility(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	ctx := context.Background()

	u := newTestUser(t, st, "PinVisU")
	peer := newTestUser(t, st, "PinVisP")
	visibleSess := newAuthTestSession(t)
	visibleSess.SetUserID(u.ID)
	visibleKey := normalizeKeyHex(visibleSess.AuthKey.AuthKeyIDHex())

	now := int(time.Now().Unix())
	sent, err := st.SendMessageExPts(ctx, database.SendMessageRequest{
		FromID: u.ID, ToID: peer.ID, Text: "restricted pin target", Date: now,
		VisibleForAuthKeys: []string{visibleKey},
	})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	msgID := sent.Message.ID

	var broadcasts int
	var keyPushes []string
	d.SetPusher(func(userID int64, obj bin.Object) int {
		broadcasts++
		return 1
	})
	d.SetKeyPusher(func(userID int64, keys []string, obj bin.Object) int {
		keyPushes = append(keyPushes, keys...)
		return len(keys)
	})

	out := callRPCAs(t, d, visibleSess, &tg.MessagesUpdatePinnedMessageRequest{
		Peer: &tg.InputPeerUser{UserID: peer.ID, AccessHash: peer.AccessHash},
		ID:   int(msgID),
	})
	updates, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("updatePinnedMessage returned %T", out)
	}
	pin, svc := findPinUpdates(t, updates.Updates)
	if pin == nil || !pin.Pinned || svc == nil || svc.ID == 0 {
		t.Fatalf("missing pin/service update: %+v", updates.Updates)
	}
	svcID := int64(svc.ID)
	t.Cleanup(func() {
		c := context.Background()
		_, _ = st.DB.ExecContext(c, `DELETE FROM message_auth_key_visible WHERE message_id IN (?,?)`, msgID, svcID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM message_auth_key_hidden WHERE message_id IN (?,?)`, msgID, svcID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM message_pins WHERE msg_id=?`, msgID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM messages WHERE id IN (?,?)`, msgID, svcID)
	})

	if broadcasts != 0 {
		t.Fatalf("broadcast push called %d times for restricted pin, want 0", broadcasts)
	}
	if len(keyPushes) == 0 {
		t.Fatal("no key-targeted pin push")
	}
	for _, k := range keyPushes {
		if k != visibleKey {
			t.Fatalf("pin push targeted key %s, want only %s", k, visibleKey)
		}
	}
	var svcVisRows int
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM message_auth_key_visible WHERE message_id=? AND auth_key_id=?`, svcID, visibleKey).Scan(&svcVisRows); err != nil {
		t.Fatalf("count svc visible rows: %v", err)
	}
	if svcVisRows != 1 {
		t.Fatalf("pin service message visibility rows for %s = %d, want 1", visibleKey, svcVisRows)
	}
	// A device without the visible key must not see the pin announcement.
	hiddenCtx := database.WithMessageAuthKey(ctx, "00"+visibleKey[2:])
	if _, err := st.GetMessageInConv(hiddenCtx, u.ID, peer.ID, svcID); err == nil {
		t.Fatal("pin service message visible to an unauthorized device")
	}
}

func TestReadHistoryPushClampsBoundaryPerDevice(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "RHAlice")
	bob := newTestUser(t, st, "RHBob")
	aliceSess, aliceRawKey := authTestKeyedSession(t, alice.ID)
	aliceKey := normalizeKeyHex(aliceRawKey)
	_, bobRawKey := authTestKeyedSession(t, bob.ID)
	bobKey := normalizeKeyHex(bobRawKey)
	if _, err := st.UpsertAuthorization(ctx, database.Authorization{AuthKeyID: bobKey, UserID: bob.ID}); err != nil {
		t.Fatalf("upsert bob authorization: %v", err)
	}

	now := int(time.Now().Unix())
	send := func(text string, keys []string) int64 {
		t.Helper()
		res, err := st.SendMessageExPts(ctx, database.SendMessageRequest{
			FromID: bob.ID, ToID: alice.ID, Text: text, Date: now,
			VisibleForAuthKeys: keys,
		})
		if err != nil {
			t.Fatalf("send %s: %v", text, err)
		}
		return res.Message.ID
	}
	mA := send("visible before", nil)
	mB := send("hidden boundary", []string{aliceKey})
	mC := send("visible after", nil)
	t.Cleanup(func() {
		c := context.Background()
		_, _ = st.DB.ExecContext(c, `DELETE FROM authorizations WHERE auth_key_id=?`, bobKey)
		_, _ = st.DB.ExecContext(c, `DELETE FROM message_auth_key_visible WHERE message_id IN (?,?,?)`, mA, mB, mC)
		_, _ = st.DB.ExecContext(c, `DELETE FROM message_auth_key_hidden WHERE message_id IN (?,?,?)`, mA, mB, mC)
		_, _ = st.DB.ExecContext(c, `DELETE FROM messages WHERE id IN (?,?,?)`, mA, mB, mC)
		_, _ = st.DB.ExecContext(c, `DELETE FROM dialog_read WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})

	var broadcasts int
	type keyPush struct {
		userID int64
		key    string
		maxID  int
	}
	var keyPushes []keyPush
	d.SetPusher(func(userID int64, obj bin.Object) int {
		broadcasts++
		return 1
	})
	d.SetKeyPusher(func(userID int64, keys []string, obj bin.Object) int {
		updates, ok := obj.(*tg.Updates)
		if !ok {
			return 0
		}
		for _, upd := range updates.Updates {
			ro, ok := upd.(*tg.UpdateReadHistoryOutbox)
			if !ok {
				continue
			}
			for _, k := range keys {
				keyPushes = append(keyPushes, keyPush{userID: userID, key: k, maxID: ro.MaxID})
			}
		}
		return len(keys)
	})

	callRPCAs(t, d, aliceSess, &tg.MessagesReadHistoryRequest{
		Peer:  inputPeerOf(bob),
		MaxID: int(mB),
	})

	if broadcasts != 0 {
		t.Fatalf("broadcast push called %d times for restricted read boundary, want 0", broadcasts)
	}
	pushedToBob := false
	for _, p := range keyPushes {
		if p.userID != bob.ID {
			continue
		}
		pushedToBob = true
		if p.key != bobKey {
			t.Fatalf("peer push targeted key %s, want only %s", p.key, bobKey)
		}
		if int64(p.maxID) != mA {
			t.Fatalf("peer UpdateReadHistoryOutbox MaxID = %d, want %d (clamped <= boundary %d, not %d)", p.maxID, mA, mB, mC)
		}
	}
	if !pushedToBob {
		t.Fatal("visible peer device received no clamped read-boundary push")
	}
}

func TestTypingEmojiInteractionNotPushedToInvisibleDevice(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	ctx := context.Background()

	alice := newTestUser(t, st, "TypAlice")
	bob := newTestUser(t, st, "TypBob")
	aliceSess, aliceRawKey := authTestKeyedSession(t, alice.ID)
	aliceKey := normalizeKeyHex(aliceRawKey)
	_, bobRawKey := authTestKeyedSession(t, bob.ID)
	bobKey := normalizeKeyHex(bobRawKey)

	now := int(time.Now().Unix())
	sent, err := st.SendMessageExPts(ctx, database.SendMessageRequest{
		FromID: bob.ID, ToID: alice.ID, Text: "restricted", Date: now,
		VisibleForAuthKeys: []string{aliceKey},
	})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	msgID := sent.Message.ID
	t.Cleanup(func() {
		c := context.Background()
		_, _ = st.DB.ExecContext(c, `DELETE FROM message_auth_key_visible WHERE message_id=?`, msgID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM message_auth_key_hidden WHERE message_id=?`, msgID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM messages WHERE id=?`, msgID)
	})

	var broadcasts int
	var pushedKeys []string
	d.SetPusher(func(userID int64, obj bin.Object) int {
		broadcasts++
		return 1
	})
	d.SetKeyPusher(func(userID int64, keys []string, obj bin.Object) int {
		pushedKeys = append(pushedKeys, keys...)
		return len(keys)
	})

	callRPCAs(t, d, aliceSess, &tg.MessagesSetTypingRequest{
		Peer: inputPeerOf(bob),
		Action: &tg.SendMessageEmojiInteraction{
			Emoticon:    "👍",
			MsgID:       int(msgID),
			Interaction: tg.DataJSON{Data: `{"v":1,"t":0.1,"a":[]}`},
		},
	})
	if broadcasts != 0 {
		t.Fatalf("broadcast push called %d times for interaction on restricted message, want 0", broadcasts)
	}
	for _, k := range pushedKeys {
		if k == bobKey {
			t.Fatalf("interaction referencing hidden message %d pushed to peer key %s", msgID, bobKey)
		}
	}
}
