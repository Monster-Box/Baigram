package rpc

import (
	"context"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

func callRPCAtCanon(t *testing.T, d *Dispatcher, sess *mtp.Session, req bin.Object) (layerx.Out, error) {
	t.Helper()
	var b bin.Buffer
	if err := req.Encode(&b); err != nil {
		t.Fatalf("encode request: %v", err)
	}
	taken, err := d.table.TakeOpt(layerx.Canon, &b, layerx.Opts{})
	if err != nil {
		t.Fatalf("take request: %v", err)
	}
	return d.table.Serve(withRPCSession(context.Background(), sess), taken)
}

func TestSendMessageCarriesEntitiesAndReply(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "EntA")
	time.Sleep(time.Millisecond)
	bob := newTestUser(t, st, "EntB")
	ctx := context.Background()

	first, _, _, err := d.sendPrivateMessage(ctx, st, alice.ID, bob, privateSend{
		text: "hello", date: int(time.Now().Unix()), randomID: 7001,
	})
	if err != nil {
		t.Fatalf("seed message: %v", err)
	}

	out, err := callRPCAtCanon(t, d, testSession(alice.ID), &tg.MessagesSendMessageRequest{
		Peer:     inputPeerOf(bob),
		Message:  "bold text",
		RandomID: 7002,
		ReplyTo:  &tg.InputReplyToMessage{ReplyToMsgID: int(first.ID)},
		Entities: []tg.MessageEntityClass{
			&tg.MessageEntityBold{Offset: 0, Length: 4},
		},
	})
	if err != nil {
		t.Fatalf("sendMessage: %v", err)
	}
	msgs := updatesMessages(t, out)
	if len(msgs) != 1 {
		t.Fatalf("messages = %d", len(msgs))
	}
	msg := msgs[0]
	if len(msg.Entities) != 1 {
		t.Fatalf("entities = %#v", msg.Entities)
	}
	bold, ok := msg.Entities[0].(*tg.MessageEntityBold)
	if !ok {
		t.Fatalf("entity type = %T", msg.Entities[0])
	}
	if bold.Offset != 0 || bold.Length != 4 {
		t.Fatalf("entity span = %d,%d", bold.Offset, bold.Length)
	}
	reply, ok := msg.ReplyTo.(*tg.MessageReplyHeader)
	if !ok || reply.ReplyToMsgID != int(first.ID) {
		t.Fatalf("reply = %#v", msg.ReplyTo)
	}
}

func TestEditSetsEditDateWithoutPtsGap(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "EditPtsA")
	time.Sleep(time.Millisecond)
	bob := newTestUser(t, st, "EditPtsB")
	ctx := context.Background()

	msg, _, _, err := d.sendPrivateMessage(ctx, st, alice.ID, bob, privateSend{
		text: "before", date: int(time.Now().Unix()), randomID: 7101,
	})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	var ptsAfterSend int
	if err := st.DB.QueryRow(`SELECT pts FROM user_state WHERE user_id=?`, alice.ID).Scan(&ptsAfterSend); err != nil {
		t.Fatalf("read pts: %v", err)
	}
	if _, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesEditMessageRequest{
		Peer: inputPeerOf(bob), ID: int(msg.ID), Message: "after",
	}); err != nil {
		t.Fatalf("edit: %v", err)
	}
	var editDate int
	if err := st.DB.QueryRow(`SELECT edit_date FROM messages WHERE id=?`, msg.ID).Scan(&editDate); err != nil {
		t.Fatalf("read edit_date: %v", err)
	}
	if editDate == 0 {
		t.Fatal("edit_date not stored")
	}
	var ptsAfterEdit int
	if err := st.DB.QueryRow(`SELECT pts FROM user_state WHERE user_id=?`, alice.ID).Scan(&ptsAfterEdit); err != nil {
		t.Fatalf("read pts: %v", err)
	}
	if ptsAfterEdit != ptsAfterSend+1 {
		t.Fatalf("pts after edit = %d, want %d", ptsAfterEdit, ptsAfterSend+1)
	}
	if _, _, _, err := d.sendPrivateMessage(ctx, st, alice.ID, bob, privateSend{
		text: "next", date: int(time.Now().Unix()), randomID: 7102,
	}); err != nil {
		t.Fatalf("send next: %v", err)
	}
	var ptsAfterNext int
	if err := st.DB.QueryRow(`SELECT pts FROM user_state WHERE user_id=?`, alice.ID).Scan(&ptsAfterNext); err != nil {
		t.Fatalf("read pts: %v", err)
	}
	if ptsAfterNext != ptsAfterEdit+1 {
		t.Fatalf("pts gap: afterEdit=%d afterNext=%d", ptsAfterEdit, ptsAfterNext)
	}
	var seq int
	if err := st.DB.QueryRow(`SELECT seq FROM user_state WHERE user_id=?`, alice.ID).Scan(&seq); err != nil {
		t.Fatalf("read seq: %v", err)
	}
	if seq != 0 {
		t.Fatalf("seq = %d, want 0", seq)
	}
}

func TestVoicePrivacyBlocksVoiceMessages(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "VoiceA")
	bob := newTestUser(t, st, "VoiceB")
	ctx := context.Background()
	if err := st.SetPrivacyRules(ctx, bob.ID, database.PrivacyKeyVoiceMessages, []database.PrivacyRule{
		{Kind: database.PrivacyDisallowAll},
	}); err != nil {
		t.Fatalf("set privacy: %v", err)
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM documents WHERE owner_id=?`, alice.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM upload_receipts WHERE owner_id=?`, alice.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM user_privacy WHERE user_id=?`, bob.ID)
	})

	ms, err := d.mediaStore()
	if err != nil {
		t.Fatalf("media store: %v", err)
	}
	fileID := time.Now().UnixNano() & 0x3fffffffffffffff
	parts := seedUploadParts(t, ms, alice.ID, fileID, []byte("voice-bytes"), 1<<20)

	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(bob),
		Media: &tg.InputMediaUploadedDocument{
			File:     &tg.InputFile{ID: fileID, Parts: parts},
			MimeType: "audio/ogg",
			Attributes: []tg.DocumentAttributeClass{
				&tg.DocumentAttributeAudio{Voice: true, Duration: 3},
			},
		},
		RandomID: 7201,
	})
	if err == nil {
		t.Fatal("voice message must be rejected")
	}
	requireRPCError(t, err, "VOICE_MESSAGES_FORBIDDEN")
}
