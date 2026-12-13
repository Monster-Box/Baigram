package rpc

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func TestSendMediaContactCard(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "CardA")
	bob := newTestUser(t, st, "CardB")
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM contact_cards WHERE owner_id IN (?,?)`, alice.ID, bob.ID)
	})

	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(bob),
		Media: &tg.InputMediaContact{
			PhoneNumber: bob.Phone,
			FirstName:   "Bobby",
			LastName:    "Tables",
			Vcard:       "BEGIN:VCARD\nFN:Bobby Tables\nEND:VCARD",
		},
		Message:  "contact",
		RandomID: time.Now().UnixNano() & 0x3fffffffffffffff,
	})
	if err != nil {
		t.Fatalf("sendMedia contact: %v", err)
	}
	msgs := updatesMessages(t, out)
	if len(msgs) != 1 {
		t.Fatalf("expected one message, got %d", len(msgs))
	}
	card, ok := msgs[0].Media.(*tg.MessageMediaContact)
	if !ok {
		t.Fatalf("media type %T", msgs[0].Media)
	}
	if card.PhoneNumber != bob.Phone || card.FirstName != "Bobby" || card.LastName != "Tables" {
		t.Fatalf("card fields: %#v", card)
	}
	if card.UserID != bob.ID {
		t.Fatalf("card user id=%d, want %d", card.UserID, bob.ID)
	}
	updates, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("updates type %T", out)
	}
	if !hasUser(updates.Users, bob.ID) {
		t.Fatalf("contact user missing from updates.users: %#v", updates.Users)
	}

	kind, id, _, _ := messageMediaRow(t, st, alice.ID, bob.ID)
	if kind != database.MediaKindContact || id == 0 {
		t.Fatalf("stored media kind=%s id=%d", kind, id)
	}

	hist, err := callRPCAsErr(t, d, testSession(bob.ID), &tg.MessagesGetHistoryRequest{
		Peer: inputPeerOf(alice), Limit: 10,
	})
	if err != nil {
		t.Fatalf("getHistory: %v", err)
	}
	history := searchMessages(t, hist)
	if len(history) != 1 {
		t.Fatalf("history len %d", len(history))
	}
	received, ok := history[0].(*tg.Message)
	if !ok {
		t.Fatalf("history message %T", history[0])
	}
	got, ok := received.Media.(*tg.MessageMediaContact)
	if !ok {
		t.Fatalf("history media %T", received.Media)
	}
	if got.PhoneNumber != bob.Phone || got.UserID != bob.ID {
		t.Fatalf("history card %#v", got)
	}
	if slice, ok := hist.(*tg.MessagesMessagesSlice); ok && !hasUser(slice.Users, bob.ID) {
		t.Fatalf("contact user missing from history users")
	}
}

func TestSendMediaContactPrivacyBlocksUserLink(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "CardP")
	bob := newTestUser(t, st, "CardQ")
	carol := newTestUser(t, st, "CardR")
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM contact_cards WHERE owner_id=?`, alice.ID)
	})
	if _, err := st.DB.ExecContext(ctx,
		`INSERT INTO user_privacy (user_id, pkey, rules) VALUES (?,?,?)
		 ON DUPLICATE KEY UPDATE rules=VALUES(rules)`,
		carol.ID, database.PrivacyKeyAddedByPhone, `[{"kind":"disallow_all"}]`); err != nil {
		t.Fatalf("restrict privacy: %v", err)
	}

	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(bob),
		Media: &tg.InputMediaContact{
			PhoneNumber: carol.Phone,
			FirstName:   "Carol",
		},
		RandomID: time.Now().UnixNano() & 0x3fffffffffffffff,
	})
	if err != nil {
		t.Fatalf("sendMedia contact: %v", err)
	}
	msgs := updatesMessages(t, out)
	if len(msgs) != 1 {
		t.Fatalf("expected one message, got %d", len(msgs))
	}
	card, ok := msgs[0].Media.(*tg.MessageMediaContact)
	if !ok {
		t.Fatalf("media type %T", msgs[0].Media)
	}
	if card.UserID != 0 {
		t.Fatalf("hidden phone resolved to user %d", card.UserID)
	}
	if card.PhoneNumber != carol.Phone {
		t.Fatalf("phone %q, want %q", card.PhoneNumber, carol.Phone)
	}
	updates, ok := out.(*tg.Updates)
	if !ok {
		t.Fatalf("updates type %T", out)
	}
	if hasUser(updates.Users, carol.ID) {
		t.Fatalf("restricted user leaked into updates.users")
	}
}

func TestSendMediaContactUnregisteredPhone(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "CardU")
	bob := newTestUser(t, st, "CardV")
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM contact_cards WHERE owner_id=?`, alice.ID)
	})

	phone := fmt.Sprintf("+1999%08d", randomPhoneSuffix(t))
	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(bob),
		Media: &tg.InputMediaContact{
			PhoneNumber: phone,
			FirstName:   "Nobody",
		},
		RandomID: time.Now().UnixNano() & 0x3fffffffffffffff,
	})
	if err != nil {
		t.Fatalf("sendMedia contact: %v", err)
	}
	msgs := updatesMessages(t, out)
	if len(msgs) != 1 {
		t.Fatalf("expected one message, got %d", len(msgs))
	}
	card, ok := msgs[0].Media.(*tg.MessageMediaContact)
	if !ok {
		t.Fatalf("media type %T", msgs[0].Media)
	}
	if card.UserID != 0 {
		t.Fatalf("unregistered phone resolved to user %d", card.UserID)
	}
	if card.PhoneNumber != phone {
		t.Fatalf("phone %q, want %q", card.PhoneNumber, phone)
	}
}

func TestSendMediaContactValidation(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "CardX")
	bob := newTestUser(t, st, "CardY")

	_, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer:     inputPeerOf(bob),
		Media:    &tg.InputMediaContact{},
		RandomID: time.Now().UnixNano() & 0x3fffffffffffffff,
	})
	requireRPCError(t, err, "MEDIA_EMPTY")

	_, err = callRPCAsErr(t, d, testSession(alice.ID), &tg.MessagesSendMediaRequest{
		Peer: inputPeerOf(bob),
		Media: &tg.InputMediaContact{
			PhoneNumber: "+15551234567",
			FirstName:   strings.Repeat("n", 129),
		},
		RandomID: time.Now().UnixNano() & 0x3fffffffffffffff,
	})
	requireRPCError(t, err, "MEDIA_INVALID")
}

func hasUser(users []tg.UserClass, id int64) bool {
	for _, user := range users {
		if value, ok := user.(*tg.User); ok && value.ID == id {
			return true
		}
	}
	return false
}

func TestContactCardResolvesFormattedPhone(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "CardF")
	bob := newTestUser(t, st, "CardG")
	ctx := context.Background()
	digits := phoneDigits(bob.Phone)
	formatted := "+" + digits[:2] + " " + digits[2:5] + " " + digits[5:]
	cardID := time.Now().UnixNano() & 0x3fffffffffffffff
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM contact_cards WHERE id=?`, cardID)
	})
	if err := st.CreateContactCard(ctx, &database.ContactCard{
		ID: cardID, OwnerID: alice.ID, Phone: formatted, FirstName: "Bobby",
	}); err != nil {
		t.Fatalf("create card: %v", err)
	}
	if _, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: alice.ID, ToID: bob.ID, Date: int(time.Now().Unix()),
		MediaKind: database.MediaKindContact, MediaID: cardID,
	}); err != nil {
		t.Fatalf("send message: %v", err)
	}

	hist, err := callRPCAsErr(t, d, testSession(bob.ID), &tg.MessagesGetHistoryRequest{
		Peer: inputPeerOf(alice), Limit: 10,
	})
	if err != nil {
		t.Fatalf("getHistory: %v", err)
	}
	history := searchMessages(t, hist)
	if len(history) != 1 {
		t.Fatalf("history len %d", len(history))
	}
	message, ok := history[0].(*tg.Message)
	if !ok {
		t.Fatalf("history message %T", history[0])
	}
	media, ok := message.Media.(*tg.MessageMediaContact)
	if !ok {
		t.Fatalf("media %T", message.Media)
	}
	if media.UserID != bob.ID {
		t.Fatalf("user id=%d, want %d", media.UserID, bob.ID)
	}
	if media.PhoneNumber != formatted {
		t.Fatalf("phone %q, want %q", media.PhoneNumber, formatted)
	}
	persisted, err := st.GetContactCard(ctx, cardID)
	if err != nil {
		t.Fatalf("reload card: %v", err)
	}
	if persisted.UserID != bob.ID {
		t.Fatalf("backfilled user id=%d, want %d", persisted.UserID, bob.ID)
	}
}

func TestContactCardResolvesSpacedStoredPhone(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "CardS")
	spaced := fmt.Sprintf("+86 %03d %04d", randomPhoneSuffix(t)%1000, randomPhoneSuffix(t)%10000)
	ctx := context.Background()
	target, err := st.CreateUser(ctx, spaced, "Spaced", "Owner")
	if err != nil {
		t.Fatalf("create spaced user: %v", err)
	}
	cardID := time.Now().UnixNano() & 0x3fffffffffffffff
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM contact_cards WHERE id=?`, cardID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM messages WHERE from_id=? OR to_id=?`, target.ID, target.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, target.ID)
	})
	if err := st.CreateContactCard(ctx, &database.ContactCard{
		ID: cardID, OwnerID: alice.ID, Phone: spaced, FirstName: "Spaced",
	}); err != nil {
		t.Fatalf("create card: %v", err)
	}
	if _, _, err := st.SendMessageEx(ctx, database.SendMessageRequest{
		FromID: alice.ID, ToID: target.ID, Date: int(time.Now().Unix()),
		MediaKind: database.MediaKindContact, MediaID: cardID,
	}); err != nil {
		t.Fatalf("send message: %v", err)
	}
	hist, err := callRPCAsErr(t, d, testSession(target.ID), &tg.MessagesGetHistoryRequest{
		Peer: inputPeerOf(alice), Limit: 10,
	})
	if err != nil {
		t.Fatalf("getHistory: %v", err)
	}
	history := searchMessages(t, hist)
	if len(history) != 1 {
		t.Fatalf("history len %d", len(history))
	}
	message, ok := history[0].(*tg.Message)
	if !ok {
		t.Fatalf("history message %T", history[0])
	}
	media, ok := message.Media.(*tg.MessageMediaContact)
	if !ok {
		t.Fatalf("media %T", message.Media)
	}
	if media.UserID != target.ID {
		t.Fatalf("user id=%d, want %d", media.UserID, target.ID)
	}
}
