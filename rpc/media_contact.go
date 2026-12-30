package rpc

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/binary"
	"strings"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

const (
	maxContactCardVcardChars = 2048
	maxContactCardPhoneChars = 32
	maxContactCardNameChars  = 128
)

func contactTextOK(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	return true
}

func (d *Dispatcher) createContactCard(ctx context.Context, st *database.Store, viewerID int64, in *tg.InputMediaContact) (*database.ContactCard, error) {
	phone := strings.TrimSpace(in.PhoneNumber)
	first := strings.TrimSpace(in.FirstName)
	last := strings.TrimSpace(in.LastName)
	vcard := strings.TrimSpace(in.Vcard)
	if phone == "" && first == "" && last == "" && vcard == "" {
		return nil, authErr(400, "MEDIA_EMPTY")
	}
	if utf16Len(phone) > maxContactCardPhoneChars || utf16Len(first) > maxContactCardNameChars ||
		utf16Len(last) > maxContactCardNameChars || utf16Len(vcard) > maxContactCardVcardChars {
		return nil, authErr(400, "MEDIA_INVALID")
	}
	if !contactTextOK(phone) || !contactTextOK(first) || !contactTextOK(last) {
		return nil, authErr(400, "MEDIA_INVALID")
	}
	id, err := randomContactCardID()
	if err != nil {
		return nil, err
	}
	card := &database.ContactCard{
		ID: id, OwnerID: viewerID, Phone: phone,
		FirstName: first, LastName: last, Vcard: vcard,
	}
	card.UserID = d.resolveContactUser(ctx, st, viewerID, phone)
	if err := st.CreateContactCard(ctx, card); err != nil {
		return nil, err
	}
	return card, nil
}

func phoneDigits(phone string) string {
	var b strings.Builder
	for _, r := range phone {
		if r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func (d *Dispatcher) resolveContactUser(ctx context.Context, st *database.Store, ownerID int64, phone string) int64 {
	var target *database.User
	for _, candidate := range phoneLookupCandidates(phone) {
		if u, err := st.GetUserByPhone(ctx, candidate); err == nil && u != nil {
			target = u
			break
		}
	}
	if target == nil {
		if digits := phoneDigits(phone); len(digits) >= 5 {
			if found, err := st.UsersByPhoneDigits(ctx, []string{digits}); err == nil {
				target = found[digits]
			}
		}
	}
	if target == nil {
		return 0
	}
	if allowed, perr := d.canViewPrivacy(ctx, st, target.ID, ownerID, database.PrivacyKeyAddedByPhone); perr != nil || !allowed {
		return 0
	}
	return target.ID
}

func phoneLookupCandidates(phone string) []string {
	raw := strings.TrimSpace(phone)
	out := make([]string, 0, 2)
	if normalized, ok := normalizePhone(raw); ok && normalized != raw {
		out = append(out, normalized)
	}
	if raw != "" {
		out = append(out, raw)
	}
	return out
}

func (d *Dispatcher) loadContactCard(ctx context.Context, st *database.Store, id int64) (*database.ContactCard, error) {
	card, err := st.GetContactCard(ctx, id)
	if err != nil {
		return nil, err
	}
	if card.UserID != 0 {
		return card, nil
	}
	if uid := d.resolveContactUser(ctx, st, card.OwnerID, card.Phone); uid != 0 {
		card.UserID = uid
		if err := st.SetContactCardUser(ctx, id, uid); err != nil {
			d.log.Warn("contact card: backfill user", "card", id, "err", err)
		}
	}
	return card, nil
}

func randomContactCardID() (int64, error) {
	var buf [8]byte
	if _, err := cryptorand.Read(buf[:]); err != nil {
		return 0, err
	}
	id := int64(binary.LittleEndian.Uint64(buf[:]) & 0x7fffffffffffffff)
	if id == 0 {
		id = 1
	}
	return id, nil
}

func contactMessageMedia(card *database.ContactCard, phone string) tg.MessageMediaClass {
	return &tg.MessageMediaContact{
		PhoneNumber: phone,
		FirstName:   card.FirstName,
		LastName:    card.LastName,
		Vcard:       card.Vcard,
		UserID:      card.UserID,
	}
}

func (d *Dispatcher) contactCardUserID(ctx context.Context, st *database.Store, kind string, mediaID int64) int64 {
	if kind != database.MediaKindContact || mediaID == 0 {
		return 0
	}
	card, err := d.loadContactCard(ctx, st, mediaID)
	if err != nil {
		return 0
	}
	return card.UserID
}

func (d *Dispatcher) appendContactUsers(ctx context.Context, st *database.Store, users []tg.UserClass, viewerID int64, msgs ...database.Message) []tg.UserClass {
	if len(msgs) == 0 {
		return users
	}
	ids := make([]int64, 0, len(msgs))
	for i := range msgs {
		if id := d.contactCardUserID(ctx, st, msgs[i].MediaKind, msgs[i].MediaID); id != 0 {
			ids = append(ids, id)
		}
	}
	return d.appendUserIDs(ctx, st, users, viewerID, ids)
}

func (d *Dispatcher) appendContactUser(ctx context.Context, st *database.Store, users []tg.UserClass, viewerID int64, kind string, mediaID int64) []tg.UserClass {
	id := d.contactCardUserID(ctx, st, kind, mediaID)
	if id == 0 {
		return users
	}
	return d.appendUserIDs(ctx, st, users, viewerID, []int64{id})
}

func (d *Dispatcher) appendUserIDs(ctx context.Context, st *database.Store, users []tg.UserClass, viewerID int64, ids []int64) []tg.UserClass {
	if len(ids) == 0 {
		return users
	}
	seen := make(map[int64]bool, len(users))
	for _, user := range users {
		if value, ok := user.(*tg.User); ok {
			seen[value.ID] = true
		}
	}
	pending := make([]int64, 0, len(ids))
	for _, id := range ids {
		if id == 0 || seen[id] {
			continue
		}
		seen[id] = true
		pending = append(pending, id)
	}
	if len(pending) == 0 {
		return users
	}
	aliases := d.contactAliasMapFor(ctx, st, viewerID, pending...)
	rows, err := st.GetUsersByIDs(ctx, pending)
	if err != nil {
		return users
	}
	byID := make(map[int64]*database.User, len(rows))
	for i := range rows {
		byID[rows[i].ID] = &rows[i]
	}
	for _, id := range pending {
		if u := byID[id]; u != nil {
			users = append(users, d.userTLFor(ctx, st, contactDisplay(u, aliases), viewerID))
		}
	}
	return users
}
