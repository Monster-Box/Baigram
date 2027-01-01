package rpc

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf16"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
	"golang.org/x/sync/singleflight"

	"github.com/Monster-Box/Baigram/database"
)

const (
	contactsCacheTTL    = 30 * time.Second
	maxImportContacts   = 1000
	maxContactNameChars = 64
	maxContactNoteChars = 512
)

type contactsCacheEntry struct {
	forward map[int64]struct{}
	reverse map[int64]struct{}
	avatars map[int64]int64
	expires time.Time
}

type contactsCache struct {
	mu    sync.Mutex
	items map[int64]contactsCacheEntry
	epoch uint64
	sf    singleflight.Group
}

func newContactsCache() *contactsCache {
	return &contactsCache{items: make(map[int64]contactsCacheEntry)}
}

func (c *contactsCache) get(ctx context.Context, st *database.Store, viewerID int64) (map[int64]struct{}, map[int64]struct{}, map[int64]int64) {
	c.mu.Lock()
	if e, ok := c.items[viewerID]; ok && time.Now().Before(e.expires) {
		forward, reverse, avatars := e.forward, e.reverse, e.avatars
		c.mu.Unlock()
		return forward, reverse, avatars
	}
	c.mu.Unlock()

	v, _, _ := c.sf.Do(strconv.FormatInt(viewerID, 10), func() (any, error) {
		c.mu.Lock()
		if e, ok := c.items[viewerID]; ok && time.Now().Before(e.expires) {
			c.mu.Unlock()
			return e, nil
		}
		epoch := c.epoch
		c.mu.Unlock()
		forward, reverse, err := st.ContactSets(ctx, viewerID)
		if err != nil {
			return contactsCacheEntry{}, err
		}
		avatars, err := st.ContactAvatarIDs(ctx, viewerID)
		if err != nil {
			return contactsCacheEntry{}, err
		}
		e := contactsCacheEntry{forward: forward, reverse: reverse, avatars: avatars, expires: time.Now().Add(contactsCacheTTL)}
		c.mu.Lock()
		if epoch == c.epoch {
			if len(c.items) >= hotCacheEntries {
				c.pruneLocked()
			}
			c.items[viewerID] = e
		}
		c.mu.Unlock()
		return e, nil
	})
	e, _ := v.(contactsCacheEntry)
	if e.forward == nil {
		e.forward = map[int64]struct{}{}
	}
	if e.reverse == nil {
		e.reverse = map[int64]struct{}{}
	}
	if e.avatars == nil {
		e.avatars = map[int64]int64{}
	}
	return e.forward, e.reverse, e.avatars
}

func (c *contactsCache) invalidate(ids ...int64) {
	c.mu.Lock()
	c.epoch++
	for _, id := range ids {
		delete(c.items, id)
	}
	c.mu.Unlock()
}

func (c *contactsCache) invalidateAll() {
	c.mu.Lock()
	c.epoch++
	c.items = make(map[int64]contactsCacheEntry)
	c.mu.Unlock()
}

func (c *contactsCache) pruneLocked() {
	now := time.Now()
	for k, e := range c.items {
		if now.After(e.expires) {
			delete(c.items, k)
		}
	}
	for k := range c.items {
		if len(c.items) < hotCacheEntries {
			break
		}
		delete(c.items, k)
	}
}

type viewerContacts struct {
	contacts map[int64]struct{}
	savedBy  map[int64]struct{}
	avatars  map[int64]int64
}

func (v *viewerContacts) avatarOf(id int64) int64 {
	if v == nil {
		return 0
	}
	return v.avatars[id]
}

func (v *viewerContacts) isContact(id int64) bool {
	if v == nil {
		return false
	}
	_, ok := v.contacts[id]
	return ok
}

func (v *viewerContacts) isSavedBy(id int64) bool {
	if v == nil {
		return false
	}
	_, ok := v.savedBy[id]
	return ok
}

func (v *viewerContacts) isMutual(id int64) bool {
	return v.isContact(id) && v.isSavedBy(id)
}

func (d *Dispatcher) viewerContactsFor(ctx context.Context, st *database.Store, viewerID int64) *viewerContacts {
	if viewerID == 0 || st == nil || d.contacts == nil {
		return &viewerContacts{contacts: map[int64]struct{}{}, savedBy: map[int64]struct{}{}, avatars: map[int64]int64{}}
	}
	forward, reverse, avatars := d.contacts.get(ctx, st, viewerID)
	return &viewerContacts{contacts: forward, savedBy: reverse, avatars: avatars}
}

func (d *Dispatcher) invalidateContacts(ids ...int64) {
	if len(ids) == 0 {
		return
	}
	if d.contacts != nil {
		d.contacts.invalidate(ids...)
	}
	if d.dialogs != nil {
		for _, id := range ids {
			d.dialogs.invalidate(id)
		}
	}
}

type savedPhoneContactVector []tg.SavedPhoneContact

func (v savedPhoneContactVector) Encode(b *bin.Buffer) error { return v.EncodeVector(b) }

func (savedPhoneContactVector) Decode(*bin.Buffer) error {
	return errors.New("rpc: savedPhoneContactVector decode")
}

func (v savedPhoneContactVector) EncodeVector(b *bin.Buffer) error {
	b.PutVectorHeader(len(v))
	for i := range v {
		if err := v[i].Encode(b); err != nil {
			return err
		}
	}
	return nil
}

func (v savedPhoneContactVector) EncodeVectorAt(b *bin.Buffer, layer layerx.Layer) error {
	b.PutVectorHeader(len(v))
	for i := range v {
		if err := layerx.Put(b, layer, &v[i]); err != nil {
			return err
		}
	}
	return nil
}

func (v savedPhoneContactVector) ValidateResult(m *layerx.Mark) error {
	for i := range v {
		if err := m.CheckRes(&v[i]); err != nil {
			return err
		}
	}
	return nil
}

func utf16Len(s string) int {
	return len(utf16.Encode([]rune(s)))
}

func hasControlChars(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

func contactName(first, last string) (string, string, error) {
	first = strings.TrimSpace(first)
	last = strings.TrimSpace(last)
	if first == "" && last == "" {
		return "", "", authErr(400, "CONTACT_NAME_EMPTY")
	}
	if utf16Len(first) > maxContactNameChars || utf16Len(last) > maxContactNameChars {
		return "", "", authErr(400, "BAD_REQUEST")
	}
	if hasControlChars(first) || hasControlChars(last) {
		return "", "", authErr(400, "BAD_REQUEST")
	}
	return first, last, nil
}

func contactNote(text string) error {
	if utf16Len(text) > maxContactNoteChars {
		return authErr(400, "BAD_REQUEST")
	}
	return nil
}

func (d *Dispatcher) setVisiblePhone(ctx context.Context, st *database.Store, user *tg.User, u *database.User, viewerID int64) {
	if user == nil || u == nil || u.Phone == "" {
		return
	}
	if u.ID == viewerID {
		user.SetPhone(u.Phone)
		return
	}
	ok, err := d.canViewPrivacy(ctx, st, u.ID, viewerID, database.PrivacyKeyPhoneNumber)
	if err == nil && ok {
		user.SetPhone(u.Phone)
	}
}

func (d *Dispatcher) contactUserTL(ctx context.Context, st *database.Store, u *database.User, viewerID int64) *tg.User {
	showPhoto, err := d.canViewProfilePhoto(ctx, st, u.ID, viewerID)
	if err != nil {
		showPhoto = false
	}
	user := d.userTLVisibleFor(ctx, st, u, viewerID, showPhoto)
	d.setVisiblePhone(ctx, st, user, u, viewerID)
	return user
}

func (d *Dispatcher) contactAliasMap(ctx context.Context, st *database.Store, viewerID int64) map[int64][2]string {
	entries, err := st.ContactEntries(ctx, viewerID)
	if err != nil {
		return nil
	}
	out := make(map[int64][2]string, len(entries))
	for _, e := range entries {
		if e.FirstName != "" || e.LastName != "" {
			out[e.UserID] = [2]string{e.FirstName, e.LastName}
		}
	}
	return out
}

func (d *Dispatcher) contactAliasMapFor(ctx context.Context, st *database.Store, viewerID int64, ids ...int64) map[int64][2]string {
	uniq := make([]int64, 0, len(ids))
	seen := make(map[int64]bool, len(ids))
	for _, id := range ids {
		if id == 0 || seen[id] {
			continue
		}
		seen[id] = true
		uniq = append(uniq, id)
	}
	out, err := st.ContactAliases(ctx, viewerID, uniq)
	if err != nil {
		return nil
	}
	return out
}

func contactDisplay(u *database.User, aliases map[int64][2]string) *database.User {
	a, ok := aliases[u.ID]
	if !ok {
		return u
	}
	display := *u
	display.FirstName = a[0]
	display.LastName = a[1]
	return &display
}

func (d *Dispatcher) contactUpdates(ctx context.Context, st *database.Store, viewerID int64, peerIDs ...int64) *tg.Updates {
	users := make([]tg.UserClass, 0, len(peerIDs)+1)
	if me, err := st.GetUserByID(ctx, viewerID); err == nil && me != nil {
		users = append(users, d.userTLFor(ctx, st, me, viewerID))
	}
	aliases := d.contactAliasMap(ctx, st, viewerID)
	for _, id := range peerIDs {
		u, err := st.GetUserByID(ctx, id)
		if err != nil || u == nil {
			continue
		}
		users = append(users, d.contactUserTL(ctx, st, contactDisplay(u, aliases), viewerID))
	}
	return &tg.Updates{
		Updates: []tg.UpdateClass{},
		Users:   users,
		Chats:   []tg.ChatClass{},
		Date:    int(time.Now().Unix()),
		Seq:     0,
	}
}

func registerContactsHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymContactsGetContacts, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.ContactsGetContactsRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		entries, err := st.ContactEntries(ctx, viewerID)
		if err != nil {
			return nil, err
		}
		if req.Hash != 0 && contactsHash(entries) == req.Hash {
			return &tg.ContactsContactsNotModified{}, nil
		}
		ids := make([]int64, 0, len(entries))
		for _, e := range entries {
			ids = append(ids, e.UserID)
		}
		found, err := st.GetUsersByIDs(ctx, ids)
		if err != nil {
			return nil, err
		}
		byID := make(map[int64]*database.User, len(found))
		for i := range found {
			byID[found[i].ID] = &found[i]
		}
		out := &tg.ContactsContacts{
			Contacts: make([]tg.Contact, 0, len(entries)),
			Users:    make([]tg.UserClass, 0, len(entries)),
		}
		for _, e := range entries {
			u := byID[e.UserID]
			if u == nil {
				continue
			}
			out.Contacts = append(out.Contacts, tg.Contact{UserID: e.UserID, Mutual: e.Mutual})
			display := *u
			if e.FirstName != "" || e.LastName != "" {
				display.FirstName = e.FirstName
				display.LastName = e.LastName
			}
			out.Users = append(out.Users, d.contactUserTL(ctx, st, &display, viewerID))
		}
		out.SavedCount = len(out.Contacts)
		return out, nil
	}); err != nil {
		d.log.Warn("rpc: register contacts.getContacts", "err", err)
	}

	if err := d.table.Add(layerx.SymContactsGetContactIDs, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		if _, ok := m.Obj().(*tg.ContactsGetContactIDsRequest); !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		ids, err := st.ContactIDs(ctx, viewerID)
		if err != nil {
			return nil, err
		}
		if ids == nil {
			ids = []int64{}
		}
		return longVector(ids), nil
	}); err != nil {
		d.log.Warn("rpc: register contacts.getContactIDs", "err", err)
	}

	if err := d.table.Add(layerx.SymContactsAddContact, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.ContactsAddContactRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		peer, err := resolveUserRef(ctx, st, req.ID, viewerID)
		if err != nil {
			return nil, err
		}
		if peer.ID == viewerID {
			return nil, authErr(400, "CONTACT_ID_INVALID")
		}
		first, last, err := contactName(req.FirstName, req.LastName)
		if err != nil {
			return nil, err
		}
		note := ""
		if n, ok := req.GetNote(); ok {
			if err := contactNote(n.Text); err != nil {
				return nil, err
			}
			note = n.Text
		}
		now := int(time.Now().Unix())
		if err := st.UpsertContact(ctx, viewerID, peer.ID, first, last, now); err != nil {
			return nil, err
		}
		if note != "" {
			if err := st.SetContactNote(ctx, viewerID, peer.ID, note); err != nil {
				return nil, err
			}
		}
		if req.AddPhonePrivacyException {
			if err := st.AddAllowUser(ctx, viewerID, database.PrivacyKeyPhoneNumber, peer.ID); err != nil {
				return nil, err
			}
			d.invalidatePrivacy(viewerID)
		}
		d.invalidateContacts(viewerID, peer.ID)
		return d.contactUpdates(ctx, st, viewerID, peer.ID), nil
	}); err != nil {
		d.log.Warn("rpc: register contacts.addContact", "err", err)
	}

	if err := d.table.Add(layerx.SymContactsImportContacts, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.ContactsImportContactsRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		if len(req.Contacts) > maxImportContacts {
			return nil, authErr(400, "BAD_REQUEST")
		}
		digits := make([]string, 0, len(req.Contacts))
		for _, ctc := range req.Contacts {
			p, ok := normalizePhone(ctc.Phone)
			if !ok {
				continue
			}
			digits = append(digits, strings.TrimPrefix(p, "+"))
		}
		found, err := st.UsersByPhoneDigits(ctx, digits)
		if err != nil {
			return nil, err
		}
		now := int(time.Now().Unix())
		rows := make([]database.ContactImport, 0, len(req.Contacts))
		imported := make([]tg.ImportedContact, 0, len(req.Contacts))
		userSet := make(map[int64]struct{}, len(req.Contacts))
		for _, ctc := range req.Contacts {
			p, ok := normalizePhone(ctc.Phone)
			if !ok {
				continue
			}
			if utf16Len(ctc.FirstName) > maxContactNameChars || utf16Len(ctc.LastName) > maxContactNameChars ||
				hasControlChars(ctc.FirstName) || hasControlChars(ctc.LastName) {
				continue
			}
			u := found[strings.TrimPrefix(p, "+")]
			if u == nil || u.ID == viewerID {
				continue
			}
			allowed, err := d.canViewPrivacy(ctx, st, u.ID, viewerID, database.PrivacyKeyAddedByPhone)
			if err != nil || !allowed {
				continue
			}
			note := ""
			if n, ok := ctc.GetNote(); ok {
				if err := contactNote(n.Text); err != nil {
					return nil, err
				}
				note = n.Text
			}
			rows = append(rows, database.ContactImport{
				UserID:    u.ID,
				FirstName: ctc.FirstName,
				LastName:  ctc.LastName,
				Note:      note,
				Date:      now,
			})
			imported = append(imported, tg.ImportedContact{UserID: u.ID, ClientID: ctc.ClientID})
			userSet[u.ID] = struct{}{}
		}
		if err := st.ImportContacts(ctx, viewerID, rows); err != nil {
			return nil, err
		}
		ids := make([]int64, 0, len(userSet))
		for id := range userSet {
			ids = append(ids, id)
		}
		d.invalidateContacts(append([]int64{viewerID}, ids...)...)
		aliases := d.contactAliasMap(ctx, st, viewerID)
		users := make([]tg.UserClass, 0, len(ids))
		for _, id := range ids {
			u, err := st.GetUserByID(ctx, id)
			if err != nil || u == nil {
				continue
			}
			users = append(users, d.contactUserTL(ctx, st, contactDisplay(u, aliases), viewerID))
		}
		return &tg.ContactsImportedContacts{
			Imported:       imported,
			PopularInvites: []tg.PopularContact{},
			RetryContacts:  []int64{},
			Users:          users,
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register contacts.importContacts", "err", err)
	}

	if err := d.table.Add(layerx.SymContactsDeleteContacts, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.ContactsDeleteContactsRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		ids := make([]int64, 0, len(req.ID))
		for _, in := range req.ID {
			u, err := resolveUserRef(ctx, st, in, viewerID)
			if err != nil {
				return nil, err
			}
			if u.ID == viewerID {
				continue
			}
			if _, err := st.RemoveContact(ctx, viewerID, u.ID); err != nil {
				return nil, err
			}
			ids = append(ids, u.ID)
		}
		d.invalidateContacts(append([]int64{viewerID}, ids...)...)
		return d.contactUpdates(ctx, st, viewerID, ids...), nil
	}); err != nil {
		d.log.Warn("rpc: register contacts.deleteContacts", "err", err)
	}

	if err := d.table.Add(layerx.SymContactsGetSaved, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		if _, ok := m.Obj().(*tg.ContactsGetSavedRequest); !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		saved, err := st.SavedContacts(ctx, viewerID)
		if err != nil {
			return nil, err
		}
		out := make(savedPhoneContactVector, 0, len(saved))
		for _, c := range saved {
			phone := ""
			allowed, err := d.canViewPrivacy(ctx, st, c.UserID, viewerID, database.PrivacyKeyPhoneNumber)
			if err != nil {
				return nil, err
			}
			if allowed {
				phone = c.Phone
			}
			out = append(out, tg.SavedPhoneContact{
				Phone:     phone,
				FirstName: c.FirstName,
				LastName:  c.LastName,
				Date:      c.Date,
			})
		}
		return out, nil
	}); err != nil {
		d.log.Warn("rpc: register contacts.getSaved", "err", err)
	}

	if err := d.table.Add(layerx.SymContactsUpdateContactNote, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.ContactsUpdateContactNoteRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		peer, err := resolveUserRef(ctx, st, req.ID, viewerID)
		if err != nil {
			return nil, err
		}
		if peer.ID == viewerID {
			return nil, authErr(400, "CONTACT_ID_INVALID")
		}
		if err := contactNote(req.Note.Text); err != nil {
			return nil, err
		}
		okContact, err := st.IsContact(ctx, viewerID, peer.ID)
		if err != nil {
			return nil, err
		}
		if !okContact {
			return nil, authErr(400, "CONTACT_ID_INVALID")
		}
		if err := st.SetContactNote(ctx, viewerID, peer.ID, req.Note.Text); err != nil {
			return nil, err
		}
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register contacts.updateContactNote", "err", err)
	}

	if err := d.table.Add(layerx.SymContactsGetBirthdays, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		entries, err := st.ContactBirthdays(ctx, viewerID)
		if err != nil {
			return nil, err
		}
		type match struct {
			user             *database.User
			day, month, year int
		}
		now := time.Now()
		matches := make([]match, 0, len(entries))
		ids := make([]int64, 0, len(entries))
		for _, e := range entries {
			if !birthdayInWindow(now, e.Month, e.Day) {
				continue
			}
			visible, err := d.canViewPrivacy(ctx, st, e.UserID, viewerID, database.PrivacyKeyBirthday)
			if err != nil {
				return nil, err
			}
			if !visible {
				continue
			}
			u, err := st.GetUserByID(ctx, e.UserID)
			if err != nil || u == nil {
				continue
			}
			matches = append(matches, match{user: u, day: e.Day, month: e.Month, year: e.Year})
			ids = append(ids, e.UserID)
		}
		aliases := d.contactAliasMapFor(ctx, st, viewerID, ids...)
		out := &tg.ContactsContactBirthdays{
			Contacts: make([]tg.ContactBirthday, 0, len(matches)),
			Users:    make([]tg.UserClass, 0, len(matches)),
		}
		for _, mt := range matches {
			b := tg.Birthday{Day: mt.day, Month: mt.month}
			if mt.year != 0 {
				b.SetYear(mt.year)
			}
			out.Contacts = append(out.Contacts, tg.ContactBirthday{ContactID: mt.user.ID, Birthday: b})
			out.Users = append(out.Users, d.userTLFor(ctx, st, contactDisplay(mt.user, aliases), viewerID))
		}
		return out, nil
	}); err != nil {
		d.log.Warn("rpc: register contacts.getBirthdays", "err", err)
	}
}

func birthdayInWindow(now time.Time, month, day int) bool {
	base := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	for delta := -1; delta <= 1; delta++ {
		t := base.AddDate(0, 0, delta)
		if int(t.Month()) == month && t.Day() == day {
			return true
		}
		if month == 2 && day == 29 && int(t.Month()) == 2 && t.Day() == 28 && !isLeapYear(t.Year()) {
			return true
		}
	}
	return false
}

func isLeapYear(year int) bool {
	return year%4 == 0 && (year%100 != 0 || year%400 == 0)
}
