package rpc

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
	"golang.org/x/sync/singleflight"

	"github.com/Monster-Box/Baigram/database"
)

const (
	privacyCacheTTL     = 60 * time.Second
	privacyCacheEntries = 8192
)

type privacyCacheEntry struct {
	rules   map[string][]database.PrivacyRule
	expires time.Time
}

type privacyRulesCache struct {
	mu      sync.Mutex
	items   map[int64]privacyCacheEntry
	version map[int64]uint64
	sf      singleflight.Group
}

func newPrivacyRulesCache() *privacyRulesCache {
	return &privacyRulesCache{items: make(map[int64]privacyCacheEntry), version: make(map[int64]uint64)}
}

func (c *privacyRulesCache) storeIfCurrent(ownerID int64, gen uint64, rules map[string][]database.PrivacyRule) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.version[ownerID] != gen {
		return
	}
	if len(c.items) >= privacyCacheEntries {
		c.pruneLocked()
	}
	c.items[ownerID] = privacyCacheEntry{rules: rules, expires: time.Now().Add(privacyCacheTTL)}
}

func (c *privacyRulesCache) get(ctx context.Context, st *database.Store, ownerID int64) (map[string][]database.PrivacyRule, error) {
	c.mu.Lock()
	if e, ok := c.items[ownerID]; ok && time.Now().Before(e.expires) {
		rules := e.rules
		c.mu.Unlock()
		return rules, nil
	}
	gen := c.version[ownerID]
	c.mu.Unlock()

	key := "p" + strconv.FormatInt(ownerID, 10) + ":" + strconv.FormatUint(gen, 10)
	v, err, _ := c.sf.Do(key, func() (any, error) {
		c.mu.Lock()
		if e, ok := c.items[ownerID]; ok && time.Now().Before(e.expires) {
			c.mu.Unlock()
			return e.rules, nil
		}
		gen := c.version[ownerID]
		c.mu.Unlock()
		rules, err := st.PrivacyRulesForOwner(ctx, ownerID)
		if err != nil {
			return nil, err
		}
		c.storeIfCurrent(ownerID, gen, rules)
		return rules, nil
	})
	if err != nil {
		return nil, err
	}
	return v.(map[string][]database.PrivacyRule), nil
}

func (c *privacyRulesCache) warm(ctx context.Context, st *database.Store, ownerIDs []int64) {
	var misses []int64
	gens := make(map[int64]uint64)
	now := time.Now()
	c.mu.Lock()
	for _, id := range ownerIDs {
		if id == 0 {
			continue
		}
		if e, ok := c.items[id]; ok && now.Before(e.expires) {
			continue
		}
		misses = append(misses, id)
		gens[id] = c.version[id]
	}
	c.mu.Unlock()
	if len(misses) == 0 {
		return
	}
	loaded, err := st.PrivacyRulesByOwners(ctx, misses)
	if err != nil {
		return
	}
	for _, id := range misses {
		rules := loaded[id]
		if rules == nil {
			rules = map[string][]database.PrivacyRule{}
		}
		c.storeIfCurrent(id, gens[id], rules)
	}
}

func (c *privacyRulesCache) invalidate(ownerID int64) {
	c.mu.Lock()
	delete(c.items, ownerID)
	c.version[ownerID]++
	c.mu.Unlock()
}

func (c *privacyRulesCache) invalidateAll() {
	c.mu.Lock()
	for k := range c.items {
		delete(c.items, k)
	}
	for k := range c.version {
		c.version[k]++
	}
	c.mu.Unlock()
}

func (c *privacyRulesCache) pruneLocked() {
	now := time.Now()
	for k, e := range c.items {
		if now.After(e.expires) {
			delete(c.items, k)
		}
	}
	for k := range c.items {
		if len(c.items) < privacyCacheEntries {
			break
		}
		delete(c.items, k)
	}
}

func (d *Dispatcher) privacyWarm(ctx context.Context, st *database.Store, ownerIDs ...int64) {
	if d.privacy == nil || st == nil || len(ownerIDs) == 0 {
		return
	}
	d.privacy.warm(ctx, st, ownerIDs)
}

func (d *Dispatcher) invalidatePrivacy(ownerID int64) {
	if d.privacy == nil {
		return
	}
	d.privacy.invalidate(ownerID)
	if d.dialogs != nil {
		d.dialogs.invalidateAll()
	}
}

func (d *Dispatcher) canViewProfilePhoto(ctx context.Context, st *database.Store, ownerID, viewerID int64) (bool, error) {
	return d.canViewPrivacy(ctx, st, ownerID, viewerID, database.PrivacyKeyProfilePhoto)
}

func (d *Dispatcher) canViewAbout(ctx context.Context, st *database.Store, ownerID, viewerID int64) (bool, error) {
	return d.canViewPrivacy(ctx, st, ownerID, viewerID, database.PrivacyKeyAbout)
}

func (d *Dispatcher) canViewPrivacy(ctx context.Context, st *database.Store, ownerID, viewerID int64, key string) (bool, error) {
	if ownerID == viewerID {
		return true, nil
	}
	var rules []database.PrivacyRule
	if d.privacy != nil {
		all, err := d.privacy.get(ctx, st, ownerID)
		if err != nil {
			return false, err
		}
		rules = all[key]
		if len(rules) == 0 {
			rules = database.DefaultPrivacyRules(key)
		}
	} else {
		var err error
		rules, err = st.GetPrivacyRules(ctx, ownerID, key)
		if err != nil {
			return false, err
		}
	}
	vc := d.viewerContactsFor(ctx, st, viewerID)
	return database.EvaluatePrivacy(rules, ownerID, viewerID, vc.isSavedBy(ownerID)), nil
}

func registerPrivacyHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymAccountGetPrivacy, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AccountGetPrivacyRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		userID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		key, ok := privacyKeyName(req.Key)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		rules, err := st.GetPrivacyRules(ctx, userID, key)
		if err != nil {
			return nil, err
		}
		return d.privacyRulesResponse(ctx, st, userID, rules)
	}); err != nil {
		d.log.Warn("rpc: register getPrivacy", "err", err)
	}

	if err := d.table.Add(layerx.SymAccountSetPrivacy, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AccountSetPrivacyRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		userID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		key, ok := privacyKeyName(req.Key)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		rules, err := inputRulesToDomain(ctx, st, userID, req.Rules)
		if err != nil {
			return nil, err
		}
		if len(rules) == 0 {
			rules = database.DefaultPrivacyRules(key)
		}
		if err := st.SetPrivacyRules(ctx, userID, key, rules); err != nil {
			return nil, err
		}
		d.invalidatePrivacy(userID)
		if key == database.PrivacyKeyStatusTimestamp {
			d.pushStatusPrivacyRefresh(ctx, st, userID)
		}
		return d.privacyRulesResponse(ctx, st, userID, rules)
	}); err != nil {
		d.log.Warn("rpc: register setPrivacy", "err", err)
	}
}

func privacyKeyName(k tg.InputPrivacyKeyClass) (string, bool) {
	switch k.(type) {
	case *tg.InputPrivacyKeyStatusTimestamp:
		return database.PrivacyKeyStatusTimestamp, true
	case *tg.InputPrivacyKeyChatInvite:
		return "chat_invite", true
	case *tg.InputPrivacyKeyPhoneCall:
		return database.PrivacyKeyPhoneCall, true
	case *tg.InputPrivacyKeyPhoneP2P:
		return database.PrivacyKeyPhoneP2P, true
	case *tg.InputPrivacyKeyForwards:
		return database.PrivacyKeyForwards, true
	case *tg.InputPrivacyKeyProfilePhoto:
		return database.PrivacyKeyProfilePhoto, true
	case *tg.InputPrivacyKeyPhoneNumber:
		return database.PrivacyKeyPhoneNumber, true
	case *tg.InputPrivacyKeyAddedByPhone:
		return database.PrivacyKeyAddedByPhone, true
	case *tg.InputPrivacyKeyVoiceMessages:
		return database.PrivacyKeyVoiceMessages, true
	case *tg.InputPrivacyKeyAbout:
		return database.PrivacyKeyAbout, true
	case *tg.InputPrivacyKeyBirthday:
		return database.PrivacyKeyBirthday, true
	case *tg.InputPrivacyKeyStarGiftsAutoSave:
		return "star_gifts_auto_save", true
	case *tg.InputPrivacyKeyNoPaidMessages:
		return "no_paid_messages", true
	case *tg.InputPrivacyKeySavedMusic:
		return "saved_music", true
	}
	return "", false
}

func inputRulesToDomain(ctx context.Context, st *database.Store, self int64, rules []tg.InputPrivacyRuleClass) ([]database.PrivacyRule, error) {
	out := make([]database.PrivacyRule, 0, len(rules))
	for _, r := range rules {
		switch v := r.(type) {
		case *tg.InputPrivacyValueAllowAll:
			out = append(out, database.PrivacyRule{Kind: database.PrivacyAllowAll})
		case *tg.InputPrivacyValueAllowContacts:
			out = append(out, database.PrivacyRule{Kind: database.PrivacyAllowContacts})
		case *tg.InputPrivacyValueDisallowAll:
			out = append(out, database.PrivacyRule{Kind: database.PrivacyDisallowAll})
		case *tg.InputPrivacyValueDisallowContacts:
			out = append(out, database.PrivacyRule{Kind: database.PrivacyDisallowContacts})
		case *tg.InputPrivacyValueAllowUsers:
			ids, err := resolveInputUserIDs(ctx, st, self, v.Users)
			if err != nil {
				return nil, err
			}
			out = append(out, database.PrivacyRule{Kind: database.PrivacyAllowUsers, UserIDs: ids})
		case *tg.InputPrivacyValueDisallowUsers:
			ids, err := resolveInputUserIDs(ctx, st, self, v.Users)
			if err != nil {
				return nil, err
			}
			out = append(out, database.PrivacyRule{Kind: database.PrivacyDisallowUsers, UserIDs: ids})
		}
	}
	return out, nil
}

func resolveInputUserIDs(ctx context.Context, st *database.Store, self int64, users []tg.InputUserClass) ([]int64, error) {
	out := make([]int64, 0, len(users))
	for _, v := range users {
		u, err := resolveUserRef(ctx, st, v, self)
		if err != nil {
			return nil, err
		}
		out = append(out, u.ID)
	}
	return out, nil
}

func (d *Dispatcher) privacyRulesResponse(ctx context.Context, st *database.Store, viewerID int64, rules []database.PrivacyRule) (*tg.AccountPrivacyRules, error) {
	outRules, ids := domainRulesToOutput(rules)
	users := make([]tg.UserClass, 0, len(ids))
	seen := make(map[int64]bool, len(ids))
	for _, id := range ids {
		if seen[id] {
			continue
		}
		seen[id] = true
		u, err := st.GetUserByID(ctx, id)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return nil, err
		}
		showPhoto, err := d.canViewProfilePhoto(ctx, st, u.ID, viewerID)
		if err != nil {
			return nil, err
		}
		users = append(users, d.userTLVisibleFor(ctx, st, u, viewerID, showPhoto))
	}
	return &tg.AccountPrivacyRules{Rules: outRules, Chats: []tg.ChatClass{}, Users: users}, nil
}

func domainRulesToOutput(rules []database.PrivacyRule) ([]tg.PrivacyRuleClass, []int64) {
	out := make([]tg.PrivacyRuleClass, 0, len(rules))
	var ids []int64
	for _, r := range rules {
		switch r.Kind {
		case database.PrivacyAllowAll:
			out = append(out, &tg.PrivacyValueAllowAll{})
		case database.PrivacyAllowContacts:
			out = append(out, &tg.PrivacyValueAllowContacts{})
		case database.PrivacyDisallowAll:
			out = append(out, &tg.PrivacyValueDisallowAll{})
		case database.PrivacyDisallowContacts:
			out = append(out, &tg.PrivacyValueDisallowContacts{})
		case database.PrivacyAllowUsers:
			out = append(out, &tg.PrivacyValueAllowUsers{Users: r.UserIDs})
			ids = append(ids, r.UserIDs...)
		case database.PrivacyDisallowUsers:
			out = append(out, &tg.PrivacyValueDisallowUsers{Users: r.UserIDs})
			ids = append(ids, r.UserIDs...)
		}
	}
	return out, ids
}
