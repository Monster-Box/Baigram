package rpc

import (
	"context"
	"database/sql"
	"errors"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func canViewProfilePhoto(ctx context.Context, st *database.Store, ownerID, viewerID int64) (bool, error) {
	return canViewPrivacy(ctx, st, ownerID, viewerID, database.PrivacyKeyProfilePhoto)
}

func canViewAbout(ctx context.Context, st *database.Store, ownerID, viewerID int64) (bool, error) {
	return canViewPrivacy(ctx, st, ownerID, viewerID, database.PrivacyKeyAbout)
}

func canViewPrivacy(ctx context.Context, st *database.Store, ownerID, viewerID int64, key string) (bool, error) {
	if ownerID == viewerID {
		return true, nil
	}
	rules, err := st.GetPrivacyRules(ctx, ownerID, key)
	if err != nil {
		return false, err
	}
	return database.EvaluatePrivacy(rules, ownerID, viewerID, false), nil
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
		return "phone_call", true
	case *tg.InputPrivacyKeyPhoneP2P:
		return "phone_p2p", true
	case *tg.InputPrivacyKeyForwards:
		return "forwards", true
	case *tg.InputPrivacyKeyProfilePhoto:
		return database.PrivacyKeyProfilePhoto, true
	case *tg.InputPrivacyKeyPhoneNumber:
		return "phone_number", true
	case *tg.InputPrivacyKeyAddedByPhone:
		return "added_by_phone", true
	case *tg.InputPrivacyKeyVoiceMessages:
		return "voice_messages", true
	case *tg.InputPrivacyKeyAbout:
		return database.PrivacyKeyAbout, true
	case *tg.InputPrivacyKeyBirthday:
		return "birthday", true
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
		users = append(users, d.userTLVisibleFor(ctx, st, u, viewerID, true))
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
