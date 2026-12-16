package database

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
)

const (
	PrivacyKeyProfilePhoto    = "profile_photo"
	PrivacyKeyAbout           = "about"
	PrivacyKeyStatusTimestamp = "status_timestamp"
	PrivacyKeyPhoneNumber     = "phone_number"
	PrivacyKeyAddedByPhone    = "added_by_phone"
	PrivacyKeyBirthday        = "birthday"
	PrivacyKeyVoiceMessages   = "voice_messages"
	PrivacyKeyForwards        = "forwards"
	PrivacyKeyPhoneCall       = "phone_call"
	PrivacyKeyPhoneP2P        = "phone_p2p"
)

const (
	PrivacyAllowAll         = "allow_all"
	PrivacyAllowContacts    = "allow_contacts"
	PrivacyAllowUsers       = "allow_users"
	PrivacyDisallowAll      = "disallow_all"
	PrivacyDisallowContacts = "disallow_contacts"
	PrivacyDisallowUsers    = "disallow_users"
)

type PrivacyRule struct {
	Kind    string  `json:"kind"`
	UserIDs []int64 `json:"user_ids,omitempty"`
}

func DefaultPrivacyRules(key string) []PrivacyRule {
	switch key {
	case PrivacyKeyPhoneNumber, PrivacyKeyBirthday:
		return []PrivacyRule{{Kind: PrivacyAllowContacts}}
	}
	return []PrivacyRule{{Kind: PrivacyAllowAll}}
}

func (s *Store) GetPrivacyRules(ctx context.Context, userID int64, key string) ([]PrivacyRule, error) {
	var raw []byte
	err := s.DB.QueryRowContext(ctx,
		`SELECT rules FROM user_privacy WHERE user_id=? AND pkey=?`, userID, key).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return DefaultPrivacyRules(key), nil
	}
	if err != nil {
		return nil, err
	}
	var rules []PrivacyRule
	if err := json.Unmarshal(raw, &rules); err != nil {
		return nil, err
	}
	if len(rules) == 0 {
		return DefaultPrivacyRules(key), nil
	}
	return rules, nil
}

func (s *Store) PrivacyRulesForOwner(ctx context.Context, ownerID int64) (map[string][]PrivacyRule, error) {
	out := make(map[string][]PrivacyRule)
	rows, err := s.DB.QueryContext(ctx,
		`SELECT pkey, rules FROM user_privacy WHERE user_id=?`, ownerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		var raw []byte
		if err := rows.Scan(&key, &raw); err != nil {
			return nil, err
		}
		var rules []PrivacyRule
		if err := json.Unmarshal(raw, &rules); err != nil {
			return nil, err
		}
		if len(rules) > 0 {
			out[key] = rules
		}
	}
	return out, rows.Err()
}

func (s *Store) PrivacyRulesByOwners(ctx context.Context, ownerIDs []int64) (map[int64]map[string][]PrivacyRule, error) {
	out := make(map[int64]map[string][]PrivacyRule)
	if len(ownerIDs) == 0 {
		return out, nil
	}
	seen := make(map[int64]struct{}, len(ownerIDs))
	uniq := make([]int64, 0, len(ownerIDs))
	for _, id := range ownerIDs {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		uniq = append(uniq, id)
	}
	const chunk = 500
	for start := 0; start < len(uniq); start += chunk {
		end := start + chunk
		if end > len(uniq) {
			end = len(uniq)
		}
		part := uniq[start:end]
		args := make([]any, len(part))
		ph := make([]string, len(part))
		for i, id := range part {
			ph[i] = "?"
			args[i] = id
		}
		rows, err := s.DB.QueryContext(ctx,
			`SELECT user_id, pkey, rules FROM user_privacy WHERE user_id IN (`+strings.Join(ph, ",")+`)`, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var ownerID int64
			var key string
			var raw []byte
			if err := rows.Scan(&ownerID, &key, &raw); err != nil {
				rows.Close()
				return nil, err
			}
			var rules []PrivacyRule
			if err := json.Unmarshal(raw, &rules); err != nil {
				rows.Close()
				return nil, err
			}
			if len(rules) == 0 {
				continue
			}
			if out[ownerID] == nil {
				out[ownerID] = make(map[string][]PrivacyRule)
			}
			out[ownerID][key] = rules
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
	}
	return out, nil
}

func (s *Store) SetPrivacyRules(ctx context.Context, userID int64, key string, rules []PrivacyRule) error {
	raw, err := json.Marshal(rules)
	if err != nil {
		return err
	}
	_, err = s.DB.ExecContext(ctx,
		`INSERT INTO user_privacy (user_id, pkey, rules) VALUES (?,?,?)
		 ON DUPLICATE KEY UPDATE rules=VALUES(rules)`, userID, key, raw)
	return err
}

func EvaluatePrivacy(rules []PrivacyRule, ownerID, viewerID int64, viewerIsContact bool) bool {
	if ownerID != 0 && ownerID == viewerID {
		return true
	}
	return EvaluatePrivacyRules(rules, viewerID, viewerIsContact)
}

func EvaluatePrivacyRules(rules []PrivacyRule, viewerID int64, viewerIsContact bool) bool {
	if len(rules) == 0 {
		return true
	}
	for _, r := range rules {
		if r.Kind != PrivacyDisallowUsers {
			continue
		}
		for _, uid := range r.UserIDs {
			if uid == viewerID {
				return false
			}
		}
	}
	for _, r := range rules {
		if r.Kind != PrivacyAllowUsers {
			continue
		}
		for _, uid := range r.UserIDs {
			if uid == viewerID {
				return true
			}
		}
	}
	for _, r := range rules {
		switch r.Kind {
		case PrivacyDisallowContacts:
			if viewerIsContact {
				return false
			}
		case PrivacyAllowContacts:
			if viewerIsContact {
				return true
			}
		}
	}
	for _, r := range rules {
		switch r.Kind {
		case PrivacyDisallowAll:
			return false
		case PrivacyAllowAll:
			return true
		}
	}
	return false
}

func (s *Store) AddAllowUser(ctx context.Context, ownerID int64, key string, targetID int64) error {
	rules, err := s.GetPrivacyRules(ctx, ownerID, key)
	if err != nil {
		return err
	}
	for i := range rules {
		if rules[i].Kind != PrivacyAllowUsers {
			continue
		}
		for _, uid := range rules[i].UserIDs {
			if uid == targetID {
				return nil
			}
		}
		rules[i].UserIDs = append(rules[i].UserIDs, targetID)
		return s.SetPrivacyRules(ctx, ownerID, key, rules)
	}
	rules = append([]PrivacyRule{{Kind: PrivacyAllowUsers, UserIDs: []int64{targetID}}}, rules...)
	return s.SetPrivacyRules(ctx, ownerID, key, rules)
}
