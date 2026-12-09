package database

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

const (
	PrivacyKeyProfilePhoto    = "profile_photo"
	PrivacyKeyAbout           = "about"
	PrivacyKeyStatusTimestamp = "status_timestamp"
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

func DefaultPrivacyRules(string) []PrivacyRule {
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
	if len(rules) == 0 {
		return true
	}
	for _, r := range rules {
		switch r.Kind {
		case PrivacyDisallowUsers:
			for _, uid := range r.UserIDs {
				if uid == viewerID {
					return false
				}
			}
		case PrivacyDisallowAll:
			return false
		}
	}
	for _, r := range rules {
		switch r.Kind {
		case PrivacyAllowUsers:
			for _, uid := range r.UserIDs {
				if uid == viewerID {
					return true
				}
			}
		case PrivacyAllowAll:
			return true
		case PrivacyAllowContacts:
			if viewerIsContact {
				return true
			}
		}
	}
	for _, r := range rules {
		if r.Kind == PrivacyDisallowContacts && viewerIsContact {
			return false
		}
	}
	return false
}
