package rpc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"

	"github.com/Monster-Box/Baigram/database"
)

// 位置选择器的场馆搜索机器人（"Foursquare"）：一个真实的 users 行 + 固定头像，
// 带 bot / bot_inline_geo 标志（见 userTLVisible），userFull.bot_info 里带简介与
// Bot Privacy Policy 链接（.env TPA），并且不允许被呼叫（见 phone_calls.go）。
const (
	venueSearchBotID         int64 = 7891
	venueSearchBotAccessHash int64 = 7471146330871328521
	venueSearchBotUsername         = "foursquare"
	venueSearchBotFirstName        = "Foursquare"
	venueSearchBotPhone            = "42778"
	venueSearchBotBio              = "This bot can help you find restaurants and other places nearby and send their addresses to friends."
	venueBotAvatarPhotoID    int64 = venueSearchBotID
	defaultVenueBotAvatar          = "view/foursquare.jpg"
	// VenueBotUserID 导出给 main 日志。
	VenueBotUserID = venueSearchBotID
)

var (
	botPrivacyPolicyMu  sync.RWMutex
	botPrivacyPolicyURL string
)

// SetBotPrivacyPolicyURL 设置内置机器人 Bot Privacy Policy 链接（来自 .env 的 TPA）。
// 只接受 http/https 绝对链接，非法或空值一律忽略（客户端不显示隐私政策链接）。
func SetBotPrivacyPolicyURL(raw string) {
	raw = strings.TrimSpace(raw)
	if raw != "" {
		parsed, err := url.Parse(raw)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			raw = ""
		}
	}
	botPrivacyPolicyMu.Lock()
	botPrivacyPolicyURL = raw
	botPrivacyPolicyMu.Unlock()
}

func botPrivacyPolicy() string {
	botPrivacyPolicyMu.RLock()
	defer botPrivacyPolicyMu.RUnlock()
	return botPrivacyPolicyURL
}

func isVenueBotID(userID int64) bool { return userID == venueSearchBotID }

// venueBotFallbackUser 用于未执行 SeedVenueBotAccount 时的兜底（例如测试）。
func venueBotFallbackUser() *database.User {
	return &database.User{
		ID:         venueSearchBotID,
		Username:   venueSearchBotUsername,
		FirstName:  venueSearchBotFirstName,
		AccessHash: venueSearchBotAccessHash,
		Bio:        venueSearchBotBio,
	}
}

// looksLikeVenueBot 判断 id=7891 的已有 users 行是否就是这个场馆机器人：
// username+phone 组合匹配，或 access_hash 等于固定值。
// 用于防止旧库上已存在的真实用户（ID 恰好是 7891）被播种逻辑静默覆盖成机器人。
func looksLikeVenueBot(u *database.User) bool {
	if u == nil {
		return false
	}
	return (u.Username == venueSearchBotUsername && u.Phone == venueSearchBotPhone) ||
		u.AccessHash == venueSearchBotAccessHash
}

// reservedUsername 判断用户名是否是内置场馆机器人的保留名（大小写不敏感），
// 普通用户不能注册/改名占用它，避免场馆搜索机器人被抢注导致功能静默失效。
func reservedUsername(name string) bool {
	return strings.EqualFold(name, venueSearchBotUsername)
}

// SeedVenueBotAccount 创建/修复场馆搜索机器人账号（固定 ID / username / access hash / bio）
// 并从 avatarPath（默认 view/foursquare.jpg）播种头像。幂等。
// 固定 ID 7891 若已被非机器人账号占用、或 username "foursquare" 被其他账号占用，拒绝覆盖并报错。
func (d *Dispatcher) SeedVenueBotAccount(ctx context.Context, avatarPath string) error {
	if d.store == nil {
		return errors.New("rpc: store not configured")
	}
	if d.media == nil {
		return errors.New("rpc: media store not configured")
	}
	if avatarPath == "" {
		avatarPath = defaultVenueBotAvatar
	}

	st := d.store
	if owner, err := st.GetUserByUsername(ctx, venueSearchBotUsername); err == nil && owner != nil && owner.ID != venueSearchBotID {
		return fmt.Errorf("venue bot username %q is occupied by user %d", venueSearchBotUsername, owner.ID)
	} else if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("check venue bot username: %w", err)
	}
	u, err := st.GetUserByID(ctx, venueSearchBotID)
	if err == nil && !looksLikeVenueBot(u) {
		// 日志不带真实用户的字段，避免把他人信息打进运维日志。
		return fmt.Errorf("venue bot user id %d is occupied by another account", venueSearchBotID)
	}
	if errors.Is(err, sql.ErrNoRows) {
		if _, err := st.DB.ExecContext(ctx,
			`INSERT INTO users (id, phone, username, access_hash, first_name, bio) VALUES (?,?,?,?,?,?)`,
			venueSearchBotID, venueSearchBotPhone, venueSearchBotUsername, venueSearchBotAccessHash,
			venueSearchBotFirstName, venueSearchBotBio); err != nil {
			return fmt.Errorf("create venue bot user: %w", err)
		}
		u, err = st.GetUserByID(ctx, venueSearchBotID)
	}
	if err != nil {
		return fmt.Errorf("load venue bot user: %w", err)
	}
	// 修复字段漂移（username 可能被旧版本占用/改过）
	if u.Phone != venueSearchBotPhone || u.Username != venueSearchBotUsername ||
		u.FirstName != venueSearchBotFirstName || u.AccessHash != venueSearchBotAccessHash ||
		u.Bio != venueSearchBotBio {
		if _, err := st.DB.ExecContext(ctx,
			`UPDATE users SET phone=?, username=?, access_hash=?, first_name=?, bio=? WHERE id=?`,
			venueSearchBotPhone, venueSearchBotUsername, venueSearchBotAccessHash,
			venueSearchBotFirstName, venueSearchBotBio, venueSearchBotID); err != nil {
			return fmt.Errorf("update venue bot user: %w", err)
		}
		u, err = st.GetUserByID(ctx, venueSearchBotID)
		if err != nil {
			return fmt.Errorf("reload venue bot user: %w", err)
		}
	}
	// 用户行先落库（占住保留 username），头像读取/播种失败只影响头像，不影响机器人身份与搜索功能。
	avatar, err := os.ReadFile(avatarPath)
	if err != nil {
		return fmt.Errorf("read venue bot avatar: %w", err)
	}
	if len(avatar) == 0 {
		return errors.New("venue bot avatar is empty")
	}
	return d.seedAccountAvatar(ctx, st, u, venueBotAvatarPhotoID, avatar)
}
