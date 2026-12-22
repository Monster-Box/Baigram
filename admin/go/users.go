package admin

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Monster-Box/Baigram/database"
)

const maxCommandEntries = 512

type adminUserItem struct {
	ID        int64  `json:"id"`
	Phone     string `json:"phone"`
	Username  string `json:"username"`
	FirstName string `json:"first_name"`
	LastName  string `json:"last_name"`
	Premium   bool   `json:"premium"`
	CreatedAt string `json:"created_at"`
}

type setUserPremiumRequest struct {
	Premium bool `json:"premium"`
}

type adminAuthorizationItem struct {
	AuthKeyID            string `json:"auth_key_id"`
	Hash                 string `json:"hash"`
	Layer                int    `json:"layer"`
	DeviceModel          string `json:"device_model"`
	Platform             string `json:"platform"`
	SystemVersion        string `json:"system_version"`
	APID                 int    `json:"api_id"`
	AppVersion           string `json:"app_version"`
	IP                   string `json:"ip"`
	PasswordPending      bool   `json:"password_pending"`
	EncryptedRequestsOff bool   `json:"encrypted_requests_disabled"`
	CallRequestsOff      bool   `json:"call_requests_disabled"`
	TTLDays              int    `json:"ttl_days"`
	CreatedAt            string `json:"created_at"`
	ActiveAt             string `json:"active_at"`
}

type revokeAuthorizationRequest struct {
	Hash      string `json:"hash"`
	All       bool   `json:"all"`
	KeepHash  string `json:"keep_hash"`
	DryRun    bool   `json:"dry_run"`
	CommandID string `json:"command_id"`
	Reason    string `json:"reason"`
}

func (s *Server) handleUsers(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		respondErr(w, http.StatusMethodNotAllowed, "GET only")
		return
	}
	if s.data == nil {
		respondErr(w, http.StatusInternalServerError, "存储未配置")
		return
	}
	q := strings.TrimSpace(r.URL.Query().Get("q"))
	if q == "" {
		respond(w, M{"items": []adminUserItem{}, "has_more": false})
		return
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	if offset > maxAdminListOffset {
		respond(w, M{"items": []adminUserItem{}, "has_more": false})
		return
	}
	//多取一条判断是否还有下一页
	users, err := s.data.AdminSearchUsers(r.Context(), q, limit+1, offset)
	if err != nil {
		respondErr(w, http.StatusInternalServerError, "用户查询失败")
		return
	}
	hasMore := len(users) > limit
	if hasMore {
		users = users[:limit]
	}
	items := make([]adminUserItem, 0, len(users))
	for _, u := range users {
		items = append(items, adminUserItem{
			ID: u.ID, Phone: u.Phone, Username: u.Username,
			FirstName: u.FirstName, LastName: u.LastName,
			Premium:   u.Premium,
			CreatedAt: u.CreatedAt.Format("2006-01-02 15:04:05"),
		})
	}
	respond(w, M{"items": items, "has_more": hasMore})
}

func (s *Server) handleUserByID(w http.ResponseWriter, r *http.Request) {
	if s.data == nil {
		respondErr(w, http.StatusInternalServerError, "存储未配置")
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, "/admin/api/v1/users/")
	parts := strings.Split(strings.Trim(rest, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		respondErr(w, http.StatusBadRequest, "用户 ID 缺失")
		return
	}
	userID, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || userID <= 0 {
		respondErr(w, http.StatusBadRequest, "用户 ID 非法")
		return
	}

	switch {
	case len(parts) == 1 && r.Method == http.MethodGet:
		s.userDetail(w, r, userID)
	case len(parts) == 3 && parts[1] == "authorizations" && parts[2] == "revoke" && r.Method == http.MethodPost:
		s.revokeUserAuthorizations(w, r, userID)
	case len(parts) == 2 && parts[1] == "premium" && r.Method == http.MethodPost:
		s.setUserPremium(w, r, userID)
	default:
		respondErr(w, http.StatusNotFound, "not found")
	}
}

func (s *Server) userDetail(w http.ResponseWriter, r *http.Request, userID int64) {
	u, err := s.data.GetUserByID(r.Context(), userID)
	if err != nil {
		respondErr(w, http.StatusNotFound, "用户不存在")
		return
	}
	auths, err := s.data.ListAuthorizations(r.Context(), userID, 1000)
	if err != nil {
		respondErr(w, http.StatusInternalServerError, "设备读取失败")
		return
	}
	hasMore := len(auths) >= 1000
	items := make([]adminAuthorizationItem, 0, len(auths))
	for _, a := range auths {
		items = append(items, adminAuthorizationItem{
			AuthKeyID: a.AuthKeyID, Hash: strconv.FormatInt(a.Hash, 10),
			Layer: a.Layer, DeviceModel: a.DeviceModel, Platform: a.Platform,
			SystemVersion: a.SystemVersion, APID: a.APID, AppVersion: a.AppVersion,
			IP: a.IP, PasswordPending: a.PasswordPending,
			EncryptedRequestsOff: a.EncryptedRequestsOff, CallRequestsOff: a.CallRequestsOff,
			TTLDays:   a.TTLDays,
			CreatedAt: a.CreatedAt.Format("2006-01-02 15:04:05"),
			ActiveAt:  a.ActiveAt.Format("2006-01-02 15:04:05"),
		})
	}
	respond(w, M{
		"user": adminUserItem{
			ID: u.ID, Phone: u.Phone, Username: u.Username,
			FirstName: u.FirstName, LastName: u.LastName,
			Premium:   u.Premium,
			CreatedAt: u.CreatedAt.Format("2006-01-02 15:04:05"),
		},
		"authorizations": items,
		"has_more":       hasMore,
	})
}

func (s *Server) setUserPremium(w http.ResponseWriter, r *http.Request, userID int64) {
	var req setUserPremiumRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		respondErr(w, http.StatusBadRequest, "请求体非法")
		return
	}
	if _, err := s.data.GetUserByID(r.Context(), userID); err != nil {
		respondErr(w, http.StatusNotFound, "用户不存在")
		return
	}
	if err := s.data.SetUserPremium(r.Context(), userID, req.Premium); err != nil {
		respondErr(w, http.StatusInternalServerError, "更新会员状态失败")
		return
	}
	detail := "premium=false"
	if req.Premium {
		detail = "premium=true"
	}
	s.recordAdminAction(r, userID, "set_premium", detail)
	respond(w, M{"premium": req.Premium})
}

func (s *Server) recordAdminAction(r *http.Request, userID int64, action, detail string) {
	if s.data == nil {
		return
	}
	acct := currentAccount(r)
	if acct == nil {
		return
	}
	if err := s.data.RecordAdminAction(r.Context(), acct.ID, acct.Username, action, userID, detail); err != nil {
		slog.Warn("admin: audit log", "err", err)
	}
}

func (s *Server) revokeUserAuthorizations(w http.ResponseWriter, r *http.Request, userID int64) {
	if s.revoker == nil {
		respondErr(w, http.StatusServiceUnavailable, "会话撤销未启用")
		return
	}
	if s.data == nil {
		respondErr(w, http.StatusInternalServerError, "存储未配置")
		return
	}
	var req revokeAuthorizationRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		respondErr(w, http.StatusBadRequest, "请求体非法")
		return
	}
	if req.All && strings.TrimSpace(req.Hash) != "" {
		respondErr(w, http.StatusBadRequest, "hash 与 all 不能同时指定")
		return
	}

	reason := strings.TrimSpace(req.Reason)
	if len([]rune(reason)) > 200 {
		respondErr(w, http.StatusBadRequest, "reason 过长")
		return
	}

	commandID := strings.TrimSpace(req.CommandID)
	if len(commandID) > 128 {
		respondErr(w, http.StatusBadRequest, "command_id 过长")
		return
	}
	adminID := int64(0)
	if acct := currentAccount(r); acct != nil {
		adminID = acct.ID
	}
	commandKey := fmt.Sprintf("%d\x00%s", adminID, commandID)
	fingerprint := fmt.Sprintf("%d|%s|%t|%s|%t", userID, strings.TrimSpace(req.Hash), req.All, strings.TrimSpace(req.KeepHash), req.DryRun)
	if commandID != "" {
		if cached, cachedFP, ok := s.cachedCommand(commandKey); ok {
			if cachedFP != fingerprint {
				respondErr(w, http.StatusBadRequest, "command_id 冲突")
				return
			}
			respond(w, cached)
			return
		}
	}

	auths, err := s.data.ListAuthorizations(r.Context(), userID, 1000)
	if err != nil {
		respondErr(w, http.StatusInternalServerError, "设备读取失败")
		return
	}
	truncated := len(auths) >= 1000

	keepKey := ""
	targets := make([]revokeTarget, 0, len(auths))
	if req.All {
		if strings.TrimSpace(req.KeepHash) != "" {
			hash, err := strconv.ParseInt(strings.TrimSpace(req.KeepHash), 10, 64)
			if err != nil || hash == 0 {
				respondErr(w, http.StatusBadRequest, "keep_hash 非法")
				return
			}
			for _, a := range auths {
				if a.Hash == hash {
					keepKey = a.AuthKeyID
					break
				}
			}
			if keepKey == "" {
				if truncated {
					respondErr(w, http.StatusBadRequest, "设备过多，无法校验 keep_hash")
					return
				}
				respondErr(w, http.StatusBadRequest, "keep_hash 不存在")
				return
			}
		}
		for _, a := range auths {
			if a.AuthKeyID != keepKey {
				targets = append(targets, revokeTargetOf(a))
			}
		}
	} else {
		if strings.TrimSpace(req.Hash) == "" {
			respondErr(w, http.StatusBadRequest, "hash 必填")
			return
		}
		hash, err := strconv.ParseInt(strings.TrimSpace(req.Hash), 10, 64)
		if err != nil || hash == 0 {
			respondErr(w, http.StatusBadRequest, "hash 非法")
			return
		}
		for _, a := range auths {
			if a.Hash == hash {
				targets = append(targets, revokeTargetOf(a))
				break
			}
		}
		if len(targets) == 0 {
			respondErr(w, http.StatusBadRequest, "hash 不存在")
			return
		}
	}

	if req.DryRun {
		respond(w, M{"dry_run": true, "count": len(targets), "targets": targets, "truncated": truncated})
		return
	}

	var res M
	if req.All {
		if err := s.revoker.AdminRevokeAuthorizationsExcept(r.Context(), userID, keepKey); err != nil {
			respondErr(w, http.StatusInternalServerError, "撤销失败")
			return
		}
		s.recordRevokeAudit(r, userID, "revoke_all", keepKey, reason, commandID)
		res = M{"revoked": true, "all": true, "count": len(targets)}
	} else {
		hash, _ := strconv.ParseInt(strings.TrimSpace(req.Hash), 10, 64)
		if err := s.revoker.AdminRevokeAuthorizationByHash(r.Context(), userID, hash); err != nil {
			respondErr(w, http.StatusInternalServerError, "撤销失败")
			return
		}
		s.recordRevokeAudit(r, userID, "revoke_one", req.Hash, reason, commandID)
		res = M{"revoked": true, "count": 1}
	}
	if commandID != "" {
		s.rememberCommand(commandKey, fingerprint, res)
	}
	respond(w, res)
}

type revokeTarget struct {
	Hash        string `json:"hash"`
	DeviceModel string `json:"device_model"`
	Platform    string `json:"platform"`
	IP          string `json:"ip"`
}

func revokeTargetOf(a database.Authorization) revokeTarget {
	return revokeTarget{
		Hash:        strconv.FormatInt(a.Hash, 10),
		DeviceModel: a.DeviceModel,
		Platform:    a.Platform,
		IP:          a.IP,
	}
}

func (s *Server) cachedCommand(key string) (M, string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.commands[key]
	if !ok {
		return nil, "", false
	}
	if time.Now().After(entry.expires) {
		delete(s.commands, key)
		return nil, "", false
	}
	return entry.result, entry.fingerprint, true
}

func (s *Server) rememberCommand(key, fingerprint string, result M) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	for k, entry := range s.commands {
		if now.After(entry.expires) {
			delete(s.commands, k)
		}
	}
	//上限保护, 超过就丢最早到期的
	for len(s.commands) >= maxCommandEntries {
		var oldestKey string
		var oldest time.Time
		for k, entry := range s.commands {
			if oldestKey == "" || entry.expires.Before(oldest) {
				oldestKey, oldest = k, entry.expires
			}
		}
		delete(s.commands, oldestKey)
	}
	s.commands[key] = commandEntry{result: result, expires: now.Add(10 * time.Minute), fingerprint: fingerprint}
}

func (s *Server) recordRevokeAudit(r *http.Request, userID int64, action, detail, reason, commandID string) {
	if s.data == nil {
		return
	}
	acct := currentAccount(r)
	if acct == nil {
		return
	}
	if reason != "" {
		detail += " reason=" + sanitizeAuditText(reason, 200)
	}
	if commandID != "" {
		detail += " cmd=" + sanitizeAuditText(commandID, 64)
	}
	if err := s.data.RecordAdminAction(r.Context(), acct.ID, acct.Username,
		action, userID, detail); err != nil {
		slog.Warn("admin: audit log", "err", err)
	}
}

// 去掉控制字符并限长
func sanitizeAuditText(s string, limit int) string {
	s = strings.TrimSpace(s)
	var b strings.Builder
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			continue
		}
		b.WriteRune(r)
		if b.Len() >= limit {
			break
		}
	}
	return strings.TrimSpace(b.String())
}
