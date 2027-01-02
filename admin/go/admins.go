package admin

import (
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"golang.org/x/crypto/bcrypt"
)

type permissionModule struct {
	Key   string `json:"key"`
	Label string `json:"label"`
}

var permissionModules = []permissionModule{
	{Key: "users", Label: "用户与设备"}, //管理用户
	{Key: "apps", Label: "应用凭据"},
	{Key: "calls", Label: "通话评价"}, //用calls 没有all calls
	{Key: "auth_reports", Label: "验证码上报"},
	{Key: "otp_webhook", Label: "邮箱验证码 Webhook"},
	{Key: "wallpapers", Label: "默认壁纸"},
}

var adminUsernamePattern = regexp.MustCompile(`^[A-Za-z0-9_.@-]{3,64}$`)

type modulePermission struct {
	Read  bool `json:"read"`
	Write bool `json:"write"`
}

type perms map[string]modulePermission

func defaultPermissions() string {
	return "{}"
}

func parsePerms(value string) (perms, error) {
	p := make(perms)
	if value == "" {
		return p, nil
	}
	err := json.Unmarshal([]byte(value), &p)
	return p, err
}

func can(acct *Account, module string, write bool) bool {
	if acct == nil || acct.Disabled {
		return false
	}
	if acct.Role == "super" {
		return true
	}
	if module == "admins" {
		return false
	}
	p, err := parsePerms(acct.Permissions)
	if err != nil {
		return false
	}
	grant := p[module]
	return grant.Read && (!write || grant.Write)
}

func permissionJSON(raw json.RawMessage) (string, bool) {
	if len(raw) == 0 {
		return defaultPermissions(), true
	}
	var requested perms
	if err := json.Unmarshal(raw, &requested); err != nil || requested == nil {
		return "", false
	}
	p := make(perms)
	for key, grant := range requested {
		known := false
		for _, module := range permissionModules {
			if module.Key == key {
				known = true
				break
			}
		}
		if !known || (grant.Write && !grant.Read) {
			return "", false
		}
		p[key] = grant
	}
	encoded, err := json.Marshal(p)
	return string(encoded), err == nil
}

func (s *Server) handlePermissionModules(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		respondErr(w, http.StatusMethodNotAllowed, "GET only")
		return
	}
	respond(w, M{"items": permissionModules})
}

func (s *Server) handleAdmins(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		s.listAdmins(w, r)
	case http.MethodPost:
		s.createAdmin(w, r)
	default:
		respondErr(w, http.StatusMethodNotAllowed, "GET/POST only")
	}
}

func (s *Server) listAdmins(w http.ResponseWriter, r *http.Request) {
	accounts, err := s.store.ListAdmins(r.Context())
	if err != nil {
		respondErr(w, http.StatusInternalServerError, "账号读取失败")
		return
	}
	sort.Slice(accounts, func(i, j int) bool { return accounts[i].ID < accounts[j].ID })

	q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
	role := r.URL.Query().Get("role")
	type item struct {
		ID          int64  `json:"id"`
		Username    string `json:"username"`
		Role        string `json:"role"`
		Disabled    bool   `json:"disabled"`
		TOTPEnabled bool   `json:"totp_enabled"`
		CreatedAt   int64  `json:"created_at"`
		Permissions string `json:"permissions"`
	}
	out := make([]item, 0, len(accounts))
	for _, a := range accounts {
		if (q != "" && !strings.Contains(strings.ToLower(a.Username), q)) || (role != "" && role != a.Role) {
			continue
		}
		out = append(out, item{
			ID: a.ID, Username: a.Username, Role: a.Role, Disabled: a.Disabled,
			TOTPEnabled: a.TOTPEnabled, CreatedAt: a.CreatedAt, Permissions: a.Permissions,
		})
	}
	total := len(out)
	page := max(queryInt(r, "page", 1), 1)
	size := clampSize(queryInt(r, "size", 20))
	start := min((page-1)*size, total)
	end := min(start+size, total)
	respond(w, M{"items": out[start:end], "total": total})
}

func (s *Server) createAdmin(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Username    string          `json:"username"`
		Password    string          `json:"password"`
		Role        string          `json:"role"`
		Disabled    bool            `json:"disabled"`
		Permissions json.RawMessage `json:"permissions"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, 32<<10)
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		respondErr(w, http.StatusBadRequest, "账号参数格式错误")
		return
	}
	req.Username = strings.TrimSpace(req.Username)
	if !adminUsernamePattern.MatchString(req.Username) {
		respondErr(w, http.StatusBadRequest, "账号需为 3–64 位字母、数字或 _ . @ -")
		return
	}
	if req.Role != "super" && req.Role != "admin" {
		respondErr(w, http.StatusBadRequest, "请选择管理员或普通用户")
		return
	}
	permission, ok := permissionJSON(req.Permissions)
	if !ok {
		respondErr(w, http.StatusBadRequest, "权限格式错误；操作权限必须同时允许查看")
		return
	}
	if _, err := s.store.AdminByUsername(r.Context(), req.Username); err == nil {
		respondErr(w, http.StatusConflict, "账号已存在")
		return
	} else if !errors.Is(err, ErrAccountNotFound) {
		respondErr(w, http.StatusInternalServerError, "账号读取失败")
		return
	}
	generated := req.Password == ""
	if generated {
		req.Password = randomCaptchaText(12)
	}
	if len(req.Password) < 8 || len(req.Password) > 72 {
		respondErr(w, http.StatusBadRequest, "密码长度必须为 8–72 字节")
		return
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(req.Password), bcrypt.DefaultCost)
	if err != nil {
		respondErr(w, http.StatusInternalServerError, "密码处理失败")
		return
	}
	acct := &Account{
		Username: req.Username, PasswordHash: string(hash), Role: req.Role,
		Disabled: req.Disabled, Permissions: permission,
	}
	if err := s.store.CreateAdmin(r.Context(), acct); err != nil {
		s.adminSaveError(w, err)
		return
	}
	response := M{"id": acct.ID, "username": acct.Username}
	if generated {
		response["initial_password"] = req.Password
	}
	respond(w, response)
}

func (s *Server) handleAdminByID(w http.ResponseWriter, r *http.Request) {
	id, ok := adminPathID(r.URL.Path)
	if !ok {
		respondErr(w, http.StatusBadRequest, "无效账号 ID")
		return
	}
	acct, err := s.store.AdminByID(r.Context(), id)
	if err != nil {
		if errors.Is(err, ErrAccountNotFound) {
			respondErr(w, http.StatusNotFound, "账号不存在")
			return
		}
		respondErr(w, http.StatusInternalServerError, "账号读取失败")
		return
	}
	switch r.Method {
	case http.MethodPut:
		s.updateAdmin(w, r, acct)
	case http.MethodDelete:
		s.deleteAdmin(w, r, acct)
	default:
		respondErr(w, http.StatusMethodNotAllowed, "PUT/DELETE only")
	}
}

func (s *Server) updateAdmin(w http.ResponseWriter, r *http.Request, acct *Account) {
	var req struct {
		Username    *string         `json:"username"`
		Password    string          `json:"password"`
		Role        string          `json:"role"`
		Disabled    *bool           `json:"disabled"`
		Permissions json.RawMessage `json:"permissions"`
		ResetPw     bool            `json:"reset_pw"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, 32<<10)
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		respondErr(w, http.StatusBadRequest, "账号参数格式错误")
		return
	}
	if req.Role != "" {
		if req.Role != "super" && req.Role != "admin" {
			respondErr(w, http.StatusBadRequest, "角色无效")
			return
		}
		acct.Role = req.Role
	}
	if req.Disabled != nil {
		acct.Disabled = *req.Disabled
	}
	if acct.ID == sessionAdminID(r) && (acct.Role != "super" || acct.Disabled) {
		respondErr(w, http.StatusBadRequest, "不能禁用自己或取消自己的管理员身份")
		return
	}
	if req.Username != nil {
		acct.Username = strings.TrimSpace(*req.Username)
		if !adminUsernamePattern.MatchString(acct.Username) {
			respondErr(w, http.StatusBadRequest, "账号需为 3–64 位字母、数字或 _ . @ -")
			return
		}
	}
	if len(req.Permissions) > 0 {
		permission, valid := permissionJSON(req.Permissions)
		if !valid {
			respondErr(w, http.StatusBadRequest, "权限格式错误；操作权限必须同时允许查看")
			return
		}
		acct.Permissions = permission
	}
	password := req.Password
	if req.ResetPw {
		password = randomCaptchaText(12)
	}
	if password != "" {
		if len(password) < 8 || len(password) > 72 {
			respondErr(w, http.StatusBadRequest, "密码长度必须为 8–72 字节")
			return
		}
		hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
		if err != nil {
			respondErr(w, http.StatusInternalServerError, "密码处理失败")
			return
		}
		acct.PasswordHash = string(hash)
	}
	if err := s.store.UpdateAdmin(r.Context(), acct); err != nil {
		s.adminSaveError(w, err)
		return
	}
	if password != "" || acct.Disabled {
		s.deleteAdminSessions(acct.ID)
	}
	response := M{"ok": true}
	if req.ResetPw {
		response["initial_password"] = password
	}
	respond(w, response)
}

func (s *Server) deleteAdmin(w http.ResponseWriter, r *http.Request, acct *Account) {
	if acct.ID == sessionAdminID(r) {
		respondErr(w, http.StatusBadRequest, "不能删除自己")
		return
	}
	if err := s.store.DeleteAdmin(r.Context(), acct.ID); err != nil {
		s.adminSaveError(w, err)
		return
	}
	s.deleteAdminSessions(acct.ID)
	respond(w, M{"ok": true})
}

func (s *Server) adminSaveError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrAccountNotFound):
		respondErr(w, http.StatusNotFound, "账号不存在")
	case errors.Is(err, ErrUsernameTaken):
		respondErr(w, http.StatusConflict, "账号已存在")
	case errors.Is(err, ErrLastSuper):
		respondErr(w, http.StatusBadRequest, "必须保留至少一个启用的管理员")
	default:
		respondErr(w, http.StatusInternalServerError, "账号保存失败")
	}
}

func adminPathID(p string) (int64, bool) {
	rest := strings.TrimPrefix(p, "/admin/api/v1/admins/")
	rest = strings.TrimSuffix(rest, "/")
	if rest == "" || strings.Contains(rest, "/") {
		return 0, false
	}
	id, err := strconv.ParseInt(rest, 10, 64)
	return id, err == nil && id > 0
}

func sessionAdminID(r *http.Request) int64 {
	if acct := currentAccount(r); acct != nil {
		return acct.ID
	}
	return 0
}

func queryInt(r *http.Request, key string, def int) int {
	v := r.URL.Query().Get(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

func clampSize(n int) int {
	if n <= 0 {
		return 100
	}
	if n > 100 {
		return 100
	}
	return n
}
