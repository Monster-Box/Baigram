package admin

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/bcrypt"

	"github.com/Monster-Box/Baigram/database"
)

const (
	sessionTTL   = 24 * time.Hour
	ticketTTL    = 5 * time.Minute
	maxFails     = 8
	failWindow   = 10 * time.Minute
	blockWindow  = 10 * time.Minute
	maxLoginBody = 1 << 20
)

type AuthorizationRevoker interface {
	AdminRevokeAuthorizationByHash(ctx context.Context, userID, hash int64) error
	AdminRevokeAuthorizationsExcept(ctx context.Context, userID int64, keepKeyHex string) error
}

type Config struct {
	Addr             string
	Username         string
	Password         string
	WebDir           string
	WallpapersDir    string
	ReloadWallPapers func() error
	DB               *sql.DB
	Store            Store
	Data             *database.Store
	Revoker          AuthorizationRevoker
}

type Server struct {
	cfg       Config
	store     Store
	data      *database.Store
	revoker   AuthorizationRevoker
	dummyHash []byte
	mux       *http.ServeMux
	mu        sync.Mutex
	captchas  map[string]captchaEntry
	sessions  map[string]sessionEntry
	tickets   map[string]ticketEntry
	fails     map[string]failEntry
	//command_id 幂等缓存
	commands map[string]commandEntry

	wallPapersMu sync.Mutex
}

type sessionEntry struct {
	adminID int64
	expiry  time.Time
}

type ticketEntry struct {
	adminID int64
	expiry  time.Time
}

type failEntry struct {
	count        int
	since        time.Time
	blockedUntil time.Time
}

type commandEntry struct {
	result      M
	expires     time.Time
	fingerprint string
}

type ctxKey int

const accountKey ctxKey = 1

func New(cfg Config) (*Server, error) {
	cfg.Username = strings.TrimSpace(cfg.Username)
	if cfg.Username == "" || cfg.Password == "" {
		return nil, errors.New("admin username and password are required")
	}
	if cfg.WebDir == "" {
		cfg.WebDir = filepath.Join("admin", "vue", "dist")
	}
	if cfg.Store == nil {
		if cfg.DB == nil {
			return nil, errors.New("admin store or db is required")
		}
		cfg.Store = NewMySQLStore(cfg.DB)
	}
	dummy, err := bcrypt.GenerateFromPassword([]byte("baigram-admin-dummy"), bcrypt.DefaultCost)
	if err != nil {
		return nil, err
	}
	s := &Server{
		cfg:       cfg,
		store:     cfg.Store,
		data:      cfg.Data,
		revoker:   cfg.Revoker,
		dummyHash: dummy,
		mux:       http.NewServeMux(),
		captchas:  make(map[string]captchaEntry),
		sessions:  make(map[string]sessionEntry),
		tickets:   make(map[string]ticketEntry),
		fails:     make(map[string]failEntry),
		commands:  make(map[string]commandEntry),
	}
	s.registerRoutes()
	return s, nil
}

func (s *Server) Handler() http.Handler {
	return securityHeaders(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body != nil {
			limit := int64(1 << 20)
			if strings.HasPrefix(r.URL.Path, "/admin/api/v1/wallpapers") {
				limit = 64 << 20
			}
			r.Body = http.MaxBytesReader(w, r.Body, limit)
		}
		s.mux.ServeHTTP(w, r)
	}))
}

func (s *Server) Bootstrap(ctx context.Context) error {
	return EnsureInitialAdmin(ctx, s.store, s.cfg.Username, s.cfg.Password)
}

func (s *Server) registerRoutes() {
	s.mux.HandleFunc("/admin/api/v1/auth/captcha", s.handleCaptcha)
	s.mux.HandleFunc("/admin/api/v1/auth/login", s.handleLogin)
	s.mux.HandleFunc("/admin/api/v1/auth/2fa", s.handleTwoFA)
	s.mux.HandleFunc("/admin/api/v1/auth/logout", s.auth(s.handleLogout))
	s.mux.HandleFunc("/admin/api/v1/auth/me", s.auth(s.handleMe))
	s.mux.HandleFunc("/admin/api/v1/auth/password", s.auth(s.handlePassword))
	s.mux.HandleFunc("/admin/api/v1/auth/totp/begin", s.auth(s.handleTOTPBegin))
	s.mux.HandleFunc("/admin/api/v1/auth/totp/confirm", s.auth(s.handleTOTPConfirm))
	s.mux.HandleFunc("/admin/api/v1/auth/totp/disable", s.auth(s.handleTOTPDisable))
	s.mux.HandleFunc("/admin/api/v1/admins", s.guard("admins", s.handleAdmins))
	s.mux.HandleFunc("/admin/api/v1/admins/", s.guard("admins", s.handleAdminByID))
	s.mux.HandleFunc("/admin/api/v1/apps", s.guard("apps", s.handleApps))
	s.mux.HandleFunc("/admin/api/v1/apps/", s.guard("apps", s.handleAppByID))
	s.mux.HandleFunc("/admin/api/v1/users", s.guard("users", s.handleUsers))
	s.mux.HandleFunc("/admin/api/v1/users/", s.guard("users", s.handleUserByID))
	s.mux.HandleFunc("/admin/api/v1/wallpapers", s.guard("wallpapers", s.handleWallpapers))
	s.mux.HandleFunc("/admin/api/v1/wallpapers/", s.guard("wallpapers", s.handleWallPaperByID))
	s.mux.HandleFunc("/admin/api/v1/call-ratings", s.guard("calls", s.handleCallRatings)) //calls路由
	s.mux.HandleFunc("/admin/api/v1/auth-delivery-reports", s.guard("auth_reports", s.handleAuthDeliveryReports))
	s.mux.HandleFunc("/admin/api/v1/otp-webhook", s.guard("otp_webhook", s.handleOTPWebhook))
	s.mux.HandleFunc("/admin/api/v1/permissions", s.guard("admins", s.handlePermissionModules))
	s.mux.HandleFunc("/admin/api/", func(w http.ResponseWriter, r *http.Request) {
		respondErr(w, http.StatusNotFound, "not found")
	})
	s.mux.HandleFunc("/admin", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/admin/", http.StatusFound)
	})
	s.mux.HandleFunc("/admin/", s.handleWeb)
	s.mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			http.Redirect(w, r, "/admin/", http.StatusFound)
			return
		}
		http.NotFound(w, r)
	})
}

func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Referrer-Policy", "no-referrer")
		next.ServeHTTP(w, r)
	})
}

type loginReq struct {
	Username  string `json:"username"`
	Password  string `json:"password"`
	CaptchaID string `json:"captcha_id"`
	Captcha   string `json:"captcha"`
}

type twoFAReq struct {
	Ticket string `json:"ticket"`
	Code   string `json:"code"`
}

func (s *Server) handleCaptcha(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		respondErr(w, http.StatusMethodNotAllowed, "GET only")
		return
	}
	id, img, err := s.newCaptcha()
	if err != nil {
		respondErr(w, http.StatusInternalServerError, "captcha generation failed")
		return
	}
	w.Header().Set("Content-Type", "image/png")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Captcha-Id", id)
	_, _ = w.Write(img)
}

func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		respondErr(w, http.StatusMethodNotAllowed, "POST only")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxLoginBody)
	var req loginReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		respondErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}

	ip := clientIP(r)
	if s.blocked(ip) {
		respondErr(w, http.StatusTooManyRequests, "尝试次数过多，请稍后再试")
		return
	}
	if !s.verifyCaptcha(req.CaptchaID, req.Captcha) {
		respondErr(w, http.StatusBadRequest, "验证码错误")
		return
	}

	acct, err := s.store.AdminByUsername(r.Context(), req.Username)
	if err != nil {
		if errors.Is(err, ErrAccountNotFound) {
			_ = bcrypt.CompareHashAndPassword(s.dummyHash, []byte(req.Password))
			s.recordFail(ip)
			respondErr(w, http.StatusUnauthorized, "用户名或密码错误")
			return
		}
		respondErr(w, http.StatusInternalServerError, "账号服务不可用")
		return
	}
	if bcrypt.CompareHashAndPassword([]byte(acct.PasswordHash), []byte(req.Password)) != nil {
		s.recordFail(ip)
		respondErr(w, http.StatusUnauthorized, "用户名或密码错误")
		return
	}
	if acct.Disabled {
		respondErr(w, http.StatusForbidden, "账号已被禁用")
		return
	}

	s.clearFail(ip)
	if acct.TOTPEnabled && acct.TOTPSecret != "" {
		ticket := s.newTicket(acct.ID)
		respond(w, M{"requires_2fa": true, "ticket": ticket, "username": acct.Username})
		return
	}
	tok := s.newSession(acct.ID)
	respond(w, M{"token": tok, "username": acct.Username, "role": acct.Role})
}

func (s *Server) handleTwoFA(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		respondErr(w, http.StatusMethodNotAllowed, "POST only")
		return
	}
	var req twoFAReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		respondErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	ip := clientIP(r)
	if s.blocked(ip) { //ip层限流
		respondErr(w, http.StatusTooManyRequests, "尝试次数过多，请稍后再试")
		return
	}
	adminID, ok := s.peekTicket(req.Ticket)
	if !ok {
		respondErr(w, http.StatusUnauthorized, "登录已过期，请重新登录")
		return
	}
	acct, err := s.store.AdminByID(r.Context(), adminID)
	if err != nil || acct.Disabled {
		respondErr(w, http.StatusUnauthorized, "账号不存在或已禁用")
		return
	}
	if !verifyTOTP(acct.TOTPSecret, req.Code, time.Now()) {
		s.recordFail(ip)
		respondErr(w, http.StatusUnauthorized, "动态验证码错误")
		return
	}
	if _, ok := s.takeTicket(req.Ticket); !ok { //检查登录状态是否过期
		respondErr(w, http.StatusUnauthorized, "登录已过期，请重新登录") //返回错误
		return
	}
	s.clearFail(ip)
	tok := s.newSession(acct.ID)
	respond(w, M{"token": tok, "username": acct.Username, "role": acct.Role})
}

func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		respondErr(w, http.StatusMethodNotAllowed, "POST only")
		return
	}
	if tok := bearerToken(r); tok != "" {
		s.deleteSession(tok)
	}
	respond(w, M{"ok": true})
}

func (s *Server) handleMe(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		respondErr(w, http.StatusMethodNotAllowed, "GET only")
		return
	}
	acct := currentAccount(r)
	respond(w, M{
		"id":           acct.ID,
		"username":     acct.Username,
		"role":         acct.Role,
		"totp_enabled": acct.TOTPEnabled,
		"created_at":   acct.CreatedAt,
		"permissions":  acct.Permissions,
	})
}

func (s *Server) handlePassword(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		respondErr(w, http.StatusMethodNotAllowed, "POST only")
		return
	}
	var req struct {
		OldPassword string `json:"old_password"`
		NewPassword string `json:"new_password"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		respondErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	if len(req.NewPassword) < 8 || len(req.NewPassword) > 72 {
		respondErr(w, http.StatusBadRequest, "新密码长度必须为 8–72 字节")
		return
	}
	acct := currentAccount(r)
	if bcrypt.CompareHashAndPassword([]byte(acct.PasswordHash), []byte(req.OldPassword)) != nil {
		respondErr(w, http.StatusUnauthorized, "原密码错误")
		return
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(req.NewPassword), bcrypt.DefaultCost)
	if err != nil {
		respondErr(w, http.StatusInternalServerError, "密码处理失败")
		return
	}
	acct.PasswordHash = string(hash)
	if err := s.store.UpdateAdmin(r.Context(), acct); err != nil {
		s.adminSaveError(w, err)
		return
	}
	s.deleteAdminSessions(acct.ID)
	respond(w, M{"ok": true})
}

func (s *Server) handleTOTPBegin(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		respondErr(w, http.StatusMethodNotAllowed, "POST only")
		return
	}
	var req struct {
		Code string `json:"code"`
	}
	if r.Body != nil {
		_ = json.NewDecoder(r.Body).Decode(&req)
	}
	acct := currentAccount(r)
	if acct.TOTPEnabled {
		if acct.TOTPSecret == "" || !verifyTOTP(acct.TOTPSecret, req.Code, time.Now()) {
			respondErr(w, http.StatusBadRequest, "动态验证码错误")
			return
		}
	}
	secret := newTOTPSecret()
	acct.TOTPSecret = secret
	acct.TOTPEnabled = false
	if err := s.store.UpdateAdmin(r.Context(), acct); err != nil {
		s.adminSaveError(w, err)
		return
	}
	uri := "otpauth://totp/BaiGramAdmin:" + acct.Username + "?secret=" + secret + "&issuer=BaiGramAdmin&algorithm=SHA1&digits=6&period=30"
	respond(w, M{"secret": secret, "uri": uri})
}

func (s *Server) handleTOTPConfirm(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		respondErr(w, http.StatusMethodNotAllowed, "POST only")
		return
	}
	var req struct {
		Code string `json:"code"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		respondErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	acct := currentAccount(r)
	if acct.TOTPSecret == "" {
		respondErr(w, http.StatusBadRequest, "请先开始绑定")
		return
	}
	if !verifyTOTP(acct.TOTPSecret, req.Code, time.Now()) {
		respondErr(w, http.StatusBadRequest, "动态验证码错误")
		return
	}
	acct.TOTPEnabled = true
	if err := s.store.UpdateAdmin(r.Context(), acct); err != nil {
		s.adminSaveError(w, err)
		return
	}
	respond(w, M{"ok": true})
}

func (s *Server) handleTOTPDisable(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		respondErr(w, http.StatusMethodNotAllowed, "POST only")
		return
	}
	var req struct {
		Code string `json:"code"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		respondErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	acct := currentAccount(r)
	if !verifyTOTP(acct.TOTPSecret, req.Code, time.Now()) {
		respondErr(w, http.StatusBadRequest, "动态验证码错误")
		return
	}
	acct.TOTPEnabled = false
	acct.TOTPSecret = ""
	if err := s.store.UpdateAdmin(r.Context(), acct); err != nil {
		s.adminSaveError(w, err)
		return
	}
	respond(w, M{"ok": true})
}

func (s *Server) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tok := bearerToken(r)
		if tok == "" {
			respondErr(w, http.StatusUnauthorized, "登录已失效")
			return
		}
		adminID, ok := s.validSession(tok)
		if !ok {
			respondErr(w, http.StatusUnauthorized, "登录已失效")
			return
		}
		acct, err := s.store.AdminByID(r.Context(), adminID)
		if err != nil || acct.Disabled {
			s.deleteSession(tok)
			respondErr(w, http.StatusUnauthorized, "登录已失效")
			return
		}
		ctx := context.WithValue(r.Context(), accountKey, acct)
		next(w, r.WithContext(ctx))
	}
}

func (s *Server) guard(module string, next http.HandlerFunc) http.HandlerFunc {
	return s.auth(func(w http.ResponseWriter, r *http.Request) {
		acct := currentAccount(r)
		write := r.Method != http.MethodGet
		if !can(acct, module, write) {
			respondErr(w, http.StatusForbidden, "没有该操作的权限")
			return
		}
		next(w, r)
	})
}

func currentAccount(r *http.Request) *Account {
	acct, _ := r.Context().Value(accountKey).(*Account)
	return acct
}

func (s *Server) handleWeb(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		respondErr(w, http.StatusMethodNotAllowed, "GET only")
		return
	}
	rel := strings.TrimPrefix(r.URL.Path, "/admin/")
	if rel == "" {
		rel = "index.html"
	}
	clean := strings.TrimPrefix(path.Clean("/"+rel), "/")
	full := filepath.Join(s.cfg.WebDir, filepath.FromSlash(clean))

	if st, err := os.Stat(full); err == nil && !st.IsDir() {
		switch {
		case strings.HasPrefix(clean, "assets/"):
			w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		case strings.HasSuffix(clean, "index.html"):
			w.Header().Set("Cache-Control", "no-store")
		}
		http.ServeFile(w, r, full)
		return
	}

	index := filepath.Join(s.cfg.WebDir, "index.html")
	if _, err := os.Stat(index); err != nil {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, "admin web not built: run npm install && npm run build in admin/vue\n")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	http.ServeFile(w, r, index)
}

func (s *Server) newSession(adminID int64) string {
	raw := make([]byte, 32)
	_, _ = rand.Read(raw)
	tok := base64.RawURLEncoding.EncodeToString(raw)
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, v := range s.sessions {
		if now.After(v.expiry) {
			delete(s.sessions, k)
		}
	}
	s.sessions[tok] = sessionEntry{adminID: adminID, expiry: now.Add(sessionTTL)}
	return tok
}

func (s *Server) validSession(tok string) (int64, bool) {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.sessions[tok]
	if !ok {
		return 0, false
	}
	if now.After(v.expiry) {
		delete(s.sessions, tok)
		return 0, false
	}
	return v.adminID, true
}

func (s *Server) deleteSession(tok string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.sessions, tok)
}

func (s *Server) deleteAdminSessions(adminID int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for tok, v := range s.sessions {
		if v.adminID == adminID {
			delete(s.sessions, tok)
		}
	}
	for tok, v := range s.tickets {
		if v.adminID == adminID {
			delete(s.tickets, tok)
		}
	}
}

func (s *Server) newTicket(adminID int64) string {
	raw := make([]byte, 24)
	_, _ = rand.Read(raw)
	tok := base64.RawURLEncoding.EncodeToString(raw)
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	for k, v := range s.tickets {
		if now.After(v.expiry) {
			delete(s.tickets, k)
		}
	}
	s.tickets[tok] = ticketEntry{adminID: adminID, expiry: now.Add(ticketTTL)}
	return tok
}

func (s *Server) peekTicket(tok string) (int64, bool) {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.tickets[tok]
	if !ok || now.After(v.expiry) {
		delete(s.tickets, tok)
		return 0, false
	}
	return v.adminID, true
}

func (s *Server) takeTicket(tok string) (int64, bool) {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.tickets[tok]
	if !ok || now.After(v.expiry) {
		delete(s.tickets, tok)
		return 0, false
	}
	delete(s.tickets, tok)
	return v.adminID, true
}

func (s *Server) blocked(ip string) bool {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.fails[ip]
	if !ok {
		return false
	}
	if now.Before(e.blockedUntil) {
		return true
	}
	if now.Sub(e.since) > failWindow {
		delete(s.fails, ip)
	}
	return false
}

func (s *Server) recordFail(ip string) {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.fails[ip]
	if e.since.IsZero() || now.Sub(e.since) > failWindow {
		e = failEntry{since: now}
	}
	e.count++
	if e.count >= maxFails {
		e.blockedUntil = now.Add(blockWindow)
		e.count = 0
		e.since = now
	}
	s.fails[ip] = e
}

func (s *Server) clearFail(ip string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.fails, ip)
}

func clientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func bearerToken(r *http.Request) string {
	tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return ""
	}
	return strings.TrimSpace(tok)
}

type M map[string]interface{}

func respond(w http.ResponseWriter, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(v)
}

func respondErr(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(M{"error": msg})
}
