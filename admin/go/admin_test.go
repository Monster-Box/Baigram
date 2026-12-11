package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type memStore struct {
	mu     sync.Mutex
	next   int64
	byID   map[int64]*Account
	byName map[string]*Account
}

func newMemStore() *memStore {
	return &memStore{next: 1, byID: map[int64]*Account{}, byName: map[string]*Account{}}
}

func cloneAccount(a *Account) *Account {
	c := *a
	return &c
}

func (m *memStore) AdminByUsername(ctx context.Context, username string) (*Account, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.byName[username]
	if !ok {
		return nil, ErrAccountNotFound
	}
	return cloneAccount(a), nil
}

func (m *memStore) AdminByID(ctx context.Context, id int64) (*Account, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.byID[id]
	if !ok {
		return nil, ErrAccountNotFound
	}
	return cloneAccount(a), nil
}

func (m *memStore) ListAdmins(ctx context.Context) ([]*Account, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*Account, 0, len(m.byID))
	for _, a := range m.byID {
		out = append(out, cloneAccount(a))
	}
	return out, nil
}

func (m *memStore) CreateAdmin(ctx context.Context, a *Account) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.byName[a.Username]; ok {
		return ErrUsernameTaken
	}
	if a.Role == "" {
		a.Role = "admin"
	}
	if a.Permissions == "" {
		a.Permissions = "{}"
	}
	if a.CreatedAt == 0 {
		a.CreatedAt = time.Now().Unix()
	}
	a.ID = m.next
	m.next++
	m.byID[a.ID] = cloneAccount(a)
	m.byName[a.Username] = cloneAccount(a)
	return nil
}

func (m *memStore) UpdateAdmin(ctx context.Context, a *Account) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	old, ok := m.byID[a.ID]
	if !ok {
		return ErrAccountNotFound
	}
	if other, ok := m.byName[a.Username]; ok && other.ID != a.ID {
		return ErrUsernameTaken
	}
	if old.Role == "super" && !old.Disabled && (a.Role != "super" || a.Disabled) {
		others := 0
		for _, x := range m.byID {
			if x.ID != a.ID && x.Role == "super" && !x.Disabled {
				others++
			}
		}
		if others == 0 {
			return ErrLastSuper
		}
	}
	delete(m.byName, old.Username)
	m.byID[a.ID] = cloneAccount(a)
	m.byName[a.Username] = cloneAccount(a)
	return nil
}

func (m *memStore) DeleteAdmin(ctx context.Context, id int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	old, ok := m.byID[id]
	if !ok {
		return ErrAccountNotFound
	}
	if len(m.byID) <= 1 {
		return ErrLastSuper
	}
	if old.Role == "super" && !old.Disabled {
		others := 0
		for _, x := range m.byID {
			if x.ID != id && x.Role == "super" && !x.Disabled {
				others++
			}
		}
		if others == 0 {
			return ErrLastSuper
		}
	}
	delete(m.byID, id)
	delete(m.byName, old.Username)
	return nil
}

func (m *memStore) Count(ctx context.Context) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.byID), nil
}

func newTestServer(t *testing.T) (*Server, *memStore, string) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "index.html"), []byte("admin-index"), 0o644); err != nil {
		t.Fatal(err)
	}
	ms := newMemStore()
	s, err := New(Config{Username: "admin", Password: "secret-pass", WebDir: dir, Store: ms})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Bootstrap(context.Background()); err != nil {
		t.Fatal(err)
	}
	return s, ms, dir
}

func fetchCaptcha(t *testing.T, s *Server) string {
	t.Helper()
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/api/v1/auth/captcha", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("captcha status = %d", rec.Code)
	}
	if rec.Header().Get("Content-Type") != "image/png" {
		t.Fatalf("captcha content-type = %q", rec.Header().Get("Content-Type"))
	}
	id := rec.Header().Get("Captcha-Id")
	if id == "" || rec.Body.Len() == 0 {
		t.Fatal("captcha missing id or body")
	}
	return id
}

func captchaAnswer(s *Server, id string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.captchas[id].answer
}

func requestJSON(t *testing.T, s *Server, method, path string, body any, token string) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(method, path, bytes.NewReader(raw))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	return rec
}

func postJSON(t *testing.T, s *Server, path string, body any, token string) *httptest.ResponseRecorder {
	return requestJSON(t, s, http.MethodPost, path, body, token)
}

func putJSON(t *testing.T, s *Server, path string, body any, token string) *httptest.ResponseRecorder {
	return requestJSON(t, s, http.MethodPut, path, body, token)
}

func getJSON(t *testing.T, s *Server, path, token string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	return rec
}

func login(t *testing.T, s *Server, username, password string) string {
	t.Helper()
	id := fetchCaptcha(t, s)
	rec := postJSON(t, s, "/admin/api/v1/auth/login", map[string]string{
		"username": username, "password": password,
		"captcha_id": id, "captcha": captchaAnswer(s, id),
	}, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("login %s status = %d body = %s", username, rec.Code, rec.Body.String())
	}
	var out struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || out.Token == "" {
		t.Fatalf("login payload = %s", rec.Body.String())
	}
	return out.Token
}

func TestLoginFlow(t *testing.T) {
	s, _, _ := newTestServer(t)
	tok := login(t, s, "admin", "secret-pass")

	me := getJSON(t, s, "/admin/api/v1/auth/me", tok)
	if me.Code != http.StatusOK || !strings.Contains(me.Body.String(), `"username":"admin"`) {
		t.Fatalf("me status = %d body = %s", me.Code, me.Body.String())
	}
	if !strings.Contains(me.Body.String(), `"role":"super"`) {
		t.Fatalf("me role body = %s", me.Body.String())
	}

	rec := postJSON(t, s, "/admin/api/v1/auth/logout", nil, tok)
	if rec.Code != http.StatusOK {
		t.Fatalf("logout status = %d", rec.Code)
	}
	me = getJSON(t, s, "/admin/api/v1/auth/me", tok)
	if me.Code != http.StatusUnauthorized || !strings.Contains(me.Body.String(), "登录已失效") {
		t.Fatalf("me after logout status = %d body = %s", me.Code, me.Body.String())
	}
}

func TestLoginRejectsBadCredentials(t *testing.T) {
	s, _, _ := newTestServer(t)

	id := fetchCaptcha(t, s)
	rec := postJSON(t, s, "/admin/api/v1/auth/login", map[string]string{
		"username": "admin", "password": "wrong-pass",
		"captcha_id": id, "captcha": captchaAnswer(s, id),
	}, "")
	if rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Body.String(), "用户名或密码错误") {
		t.Fatalf("wrong password status = %d body = %s", rec.Code, rec.Body.String())
	}

	id = fetchCaptcha(t, s)
	rec = postJSON(t, s, "/admin/api/v1/auth/login", map[string]string{
		"username": "admin", "password": "secret-pass",
		"captcha_id": id, "captcha": "ZZZZ",
	}, "")
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "验证码错误") {
		t.Fatalf("wrong captcha status = %d body = %s", rec.Code, rec.Body.String())
	}
}

func TestTOTPCodePadded(t *testing.T) {
	secret := newTOTPSecret()
	for i := 0; i < 500; i++ {
		code := totpCode(secret, time.Unix(int64(i*totpPeriodSec), 0))
		if len(code) != totpDigits {
			t.Fatalf("code %q is not %d digits", code, totpDigits)
		}
	}
}

func TestTwoFAFlow(t *testing.T) {
	s, _, _ := newTestServer(t)
	tok := login(t, s, "admin", "secret-pass")

	rec := postJSON(t, s, "/admin/api/v1/auth/totp/begin", nil, tok)
	if rec.Code != http.StatusOK {
		t.Fatalf("totp begin status = %d body = %s", rec.Code, rec.Body.String())
	}
	var begin struct {
		Secret string `json:"secret"`
		URI    string `json:"uri"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &begin); err != nil || begin.Secret == "" || !strings.HasPrefix(begin.URI, "otpauth://totp/") {
		t.Fatalf("totp begin body = %s", rec.Body.String())
	}

	rec = postJSON(t, s, "/admin/api/v1/auth/totp/confirm", map[string]string{
		"code": totpCode(begin.Secret, time.Now()),
	}, tok)
	if rec.Code != http.StatusOK {
		t.Fatalf("totp confirm status = %d body = %s", rec.Code, rec.Body.String())
	}

	id := fetchCaptcha(t, s)
	rec = postJSON(t, s, "/admin/api/v1/auth/login", map[string]string{
		"username": "admin", "password": "secret-pass",
		"captcha_id": id, "captcha": captchaAnswer(s, id),
	}, "")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"requires_2fa":true`) {
		t.Fatalf("2fa login status = %d body = %s", rec.Code, rec.Body.String())
	}
	var challenge struct {
		Ticket string `json:"ticket"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &challenge); err != nil || challenge.Ticket == "" {
		t.Fatalf("2fa challenge body = %s", rec.Body.String())
	}

	rec = postJSON(t, s, "/admin/api/v1/auth/2fa", map[string]string{
		"ticket": challenge.Ticket, "code": "000000",
	}, "")
	if rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Body.String(), "动态验证码错误") {
		t.Fatalf("2fa wrong code status = %d body = %s", rec.Code, rec.Body.String())
	}

	rec = postJSON(t, s, "/admin/api/v1/auth/2fa", map[string]string{
		"ticket": challenge.Ticket, "code": totpCode(begin.Secret, time.Now()),
	}, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("2fa redeem status = %d body = %s", rec.Code, rec.Body.String())
	}
	var redeemed struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &redeemed); err != nil || redeemed.Token == "" {
		t.Fatalf("2fa redeem body = %s", rec.Body.String())
	}
	me := getJSON(t, s, "/admin/api/v1/auth/me", redeemed.Token)
	if me.Code != http.StatusOK || !strings.Contains(me.Body.String(), `"totp_enabled":true`) {
		t.Fatalf("me after 2fa status = %d body = %s", me.Code, me.Body.String())
	}
}

func TestSubAdminRBAC(t *testing.T) {
	s, _, _ := newTestServer(t)
	super := login(t, s, "admin", "secret-pass")

	rec := postJSON(t, s, "/admin/api/v1/admins", map[string]any{
		"username": "mod", "password": "mod-pass-1", "role": "admin",
	}, super)
	if rec.Code != http.StatusOK {
		t.Fatalf("create sub admin status = %d body = %s", rec.Code, rec.Body.String())
	}

	mod := login(t, s, "mod", "mod-pass-1")
	me := getJSON(t, s, "/admin/api/v1/auth/me", mod)
	if me.Code != http.StatusOK || !strings.Contains(me.Body.String(), `"role":"admin"`) {
		t.Fatalf("mod me status = %d body = %s", me.Code, me.Body.String())
	}

	rec = getJSON(t, s, "/admin/api/v1/admins", mod)
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "没有该操作的权限") {
		t.Fatalf("mod list admins status = %d body = %s", rec.Code, rec.Body.String())
	}
	rec = getJSON(t, s, "/admin/api/v1/permissions", mod)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("mod permissions status = %d body = %s", rec.Code, rec.Body.String())
	}
	rec = getJSON(t, s, "/admin/api/v1/permissions", super)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"key":"apps"`) {
		t.Fatalf("permissions status = %d body = %s", rec.Code, rec.Body.String())
	}
	rec = getJSON(t, s, "/admin/api/v1/apps", mod)//appid hash管理路径
	if rec.Code != http.StatusForbidden {
		t.Fatalf("mod list apps status = %d body = %s", rec.Code, rec.Body.String())
	}
	rec = postJSON(t, s, "/admin/api/v1/apps", map[string]any{"api_id": 12345, "api_hash": "deadbeef"}, mod)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("mod save app status = %d body = %s", rec.Code, rec.Body.String())
	}
	rec = requestJSON(t, s, http.MethodDelete, "/admin/api/v1/apps/17349", nil, mod)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("mod delete app status = %d body = %s", rec.Code, rec.Body.String())
	}
	rec = postJSON(t, s, "/admin/api/v1/admins", map[string]any{
		"username": "evil", "password": "evil-pass-1", "role": "super",
	}, mod)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("mod create admin status = %d body = %s", rec.Code, rec.Body.String())
	}

	rec = getJSON(t, s, "/admin/api/v1/admins", super)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"username":"mod"`) {
		t.Fatalf("super list admins status = %d body = %s", rec.Code, rec.Body.String())
	}
}

func TestDisableSubAdminKillsSession(t *testing.T) {
	s, ms, _ := newTestServer(t)
	super := login(t, s, "admin", "secret-pass")
	rec := postJSON(t, s, "/admin/api/v1/admins", map[string]any{
		"username": "mod", "password": "mod-pass-1", "role": "admin",
	}, super)
	if rec.Code != http.StatusOK {
		t.Fatalf("create status = %d body = %s", rec.Code, rec.Body.String())
	}
	acct, err := ms.AdminByUsername(context.Background(), "mod")
	if err != nil {
		t.Fatal(err)
	}
	mod := login(t, s, "mod", "mod-pass-1")

	rec = putJSON(t, s, "/admin/api/v1/admins/"+strconv.FormatInt(acct.ID, 10), map[string]any{
		"disabled": true,
	}, super)
	if rec.Code != http.StatusOK {
		t.Fatalf("disable status = %d body = %s", rec.Code, rec.Body.String())
	}
	if me := getJSON(t, s, "/admin/api/v1/auth/me", mod); me.Code != http.StatusUnauthorized {
		t.Fatalf("disabled session me status = %d", me.Code)
	}
}

func TestAdminValidationAndSelfProtection(t *testing.T) {
	s, _, _ := newTestServer(t)
	super := login(t, s, "admin", "secret-pass")

	rec := postJSON(t, s, "/admin/api/v1/admins", map[string]any{
		"username": "x", "password": "password-1", "role": "admin",
	}, super)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("short username status = %d body = %s", rec.Code, rec.Body.String())
	}
	rec = postJSON(t, s, "/admin/api/v1/admins", map[string]any{
		"username": "mod", "password": "password-1", "role": "admin",
		"permissions": map[string]any{"users": map[string]bool{"read": false, "write": true}},
	}, super)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad permission status = %d body = %s", rec.Code, rec.Body.String())
	}

	acct, err := s.store.AdminByUsername(context.Background(), "admin")
	if err != nil {
		t.Fatal(err)
	}
	rec = putJSON(t, s, "/admin/api/v1/admins/"+strconv.FormatInt(acct.ID, 10), map[string]any{
		"role": "admin",
	}, super)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "不能禁用自己") {
		t.Fatalf("self demote status = %d body = %s", rec.Code, rec.Body.String())
	}
	req := httptest.NewRequest(http.MethodDelete, "/admin/api/v1/admins/"+strconv.FormatInt(acct.ID, 10), nil)
	req.Header.Set("Authorization", "Bearer "+super)
	del := httptest.NewRecorder()
	s.Handler().ServeHTTP(del, req)
	if del.Code != http.StatusBadRequest || !strings.Contains(del.Body.String(), "不能删除自己") {
		t.Fatalf("self delete status = %d body = %s", del.Code, del.Body.String())
	}
}

func TestProtectedRouteRequiresToken(t *testing.T) {
	s, _, _ := newTestServer(t)
	rec := getJSON(t, s, "/admin/api/v1/auth/me", "")
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d", rec.Code)
	}
}

func TestServesAdminWeb(t *testing.T) {
	s, _, dir := newTestServer(t)
	rec := getJSON(t, s, "/admin/", "")
	if rec.Code != http.StatusOK || rec.Body.String() != "admin-index" {
		t.Fatalf("index status = %d body = %q", rec.Code, rec.Body.String())
	}
	if err := os.MkdirAll(filepath.Join(dir, "assets"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "assets", "a.js"), []byte("js"), 0o644); err != nil {
		t.Fatal(err)
	}
	rec = getJSON(t, s, "/admin/assets/a.js", "")
	if rec.Code != http.StatusOK || rec.Body.String() != "js" {
		t.Fatalf("asset status = %d body = %q", rec.Code, rec.Body.String())
	}
}
