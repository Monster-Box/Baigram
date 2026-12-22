package admin

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"golang.org/x/crypto/bcrypt"

	"github.com/Monster-Box/Baigram/database"
)

func randomKeyHex(t *testing.T) string {
	t.Helper()
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("rand: %v", err)
	}
	return hex.EncodeToString(b[:])
}

func randomPhone(t *testing.T, prefix string) string {
	t.Helper()
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("rand: %v", err)
	}
	return fmt.Sprintf(prefix+"%08d", binary.LittleEndian.Uint32(b[:])%100000000)
}

type fakeRevoker struct {
	hashes []int64
	except []int64
	keep   []string
}

func (f *fakeRevoker) AdminRevokeAuthorizationByHash(ctx context.Context, userID, hash int64) error {
	f.hashes = append(f.hashes, hash)
	return nil
}

func (f *fakeRevoker) AdminRevokeAuthorizationsExcept(ctx context.Context, userID int64, keepKeyHex string) error {
	f.except = append(f.except, userID)
	f.keep = append(f.keep, keepKeyHex)
	return nil
}

func openAdminTestStore(t *testing.T) *database.Store {
	t.Helper()
	st, err := database.Open(testStoreConfig())
	if err != nil {
		t.Skipf("local mysql/redis not available: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func newUsersTestServer(t *testing.T, st *database.Store, rv AuthorizationRevoker) (*Server, *memStore) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "index.html"), []byte("admin-index"), 0o644); err != nil {
		t.Fatal(err)
	}
	ms := newMemStore()
	s, err := New(Config{
		Username: "admin", Password: "secret-pass",
		WebDir: dir, Store: ms, Data: st, Revoker: rv,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Bootstrap(context.Background()); err != nil {
		t.Fatal(err)
	}
	return s, ms
}

func TestUsersEndpointsRequirePermission(t *testing.T) {
	st := openAdminTestStore(t)
	s, ms := newUsersTestServer(t, st, &fakeRevoker{})
	super := login(t, s, "admin", "secret-pass")
	ctx := context.Background()

	bcryptHash, err := bcrypt.GenerateFromPassword([]byte("mod-pass-1"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	for _, acct := range []*Account{
		{Username: "mod", PasswordHash: string(bcryptHash), Role: "admin", Permissions: "{}"},
		{Username: "modwrite", PasswordHash: string(bcryptHash), Role: "admin",
			Permissions: `{"users":{"read":false,"write":true}}`},
		{Username: "modread", PasswordHash: string(bcryptHash), Role: "admin",
			Permissions: `{"users":{"read":true,"write":false}}`},
	} {
		if err := ms.CreateAdmin(ctx, acct); err != nil {
			t.Fatalf("create admin %s: %v", acct.Username, err)
		}
	}

	for _, name := range []string{"mod", "modwrite"} {
		tok := login(t, s, name, "mod-pass-1")
		if rec := getJSON(t, s, "/admin/api/v1/users", tok); rec.Code != http.StatusForbidden {
			t.Fatalf("%s users status = %d body = %s", name, rec.Code, rec.Body.String())
		}
	}
	//只读管理员可以看, 不能撤销
	readOnly := login(t, s, "modread", "mod-pass-1")
	if rec := getJSON(t, s, "/admin/api/v1/users", readOnly); rec.Code != http.StatusOK {
		t.Fatalf("read-only users status = %d body = %s", rec.Code, rec.Body.String())
	}
	rec := postJSON(t, s, "/admin/api/v1/users/1/authorizations/revoke",
		map[string]any{"all": true}, readOnly)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("read-only revoke status = %d, want 403", rec.Code)
	}
	if rec := getJSON(t, s, "/admin/api/v1/users", super); rec.Code != http.StatusOK {
		t.Fatalf("super users status = %d body = %s", rec.Code, rec.Body.String())
	}
}

func TestUsersListAndDetail(t *testing.T) {
	st := openAdminTestStore(t)
	s, _ := newUsersTestServer(t, st, &fakeRevoker{})
	super := login(t, s, "admin", "secret-pass")
	ctx := context.Background()

	phone := randomPhone(t, "+86159")
	firstName := "F" + randomKeyHex(t)[:6]
	lastName := "L" + randomKeyHex(t)[:6]
	u, err := st.CreateUser(ctx, phone, firstName, lastName)
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	keyHex := randomKeyHex(t)
	hash, err := st.UpsertAuthorization(ctx, database.Authorization{
		AuthKeyID: keyHex, UserID: u.ID, DeviceModel: "Pixel", Platform: "Android", IP: "10.0.0.9",
	})
	if err != nil {
		t.Fatalf("upsert authorization: %v", err)
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM revoked_auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM authorizations WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM admin_audit_logs WHERE target_user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)
	})

	rec := getJSON(t, s, "/admin/api/v1/users", super)
	if rec.Code != http.StatusOK {
		t.Fatalf("empty list status = %d body = %s", rec.Code, rec.Body.String())
	}
	var emptyList struct {
		Items   []adminUserItem `json:"items"`
		HasMore bool            `json:"has_more"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &emptyList); err != nil || len(emptyList.Items) != 0 || emptyList.HasMore {
		t.Fatalf("empty list body = %s", rec.Body.String())
	}

	for _, query := range []string{phone, fmt.Sprintf("%d", u.ID), firstName, lastName} {
		rec = getJSON(t, s, "/admin/api/v1/users?q="+url.QueryEscape(query), super)
		if rec.Code != http.StatusOK {
			t.Fatalf("list q=%s status = %d body = %s", query, rec.Code, rec.Body.String())
		}
		var list struct {
			Items []adminUserItem `json:"items"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
			t.Fatalf("list q=%s json: %v", query, err)
		}
		found := false
		for _, it := range list.Items {
			if it.ID == u.ID {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("list q=%s body = %s", query, rec.Body.String())
		}
	}
	rec = getJSON(t, s, "/admin/api/v1/users?q="+url.QueryEscape(phone)+"&offset=100001", super)
	if rec.Code != http.StatusOK {
		t.Fatalf("offset cap status = %d body = %s", rec.Code, rec.Body.String())
	}
	var capList struct {
		Items   []adminUserItem `json:"items"`
		HasMore bool            `json:"has_more"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &capList); err != nil || len(capList.Items) != 0 || capList.HasMore {
		t.Fatalf("offset cap body = %s", rec.Body.String())
	}

	rec = getJSON(t, s, fmt.Sprintf("/admin/api/v1/users/%d", u.ID), super)
	if rec.Code != http.StatusOK {
		t.Fatalf("detail status = %d body = %s", rec.Code, rec.Body.String())
	}
	var detail struct {
		User           adminUserItem            `json:"user"`
		Authorizations []adminAuthorizationItem `json:"authorizations"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &detail); err != nil {
		t.Fatalf("detail json: %v", err)
	}
	if len(detail.Authorizations) != 1 {
		t.Fatalf("authorizations = %+v", detail.Authorizations)
	}
	got := detail.Authorizations[0]
	if got.Hash != fmt.Sprintf("%d", hash) {
		t.Fatalf("hash = %q, want string %d", got.Hash, hash)
	}
	if got.DeviceModel != "Pixel" || got.Platform != "Android" || got.IP != "10.0.0.9" {
		t.Fatalf("authorization item = %+v", got)
	}
}

func TestRevokeAuthorizationValidationAndCalls(t *testing.T) {
	st := openAdminTestStore(t)
	rv := &fakeRevoker{}
	s, _ := newUsersTestServer(t, st, rv)
	super := login(t, s, "admin", "secret-pass")
	ctx := context.Background()

	phone := randomPhone(t, "+86158")
	u, err := st.CreateUser(ctx, phone, "Revoke", "Target")
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	keyHex := randomKeyHex(t)
	hash, err := st.UpsertAuthorization(ctx, database.Authorization{AuthKeyID: keyHex, UserID: u.ID})
	if err != nil {
		t.Fatalf("upsert authorization: %v", err)
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM revoked_auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM authorizations WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM admin_audit_logs WHERE target_user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)
	})
	path := fmt.Sprintf("/admin/api/v1/users/%d/authorizations/revoke", u.ID)

	cases := []struct {
		body map[string]any
		code int
		msg  string
	}{
		{map[string]any{}, http.StatusBadRequest, "hash 必填"},
		{map[string]any{"hash": "0"}, http.StatusBadRequest, "hash 非法"},
		{map[string]any{"hash": "abc"}, http.StatusBadRequest, "hash 非法"},
		{map[string]any{"all": true, "keep_hash": "999"}, http.StatusBadRequest, "keep_hash 不存在"},
		{map[string]any{"all": true, "hash": "123"}, http.StatusBadRequest, "hash 与 all 不能同时指定"},
	}
	for _, tc := range cases {
		rec := postJSON(t, s, path, tc.body, super)
		if rec.Code != tc.code {
			t.Fatalf("body %v status = %d, want %d (%s)", tc.body, rec.Code, tc.code, rec.Body.String())
		}
		if tc.msg != "" && !strings.Contains(rec.Body.String(), tc.msg) {
			t.Fatalf("body %v response = %s, want message %q", tc.body, rec.Body.String(), tc.msg)
		}
	}
	if len(rv.hashes) != 0 || len(rv.except) != 0 {
		t.Fatal("invalid requests reached the revoker")
	}

	rec := postJSON(t, s, path, map[string]any{"hash": fmt.Sprintf("%d", hash)}, super)
	if rec.Code != http.StatusOK || len(rv.hashes) != 1 || rv.hashes[0] != hash {
		t.Fatalf("revoke one status = %d calls = %v body = %s", rec.Code, rv.hashes, rec.Body.String())
	}

	rec = postJSON(t, s, path, map[string]any{"all": true, "keep_hash": fmt.Sprintf("%d", hash)}, super)
	if rec.Code != http.StatusOK || len(rv.except) != 1 || rv.keep[0] != keyHex {
		t.Fatalf("revoke all status = %d keep = %v", rec.Code, rv.keep)
	}

	rec = postJSON(t, s, path, map[string]any{"all": true, "keep_hash": ""}, super)
	if rec.Code != http.StatusOK || len(rv.except) != 2 || rv.keep[1] != "" {
		t.Fatalf("revoke all without keep status = %d keep = %v", rec.Code, rv.keep)
	}

	rec = postJSON(t, s, path, map[string]any{"dry_run": true, "hash": fmt.Sprintf("%d", hash)}, super)
	if rec.Code != http.StatusOK || len(rv.hashes) != 1 || len(rv.except) != 2 {
		t.Fatalf("dry run mutated revoker: %v %v", rv.hashes, rv.except)
	}
	var dry struct {
		DryRun bool `json:"dry_run"`
		Count  int  `json:"count"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &dry); err != nil || !dry.DryRun || dry.Count != 1 {
		t.Fatalf("dry run response = %s", rec.Body.String())
	}

	before := len(rv.hashes)
	rec = postJSON(t, s, path, map[string]any{
		"hash": fmt.Sprintf("%d", hash), "command_id": "idem-1",
	}, super)
	if rec.Code != http.StatusOK || len(rv.hashes) != before+1 {
		t.Fatalf("idempotent revoke status = %d calls = %v", rec.Code, rv.hashes)
	}
	rec = postJSON(t, s, path, map[string]any{
		"hash": fmt.Sprintf("%d", hash), "command_id": "idem-1",
	}, super)
	if rec.Code != http.StatusOK || len(rv.hashes) != before+1 {
		t.Fatalf("replayed command revoked twice: %v", rv.hashes)
	}
	//同一 command_id 换目标/模式必须报冲突, 不能回放
	rec = postJSON(t, s, path, map[string]any{"all": true, "command_id": "idem-1"}, super)
	if rec.Code != http.StatusBadRequest || len(rv.except) != 2 {
		t.Fatalf("command_id reuse status = %d except = %v", rec.Code, rv.except)
	}

	var audits int
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM admin_audit_logs WHERE target_user_id=? AND action IN ('revoke_one','revoke_all')`,
		u.ID).Scan(&audits); err != nil {
		t.Fatalf("count audits: %v", err)
	}
	if audits != 4 {
		t.Fatalf("audit rows = %d, want 4", audits)
	}
}

func testEnv(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func testEnvInt(name string, fallback int) int {
	v := os.Getenv(name)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func testStoreConfig() database.Config {
	return database.Config{
		MySQLHost:     testEnv("MYSQL_HOST", "127.0.0.1"),
		MySQLPort:     testEnvInt("MYSQL_PORT", 3306),
		MySQLUser:     testEnv("MYSQL_USER", "root"),
		MySQLPassword: os.Getenv("MYSQL_PASSWORD"),
		MySQLDatabase: testEnv("MYSQL_TEST_DATABASE", testEnv("MYSQL_DATABASE", "baigram_test")),
		RedisHost:     testEnv("REDIS_HOST", "127.0.0.1"),
		RedisPort:     testEnvInt("REDIS_PORT", 6380),
		RedisPassword: os.Getenv("REDIS_PASSWORD"),
		RedisDB:       testEnvInt("REDIS_DB", 9),
	}
}

func TestSetUserPremiumEndpoint(t *testing.T) {
	st := openAdminTestStore(t)
	s, ms := newUsersTestServer(t, st, &fakeRevoker{})
	super := login(t, s, "admin", "secret-pass")
	ctx := context.Background()

	u, err := st.CreateUser(ctx, randomPhone(t, "+86158"), "Premium", "User")
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM admin_audit_logs WHERE target_user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)
	})

	path := fmt.Sprintf("/admin/api/v1/users/%d/premium", u.ID)
	rec := postJSON(t, s, path, M{"premium": true}, super)
	if rec.Code != http.StatusOK {
		t.Fatalf("grant premium status = %d body = %s", rec.Code, rec.Body.String())
	}
	got, err := st.GetUserByID(ctx, u.ID)
	if err != nil || !got.Premium {
		t.Fatalf("granted premium=%v err=%v", got.Premium, err)
	}
	rec = getJSON(t, s, fmt.Sprintf("/admin/api/v1/users/%d", u.ID), super)
	var detail struct {
		User adminUserItem `json:"user"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &detail); err != nil || !detail.User.Premium {
		t.Fatalf("detail premium=%v body=%s", detail.User.Premium, rec.Body.String())
	}
	rec = postJSON(t, s, path, M{"premium": false}, super)
	if rec.Code != http.StatusOK {
		t.Fatalf("revoke premium status = %d body = %s", rec.Code, rec.Body.String())
	}
	got, err = st.GetUserByID(ctx, u.ID)
	if err != nil || got.Premium {
		t.Fatalf("revoked premium=%v err=%v", got.Premium, err)
	}

	if rec = postJSON(t, s, path, M{"premium": "yes"}, super); rec.Code != http.StatusBadRequest {
		t.Fatalf("bad premium body status = %d body = %s", rec.Code, rec.Body.String())
	}
	if rec = postJSON(t, s, "/admin/api/v1/users/999999999/premium", M{"premium": true}, super); rec.Code != http.StatusNotFound {
		t.Fatalf("missing user status = %d body = %s", rec.Code, rec.Body.String())
	}

	bcryptHash, err := bcrypt.GenerateFromPassword([]byte("read-only-pass"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	if err := ms.CreateAdmin(ctx, &Account{
		Username: "readonly", PasswordHash: string(bcryptHash), Role: "admin",
		Permissions: `{"users":{"read":true,"write":false}}`,
	}); err != nil {
		t.Fatalf("create read-only admin: %v", err)
	}
	readOnly := login(t, s, "readonly", "read-only-pass")
	if rec = postJSON(t, s, path, M{"premium": true}, readOnly); rec.Code != http.StatusForbidden {
		t.Fatalf("read-only admin premium status = %d body = %s", rec.Code, rec.Body.String())
	}
}
