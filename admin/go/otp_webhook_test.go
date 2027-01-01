package admin

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/Monster-Box/Baigram/otpdelivery"
)

func TestOTPWebhookAdmin(t *testing.T) {
	cfg := testStoreConfig()
	if !strings.HasSuffix(os.Getenv("MYSQL_TEST_DATABASE"), "_test") ||
		!net.ParseIP(cfg.MySQLHost).IsLoopback() || !net.ParseIP(cfg.RedisHost).IsLoopback() ||
		os.Getenv("MYSQL_PORT") == "" || os.Getenv("REDIS_PORT") == "" {
		t.Skip("requires explicit isolated loopback test stores")
	}
	st := openAdminTestStore(t)
	ctx := t.Context()
	initial, err := st.OTPWebhook(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if initial.Revision != 0 || initial.Enabled || initial.Secret != "" || initial.URL != "" {
		t.Skip("requires a fresh test database without configured routes")
	}
	s, admins := newUsersTestServer(t, st, &fakeRevoker{})
	super := login(t, s, "admin", "secret-pass")
	session := func(name, grants string) string {
		t.Helper()
		account := &Account{Username: name, Role: "admin", Permissions: grants}
		if err := admins.CreateAdmin(ctx, account); err != nil {
			t.Fatal(err)
		}
		return s.newSession(account.ID)
	}
	reader := session("reader", `{"otp_webhook":{"read":true}}`)
	writer := session("writer", `{"otp_webhook":{"read":true,"write":true}}`)
	reports := session("reports", `{"auth_reports":{"read":true,"write":true}}`)
	const path = "/admin/api/v1/otp-webhook"
	const endpoint = "https://mail.example.test/v1/otp"
	const secret = "test-signing-key-only"
	check := func(rec *httptest.ResponseRecorder, code int) {
		t.Helper()
		body := rec.Body.String()
		if rec.Code != code || rec.Header().Get("Cache-Control") != "no-store" ||
			strings.Contains(body, secret) || strings.Contains(body, `"secret":`) || strings.Contains(body, "private-token") {
			t.Fatalf("unexpected or unredacted response, status %d, expected %d", rec.Code, code)
		}
	}
	check(getJSON(t, s, path, ""), http.StatusUnauthorized)
	check(getJSON(t, s, path, reports), http.StatusForbidden)
	check(getJSON(t, s, path, reader), http.StatusOK)
	if rec := getJSON(t, s, "/admin/api/v1/permissions", super); !strings.Contains(rec.Body.String(), `"otp_webhook"`) {
		t.Fatal("webhook grants not available in admin permissions")
	}
	save := M{"url": endpoint, "enabled": true, "secret": secret, "timeout_seconds": 7, "revision": 0}
	check(putJSON(t, s, path, save, reader), http.StatusForbidden)
	check(putJSON(t, s, path, save, reports), http.StatusForbidden)
	check(putJSON(t, s, path, save, ""), http.StatusUnauthorized)
	check(postJSON(t, s, path, save, super), http.StatusMethodNotAllowed)
	for _, invalid := range []M{
		{"url": "https://127.0.0.1/private-token"}, {"url": endpoint + "?secret=private-token"},
		{"url": ""}, {"timeout_seconds": 61}, {"secret": strings.Repeat("x", 513)},
		{"clear_secret": true}, {"enabled": nil}, {"revision": nil}, {"unexpected": 1},
	} {
		bad := M{}
		for k, v := range save {
			bad[k] = v
		}
		for k, v := range invalid {
			bad[k] = v
		}
		check(putJSON(t, s, path, bad, super), http.StatusBadRequest)
	}

	smtp, err := otpdelivery.New(func(key, def string) string {
		switch key {
		case "SMTP_HOST":
			return "smtp.example.test"
		case "SMTP_FROM":
			return "otp@example.test"
		}
		return def
	})
	if err != nil || smtp == nil {
		t.Fatal("missing SMTP fixture")
	}
	// Use the same loader as the running server. No actual network calls.
	load := st.OTPWebhook
	route := func(wantSMTP bool) {
		t.Helper()
		sender, err := otpdelivery.Resolve(ctx, smtp, load)
		if err != nil || sender == nil || (sender == smtp) != wantSMTP {
			t.Fatal("active route did not follow committed settings")
		}
	}
	route(true)
	check(putJSON(t, s, path, save, writer), http.StatusOK)
	route(false)
	check(putJSON(t, s, path, save, super), http.StatusConflict)
	save["revision"], save["secret"], save["timeout_seconds"] = 1, "", 12
	check(putJSON(t, s, path, save, writer), http.StatusOK)
	current, err := load(ctx)
	if err != nil || current.Secret != secret || current.Revision != 2 || current.TimeoutSeconds != 12 || !current.Enabled {
		t.Fatal("empty key did not preserve committed signing settings")
	}
	// A newly created server must see the same settings without any in-memory cache.
	other, _ := newUsersTestServer(t, st, &fakeRevoker{})
	read := getJSON(t, other, path, login(t, other, "admin", "secret-pass"))
	check(read, http.StatusOK)
	var view struct {
		SecretConfigured bool   `json:"secret_configured"`
		URL              string `json:"url"`
		Revision         int64  `json:"revision"`
	}
	if json.Unmarshal(read.Body.Bytes(), &view) != nil || !view.SecretConfigured || view.URL != endpoint || view.Revision != 2 {
		t.Fatal("read view did not reflect persisted configuration")
	}
	save["revision"], save["secret"] = 2, secret+"-new"
	check(putJSON(t, s, path, save, super), http.StatusOK)
	if current, err := load(ctx); err != nil || current.Secret != secret+"-new" {
		t.Fatal("signing key was not rotated")
	}
	save["revision"], save["secret"], save["enabled"] = 3, "", false
	check(putJSON(t, s, path, save, writer), http.StatusOK)
	route(true)
	if sender, err := otpdelivery.Resolve(ctx, nil, load); err != nil || sender != nil {
		t.Fatal("disabled route without SMTP should have no sender")
	}
	save["revision"], save["clear_secret"] = 4, true
	check(putJSON(t, s, path, save, writer), http.StatusOK)
	read = getJSON(t, s, path, reader)
	check(read, http.StatusOK)
	if json.Unmarshal(read.Body.Bytes(), &view) != nil || view.SecretConfigured {
		t.Fatal("cleared key still present in configuration status")
	}
	if current, err := load(ctx); err != nil || current.Secret != "" || current.Enabled || current.Revision != 5 {
		t.Fatal("explicit clear was not persisted")
	}
	var changes, sensitive int
	err = st.DB.QueryRowContext(ctx, `SELECT COUNT(*),COALESCE(SUM(detail LIKE ? OR detail LIKE ?),0)
		FROM admin_audit_logs WHERE action='otp_webhook.update'`, "%"+secret+"%", "%"+endpoint+"%").Scan(&changes, &sensitive)
	if err != nil || changes != 5 || sensitive != 0 {
		t.Fatal("unexpected audit entries or secret disclosure")
	}
}
