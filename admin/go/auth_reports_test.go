package admin

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/url"
	"testing"
	"time"

	"golang.org/x/crypto/bcrypt"

	"github.com/Monster-Box/Baigram/database"
)

func TestAuthDeliveryReportsEndpointRequiresPermissionAndSearches(t *testing.T) {
	st := openAdminTestStore(t)
	s, ms := newUsersTestServer(t, st, &fakeRevoker{})
	super := login(t, s, "admin", "secret-pass")
	ctx := context.Background()

	u, err := st.CreateUser(ctx, randomPhone(t, "+86156"), "Report"+randomKeyHex(t)[:6], "User"+randomKeyHex(t)[:6])
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_delivery_reports WHERE issued_user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)
	})
	authKey := randomKeyHex(t) + randomKeyHex(t)
	phoneHash := sha256.Sum256([]byte("8615600000000"))
	codeHash := sha256.Sum256([]byte("code-hash-" + randomKeyHex(t)))
	if _, _, err := st.CreateAuthDeliveryReport(ctx, database.AuthDeliveryReport{
		AuthKeyID: authKey, SessionID: 77, ClientType: "desktop",
		PhoneHash: hex.EncodeToString(phoneHash[:]), CodeHash: hex.EncodeToString(codeHash[:]),
		IssuedUserID: u.ID, Channel: "device", MNC: "46000", CreatedAt: time.Now(),
	}); err != nil {
		t.Fatalf("create report: %v", err)
	}

	if rec := getJSON(t, s, "/admin/api/v1/auth-delivery-reports", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("no token status = %d body = %s", rec.Code, rec.Body.String())
	}
	bcryptHash, err := bcrypt.GenerateFromPassword([]byte("mod-pass-1"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	for _, acct := range []*Account{
		{Username: "noreports", PasswordHash: string(bcryptHash), Role: "admin", Permissions: `{"users":{"read":true}}`},
		{Username: "reportread", PasswordHash: string(bcryptHash), Role: "admin", Permissions: `{"auth_reports":{"read":true}}`},
	} {
		if err := ms.CreateAdmin(ctx, acct); err != nil {
			t.Fatalf("create admin %s: %v", acct.Username, err)
		}
	}
	if rec := getJSON(t, s, "/admin/api/v1/auth-delivery-reports", login(t, s, "noreports", "mod-pass-1")); rec.Code != http.StatusForbidden {
		t.Fatalf("noreports status = %d body = %s", rec.Code, rec.Body.String())
	}
	reader := login(t, s, "reportread", "mod-pass-1")
	for _, query := range []string{"", u.Username, authKey, "46000"} {
		rec := getJSON(t, s, "/admin/api/v1/auth-delivery-reports?q="+url.QueryEscape(query), reader)
		if rec.Code != http.StatusOK {
			t.Fatalf("q=%s status = %d body = %s", query, rec.Code, rec.Body.String())
		}
		var body struct {
			Items []adminAuthDeliveryReportItem `json:"items"`
			Total int                           `json:"total"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("q=%s json: %v", query, err)
		}
		if body.Total < 1 || len(body.Items) == 0 {
			t.Fatalf("q=%s body = %s", query, rec.Body.String())
		}
		found := false
		for _, it := range body.Items {
			if it.AuthKeyID == authKey {
				found = true
				if it.SessionID != 77 || it.ClientType != "desktop" || it.Channel != "device" ||
					it.MNC != "46000" || it.IssuedUserID != u.ID || it.IssuedUsername != u.Username ||
					it.CreatedAt == "-" || len(it.PhoneHash) != 64 || len(it.CodeHash) != 64 {
					t.Fatalf("q=%s item = %+v", query, it)
				}
			}
		}
		if !found {
			t.Fatalf("q=%s report not found in %s", query, rec.Body.String())
		}
	}

	rec := getJSON(t, s, "/admin/api/v1/permissions", super)
	if rec.Code != http.StatusOK {
		t.Fatalf("permissions status = %d", rec.Code)
	}
	var perms struct {
		Items []permissionModule `json:"items"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &perms); err != nil {
		t.Fatalf("permissions json: %v", err)
	}
	foundModule := false
	for _, m := range perms.Items {
		if m.Key == "auth_reports" {
			foundModule = true
		}
	}
	if !foundModule {
		t.Fatalf("permissions missing auth_reports: %+v", perms.Items)
	}
}
