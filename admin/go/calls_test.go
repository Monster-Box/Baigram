package admin

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"golang.org/x/crypto/bcrypt"

	"github.com/Monster-Box/Baigram/database"
)

func TestCallRatingsEndpointRequiresPermissionAndSearches(t *testing.T) {
	st := openAdminTestStore(t)
	s, ms := newUsersTestServer(t, st, &fakeRevoker{})
	super := login(t, s, "admin", "secret-pass")
	ctx := context.Background()

	u, err := st.CreateUser(ctx, randomPhone(t, "+86158"), "Caller"+randomKeyHex(t)[:6], "Rate"+randomKeyHex(t)[:6])
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM call_ratings WHERE user_id=? OR peer_id=?`, u.ID, u.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)
	})
	peer, err := st.CreateUser(ctx, randomPhone(t, "+86157"), "Peer"+randomKeyHex(t)[:6], "Other"+randomKeyHex(t)[:6])
	if err != nil {
		t.Fatalf("create peer: %v", err)
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM call_ratings WHERE user_id=? OR peer_id=?`, peer.ID, peer.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, peer.ID)
	})

	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		t.Fatal(err)
	}
	callID := int64(binary.BigEndian.Uint64(raw[:])>>1) | (1 << 55)
	comment := "unique-comment-" + randomKeyHex(t)[:8]
	if err := st.SaveCallRating(ctx, database.CallRating{
		CallID: callID, UserID: u.ID, PeerID: peer.ID, Rating: 4, Comment: comment,
		Video: true, Duration: 33, CallDate: 1700000000,
	}); err != nil {
		t.Fatalf("save rating: %v", err)
	}

	if rec := getJSON(t, s, "/admin/api/v1/call-ratings", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("no token status = %d body = %s", rec.Code, rec.Body.String())
	}

	bcryptHash, err := bcrypt.GenerateFromPassword([]byte("mod-pass-1"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	for _, acct := range []*Account{
		{Username: "nocalls", PasswordHash: string(bcryptHash), Role: "admin", Permissions: `{"users":{"read":true}}`},
		{Username: "callread", PasswordHash: string(bcryptHash), Role: "admin", Permissions: `{"calls":{"read":true}}`},
	} {
		if err := ms.CreateAdmin(ctx, acct); err != nil {
			t.Fatalf("create admin %s: %v", acct.Username, err)
		}
	}
	if rec := getJSON(t, s, "/admin/api/v1/call-ratings", login(t, s, "nocalls", "mod-pass-1")); rec.Code != http.StatusForbidden {
		t.Fatalf("nocalls status = %d body = %s", rec.Code, rec.Body.String())
	}
	reader := login(t, s, "callread", "mod-pass-1")

	callIDText := strconv.FormatInt(callID, 10)
	for _, query := range []string{comment, u.FirstName, u.LastName, u.Phone, peer.FirstName, callIDText} {
		rec := getJSON(t, s, "/admin/api/v1/call-ratings?q="+url.QueryEscape(query), reader)
		if rec.Code != http.StatusOK {
			t.Fatalf("q=%s status = %d body = %s", query, rec.Code, rec.Body.String())
		}
		var body struct {
			Items []adminCallRatingItem `json:"items"`
			Total int                   `json:"total"`
			Avg   float64               `json:"average"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("q=%s json: %v", query, err)
		}
		if body.Total != 1 || body.Avg != 4 || len(body.Items) != 1 {
			t.Fatalf("q=%s body = %s", query, rec.Body.String())
		}
		it := body.Items[0]
		if it.CallID != callIDText || it.UserID != u.ID || it.PeerID != peer.ID || it.Rating != 4 ||
			it.Comment != comment || !it.Video || it.Duration != 33 || it.CallDate == "-" {
			t.Fatalf("q=%s item = %+v", query, it)
		}
	}

	if rec := getJSON(t, s, "/admin/api/v1/call-ratings?limit=100", super); rec.Code != http.StatusOK {
		t.Fatalf("super limit=100 status = %d body = %s", rec.Code, rec.Body.String())
	}
	if rec := getJSON(t, s, "/admin/api/v1/call-ratings?q="+strings.Repeat("x", 200), reader); rec.Code != http.StatusOK {
		t.Fatalf("long q status = %d body = %s", rec.Code, rec.Body.String())
	}
	if _, err := st.AdminListCallRatings(ctx, "bad\xff", 10, 0); err != nil {
		t.Fatalf("invalid utf8 q: %v", err)
	}
	if items, err := st.AdminListCallRatings(ctx, "\xff", 10, 0); err != nil || len(items) != 0 {
		t.Fatalf("all invalid utf8 q items=%d err=%v", len(items), err)
	}
	if count, _, err := st.AdminCallRatingStats(ctx, "\xff"); err != nil || count != 0 {
		t.Fatalf("all invalid utf8 stats count=%d err=%v", count, err)
	}
	if items, err := st.AdminSearchUsers(ctx, "\xff", 10, 0); err != nil || len(items) != 0 {
		t.Fatalf("all invalid utf8 user q items=%d err=%v", len(items), err)
	}

	pageUser, err := st.CreateUser(ctx, randomPhone(t, "+86156"), "Page"+randomKeyHex(t)[:6], "User"+randomKeyHex(t)[:6])
	if err != nil {
		t.Fatalf("create page user: %v", err)
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM call_ratings WHERE user_id=?`, pageUser.ID)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, pageUser.ID)
	})
	prefix := "pagetest-" + randomKeyHex(t)[:8]
	if err := st.SaveCallRating(ctx, database.CallRating{
		CallID: callID + 200000, UserID: pageUser.ID, PeerID: peer.ID, Rating: 5,
		Comment: strings.Repeat("a", 128) + "tail", CallDate: 1700000000,
	}); err != nil {
		t.Fatalf("save truncation rating: %v", err)
	}
	rec := getJSON(t, s, "/admin/api/v1/call-ratings?q="+strings.Repeat("a", 128)+"zzz", reader)
	if rec.Code != http.StatusOK {
		t.Fatalf("truncate q status = %d body = %s", rec.Code, rec.Body.String())
	}
	var truncBody struct {
		Items []adminCallRatingItem `json:"items"`
		Total int                   `json:"total"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &truncBody); err != nil {
		t.Fatal(err)
	}
	if truncBody.Total != 1 || len(truncBody.Items) != 1 {
		t.Fatalf("truncate q body = %s", rec.Body.String())
	}
	for i := 0; i < 105; i++ {
		if err := st.SaveCallRating(ctx, database.CallRating{
			CallID: callID + int64(i) + 1, UserID: pageUser.ID, PeerID: peer.ID, Rating: 5,
			Comment: fmt.Sprintf("%s-%03d", prefix, i), CallDate: 1700000000,
		}); err != nil {
			t.Fatalf("save page rating %d: %v", i, err)
		}
	}
	rec = getJSON(t, s, "/admin/api/v1/call-ratings?limit=100&q="+url.QueryEscape(prefix), reader)
	if rec.Code != http.StatusOK {
		t.Fatalf("page1 status = %d body = %s", rec.Code, rec.Body.String())
	}
	var pageBody struct {
		Items   []adminCallRatingItem `json:"items"`
		HasMore bool                  `json:"has_more"`
		Total   int                   `json:"total"`
		Average float64               `json:"average"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &pageBody); err != nil {
		t.Fatal(err)
	}
	if len(pageBody.Items) != 100 || !pageBody.HasMore || pageBody.Total != 105 {
		t.Fatalf("page1 items=%d has_more=%v total=%d", len(pageBody.Items), pageBody.HasMore, pageBody.Total)
	}
	rec = getJSON(t, s, "/admin/api/v1/call-ratings?limit=100&offset=100&q="+url.QueryEscape(prefix), reader)
	if rec.Code != http.StatusOK {
		t.Fatalf("page2 status = %d body = %s", rec.Code, rec.Body.String())
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &pageBody); err != nil {
		t.Fatal(err)
	}
	if len(pageBody.Items) != 5 || pageBody.HasMore {
		t.Fatalf("page2 items=%d has_more=%v", len(pageBody.Items), pageBody.HasMore)
	}
	rec = getJSON(t, s, "/admin/api/v1/call-ratings?offset=100001&q="+url.QueryEscape(prefix), reader)
	if rec.Code != http.StatusOK {
		t.Fatalf("offset cap status = %d body = %s", rec.Code, rec.Body.String())
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &pageBody); err != nil {
		t.Fatal(err)
	}
	if len(pageBody.Items) != 0 || pageBody.HasMore || pageBody.Total != 0 || pageBody.Average != 0 {
		t.Fatalf("offset cap items=%d has_more=%v total=%d avg=%v", len(pageBody.Items), pageBody.HasMore, pageBody.Total, pageBody.Average)
	}
}
