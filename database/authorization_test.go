package database

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func randomPhoneSuffix(t *testing.T) string {
	t.Helper()
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("rand: %v", err)
	}
	return fmt.Sprintf("%08d", binary.LittleEndian.Uint32(b[:])%100000000)
}

func authTestUser(t *testing.T, st *Store) *User {
	t.Helper()
	ctx := context.Background()
	phone := "+86137" + randomPhoneSuffix(t)
	u, err := st.CreateUser(ctx, phone, "Authz", "")
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	t.Cleanup(func() {
		c := context.Background()
		_, _ = st.DB.ExecContext(c, `DELETE FROM revoked_auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM authorizations WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM auth_keys WHERE user_id=?`, u.ID)
		_, _ = st.DB.ExecContext(c, `DELETE FROM users WHERE id=?`, u.ID)
	})
	return u
}

func authTestKeyID(t *testing.T) string {
	t.Helper()
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("rand: %v", err)
	}
	return hex.EncodeToString(b[:])
}

func insertTestAuthKey(t *testing.T, st *Store, keyHex string, userID int64) {
	t.Helper()
	_, err := st.DB.ExecContext(context.Background(),
		`INSERT INTO auth_keys (auth_key_id, auth_key, user_id, key_type) VALUES (?,?,?,1)`,
		keyHex, make([]byte, 256), userID)
	if err != nil {
		t.Fatalf("insert auth key: %v", err)
	}
}

func TestAuthorizationUpsertAndList(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	u := authTestUser(t, st)

	keyOld := authTestKeyID(t)
	keyNew := authTestKeyID(t)
	if _, err := st.UpsertAuthorization(ctx, Authorization{
		AuthKeyID: keyOld, UserID: u.ID, DeviceModel: "old-device", Platform: "android",
	}); err != nil {
		t.Fatalf("upsert old: %v", err)
	}
	if _, err := st.DB.ExecContext(ctx,
		`UPDATE authorizations SET active_at = DATE_SUB(NOW(), INTERVAL 1 HOUR) WHERE auth_key_id=?`,
		keyOld); err != nil {
		t.Fatalf("backdate: %v", err)
	}
	hashNew, err := st.UpsertAuthorization(ctx, Authorization{
		AuthKeyID: keyNew, UserID: u.ID, DeviceModel: "new-device", Platform: "ios",
	})
	if err != nil {
		t.Fatalf("upsert new: %v", err)
	}
	if hashNew == 0 {
		t.Fatal("hash must be non-zero")
	}

	got, err := st.ListAuthorizations(ctx, u.ID, 10)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("list len = %d, want 2", len(got))
	}
	if got[0].AuthKeyID != keyNew || got[1].AuthKeyID != keyOld {
		t.Fatalf("order = %s,%s; want new,old", got[0].AuthKeyID, got[1].AuthKeyID)
	}
	if got[0].DeviceModel != "new-device" || got[0].Platform != "ios" {
		t.Fatalf("device fields: %#v", got[0])
	}

	one, found, err := st.AuthorizationByKey(ctx, keyOld)
	if err != nil || !found || one.AuthKeyID != keyOld {
		t.Fatalf("by key: %v found=%v %#v", err, found, one)
	}
	byHash, found, err := st.AuthorizationByHash(ctx, u.ID, hashNew)
	if err != nil || !found || byHash.AuthKeyID != keyNew {
		t.Fatalf("by hash: %v found=%v %#v", err, found, byHash)
	}
}

func TestAuthorizationUpsertRefusesOtherOwner(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	a := authTestUser(t, st)
	b := authTestUser(t, st)

	key := authTestKeyID(t)
	if _, err := st.UpsertAuthorization(ctx, Authorization{AuthKeyID: key, UserID: a.ID}); err != nil {
		t.Fatalf("upsert a: %v", err)
	}
	if _, err := st.UpsertAuthorization(ctx, Authorization{AuthKeyID: key, UserID: b.ID}); !errors.Is(err, ErrAuthKeyOwnerConflict) {
		t.Fatalf("rebind to other user err = %v, want ErrAuthKeyOwnerConflict", err)
	}

	listA, err := st.ListAuthorizations(ctx, a.ID, 10)
	if err != nil {
		t.Fatalf("list a: %v", err)
	}
	if len(listA) != 1 || listA[0].UserID != a.ID {
		t.Fatalf("user a rows: %#v", listA)
	}
	listB, err := st.ListAuthorizations(ctx, b.ID, 10)
	if err != nil {
		t.Fatalf("list b: %v", err)
	}
	if len(listB) != 0 {
		t.Fatalf("user b rows: %#v", listB)
	}
}

func TestBindLoginKeyRefusesRevokedAndForeignKey(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	a := authTestUser(t, st)
	b := authTestUser(t, st)
	raw := make([]byte, 64)

	// 墓碑 key 不能绑定登录
	revokedKey := authTestKeyID(t)
	if _, err := st.DB.ExecContext(ctx,
		`INSERT INTO revoked_auth_keys (auth_key_id, user_id, revoked_at) VALUES (?,?,NOW())`, revokedKey, a.ID); err != nil {
		t.Fatalf("insert tombstone: %v", err)
	}
	if _, _, err := st.BindLoginKey(ctx, Authorization{AuthKeyID: revokedKey, UserID: a.ID}, raw, 1, 0, 0, 0); !errors.Is(err, ErrAuthKeyRevoked) {
		t.Fatalf("bind revoked key err = %v, want ErrAuthKeyRevoked", err)
	}
	if _, found, err := st.AuthorizationByKey(ctx, revokedKey); err != nil || found {
		t.Fatalf("revoked key got authorization: found=%v err=%v", found, err)
	}
	var tomb int
	if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM revoked_auth_keys WHERE auth_key_id=?`, revokedKey).Scan(&tomb); err != nil || tomb != 1 {
		t.Fatalf("tombstone count = %d err=%v, want 1", tomb, err)
	}

	//已属于他人的key不能被另一个账号绑定
	foreignKey := authTestKeyID(t)
	if _, _, err := st.BindLoginKey(ctx, Authorization{AuthKeyID: foreignKey, UserID: a.ID}, raw, 1, 7, 0, 0); err != nil {
		t.Fatalf("bind foreign key for a: %v", err)
	}
	if _, _, err := st.BindLoginKey(ctx, Authorization{AuthKeyID: foreignKey, UserID: b.ID}, raw, 1, 7, 0, 0); !errors.Is(err, ErrAuthKeyOwnerConflict) {
		t.Fatalf("bind foreign key for b err = %v, want ErrAuthKeyOwnerConflict", err)
	}
	if row, found, err := st.AuthorizationByKey(ctx, foreignKey); err != nil || !found || row.UserID != a.ID {
		t.Fatalf("foreign key owner changed: found=%v err=%v row=%#v", found, err, row)
	}
	if rec, found, err := st.AuthKeyByID(ctx, foreignKey); err != nil || !found || rec.UserID != a.ID {
		t.Fatalf("foreign auth_keys owner changed: found=%v err=%v rec=%#v", found, err, rec)
	}

	// 同一用户重复绑定返回existed=true 并刷新授权行
	row, existed, err := st.BindLoginKey(ctx, Authorization{AuthKeyID: foreignKey, UserID: a.ID, DeviceModel: "new"}, raw, 1, 8, 0, 0)
	if err != nil {
		t.Fatalf("rebind same user: %v", err)
	}
	if !existed || row.UserID != a.ID || row.DeviceModel != "new" {
		t.Fatalf("rebind same user = existed=%v row=%#v", existed, row)
	}
}

func TestBindLoginKeyConcurrentRevoke(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	u := authTestUser(t, st)
	raw := make([]byte, 64)
	keys := make([]string, 0, 20)
	t.Cleanup(func() {
		for _, key := range keys {
			_, _ = st.DB.ExecContext(context.Background(),
				`DELETE FROM authorizations WHERE auth_key_id=?`, key)
			_, _ = st.DB.ExecContext(context.Background(),
				`DELETE FROM revoked_auth_keys WHERE auth_key_id=?`, key)
			_, _ = st.DB.ExecContext(context.Background(),
				`DELETE FROM auth_keys WHERE auth_key_id=?`, key)
		}
	})
	for i := 0; i < 20; i++ {
		key := authTestKeyID(t)
		keys = append(keys, key)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _, _ = st.BindLoginKey(ctx, Authorization{AuthKeyID: key, UserID: u.ID}, raw, 1, 0, 0, 0)
		}()
		go func() {
			defer wg.Done()
			_ = st.DeleteAuthorizationByKey(ctx, key)
		}()
		wg.Wait()

		var rows, tombs int
		if err := st.DB.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM authorizations WHERE auth_key_id=?`, key).Scan(&rows); err != nil {
			t.Fatalf("count rows: %v", err)
		}
		if err := st.DB.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM revoked_auth_keys WHERE auth_key_id=?`, key).Scan(&tombs); err != nil {
			t.Fatalf("count tombstones: %v", err)
		}
		if rows > 0 && tombs > 0 {
			t.Fatalf("iteration %d: authorization row and tombstone coexist", i)
		}
		if rows == 0 && tombs != 1 {
			t.Fatalf("iteration %d: row deleted without tombstone", i)
		}
	}
}

func TestDeleteAuthorizationByHashScopedToUser(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	a := authTestUser(t, st)
	b := authTestUser(t, st)

	keyA := authTestKeyID(t)
	keyB := authTestKeyID(t)
	if _, err := st.UpsertAuthorization(ctx, Authorization{AuthKeyID: keyA, UserID: a.ID}); err != nil {
		t.Fatalf("upsert a: %v", err)
	}
	hashB, err := st.UpsertAuthorization(ctx, Authorization{AuthKeyID: keyB, UserID: b.ID})
	if err != nil {
		t.Fatalf("upsert b: %v", err)
	}

	if _, deleted, err := st.DeleteAuthorizationByHash(ctx, a.ID, hashB); err != nil || deleted {
		t.Fatalf("cross-user delete = %v %v, want no-op", deleted, err)
	}
	row, found, err := st.AuthorizationByKey(ctx, keyB)
	if err != nil || !found || row.UserID != b.ID {
		t.Fatalf("b row after cross-user delete: %v found=%v %#v", err, found, row)
	}

	if row, deleted, err := st.DeleteAuthorizationByHash(ctx, b.ID, hashB); err != nil || !deleted {
		t.Fatalf("own delete: %v %v", err, deleted)
	} else if row.AuthKeyID != keyB {
		t.Fatalf("deleted row = %#v", row)
	}
}

func TestDeleteAuthorizationKeepsAuthKey(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	u := authTestUser(t, st)
	key := authTestKeyID(t)
	insertTestAuthKey(t, st, key, u.ID)

	if _, err := st.UpsertAuthorization(ctx, Authorization{AuthKeyID: key, UserID: u.ID}); err != nil {
		t.Fatalf("upsert: %v", err)
	}
	if err := st.DeleteAuthorizationByKey(ctx, key); err != nil {
		t.Fatalf("delete authz: %v", err)
	}
	if _, found, err := st.AuthorizationByKey(ctx, key); err != nil || found {
		t.Fatalf("authorization still present: found=%v err=%v", found, err)
	}
	var n int
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM auth_keys WHERE auth_key_id=?`, key).Scan(&n); err != nil {
		t.Fatalf("count keys: %v", err)
	}
	if n != 1 {
		t.Fatalf("auth_keys rows = %d, want 1", n)
	}
}

func TestDeleteAuthorizationsExceptKeepsCurrent(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	u := authTestUser(t, st)

	keep := authTestKeyID(t)
	other1 := authTestKeyID(t)
	other2 := authTestKeyID(t)
	for _, k := range []string{keep, other1, other2} {
		if _, err := st.UpsertAuthorization(ctx, Authorization{AuthKeyID: k, UserID: u.ID}); err != nil {
			t.Fatalf("upsert %s: %v", k, err)
		}
	}

	deleted, err := st.DeleteAuthorizationsExcept(ctx, u.ID, keep)
	if err != nil {
		t.Fatalf("except: %v", err)
	}
	if len(deleted) != 2 {
		t.Fatalf("deleted %d rows, want 2", len(deleted))
	}
	list, err := st.ListAuthorizations(ctx, u.ID, 10)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(list) != 1 || list[0].AuthKeyID != keep {
		t.Fatalf("remaining: %#v", list)
	}
}

func TestBackfillAuthorizationsIdempotent(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	u := authTestUser(t, st)

	key1 := authTestKeyID(t)
	key2 := authTestKeyID(t)
	insertTestAuthKey(t, st, key1, u.ID)
	insertTestAuthKey(t, st, key2, u.ID)

	if _, err := st.BackfillAuthorizations(ctx); err != nil {
		t.Fatalf("backfill: %v", err)
	}
	count := func() int {
		t.Helper()
		var n int
		if err := st.DB.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM authorizations WHERE user_id=?`, u.ID).Scan(&n); err != nil {
			t.Fatalf("count: %v", err)
		}
		return n
	}
	if n := count(); n != 2 {
		t.Fatalf("after first backfill = %d, want 2", n)
	}
	if _, err := st.BackfillAuthorizations(ctx); err != nil {
		t.Fatalf("second backfill: %v", err)
	}
	if n := count(); n != 2 {
		t.Fatalf("after second backfill = %d, want 2", n)
	}
	for _, k := range []string{key1, key2} {
		a, found, err := st.AuthorizationByKey(ctx, k)
		if err != nil || !found {
			t.Fatalf("backfilled %s: found=%v err=%v", k, found, err)
		}
		if a.Hash != AuthorizationHash(k) {
			t.Fatalf("hash %s = %d, want %d", k, a.Hash, AuthorizationHash(k))
		}
	}
}

func TestAuthorizationHashStable(t *testing.T) {
	key := "0123456789abcdef"
	first := AuthorizationHash(key)
	if first == 0 {
		t.Fatal("hash must be non-zero")
	}
	for i := 0; i < 5; i++ {
		if got := AuthorizationHash(key); got != first {
			t.Fatalf("hash changed: %d != %d", got, first)
		}
	}
	if AuthorizationHash("fedcba9876543210") == first {
		t.Fatal("different keys produced the same hash")
	}
	if AuthorizationHash("xyz") != 0 || AuthorizationHash("") != 0 ||
		AuthorizationHash("0123456789abcdef00") != 0 {
		t.Fatal("invalid key hex must hash to 0")
	}
}

func TestUpdateClientInfoDoesNotTouchCreatedAt(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	u := authTestUser(t, st)
	key := authTestKeyID(t)

	if _, err := st.UpsertAuthorization(ctx, Authorization{
		AuthKeyID: key, UserID: u.ID, DeviceModel: "before", IP: "10.0.0.1",
	}); err != nil {
		t.Fatalf("upsert: %v", err)
	}
	stamp := time.Now().Add(-48 * time.Hour).Truncate(time.Second)
	if _, err := st.DB.ExecContext(ctx,
		`UPDATE authorizations SET created_at=?, active_at=? WHERE auth_key_id=?`,
		stamp, stamp, key); err != nil {
		t.Fatalf("set timestamps: %v", err)
	}

	if err := st.UpdateAuthorizationClientInfo(ctx, key, AuthorizationClientInfo{
		DeviceModel: "after", Platform: "macos", SystemVersion: "14.4",
		APID: 2040, AppVersion: "10.9", IP: "10.0.0.2", Layer: 181,
	}); err != nil {
		t.Fatalf("update info: %v", err)
	}
	a, found, err := st.AuthorizationByKey(ctx, key)
	if err != nil || !found {
		t.Fatalf("read: found=%v err=%v", found, err)
	}
	if !a.CreatedAt.Equal(stamp) {
		t.Fatalf("created_at changed: %s != %s", a.CreatedAt, stamp)
	}
	if !a.ActiveAt.Equal(stamp) {
		t.Fatalf("active_at changed: %s != %s", a.ActiveAt, stamp)
	}
	if a.DeviceModel != "after" || a.Platform != "macos" || a.APID != 2040 ||
		a.IP != "10.0.0.2" || a.Layer != 181 || a.AppVersion != "10.9" {
		t.Fatalf("client info not applied: %#v", a)
	}

	if err := st.RefreshAuthorization(ctx, key, AuthorizationClientInfo{IP: "10.0.0.3"}); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	a, _, err = st.AuthorizationByKey(ctx, key)
	if err != nil {
		t.Fatalf("read after refresh: %v", err)
	}
	if a.IP != "10.0.0.3" || !a.ActiveAt.After(stamp) {
		t.Fatalf("refresh result: ip=%s active=%s", a.IP, a.ActiveAt)
	}
}

func TestTTLSweep(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	u := authTestUser(t, st)

	stale := authTestKeyID(t)
	fresh := authTestKeyID(t)
	for _, k := range []string{stale, fresh} {
		if _, err := st.UpsertAuthorization(ctx, Authorization{
			AuthKeyID: k, UserID: u.ID, TTLDays: 1,
		}); err != nil {
			t.Fatalf("upsert %s: %v", k, err)
		}
	}
	if _, err := st.DB.ExecContext(ctx,
		`UPDATE authorizations SET active_at = DATE_SUB(NOW(), INTERVAL 3 DAY) WHERE auth_key_id=?`,
		stale); err != nil {
		t.Fatalf("backdate: %v", err)
	}

	removed, err := st.ExpireAuthorizations(ctx, 100)
	if err != nil {
		t.Fatalf("expire: %v", err)
	}
	hit := false
	for _, a := range removed {
		if a.AuthKeyID == stale {
			hit = true
		}
		if a.AuthKeyID == fresh {
			t.Fatal("fresh row expired")
		}
	}
	if !hit {
		t.Fatal("stale row was not expired")
	}
	if _, found, err := st.AuthorizationByKey(ctx, stale); err != nil || found {
		t.Fatalf("stale row still present: found=%v err=%v", found, err)
	}
	if _, found, err := st.AuthorizationByKey(ctx, fresh); err != nil || !found {
		t.Fatalf("fresh row gone: found=%v err=%v", found, err)
	}

	ok, err := st.SetAuthorizationTTLDays(ctx, u.ID, fresh, 7)
	if err != nil || !ok {
		t.Fatalf("set ttl: %v ok=%v", err, ok)
	}
	a, _, err := st.AuthorizationByKey(ctx, fresh)
	if err != nil || a.TTLDays != 7 {
		t.Fatalf("ttl after set = %d err=%v", a.TTLDays, err)
	}
	if ok, err := st.SetAuthorizationTTLDays(ctx, u.ID, authTestKeyID(t), 7); err != nil || ok {
		t.Fatalf("set ttl on missing row: ok=%v err=%v", ok, err)
	}
}

func TestLoadAuthKeyRecordsRequiresAuthorization(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	u := authTestUser(t, st)
	key := authTestKeyID(t)
	insertTestAuthKey(t, st, key, u.ID)

	loaded := func() bool {
		t.Helper()
		records, err := st.LoadAuthKeyRecords(ctx)
		if err != nil {
			t.Fatalf("load auth keys: %v", err)
		}
		for _, r := range records {
			if r.AuthKeyIDHex == key {
				if r.UserID != u.ID {
					t.Fatalf("loaded key owner = %d, want %d", r.UserID, u.ID)
				}
				return true
			}
		}
		return false
	}

	if loaded() {
		t.Fatal("key without authorization was restored")
	}
	if _, err := st.UpsertAuthorization(ctx, Authorization{AuthKeyID: key, UserID: u.ID}); err != nil {
		t.Fatalf("upsert authorization: %v", err)
	}
	if !loaded() {
		t.Fatal("authorized key was not restored")
	}
}

func TestDeleteRevokedAuthKeys(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	u := authTestUser(t, st)
	ancient := time.Date(2001, 1, 1, 0, 0, 0, 0, time.Local)

	revoked := authTestKeyID(t)
	kept := authTestKeyID(t)
	young := authTestKeyID(t)
	tmp := authTestKeyID(t)
	for _, k := range []string{revoked, kept, young} {
		insertTestAuthKey(t, st, k, u.ID)
	}
	if _, err := st.DB.ExecContext(ctx,
		`INSERT INTO revoked_auth_keys (auth_key_id, user_id, revoked_at) VALUES (?,?,?),(?,?,?)`,
		revoked, u.ID, ancient, young, u.ID, time.Now()); err != nil {
		t.Fatalf("insert tombstones: %v", err)
	}
	if _, err := st.UpsertAuthorization(ctx, Authorization{AuthKeyID: kept, UserID: u.ID}); err != nil {
		t.Fatalf("upsert authorization: %v", err)
	}
	if _, err := st.DB.ExecContext(ctx,
		`INSERT INTO temp_key_bindings (temp_auth_key_id, perm_auth_key_id) VALUES (?,?)`, tmp, revoked); err != nil {
		t.Fatalf("bind temp key: %v", err)
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(context.Background(),
			`DELETE FROM temp_key_bindings WHERE temp_auth_key_id=?`, tmp)
	})

	n, err := st.DeleteRevokedAuthKeys(ctx, 1)
	if err != nil {
		t.Fatalf("delete revoked keys: %v", err)
	}
	if n != 1 {
		t.Fatalf("deleted %d keys, want 1", n)
	}
	for _, k := range []string{revoked, kept, young} {
		var count int
		if err := st.DB.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM auth_keys WHERE auth_key_id=?`, k).Scan(&count); err != nil {
			t.Fatalf("count %s: %v", k, err)
		}
		want := 1
		if k == revoked {
			want = 0
		}
		if count != want {
			t.Fatalf("key %s rows = %d, want %d", k, count, want)
		}
	}
	var binds int
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM temp_key_bindings WHERE temp_auth_key_id=?`, tmp).Scan(&binds); err != nil {
		t.Fatalf("count temp binding: %v", err)
	}
	if binds != 0 {
		t.Fatal("temp binding of the revoked key survived")
	}
	var tombstones int
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM revoked_auth_keys WHERE auth_key_id=?`, revoked).Scan(&tombstones); err != nil {
		t.Fatalf("count tombstone: %v", err)
	}
	if tombstones != 0 {
		t.Fatal("tombstone of the deleted key survived")
	}
}

func TestBackfillSkipsRevokedKeys(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	u := authTestUser(t, st)
	key := authTestKeyID(t)
	insertTestAuthKey(t, st, key, u.ID)
	if _, err := st.UpsertAuthorization(ctx, Authorization{AuthKeyID: key, UserID: u.ID}); err != nil {
		t.Fatalf("upsert: %v", err)
	}
	if _, err := st.DB.ExecContext(ctx,
		`UPDATE auth_keys SET created_at = ? WHERE auth_key_id = ?`,
		time.Now().Add(-48*time.Hour), key); err != nil {
		t.Fatalf("backdate: %v", err)
	}
	if err := st.DeleteAuthorizationByKey(ctx, key); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	if _, err := st.BackfillAuthorizations(ctx); err != nil {
		t.Fatalf("backfill: %v", err)
	}
	if _, found, err := st.AuthorizationByKey(ctx, key); err != nil || found {
		t.Fatalf("backfill resurrected a revoked key: found=%v err=%v", found, err)
	}
}

// 登录与撤销并发时不允许出现"授权行和墓碑同时存在"
func TestConcurrentLoginAndRevoke(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	u := authTestUser(t, st)

	keys := make([]string, 0, 20)
	t.Cleanup(func() {
		for _, key := range keys {
			_, _ = st.DB.ExecContext(context.Background(),
				`DELETE FROM authorizations WHERE auth_key_id=?`, key)
			_, _ = st.DB.ExecContext(context.Background(),
				`DELETE FROM revoked_auth_keys WHERE auth_key_id=?`, key)
		}
	})

	for i := 0; i < 20; i++ {
		key := authTestKeyID(t)
		keys = append(keys, key)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _ = st.UpsertAuthorization(ctx, Authorization{AuthKeyID: key, UserID: u.ID})
		}()
		go func() {
			defer wg.Done()
			_ = st.DeleteAuthorizationByKey(ctx, key)
		}()
		wg.Wait()

		var rows, tombs int
		if err := st.DB.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM authorizations WHERE auth_key_id=?`, key).Scan(&rows); err != nil {
			t.Fatalf("count rows: %v", err)
		}
		if err := st.DB.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM revoked_auth_keys WHERE auth_key_id=?`, key).Scan(&tombs); err != nil {
			t.Fatalf("count tombstones: %v", err)
		}
		if rows > 0 && tombs > 0 {
			t.Fatalf("iteration %d: authorization row and tombstone coexist", i)
		}
		//行没了就必须有墓碑, 否则重启会把被撤销的 key 复活
		if rows == 0 && tombs != 1 {
			t.Fatalf("iteration %d: row deleted without tombstone", i)
		}
	}
}

func TestSaveAuthKeyKeepsLoginBinding(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	key := authTestKeyID(t)
	raw := make([]byte, 64)
	if _, err := rand.Read(raw); err != nil {
		t.Fatalf("rand: %v", err)
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(context.Background(), `DELETE FROM auth_keys WHERE auth_key_id=?`, key)
	})
	if err := st.SaveAuthKey(ctx, key, raw, 176, 1, 7, 0, 0); err != nil {
		t.Fatalf("save logged-in key: %v", err)
	}
	//握手持久化会带 user_id=0, 不能把登录态刷掉
	if err := st.SaveAuthKey(ctx, key, raw, 0, 1, 7, 0, 0); err != nil {
		t.Fatalf("save anonymous key: %v", err)
	}
	rec, found, err := st.AuthKeyByID(ctx, key)
	if err != nil || !found {
		t.Fatalf("load key: found=%v err=%v", found, err)
	}
	if rec.UserID != 176 {
		t.Fatalf("user_id = %d, want 176", rec.UserID)
	}
}

func TestPruneStaleAuthArtifacts(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	tempKey := authTestKeyID(t)
	permKey := authTestKeyID(t)
	raw := make([]byte, 64)
	if _, err := rand.Read(raw); err != nil {
		t.Fatalf("rand: %v", err)
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(context.Background(), `DELETE FROM auth_keys WHERE auth_key_id IN (?,?)`, tempKey, permKey)
		_, _ = st.DB.ExecContext(context.Background(), `DELETE FROM temp_key_bindings WHERE temp_auth_key_id IN (?,?)`, tempKey, permKey)
	})
	if err := st.SaveAuthKey(ctx, tempKey, raw, 0, 2, 0, 0, 0); err != nil {
		t.Fatalf("save permanent temp key: %v", err)
	}
	if err := st.SaveAuthKey(ctx, permKey, raw, 0, 1, 0, 0, 0); err != nil {
		t.Fatalf("save perm key: %v", err)
	}
	if _, err := st.DB.ExecContext(ctx,
		`INSERT INTO temp_key_bindings (temp_auth_key_id, perm_auth_key_id) VALUES (?,?),(?,?)`,
		tempKey, permKey, permKey, "ffffffffffffffff"); err != nil {
		t.Fatalf("insert bindings: %v", err)
	}
	if _, err := st.PruneStaleAuthArtifacts(ctx); err != nil {
		t.Fatalf("prune: %v", err)
	}
	var tempRows int
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM auth_keys WHERE auth_key_id=?`, tempKey).Scan(&tempRows); err != nil {
		t.Fatalf("count temp: %v", err)
	}
	if tempRows != 0 {
		t.Fatal("permanent temp key survived prune")
	}
	var orphanBinds int
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM temp_key_bindings WHERE temp_auth_key_id=?`, permKey).Scan(&orphanBinds); err != nil {
		t.Fatalf("count bindings: %v", err)
	}
	if orphanBinds != 0 {
		t.Fatal("binding to missing perm survived prune")
	}
	var permRows int
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM auth_keys WHERE auth_key_id=?`, permKey).Scan(&permRows); err != nil {
		t.Fatalf("count perm: %v", err)
	}
	if permRows != 1 {
		t.Fatal("perm key was pruned")
	}
}

func TestPruneStaleAuthArtifactsCleansRevokedTree(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	u := authTestUser(t, st)
	permKey := authTestKeyID(t)
	tempKey := authTestKeyID(t)
	raw := make([]byte, 64)
	if _, err := rand.Read(raw); err != nil {
		t.Fatalf("rand: %v", err)
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(context.Background(), `DELETE FROM auth_keys WHERE auth_key_id IN (?,?)`, permKey, tempKey)
		_, _ = st.DB.ExecContext(context.Background(), `DELETE FROM temp_key_bindings WHERE temp_auth_key_id=? OR perm_auth_key_id=?`, tempKey, permKey)
		_, _ = st.DB.ExecContext(context.Background(), `DELETE FROM revoked_auth_keys WHERE auth_key_id IN (?,?)`, permKey, tempKey)
	})
	expires := time.Now().Add(time.Hour).Unix()
	if err := st.SaveAuthKey(ctx, permKey, raw, u.ID, 1, 0, 0, 0); err != nil {
		t.Fatalf("save perm: %v", err)
	}
	if err := st.SaveAuthKey(ctx, tempKey, raw, 0, 2, 0, 0, expires); err != nil {
		t.Fatalf("save temp: %v", err)
	}
	if err := st.SaveTempBinding(ctx, tempKey, permKey, expires); err != nil {
		t.Fatalf("save binding: %v", err)
	}
	if _, err := st.DB.ExecContext(ctx,
		`INSERT INTO revoked_auth_keys (auth_key_id, user_id, revoked_at) VALUES (?,?,NOW())`, permKey, u.ID); err != nil {
		t.Fatalf("insert tombstone: %v", err)
	}
	if _, err := st.PruneStaleAuthArtifacts(ctx); err != nil {
		t.Fatalf("prune: %v", err)
	}
	for _, key := range []string{permKey, tempKey} {
		var keys int
		if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM auth_keys WHERE auth_key_id=?`, key).Scan(&keys); err != nil {
			t.Fatalf("count key %s: %v", key, err)
		}
		if keys != 0 {
			t.Fatalf("auth_keys rows for %s = %d, want 0", key, keys)
		}
		var tombs int
		if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM revoked_auth_keys WHERE auth_key_id=?`, key).Scan(&tombs); err != nil {
			t.Fatalf("count tombstone %s: %v", key, err)
		}
		//墓碑必须保留，否则重启后被撤销的key可以复活
		wantTombs := 0
		if key == permKey {
			wantTombs = 1
		}
		if tombs != wantTombs {
			t.Fatalf("tombstone for %s = %d, want %d", key, tombs, wantTombs)
		}
	}
	var binds int
	if err := st.DB.QueryRowContext(ctx, `SELECT COUNT(*) FROM temp_key_bindings WHERE temp_auth_key_id=?`, tempKey).Scan(&binds); err != nil {
		t.Fatalf("count binding: %v", err)
	}
	if binds != 0 {
		t.Fatalf("temp binding survived prune: %d", binds)
	}
}
