package rpc

import (
	"context"
	"crypto/rand"
	"testing"
	"time"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

// 测试permSessionFor在重启后仍能正常工作
func TestPermSessionForSurvivesRestart(t *testing.T) {
	st, err := database.Open(testStoreConfig())
	if err != nil {
		t.Skipf("local mysql/redis not available: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	ctx := context.Background()
	permKey := make([]byte, 256)
	tmpKey := make([]byte, 256)
	if _, err := rand.Read(permKey); err != nil {
		t.Fatal(err)
	}
	if _, err := rand.Read(tmpKey); err != nil {
		t.Fatal(err)
	}
	_, permHex := mtp.AuthKeyIDFromKey(permKey)
	_, tmpHex := mtp.AuthKeyIDFromKey(tmpKey)
	if permHex == "" || tmpHex == "" {
		t.Fatal("derive auth key ids")
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM auth_keys WHERE auth_key_id IN (?,?)`, permHex, tmpHex)
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM temp_key_bindings WHERE temp_auth_key_id=?`, tmpHex)
	})

	if err := st.SaveAuthKey(ctx, permHex, permKey, 0, mtp.AuthKeyTypePerm, 42, 0, 0); err != nil {
		t.Fatalf("save perm key: %v", err)
	}
	if err := st.SaveTempBinding(ctx, tmpHex, permHex, time.Now().Add(time.Hour).Unix()); err != nil {
		t.Fatalf("save temp binding: %v", err)
	}

	// fresh manager = server after restart; only the temp session is restored
	mgr := mtp.NewSessionManager()
	tmpSess := mgr.RegisterRawAuthKeyWithSalt(tmpHex, tmpKey, 42)
	if tmpSess == nil {
		t.Fatal("register temp key")
	}
	d := NewDispatcher(nil)
	d.SetStore(st)
	d.SetSessions(mgr)

	perm := d.permSessionFor(ctx, tmpSess)
	if perm == nil {
		t.Fatal("permSessionFor returned nil after restart")
	}
	if perm.AuthKey == nil || perm.AuthKey.AuthKeyIDHex() != permHex || perm.ServerSalt() != 42 {
		t.Fatalf("resolved perm session wrong: key=%v salt=%d", perm.AuthKey != nil, perm.ServerSalt())
	}
}
