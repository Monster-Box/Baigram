package gateway

import (
	"bytes"
	"context"
	"testing"

	"github.com/Monster-Box/Baigram/mtp"
)

func TestCloseConnsForKeyIDs(t *testing.T) {
	kr, err := mtp.GenKeyring()
	if err != nil {
		t.Fatalf("keyring: %v", err)
	}
	s := New(Config{}, kr)

	mkSession := func(fill byte) (*mtp.Session, string) {
		t.Helper()
		key := bytes.Repeat([]byte{fill}, 256)
		id, keyHex := mtp.AuthKeyIDFromKey(key)
		if keyHex == "" {
			t.Fatal("derive auth key id")
		}
		info := mtp.NewAuthKeyInfoWithSalt(id, key, mtp.AuthKeyTypePerm, 1)
		if info == nil {
			t.Fatal("auth key info")
		}
		return mtp.NewSession(info), keyHex
	}

	hitSess, hitKey := mkSession(0x11)
	otherSess, otherKey := mkSession(0x22)

	hit := createConnectionState(context.Background(), 1, stubWire{}, 8)
	hit.setCodec(stubCodec{})
	other := createConnectionState(context.Background(), 2, stubWire{}, 8)
	other.setCodec(stubCodec{})
	s.binding.Bind(hit.ID(), hitSess)
	s.binding.Bind(other.ID(), otherSess)
	s.registerConn(hit)
	s.registerConn(other)

	if n := s.CloseConnsForKeyIDs(nil); n != 0 {
		t.Fatalf("empty key list closed %d conns", n)
	}

	if n := s.CloseConnsForKeyIDs([]string{hitKey}); n != 1 {
		t.Fatalf("closed %d conns, want 1", n)
	}
	select {
	case <-hit.done:
	default:
		t.Fatal("connection with matching key stays open")
	}
	select {
	case <-other.done:
		t.Fatalf("unrelated connection closed (key=%s)", otherKey)
	default:
	}
}
