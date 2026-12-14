package gateway

import (
	"bytes"
	"context"
	"testing"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/mtp"
)

func TestPushToUserKeysMatchesIdentityKey(t *testing.T) {
	d := newV1Dispatch(nil, mtp.NewSessionManager(), mtp.NewConnectionBinding(), nil, context.Background(), discardLogger())

	tempKey := bytes.Repeat([]byte{0x33}, 256)
	permKey := bytes.Repeat([]byte{0x44}, 256)
	_, tempHex := mtp.AuthKeyIDFromKey(tempKey)
	_, permHex := mtp.AuthKeyIDFromKey(permKey)
	if tempHex == "" || permHex == "" {
		t.Fatal("derive auth key ids")
	}
	_, otherHex := mtp.AuthKeyIDFromKey(bytes.Repeat([]byte{0x55}, 256))

	sess, err := d.sessions.RegisterStored(mtp.StoredAuthKey{
		AuthKeyIDHex: tempHex,
		AuthKey:      tempKey,
		KeyType:      mtp.AuthKeyTypeTemp,
	})
	if err != nil {
		t.Fatalf("register temp session: %v", err)
	}
	sess.SetUserID(42)
	sess.SetIdentityKeyHex(permHex)

	c := createConnectionState(context.Background(), 1, stubWire{}, 8)
	d.claimSession(c, sess, 9)

	obj := &tg.UpdateNewAuthorization{Hash: 1}
	if n := d.pushToUserKeys(42, []string{otherHex}, obj); n != 0 {
		t.Fatalf("unrelated key pushed %d", n)
	}
	if n := d.pushToUserKeys(42, []string{permHex}, obj); n != 1 {
		t.Fatalf("perm key push sent %d, want 1", n)
	}
	if n := d.pushToUserKeys(42, []string{tempHex}, obj); n != 1 {
		t.Fatalf("temp key push sent %d, want 1", n)
	}
}
