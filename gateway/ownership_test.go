package gateway

import (
	"context"
	"testing"

	"github.com/Monster-Box/Baigram/mtp"
)

func TestClaimSessionClosesOldConn(t *testing.T) {
	d := newV1Dispatch(nil, mtp.NewSessionManager(), mtp.NewConnectionBinding(), nil, context.Background(), nil)
	ctx := context.Background()
	c1 := createConnectionState(ctx, 1, stubWire{}, 8)
	c2 := createConnectionState(ctx, 2, stubWire{}, 8)
	sess := &mtp.Session{AuthKey: &mtp.AuthKeyInfo{AuthKeyID: 1}}

	d.claimSession(c1, sess, 7)
	d.claimSession(c2, sess, 7)

	select {
	case <-c1.done:
	default:
		t.Fatal("old connection was not closed")
	}
	d.ownerMu.Lock()
	owner := d.owners[sessionKey{AuthKeyID: sess.AuthKey.AuthKeyIDHex(), SessionID: 7}]
	d.ownerMu.Unlock()
	if owner != c2 {
		t.Fatalf("owner = %p, want %p", owner, c2)
	}
	_ = c2.Close()
}
