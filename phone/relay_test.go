package phone

import (
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/pion/turn/v5"
)

func TestRelayLimitQuota(t *testing.T) {
	l := newRelayLimit(2)
	if !l.canAllocate("u1") {
		t.Fatal("fresh user must be allowed")
	}
	l.allocated("u1")
	l.allocated("u1")
	if l.canAllocate("u1") {
		t.Fatal("user at quota must be rejected")
	}
	if !l.canAllocate("u2") {
		t.Fatal("other user must not be affected")
	}
	l.released("u1")
	if !l.canAllocate("u1") {
		t.Fatal("release must free a slot")
	}
	l.released("u1")
	l.released("u1")
	if !l.canAllocate("u1") {
		t.Fatal("extra releases must not corrupt count")
	}
}

func relayTurnClient(t *testing.T, addr, secret, user string) (*turn.Client, net.PacketConn) {
	t.Helper()
	username, password, err := turn.GenerateLongTermTURNRESTCredentials(secret, user, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	c, err := turn.NewClient(&turn.ClientConfig{
		STUNServerAddr: addr,
		TURNServerAddr: addr,
		Conn:           conn,
		Username:       username,
		Password:       password,
		Realm:          "testrealm",
	})
	if err != nil {
		conn.Close()
		t.Fatal(err)
	}
	c.Listen()
	return c, conn
}

func TestRelayQuotaPerUserAllocation(t *testing.T) {
	const secret = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	relay, err := NewRelay(RelayConfig{
		ListenPort:     0,
		PublicIP:       "127.0.0.1",
		AuthRealm:      "testrealm",
		Secret:         secret,
		MinRelayPort:   15000,
		MaxRelayPort:   15020,
		MaxAllocations: 1,
	})
	if err != nil {
		t.Fatalf("start relay: %v", err)
	}
	defer relay.Stop()
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(relay.cfg.ListenPort))

	// first allocation for userA succeeds
	c1, conn1 := relayTurnClient(t, addr, secret, "userA")
	defer conn1.Close()
	alloc1, err := c1.Allocate()
	if err != nil {
		t.Fatalf("first allocation: %v", err)
	}
	defer alloc1.Close()
	defer c1.Close()

	// second client for the same user hits the quota
	c2, conn2 := relayTurnClient(t, addr, secret, "userA")
	defer conn2.Close()
	defer c2.Close()
	if _, err := c2.Allocate(); err == nil {
		t.Fatal("second allocation for same user must be rejected by quota")
	}

	// a different user still gets an allocation
	c3, conn3 := relayTurnClient(t, addr, secret, "userB")
	defer conn3.Close()
	alloc3, err := c3.Allocate()
	if err != nil {
		t.Fatalf("other user allocation: %v", err)
	}
	alloc3.Close()
	c3.Close()
}
