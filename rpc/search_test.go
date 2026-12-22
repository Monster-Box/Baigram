package rpc

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

func TestSearchUsernamePrefix(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	alice := newTestUser(t, st, "PrefixViewer")
	bob := newTestUser(t, st, "PrefixTarget")
	carol := newTestUser(t, st, "PrefixOther")
	dave := newTestUser(t, st, "PrefixExactLong")
	if _, err := st.SetUsername(ctx, bob.ID, "prefixbobby"); err != nil {
		t.Fatalf("set bob username: %v", err)
	}
	if _, err := st.SetUsername(ctx, carol.ID, "prefoxother"); err != nil {
		t.Fatalf("set carol username: %v", err)
	}
	if _, err := st.SetUsername(ctx, dave.ID, "prefixbobbytwo"); err != nil {
		t.Fatalf("set dave username: %v", err)
	}
	d := newContactsDispatcher(t, st)

	// >=4 chars: prefix match
	if got := searchAs(t, d, alice, "prefox"); len(got) != 1 || got[0] != carol.ID {
		t.Fatalf("prefix search = %v, want [%d]", got, carol.ID)
	}
	// exact hit ranks before longer prefix matches
	got := searchAs(t, d, alice, "prefixbobby")
	if len(got) != 2 || got[0] != bob.ID || got[1] != dave.ID {
		t.Fatalf("exact-first search = %v, want [%d %d]", got, bob.ID, dave.ID)
	}
	// 1-3 chars must not use prefix match (anti-enumeration)
	for _, q := range []string{"pre", "pr", "p"} {
		if got := searchAs(t, d, alice, q); len(got) != 0 {
			t.Fatalf("short prefix search %q = %v, want empty", q, got)
		}
	}
	// LIKE wildcards in the query are literal, not wildcards
	if got := searchAs(t, d, alice, "prefix%"); len(got) != 0 {
		t.Fatalf("wildcard search = %v, want empty", got)
	}
	if got := searchAs(t, d, alice, "pre_ix"); len(got) != 0 {
		t.Fatalf("underscore wildcard search = %v, want empty", got)
	}
}

func TestSearchRateLimit(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	viewer := newTestUser(t, st, "RateViewer")
	d := newContactsDispatcher(t, st)
	t.Cleanup(func() {
		_ = st.Redis.Del(ctx, "search:rl:user:"+fmt.Sprintf("%d", viewer.ID)).Err()
	})

	serve := func() error {
		var b bin.Buffer
		if err := (&tg.ContactsSearchRequest{Q: "nmnothing", Limit: 20}).Encode(&b); err != nil {
			t.Fatalf("encode: %v", err)
		}
		taken, err := d.table.TakeOpt(layerx.L228, &b, layerx.Opts{})
		if err != nil {
			t.Fatalf("take: %v", err)
		}
		_, err = d.table.Serve(withRPCSession(ctx, testSession(viewer.ID)), taken)
		return err
	}
	for i := 0; i < searchRateMax; i++ {
		if err := serve(); err != nil {
			t.Fatalf("search %d: %v", i+1, err)
		}
	}
	err := serve()
	rpcErr, ok := err.(*tgerr.Error)
	if !ok || rpcErr.Code != 420 || !strings.HasPrefix(rpcErr.Message, "FLOOD_WAIT_") {
		t.Fatalf("over limit err = %v, want 420 FLOOD_WAIT_<n>", err)
	}
	secs, convErr := strconv.Atoi(strings.TrimPrefix(rpcErr.Message, "FLOOD_WAIT_"))
	if convErr != nil || secs < 1 || secs > int(searchRateWindow.Seconds()) {
		t.Fatalf("retry seconds = %q, want 1..%d", rpcErr.Message, int(searchRateWindow.Seconds()))
	}
}

func TestSearchRateLimitFailClosed(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	viewer := newTestUser(t, st, "RateClosed")
	d := newContactsDispatcher(t, st)
	orig := st.Redis
	st.Redis = nil
	t.Cleanup(func() { st.Redis = orig })

	var b bin.Buffer
	if err := (&tg.ContactsSearchRequest{Q: "nmnothing", Limit: 20}).Encode(&b); err != nil {
		t.Fatalf("encode: %v", err)
	}
	taken, err := d.table.TakeOpt(layerx.L228, &b, layerx.Opts{})
	if err != nil {
		t.Fatalf("take: %v", err)
	}
	_, err = d.table.Serve(withRPCSession(ctx, testSession(viewer.ID)), taken)
	rpcErr, ok := err.(*tgerr.Error)
	if !ok || rpcErr.Code != 500 || rpcErr.Message != "AUTH_STORE_UNAVAILABLE" {
		t.Fatalf("redis outage err = %v, want 500 AUTH_STORE_UNAVAILABLE", err)
	}
}

func serveWire(t *testing.T, d *Dispatcher, viewerID int64, req bin.Object) error {
	t.Helper()
	var b bin.Buffer
	if err := req.Encode(&b); err != nil {
		t.Fatalf("encode: %v", err)
	}
	taken, err := d.table.TakeOpt(layerx.L228, &b, layerx.Opts{})
	if err != nil {
		t.Fatalf("take: %v", err)
	}
	_, err = d.table.Serve(withRPCSession(context.Background(), testSession(viewerID)), taken)
	return err
}

func assertFloodWait(t *testing.T, err error) {
	t.Helper()
	rpcErr, ok := err.(*tgerr.Error)
	if !ok || rpcErr.Code != 420 || !strings.HasPrefix(rpcErr.Message, "FLOOD_WAIT_") {
		t.Fatalf("err = %v, want 420 FLOOD_WAIT_<n>", err)
	}
}

func TestResolveUsernameRateLimit(t *testing.T) {
	st := openTestStore(t)
	viewer := newTestUser(t, st, "ResolveViewer")
	d := newContactsDispatcher(t, st)
	t.Cleanup(func() {
		_ = st.Redis.Del(context.Background(), "resolve:rl:user:"+fmt.Sprintf("%d", viewer.ID)).Err()
	})
	req := &tg.ContactsResolveUsernameRequest{Username: "nosuchuser"}
	for i := 0; i < resolveRateMax; i++ {
		err := serveWire(t, d, viewer.ID, req)
		if rpcErr, ok := err.(*tgerr.Error); !ok || rpcErr.Message != "USERNAME_NOT_OCCUPIED" {
			t.Fatalf("resolve %d err = %v, want USERNAME_NOT_OCCUPIED", i+1, err)
		}
	}
	assertFloodWait(t, serveWire(t, d, viewer.ID, req))
}

func TestCheckUsernameRateLimit(t *testing.T) {
	st := openTestStore(t)
	viewer := newTestUser(t, st, "CheckViewer")
	d := newContactsDispatcher(t, st)
	t.Cleanup(func() {
		_ = st.Redis.Del(context.Background(), "check:rl:user:"+fmt.Sprintf("%d", viewer.ID)).Err()
	})
	req := &tg.AccountCheckUsernameRequest{Username: "nosuchuser"}
	for i := 0; i < checkUsernameRateMax; i++ {
		if err := serveWire(t, d, viewer.ID, req); err != nil {
			t.Fatalf("check %d err = %v", i+1, err)
		}
	}
	assertFloodWait(t, serveWire(t, d, viewer.ID, req))
}
