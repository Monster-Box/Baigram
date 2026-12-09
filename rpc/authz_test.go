package rpc

import (
	"context"
	"encoding/binary"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/mt"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/mtp"
)

func callHandle(t *testing.T, d *Dispatcher, sess *mtp.Session, sym layerx.Sym, req bin.Object) []byte {
	t.Helper()
	ctor, ok := layerx.Ctor(layerx.L228, sym)
	if !ok {
		t.Fatalf("no ctor for %s", layerx.SymName(sym))
	}
	var b bin.Buffer
	if err := req.Encode(&b); err != nil {
		t.Fatalf("encode %s: %v", layerx.SymName(sym), err)
	}
	out, err := d.Handle(context.Background(), sess, &mtp.Envelope{}, 123, ctor, b.Buf)
	if err != nil {
		t.Fatalf("handle %s: %v", layerx.SymName(sym), err)
	}
	return out
}

func rpcErrorCode(out []byte) int32 {
	if len(out) < 20 || binary.LittleEndian.Uint32(out[12:16]) != mt.RPCErrorTypeID {
		return 0
	}
	return int32(binary.LittleEndian.Uint32(out[16:20]))
}

func TestHandleRejectsUnauthenticatedBusinessRPC(t *testing.T) {
	d := NewDispatcher(nil)
	out := callHandle(t, d, &mtp.Session{}, layerx.SymUpdatesGetState, &tg.UpdatesGetStateRequest{})
	if got := rpcErrorCode(out); got != 401 {
		t.Fatalf("unauthenticated updates.getState code = %d, want 401", got)
	}
}

func TestHandleAllowsPreLoginRPC(t *testing.T) {
	d := NewDispatcher(nil)
	out := callHandle(t, d, &mtp.Session{}, layerx.SymHelpGetConfig, &tg.HelpGetConfigRequest{})
	if rpcErrorCode(out) == 401 {
		t.Fatal("pre-login help.getConfig was rejected")
	}
}

func TestHandleAllowsAuthenticatedBusinessRPC(t *testing.T) {
	d := NewDispatcher(nil)
	sess := &mtp.Session{}
	sess.SetUserID(42)
	out := callHandle(t, d, sess, layerx.SymUpdatesGetState, &tg.UpdatesGetStateRequest{})
	if rpcErrorCode(out) == 401 {
		t.Fatal("authenticated updates.getState was rejected")
	}
}

func TestHandlerDeniesCrossUserAccess(t *testing.T) {
	d := NewDispatcher(nil)
	sym := layerx.SymMessagesGetPinnedDialogs
	ctor, ok := layerx.Ctor(layerx.L228, sym)
	if !ok {
		t.Fatalf("no ctor for %s", layerx.SymName(sym))
	}
	if err := d.table.Add(sym, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		if err := requireSameUser(ctx, 99); err != nil {
			return nil, err
		}
		return &tg.BoolTrue{}, nil
	}); err != nil {
		t.Fatalf("register handler: %v", err)
	}

	sess := &mtp.Session{}
	sess.SetUserID(1)
	var b bin.Buffer
	if err := (&tg.MessagesGetPinnedDialogsRequest{FolderID: 0}).Encode(&b); err != nil {
		t.Fatalf("encode: %v", err)
	}
	out, err := d.Handle(context.Background(), sess, &mtp.Envelope{}, 123, ctor, b.Buf)
	if err != nil {
		t.Fatalf("handle: %v", err)
	}
	if got := rpcErrorCode(out); got != 400 {
		t.Fatalf("cross-user access code = %d, want 400", got)
	}
}
