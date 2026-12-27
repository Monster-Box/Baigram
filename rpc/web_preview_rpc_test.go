package rpc

import (
	"encoding/binary"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/Monster-Box/Baigram/mtp"
	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/mt"
	"github.com/gotd/td/tg"
)

func TestGetWebPagePreviewRequiresAuth(t *testing.T) {
	d := NewDispatcher(nil)
	out := callHandle(t, d, &mtp.Session{}, layerx.SymMessagesGetWebPagePreview,
		&tg.MessagesGetWebPagePreviewRequest{Message: "https://example.com"})
	if got := rpcErrorCode(out); got != 401 {
		t.Fatalf("unauthenticated getWebPagePreview code = %d, want 401", got)
	}
	if msg := rpcErrorMessage(out); msg != "AUTH_KEY_UNREGISTERED" {
		t.Fatalf("unauthenticated getWebPagePreview message = %q, want AUTH_KEY_UNREGISTERED", msg)
	}
}

func TestGetWebPagePreviewBlocksInternalURL(t *testing.T) {
	st := openTestStore(t)
	d := NewDispatcher(nil)
	d.SetStore(st)
	user := newTestUser(t, st, "PreviewRPC")
	sess := authorizedTestSession(t, d, user.ID)

	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.Header().Set("Content-Type", "text/html")
		_, _ = io.WriteString(w, `<html><head><meta property="og:title" content="INTERNAL SECRET"></head></html>`)
	}))
	defer srv.Close()

	out := callHandle(t, d, sess, layerx.SymMessagesGetWebPagePreview,
		&tg.MessagesGetWebPagePreviewRequest{Message: srv.URL + "/secret"})
	if len(out) < 12 || binary.LittleEndian.Uint32(out[0:4]) != mt.RPCResultTypeID {
		t.Fatalf("getWebPagePreview rpc error %d %s", rpcErrorCode(out), rpcErrorMessage(out))
	}
	obj, err := layerx.Get(&bin.Buffer{Buf: out[12:]}, layerx.L228)
	if err != nil {
		t.Fatalf("decode response: %v", err)
	}
	res, ok := obj.(*tg.MessagesWebPagePreview)
	if !ok {
		t.Fatalf("response = %T, want *tg.MessagesWebPagePreview", obj)
	}
	if _, empty := res.Media.(*tg.MessageMediaEmpty); !empty {
		t.Fatalf("internal URL leaked preview media: %#v", res.Media)
	}
	if atomic.LoadInt32(&hits) != 0 {
		t.Fatalf("internal URL reached upstream %d times", atomic.LoadInt32(&hits))
	}
}
