package rpc

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

func translateServer(t *testing.T, body string, status int, expectKey bool) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Errorf("parse form: %v", err)
		}
		if r.Form.Get("q") == "" {
			t.Errorf("missing q, method=%s", r.Method)
		}
		if expectKey {
			if r.URL.Query().Get("key") != "test-key" {
				t.Errorf("missing api key, query=%s", r.URL.RawQuery)
			}
		} else if r.URL.Query().Get("key") != "" {
			t.Errorf("unexpected api key, query=%s", r.URL.RawQuery)
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func setTranslateKeyForTest(t *testing.T, key string) {
	t.Helper()
	translateKeyMu.RLock()
	prev := translateKey
	translateKeyMu.RUnlock()
	SetTranslateKey(key)
	t.Cleanup(func() { SetTranslateKey(prev) })
}

func swapTranslateQuota(t *testing.T, q *userQuota) {
	t.Helper()
	old := translateQuota
	translateQuota = q
	t.Cleanup(func() { translateQuota = old })
}

func swapTranslateInflight(t *testing.T, lim *userInflight) {
	t.Helper()
	old := translateInflight
	translateInflight = lim
	t.Cleanup(func() { translateInflight = old })
}

func translateRaw(d *Dispatcher, sess *mtp.Session, req bin.Object) (layerx.Out, error) {
	var b bin.Buffer
	if err := req.Encode(&b); err != nil {
		return nil, err
	}
	taken, err := d.table.TakeOpt(layerx.Canon, &b, layerx.Opts{})
	if err != nil {
		return nil, err
	}
	return d.table.Serve(withRPCSession(context.Background(), sess), taken)
}

func translateTextReq() *tg.MessagesTranslateTextRequest {
	req := &tg.MessagesTranslateTextRequest{ToLang: "zh"}
	req.SetText([]tg.TextWithEntities{{Text: "hello"}})
	return req
}

func TestParseFreeTranslate(t *testing.T) {
	out, err := parseFreeTranslate([]byte(`[[["你好","hello",null,null,10],["世界","world",null,null,10]],null,"en"]`))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if out != "你好世界" {
		t.Fatalf("out = %q", out)
	}
	if _, err := parseFreeTranslate([]byte(`[]`)); err == nil {
		t.Fatal("expected error for empty root")
	}
}

func TestTranslateTextFree(t *testing.T) {
	srv := translateServer(t, `[[["你好","hello",null,null,10]],null,"en"]`, http.StatusOK, false)
	old := translateFreeURL
	translateFreeURL = srv.URL
	t.Cleanup(func() { translateFreeURL = old })
	setTranslateKeyForTest(t, "")

	d := NewDispatcher(nil)
	req := &tg.MessagesTranslateTextRequest{ToLang: "zh"}
	req.SetText([]tg.TextWithEntities{{Text: "hello"}})

	out, err := callRPCAtCanon(t, d, testSession(1), req)
	if err != nil {
		t.Fatalf("translate: %v", err)
	}
	res, ok := out.(*tg.MessagesTranslateResult)
	if !ok || len(res.Result) != 1 || res.Result[0].Text != "你好" {
		t.Fatalf("result = %#v", out)
	}
}

func TestTranslateTextWithKey(t *testing.T) {
	srv := translateServer(t, `{"data":{"translations":[{"translatedText":"你好"}]}}`, http.StatusOK, true)
	old := translatePaidURL
	translatePaidURL = srv.URL
	t.Cleanup(func() { translatePaidURL = old })
	setTranslateKeyForTest(t, "test-key")

	d := NewDispatcher(nil)
	req := &tg.MessagesTranslateTextRequest{ToLang: "zh"}
	req.SetText([]tg.TextWithEntities{{Text: "hello"}})

	out, err := callRPCAtCanon(t, d, testSession(1), req)
	if err != nil {
		t.Fatalf("translate: %v", err)
	}
	res, ok := out.(*tg.MessagesTranslateResult)
	if !ok || len(res.Result) != 1 || res.Result[0].Text != "你好" {
		t.Fatalf("result = %#v", out)
	}
}

func TestTranslateTextQuota(t *testing.T) {
	srv := translateServer(t, ``, http.StatusTooManyRequests, false)
	old := translateFreeURL
	translateFreeURL = srv.URL
	t.Cleanup(func() { translateFreeURL = old })
	setTranslateKeyForTest(t, "")

	d := NewDispatcher(nil)
	req := &tg.MessagesTranslateTextRequest{ToLang: "zh"}
	req.SetText([]tg.TextWithEntities{{Text: "hello"}})

	_, err := callRPCAtCanon(t, d, testSession(1), req)
	if msg := langPackErrMessage(t, err); msg != "TRANSLATE_REQ_QUOTA_EXCEEDED" {
		t.Fatalf("err = %s", msg)
	}
}

func TestTranslateTextValidation(t *testing.T) {
	d := NewDispatcher(nil)

	req := &tg.MessagesTranslateTextRequest{ToLang: "!!"}
	req.SetText([]tg.TextWithEntities{{Text: "hello"}})
	if _, err := callRPCAtCanon(t, d, testSession(1), req); langPackErrMessage(t, err) != "TO_LANG_INVALID" {
		t.Fatalf("bad lang accepted")
	}

	req = &tg.MessagesTranslateTextRequest{ToLang: "zh"}
	req.SetText([]tg.TextWithEntities{{Text: "   "}})
	if _, err := callRPCAtCanon(t, d, testSession(1), req); langPackErrMessage(t, err) != "INPUT_TEXT_EMPTY" {
		t.Fatalf("blank text accepted")
	}

	req = &tg.MessagesTranslateTextRequest{ToLang: "zh"}
	if _, err := callRPCAtCanon(t, d, testSession(1), req); langPackErrMessage(t, err) != "INPUT_TEXT_EMPTY" {
		t.Fatalf("empty request accepted")
	}
}

func TestTranslateQuotaPerUser(t *testing.T) {
	srv := translateServer(t, `[[["你好","hello",null,null,10]],null,"en"]`, http.StatusOK, false)
	oldURL := translateFreeURL
	translateFreeURL = srv.URL
	t.Cleanup(func() { translateFreeURL = oldURL })
	setTranslateKeyForTest(t, "")

	swapTranslateQuota(t, newUserQuota(0, 2))

	d := NewDispatcher(nil)
	makeReq := func() *tg.MessagesTranslateTextRequest {
		req := &tg.MessagesTranslateTextRequest{ToLang: "zh"}
		req.SetText([]tg.TextWithEntities{{Text: "hello"}})
		return req
	}

	for i := 0; i < 2; i++ {
		if _, err := callRPCAtCanon(t, d, testSession(1), makeReq()); err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
	_, err := callRPCAtCanon(t, d, testSession(1), makeReq())
	if msg := langPackErrMessage(t, err); msg != "TRANSLATE_REQ_QUOTA_EXCEEDED" {
		t.Fatalf("third call err = %s", msg)
	}
	if _, err := callRPCAtCanon(t, d, testSession(2), makeReq()); err != nil {
		t.Fatalf("other user throttled: %v", err)
	}
}

func TestTranslateTextModeConflict(t *testing.T) {
	srv := translateServer(t, `[[["你好","hello",null,null,10]],null,"en"]`, http.StatusOK, false)
	old := translateFreeURL
	translateFreeURL = srv.URL
	t.Cleanup(func() { translateFreeURL = old })

	d := NewDispatcher(nil)
	req := &tg.MessagesTranslateTextRequest{ToLang: "zh"}
	req.SetPeer(inputPeerOf(&database.User{ID: 1, AccessHash: 1}))
	req.SetID([]int{1})
	req.SetText([]tg.TextWithEntities{{Text: "hello"}})
	if _, err := callRPCAtCanon(t, d, testSession(1), req); langPackErrMessage(t, err) != "INPUT_TEXT_EMPTY" {
		t.Fatalf("both modes accepted")
	}
}

func TestTranslateTextSkipsBlankMessages(t *testing.T) {
	srv := translateServer(t, `[[["你好","hello",null,null,10]],null,"en"]`, http.StatusOK, false)
	old := translateFreeURL
	translateFreeURL = srv.URL
	t.Cleanup(func() { translateFreeURL = old })
	setTranslateKeyForTest(t, "")
	swapTranslateQuota(t, newUserQuota(0, 100))

	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "BlkA")
	time.Sleep(time.Millisecond)
	bob := newTestUser(t, st, "BlkB")
	ctx := context.Background()

	media, _, _, err := d.sendPrivateMessage(ctx, st, bob.ID, alice, privateSend{
		date: int(time.Now().Unix()), randomID: 9301,
	})
	if err != nil {
		t.Fatalf("seed media message: %v", err)
	}
	text, _, _, err := d.sendPrivateMessage(ctx, st, bob.ID, alice, privateSend{
		text: "hello", date: int(time.Now().Unix()), randomID: 9302,
	})
	if err != nil {
		t.Fatalf("seed text message: %v", err)
	}

	req := &tg.MessagesTranslateTextRequest{ToLang: "zh"}
	req.SetPeer(inputPeerOf(bob))
	req.SetID([]int{int(media.ID), int(text.ID)})
	out, err := callRPCAtCanon(t, d, testSession(alice.ID), req)
	if err != nil {
		t.Fatalf("translate batch: %v", err)
	}
	res, ok := out.(*tg.MessagesTranslateResult)
	if !ok || len(res.Result) != 2 {
		t.Fatalf("result = %#v", out)
	}
	if res.Result[0].Text != "" {
		t.Fatalf("media entry = %q", res.Result[0].Text)
	}
	if res.Result[1].Text != "你好" {
		t.Fatalf("text entry = %q", res.Result[1].Text)
	}
}

func TestTranslationsDisabledInFullUser(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "FuA")
	time.Sleep(time.Millisecond)
	bob := newTestUser(t, st, "FuB")
	ctx := context.Background()

	if err := st.SetPeerTranslationsDisabled(ctx, alice.ID, bob.ID, true); err != nil {
		t.Fatalf("seed setting: %v", err)
	}
	out, err := callRPCAtCanon(t, d, testSession(alice.ID), &tg.UsersGetFullUserRequest{ID: &tg.InputUser{UserID: bob.ID, AccessHash: bob.AccessHash}})
	if err != nil {
		t.Fatalf("getFullUser: %v", err)
	}
	res, ok := out.(*tg.UsersUserFull)
	if !ok {
		t.Fatalf("out type %T", out)
	}
	if !res.FullUser.GetTranslationsDisabled() {
		t.Fatal("translations_disabled not set")
	}

	out, err = callRPCAtCanon(t, d, testSession(bob.ID), &tg.UsersGetFullUserRequest{ID: &tg.InputUser{UserID: alice.ID, AccessHash: alice.AccessHash}})
	if err != nil {
		t.Fatalf("getFullUser other: %v", err)
	}
	res, ok = out.(*tg.UsersUserFull)
	if !ok {
		t.Fatalf("out type %T", out)
	}
	if res.FullUser.GetTranslationsDisabled() {
		t.Fatal("setting leaked to the other side")
	}
}

func TestTranslateQuotaCostsPerItem(t *testing.T) {
	srv := translateServer(t, `[[["你好","hello",null,null,10]],null,"en"]`, http.StatusOK, false)
	oldURL := translateFreeURL
	translateFreeURL = srv.URL
	t.Cleanup(func() { translateFreeURL = oldURL })
	setTranslateKeyForTest(t, "")

	swapTranslateQuota(t, newUserQuota(0, 3))

	d := NewDispatcher(nil)
	batch := func() *tg.MessagesTranslateTextRequest {
		req := &tg.MessagesTranslateTextRequest{ToLang: "zh"}
		req.SetText([]tg.TextWithEntities{{Text: "hello"}, {Text: "world"}})
		return req
	}

	if _, err := callRPCAtCanon(t, d, testSession(1), batch()); err != nil {
		t.Fatalf("first batch: %v", err)
	}
	_, err := callRPCAtCanon(t, d, testSession(1), batch())
	if msg := langPackErrMessage(t, err); msg != "TRANSLATE_REQ_QUOTA_EXCEEDED" {
		t.Fatalf("second batch err = %s", msg)
	}
}

func TestTranslateInflightCapPerUser(t *testing.T) {
	entered := make(chan struct{}, 8)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entered <- struct{}{}
		<-release
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `[[["你好","hello",null,null,10]],null,"en"]`)
	}))
	t.Cleanup(srv.Close)

	oldURL := translateFreeURL
	translateFreeURL = srv.URL
	t.Cleanup(func() { translateFreeURL = oldURL })
	setTranslateKeyForTest(t, "")
	swapTranslateQuota(t, newUserQuota(1000, 1000))
	swapTranslateInflight(t, newUserInflight(2))

	d := NewDispatcher(nil)
	sess1 := testSession(1)
	sess2 := testSession(2)

	var wg sync.WaitGroup
	results := make(chan error, 4)

	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := translateRaw(d, sess1, translateTextReq())
			results <- err
		}()
	}
	for i := 0; i < 2; i++ {
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("upstream never reached")
		}
	}

	_, err := translateRaw(d, sess1, translateTextReq())
	if msg := langPackErrMessage(t, err); msg != "TRANSLATE_REQ_QUOTA_EXCEEDED" {
		t.Fatalf("third concurrent call err = %s", msg)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		_, err := translateRaw(d, sess2, translateTextReq())
		results <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("other user starved by one account")
	}

	close(release)
	wg.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatalf("blocked call failed: %v", err)
		}
	}

	first := translateInflight.acquire(1)
	second := translateInflight.acquire(1)
	if !first || !second {
		if first {
			translateInflight.release(1)
		}
		if second {
			translateInflight.release(1)
		}
		t.Fatal("inflight slots not released")
	}
	translateInflight.release(1)
	translateInflight.release(1)
}

func TestTranslateDisabled(t *testing.T) {
	prevEnabled := translateEnabled.Load()
	SetTranslateEnabled(false)
	t.Cleanup(func() { SetTranslateEnabled(prevEnabled) })

	d := NewDispatcher(nil)
	req := &tg.MessagesTranslateTextRequest{ToLang: "zh"}
	req.SetText([]tg.TextWithEntities{{Text: "hello"}})
	_, err := callRPCAtCanon(t, d, testSession(1), req)
	if msg := langPackErrMessage(t, err); msg != "TRANSLATIONS_DISABLED" {
		t.Fatalf("err = %s", msg)
	}
}

func TestTranslateRejectsUnknownLanguage(t *testing.T) {
	d := NewDispatcher(nil)
	req := &tg.MessagesTranslateTextRequest{ToLang: "zzz"}
	req.SetText([]tg.TextWithEntities{{Text: "hello"}})
	_, err := callRPCAtCanon(t, d, testSession(1), req)
	if msg := langPackErrMessage(t, err); msg != "TO_LANG_INVALID" {
		t.Fatalf("err = %s", msg)
	}

	srv := translateServer(t, `[[["你好","hello",null,null,10]],null,"en"]`, http.StatusOK, false)
	old := translateFreeURL
	translateFreeURL = srv.URL
	t.Cleanup(func() { translateFreeURL = old })

	req = &tg.MessagesTranslateTextRequest{ToLang: "zh-hans"}
	req.SetText([]tg.TextWithEntities{{Text: "hello"}})
	if _, err := callRPCAtCanon(t, d, testSession(1), req); err != nil {
		if msg := langPackErrMessage(t, err); msg == "TO_LANG_INVALID" {
			t.Fatal("zh-hans rejected")
		}
	}
}

func TestTogglePeerTranslations(t *testing.T) {
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "TgA")
	time.Sleep(time.Millisecond)
	bob := newTestUser(t, st, "TgB")
	time.Sleep(time.Millisecond)
	carol := newTestUser(t, st, "TgC")
	ctx := context.Background()

	out, err := callRPCAtCanon(t, d, testSession(alice.ID), &tg.MessagesTogglePeerTranslationsRequest{
		Disabled: true,
		Peer:     inputPeerOf(bob),
	})
	if err != nil {
		t.Fatalf("toggle: %v", err)
	}
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("out type %T", out)
	}
	disabled, err := st.PeerTranslationsDisabled(ctx, alice.ID, bob.ID)
	if err != nil {
		t.Fatalf("read setting: %v", err)
	}
	if !disabled {
		t.Fatal("setting not stored")
	}

	forged := &tg.InputPeerUser{UserID: bob.ID, AccessHash: bob.AccessHash + 1}
	_, err = callRPCAtCanon(t, d, testSession(carol.ID), &tg.MessagesTogglePeerTranslationsRequest{
		Disabled: true,
		Peer:     forged,
	})
	if msg := langPackErrMessage(t, err); msg != "PEER_ID_INVALID" {
		t.Fatalf("forged access hash err = %s", msg)
	}
	disabled, err = st.PeerTranslationsDisabled(ctx, carol.ID, bob.ID)
	if err != nil {
		t.Fatalf("read other setting: %v", err)
	}
	if disabled {
		t.Fatal("forged request wrote a row")
	}
}

func TestTranslateTextMessageAccess(t *testing.T) {
	srv := translateServer(t, `[[["你好","hello",null,null,10]],null,"en"]`, http.StatusOK, false)
	old := translateFreeURL
	translateFreeURL = srv.URL
	t.Cleanup(func() { translateFreeURL = old })
	setTranslateKeyForTest(t, "")

	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	alice := newTestUser(t, st, "TrA")
	time.Sleep(time.Millisecond)
	bob := newTestUser(t, st, "TrB")
	time.Sleep(time.Millisecond)
	carol := newTestUser(t, st, "TrC")
	ctx := context.Background()

	msg, _, _, err := d.sendPrivateMessage(ctx, st, bob.ID, alice, privateSend{
		text: "hello", date: int(time.Now().Unix()), randomID: 9101,
	})
	if err != nil {
		t.Fatalf("seed message: %v", err)
	}

	req := &tg.MessagesTranslateTextRequest{ToLang: "zh"}
	req.SetPeer(inputPeerOf(bob))
	req.SetID([]int{int(msg.ID)})
	out, err := callRPCAtCanon(t, d, testSession(alice.ID), req)
	if err != nil {
		t.Fatalf("alice translate: %v", err)
	}
	res, ok := out.(*tg.MessagesTranslateResult)
	if !ok || len(res.Result) != 1 || res.Result[0].Text != "你好" {
		t.Fatalf("result = %#v", out)
	}

	req = &tg.MessagesTranslateTextRequest{ToLang: "zh"}
	req.SetPeer(inputPeerOf(alice))
	req.SetID([]int{int(msg.ID)})
	_, err = callRPCAtCanon(t, d, testSession(carol.ID), req)
	if msg := langPackErrMessage(t, err); msg != "MSG_ID_INVALID" {
		t.Fatalf("carol err = %s", msg)
	}
}
