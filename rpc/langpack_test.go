package rpc

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

const langPackFixtureManifest = `{
  "generated_at": "2026-01-01T00:00:00Z",
  "entries": [
    {
      "platform": "ios",
      "lang": "en",
      "name": "English",
      "native_name": "English",
      "official": true,
      "plural_code": "en",
      "version": 42,
      "strings": 4,
      "translated_count": 4,
      "file": "ios/en.json",
      "status": "ok"
    },
    {
      "platform": "ios",
      "lang": "de",
      "name": "German",
      "native_name": "Deutsch",
      "official": true,
      "plural_code": "de",
      "version": 7,
      "strings": 1,
      "translated_count": 1,
      "file": "ios/de.json",
      "status": "ok"
    },
    {
      "platform": "ios",
      "lang": "xx",
      "status": "error",
      "file": ""
    },
    {
      "platform": "tdesktop",
      "lang": "en",
      "name": "English",
      "native_name": "English",
      "official": true,
      "plural_code": "en",
      "version": 5,
      "strings": 1,
      "translated_count": 1,
      "file": "tdesktop/en.json",
      "status": "ok"
    }
  ]
}`

const langPackFixtureEN = `{
  "platform": "ios",
  "lang_code": "en",
  "name": "English",
  "native_name": "English",
  "official": true,
  "plural_code": "en",
  "strings_count": 4,
  "translated_count": 4,
  "version": 42,
  "from_version": 0,
  "strings": {
    "AUTH_REGION": "Login from %1$@",
    "AddGifts.AddGifts": {"one": "Add %@ Gift", "other": "Add %@ Gifts"},
    "Gone": null,
    "NoOther": {"one": "Only one"}
  }
}`

const langPackFixtureDE = `{
  "platform": "ios",
  "lang_code": "de",
  "name": "German",
  "native_name": "Deutsch",
  "official": true,
  "plural_code": "de",
  "strings_count": 1,
  "translated_count": 1,
  "version": 7,
  "from_version": 0,
  "strings": {
    "AUTH_REGION": "Anmeldung von %1$@"
  }
}`

const langPackFixtureDesktopEN = `{
  "platform": "tdesktop",
  "lang_code": "en",
  "name": "English",
  "native_name": "English",
  "official": true,
  "plural_code": "en",
  "strings_count": 1,
  "translated_count": 1,
  "version": 5,
  "from_version": 0,
  "strings": {
    "lng_menu_settings": "Settings"
  }
}`

func langPackFixture(t *testing.T) string {
	t.Helper()
	prevStore := langPackSnapshot()
	prevRate := langPackRate
	prevSlots := langPackInflightSlots

	dir := t.TempDir()
	writeLangPackFiles(t, dir, map[string]string{
		"manifest.json":    langPackFixtureManifest,
		"ios/en.json":      langPackFixtureEN,
		"ios/de.json":      langPackFixtureDE,
		"tdesktop/en.json": langPackFixtureDesktopEN,
	})
	if err := LoadLangPacks(dir); err != nil {
		t.Fatalf("load langpacks: %v", err)
	}
	langPackRate = newLangPackRateLimiter(0, 0)
	langPackInflightSlots = make(chan struct{}, langPackInflightCap)
	t.Cleanup(func() {
		langPackRate = prevRate
		langPackInflightSlots = prevSlots
		langPacksMu.Lock()
		langPacks = prevStore
		langPacksMu.Unlock()
	})
	return dir
}

func writeLangPackFiles(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, body := range files {
		full := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("mkdir for %s: %v", name, err)
		}
		if err := os.WriteFile(full, []byte(body), 0o644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
}

func langPackErrMessage(t *testing.T, err error) string {
	t.Helper()
	var e *tgerr.Error
	if !errors.As(err, &e) {
		t.Fatalf("expected rpc error, got %v", err)
	}
	return e.Message
}

func TestLoadLangPacksMissingDir(t *testing.T) {
	if err := LoadLangPacks(filepath.Join(t.TempDir(), "nope")); err == nil {
		t.Fatal("expected error for missing directory")
	}
}

func TestLangPackGetLanguages(t *testing.T) {
	langPackFixture(t)
	d := NewDispatcher(nil)

	out, err := callRPCAtCanon(t, d, testSession(1), &tg.LangpackGetLanguagesRequest{LangPack: "ios"})
	if err != nil {
		t.Fatalf("getLanguages: %v", err)
	}
	v, ok := out.(langPackLanguageVector)
	if !ok {
		t.Fatalf("out type %T", out)
	}
	if len(v) != 2 {
		t.Fatalf("languages = %d", len(v))
	}
	if v[0].LangCode != "de" || v[1].LangCode != "en" {
		t.Fatalf("order = %q %q", v[0].LangCode, v[1].LangCode)
	}
	if v[1].Name != "English" || v[1].StringsCount != 4 || !v[1].Official {
		t.Fatalf("en metadata = %+v", v[1])
	}

	_, err = callRPCAtCanon(t, d, testSession(1), &tg.LangpackGetLanguagesRequest{LangPack: "bogus"})
	if msg := langPackErrMessage(t, err); msg != "LANG_PACK_INVALID" {
		t.Fatalf("err = %s", msg)
	}
}

func TestLangPackGetLanguage(t *testing.T) {
	langPackFixture(t)
	d := NewDispatcher(nil)

	out, err := callRPCAtCanon(t, d, testSession(1), &tg.LangpackGetLanguageRequest{LangPack: "ios", LangCode: "de"})
	if err != nil {
		t.Fatalf("getLanguage: %v", err)
	}
	l, ok := out.(*tg.LangPackLanguage)
	if !ok {
		t.Fatalf("out type %T", out)
	}
	if l.LangCode != "de" || l.NativeName != "Deutsch" {
		t.Fatalf("language = %+v", l)
	}

	_, err = callRPCAtCanon(t, d, testSession(1), &tg.LangpackGetLanguageRequest{LangPack: "ios", LangCode: "zz"})
	if msg := langPackErrMessage(t, err); msg != "LANG_CODE_NOT_SUPPORTED" {
		t.Fatalf("err = %s", msg)
	}
}

func TestLangPackGetLangPack(t *testing.T) {
	langPackFixture(t)
	d := NewDispatcher(nil)

	out, err := callRPCAtCanon(t, d, testSession(1), &tg.LangpackGetLangPackRequest{LangPack: "ios", LangCode: "en"})
	if err != nil {
		t.Fatalf("getLangPack: %v", err)
	}
	diff, ok := out.(*tg.LangPackDifference)
	if !ok {
		t.Fatalf("out type %T", out)
	}
	if diff.LangCode != "en" || diff.Version != 42 || diff.FromVersion != 0 {
		t.Fatalf("difference = %+v", diff)
	}
	if len(diff.Strings) != 4 {
		t.Fatalf("strings = %d", len(diff.Strings))
	}

	byKey := make(map[string]tg.LangPackStringClass, len(diff.Strings))
	for _, s := range diff.Strings {
		byKey[langPackKey(s)] = s
	}
	plain, ok := byKey["AUTH_REGION"].(*tg.LangPackString)
	if !ok || plain.Value != "Login from %1$@" {
		t.Fatalf("plain = %#v", byKey["AUTH_REGION"])
	}
	plural, ok := byKey["AddGifts.AddGifts"].(*tg.LangPackStringPluralized)
	if !ok {
		t.Fatalf("plural = %#v", byKey["AddGifts.AddGifts"])
	}
	one, _ := plural.GetOneValue()
	other := plural.GetOtherValue()
	if one != "Add %@ Gift" || other != "Add %@ Gifts" {
		t.Fatalf("plural values = %q %q", one, other)
	}
	if _, ok := byKey["Gone"].(*tg.LangPackStringDeleted); !ok {
		t.Fatalf("deleted = %#v", byKey["Gone"])
	}
	fallback, ok := byKey["NoOther"].(*tg.LangPackStringPluralized)
	if !ok {
		t.Fatalf("no-other plural = %#v", byKey["NoOther"])
	}
	if got := fallback.GetOtherValue(); got != "Only one" {
		t.Fatalf("other fallback = %q", got)
	}
}

func langPackKey(s tg.LangPackStringClass) string {
	switch v := s.(type) {
	case *tg.LangPackString:
		return v.Key
	case *tg.LangPackStringPluralized:
		return v.Key
	case *tg.LangPackStringDeleted:
		return v.Key
	}
	return ""
}

func TestLangPackGetStrings(t *testing.T) {
	langPackFixture(t)
	d := NewDispatcher(nil)

	out, err := callRPCAtCanon(t, d, testSession(1), &tg.LangpackGetStringsRequest{
		LangPack: "ios", LangCode: "en",
		Keys: []string{"AUTH_REGION", "Missing"},
	})
	if err != nil {
		t.Fatalf("getStrings: %v", err)
	}
	v, ok := out.(langPackStringVector)
	if !ok {
		t.Fatalf("out type %T", out)
	}
	if len(v) != 2 {
		t.Fatalf("strings = %d", len(v))
	}
	if s, ok := v[0].(*tg.LangPackString); !ok || s.Value != "Login from %1$@" {
		t.Fatalf("first = %#v", v[0])
	}
	if _, ok := v[1].(*tg.LangPackStringDeleted); !ok {
		t.Fatalf("missing key = %#v", v[1])
	}

	_, err = callRPCAtCanon(t, d, testSession(1), &tg.LangpackGetStringsRequest{LangPack: "ios", LangCode: "en"})
	if msg := langPackErrMessage(t, err); msg != "BAD_REQUEST" {
		t.Fatalf("empty keys err = %s", msg)
	}
}

func TestLangPackGetDifference(t *testing.T) {
	langPackFixture(t)
	d := NewDispatcher(nil)
	sess := testSession(1)
	sess.ID = 4242

	out, err := callRPCAtCanon(t, d, sess, &tg.LangpackGetDifferenceRequest{FromVersion: 0})
	if err != nil {
		t.Fatalf("unbound difference: %v", err)
	}
	if diff, ok := out.(*tg.LangPackDifference); !ok || diff.Version != 5 || len(diff.Strings) != 1 {
		t.Fatalf("default pack = %#v", out)
	}

	if _, err := callRPCAtCanon(t, d, sess, &tg.LangpackGetLangPackRequest{LangPack: "ios", LangCode: "en"}); err != nil {
		t.Fatalf("bind: %v", err)
	}

	out, err = callRPCAtCanon(t, d, sess, &tg.LangpackGetDifferenceRequest{FromVersion: 42})
	if err != nil {
		t.Fatalf("difference same version: %v", err)
	}
	if diff, ok := out.(*tg.LangPackDifference); !ok || len(diff.Strings) != 0 || diff.Version != 42 {
		t.Fatalf("same version = %#v", out)
	}

	out, err = callRPCAtCanon(t, d, sess, &tg.LangpackGetDifferenceRequest{FromVersion: 0})
	if err != nil {
		t.Fatalf("difference full: %v", err)
	}
	if diff, ok := out.(*tg.LangPackDifference); !ok || len(diff.Strings) != 4 || diff.FromVersion != 0 {
		t.Fatalf("full = %#v", out)
	}

	out, err = callRPCAtCanon(t, d, sess, &tg.LangpackGetDifferenceRequest{FromVersion: 99})
	if err != nil {
		t.Fatalf("future version: %v", err)
	}
	if diff, ok := out.(*tg.LangPackDifference); !ok || diff.FromVersion != 0 || len(diff.Strings) != 4 {
		t.Fatalf("future version = %#v", out)
	}
	_, err = callRPCAtCanon(t, d, sess, &tg.LangpackGetDifferenceRequest{FromVersion: -1})
	if msg := langPackErrMessage(t, err); msg != "LANG_PACK_INVALID" {
		t.Fatalf("negative version err = %s", msg)
	}
}

func TestLangPackBindingIsolatedPerSession(t *testing.T) {
	langPackFixture(t)
	d := NewDispatcher(nil)
	alice := testSession(1)
	alice.ID = 1001
	bob := testSession(2)
	bob.ID = 1002

	if _, err := callRPCAtCanon(t, d, alice, &tg.LangpackGetLangPackRequest{LangPack: "ios", LangCode: "en"}); err != nil {
		t.Fatalf("alice getLangPack: %v", err)
	}
	out, err := callRPCAtCanon(t, d, bob, &tg.LangpackGetDifferenceRequest{FromVersion: 0})
	if err != nil {
		t.Fatalf("bob difference: %v", err)
	}
	if diff, ok := out.(*tg.LangPackDifference); !ok || diff.Version != 5 {
		t.Fatalf("bob should get the default pack, got: %#v", out)
	}
}

func TestLangPackUsesSessionLangPack(t *testing.T) {
	langPackFixture(t)
	d := NewDispatcher(nil)
	sess := testSession(1)
	sess.SetLanguage("ios", "en")

	out, err := callRPCAtCanon(t, d, sess, &tg.LangpackGetLanguagesRequest{})
	if err != nil {
		t.Fatalf("getLanguages: %v", err)
	}
	v, ok := out.(langPackLanguageVector)
	if !ok || len(v) != 2 || v[1].LangCode != "en" {
		t.Fatalf("languages = %#v", out)
	}
}

func TestLangPackDefaultsToTDesktop(t *testing.T) {
	langPackFixture(t)
	d := NewDispatcher(nil)

	out, err := callRPCAtCanon(t, d, testSession(1), &tg.LangpackGetLanguagesRequest{})
	if err != nil {
		t.Fatalf("getLanguages: %v", err)
	}
	v, ok := out.(langPackLanguageVector)
	if !ok || len(v) != 1 || v[0].LangCode != "en" {
		t.Fatalf("languages = %#v", out)
	}
}

func TestLangPackWireEncoding(t *testing.T) {
	langPackFixture(t)
	d := NewDispatcher(nil)
	sess := testSession(1)

	var req bin.Buffer
	if err := (&tg.LangpackGetLangPackRequest{LangPack: "ios", LangCode: "en"}).Encode(&req); err != nil {
		t.Fatalf("encode request: %v", err)
	}
	taken, err := d.table.TakeOpt(layerx.L228, &req, layerx.Opts{})
	if err != nil {
		t.Fatalf("take: %v", err)
	}
	out, err := d.table.Serve(withRPCSession(context.Background(), sess), taken)
	if err != nil {
		t.Fatalf("serve: %v", err)
	}
	var b bin.Buffer
	if err := taken.Mark().PutRes(&b, out); err != nil {
		t.Fatalf("encode response: %v", err)
	}
	id, err := b.PeekID()
	if err != nil {
		t.Fatalf("peek: %v", err)
	}
	if id != tg.LangPackDifferenceTypeID {
		t.Fatalf("ctor = %08x", id)
	}

	var vreq bin.Buffer
	if err := (&tg.LangpackGetLanguagesRequest{LangPack: "ios"}).Encode(&vreq); err != nil {
		t.Fatalf("encode languages request: %v", err)
	}
	vtaken, err := d.table.TakeOpt(layerx.L228, &vreq, layerx.Opts{})
	if err != nil {
		t.Fatalf("take languages: %v", err)
	}
	vout, err := d.table.Serve(withRPCSession(context.Background(), sess), vtaken)
	if err != nil {
		t.Fatalf("serve languages: %v", err)
	}
	vec, ok := vout.(interface {
		EncodeVectorAt(*bin.Buffer, layerx.Layer) error
	})
	if !ok {
		t.Fatalf("languages out is not a vector: %T", vout)
	}
	var vb bin.Buffer
	if err := vec.EncodeVectorAt(&vb, layerx.L228); err != nil {
		t.Fatalf("encode languages: %v", err)
	}
	ctor, err := vb.Int()
	if err != nil {
		t.Fatalf("read vector ctor: %v", err)
	}
	if ctor != 0x1cb5c415 {
		t.Fatalf("vector ctor = %08x", ctor)
	}
	count, err := vb.Int()
	if err != nil {
		t.Fatalf("read count: %v", err)
	}
	if count != 2 {
		t.Fatalf("vector count = %d", count)
	}
}

func TestLangPackPersistsUserLanguage(t *testing.T) {
	langPackFixture(t)
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	u := newTestUser(t, st, "LangSave")

	if _, err := callRPCAtCanon(t, d, testSession(u.ID), &tg.LangpackGetLangPackRequest{LangPack: "ios", LangCode: "de"}); err != nil {
		t.Fatalf("getLangPack: %v", err)
	}
	pack, code := "", ""
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		var err error
		pack, code, err = st.UserLanguage(context.Background(), u.ID)
		if err != nil {
			t.Fatalf("read language: %v", err)
		}
		if pack == "ios" && code == "de" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if pack != "ios" || code != "de" {
		t.Fatalf("stored = %q %q", pack, code)
	}
}

func TestLangPackDifferenceUsesStoredLanguage(t *testing.T) {
	langPackFixture(t)
	st := openTestStore(t)
	d := newContactsDispatcher(t, st)
	u := newTestUser(t, st, "LangDiff")
	if err := st.SetUserLanguage(context.Background(), u.ID, "ios", "en"); err != nil {
		t.Fatalf("seed language: %v", err)
	}

	out, err := callRPCAtCanon(t, d, testSession(u.ID), &tg.LangpackGetDifferenceRequest{FromVersion: 0})
	if err != nil {
		t.Fatalf("getDifference: %v", err)
	}
	diff, ok := out.(*tg.LangPackDifference)
	if !ok || diff.LangCode != "en" || diff.Version != 42 || len(diff.Strings) != 4 {
		t.Fatalf("difference = %#v", out)
	}
}

func TestLangPackDifferenceUsesRequestPack(t *testing.T) {
	langPackFixture(t)
	d := NewDispatcher(nil)

	out, err := callRPCAtCanon(t, d, testSession(1), &tg.LangpackGetDifferenceRequest{
		LangPack: "ios", LangCode: "de", FromVersion: 0,
	})
	if err != nil {
		t.Fatalf("getDifference: %v", err)
	}
	diff, ok := out.(*tg.LangPackDifference)
	if !ok || diff.LangCode != "de" || diff.Version != 7 || len(diff.Strings) != 1 {
		t.Fatalf("difference = %#v", out)
	}
}

func TestLangPackDifferenceAtL228(t *testing.T) {
	langPackFixture(t)
	d := NewDispatcher(nil)

	var req bin.Buffer
	if err := (&tg.LangpackGetDifferenceRequest{LangPack: "ios", LangCode: "en", FromVersion: 42}).Encode(&req); err != nil {
		t.Fatalf("encode: %v", err)
	}
	taken, err := d.table.TakeOpt(layerx.L228, &req, layerx.Opts{})
	if err != nil {
		t.Fatalf("take: %v", err)
	}
	out, err := d.table.Serve(withRPCSession(context.Background(), testSession(1)), taken)
	if err != nil {
		t.Fatalf("serve: %v", err)
	}
	diff, ok := out.(*tg.LangPackDifference)
	if !ok || diff.LangCode != "en" || diff.Version != 42 || len(diff.Strings) != 0 {
		t.Fatalf("difference = %#v", out)
	}
}

func TestLangPackPreLogin(t *testing.T) {
	for _, sym := range []layerx.Sym{
		layerx.SymLangpackGetLanguages,
		layerx.SymLangpackGetLanguage,
		layerx.SymLangpackGetLangPack,
		layerx.SymLangpackGetStrings,
		layerx.SymLangpackGetDifference,
	} {
		if !isPreLogin(sym) {
			t.Fatalf("%s must be reachable before login", layerx.SymName(sym))
		}
	}
	for _, sym := range []layerx.Sym{
		layerx.SymMessagesTranslateText,
		layerx.SymMessagesTogglePeerTranslations,
	} {
		if isPreLogin(sym) {
			t.Fatalf("%s must require login", layerx.SymName(sym))
		}
	}
}

func TestLangPackVersionInConfig(t *testing.T) {
	langPackFixture(t)
	d := NewDispatcher(nil)

	sess := testSession(1)
	sess.SetLanguage("ios", "de")
	out, err := callRPCAtCanon(t, d, sess, &tg.HelpGetConfigRequest{})
	if err != nil {
		t.Fatalf("getConfig: %v", err)
	}
	cfg, ok := out.(*tg.Config)
	if !ok {
		t.Fatalf("out type %T", out)
	}
	version, has := cfg.GetLangPackVersion()
	if !has || version != 7 {
		t.Fatalf("lang_pack_version = %d set=%v", version, has)
	}

	plain := testSession(2)
	out, err = callRPCAtCanon(t, d, plain, &tg.HelpGetConfigRequest{})
	if err != nil {
		t.Fatalf("getConfig default: %v", err)
	}
	cfg, ok = out.(*tg.Config)
	if !ok {
		t.Fatalf("out type %T", out)
	}
	version, has = cfg.GetLangPackVersion()
	if !has || version != 5 {
		t.Fatalf("default lang_pack_version = %d set=%v", version, has)
	}

	missing := testSession(3)
	missing.SetLanguage("ios", "pt-br")
	out, err = callRPCAtCanon(t, d, missing, &tg.HelpGetConfigRequest{})
	if err != nil {
		t.Fatalf("getConfig missing pack: %v", err)
	}
	cfg, ok = out.(*tg.Config)
	if !ok {
		t.Fatalf("out type %T", out)
	}
	if _, has := cfg.GetLangPackVersion(); has {
		t.Fatal("advertised a version for a pack that is not served")
	}
}

func TestLangPackConcurrentRequests(t *testing.T) {
	langPackFixture(t)
	d := NewDispatcher(nil)
	sess := testSession(1)

	errCh := make(chan error, 32)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 4; j++ {
				var req bin.Buffer
				if err := (&tg.LangpackGetLangPackRequest{LangPack: "ios", LangCode: "en"}).Encode(&req); err != nil {
					errCh <- err
					return
				}
				taken, err := d.table.TakeOpt(layerx.Canon, &req, layerx.Opts{})
				if err != nil {
					errCh <- err
					return
				}
				out, err := d.table.Serve(withRPCSession(context.Background(), sess), taken)
				if err != nil {
					errCh <- err
					return
				}
				var b bin.Buffer
				if err := taken.Mark().PutRes(&b, out); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent request: %v", err)
	}
}

func TestLangPackNoStore(t *testing.T) {
	langPacksMu.Lock()
	saved := langPacks
	langPacks = nil
	langPacksMu.Unlock()
	t.Cleanup(func() {
		langPacksMu.Lock()
		langPacks = saved
		langPacksMu.Unlock()
	})

	d := NewDispatcher(nil)
	_, err := callRPCAtCanon(t, d, testSession(1), &tg.LangpackGetLanguagesRequest{LangPack: "ios"})
	if msg := langPackErrMessage(t, err); msg != "LANG_PACK_INVALID" {
		t.Fatalf("err = %s", msg)
	}
}

func TestLangPackRateLimited(t *testing.T) {
	langPackFixture(t)
	langPackRate = newLangPackRateLimiter(0.001, 2)
	d := NewDispatcher(nil)

	sess := testSession(1)
	sess.ID = 9001
	for i := 0; i < 2; i++ {
		if _, err := callRPCAtCanon(t, d, sess, &tg.LangpackGetLanguagesRequest{LangPack: "ios"}); err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
	_, err := callRPCAtCanon(t, d, sess, &tg.LangpackGetLanguagesRequest{LangPack: "ios"})
	if msg := langPackErrMessage(t, err); !strings.HasPrefix(msg, "FLOOD_WAIT_") {
		t.Fatalf("err = %s", msg)
	}

	other := testSession(2)
	other.ID = 9002
	if _, err := callRPCAtCanon(t, d, other, &tg.LangpackGetLanguagesRequest{LangPack: "ios"}); err != nil {
		t.Fatalf("other session throttled: %v", err)
	}
}

func TestLangPackInflightCap(t *testing.T) {
	langPackFixture(t)
	langPackInflightSlots = make(chan struct{}, 1)
	langPackInflightSlots <- struct{}{}

	d := NewDispatcher(nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var req bin.Buffer
	if err := (&tg.LangpackGetLanguagesRequest{LangPack: "ios"}).Encode(&req); err != nil {
		t.Fatalf("encode: %v", err)
	}
	taken, err := d.table.TakeOpt(layerx.Canon, &req, layerx.Opts{})
	if err != nil {
		t.Fatalf("take: %v", err)
	}
	if _, err := d.table.Serve(withRPCSession(ctx, testSession(1)), taken); err == nil {
		t.Fatal("expected the inflight gate to reject")
	}
}

func TestLangPackDifferenceConcurrent(t *testing.T) {
	langPackFixture(t)
	d := NewDispatcher(nil)
	prevSlots := langPackBuildSlots
	langPackBuildSlots = make(chan struct{}, 2)
	t.Cleanup(func() { langPackBuildSlots = prevSlots })

	errCh := make(chan error, 24)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 3; j++ {
				var req bin.Buffer
				if err := (&tg.LangpackGetDifferenceRequest{LangPack: "ios", LangCode: "en", FromVersion: 1}).Encode(&req); err != nil {
					errCh <- err
					return
				}
				taken, err := d.table.TakeOpt(layerx.Canon, &req, layerx.Opts{})
				if err != nil {
					errCh <- err
					return
				}
				out, err := d.table.Serve(withRPCSession(context.Background(), testSession(1)), taken)
				if err != nil {
					errCh <- err
					return
				}
				diff, ok := out.(*tg.LangPackDifference)
				if !ok || len(diff.Strings) != 4 {
					errCh <- errors.New("unexpected difference result")
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent difference: %v", err)
	}
}

const langPackDupManifest = `{
  "entries": [
    {"platform":"ios","lang":"en","name":"Stale","native_name":"Stale","version":1,"strings":1,"file":"ios/en.json","status":"ok"},
    {"platform":"ios","lang":"en","name":"English","native_name":"English","version":99,"strings":4,"file":"ios/en.json","status":"ok"},
    {"platform":"ios","lang":"de","name":"German","native_name":"Deutsch","version":7,"strings":1,"file":"ios/de.json","status":"ok"}
  ]
}`

func TestLangPackManifestDedup(t *testing.T) {
	prevStore := langPackSnapshot()
	dir := t.TempDir()
	writeLangPackFiles(t, dir, map[string]string{
		"manifest.json": langPackDupManifest,
		"ios/en.json":   langPackFixtureEN,
		"ios/de.json":   langPackFixtureDE,
	})
	if err := LoadLangPacks(dir); err != nil {
		t.Fatalf("load: %v", err)
	}
	t.Cleanup(func() {
		langPacksMu.Lock()
		langPacks = prevStore
		langPacksMu.Unlock()
	})

	st := langPackSnapshot()
	list, ok := st.languages("ios")
	if !ok || len(list) != 2 {
		t.Fatalf("languages = %d ok=%v", len(list), ok)
	}
	e, ok := st.entry("ios", "en")
	if !ok || e.Version != 99 || e.Name != "English" {
		t.Fatalf("surviving entry = %+v", e)
	}
}

func TestLangPackPathForEmpty(t *testing.T) {
	langPackFixture(t)
	st := langPackSnapshot()
	if got := st.pathFor(""); got != "" {
		t.Fatalf("pathFor(\"\") = %q", got)
	}
	if got := st.pathFor("../../etc/passwd"); got != "" {
		t.Fatalf("pathFor(traversal) = %q", got)
	}
}

const langPackGhostManifest = `{
  "entries": [
    {"platform":"ios","lang":"en","name":"English","native_name":"English","version":42,"strings":4,"file":"ios/ghost.json","status":"ok"}
  ]
}`

func TestLangPackMissingFile(t *testing.T) {
	prevStore := langPackSnapshot()
	dir := t.TempDir()
	writeLangPackFiles(t, dir, map[string]string{"manifest.json": langPackGhostManifest})
	if err := LoadLangPacks(dir); err != nil {
		t.Fatalf("load: %v", err)
	}
	t.Cleanup(func() {
		langPacksMu.Lock()
		langPacks = prevStore
		langPacksMu.Unlock()
	})

	d := NewDispatcher(nil)
	_, err := callRPCAtCanon(t, d, testSession(1), &tg.LangpackGetLangPackRequest{LangPack: "ios", LangCode: "en"})
	if msg := langPackErrMessage(t, err); msg != "LANG_CODE_NOT_SUPPORTED" {
		t.Fatalf("err = %s", msg)
	}
}

const langPackStaleManifest = `{
  "entries": [
    {"platform":"ios","lang":"en","name":"English","native_name":"English","version":42,"strings":999,"translated_count":999,"file":"ios/en.json","status":"ok"}
  ]
}`

func TestLangPackSelfHealingCounts(t *testing.T) {
	prevStore := langPackSnapshot()
	dir := t.TempDir()
	writeLangPackFiles(t, dir, map[string]string{
		"manifest.json": langPackStaleManifest,
		"ios/en.json":   langPackFixtureEN,
	})
	if err := LoadLangPacks(dir); err != nil {
		t.Fatalf("load: %v", err)
	}
	t.Cleanup(func() {
		langPacksMu.Lock()
		langPacks = prevStore
		langPacksMu.Unlock()
	})

	st := langPackSnapshot()
	if e, ok := st.entry("ios", "en"); !ok || e.Strings != 999 {
		t.Fatalf("seed entry = %+v", e)
	}

	d := NewDispatcher(nil)
	if _, err := callRPCAtCanon(t, d, testSession(1), &tg.LangpackGetLangPackRequest{LangPack: "ios", LangCode: "en"}); err != nil {
		t.Fatalf("getLangPack: %v", err)
	}

	e, ok := langPackSnapshot().entry("ios", "en")
	if !ok || e.Strings != 4 {
		t.Fatalf("healed entry = %+v", e)
	}
	out, err := callRPCAtCanon(t, d, testSession(1), &tg.LangpackGetLanguagesRequest{LangPack: "ios"})
	if err != nil {
		t.Fatalf("getLanguages: %v", err)
	}
	v, ok := out.(langPackLanguageVector)
	if !ok || len(v) != 1 || v[0].StringsCount != 4 {
		t.Fatalf("languages = %#v", out)
	}
}

func TestReloadLangPacks(t *testing.T) {
	dir := langPackFixture(t)
	d := NewDispatcher(nil)

	out, err := callRPCAtCanon(t, d, testSession(1), &tg.LangpackGetLangPackRequest{LangPack: "ios", LangCode: "en"})
	if err != nil {
		t.Fatalf("getLangPack: %v", err)
	}
	if diff, ok := out.(*tg.LangPackDifference); !ok || diff.Version != 42 {
		t.Fatalf("initial version = %#v", out)
	}

	bumped := strings.Replace(langPackFixtureManifest, `"version": 42`, `"version": 50`, 1)
	bumpedPack := strings.Replace(langPackFixtureEN, `"version": 42`, `"version": 50`, 1)
	writeLangPackFiles(t, dir, map[string]string{"manifest.json": bumped, "ios/en.json": bumpedPack})
	if err := ReloadLangPacks(dir); err != nil {
		t.Fatalf("reload: %v", err)
	}
	out, err = callRPCAtCanon(t, d, testSession(1), &tg.LangpackGetLangPackRequest{LangPack: "ios", LangCode: "en"})
	if err != nil {
		t.Fatalf("getLangPack after reload: %v", err)
	}
	if diff, ok := out.(*tg.LangPackDifference); !ok || diff.Version != 50 {
		t.Fatalf("reloaded version = %#v", out)
	}

	writeLangPackFiles(t, dir, map[string]string{"manifest.json": "{not json"})
	if err := ReloadLangPacks(dir); err == nil {
		t.Fatal("expected reload to fail")
	}
	out, err = callRPCAtCanon(t, d, testSession(1), &tg.LangpackGetLangPackRequest{LangPack: "ios", LangCode: "en"})
	if err != nil {
		t.Fatalf("getLangPack after failed reload: %v", err)
	}
	if diff, ok := out.(*tg.LangPackDifference); !ok || diff.Version != 50 {
		t.Fatalf("failed reload clobbered the store: %#v", out)
	}
}

func TestLangPackDifferenceNegativeVersionNoSideEffect(t *testing.T) {
	langPackFixture(t)
	langBindMu.Lock()
	saved := langBindings
	savedOrder := langBindOrder
	langBindings = make(map[int64]langPackBinding)
	langBindOrder = nil
	langBindMu.Unlock()
	t.Cleanup(func() {
		langBindMu.Lock()
		langBindings = saved
		langBindOrder = savedOrder
		langBindMu.Unlock()
	})

	d := NewDispatcher(nil)
	sess := testSession(1)
	sess.ID = 9101
	_, err := callRPCAtCanon(t, d, sess, &tg.LangpackGetDifferenceRequest{LangPack: "ios", LangCode: "en", FromVersion: -1})
	if msg := langPackErrMessage(t, err); msg != "LANG_PACK_INVALID" {
		t.Fatalf("err = %s", msg)
	}
	if _, ok := boundLangPack(sess); ok {
		t.Fatal("invalid request bound the session language pack")
	}
}

func TestLangPackLangCodeAliasesAndBaseFallback(t *testing.T) {
	for in, want := range map[string]string{
		"zh-CN": "zh-hans", "zh_cn": "zh-hans", "zh": "zh-hans", "zh-TW": "zh-hant",
		"pt": "pt-br", "no": "nb", "in": "id", "iw": "he", "en-US": "en-us",
		"en-raw": "en", "zh-Hans-raw": "zh-hans",
	} {
		if got := normalizeLangCode(in); got != want {
			t.Fatalf("normalizeLangCode(%q)=%q, want %q", in, got, want)
		}
	}
	langPackFixture(t)
	d := NewDispatcher(nil)
	for _, code := range []string{"de", "de-DE"} {
		out, err := callRPCAtCanon(t, d, testSession(1), &tg.LangpackGetLangPackRequest{
			LangPack: "ios", LangCode: code,
		})
		if err != nil {
			t.Fatalf("getLangPack(%q): %v", code, err)
		}
		diff, ok := out.(*tg.LangPackDifference)
		if !ok || diff.LangCode != "de" {
			t.Fatalf("getLangPack(%q) = %#v, want de", code, out)
		}
	}
	_, err := callRPCAtCanon(t, d, testSession(1), &tg.LangpackGetLangPackRequest{LangPack: "ios", LangCode: "zz"})
	if msg := langPackErrMessage(t, err); msg != "LANG_CODE_NOT_SUPPORTED" {
		t.Fatalf("getLangPack(zz) err=%q, want LANG_CODE_NOT_SUPPORTED", msg)
	}
}
