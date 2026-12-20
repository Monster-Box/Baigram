package clientcompat

import (
	"context"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/mt"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/mtp"
)

func TestProfileFromSession(t *testing.T) {
	cases := []struct {
		name string
		apID int32
		want Family
	}{
		{"android", 4, FamilyAndroid},
		{"ios", 8, FamilyIOS},
		{"desktop", 2040, FamilyDesktop},
		{"macos", 10840, FamilyMacOS},
		{"web", 2496, FamilyWeb},
		{"unknown", 114514 //114514
		, FamilyUnknown},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sess := &mtp.Session{}
			sess.SetDeviceInfo(mtp.DeviceInfo{APID: tc.apID})
			p := ProfileFromSession(sess, layerx.L232)
			if p.Family != tc.want {
				t.Fatalf("Family = %q, want %q", p.Family, tc.want)
			}
			if p.APIID != tc.apID {
				t.Fatalf("APIID = %d, want %d", p.APIID, tc.apID)
			}
			if p.Layer != layerx.L232 {
				t.Fatalf("Layer = %d, want %d", p.Layer, layerx.L232)
			}
		})
	}

	sess := &mtp.Session{}
	sess.SetDeviceInfo(mtp.DeviceInfo{
		APID:           4,
		DeviceModel:    "Pixel",
		SystemVersion:  "15",
		AppVersion:     "12.9",
		SystemLangCode: "zh-CN",
		LangPack:       "android",
		LangCode:       "zh",
	})
	sess.SetLayer(232)
	p := ProfileFromSession(sess, 0)
	if p.Layer != layerx.L232 {
		t.Fatalf("fallback Layer = %d, want %d", p.Layer, layerx.L232)
	}
	if p.DeviceModel != "Pixel" || p.SystemVersion != "15" || p.AppVersion != "12.9" ||
		p.SystemLangCode != "zh-CN" || p.LangPack != "android" || p.LangCode != "zh" {
		t.Fatalf("metadata not copied into profile: %#v", p)
	}

	if got := ProfileFromSession(nil, layerx.L228); got.Family != FamilyUnknown || got.Layer != layerx.L228 {
		t.Fatalf("nil session profile = %#v", got)
	}
}

type requestRuleFunc struct {
	name  string
	match bool
	ok    bool
	calls *[]string
}

func (r requestRuleFunc) Name() string { return r.name }

func (r requestRuleFunc) Match(Profile, layerx.Layer, *layerx.Mark) bool { return r.match }

func (r requestRuleFunc) Rewrite(_ Profile, _ layerx.Layer, tk *layerx.Taken, _ func(layerx.Sym) bool) (*layerx.Taken, bool, error) {
	*r.calls = append(*r.calls, r.name)
	return tk, r.ok, nil
}

func TestEngineAdaptRequestFirstMatch(t *testing.T) {
	table := layerx.NewTable()
	if err := table.Add(layerx.SymHelpGetConfig, func(context.Context, *layerx.Mark) (layerx.Out, error) {
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	var req bin.Buffer
	if err := (&tg.HelpGetConfigRequest{}).Encode(&req); err != nil {
		t.Fatal(err)
	}
	taken, err := table.TakeOpt(layerx.L228, &bin.Buffer{Buf: req.Buf}, layerx.Opts{})
	if err != nil {
		t.Fatal(err)
	}

	var calls []string
	engine := NewEngine(RuleSet{Requests: []RequestRule{
		requestRuleFunc{name: "first", match: false, ok: true, calls: &calls},
		requestRuleFunc{name: "second", match: true, ok: true, calls: &calls},
		requestRuleFunc{name: "third", match: true, ok: true, calls: &calls},
	}})
	got, ok, err := engine.AdaptRequest(Profile{}, layerx.L228, taken, func(layerx.Sym) bool { return true })
	if err != nil {
		t.Fatalf("AdaptRequest: %v", err)
	}
	if !ok || got != taken {
		t.Fatalf("AdaptRequest result ok=%v same=%v", ok, got == taken)
	}
	if len(calls) != 1 || calls[0] != "second" {
		t.Fatalf("rule calls = %v, want [second]", calls)
	}
}

type fakeResult struct {
	tag string
}

func (*fakeResult) Encode(*bin.Buffer) error { return nil }
func (*fakeResult) Decode(*bin.Buffer) error { return nil }

type resultRuleFunc struct {
	name        string
	match       bool
	replacement layerx.Out
	calls       *[]string
}

func (r resultRuleFunc) Name() string { return r.name }

func (r resultRuleFunc) Match(Profile, *layerx.Mark, layerx.Out) bool { return r.match }

func (r resultRuleFunc) Rewrite(_ Profile, _ *layerx.Mark, _ layerx.Out) (layerx.Out, error) {
	*r.calls = append(*r.calls, r.name)
	return r.replacement, nil
}

func TestEngineAdaptResultFirstMatch(t *testing.T) {
	original := &fakeResult{tag: "original"}
	replacement := &fakeResult{tag: "replacement"}
	var calls []string
	engine := NewEngine(RuleSet{Results: []ResultRule{
		resultRuleFunc{name: "skip", match: false, replacement: replacement, calls: &calls},
		resultRuleFunc{name: "apply", match: true, replacement: replacement, calls: &calls},
		resultRuleFunc{name: "late", match: true, replacement: original, calls: &calls},
	}})
	got, err := engine.AdaptResult(Profile{}, nil, original)
	if err != nil {
		t.Fatalf("AdaptResult: %v", err)
	}
	if got != replacement {
		t.Fatalf("AdaptResult result = %#v, want replacement", got)
	}
	if len(calls) != 1 || calls[0] != "apply" {
		t.Fatalf("rule calls = %v, want [apply]", calls)
	}
}

func TestDefaultEngineHandshake(t *testing.T) {
	engine := NewDefaultEngine()
	decision, err := engine.Handshake(HandshakeEvent{Ctor: mt.MsgsAckTypeID, Transport: TransportStream, HasState: true})
	if err != nil || decision != HandshakeIgnore {
		t.Fatalf("plaintext msgs_ack = %v, %v; want ignore", decision, err)
	}
	decision, err = engine.Handshake(HandshakeEvent{Ctor: mt.MsgsAckTypeID, Transport: TransportStream})
	if err != nil || decision != HandshakeContinue {
		t.Fatalf("stateless plaintext msgs_ack = %v, %v; want continue", decision, err)
	}
	decision, err = engine.Handshake(HandshakeEvent{Ctor: mt.MsgsAckTypeID, Transport: TransportHTTP})
	if err != nil || decision != HandshakeContinue {
		t.Fatalf("http plaintext msgs_ack = %v, %v; want continue", decision, err)
	}
	decision, err = engine.Handshake(HandshakeEvent{Ctor: mt.ReqPqMultiRequestTypeID, Transport: TransportStream})
	if err != nil || decision != HandshakeContinue {
		t.Fatalf("req_pq = %v, %v; want continue", decision, err)
	}
}
