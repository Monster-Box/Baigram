package clientcompat

import (
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/mt"
)

//maps drklo android client
type androidRequestRule struct{}

func (androidRequestRule) Name() string { return "android/private-rpc-alias" }

func (androidRequestRule) Match(_ Profile, _ layerx.Layer, m *layerx.Mark) bool {
	return m != nil && layerx.IsPriv(m.Sym())
}

func (androidRequestRule) Rewrite(_ Profile, _ layerx.Layer, t *layerx.Taken, has func(layerx.Sym) bool) (*layerx.Taken, bool, error) {
	if t == nil || t.Mark() == nil {
		return nil, false, nil
	}
	sym := t.Mark().Sym()
	if !layerx.IsPriv(sym) || (has != nil && has(sym)) {
		return t, true, nil
	}
	adapted, ok, err := t.Canonical()
	if err != nil || !ok {
		return nil, false, err
	}
	if has != nil && !has(adapted.Mark().Sym()) {
		return nil, false, nil
	}
	return adapted, true, nil
}

type androidHandshakeRule struct{}

func (androidHandshakeRule) Name() string { return "android/plaintext-msgs-ack" }

func (androidHandshakeRule) Match(ev HandshakeEvent) bool {
	return ev.Transport == TransportStream && ev.HasState && ev.Ctor == mt.MsgsAckTypeID
}

func (androidHandshakeRule) Decide(HandshakeEvent) (HandshakeDecision, error) {
	return HandshakeIgnore, nil
}
