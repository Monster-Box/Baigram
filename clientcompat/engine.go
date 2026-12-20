package clientcompat

import (
	"fmt"

	"github.com/gotd/td/layerx"
)

// RuleSet groups the rules installed in an Engine. Rules are matched in
// declaration order.
type RuleSet struct {
	Requests   []RequestRule
	Results    []ResultRule
	Handshakes []HandshakeRule
}


func DefaultRuleSet() RuleSet {
	return RuleSet{
		Requests:   []RequestRule{androidRequestRule{}},
		Handshakes: []HandshakeRule{androidHandshakeRule{}},
	}
}


type Engine struct {
	requests   []RequestRule
	results    []ResultRule
	handshakes []HandshakeRule
}


func NewEngine(set RuleSet) *Engine {
	return &Engine{
		requests:   append([]RequestRule(nil), set.Requests...),
		results:    append([]ResultRule(nil), set.Results...),
		handshakes: append([]HandshakeRule(nil), set.Handshakes...),
	}
}

//builds an engine with built compatibility rule
func NewDefaultEngine() *Engine {
	return NewEngine(DefaultRuleSet())
}

//run the first matching request rule
func (e *Engine) AdaptRequest(p Profile, layer layerx.Layer, t *layerx.Taken, has func(layerx.Sym) bool) (*layerx.Taken, bool, error) {
	if t == nil || t.Mark() == nil {
		return nil, false, nil
	}
	if e == nil {
		return t, true, nil
	}
	for _, rule := range e.requests {
		if rule == nil || !rule.Match(p, layer, t.Mark()) {
			continue
		}
		adapted, ok, err := rule.Rewrite(p, layer, t, has)
		if err != nil || !ok {
			return adapted, ok, err
		}
		if adapted == nil || adapted.Mark() == nil {
			return nil, false, fmt.Errorf("clientcompat: rule %s returned nil request", rule.Name())
		}
		return adapted, true, nil
	}
	return t, true, nil
}

func (e *Engine) AdaptResult(p Profile, m *layerx.Mark, out layerx.Out) (layerx.Out, error) {
	if e == nil || out == nil {
		return out, nil
	}
	for _, rule := range e.results {
		if rule == nil || !rule.Match(p, m, out) {
			continue
		}
		return rule.Rewrite(p, m, out)
	}
	return out, nil
}


func (e *Engine) Handshake(ev HandshakeEvent) (HandshakeDecision, error) {
	if e == nil {
		return HandshakeContinue, nil
	}
	for _, rule := range e.handshakes {
		if rule == nil || !rule.Match(ev) {
			continue
		}
		return rule.Decide(ev)
	}
	return HandshakeContinue, nil
}
