package rpc

import (
	"github.com/gotd/td/layerx"
)

// apiAllowed reports whether this client app may request auth codes.
func (d *Dispatcher) apiAllowed(id int, hash string) bool {
	if d.apiValid == nil {
		return true //fix: no validator configured, keep legacy clients working
	}
	if d.knownApp != nil && !d.knownApp(int32(id)) {
		return false
	}
	return d.apiValid(int32(id), hash)
}

//SetAPIValidator injects api_id/api_hash validation from store layer.
func (d *Dispatcher) SetAPIValidator(known func(int32) bool, valid func(int32, string) bool) {
	d.knownApp = known
	d.apiValid = valid
}

func isPreLogin(sym layerx.Sym) bool {
	switch sym {
	case layerx.SymHelpGetConfig,
		layerx.SymHelpGetAppConfig,
		layerx.SymHelpGetCountriesList,
		layerx.SymHelpGetNearestDC,
		layerx.SymHelpGetTimezonesList,
		layerx.SymAuthSendCode,
		layerx.SymAuthSignIn,
		layerx.SymAuthSignUp,
		layerx.SymAuthBindTempAuthKey:
		return true
	}
	return false
}
