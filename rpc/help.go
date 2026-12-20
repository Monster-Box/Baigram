package rpc

import (
	"context"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
)

// help.* compatibility handlers used by clients before login.
func registerHelpHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymHelpGetNearestDC, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		return &tg.NearestDC{
			Country:   defaultCountryCode(),
			ThisDC:    serverDC,
			NearestDC: serverDC,
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register getNearestDC", "err", err)
	}
	if err := d.table.Add(layerx.SymHelpGetTermsOfServiceUpdate, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		return &tg.HelpTermsOfServiceUpdateEmpty{
			Expires: int(time.Now().Add(24 * time.Hour).Unix()),
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register getTermsOfServiceUpdate", "err", err)
	}
	if err := d.table.Add(layerx.SymHelpGetTimezonesList, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, _ := m.Obj().(*tg.HelpGetTimezonesListRequest)
		hash := 0
		if req != nil {
			hash = req.Hash
		}
		return timezonesResponse(hash), nil
	}); err != nil {
		d.log.Warn("rpc: register getTimezonesList", "err", err)
	}
}
