package rpc

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"log/slog"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"

	"github.com/Monster-Box/Baigram/mtp"
)

//default layer when client did not declare one
const defaultLayer = layerx.L228

//layerMaxBody bounds gzip-expanded request bodies
const layerMaxBody = 1 << 20

type Dispatcher struct {
	table  *layerx.Table
	log    *slog.Logger
	//apiValid checks api_id/api_hash pair, set by main before Start
	apiValid func(int32, string) bool
	//knownApp checks api_id only, set by main before Start
	knownApp func(int32) bool
}

func NewDispatcher(log *slog.Logger) *Dispatcher {
	if log == nil {
		log = slog.Default()
	}
	d := &Dispatcher{table: layerx.NewTable(), log: log}
	registerAuthHandlers(d)
	return d
}

//SetAPIValidator injects api_id/api_hash validation from store layer.
func (d *Dispatcher) SetAPIValidator(known func(int32) bool, valid func(int32, string) bool) {
	d.knownApp = known
	d.apiValid = valid
}

func sessionLayer(sess *mtp.Session) layerx.Layer {
	if sess == nil {
		return defaultLayer
	}
	l := layerx.Layer(sess.Layer())
	if !layerx.Known(l) {
		return defaultLayer
	}
	return l
}

func unzipLimited(data []byte) ([]byte, error) {
	zr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	out, err := io.ReadAll(io.LimitReader(zr, layerMaxBody+1))
	if err != nil {
		return nil, err
	}
	if len(out) > layerMaxBody {
		return nil, errors.New("rpc: gzip payload too large")
	}
	return out, nil
}

//Handle implements gateway.RPCDispatcher.
//body is already wrapper-stripped by gateway's UnwrapWithBudget; layerx sees the raw ctor.
func (d *Dispatcher) Handle(ctx context.Context, sess *mtp.Session, env *mtp.Envelope, msgID int64, ctor uint32, body []byte) ([]byte, error) {
	taken, err := d.table.TakeOpt(sessionLayer(sess), &bin.Buffer{Buf: body}, layerx.Opts{Unzip: unzipLimited})
	if err != nil {
		if !errors.Is(err, layerx.ErrOdd) {
			d.log.Debug("rpc: layerx take", "err", err, "ctor", ctor)
		}
		return nil, nil // not migrated, gateway falls back to 500
	}

	//capture layer from invokeWithLayer wrapper if present
	for _, w := range taken.Wraps() {
		if w.Sym == layerx.SymInvokeWithLayer {
			sess.SetLayer(int32(w.Layer))
		}
	}

	out, err := d.table.Serve(ctx, taken)
	if err != nil {
		d.log.Debug("rpc: handler error", "sym", layerx.SymName(taken.Mark().Sym()), "err", err)
		return mtp.RPCResult(msgID, mtp.RPCError(500, "INTERNAL_SERVER_ERROR")), nil
	}
	if out == nil {
		return nil, nil // handler wrote its own response
	}

	var b bin.Buffer
	if err := taken.Mark().PutRes(&b, out); err != nil {
		return nil, err
	}
	return mtp.RPCResult(msgID, b.Buf), nil
}
