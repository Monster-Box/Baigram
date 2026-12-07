package rpc

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tgerr"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

//default layer when client did not declare one
const defaultLayer = layerx.L228

const (
	rpcHandlerTimeout = 30 * time.Second
	maxConcurrentRPCs = 1024
)

//layerMaxBody bounds gzip-expanded request bodies
const layerMaxBody = 1 << 20

type tempKeyBinding struct {
	permHex string
	expires time.Time
}

type Dispatcher struct {
	table *layerx.Table
	log   *slog.Logger
	//apiValid checks api_id/api_hash pair, set by main before Start
	apiValid func(int32, string) bool
	//knownApp checks api_id only, set by main before Start
	knownApp func(int32) bool
	//store backs auth handlers
	store *database.Store
	//sessions resolves perm auth keys for auth.bindTempAuthKey
	sessions *mtp.SessionManager
	//fix: temp auth_key hex -> perm auth_key hex (PFS binding)
	tempMu          sync.Mutex
	tempKeyBindings map[string]tempKeyBinding
	rpcSlots        chan struct{}
}

func NewDispatcher(log *slog.Logger) *Dispatcher {
	if log == nil {
		log = slog.Default()
	}
	d := &Dispatcher{
		table:           layerx.NewTable(),
		log:             log,
		tempKeyBindings: make(map[string]tempKeyBinding),
		rpcSlots:        make(chan struct{}, maxConcurrentRPCs),
	}
	registerAuthHandlers(d)
	registerBindTempAuthKeyHandler(d)
	registerProfileHandler(d)
	registerBirthdayHandler(d)
	registerEmptyDialogsHandlers(d)
	return d
}

// SetStore injects the MySQL/Redis store used by auth handlers.
func (d *Dispatcher) SetStore(st *database.Store) { d.store = st }

// SetSessions injects the shared session manager used to resolve perm keys.
func (d *Dispatcher) SetSessions(m *mtp.SessionManager) { d.sessions = m }

const (
	tempBindingMaxTTL = 24 * time.Hour
	maxTempBindings   = 200000
)

func (d *Dispatcher) bindTempKey(ctx context.Context, tmpHex, permHex string, expiresAtUnix int64) {
	now := time.Now()
	exp := now.Add(tempBindingMaxTTL)
	if expiresAtUnix > 0 {
		if t := time.Unix(expiresAtUnix, 0); t.Before(exp) {
			exp = t
		}
	}
	if exp.Before(now) {
		exp = now.Add(time.Minute)
	}

	d.tempMu.Lock()
	if len(d.tempKeyBindings) >= maxTempBindings {
		d.pruneTempBindingsLocked(now)
		if len(d.tempKeyBindings) >= maxTempBindings {
			for k := range d.tempKeyBindings {
				delete(d.tempKeyBindings, k)
				break
			}
		}
	}
	d.tempKeyBindings[tmpHex] = tempKeyBinding{permHex: permHex, expires: exp}
	d.tempMu.Unlock()

	if d.store != nil {
		if err := d.store.SaveTempBinding(ctx, tmpHex, permHex, exp.Unix()); err != nil {
			d.log.Warn("rpc: persist temp binding", "err", err)
		}
	}
}

func (d *Dispatcher) lookupTempBinding(tmpHex string) (string, bool) {
	d.tempMu.Lock()
	defer d.tempMu.Unlock()
	b, ok := d.tempKeyBindings[tmpHex]
	if !ok {
		return "", false
	}
	if time.Now().After(b.expires) {
		delete(d.tempKeyBindings, tmpHex)
		return "", false
	}
	return b.permHex, true
}

func (d *Dispatcher) pruneTempBindingsLocked(now time.Time) {
	for k, b := range d.tempKeyBindings {
		if now.After(b.expires) {
			delete(d.tempKeyBindings, k)
		}
	}
}

func (d *Dispatcher) LoadTempBindings(ctx context.Context) {
	if d.store == nil {
		return
	}
	binds, err := d.store.LoadTempBindings(ctx, time.Now().Unix())
	if err != nil {
		d.log.Warn("rpc: load temp bindings", "err", err)
		return
	}
	now := time.Now()
	d.tempMu.Lock()
	for _, b := range binds {
		exp := time.Unix(b.ExpiresAt, 0)
		if b.ExpiresAt == 0 {
			exp = now.Add(tempBindingMaxTTL)
		}
		d.tempKeyBindings[b.TempAuthKeyID] = tempKeyBinding{permHex: b.PermAuthKeyID, expires: exp}
	}
	d.tempMu.Unlock()
}

func (d *Dispatcher) PruneTempBindings() {
	d.tempMu.Lock()
	d.pruneTempBindingsLocked(time.Now())
	d.tempMu.Unlock()
}

func (d *Dispatcher) ApplyTempBindings() {
	if d.sessions == nil {
		return
	}
	d.tempMu.Lock()
	snapshot := make(map[string]string, len(d.tempKeyBindings))
	for k, v := range d.tempKeyBindings {
		snapshot[k] = v.permHex
	}
	d.tempMu.Unlock()

	for tmpHex, permHex := range snapshot {
		tmpID, err := hex.DecodeString(tmpHex)
		if err != nil {
			continue
		}
		permID, err := hex.DecodeString(permHex)
		if err != nil {
			continue
		}
		tmpSess, err := d.sessions.GetSessionByAuthKeyID(tmpID)
		if err != nil {
			continue
		}
		permSess, err := d.sessions.GetSessionByAuthKeyID(permID)
		if err != nil {
			continue
		}
		if permSess.UserID() != 0 {
			tmpSess.SetUserID(permSess.UserID())
		}
	}
}

type sessionContextKey struct{}

// withRPCSession carries the mtp session into layerx handlers.
func withRPCSession(ctx context.Context, sess *mtp.Session) context.Context {
	if sess == nil {
		return ctx
	}
	return context.WithValue(ctx, sessionContextKey{}, sess)
}

// rpcSession returns the session bound to this request, if any.
func rpcSession(ctx context.Context) *mtp.Session {
	s, _ := ctx.Value(sessionContextKey{}).(*mtp.Session)
	return s
}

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
		layerx.SymHelpGetTimezonesList:
		return true
	}
	return strings.HasPrefix(layerx.SymName(sym), "auth.")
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

// Handle implements gateway.RPCDispatcher.
// body is already wrapper-stripped by gateway's UnwrapWithBudget; layerx sees the raw ctor.
func (d *Dispatcher) Handle(ctx context.Context, sess *mtp.Session, env *mtp.Envelope, msgID int64, ctor uint32, body []byte) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, rpcHandlerTimeout)
	defer cancel()
	select {
	case d.rpcSlots <- struct{}{}:
		defer func() { <-d.rpcSlots }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	layer := sessionLayer(sess)
	taken, err := d.table.TakeOpt(layer, &bin.Buffer{Buf: body}, layerx.Opts{Unzip: unzipLimited})
	if err != nil {
		//fix: log every take failure so we can see which ctor the client sends
		d.log.Debug("rpc: take failed", "ctor", fmt.Sprintf("0x%08x", ctor), "layer", layer, "err", err)
		return nil, nil // not migrated, gateway falls back to 500
	}

	sym := taken.Mark().Sym()
	d.log.Debug("rpc: request", "sym", layerx.SymName(sym), "layer", layer, "ctor", ctor)

	if !isPreLogin(sym) && (sess == nil || sess.UserID() == 0) {
		d.log.Debug("rpc: unauthorized", "sym", layerx.SymName(sym), "layer", layer)
		return mtp.RPCResult(msgID, mtp.RPCError(401, "AUTH_KEY_UNREGISTERED")), nil
	}

	//capture layer from invokeWithLayer wrapper if present
	for _, w := range taken.Wraps() {
		if w.Sym == layerx.SymInvokeWithLayer {
			sess.SetLayer(int32(w.Layer))
		}
	}

	out, err := d.table.Serve(withRPCSession(ctx, sess), taken)
	if err != nil {
		var rpcErr *tgerr.Error
		if errors.As(err, &rpcErr) {
			return mtp.RPCResult(msgID, mtp.RPCError(int32(rpcErr.Code), rpcErr.Message)), nil
		}
		d.log.Debug("rpc: handler error", "sym", layerx.SymName(taken.Mark().Sym()), "err", err)
		return mtp.RPCResult(msgID, mtp.RPCError(500, "INTERNAL")), nil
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
