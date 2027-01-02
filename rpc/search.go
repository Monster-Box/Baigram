package rpc

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
	"github.com/redis/go-redis/v9"

	"github.com/Monster-Box/Baigram/database"
)

const maxGetUsers = 200

type userVector []tg.UserClass

func (v userVector) Encode(b *bin.Buffer) error { return v.EncodeVector(b) }

func (userVector) Decode(*bin.Buffer) error { return errors.New("rpc: userVector decode") }

func (v userVector) EncodeVector(b *bin.Buffer) error {
	b.PutVectorHeader(len(v))
	for _, u := range v {
		if err := u.Encode(b); err != nil {
			return err
		}
	}
	return nil
}

func (v userVector) EncodeVectorAt(b *bin.Buffer, layer layerx.Layer) error {
	b.PutVectorHeader(len(v))
	for _, u := range v {
		if err := layerx.Put(b, layer, u); err != nil {
			return err
		}
	}
	return nil
}

func (v userVector) ValidateResult(m *layerx.Mark) error {
	for _, u := range v {
		if u == nil {
			return layerx.ErrNil
		}
		if err := m.CheckRes(u); err != nil {
			return err
		}
	}
	return nil
}

const (
	defaultSearchLimit   = 20
	maxSearchLimit       = 50
	searchRateMax        = 30
	resolveRateMax       = 30
	checkUsernameRateMax = 30
	searchRateWindow     = 60 * time.Second
)

var searchRateScript = redis.NewScript(`local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local max = tonumber(ARGV[3])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window)
if redis.call('ZCARD', KEYS[1]) >= max then
  local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
  local retry = math.ceil((window - (now - tonumber(oldest[2]))) / 1000)
  if retry < 1 then retry = 1 end
  return {0, retry}
end
redis.call('ZADD', KEYS[1], now, ARGV[4])
redis.call('PEXPIRE', KEYS[1], window + 1000)
return {1, 0}`)

func (d *Dispatcher) allowUserRate(ctx context.Context, st *database.Store, bucket string, viewerID int64, max int) error {
	if st.Redis == nil {
		d.log.Warn("rpc: rate limit redis not configured", "bucket", bucket)
		return authErr(500, "AUTH_STORE_UNAVAILABLE")
	}
	key := bucket + ":rl:user:" + strconv.FormatInt(viewerID, 10)
	now := time.Now()
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return authErr(500, "INTERNAL")
	}
	res, err := searchRateScript.Run(ctx, st.Redis, []string{key},
		now.UnixMilli(), searchRateWindow.Milliseconds(), max,
		hex.EncodeToString(nonce[:])).Int64Slice()
	if err != nil {
		d.log.Warn("rpc: rate limit redis", "bucket", bucket, "err", err)
		return authErr(500, "AUTH_STORE_UNAVAILABLE")
	}
	if len(res) != 2 {
		d.log.Warn("rpc: rate limit bad redis reply", "bucket", bucket, "len", len(res))
		return authErr(500, "AUTH_STORE_UNAVAILABLE")
	}
	if res[0] == 0 {
		retry := res[1]
		if retry < 1 {
			retry = 1
		}
		return authErr(420, "FLOOD_WAIT_"+strconv.FormatInt(retry, 10))
	}
	return nil
}

func registerSearchHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymContactsSearch, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.ContactsSearchRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		q := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(req.Q), "@"))
		if q == "" {
			return nil, authErr(400, "SEARCH_QUERY_EMPTY")
		}
		limit := req.Limit
		if limit <= 0 {
			limit = defaultSearchLimit
		}
		if limit > maxSearchLimit {
			limit = maxSearchLimit
		}
		if err := d.allowUserRate(ctx, st, "search", viewerID, searchRateMax); err != nil {
			return nil, err
		}
		users, err := st.SearchUsers(ctx, q, viewerID, limit)
		if err != nil {
			return nil, err
		}
		found := &tg.ContactsFound{
			Results: make([]tg.PeerClass, 0, len(users)),
			Chats:   []tg.ChatClass{},
			Users:   make([]tg.UserClass, 0, len(users)),
		}
		for i := range users {
			u := &users[i]
			showPhoto, err := d.canViewProfilePhoto(ctx, st, u.ID, viewerID)
			if err != nil {
				return nil, err
			}
			found.Results = append(found.Results, &tg.PeerUser{UserID: u.ID})
			found.Users = append(found.Users, d.userTLVisibleFor(ctx, st, u, viewerID, showPhoto))
		}
		return found, nil
	}); err != nil {
		d.log.Warn("rpc: register contacts.search", "err", err)
	}

	if err := d.table.Add(layerx.SymContactsResolveUsername, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.ContactsResolveUsernameRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		name := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(req.Username), "@"))
		if !validUsername(name) {
			return nil, authErr(400, "USERNAME_INVALID")
		}
		if err := d.allowUserRate(ctx, st, "resolve", viewerID, resolveRateMax); err != nil {
			return nil, err
		}
		u, err := st.GetUserByUsername(ctx, name)
		if errors.Is(err, sql.ErrNoRows) && name == venueSearchBotUsername {
			u = venueBotFallbackUser()
			err = nil
		}
		if errors.Is(err, sql.ErrNoRows) {
			return nil, authErr(400, "USERNAME_NOT_OCCUPIED")
		}
		if err != nil {
			return nil, err
		}
		showPhoto, err := d.canViewProfilePhoto(ctx, st, u.ID, viewerID)
		if err != nil {
			return nil, err
		}
		return &tg.ContactsResolvedPeer{
			Peer:  &tg.PeerUser{UserID: u.ID},
			Chats: []tg.ChatClass{},
			Users: []tg.UserClass{d.userTLVisibleFor(ctx, st, u, viewerID, showPhoto)},
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register contacts.resolveUsername", "err", err)
	}

	if err := d.table.Add(layerx.SymUsersGetUsers, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.UsersGetUsersRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		resolved := make([]*database.User, 0, len(req.ID))
		ids := make([]int64, 0, len(req.ID))
		requested := req.ID
		if len(requested) > maxGetUsers {
			requested = requested[:maxGetUsers]
		}
		for _, v := range requested {
			u, err := resolveUserRef(ctx, st, v, viewerID)
			if err != nil {
				continue
			}
			resolved = append(resolved, u)
			ids = append(ids, u.ID)
		}
		aliases := d.contactAliasMapFor(ctx, st, viewerID, ids...)
		vec := make(userVector, 0, len(resolved))
		for _, u := range resolved {
			showPhoto, err := d.canViewProfilePhoto(ctx, st, u.ID, viewerID)
			if err != nil {
				return nil, err
			}
			user := d.userTLVisibleFor(ctx, st, contactDisplay(u, aliases), viewerID, showPhoto)
			d.setVisiblePhone(ctx, st, user, u, viewerID)
			vec = append(vec, user)
		}
		return vec, nil
	}); err != nil {
		d.log.Warn("rpc: register users.getUsers", "err", err)
	}
}
