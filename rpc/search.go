package rpc

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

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
	defaultSearchLimit = 20
	maxSearchLimit     = 50
)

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
		u, err := st.GetUserByUsername(ctx, name)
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
