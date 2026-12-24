package rpc

import (
	"context"
	"sort"
	"strconv"
	"strings"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

// pushMessageUpdateToUser pushes obj about msgID to the devices of userID that
// may see msgID. On a visibility lookup error nothing is pushed (fail closed).
func (d *Dispatcher) pushMessageUpdateToUser(ctx context.Context, st *database.Store, userID, msgID int64, obj bin.Object) int {
	if st == nil {
		return 0
	}
	keys, err := st.MessageVisibleAuthKeys(ctx, userID, msgID)
	if err != nil {
		d.log.Warn("rpc: resolve message visibility for push", "user_id", userID, "message_id", msgID, "err", err)
		return 0
	}
	if keys == nil {
		return d.pushToUser(userID, obj)
	}
	if len(keys) == 0 || d.pushKeys == nil {
		return 0
	}
	return d.pushKeys(userID, keys, obj)
}

// pushDeleteUpdatesToUser pushes UpdateDeleteMessages for ids to the devices
// of userID. PtsCount always equals the total number of deleted ids (every id
// advanced the server-side pts), while Messages is filtered per device to the
// ids that device may see. Devices are grouped by their visible id set so each
// device receives a single update.
func (d *Dispatcher) pushDeleteUpdatesToUser(ctx context.Context, st *database.Store, userID int64, ids []int, pts, date int) int {
	if len(ids) == 0 || st == nil {
		return 0
	}
	type vis struct {
		unrestricted bool
		keys         map[string]struct{}
		ok           bool
	}
	visById := make([]vis, len(ids))
	allUnrestricted := true
	anyUnrestricted := false
	restrictedKeys := make(map[string]struct{})
	for i, id := range ids {
		keys, err := st.MessageVisibleAuthKeys(ctx, userID, int64(id))
		if err != nil {
			d.log.Warn("rpc: resolve message visibility for delete push", "user_id", userID, "message_id", id, "err", err)
			// Fail closed: the id is omitted from every device's Messages list.
			allUnrestricted = false
			continue
		}
		if keys == nil {
			visById[i] = vis{unrestricted: true, ok: true}
			anyUnrestricted = true
			continue
		}
		allUnrestricted = false
		set := make(map[string]struct{}, len(keys))
		for _, k := range keys {
			set[k] = struct{}{}
			restrictedKeys[k] = struct{}{}
		}
		visById[i] = vis{keys: set, ok: true}
	}
	deleteUpdates := func(list []int) bin.Object {
		return &tg.Updates{
			Updates: []tg.UpdateClass{&tg.UpdateDeleteMessages{Messages: list, Pts: pts, PtsCount: len(ids)}},
			Users:   []tg.UserClass{},
			Chats:   []tg.ChatClass{},
			Date:    date,
			Seq:     0,
		}
	}
	if allUnrestricted {
		return d.pushToUser(userID, deleteUpdates(append([]int(nil), ids...)))
	}
	if d.pushKeys == nil {
		return 0
	}
	candidates := make(map[string]struct{}, len(restrictedKeys))
	for k := range restrictedKeys {
		candidates[k] = struct{}{}
	}
	if anyUnrestricted {
		auths, err := st.ListAuthorizations(ctx, userID, 1000)
		if err != nil {
			d.log.Warn("rpc: list authorizations for delete push", "user_id", userID, "err", err)
		} else {
			for _, a := range auths {
				if k := strings.ToLower(strings.TrimSpace(a.AuthKeyID)); k != "" {
					candidates[k] = struct{}{}
				}
			}
		}
	}
	type group struct {
		keys []string
		ids  []int
	}
	groups := make(map[string]*group)
	order := make([]string, 0)
	for key := range candidates {
		visible := make([]int, 0, len(ids))
		for i, id := range ids {
			v := visById[i]
			if !v.ok {
				continue
			}
			if v.unrestricted {
				visible = append(visible, id)
				continue
			}
			if _, seen := v.keys[key]; seen {
				visible = append(visible, id)
			}
		}
		if len(visible) == 0 {
			continue
		}
		var sb strings.Builder
		for _, id := range visible {
			sb.WriteString(strconv.Itoa(id))
			sb.WriteByte(',')
		}
		sig := sb.String()
		g := groups[sig]
		if g == nil {
			g = &group{ids: visible}
			groups[sig] = g
			order = append(order, sig)
		}
		g.keys = append(g.keys, key)
	}
	sort.Strings(order)
	sent := 0
	for _, sig := range order {
		g := groups[sig]
		sort.Strings(g.keys)
		sent += d.pushKeys(userID, g.keys, deleteUpdates(g.ids))
	}
	return sent
}

// pushReadBoundaryToUser pushes a read-boundary update about boundary message
// msgID in the conversation with peerID to the devices of userID. Devices
// whose auth key may see msgID receive build(msgID); other devices of userID
// receive build(clamped) where clamped is the largest message id <= msgID
// visible to their auth key, and devices with no visible message at or below
// the boundary are skipped. Only auth keys owned by userID are targeted, and
// visibility lookup errors fail closed.
func (d *Dispatcher) pushReadBoundaryToUser(ctx context.Context, st *database.Store, userID, peerID, msgID int64, build func(maxID int64) bin.Object) int {
	if st == nil || msgID <= 0 {
		return 0
	}
	keys, err := st.MessageVisibleAuthKeys(ctx, userID, msgID)
	if err != nil {
		d.log.Warn("rpc: resolve message visibility for read boundary push", "user_id", userID, "message_id", msgID, "err", err)
		return 0
	}
	if keys == nil {
		return d.pushToUser(userID, build(msgID))
	}
	if d.pushKeys == nil {
		return 0
	}
	auths, err := st.ListAuthorizations(ctx, userID, 1000)
	if err != nil {
		d.log.Warn("rpc: list authorizations for read boundary push", "user_id", userID, "err", err)
		return 0
	}
	visible := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		visible[k] = struct{}{}
	}
	sent := 0
	var seeing []string
	clampedGroups := make(map[int64][]string)
	for _, a := range auths {
		key := strings.ToLower(strings.TrimSpace(a.AuthKeyID))
		if key == "" {
			continue
		}
		if _, ok := visible[key]; ok {
			seeing = append(seeing, key)
			continue
		}
		clamped, cerr := st.MaxVisibleMessageIDForKey(ctx, userID, peerID, msgID, key)
		if cerr != nil {
			d.log.Warn("rpc: clamp read boundary for push", "user_id", userID, "message_id", msgID, "err", cerr)
			continue
		}
		if clamped <= 0 {
			continue
		}
		clampedGroups[clamped] = append(clampedGroups[clamped], key)
	}
	if len(seeing) > 0 {
		sent += d.pushKeys(userID, seeing, build(msgID))
	}
	bounds := make([]int64, 0, len(clampedGroups))
	for b := range clampedGroups {
		bounds = append(bounds, b)
	}
	sort.Slice(bounds, func(i, j int) bool { return bounds[i] < bounds[j] })
	for _, b := range bounds {
		sent += d.pushKeys(userID, clampedGroups[b], build(b))
	}
	return sent
}


func (d *Dispatcher) pushReadInboxUpdateToUser(ctx context.Context, st *database.Store, userID, peerID, msgID int64, pts, now int) int {
	if st == nil || msgID <= 0 {
		return 0
	}
	keys, err := st.MessageVisibleAuthKeys(ctx, userID, msgID)
	if err != nil {
		d.log.Warn("rpc: resolve message visibility for read inbox push", "user_id", userID, "message_id", msgID, "err", err)
		return 0
	}
	readInboxUpdates := func(bound int64, unread, pts, now int) bin.Object {
		return &tg.Updates{
			Updates: []tg.UpdateClass{
				&tg.UpdateReadHistoryInbox{
					Peer:             &tg.PeerUser{UserID: peerID},
					MaxID:            int(bound),
					StillUnreadCount: unread,
					Pts:              pts,
					PtsCount:         1,
				},
			},
			Users: []tg.UserClass{},
			Chats: []tg.ChatClass{},
			Date:  now,
			Seq:   0,
		}
	}
	build := func(key string, bound int64, pts, now int) (bin.Object, bool) {
		unread, uerr := st.UnreadCountForKey(ctx, userID, peerID, bound, key)
		if uerr != nil {
			d.log.Warn("rpc: unread count for read inbox push", "user_id", userID, "message_id", bound, "err", uerr)
			return nil, false
		}
		return readInboxUpdates(bound, unread, pts, now), true
	}
	if keys == nil {
		// The boundary itself is unrestricted. Count unread with the request's
		// auth key only when it belongs to this user; server-generated
		// corrections run under another user's key or no key at all and must
		// use the device-agnostic count instead.
		ctxKey := database.MessageAuthKey(ctx)
		useKey := ""
		if ctxKey != "" {
			auth, found, aerr := st.AuthorizationByKey(ctx, ctxKey)
			if aerr != nil {
				d.log.Warn("rpc: resolve read inbox push key owner", "user_id", userID, "err", aerr)
				return 0
			}
			if found && auth.UserID == userID {
				useKey = ctxKey
			}
		}
		var unread int
		var uerr error
		if useKey != "" {
			unread, uerr = st.UnreadCountForKey(ctx, userID, peerID, msgID, useKey)
		} else {
			unread, uerr = st.UnreadCountForAnyAuthorization(ctx, userID, peerID, msgID)
		}
		if uerr != nil {
			d.log.Warn("rpc: unread count for read inbox push", "user_id", userID, "message_id", msgID, "err", uerr)
			return 0
		}
		return d.pushToUser(userID, readInboxUpdates(msgID, unread, pts, now))
	}
	if d.pushKeys == nil {
		return 0
	}
	auths, err := st.ListAuthorizations(ctx, userID, 1000)
	if err != nil {
		d.log.Warn("rpc: list authorizations for read inbox push", "user_id", userID, "err", err)
		return 0
	}
	visible := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		visible[k] = struct{}{}
	}
	sent := 0
	for _, a := range auths {
		key := strings.ToLower(strings.TrimSpace(a.AuthKeyID))
		if key == "" {
			continue
		}
		bound := msgID
		if _, ok := visible[key]; !ok {
			clamped, cerr := st.MaxVisibleMessageIDForKey(ctx, userID, peerID, msgID, key)
			if cerr != nil {
				d.log.Warn("rpc: clamp read inbox boundary for push", "user_id", userID, "message_id", msgID, "err", cerr)
				continue
			}
			if clamped <= 0 {
				continue
			}
			bound = clamped
		}
		// Unread is always counted with the device's own key so messages
		// hidden from that device never inflate the count.
		upd, ok := build(key, bound, pts, now)
		if !ok {
			continue
		}
		sent += d.pushKeys(userID, []string{key}, upd)
	}
	return sent
}
