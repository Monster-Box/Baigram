package rpc

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/Monster-Box/Baigram/database"
)

const (
	maxQuoteBytes    = 1024
	maxQuoteOffset   = 2 * maxMessageChars
	maxQuoteEntities = 256
	maxStoryID       = math.MaxInt32
)

func (d *Dispatcher) parseReplyTo(ctx context.Context, st *database.Store, viewerID, convPeerID int64, input tg.InputReplyToClass) (database.ReplyInfo, error) {
	if input == nil {
		return database.ReplyInfo{}, nil
	}
	switch req := input.(type) {
	case *tg.InputReplyToStory:
		return d.parseStoryReply(ctx, st, viewerID, convPeerID, req)
	case *tg.InputReplyToMonoForum:
		return database.ReplyInfo{}, authErr(400, "REPLY_TO_MONOFORUM_PEER_INVALID")
	case *tg.InputReplyToMessage:
		return d.parseMessageReply(ctx, st, viewerID, convPeerID, req)
	default:
		return database.ReplyInfo{}, authErr(400, "REPLY_TO_INVALID")
	}
}

func (d *Dispatcher) parseStoryReply(ctx context.Context, st *database.Store, viewerID, convPeerID int64, req *tg.InputReplyToStory) (database.ReplyInfo, error) {
	if req.StoryID <= 0 || req.StoryID > maxStoryID {
		return database.ReplyInfo{}, authErr(400, "STORY_ID_INVALID")
	}
	owner, err := resolveUserPeer(ctx, st, req.Peer, viewerID)
	if err != nil {
		var rpcErr *tgerr.Error
		if errors.As(err, &rpcErr) && rpcErr.Code >= 500 {
			return database.ReplyInfo{}, err
		}
		return database.ReplyInfo{}, authErr(400, "STORY_ID_INVALID")
	}
	if owner.ID != convPeerID {
		return database.ReplyInfo{}, authErr(400, "STORY_ID_INVALID")
	}
	return database.ReplyInfo{StoryID: int64(req.StoryID), PeerID: owner.ID}, nil
}

func (d *Dispatcher) parseMessageReply(ctx context.Context, st *database.Store, viewerID, convPeerID int64, req *tg.InputReplyToMessage) (database.ReplyInfo, error) {
	if req.Zero() {
		return database.ReplyInfo{}, nil
	}
	if _, ok := req.GetMonoforumPeerID(); ok {
		return database.ReplyInfo{}, authErr(400, "REPLY_TO_MONOFORUM_PEER_INVALID")
	}
	if _, ok := req.GetTodoItemID(); ok {
		return database.ReplyInfo{}, authErr(400, "REPLY_MESSAGE_ID_INVALID")
	}
	if _, ok := req.GetPollOption(); ok {
		return database.ReplyInfo{}, authErr(400, "POLL_OPTION_INVALID")
	}
	if _, ok := req.GetQuoteRich(); ok {
		return database.ReplyInfo{}, authErr(400, "QUOTE_TEXT_INVALID")
	}
	if topID, ok := req.GetTopMsgID(); ok && topID != 0 {
		return database.ReplyInfo{}, authErr(400, "REPLY_MESSAGE_ID_INVALID")
	}
	if req.ReplyToMsgID <= 0 || req.ReplyToMsgID > math.MaxInt32 {
		return database.ReplyInfo{}, authErr(400, "REPLY_MESSAGE_ID_INVALID")
	}

	replyPeerID := convPeerID
	if inputPeer, ok := req.GetReplyToPeerID(); ok {
		peer, err := resolveUserPeer(ctx, st, inputPeer, viewerID)
		if err != nil {
			var rpcErr *tgerr.Error
			if errors.As(err, &rpcErr) && rpcErr.Code >= 500 {
				return database.ReplyInfo{}, err
			}
			return database.ReplyInfo{}, authErr(400, "REPLY_MESSAGE_ID_INVALID")
		}
		replyPeerID = peer.ID
	}

	source, err := st.GetMessageInConv(ctx, viewerID, replyPeerID, int64(req.ReplyToMsgID))
	if errors.Is(err, sql.ErrNoRows) {
		return database.ReplyInfo{}, authErr(400, "REPLY_MESSAGE_ID_INVALID")
	}
	if err != nil {
		return database.ReplyInfo{}, err
	}
	if source.ServiceAction != 0 {
		return database.ReplyInfo{}, authErr(400, "REPLY_MESSAGE_ID_INVALID")
	}

	info := database.ReplyInfo{MsgID: int64(req.ReplyToMsgID)}
	if replyPeerID != convPeerID {
		if source.MediaFlags&database.MediaFlagNoForwards != 0 {
			return database.ReplyInfo{}, authErr(400, "CHAT_FORWARDS_RESTRICTED")
		}
		if source.FromID != viewerID {
			allowed, err := d.canViewPrivacy(ctx, st, source.FromID, viewerID, database.PrivacyKeyForwards)
			if err != nil {
				return database.ReplyInfo{}, err
			}
			if !allowed {
				return database.ReplyInfo{}, authErr(400, "CHAT_FORWARDS_RESTRICTED")
			}
		}
		external, err := database.EncodeReplyExternal(&database.ReplyExternal{
			FromID: source.FromID, Date: source.Date, Text: source.Text,
			Entities: source.Entities,
		})
		if err != nil {
			return database.ReplyInfo{}, authErr(400, "REPLY_MESSAGE_ID_INVALID")
		}
		info.PeerID = replyPeerID
		info.External = external
		info.MediaKind = source.MediaKind
		info.MediaID = source.MediaID
		info.MediaFlags = source.MediaFlags
	}

	quoteText, hasQuoteText := req.GetQuoteText()
	quoteEntities, hasQuoteEntities := req.GetQuoteEntities()
	quoteOffset, hasQuoteOffset := req.GetQuoteOffset()
	if !hasQuoteText {
		if hasQuoteEntities || hasQuoteOffset {
			return database.ReplyInfo{}, authErr(400, "QUOTE_TEXT_INVALID")
		}
		return info, nil
	}
	if err := validateReplyQuote(source.Text, quoteText, quoteEntities, quoteOffset, replyPeerID != convPeerID); err != nil {
		return database.ReplyInfo{}, authErr(400, "QUOTE_TEXT_INVALID")
	}
	entities, err := encodeMessageEntities(quoteEntities)
	if err != nil {
		return database.ReplyInfo{}, authErr(400, "QUOTE_TEXT_INVALID")
	}
	info.QuoteText = quoteText
	info.QuoteEntities = entities
	info.QuoteOffset = quoteOffset
	return info, nil
}

func validateReplyQuote(source, quote string, entities []tg.MessageEntityClass, offset int, requireSourceMatch bool) error {
	if !utf8.ValidString(quote) || len(quote) > maxQuoteBytes || len(entities) > maxQuoteEntities {
		return errors.New("rpc: invalid reply quote")
	}
	if offset < 0 || offset > maxQuoteOffset {
		return errors.New("rpc: invalid reply quote offset")
	}
	if quote == "" {
		if offset != 0 || len(entities) != 0 {
			return errors.New("rpc: quote entities without quote text")
		}
		return nil
	}
	q := utf16.Encode([]rune(quote))
	if requireSourceMatch {
		src := utf16.Encode([]rune(source))
		if offset > len(src) || len(q) > len(src)-offset {
			return errors.New("rpc: reply quote out of source bounds")
		}
		for i, unit := range q {
			if src[offset+i] != unit {
				return errors.New("rpc: reply quote does not match source")
			}
		}
	}
	for _, entity := range entities {
		if entity == nil {
			return errors.New("rpc: nil quote entity")
		}
		entityOffset, entityLength := entity.GetOffset(), entity.GetLength()
		if entityOffset < 0 || entityLength <= 0 || entityOffset > len(q) || entityLength > len(q)-entityOffset {
			return errors.New("rpc: quote entity out of quote bounds")
		}
	}
	return nil
}

func (d *Dispatcher) replyHeaderTL(ctx context.Context, st *database.Store, fromID, toID int64, reply database.ReplyInfo, viewerID int64) tg.MessageReplyHeaderClass {
	if reply.Empty() {
		return nil
	}
	conversationPeer := toID
	if viewerID != fromID && !isBasicGroupPeerID(toID) {
		conversationPeer = fromID
	}
	if reply.StoryID > 0 {
		peerID := reply.PeerID
		if peerID == 0 {
			peerID = conversationPeer
		}
		if peerID == 0 {
			return nil
		}
		return &tg.MessageReplyStoryHeader{Peer: &tg.PeerUser{UserID: peerID}, StoryID: int(reply.StoryID)}
	}
	if reply.MsgID <= 0 {
		return nil
	}

	header := &tg.MessageReplyHeader{}
	if reply.PeerID != 0 && reply.PeerID != conversationPeer {
		header.SetReplyToPeerID(&tg.PeerUser{UserID: reply.PeerID})
	}
	// The source only lives in this conversation when it is a same-dialog reply
	// or when the sender's conversation partner is the recipient. Otherwise the
	// recipient cannot resolve the id and must rely on the snapshot.
	sourceInConversation := reply.PeerID == 0 || reply.PeerID == toID
	if viewerID == fromID || sourceInConversation {
		header.SetReplyToMsgID(int(reply.MsgID))
	}

	if snapshot, err := database.DecodeReplyExternal(reply.External); err == nil && snapshot != nil {
		if snapshot.FromID > 0 {
			header.SetReplyFrom(tg.MessageFwdHeader{
				Date:   snapshot.Date,
				FromID: &tg.PeerUser{UserID: snapshot.FromID},
			})
		}
		mediaKind, mediaID, mediaFlags := reply.MediaKind, reply.MediaID, reply.MediaFlags
		if mediaID == 0 {
			mediaKind, mediaID, mediaFlags = snapshot.MediaKind, snapshot.MediaID, snapshot.MediaFlags
		}
		if media := d.messageMediaTL(ctx, st, mediaKind, mediaID, mediaFlags, viewerID); media != nil {
			header.SetReplyMedia(media)
		}
		if reply.QuoteText == "" && snapshot.Text != "" {
			header.SetQuoteText(snapshot.Text)
			if entities := decodeMessageEntities(snapshot.Entities); len(entities) > 0 {
				header.SetQuoteEntities(entities)
			}
		}
	}

	if reply.QuoteText != "" {
		header.SetQuote(true)
		header.SetQuoteText(reply.QuoteText)
		if entities := decodeMessageEntities(reply.QuoteEntities); len(entities) > 0 {
			header.SetQuoteEntities(entities)
		}
		header.SetQuoteOffset(reply.QuoteOffset)
	}
	return header
}

func replyUserIDs(reply database.ReplyInfo) []int64 {
	ids := make([]int64, 0, 2)
	if reply.PeerID != 0 {
		ids = append(ids, reply.PeerID)
	}
	if snapshot, err := database.DecodeReplyExternal(reply.External); err == nil && snapshot != nil && snapshot.FromID != 0 {
		ids = append(ids, snapshot.FromID)
	}
	return ids
}

func (d *Dispatcher) appendReplyUsers(ctx context.Context, st *database.Store, users []tg.UserClass, viewerID int64, replies ...database.ReplyInfo) []tg.UserClass {
	seen := make(map[int64]bool, len(users))
	for _, user := range users {
		if value, ok := user.(*tg.User); ok {
			seen[value.ID] = true
		}
	}
	ids := make([]int64, 0, len(replies))
	for _, reply := range replies {
		ids = append(ids, replyUserIDs(reply)...)
	}
	aliases := d.contactAliasMapFor(ctx, st, viewerID, ids...)
	add := func(id int64) {
		if id == 0 || seen[id] {
			return
		}
		seen[id] = true
		u, err := st.GetUserByID(ctx, id)
		if err != nil || u == nil {
			return
		}
		users = append(users, d.userTLFor(ctx, st, contactDisplay(u, aliases), viewerID))
	}
	for _, reply := range replies {
		for _, id := range replyUserIDs(reply) {
			add(id)
		}
	}
	return users
}

func (d *Dispatcher) replyStillAllowed(ctx context.Context, st *database.Store, viewerID int64, reply database.ReplyInfo) bool {
	if reply.PeerID == 0 || reply.MsgID == 0 {
		return true
	}
	source, err := st.GetMessageInConv(ctx, viewerID, reply.PeerID, reply.MsgID)
	if err != nil {
		return false
	}
	if source.MediaFlags&database.MediaFlagNoForwards != 0 {
		return false
	}
	if source.FromID != viewerID {
		allowed, err := d.canViewPrivacy(ctx, st, source.FromID, viewerID, database.PrivacyKeyForwards)
		if err != nil || !allowed {
			return false
		}
	}
	return true
}

func collectReplyInfos(msgs []database.Message) []database.ReplyInfo {
	if len(msgs) == 0 {
		return nil
	}
	out := make([]database.ReplyInfo, 0, len(msgs))
	for i := range msgs {
		if !msgs[i].Reply.Empty() {
			out = append(out, msgs[i].Reply)
		}
	}
	return out
}
