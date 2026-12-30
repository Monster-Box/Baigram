package rpc

import (
	"fmt"
	"testing"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
)

func TestBasicGroupReplyMessage(t *testing.T) {
	f := newBasicGroupFixture(t)
	root := f.sendText(t, f.alice, "root message")

	randID := nextReplyRandom()
	out, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesSendMessageRequest{
		Peer:     f.peer(),
		Message:  "reply text",
		RandomID: randID,
		ReplyTo:  &tg.InputReplyToMessage{ReplyToMsgID: root.ID},
	})
	if err != nil {
		t.Fatalf("group reply: %v", err)
	}
	msgs := updatesMessages(t, out)
	if len(msgs) != 1 {
		t.Fatalf("group reply returned %d messages", len(msgs))
	}
	replyMsg := msgs[0]
	header, ok := replyMsg.ReplyTo.(*tg.MessageReplyHeader)
	if !ok || header.ReplyToMsgID != root.ID {
		t.Fatalf("reply header = %#v, want reply_to_msg_id=%d", replyMsg.ReplyTo, root.ID)
	}
	if _, ok := findCallUpdate[*tg.UpdateMessageID](out.(*tg.Updates)); !ok {
		t.Fatal("group reply response missing updateMessageID")
	}

	// Every member sees the same reply header in history.
	histOut := replyRPC(t, f.d, testSession(f.alice.ID), &tg.MessagesGetHistoryRequest{Peer: f.peer(), Limit: 10})
	hist := historyMessages(t, histOut)
	if len(hist) != 2 {
		t.Fatalf("history messages = %d", len(hist))
	}
	var histReply *tg.Message
	for _, msg := range hist {
		if msg.ID == replyMsg.ID {
			histReply = msg
		}
	}
	if histReply == nil {
		t.Fatal("history missing reply message")
	}
	histHeader, ok := histReply.ReplyTo.(*tg.MessageReplyHeader)
	if !ok || histHeader.ReplyToMsgID != root.ID {
		t.Fatalf("history reply header = %#v, want reply_to_msg_id=%d", histReply.ReplyTo, root.ID)
	}

	// Quoted replies keep the quote.
	quote := "root"
	quoted, err := replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.MessagesSendMessageRequest{
		Peer:     f.peer(),
		Message:  "quoted",
		RandomID: nextReplyRandom(),
		ReplyTo: &tg.InputReplyToMessage{
			ReplyToMsgID: root.ID,
			QuoteText:    quote,
		},
	})
	if err != nil {
		t.Fatalf("group quoted reply: %v", err)
	}
	quotedMsg := updatesMessages(t, quoted)[0]
	qh, ok := quotedMsg.ReplyTo.(*tg.MessageReplyHeader)
	if !ok || !qh.Quote || qh.QuoteText != quote || qh.ReplyToMsgID != root.ID {
		t.Fatalf("quoted reply header = %#v", quotedMsg.ReplyTo)
	}

	// A non-member cannot reply in the group.
	_, err = replyRPCErr(t, f.d, testSession(f.carol.ID), &tg.MessagesSendMessageRequest{
		Peer:     f.peer(),
		Message:  "intruder",
		RandomID: nextReplyRandom(),
		ReplyTo:  &tg.InputReplyToMessage{ReplyToMsgID: root.ID},
	})
	requireRPCError(t, err, "CHAT_ID_INVALID")

	// Replying to a message outside the group is rejected.
	other := f.sendText(t, f.alice, "another")
	_ = other
	privateMsg := sendText(t, f.d, f.alice, f.bob, "private", nil)
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesSendMessageRequest{
		Peer:     f.peer(),
		Message:  "cross reply",
		RandomID: nextReplyRandom(),
		ReplyTo:  &tg.InputReplyToMessage{ReplyToMsgID: privateMsg.ID},
	})
	requireRPCError(t, err, "REPLY_MESSAGE_ID_INVALID")
}

func TestBasicGroupScheduledReplyMessage(t *testing.T) {
	f := newBasicGroupFixture(t)
	root := f.sendText(t, f.alice, "root scheduled")
	out, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.MessagesSendMessageRequest{
		Peer:         f.peer(),
		Message:      "scheduled reply",
		RandomID:     nextReplyRandom(),
		ScheduleDate: int(time.Now().Unix()) + 3600,
		ReplyTo:      &tg.InputReplyToMessage{ReplyToMsgID: root.ID},
	})
	if err != nil {
		t.Fatalf("scheduled group reply: %v", err)
	}
	upd, ok := findCallUpdate[*tg.UpdateNewScheduledMessage](out.(*tg.Updates))
	if !ok {
		t.Fatalf("scheduled reply updates = %#v", out.(*tg.Updates).Updates)
	}
	msg, ok := upd.Message.(*tg.Message)
	if !ok {
		t.Fatalf("scheduled message = %T", upd.Message)
	}
	header, ok := msg.ReplyTo.(*tg.MessageReplyHeader)
	if !ok || header.ReplyToMsgID != root.ID {
		t.Fatalf("scheduled reply header = %#v, want reply_to_msg_id=%d", msg.ReplyTo, root.ID)
	}
}

func TestBasicGroupExportMessageLink(t *testing.T) {
	f := newBasicGroupFixture(t)
	root := f.sendText(t, f.alice, "link me")

	out, err := replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.ChannelsExportMessageLinkRequest{
		Channel: &tg.InputChannel{ChannelID: f.chatID},
		ID:      root.ID,
	})
	if err != nil {
		t.Fatalf("exportMessageLink: %v", err)
	}
	link, ok := out.(*tg.ExportedMessageLink)
	if !ok {
		t.Fatalf("exportMessageLink result = %T", out)
	}
	want := fmt.Sprintf("https://t.me/c/%d/%d", f.chatID, root.ID)
	if link.Link != want {
		t.Fatalf("message link = %q, want %q", link.Link, want)
	}

	// Non-members cannot export links for the group or its messages.
	_, err = replyRPCErr(t, f.d, testSession(f.carol.ID), &tg.ChannelsExportMessageLinkRequest{
		Channel: &tg.InputChannel{ChannelID: f.chatID},
		ID:      root.ID,
	})
	requireRPCError(t, err, "CHANNEL_PRIVATE")

	// Invalid message ids are rejected.
	for _, id := range []int{0, -1, mathMaxInt32PlusOne()} {
		_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.ChannelsExportMessageLinkRequest{
			Channel: &tg.InputChannel{ChannelID: f.chatID},
			ID:      id,
		})
		requireRPCError(t, err, "MESSAGE_ID_INVALID")
	}
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.ChannelsExportMessageLinkRequest{
		Channel: &tg.InputChannel{ChannelID: f.chatID},
		ID:      999999999,
	})
	requireRPCError(t, err, "MESSAGE_ID_INVALID")

	// A private message id is not part of the group.
	privateMsg := sendText(t, f.d, f.alice, f.bob, "not in group", nil)
	_, err = replyRPCErr(t, f.d, testSession(f.bob.ID), &tg.ChannelsExportMessageLinkRequest{
		Channel: &tg.InputChannel{ChannelID: f.chatID},
		ID:      privateMsg.ID,
	})
	requireRPCError(t, err, "MESSAGE_ID_INVALID")

	// Invalid channel ids are rejected.
	_, err = replyRPCErr(t, f.d, testSession(f.alice.ID), &tg.ChannelsExportMessageLinkRequest{
		Channel: &tg.InputChannel{ChannelID: 1},
		ID:      root.ID,
	})
	requireRPCError(t, err, "CHANNEL_INVALID")

	// Unauthenticated callers are rejected.
	_, err = replyRPCErr(t, f.d, testSession(0), &tg.ChannelsExportMessageLinkRequest{
		Channel: &tg.InputChannel{ChannelID: f.chatID},
		ID:      root.ID,
	})
	requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
}

func mathMaxInt32PlusOne() int { return 1 << 31 }

func historyMessages(t *testing.T, out layerx.Out) []*tg.Message {
	t.Helper()
	var classes []tg.MessageClass
	switch v := out.(type) {
	case *tg.MessagesMessagesSlice:
		classes = v.Messages
	case *tg.MessagesMessages:
		classes = v.Messages
	default:
		t.Fatalf("getHistory returned %T", out)
	}
	msgs := make([]*tg.Message, 0, len(classes))
	for _, class := range classes {
		if msg, ok := class.(*tg.Message); ok {
			msgs = append(msgs, msg)
		}
	}
	return msgs
}
