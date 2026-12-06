package rpc

import (
	"io"
	"log/slog"
	"testing"

	"github.com/gotd/td/tg"
)

func TestEmptyDialogsStartupRPCs(t *testing.T) {
	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))

	dialogs, ok := callAuthedRPC(t, d, &tg.MessagesGetDialogsRequest{
		OffsetPeer: &tg.InputPeerEmpty{}, Limit: 20,
	}).(*tg.MessagesDialogsSlice)
	if !ok {
		t.Fatalf("getDialogs returned %T", callAuthedRPC(t, d, &tg.MessagesGetDialogsRequest{
			OffsetPeer: &tg.InputPeerEmpty{}, Limit: 20,
		}))
	}
	if dialogs.Count != 0 || len(dialogs.Dialogs) != 0 || len(dialogs.Messages) != 0 ||
		len(dialogs.Chats) != 0 || len(dialogs.Users) != 0 {
		t.Fatalf("getDialogs should be empty: %#v", dialogs)
	}

	state, ok := callAuthedRPC(t, d, &tg.UpdatesGetStateRequest{}).(*tg.UpdatesState)
	if !ok {
		t.Fatalf("getState returned %T", callAuthedRPC(t, d, &tg.UpdatesGetStateRequest{}))
	}
	if state.Pts != 0 || state.Qts != 0 || state.Seq != 0 || state.UnreadCount != 0 {
		t.Fatalf("getState should be an empty state: %#v", state)
	}

	diff, ok := callAuthedRPC(t, d, &tg.UpdatesGetDifferenceRequest{Pts: 0, Date: 0, Qts: 0}).(*tg.UpdatesDifferenceEmpty)
	if !ok {
		t.Fatalf("getDifference returned %T", callAuthedRPC(t, d, &tg.UpdatesGetDifferenceRequest{}))
	}
	if diff.Seq != 0 {
		t.Fatalf("getDifference should be empty: %#v", diff)
	}
}
