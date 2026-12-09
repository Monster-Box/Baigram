package rpc

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/mtp"
)

func TestEmptyDialogsStartupRPCs(t *testing.T) {
	st, err := database.Open(database.Config{
		MySQLHost: "127.0.0.1", MySQLPort: 3306, MySQLUser: "root",
		MySQLDatabase: "baigram",
		RedisHost:     "127.0.0.1", RedisPort: 6380,
	})
	if err != nil {
		t.Skipf("local mysql/redis not available: %v", err)
	}
	defer st.Close()
	ctx := context.Background()

	u, err := st.CreateUser(ctx, fmt.Sprintf("+86135%08d", time.Now().UnixNano()%100000000), "Empty", "Dialogs")
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	defer st.DB.ExecContext(ctx, `DELETE FROM user_state WHERE user_id=?`, u.ID)
	defer st.DB.ExecContext(ctx, `DELETE FROM users WHERE id=?`, u.ID)

	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetStore(st)
	sess := &mtp.Session{}
	sess.SetUserID(u.ID)

	dialogs, ok := callRPCAs(t, d, sess, &tg.MessagesGetDialogsRequest{
		OffsetPeer: &tg.InputPeerEmpty{}, Limit: 20,
	}).(*tg.MessagesDialogs)
	if !ok {
		t.Fatalf("getDialogs returned %T", callRPCAs(t, d, sess, &tg.MessagesGetDialogsRequest{
			OffsetPeer: &tg.InputPeerEmpty{}, Limit: 20,
		}))
	}
	if len(dialogs.Dialogs) != 0 || len(dialogs.Messages) != 0 || len(dialogs.Chats) != 0 {
		t.Fatalf("getDialogs should be empty: %#v", dialogs)
	}

	state, ok := callRPCAs(t, d, sess, &tg.UpdatesGetStateRequest{}).(*tg.UpdatesState)
	if !ok {
		t.Fatalf("getState returned %T", callRPCAs(t, d, sess, &tg.UpdatesGetStateRequest{}))
	}
	if state.Pts != 0 || state.Qts != 0 || state.Seq != 0 || state.UnreadCount != 0 {
		t.Fatalf("getState should be an empty state: %#v", state)
	}

	diff, ok := callRPCAs(t, d, sess, &tg.UpdatesGetDifferenceRequest{Pts: 0, Date: 0, Qts: 0}).(*tg.UpdatesDifferenceEmpty)
	if !ok {
		t.Fatalf("getDifference returned %T", callRPCAs(t, d, sess, &tg.UpdatesGetDifferenceRequest{}))
	}
	if diff.Seq != 0 {
		t.Fatalf("getDifference should be empty: %#v", diff)
	}
}
