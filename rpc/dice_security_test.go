package rpc

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/Monster-Box/Baigram/database"
	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
)

// An in-memory SQL fixture exercises the real RPC/replay code without services.
// Unexpected reads, writes and transactions fail the test instead of reaching a DB.
type diceTestDB struct {
	t            *testing.T
	raw          []byte
	flags        int
	readErr      error
	allowCreate  bool
	scheduleDate int
	allowCancel  bool
	cancelled    bool
}

func (f *diceTestDB) Connect(context.Context) (driver.Conn, error) { return &diceTestConn{f}, nil }
func (f *diceTestDB) Driver() driver.Driver                        { return diceTestDriver{} }

type diceTestDriver struct{}

func (diceTestDriver) Open(string) (driver.Conn, error) { return nil, errors.New("use connector") }

type diceTestConn struct{ f *diceTestDB }

func (c *diceTestConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected prepare")
}
func (c *diceTestConn) Close() error { return nil }
func (c *diceTestConn) Begin() (driver.Tx, error) {
	if c.f.allowCancel {
		return diceTestTx{}, nil
	}
	c.f.t.Error("unexpected transaction")
	return nil, errors.New("unexpected transaction")
}

type diceTestTx struct{}

func (diceTestTx) Commit() error   { return nil }
func (diceTestTx) Rollback() error { return nil }
func (c *diceTestConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if c.f.allowCancel && strings.HasPrefix(query, "UPDATE scheduled_messages SET state=?, updated_at=?") {
		if args[0].Value != database.ScheduledStateDeleted {
			c.f.t.Errorf("wrong cancelled state: %v", args[0])
		}
		c.f.cancelled = true
		return driver.RowsAffected(1), nil
	}
	if c.f.allowCreate && query == "INSERT INTO dice_media (id, data) VALUES (?, ?)" {
		c.f.raw = append([]byte(nil), args[1].Value.([]byte)...)
		return driver.RowsAffected(1), nil
	}
	c.f.t.Errorf("unexpected write: %s", query)
	return nil, errors.New("unexpected write")
}
func (c *diceTestConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	switch {
	case c.f.allowCancel && query == "SELECT id FROM users WHERE id=? FOR UPDATE":
		return diceRows(1, []driver.Value{int64(101)}), nil
	case c.f.scheduleDate != 0 && strings.Contains(query, "FROM scheduled_messages"):
		row := make([]driver.Value, 43)
		for i := range row {
			row[i] = int64(0)
		}
		for _, i := range []int{4, 13, 21, 30, 37} {
			row[i] = ""
		}
		for _, i := range []int{9, 10, 12, 28} {
			row[i] = nil
		}
		row[0], row[1], row[2], row[3] = int64(101), int64(1), int64(101), int64(1001)
		row[16], row[18], row[24], row[25] = int64(c.f.scheduleDate), database.ScheduledStatePending, database.MediaKindDice, int64(77)
		row[35], row[39] = int64(10), int64(101)
		return diceRows(43, row), nil
	case query == "SELECT data FROM dice_media WHERE id = ?":
		if c.f.readErr != nil {
			return nil, c.f.readErr
		}
		if c.f.raw == nil {
			return diceRows(1), nil
		}
		return diceRows(1, []driver.Value{c.f.raw}), nil
	case strings.Contains(query, "FROM users WHERE id=?"):
		id := args[0].Value.(int64)
		return diceRows(17, []driver.Value{id, "+10000000000", "", int64(123), "Dice", "", "", int64(0), int64(0), int64(0), int64(0), int64(0), nil, int64(0), time.Unix(1700000000, 0), false, int64(0)}), nil
	case strings.Contains(query, "FROM messages m"):
		return diceRows(42), nil
	case strings.Contains(query, "FROM messages WHERE from_id=? AND random_id=?"):
		if args[0].Value != int64(101) || args[1].Value != int64(1001) {
			c.f.t.Errorf("unexpected replay identity: %v", args)
			return diceRows(42), nil
		}
		row := make([]driver.Value, 42)
		for i := range row {
			row[i] = int64(0)
		}
		for _, i := range []int{3, 15, 27, 34} {
			row[i] = ""
		}
		for _, i := range []int{11, 12, 14, 24, 41} {
			row[i] = nil
		}
		row[0], row[1], row[2], row[4] = int64(10), int64(101), int64(101), int64(1700000000)
		row[19], row[20], row[21], row[22] = int64(1001), database.MediaKindDice, int64(77), int64(c.f.flags)
		return diceRows(42, row), nil
	case strings.Contains(query, "FROM message_hidden WHERE user_id=? AND message_id=?"):
		return diceRows(1), nil
	default:
		c.f.t.Errorf("unexpected read: %s", query)
		return nil, errors.New("unexpected read")
	}
}

type diceTestRows struct {
	width int
	data  [][]driver.Value
}

func diceRows(width int, data ...[]driver.Value) *diceTestRows { return &diceTestRows{width, data} }
func (r *diceTestRows) Columns() []string {
	names := make([]string, r.width)
	for i := range names {
		names[i] = fmt.Sprintf("column%d", i)
	}
	return names
}
func (r *diceTestRows) Close() error { return nil }
func (r *diceTestRows) Next(dest []driver.Value) error {
	if len(r.data) == 0 {
		return io.EOF
	}
	copy(dest, r.data[0])
	r.data = r.data[1:]
	return nil
}
func diceTestStore(t *testing.T, emoji string, flags int) (*database.Store, *diceTestDB) {
	t.Helper()
	var b bin.Buffer
	if err := (&tg.MessageMediaDice{Emoticon: emoji, Value: 4}).Encode(&b); err != nil {
		t.Fatal(err)
	}
	fixture := &diceTestDB{t: t, raw: b.Buf, flags: flags}
	db := sql.OpenDB(fixture)
	t.Cleanup(func() { _ = db.Close() })
	return &database.Store{DB: db}, fixture
}

func TestDiceReplayWireRejectsChanges(t *testing.T) {
	for _, tc := range []struct {
		name               string
		media              tg.InputMediaClass
		storedFlags        int
		noforwards, invert bool
	}{
		{name: "different emoji", media: &tg.InputMediaDice{Emoticon: "\U0001f3af"}},
		{name: "invalid emoji", media: &tg.InputMediaDice{Emoticon: "invalid"}},
		{name: "add protection", media: &tg.InputMediaDice{Emoticon: "\U0001f3b2"}, noforwards: true},
		{name: "strip protection", media: &tg.InputMediaDice{Emoticon: "\U0001f3b2"}, storedFlags: database.MediaFlagNoForwards},
		{name: "invert", media: &tg.InputMediaDice{Emoticon: "\U0001f3b2"}, invert: true},
		{name: "empty media", media: &tg.InputMediaEmpty{}},
		{name: "unclassified contact", media: &tg.InputMediaContact{PhoneNumber: "1", FirstName: "A"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, _ := diceTestStore(t, "\U0001f3b2", tc.storedFlags)
			d := newEmojiTestDispatcher()
			d.SetStore(st)
			_, err := callRPCAsErr(t, d, testSession(101), &tg.MessagesSendMediaRequest{
				Peer: &tg.InputPeerSelf{}, RandomID: 1001, Media: tc.media,
				Noforwards: tc.noforwards, InvertMedia: tc.invert,
			})
			requireRPCError(t, err, "RANDOM_ID_DUPLICATE")
		})
	}
}

func TestDiceReplayContent(t *testing.T) {
	st, fixture := diceTestStore(t, "\u26bd", database.MediaFlagNoForwards)
	d := newEmojiTestDispatcher()
	fp := withMediaFingerprint(sendFingerprint{viewerID: 101, convPeerID: 101, peerID: 101}, &tg.InputMediaDice{Emoticon: "\u26bd\ufe0f"}, false, true)
	stored := &database.Message{ToID: 101, MediaKind: database.MediaKindDice, MediaID: 77, MediaFlags: database.MediaFlagNoForwards}
	if !sameSentMessage(stored, fp) {
		t.Fatal("identical dice request rejected")
	}
	same, err := d.sameMediaContent(context.Background(), st, fp, stored.MediaKind, stored.MediaID)
	if err != nil || !same {
		t.Fatalf("normalized same emoji: %v %v", same, err)
	}
	other := withMediaFingerprint(sendFingerprint{}, &tg.InputMediaDice{Emoticon: "\U0001f3b2"}, false, false)
	same, err = d.sameMediaContent(context.Background(), st, other, stored.MediaKind, stored.MediaID)
	if err != nil || same {
		t.Fatalf("different emoji: %v %v", same, err)
	}
	fixture.raw = nil
	same, err = d.sameMediaContent(context.Background(), st, fp, stored.MediaKind, stored.MediaID)
	if err != nil || same {
		t.Fatalf("missing media: %v %v", same, err)
	}
	fixture.raw = []byte{1}
	if _, err := d.sameMediaContent(context.Background(), st, fp, stored.MediaKind, stored.MediaID); err == nil {
		t.Fatal("corrupt dice accepted")
	}
	fixture.readErr = errors.New("database unavailable")
	if _, err := d.sameMediaContent(context.Background(), st, fp, stored.MediaKind, stored.MediaID); !errors.Is(err, fixture.readErr) {
		t.Fatalf("read error lost: %v", err)
	}
	a := tg.InputSingleMedia{RandomID: 1, Media: &tg.InputMediaDice{Emoticon: "\u26bd"}}
	b := tg.InputSingleMedia{RandomID: 1, Media: &tg.InputMediaDice{Emoticon: "\u26bd\ufe0f"}}
	if string(albumItemIntentHash(a)) != string(albumItemIntentHash(b)) {
		t.Fatal("album fingerprint did not normalize emoji")
	}
}

func TestDiceImmediateResolve(t *testing.T) {
	st, fixture := diceTestStore(t, "", 0)
	fixture.allowCreate = true
	d := newEmojiTestDispatcher()
	input := &tg.InputMediaDice{Emoticon: "\u26bd\ufe0f"}
	if err := rejectScheduledDice(0, input); err != nil {
		t.Fatal(err)
	}
	media, err := d.resolveInputMedia(context.Background(), st, 101, input)
	if err != nil {
		t.Fatal(err)
	}
	if media.diceID == 0 || media.dice.Emoticon != "\u26bd" || media.dice.Value < 1 || media.dice.Value > 5 {
		t.Fatalf("invalid roll: %#v", media)
	}
	saved, err := loadDiceMedia(context.Background(), st, media.diceID)
	if err != nil || saved.Emoticon != media.dice.Emoticon || saved.Value != media.dice.Value {
		t.Fatalf("persisted roll changed: %v %v", saved, err)
	}
	if err := rejectScheduledDice(1700003600, &tg.InputMediaEmpty{}); err != nil {
		t.Fatal("non-dice scheduling changed")
	}
}

func TestDiceSchedulingGuards(t *testing.T) {
	d := newEmojiTestDispatcher()
	ctx := context.Background()
	_, err := d.scheduleOutgoing(ctx, nil, 101, 202, scheduledSend{mediaKind: database.MediaKindDice, scheduleDate: 1700003600}, 1700000000)
	requireRPCError(t, err, tg.ErrScheduleDateInvalid)
	item := database.ScheduledMessage{MediaKind: database.MediaKindDice}
	_, err = d.scheduledMessageUpdates(ctx, nil, 101, item, 1, 1700000000)
	requireRPCError(t, err, tg.ErrScheduleDateInvalid)
	err = d.recheckScheduledForward(ctx, nil, 101, &item)
	requireRPCError(t, err, tg.ErrScheduleDateInvalid)
}

func TestDiceLegacyScheduledWire(t *testing.T) {
	st, fixture := diceTestStore(t, "\U0001f3b2", 0)
	fixture.scheduleDate = int(time.Now().Unix()) + 3600
	d := newEmojiTestDispatcher()
	d.SetStore(st)
	_, err := callRPCAsErr(t, d, testSession(101), &tg.MessagesSendScheduledMessagesRequest{Peer: &tg.InputPeerSelf{}, ID: []int{1}})
	requireRPCError(t, err, tg.ErrScheduleDateInvalid)
	// A scheduled forwarding replay must not bypass the new validation.
	_, err = callRPCAsErr(t, d, testSession(101), &tg.MessagesForwardMessagesRequest{
		FromPeer: &tg.InputPeerSelf{}, ToPeer: &tg.InputPeerSelf{}, ID: []int{10}, RandomID: []int64{1001}, ScheduleDate: fixture.scheduleDate,
	})
	requireRPCError(t, err, tg.ErrScheduleDateInvalid)
	fixture.allowCancel = true
	d.deliverScheduled(context.Background(), st, database.ScheduledMessage{OwnerID: 101, PeerID: 101, ID: 1, MediaKind: database.MediaKindDice}, int(time.Now().Unix()))
	if !fixture.cancelled {
		t.Fatal("background delivery did not cancel the legacy roll")
	}
}

func TestDiceAlbumFingerprintCompatibility(t *testing.T) {
	if got := mediaFingerprint(&tg.InputMediaDice{Emoticon: "\U0001f3b2"}); got != "dice:\"\U0001f3b2\"" {
		t.Fatalf("changed the canonical fingerprint of existing album reservations: %q", got)
	}
}
