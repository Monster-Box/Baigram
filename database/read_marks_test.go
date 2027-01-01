package database

import (
	"context"
	"testing"
	"time"
)

func TestBasicGroupReadEventCleanup(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := t.Context()
	// Use the first seconds of 1970 so a global sweep cannot reach normal
	// receipts in a shared test database.
	const cutoff = 10
	const now = BasicGroupReadMarkExpireSeconds + cutoff
	var occupied bool
	if err := st.DB.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM basic_group_read_events WHERE read_at < ?)`, cutoff).Scan(&occupied); err != nil || occupied {
		t.Fatalf("expected an unused test range, occupied=%t err=%v", occupied, err)
	}
	group := -time.Now().UnixNano()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(context.Background(), `DELETE FROM basic_group_read_events WHERE group_id IN (?,?)`, group, group-1)
	})
	// Neither group will receive any new reads. Seed a full batch, one
	// locked event, one more expired event and two valid ones.
	if _, err := st.DB.ExecContext(ctx,
		`INSERT INTO basic_group_read_events (group_id,user_id,max_id,read_at)
		 WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM seq WHERE i<?)
		 SELECT ?, 1, i, ? FROM seq`, basicGroupReadEventBatch, group, cutoff-2); err != nil {
		t.Fatal(err)
	}
	if _, err := st.DB.ExecContext(ctx,
		`INSERT INTO basic_group_read_events (group_id,user_id,max_id,read_at)
		 VALUES (?,2,1,?), (?,2,2,?), (?,2,3,?), (?,2,4,?)`,
		group-1, cutoff-3, group-1, cutoff-1, group-1, cutoff, group-1, cutoff+1); err != nil {
		t.Fatal(err)
	}

	// A different connection owns the oldest row. The next worker must
	// make progress without waiting for it or crossing the cutoff.
	tx, err := st.DB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var one int
	if err := tx.QueryRowContext(ctx,
		`SELECT 1 FROM basic_group_read_events WHERE group_id=? AND user_id=2 AND max_id=1 FOR UPDATE`, group-1).Scan(&one); err != nil {
		t.Fatal(err)
	}
	sweep := func(want int64) {
		t.Helper()
		batchCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if got, err := st.deleteExpiredBasicGroupReadEvents(batchCtx, now); err != nil || got != want {
			t.Fatalf("sweep = %d, %v, want %d", got, err, want)
		}
	}
	sweep(basicGroupReadEventBatch)
	sweep(1)
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	sweep(1)
	sweep(0)
	var count, earliest, latest int
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*), MIN(read_at), MAX(read_at) FROM basic_group_read_events WHERE group_id IN (?,?)`,
		group, group-1).Scan(&count, &earliest, &latest); err != nil {
		t.Fatal(err)
	}
	if count != 2 || earliest != cutoff || latest != cutoff+1 {
		t.Fatalf("remaining events = %d, dates [%d,%d]", count, earliest, latest)
	}
}
