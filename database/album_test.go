package database

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestAlbumReservation(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	owner := time.Now().UnixNano() & 0x3fffffffffffffff
	peer := owner + 1
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM album_group_reservations WHERE owner_id=?`, owner)
	})

	a := AlbumReservationItem{RandomID: 11, IntentHash: []byte("intent-a")}
	b := AlbumReservationItem{RandomID: 12, IntentHash: []byte("intent-b")}
	c := AlbumReservationItem{RandomID: 13, IntentHash: []byte("intent-c")}

	groupedID, err := st.ReserveAlbumGroup(ctx, owner, peer, []AlbumReservationItem{a, b}, 9001)
	if err != nil || groupedID != 9001 {
		t.Fatalf("first reservation: %v %d", err, groupedID)
	}
	reused, err := st.ReserveAlbumGroup(ctx, owner, peer, []AlbumReservationItem{b, c}, 9002)
	if err != nil || reused != groupedID {
		t.Fatalf("subset retry must reuse group: %v %d", err, reused)
	}
	again, err := st.ReserveAlbumGroup(ctx, owner, peer, []AlbumReservationItem{a, b, c}, 9003)
	if err != nil || again != groupedID {
		t.Fatalf("full retry must reuse group: %v %d", err, again)
	}
	if _, err := st.ReserveAlbumGroup(ctx, owner, peer, []AlbumReservationItem{
		{RandomID: 11, IntentHash: []byte("different")},
	}, 9004); !errors.Is(err, ErrAlbumIntentConflict) {
		t.Fatalf("intent conflict: %v", err)
	}
}

func TestAlbumReservationConcurrent(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	owner := time.Now().UnixNano() & 0x3fffffffffffffff
	peer := owner + 1
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(ctx, `DELETE FROM album_group_reservations WHERE owner_id=?`, owner)
	})

	items := []AlbumReservationItem{
		{RandomID: 21, IntentHash: []byte("i21")},
		{RandomID: 22, IntentHash: []byte("i22")},
	}
	const workers = 4
	results := make([]int64, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = st.ReserveAlbumGroup(ctx, owner, peer, items, int64(1000+idx))
		}(i)
	}
	wg.Wait()
	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Fatalf("worker %d: %v", i, errs[i])
		}
		if results[i] != results[0] {
			t.Fatalf("workers disagree: %v", results)
		}
	}
}
