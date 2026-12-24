package database

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

func newTestDeliveryReport(authKey, phoneHash, clientType string, at time.Time) AuthDeliveryReport {
	return AuthDeliveryReport{
		AuthKeyID:  authKey,
		SessionID:  1,
		ClientType: clientType,
		PhoneHash:  phoneHash,
		CodeHash:   strings.Repeat("a", 64),
		Channel:    "device",
		MNC:        "46000",
		CreatedAt:  at,
	}
}

func testDeliveryRedisKeys(authKey, phoneHash string, at time.Time) []string {
	now := at.Unix()
	return []string{
		fmt.Sprintf("auth_delivery:hour:%s:%d", authKey, now/3600),
		fmt.Sprintf("auth_delivery:day:%s:%d", phoneHash, now/86400),
	}
}

func TestCreateAuthDeliveryReportConcurrentRateLimit(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	authKey := authTestKeyID(t)
	phoneHash := authTestKeyID(t) + authTestKeyID(t) + authTestKeyID(t) + authTestKeyID(t)
	now := time.Now()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(context.Background(),
			`DELETE FROM auth_delivery_reports WHERE auth_key_id=?`, authKey)
		_ = st.Redis.Del(context.Background(), testDeliveryRedisKeys(authKey, phoneHash, now)...).Err()
	})

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		created  int
		limited  int
		otherErr error
	)
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			r := newTestDeliveryReport(authKey, phoneHash, "client"+strings.Repeat("x", i%5)+string(rune('0'+i%10)), now)
			r.SessionID = int64(i + 1)
			_, ok, err := st.CreateAuthDeliveryReport(ctx, r)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil && ok:
				created++
			case err == ErrAuthDeliveryRateLimited:
				limited++
			case err != nil:
				if otherErr == nil {
					otherErr = err
				}
			}
		}(i)
	}
	wg.Wait()
	if otherErr != nil {
		t.Fatalf("unexpected error: %v", otherErr)
	}
	if created != MaxAuthDeliveryReportsPerHour {
		t.Fatalf("created = %d, want %d (limited=%d)", created, MaxAuthDeliveryReportsPerHour, limited)
	}
	var rows int
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM auth_delivery_reports WHERE auth_key_id=?`, authKey).Scan(&rows); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	if rows != MaxAuthDeliveryReportsPerHour {
		t.Fatalf("stored rows = %d, want %d", rows, MaxAuthDeliveryReportsPerHour)
	}
}

func TestDeleteExpiredAuthDeliveryReports(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := context.Background()
	authKey := authTestKeyID(t)
	phoneHash := authTestKeyID(t) + authTestKeyID(t) + authTestKeyID(t) + authTestKeyID(t)
	now := time.Now()
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(context.Background(),
			`DELETE FROM auth_delivery_reports WHERE auth_key_id=?`, authKey)
		_ = st.Redis.Del(context.Background(), testDeliveryRedisKeys(authKey, phoneHash, now)...).Err()
	})

	old := time.Now().Add(-AuthDeliveryReportRetention - time.Hour)
	if _, created, err := st.CreateAuthDeliveryReport(ctx,
		newTestDeliveryReport(authKey, phoneHash, "old", old)); err != nil || !created {
		t.Fatalf("create old report: created=%v err=%v", created, err)
	}
	fresh := newTestDeliveryReport(authKey, phoneHash, "fresh", time.Now())
	fresh.SessionID = 2
	if _, created, err := st.CreateAuthDeliveryReport(ctx, fresh); err != nil || !created {
		t.Fatalf("create fresh report: created=%v err=%v", created, err)
	}

	n, err := st.DeleteExpiredAuthDeliveryReports(ctx, time.Now().Add(-AuthDeliveryReportRetention))
	if err != nil {
		t.Fatalf("delete expired: %v", err)
	}
	if n != 1 {
		t.Fatalf("deleted %d reports, want 1", n)
	}
	var rows int
	if err := st.DB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM auth_delivery_reports WHERE auth_key_id=?`, authKey).Scan(&rows); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	if rows != 1 {
		t.Fatalf("remaining rows = %d, want 1", rows)
	}
}
