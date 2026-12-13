package database

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestUserLanguageRoundTrip(t *testing.T) {
	ctx := context.Background()
	st, err := Open(Config{
		MySQLHost: "127.0.0.1", MySQLPort: 3306, MySQLUser: "root",
		MySQLDatabase: "baigram_test", RedisHost: "127.0.0.1", RedisPort: 6380, RedisDB: 9,
	})
	if err != nil {
		t.Skipf("local mysql/redis not available: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	phone := fmt.Sprintf("+86135%08d", time.Now().UnixNano()%100000000)
	u, err := st.CreateUser(ctx, phone, "Lang", "")
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	t.Cleanup(func() {
		_, _ = st.DB.ExecContext(context.Background(), `DELETE FROM users WHERE id=?`, u.ID)
	})

	pack, code, err := st.UserLanguage(ctx, u.ID)
	if err != nil {
		t.Fatalf("read empty: %v", err)
	}
	if pack != "" || code != "" {
		t.Fatalf("initial = %q %q", pack, code)
	}

	if err := st.SetUserLanguage(ctx, u.ID, "ios", "zh-hans"); err != nil {
		t.Fatalf("set: %v", err)
	}
	pack, code, err = st.UserLanguage(ctx, u.ID)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if pack != "ios" || code != "zh-hans" {
		t.Fatalf("after set = %q %q", pack, code)
	}

	if err := st.SetUserLanguage(ctx, u.ID, "tdesktop", "ru"); err != nil {
		t.Fatalf("overwrite: %v", err)
	}
	pack, code, err = st.UserLanguage(ctx, u.ID)
	if err != nil {
		t.Fatalf("read again: %v", err)
	}
	if pack != "tdesktop" || code != "ru" {
		t.Fatalf("after overwrite = %q %q", pack, code)
	}
}
