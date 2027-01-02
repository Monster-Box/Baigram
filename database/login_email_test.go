package database

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
)

func TestLoginEmailOwnershipAndSignupRaces(t *testing.T) {
	st := openMediaTestStore(t)
	ctx := t.Context()
	suffix := randomPhoneSuffix(t)
	email := "login-" + suffix + "@example.invalid"
	other := authTestUser(t, st)
	if got, err := st.LoginEmail(ctx, other.ID); err != nil || got != "" {
		t.Fatalf("unset login email: got %q, err %v", got, err)
	}
	checkAvailable := func(id int64, address string, want bool) {
		t.Helper()
		if got, err := st.LoginEmailAvailable(ctx, id, address); err != nil || got != want {
			t.Fatalf("login email availability: got %v, err %v, want %v", got, err, want)
		}
	}
	checkAvailable(0, email, true)

	// Race two independent signups. Only the winner may own a row and the
	// losing attempt must leave its unshared identifier available.
	type signup struct{ phone, address string }
	race := func(a, b signup, conflict error) *User {
		t.Helper()
		type result struct {
			signup
			user *User
			err  error
		}
		start := make(chan struct{})
		results := make(chan result, 2)
		for _, input := range []signup{a, b} {
			go func() {
				<-start
				u, err := st.CreateUserWithLoginEmail(ctx, input.phone, "Login", "", input.address)
				results <- result{input, u, err}
			}()
		}
		close(start)
		win, lose := <-results, <-results
		for _, r := range []result{win, lose} {
			if r.user != nil && r.err == nil {
				t.Cleanup(func() {
					if _, err := st.DB.ExecContext(context.Background(), `DELETE FROM users WHERE id=?`, r.user.ID); err != nil {
						t.Errorf("clean up signup: %v", err)
					}
				})
			}
		}
		if win.err != nil {
			win, lose = lose, win
		}
		if win.err != nil || win.user == nil || lose.user != nil || !errors.Is(lose.err, conflict) {
			t.Fatalf("expected one signup and one %v, got %v and %v", conflict, win.err, lose.err)
		}
		if got, err := st.LoginEmail(ctx, win.user.ID); err != nil || got != strings.ToLower(win.address) {
			t.Fatalf("winning address changed: %q, err %v", got, err)
		}
		if conflict == ErrLoginEmailTaken {
			if _, err := st.GetUserByPhone(ctx, lose.phone); !errors.Is(err, sql.ErrNoRows) {
				t.Fatalf("losing phone was registered: %v", err)
			}
		} else {
			checkAvailable(0, lose.address, true)
		}
		return win.user
	}
	owner := race(signup{"+86130" + suffix, email}, signup{"+86131" + suffix, strings.ToUpper(email)}, ErrLoginEmailTaken)
	phone := "+86132" + suffix
	race(signup{phone, "first-" + email}, signup{phone, "second-" + email}, ErrPhoneTaken)

	checkAvailable(0, email, false)
	checkAvailable(other.ID, email, false)
	checkAvailable(owner.ID, email, true)
	if err := st.SetLoginEmail(ctx, owner.ID, " "+strings.ToUpper(email)+" "); err != nil {
		t.Fatalf("idempotent bind: %v", err)
	}
	if err := st.SetLoginEmail(ctx, other.ID, email); !errors.Is(err, ErrLoginEmailTaken) {
		t.Fatalf("duplicate bind: %v", err)
	}
	if got, err := st.LoginEmail(ctx, other.ID); err != nil || got != "" {
		t.Fatalf("failed bind changed address: %q, err %v", got, err)
	}

	if err := st.DeleteAccount(ctx, owner.ID); err != nil {
		t.Fatalf("soft delete: %v", err)
	}
	var stored sql.NullString
	if err := st.DB.QueryRowContext(ctx, `SELECT login_email FROM users WHERE id=? AND deleted_at<>0`, owner.ID).Scan(&stored); err != nil || stored.Valid {
		t.Fatalf("deleted row must clear login_email: valid=%v, err %v", stored.Valid, err)
	}
	if _, err := st.LoginEmail(ctx, owner.ID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("read deleted owner: %v", err)
	}
	if err := st.SetLoginEmail(ctx, owner.ID, email); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("bind deleted owner: %v", err)
	}
	checkAvailable(0, email, true)
	if err := st.SetLoginEmail(ctx, other.ID, email); err != nil {
		t.Fatalf("reuse released address: %v", err)
	}
	if got, err := st.LoginEmail(ctx, other.ID); err != nil || got != email {
		t.Fatalf("new owner did not receive address: %q, err %v", got, err)
	}
}
