package rpc

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func newAuthFlowDispatcher(t *testing.T, st *database.Store) *Dispatcher {
	t.Helper()
	d := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.SetStore(st)
	d.SetAPIValidator(nil, func(int32, string) bool { return true })
	SetConfigOverride("127.0.0.1", 9442, true)
	return d
}

func clearSendCodeFlood(t *testing.T, st *database.Store, phone string) {
	t.Helper()
	canonical, ok := normalizePhone(phone)
	if !ok {
		canonical = phone
	}
	if err := st.Redis.Del(context.Background(),
		"auth:sendcode:phone:"+canonical, "auth:sendcode:ip:unknown", "auth:sendcode:global").Err(); err != nil {
		t.Fatalf("clear sendcode flood keys: %v", err)
	}
}

func TestResendCodeRoutesByPremium(t *testing.T) {
	if !isPreLogin(layerx.SymAuthResendCode) || !isPreLogin(layerx.SymAuthCancelCode) {
		t.Fatal("resendCode and cancelCode must be pre-login methods")
	}

	t.Run("premium uses SMS", func(t *testing.T) {
		st := openTestStore(t)
		d := newAuthFlowDispatcher(t, st)
		ctx := context.Background()
		u := newTestUser(t, st, "ResP")
		if err := st.SetUserPremium(ctx, u.ID, true); err != nil {
			t.Fatalf("set premium: %v", err)
		}
		oldKey := normalizeKeyHex(newAuthTestSession(t).AuthKey.AuthKeyIDHex())
		seedAuthorization(t, st, u.ID, oldKey, "Old Device", 0, false)
		t.Cleanup(func() {
			canonical, _ := normalizePhone(u.Phone)
			_ = st.Redis.Del(ctx, "auth:sendcode:phone:"+canonical, "auth:sendcode:ip:unknown", "auth:sendcode:global").Err()
		})

		sent := callAuthRPC(t, d, &tg.AuthSendCodeRequest{PhoneNumber: u.Phone, APIID: 2040, APIHash: "test"}).(*tg.AuthSentCode)
		if _, ok := sent.Type.(*tg.AuthSentCodeTypeApp); !ok {
			t.Fatalf("sendCode type = %T, want App", sent.Type)
		}
		before, err := st.GetHistoryPage(ctx, u.ID, OfficialUserID, 0, 0, 0, 10)
		if err != nil || len(before) != 1 {
			t.Fatalf("history before resend = %d, err=%v; want 1", len(before), err)
		}
		clearSendCodeFlood(t, st, u.Phone)

		out := callAuthRPC(t, d, &tg.AuthResendCodeRequest{
			PhoneNumber: u.Phone, PhoneCodeHash: sent.PhoneCodeHash,
		}).(*tg.AuthSentCode)
		if _, ok := out.Type.(*tg.AuthSentCodeTypeSMS); !ok {
			t.Fatalf("resendCode type = %T, want SMS for premium", out.Type)
		}
		if out.PhoneCodeHash != sent.PhoneCodeHash {
			t.Fatalf("hash changed: %q -> %q", sent.PhoneCodeHash, out.PhoneCodeHash)
		}
		after, err := st.GetHistoryPage(ctx, u.ID, OfficialUserID, 0, 0, 0, 10)
		if err != nil || len(after) != 1 {
			t.Fatalf("premium SMS resend added device message: len=%d err=%v", len(after), err)
		}
	})

	t.Run("regular user continues device code", func(t *testing.T) {
		st := openTestStore(t)
		d := newAuthFlowDispatcher(t, st)
		ctx := context.Background()
		u := newTestUser(t, st, "ResN")
		oldKey := normalizeKeyHex(newAuthTestSession(t).AuthKey.AuthKeyIDHex())
		seedAuthorization(t, st, u.ID, oldKey, "Old Device", 0, false)
		t.Cleanup(func() {
			canonical, _ := normalizePhone(u.Phone)
			_ = st.Redis.Del(ctx, "auth:sendcode:phone:"+canonical, "auth:sendcode:ip:unknown", "auth:sendcode:global").Err()
		})

		sent := callAuthRPC(t, d, &tg.AuthSendCodeRequest{PhoneNumber: u.Phone, APIID: 2040, APIHash: "test"}).(*tg.AuthSentCode)
		if _, ok := sent.Type.(*tg.AuthSentCodeTypeApp); !ok {
			t.Fatalf("sendCode type = %T, want App", sent.Type)
		}
		clearSendCodeFlood(t, st, u.Phone)

		out := callAuthRPC(t, d, &tg.AuthResendCodeRequest{
			PhoneNumber: u.Phone, PhoneCodeHash: sent.PhoneCodeHash,
		}).(*tg.AuthSentCode)
		if _, ok := out.Type.(*tg.AuthSentCodeTypeApp); !ok {
			t.Fatalf("resendCode type = %T, want App for regular user", out.Type)
		}
		if out.PhoneCodeHash != sent.PhoneCodeHash {
			t.Fatalf("hash changed: %q -> %q", sent.PhoneCodeHash, out.PhoneCodeHash)
		}
		history, err := st.GetHistoryPage(ctx, u.ID, OfficialUserID, 0, 0, 0, 10)
		if err != nil {
			t.Fatalf("history: %v", err)
		}
		if len(history) != 2 {
			t.Fatalf("history len = %d, want 2 login code notices", len(history))
		}
		for _, msg := range history {
			if msg.FromID != OfficialUserID || msg.Text[:11] != "Login code:" {
				t.Fatalf("unexpected notice %d -> %d %q", msg.FromID, msg.ToID, msg.Text)
			}
		}
	})

	t.Run("regular user without device gets SEND_CODE_UNAVAILABLE", func(t *testing.T) {
		st := openTestStore(t)
		d := newAuthFlowDispatcher(t, st)
		ctx := context.Background()
		u := newTestUser(t, st, "ResU")
		t.Cleanup(func() {
			canonical, _ := normalizePhone(u.Phone)
			_ = st.Redis.Del(ctx, "auth:sendcode:phone:"+canonical, "auth:sendcode:ip:unknown", "auth:sendcode:global").Err()
		})

		sent := callAuthRPC(t, d, &tg.AuthSendCodeRequest{PhoneNumber: u.Phone, APIID: 2040, APIHash: "test"}).(*tg.AuthSentCode)
		if _, ok := sent.Type.(*tg.AuthSentCodeTypeSMS); !ok {
			t.Fatalf("sendCode type = %T, want SMS without devices", sent.Type)
		}
		clearSendCodeFlood(t, st, u.Phone)

		_, err := callRPCAsErr(t, d, newAuthTestSession(t), &tg.AuthResendCodeRequest{
			PhoneNumber: u.Phone, PhoneCodeHash: sent.PhoneCodeHash,
		})
		requireRPCError(t, err, "SEND_CODE_UNAVAILABLE")
	})
}

func TestCancelCodeInvalidatesHash(t *testing.T) {
	st := openTestStore(t)
	d := newAuthFlowDispatcher(t, st)
	ctx := context.Background()
	u := newTestUser(t, st, "CanA")
	phone, ok := normalizePhone(u.Phone)
	if !ok {
		t.Fatalf("normalize phone %q", u.Phone)
	}
	code, hash, err := st.SaveCode(ctx, phone, true)
	if err != nil {
		t.Fatalf("save code: %v", err)
	}

	out := callAuthRPC(t, d, &tg.AuthCancelCodeRequest{
		PhoneNumber: u.Phone, PhoneCodeHash: hash,
	})
	if _, ok := out.(*tg.BoolTrue); !ok {
		t.Fatalf("cancelCode returned %T, want BoolTrue", out)
	}
	if err := st.VerifyCode(ctx, hash, code); err == nil {
		t.Fatal("code still valid after cancelCode")
	}
	_, err = callRPCAsErr(t, d, newAuthTestSession(t), &tg.AuthCancelCodeRequest{
		PhoneNumber: u.Phone, PhoneCodeHash: hash,
	})
	requireRPCError(t, err, "PHONE_CODE_EXPIRED")
	_, err = callRPCAsErr(t, d, newAuthTestSession(t), &tg.AuthSignInRequest{
		PhoneNumber: u.Phone, PhoneCodeHash: hash, PhoneCode: code,
	})
	requireRPCError(t, err, "PHONE_CODE_EXPIRED")
}
