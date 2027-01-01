package otpdelivery

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/textproto"
	"strconv"
	"strings"
	"testing"
	"time"
)

type settings map[string]string

func (m settings) get(key, fallback string) string {
	if v := m[key]; v != "" {
		return v
	}
	return fallback
}

func exampleRequest() Request {
	return Request{
		DeliveryID: "otp_test", Channel: ChannelEmail, Purpose: PurposePasswordRecovery,
		Code: "05123", Recipient: "alice@example.test", Locale: "zh-CN",
		ExpiresAt: time.Now().Add(10 * time.Minute),
	}
}

func TestNew(t *testing.T) {
	if sender, err := New(settings{}.get); sender != nil || err != nil {
		t.Fatal("unexpected delivery without configuration")
	}
	sender, err := New(settings{"SMTP_HOST": "mail.example.test", "SMTP_USERNAME": "from@example.test"}.get)
	if err != nil {
		t.Fatal(err)
	}
	s := sender.(*smtpSender)
	if s.mode != "starttls" || s.addr != "mail.example.test:587" || s.timeout != 10*time.Second || s.from != s.username {
		t.Fatal("SMTP defaults")
	}
	for _, cfg := range []settings{
		{"SMTP_HOST": "localhost"},
		{"SMTP_FROM": "from@example.test"},
		{"SMTP_HOST": "localhost", "SMTP_FROM": "from@example.test", "SMTP_PORT": "65536"},
		{"SMTP_HOST": "localhost", "SMTP_FROM": "from@example.test", "SMTP_TLS": "auto"},
		{"SMTP_HOST": "localhost", "SMTP_FROM": "from@example.test", "SMTP_TIMEOUT": "-1s"},
		{"SMTP_HOST": "localhost", "SMTP_FROM": "from@example.test", "SMTP_FROM_NAME": "name\r\nBcc: private"},
	} {
		if _, err := New(cfg.get); err == nil || strings.Contains(err.Error(), "private") {
			t.Fatalf("invalid or sensitive configuration error: %v", err)
		}
	}
}

func TestEmailRequest(t *testing.T) {
	a, err := NewDeliveryID()
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewDeliveryID()
	if err != nil || !strings.HasPrefix(a, "otp_") || len(a) != 36 || a == b {
		t.Fatal("invalid delivery IDs")
	}
	for _, address := range []string{"", "a", "a@@example.test", "Alice <alice@example.test>", "a@x,b@y", "a@x\r\nBcc:b@y", "a@x (comment)"} {
		if ValidEmail(address) {
			t.Errorf("accepted address %q", address)
		}
	}
	for _, change := range []func(*Request){
		func(r *Request) { r.Channel = "sms" },
		func(r *Request) { r.Purpose = "login_sms" },
		func(r *Request) { r.DeliveryID = "id\nheader" },
		func(r *Request) { r.Code = "1234\n" },
		func(r *Request) { r.ExpiresAt = time.Now() },
	} {
		r := exampleRequest()
		change(&r)
		if r.Validate(time.Now()) == nil {
			t.Fatal("accepted invalid request")
		}
	}
}

func TestTemplates(t *testing.T) {
	s := smtpSender{fromHeader: "Baigram <sender@example.test>"}
	r := exampleRequest()
	for p, subject := range map[Purpose]string{
		PurposeLoginEmail: "login", PurposeLoginEmailSetup: "login email setup",
		PurposeLoginEmailChange: "login email change", PurposePasswordEmail: "recovery email confirmation",
		PurposePasswordRecovery: "password recovery",
	} {
		r.Purpose = p
		body := s.message(r, r.ExpiresAt.Add(-10*time.Minute+200*time.Millisecond))
		if !strings.Contains(body, "Subject: Your Baigram "+subject+" code\r\n") ||
			!strings.Contains(body, "code is 05123.") || !strings.Contains(body, "expires in 10 minutes") {
			t.Fatalf("bad %s template", p)
		}
	}
}

// Exercise the SMTP protocol without a network route to a real mail server.
func serveSMTP(listener net.Listener, scenario string) error {
	conn, err := listener.Accept()
	if err != nil {
		return err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(3 * time.Second))
	c := textproto.NewConn(conn)
	if scenario == "timeout" {
		_, _ = c.ReadLine()
		return nil
	}
	if err := c.PrintfLine("220 mock SMTP"); err != nil {
		return err
	}
	for {
		line, err := c.ReadLine()
		if err != nil {
			if scenario == "starttls" && errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		switch {
		case strings.HasPrefix(line, "EHLO "):
			c.PrintfLine("250 mock")
		case scenario == "starttls":
			return errors.New("client downgraded to plain SMTP")
		case line == "MAIL FROM:<sender@example.test>":
			c.PrintfLine("250 sender ok")
		case line == "RCPT TO:<alice@example.test>":
			c.PrintfLine("250 recipient ok")
		case line == "DATA":
			c.PrintfLine("354 send")
			body, err := c.ReadDotBytes()
			if err != nil || !strings.Contains(string(body), "password recovery code is 05123.") ||
				!strings.Contains(string(body), "To: alice@example.test") {
				return errors.New("wrong SMTP message")
			}
			switch scenario {
			case "no-ack":
				return nil
			case "rejected":
				return c.PrintfLine("550 alice@example.test 05123")
			default:
				return c.PrintfLine("250 accepted") // QUIT may fail after acceptance.
			}
		default:
			return errors.New("unexpected SMTP command")
		}
	}
}

func TestSMTP(t *testing.T) {
	for _, scenario := range []string{"accepted", "no-ack", "rejected", "starttls", "timeout"} {
		t.Run(scenario, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			cfg := settings{
				"SMTP_HOST": "127.0.0.1", "SMTP_PORT": strconv.Itoa(listener.Addr().(*net.TCPAddr).Port),
				"SMTP_FROM": "sender@example.test", "SMTP_TLS": "none", "SMTP_TIMEOUT": "2s",
			}
			if scenario == "starttls" {
				delete(cfg, "SMTP_TLS")
			}
			if scenario == "timeout" {
				cfg["SMTP_TIMEOUT"] = "150ms"
			}
			sender, err := New(cfg.get)
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- serveSMTP(listener, scenario) }()
			start := time.Now()
			_, err = sender.Deliver(context.Background(), exampleRequest())
			if scenario == "timeout" && time.Since(start) > 2*time.Second {
				t.Error("server greeting was not bounded by SMTP_TIMEOUT")
			}
			listener.Close()
			if serverErr := <-done; serverErr != nil {
				t.Fatal(serverErr)
			}
			if (err == nil) != (scenario == "accepted") || errors.Is(err, ErrOutcomeUnknown) != (scenario == "no-ack") {
				t.Fatalf("SMTP outcome: %v", err)
			}
			if scenario == "rejected" {
				var rejected *RejectedError
				if !errors.As(err, &rejected) || rejected.StatusCode != 550 || strings.Contains(err.Error(), "05123") || strings.Contains(err.Error(), "@") {
					t.Fatal("rejection details or redaction")
				}
			}
		})
	}
}

func TestWebhookPolicy(t *testing.T) {
	if s, err := New(func(key, fallback string) string {
		if !strings.HasPrefix(key, "SMTP_") {
			t.Fatalf("unexpected legacy setting lookup: %s", key)
		}
		return fallback
	}); err != nil || s != nil {
		t.Fatal("unexpected environment route")
	}
	for _, address := range []string{
		"", "file:///private", "http://example.test", "https://user:private@example.test",
		"https://example.test?token=private", "https://example.test/#private", "https://example.test:0",
		"https://example.test:65536", "https://localhost", "https://mail.internal", "https://127.0.0.1",
		"https://169.254.169.254", "https://10.1.2.3", "https://100.64.1.2", "https://192.168.0.1",
		"https://168.63.129.16",
		"https://[::1]", "https://[::ffff:127.0.0.1]", "https://[fc00::1]", "https://[64:ff9b::7f00:1]",
	} {
		if _, err := newWebhook(WebhookConfig{Enabled: true, URL: address, TimeoutSeconds: 5}); err == nil || strings.Contains(err.Error(), "private") {
			t.Fatal("unsafe webhook address accepted or reflected")
		}
	}
	for _, timeout := range []int{0, -1, 61} {
		if _, err := newWebhook(WebhookConfig{Enabled: true, URL: "https://example.test", TimeoutSeconds: timeout}); err == nil {
			t.Fatal("invalid timeout accepted")
		}
	}
	public := netip.MustParseAddr("93.184.216.34")
	answers := []netip.Addr{public}
	var destinations []string
	lookup := func(_ context.Context, _, host string) ([]netip.Addr, error) {
		if host != "mail.example.test." {
			t.Fatal("unexpected DNS lookup")
		}
		return answers, nil
	}
	dial := webhookDialer(lookup, func(_ context.Context, _, addr string) (net.Conn, error) {
		destinations = append(destinations, addr)
		return nil, errors.New("mock dial")
	})
	_, _ = dial(t.Context(), "tcp", "mail.example.test:443")
	answers = append(answers, netip.MustParseAddr("172.16.0.1"))
	_, _ = dial(t.Context(), "tcp", "mail.example.test:443")
	_, _ = dial(t.Context(), "tcp", "[::1]:443")
	if len(destinations) != 1 || destinations[0] != public.String()+":443" || webhookTransport.Proxy != nil {
		t.Fatal("destination was re-resolved, proxied or private")
	}
}

func TestWebhookSnapshots(t *testing.T) {
	smtp := &smtpSender{}
	cfg := WebhookConfig{TimeoutSeconds: 5}
	var failure error
	load := func(context.Context) (WebhookConfig, error) { return cfg, failure }
	if s, err := Resolve(t.Context(), smtp, load); err != nil || s != smtp {
		t.Fatal("disabled webhook did not select SMTP")
	}
	cfg.Enabled, cfg.URL, cfg.Secret = true, "https://one.example.test/otp", "first"
	first, err := Resolve(t.Context(), smtp, load)
	if err != nil {
		t.Fatal(err)
	}
	cfg.URL, cfg.Secret, cfg.TimeoutSeconds = "https://two.example.test/otp", "second", 12
	second, err := Resolve(t.Context(), smtp, load)
	if err != nil {
		t.Fatal(err)
	}
	a, b := first.(*webhookSender), second.(*webhookSender)
	if a.url == b.url || string(a.secret) != "first" || string(b.secret) != "second" || b.client.Timeout != 12*time.Second || b.client.Transport != webhookTransport {
		t.Fatal("route snapshots were mixed or stale")
	}
	failure = errors.New("private database error")
	if s, err := Resolve(t.Context(), smtp, load); s != nil || err == nil || strings.Contains(err.Error(), "private") {
		t.Fatal("storage failure must be redacted and fail closed")
	}
}

// Exercise the production wire format and redirect policy using only an
// isolated test server. The production dialer is tested separately above.
func mockWebhook(t *testing.T, server *httptest.Server) *webhookSender {
	t.Helper()
	s, err := newWebhook(WebhookConfig{Enabled: true, URL: "https://example.test/otp", Secret: "test-secret", TimeoutSeconds: 5})
	if err != nil {
		t.Fatal(err)
	}
	s.url = server.URL + "/otp"
	s.client.Transport = server.Client().Transport
	return s
}

func TestWebhook(t *testing.T) {
	for _, tc := range []struct {
		status  int
		reply   string
		outcome string
	}{
		{200, `{"accepted":true,"message_id":"delivery-1"}`, "accepted"},
		{204, "", "accepted"},
		{200, `{"accepted":false,"error_code":"05123"}`, "rejected"},
		{429, `{"error_code":"alice@example.test"}`, "rejected"},
		{307, "", "rejected"},
		{200, "{}", "unknown"},
		{200, strings.Repeat(" ", 64<<10) + `{"accepted":true}`, "unknown"},
	} {
		t.Run(fmt.Sprintf("%d-%s", tc.status, tc.outcome), func(t *testing.T) {
			example := exampleRequest()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.URL.Path != "/otp" {
					t.Error("redirect followed")
					return
				}
				body, err := io.ReadAll(req.Body)
				var got webhookRequest
				if err != nil || json.Unmarshal(body, &got) != nil || got.Version != "1" || got.DeliveryID != example.DeliveryID ||
					got.Purpose != PurposePasswordRecovery || got.Channel != ChannelEmail || got.Recipient != example.Recipient ||
					got.Code != example.Code || got.Locale != "zh-CN" || got.ExpiresIn < 590 || got.ExpiresAt != example.ExpiresAt.UTC().Format(time.RFC3339) {
					t.Error("unexpected webhook request")
				}
				timestamp := req.Header.Get("X-Telesrv-Timestamp")
				mac := hmac.New(sha256.New, []byte("test-secret"))
				mac.Write([]byte(timestamp + "."))
				mac.Write(body)
				if req.Method != "POST" || req.Header.Get("Idempotency-Key") != example.DeliveryID || timestamp == "" ||
					req.Header.Get("X-Telesrv-Signature") != "sha256="+hex.EncodeToString(mac.Sum(nil)) {
					t.Error("unexpected webhook headers")
				}
				w.Header().Set("Location", "/redirect")
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.reply)
			}))
			defer server.Close()
			sender := mockWebhook(t, server)
			result, err := sender.Deliver(context.Background(), example)
			var rejected *RejectedError
			switch tc.outcome {
			case "accepted":
				if err != nil || (tc.status == 200 && result.ProviderMessageID != "delivery-1") {
					t.Fatalf("acceptance: %v", err)
				}
			case "rejected":
				if !errors.As(err, &rejected) || rejected.StatusCode != tc.status ||
					rejected.Retryable != (tc.status == 429) || strings.Contains(err.Error(), "05123") || strings.Contains(err.Error(), "@") {
					t.Fatal("rejection details or redaction")
				}
			case "unknown":
				if !errors.Is(err, ErrOutcomeUnknown) {
					t.Fatalf("missing uncertain outcome: %v", err)
				}
			}
		})
	}
}

func TestWebhookTransport(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
		_, _ = io.Copy(io.Discard, req.Body)
		// Simulate a provider accepting the request, then dropping the response.
		panic(http.ErrAbortHandler)
	}))
	defer server.Close()
	sender := mockWebhook(t, server)
	sender.url += "/private"
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := sender.Deliver(ctx, exampleRequest()); err == nil || errors.Is(err, ErrOutcomeUnknown) || strings.Contains(err.Error(), "private") {
		t.Fatal("cancelled before transmission must be a definite, redacted error")
	}
	if _, err := sender.Deliver(context.Background(), exampleRequest()); !errors.Is(err, ErrOutcomeUnknown) || strings.Contains(err.Error(), "private") {
		t.Fatal("lost response must be an unknown, redacted outcome")
	}
}
