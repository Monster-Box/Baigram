package otpdelivery

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptrace"
	"strconv"
	"sync/atomic"
	"time"
)

type webhookSender struct {
	url    string
	secret []byte
	client *http.Client
}

func newWebhook(cfg WebhookConfig) (*webhookSender, error) {
	if err := cfg.Validate(); err != nil || !cfg.Enabled {
		return nil, errors.New("invalid or disabled email webhook")
	}
	return &webhookSender{
		url: cfg.URL, secret: []byte(cfg.Secret),
		client: &http.Client{
			Timeout:   time.Duration(cfg.TimeoutSeconds) * time.Second,
			Transport: webhookTransport,
			// Never forward an OTP or signature to a redirect target.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}


type webhookRequest struct {
	Version    string  `json:"version"`
	DeliveryID string  `json:"delivery_id"`
	Purpose    Purpose `json:"purpose"`
	Channel    Channel `json:"channel"`
	Recipient  string  `json:"recipient"`
	Code       string  `json:"code"`
	ExpiresAt  string  `json:"expires_at"`
	ExpiresIn  int64   `json:"expires_in"`
	Locale     string  `json:"locale,omitempty"`
}

func (s *webhookSender) Deliver(ctx context.Context, r Request) (Result, error) {
	now := time.Now()
	if err := r.Validate(now); err != nil {
		return Result{}, err
	}
	body, err := json.Marshal(webhookRequest{
		Version: "1", DeliveryID: r.DeliveryID, Purpose: r.Purpose, Channel: r.Channel,
		Recipient: r.Recipient, Code: r.Code, Locale: r.Locale,
		ExpiresAt: r.ExpiresAt.UTC().Format(time.RFC3339),
		ExpiresIn: max(1, int64(r.ExpiresAt.Sub(now)/time.Second)),
	})
	if err != nil {
		return Result{}, errors.New("email webhook encoding failed")
	}
	ctx, cancel := context.WithDeadline(ctx, r.ExpiresAt)
	defer cancel()
	var sent atomic.Bool
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{WroteHeaders: func() { sent.Store(true) }})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return Result{}, errors.New("email webhook request failed")
	}
	stamp := strconv.FormatInt(now.Unix(), 10)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Idempotency-Key", r.DeliveryID)
	req.Header.Set("X-Telesrv-Timestamp", stamp)
	if len(s.secret) > 0 {
		mac := hmac.New(sha256.New, s.secret)
		mac.Write([]byte(stamp + "."))
		mac.Write(body)
		req.Header.Set("X-Telesrv-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	}
	resp, err := s.client.Do(req)
	if err != nil {
		// Never propagate net/http errors verbatim: URLs can contain secrets.
		if sent.Load() {
			return Result{}, ErrOutcomeUnknown
		}
		return Result{}, errors.New("email webhook connection failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent {
		return Result{}, nil
	}
	var ack struct {
		Accepted  *bool  `json:"accepted"`
		MessageID string `json:"message_id"`
		ErrorCode string `json:"error_code"`
		Retryable bool   `json:"retryable"`
	}
	const limit = 64 << 10
	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	decoded := readErr == nil && len(raw) <= limit && json.Unmarshal(raw, &ack) == nil
	if resp.StatusCode < 200 || resp.StatusCode >= 300 || (decoded && ack.Accepted != nil && !*ack.Accepted) {
		return Result{}, &RejectedError{
			StatusCode: resp.StatusCode, Code: ack.ErrorCode,
			Retryable: ack.Retryable || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500,
		}
	}
	if !decoded || ack.Accepted == nil {
		return Result{}, ErrOutcomeUnknown
	}
	return Result{ProviderMessageID: ack.MessageID}, nil
}
