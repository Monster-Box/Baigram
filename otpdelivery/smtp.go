package otpdelivery

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/mail"
	"net/smtp"
	"net/textproto"
	"strconv"
	"strings"
	"time"
)

type smtpSender struct {
	host, addr, mode   string
	username, password string
	from, fromHeader   string
	timeout            time.Duration
}

func newSMTP(get func(string, string) string) (Sender, error) {
	host := strings.TrimSpace(get("SMTP_HOST", ""))
	user := strings.TrimSpace(get("SMTP_USERNAME", ""))
	from := strings.TrimSpace(get("SMTP_FROM", ""))
	if host == "" && user == "" && from == "" {
		return nil, nil
	}
	if host == "" || strings.ContainsAny(host, " @/\t\r\n") || (strings.Contains(host, ":") && net.ParseIP(host) == nil) {
		return nil, errors.New("SMTP_HOST must be a host name or IP address")
	}
	if from == "" {
		from = user
	}
	name := get("SMTP_FROM_NAME", "Baigram")
	if !ValidEmail(from) || strings.ContainsAny(name, "\r\n") {
		return nil, errors.New("invalid SMTP_FROM or SMTP_FROM_NAME (SMTP_FROM defaults to SMTP_USERNAME)")
	}
	port, err := strconv.Atoi(get("SMTP_PORT", "587"))
	if err != nil || port < 1 || port > 65535 {
		return nil, errors.New("SMTP_PORT must be between 1 and 65535")
	}
	mode := strings.ToLower(strings.TrimSpace(get("SMTP_TLS", "starttls")))
	if mode != "starttls" && mode != "tls" && mode != "none" {
		return nil, errors.New("SMTP_TLS must be starttls, tls or none")
	}
	timeout, err := time.ParseDuration(get("SMTP_TIMEOUT", "10s"))
	if err != nil || timeout <= 0 {
		return nil, errors.New("SMTP_TIMEOUT must be a positive duration")
	}
	password := get("SMTP_PASSWORD", "")
	if user == "" && password != "" {
		return nil, errors.New("SMTP_PASSWORD requires SMTP_USERNAME")
	}
	return &smtpSender{
		host: host, addr: net.JoinHostPort(host, strconv.Itoa(port)), mode: mode,
		username: user, password: password, timeout: timeout,
		from: from, fromHeader: (&mail.Address{Name: name, Address: from}).String(),
	}, nil
}

func (s *smtpSender) Deliver(ctx context.Context, r Request) (Result, error) {
	now := time.Now()
	if err := r.Validate(now); err != nil {
		return Result{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, min(s.timeout, r.ExpiresAt.Sub(now)))
	defer cancel()

	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", s.addr)
	if err != nil {
		return Result{}, errors.New("SMTP connection failed")
	}
	defer conn.Close()
	// net/smtp does not take a context. Bound the whole exchange, including
	// the server greeting and the acknowledgement after the final DATA dot.
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	deadline, _ := ctx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		return Result{}, errors.New("SMTP deadline failed")
	}
	secure := &tls.Config{ServerName: s.host, MinVersion: tls.VersionTLS12}
	stream := conn
	if s.mode == "tls" {
		stream = tls.Client(conn, secure)
	}
	client, err := smtp.NewClient(stream, s.host)
	if err != nil {
		return Result{}, errors.New("SMTP handshake or greeting failed")
	}
	defer client.Close()
	if s.mode == "starttls" {
		if ok, _ := client.Extension("STARTTLS"); !ok {
			return Result{}, errors.New("SMTP STARTTLS unavailable")
		}
		if err := client.StartTLS(secure); err != nil {
			return Result{}, errors.New("SMTP STARTTLS failed")
		}
	}
	if s.username != "" {
		if err := client.Auth(smtp.PlainAuth("", s.username, s.password, s.host)); err != nil {
			return Result{}, errors.New("SMTP authentication failed")
		}
	}
	if err := client.Mail(s.from); err != nil {
		return Result{}, smtpFailure("MAIL FROM", err)
	}
	if err := client.Rcpt(r.Recipient); err != nil {
		return Result{}, smtpFailure("RCPT TO", err)
	}
	w, err := client.Data()
	if err != nil {
		return Result{}, smtpFailure("DATA", err)
	}
	if _, err := w.Write([]byte(s.message(r, time.Now()))); err != nil {
		return Result{}, errors.New("SMTP message write failed")
	}
	if err := w.Close(); err != nil {
		return Result{}, smtpFailure("acknowledgement", err)
	}
	// The 250 reply to DATA commits delivery. A dropped QUIT cannot undo it.
	_ = client.Quit()
	return Result{}, nil
}

func smtpFailure(stage string, err error) error {
	var reply *textproto.Error
	if errors.As(err, &reply) && reply.Code >= 400 && reply.Code < 600 {
		return fmt.Errorf("SMTP %s: %w", stage, &RejectedError{StatusCode: reply.Code, Retryable: reply.Code < 500})
	}
	if stage == "acknowledgement" {
		return fmt.Errorf("SMTP %s: %w", stage, ErrOutcomeUnknown)
	}
	return fmt.Errorf("SMTP %s failed", stage)
}

func (s *smtpSender) message(r Request, now time.Time) string {
	purpose := map[Purpose]string{
		PurposeLoginEmail:       "login",
		PurposeLoginEmailSetup:  "login email setup",
		PurposeLoginEmailChange: "login email change",
		PurposePasswordEmail:    "recovery email confirmation",
		PurposePasswordRecovery: "password recovery",
	}[r.Purpose]
	ttl := max(time.Second, r.ExpiresAt.Sub(now).Round(time.Second))
	expiry := ttl.String()
	if ttl == time.Minute {
		expiry = "1 minute"
	} else if ttl%time.Minute == 0 {
		expiry = fmt.Sprintf("%d minutes", ttl/time.Minute)
	}
	subject := "Your Baigram " + purpose + " code"
	return fmt.Sprintf("From: %s\r\nTo: %s\r\nDate: %s\r\nSubject: %s\r\n"+
		"MIME-Version: 1.0\r\nContent-Type: text/plain; charset=utf-8\r\n\r\n"+
		"%s is %s.\r\n\r\nThis code expires in %s. If you did not request it, ignore this email.\r\n",
		s.fromHeader, r.Recipient, now.Format(time.RFC1123Z), subject, subject, r.Code, expiry)
}
