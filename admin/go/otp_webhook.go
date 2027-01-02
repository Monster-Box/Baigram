package admin

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/otpdelivery"
)

type otpWebhookUpdate struct {
	Enabled        *bool   `json:"enabled"`
	URL            *string `json:"url"`
	TimeoutSeconds int     `json:"timeout_seconds"`
	Secret         string  `json:"secret"`
	ClearSecret    bool    `json:"clear_secret"`
	Revision       *int64  `json:"revision"`
}

func (s *Server) handleOTPWebhook(w http.ResponseWriter, r *http.Request) {
	if s.data == nil {
		respondErr(w, http.StatusServiceUnavailable, "配置存储不可用")
		return
	}
	var cfg otpdelivery.WebhookConfig
	var err error
	switch r.Method {
	case http.MethodGet:
		cfg, err = s.data.OTPWebhook(r.Context())
	case http.MethodPut:
		var req otpWebhookUpdate
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10))
		dec.DisallowUnknownFields()
		if dec.Decode(&req) != nil || dec.Decode(new(any)) != io.EOF || req.Enabled == nil ||
			req.URL == nil || req.Revision == nil || *req.Revision < 0 || (req.ClearSecret && req.Secret != "") {
			respondErr(w, http.StatusBadRequest, "配置字段不完整或密钥操作冲突")
			return
		}
		cfg = otpdelivery.WebhookConfig{
			Enabled: *req.Enabled, URL: strings.TrimSpace(*req.URL), Revision: *req.Revision,
			Secret: req.Secret, TimeoutSeconds: req.TimeoutSeconds,
		}
		if err := cfg.Validate(); err != nil {
			respondErr(w, http.StatusBadRequest, err.Error())
			return
		}
		acct := currentAccount(r)
		cfg, err = s.data.UpdateOTPWebhook(r.Context(), cfg, req.ClearSecret, acct.ID, acct.Username)
	default:
		respondErr(w, http.StatusMethodNotAllowed, "GET/PUT only")
		return
	}
	if errors.Is(err, database.ErrOTPWebhookConflict) {
		respondErr(w, http.StatusConflict, "配置已被修改，请重新加载后再保存")
		return
	}
	if err != nil {
		respondErr(w, http.StatusInternalServerError, "邮箱验证码投递配置读写失败")
		return
	}
	respond(w, M{"enabled": cfg.Enabled, "url": cfg.URL, "timeout_seconds": cfg.TimeoutSeconds,
		"secret_configured": cfg.Secret != "", "revision": cfg.Revision})
}
