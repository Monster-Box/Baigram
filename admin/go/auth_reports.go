package admin

import (
	"net/http"
	"strconv"
	"strings"
)

type adminAuthDeliveryReportItem struct {
	ID              int64  `json:"id"`
	AuthKeyID       string `json:"auth_key_id"`
	SessionID       int64  `json:"session_id"`
	ClientType      string `json:"client_type"`
	PhoneHash       string `json:"phone_hash"`
	CodeHash        string `json:"code_hash"`
	IssuedUserID    int64  `json:"issued_user_id"`
	IssuedUsername  string `json:"issued_username"`
	IssuedFirstName string `json:"issued_first_name"`
	IssuedLastName  string `json:"issued_last_name"`
	Channel         string `json:"channel"`
	MNC             string `json:"mnc"`
	CreatedAt       string `json:"created_at"`
}

func (s *Server) handleAuthDeliveryReports(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		respondErr(w, http.StatusMethodNotAllowed, "GET only")
		return
	}
	if s.data == nil {
		respondErr(w, http.StatusInternalServerError, "存储未配置")
		return
	}
	q := strings.TrimSpace(r.URL.Query().Get("q"))
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	if offset > maxAdminListOffset {
		respond(w, M{"items": []adminAuthDeliveryReportItem{}, "has_more": false, "total": 0})
		return
	}
	items, err := s.data.AdminListAuthDeliveryReports(r.Context(), q, limit+1, offset)
	if err != nil {
		respondErr(w, http.StatusInternalServerError, "验证码上报查询失败")
		return
	}
	hasMore := len(items) > limit
	if hasMore {
		items = items[:limit]
	}
	total, err := s.data.AdminCountAuthDeliveryReports(r.Context(), q)
	if err != nil {
		respondErr(w, http.StatusInternalServerError, "验证码上报统计失败")
		return
	}
	out := make([]adminAuthDeliveryReportItem, 0, len(items))
	for _, it := range items {
		out = append(out, adminAuthDeliveryReportItem{
			ID: it.ID, AuthKeyID: it.AuthKeyID, SessionID: it.SessionID,
			ClientType: it.ClientType, PhoneHash: it.PhoneHash, CodeHash: it.CodeHash,
			IssuedUserID: it.IssuedUserID, IssuedUsername: it.IssuedUsername,
			IssuedFirstName: it.IssuedFirstName, IssuedLastName: it.IssuedLastName,
			Channel: it.Channel, MNC: it.MNC, CreatedAt: formatUnixTime(it.CreatedAt),
		})
	}
	respond(w, M{"items": out, "has_more": hasMore, "total": total})
}
