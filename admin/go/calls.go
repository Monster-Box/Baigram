package admin

import (
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const maxAdminListOffset = 100000

type adminCallRatingItem struct {
	ID            int64  `json:"id"`
	CallID        string `json:"call_id"`
	UserID        int64  `json:"user_id"`
	UserPhone     string `json:"user_phone"`
	UserUsername  string `json:"user_username"`
	UserFirstName string `json:"user_first_name"`
	UserLastName  string `json:"user_last_name"`
	PeerID        int64  `json:"peer_id"`
	PeerPhone     string `json:"peer_phone"`
	PeerUsername  string `json:"peer_username"`
	PeerFirstName string `json:"peer_first_name"`
	PeerLastName  string `json:"peer_last_name"`
	Rating        int    `json:"rating"`
	Comment       string `json:"comment"`
	Video         bool   `json:"video"`
	Duration      int    `json:"duration"`
	CallDate      string `json:"call_date"`
	CreatedAt     string `json:"created_at"`
	UpdatedAt     string `json:"updated_at"`
}

func formatUnixTime(sec int64) string {
	if sec <= 0 {
		return "-"
	}
	return time.Unix(sec, 0).Format("2006-01-02 15:04:05")
}

func (s *Server) handleCallRatings(w http.ResponseWriter, r *http.Request) {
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
		respond(w, M{"items": []adminCallRatingItem{}, "has_more": false, "total": 0, "average": 0})
		return
	}
	items, err := s.data.AdminListCallRatings(r.Context(), q, limit+1, offset)
	if err != nil {
		respondErr(w, http.StatusInternalServerError, "通话评价查询失败")
		return
	}
	hasMore := len(items) > limit
	if hasMore {
		items = items[:limit]
	}
	total, avg, err := s.data.AdminCallRatingStats(r.Context(), q)
	if err != nil {
		respondErr(w, http.StatusInternalServerError, "通话评价统计失败")
		return
	}
	out := make([]adminCallRatingItem, 0, len(items))
	for _, it := range items {
		out = append(out, adminCallRatingItem{
			ID: it.ID, CallID: strconv.FormatInt(it.CallID, 10),
			UserID: it.UserID, UserPhone: it.UserPhone, UserUsername: it.UserUsername,
			UserFirstName: it.UserFirstName, UserLastName: it.UserLastName,
			PeerID: it.PeerID, PeerPhone: it.PeerPhone, PeerUsername: it.PeerUsername,
			PeerFirstName: it.PeerFirstName, PeerLastName: it.PeerLastName,
			Rating: it.Rating, Comment: it.Comment, Video: it.Video,
			Duration:  it.Duration,
			CallDate:  formatUnixTime(it.CallDate),
			CreatedAt: formatUnixTime(it.CreatedAt),
			UpdatedAt: formatUnixTime(it.UpdatedAt),
		})
	}
	respond(w, M{
		"items":    out,
		"has_more": hasMore,
		"total":    total,
		"average":  math.Round(avg*100) / 100,
	})
}
