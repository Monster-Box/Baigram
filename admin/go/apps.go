package admin

import (
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/Monster-Box/Baigram/database"
)

type developerAppPayload struct {
	OriginalID  int32  `json:"original_id"`
	APIID       int32  `json:"api_id"`
	APIHash     string `json:"api_hash"`
	UserID      int64  `json:"user_id"`
	Title       string `json:"title"`
	ShortName   string `json:"short_name"`
	URL         string `json:"url"`
	Platform    string `json:"platform"`
	Description string `json:"description"`
}

func (s *Server) handleApps(w http.ResponseWriter, r *http.Request) {
	if s.data == nil {
		respondErr(w, http.StatusInternalServerError, "数据存储不可用")
		return
	}
	switch r.Method {
	case http.MethodGet:
		q := strings.TrimSpace(r.URL.Query().Get("q"))
		page := max(queryInt(r, "page", 1), 1)
		size := clampSize(queryInt(r, "size", 20))
		items, total, err := s.data.ListDeveloperApps(r.Context(), q, page, size)
		if err != nil {
			respondErr(w, http.StatusInternalServerError, "应用列表读取失败")
			return
		}
		respond(w, M{"items": items, "total": total, "page": page, "size": size})
	case http.MethodPost:
		s.saveApp(w, r)
	default:
		respondErr(w, http.StatusMethodNotAllowed, "GET/POST only")
	}
}

func (s *Server) saveApp(w http.ResponseWriter, r *http.Request) {
	var req developerAppPayload
	if err := json.NewDecoder(io.LimitReader(r.Body, maxLoginBody)).Decode(&req); err != nil {
		respondErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	hash := strings.ToLower(strings.TrimSpace(req.APIHash))
	if hash != "" && !database.ValidAPIHash(hash) {
		respondErr(w, http.StatusBadRequest, "api_hash 必须是 32 位十六进制")
		return
	}
	if req.APIID < 0 || req.UserID < 0 {
		respondErr(w, http.StatusBadRequest, "api_id/user_id 非法")
		return
	}
	if req.OriginalID != 0 && req.APIID == 0 {
		respondErr(w, http.StatusBadRequest, "api_id 不能为空")
		return
	}
	title := strings.TrimSpace(req.Title)
	shortName := strings.TrimSpace(req.ShortName)
	url := strings.TrimSpace(req.URL)
	platform := strings.TrimSpace(req.Platform)
	description := strings.TrimSpace(req.Description)
	if len([]rune(title)) > 128 || len([]rune(shortName)) > 64 || len([]rune(url)) > 255 ||
		len([]rune(platform)) > 32 || len([]rune(description)) > 512 {
		respondErr(w, http.StatusBadRequest, "字段长度超限")
		return
	}
	app := &database.DeveloperApp{
		APIID: req.APIID, APIHash: hash, UserID: req.UserID,
		Title: title, ShortName: shortName, URL: url, Platform: platform, Description: description,
	}
	if err := s.data.SaveDeveloperApp(r.Context(), req.OriginalID, app); err != nil {
		switch err.Error() {
		case "API_HASH_INVALID":
			respondErr(w, http.StatusBadRequest, "api_hash 必须是 32 位十六进制")
		case "API_ID_INVALID":
			respondErr(w, http.StatusBadRequest, "api_id 不能为空")
		case "API_ID_NOT_FOUND":
			respondErr(w, http.StatusNotFound, "应用不存在")
		case "API_ID_CONFLICT":
			respondErr(w, http.StatusConflict, "api_id 冲突，请重试")
		default:
			respondErr(w, http.StatusInternalServerError, "保存失败")
		}
		return
	}
	respond(w, M{"ok": true, "api_id": app.APIID, "api_hash": app.APIHash})
}

func (s *Server) handleAppByID(w http.ResponseWriter, r *http.Request) {
	if s.data == nil {
		respondErr(w, http.StatusInternalServerError, "数据存储不可用")
		return
	}
	if r.Method != http.MethodDelete {
		respondErr(w, http.StatusMethodNotAllowed, "DELETE only")
		return
	}
	raw := strings.TrimPrefix(r.URL.Path, "/admin/api/v1/apps/")
	apiID, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 32)
	if err != nil || apiID <= 0 {
		respondErr(w, http.StatusBadRequest, "api_id 非法")
		return
	}
	deleted, err := s.data.DeleteDeveloperApp(r.Context(), int32(apiID))
	if err != nil {
		respondErr(w, http.StatusInternalServerError, "删除失败")
		return
	}
	respond(w, M{"ok": true, "deleted": deleted})
}
