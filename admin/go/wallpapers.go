package admin

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"image"
	"image/jpeg"
	_ "image/png"
	"io"
	"log/slog"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	maxWallPaperUploadBytes = 32 << 20
	// 64M pixels would let a small compressed upload expand to ~256MB of RGBA
	// during decode; 16M still covers 4K phone wallpapers.
	maxWallPaperPixels    = 16_000_000
	wallPaperThumbMaxSide = 320
)

type wpJSONBytes struct {
	Base64 string `json:"__bytes__"`
}

type wpAttrJSON struct {
	Kind     string `json:"_"`
	W        int    `json:"w,omitempty"`
	H        int    `json:"h,omitempty"`
	FileName string `json:"file_name,omitempty"`
}

type wpThumbJSON struct {
	Kind   string       `json:"_"`
	Type   string       `json:"type"`
	W      int          `json:"w,omitempty"`
	H      int          `json:"h,omitempty"`
	Size   int          `json:"size,omitempty"`
	Bytes  *wpJSONBytes `json:"bytes,omitempty"`
	File   string       `json:"file,omitempty"`
	SHA256 string       `json:"sha256,omitempty"`
}

type wpDocJSON struct {
	ID            int64         `json:"id"`
	AccessHash    int64         `json:"access_hash"`
	FileReference wpJSONBytes   `json:"file_reference"`
	Date          int           `json:"date"`
	MimeType      string        `json:"mime_type"`
	Size          int64         `json:"size"`
	DCID          int           `json:"dc_id"`
	File          string        `json:"file"`
	SHA256        string        `json:"sha256,omitempty"`
	Attributes    []wpAttrJSON  `json:"attributes,omitempty"`
	Thumbs        []wpThumbJSON `json:"thumbs,omitempty"`
}

type wpSettingsJSON struct {
	Blur                  bool   `json:"blur,omitempty"`
	Motion                bool   `json:"motion,omitempty"`
	BackgroundColor       *int   `json:"background_color,omitempty"`
	SecondBackgroundColor *int   `json:"second_background_color,omitempty"`
	ThirdBackgroundColor  *int   `json:"third_background_color,omitempty"`
	FourthBackgroundColor *int   `json:"fourth_background_color,omitempty"`
	Intensity             *int   `json:"intensity,omitempty"`
	Rotation              *int   `json:"rotation,omitempty"`
	Emoticon              string `json:"emoticon,omitempty"`
}

type wpJSON struct {
	ID         int64           `json:"id"`
	Type       string          `json:"type"`
	Creator    bool            `json:"creator,omitempty"`
	Default    bool            `json:"default,omitempty"`
	Pattern    bool            `json:"pattern,omitempty"`
	Dark       bool            `json:"dark,omitempty"`
	AccessHash int64           `json:"access_hash,omitempty"`
	Slug       string          `json:"slug,omitempty"`
	Settings   *wpSettingsJSON `json:"settings,omitempty"`
	Document   *wpDocJSON      `json:"document,omitempty"`
}

type wpManifestJSON struct {
	FetchedAt  json.RawMessage `json:"fetched_at,omitempty"`
	Hash       int64           `json:"hash"`
	Count      int             `json:"count"`
	Wallpapers []wpJSON        `json:"wallpapers"`
}

type adminWallPaperItem struct {
	// IDs are 64-bit and exceed JS Number.MAX_SAFE_INTEGER, so emit as string.
	ID         int64           `json:"id,string"`
	Type       string          `json:"type"`
	Default    bool            `json:"default"`
	Dark       bool            `json:"dark"`
	Pattern    bool            `json:"pattern"`
	Slug       string          `json:"slug"`
	AccessHash int64           `json:"access_hash,string"`
	MimeType   string          `json:"mime_type,omitempty"`
	Size       int64           `json:"size,omitempty"`
	Width      int             `json:"width,omitempty"`
	Height     int             `json:"height,omitempty"`
	FileName   string          `json:"file_name,omitempty"`
	Date       int             `json:"date,omitempty"`
	HasPreview bool            `json:"has_preview"`
	Settings   *wpSettingsJSON `json:"settings,omitempty"`
}

var wallPaperSlugPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

func (s *Server) wallPapersDirPath() string {
	dir := strings.TrimSpace(s.cfg.WallpapersDir)
	if dir == "" {
		dir = filepath.Join("data", "wallps")
	}
	return dir
}

func safeJoinUnderWallPapers(baseDir, rel string) (string, error) {
	if strings.TrimSpace(rel) == "" {
		return "", errors.New("empty relative path")
	}
	if filepath.IsAbs(rel) || strings.HasPrefix(rel, "/") || strings.HasPrefix(rel, `\`) {
		return "", fmt.Errorf("absolute path rejected: %q", rel)
	}
	cleaned := filepath.Clean(filepath.FromSlash(rel))
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, ".."+string(os.PathSeparator)) {
		return "", fmt.Errorf("path escapes base dir: %q", rel)
	}
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return "", err
	}
	full := filepath.Join(absBase, cleaned)
	relCheck, err := filepath.Rel(absBase, full)
	if err != nil || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(os.PathSeparator)) {
		return "", fmt.Errorf("path escapes base dir: %q", rel)
	}
	return full, nil
}

func (s *Server) loadWallPaperManifest() (string, []byte, wpManifestJSON, error) {
	dir := s.wallPapersDirPath()
	path := filepath.Join(dir, "wallpapers.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		return path, nil, wpManifestJSON{}, err
	}
	var manifest wpManifestJSON
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return path, nil, wpManifestJSON{}, err
	}
	return path, raw, manifest, nil
}

func writeWallPaperManifestAtomic(path string, manifest *wpManifestJSON) error {
	body, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	body = append(body, '\n')
	tmp := fmt.Sprintf("%s.tmp-%d", path, time.Now().UnixNano())
	if err := os.WriteFile(tmp, body, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func refreshWallPaperManifestMeta(manifest *wpManifestJSON) {
	h := fnv.New64a()
	_, _ = h.Write([]byte("baigram-default-wallpapers:"))
	for _, wp := range manifest.Wallpapers {
		_, _ = fmt.Fprintf(h, "%d:%d:%s:", wp.ID, wp.AccessHash, wp.Slug)
		if wp.Document != nil {
			_, _ = fmt.Fprintf(h, "%d", wp.Document.ID)
		}
	}
	next := int64(h.Sum64())
	if next == 0 || next == manifest.Hash {
		next++
	}
	manifest.Hash = next
	manifest.Count = len(manifest.Wallpapers)
}

func adminWallPaperItemFromJSON(wp wpJSON) adminWallPaperItem {
	item := adminWallPaperItem{
		ID: wp.ID, Type: wp.Type, Default: wp.Default, Dark: wp.Dark, Pattern: wp.Pattern,
		Slug: wp.Slug, AccessHash: wp.AccessHash, Settings: wp.Settings,
	}
	if wp.Document != nil {
		item.MimeType = wp.Document.MimeType
		item.Size = wp.Document.Size
		item.Date = wp.Document.Date
		item.HasPreview = wp.Document.File != "" && strings.HasPrefix(strings.ToLower(wp.Document.MimeType), "image/")
		if !item.HasPreview {
			for _, th := range wp.Document.Thumbs {
				if th.File != "" {
					item.HasPreview = true
					break
				}
			}
		}
		for _, attr := range wp.Document.Attributes {
			switch attr.Kind {
			case "DocumentAttributeImageSize":
				item.Width = attr.W
				item.Height = attr.H
			case "DocumentAttributeFilename":
				item.FileName = attr.FileName
			}
		}
	}
	return item
}

func (s *Server) handleWallpapers(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		s.listDefaultWallPapers(w, r)
	case http.MethodPost:
		s.createDefaultWallPaper(w, r)
	default:
		respondErr(w, http.StatusMethodNotAllowed, "GET/POST only")
	}
}

func (s *Server) handleWallPaperByID(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/admin/api/v1/wallpapers/")
	parts := strings.Split(strings.Trim(rest, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		respondErr(w, http.StatusBadRequest, "壁纸 ID 缺失")
		return
	}
	id, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || id == 0 {
		respondErr(w, http.StatusBadRequest, "壁纸 ID 非法")
		return
	}
	switch {
	case len(parts) == 1 && r.Method == http.MethodDelete:
		s.deleteDefaultWallPaper(w, r, id)
	case len(parts) == 2 && parts[1] == "file" && r.Method == http.MethodGet:
		s.serveDefaultWallPaperFile(w, r, id)
	default:
		respondErr(w, http.StatusNotFound, "not found")
	}
}

func (s *Server) listDefaultWallPapers(w http.ResponseWriter, r *http.Request) {
	s.wallPapersMu.Lock()
	_, _, manifest, err := s.loadWallPaperManifest()
	s.wallPapersMu.Unlock()
	if err != nil {
		respondErr(w, http.StatusInternalServerError, "读取默认壁纸失败")
		return
	}
	items := make([]adminWallPaperItem, 0, len(manifest.Wallpapers))
	for _, wp := range manifest.Wallpapers {
		items = append(items, adminWallPaperItemFromJSON(wp))
	}
	respond(w, M{"items": items, "hash": strconv.FormatInt(manifest.Hash, 10), "count": len(items)})
}

func (s *Server) serveDefaultWallPaperFile(w http.ResponseWriter, r *http.Request, id int64) {
	s.wallPapersMu.Lock()
	_, _, manifest, err := s.loadWallPaperManifest()
	s.wallPapersMu.Unlock()
	if err != nil {
		respondErr(w, http.StatusInternalServerError, "读取默认壁纸失败")
		return
	}
	for _, wp := range manifest.Wallpapers {
		if wp.ID != id || wp.Document == nil {
			continue
		}
		// Only raster image types are ever served: SVG/HTML mime types from a
		// tampered manifest could otherwise execute in the admin origin.
		rel := wp.Document.File
		contentType := strings.ToLower(strings.TrimSpace(wp.Document.MimeType))
		if contentType != "image/jpeg" && contentType != "image/png" {
			rel = ""
			for _, th := range wp.Document.Thumbs {
				if th.File == "" {
					continue
				}
				rel = th.File
				lower := strings.ToLower(th.File)
				switch {
				case strings.HasSuffix(lower, ".png"):
					contentType = "image/png"
				case strings.HasSuffix(lower, ".jpg"), strings.HasSuffix(lower, ".jpeg"):
					contentType = "image/jpeg"
				default:
					rel = ""
				}
				if rel != "" {
					break
				}
			}
		}
		if rel == "" || (contentType != "image/jpeg" && contentType != "image/png") {
			respondErr(w, http.StatusNotFound, "壁纸预览不存在")
			return
		}
		f, info, err := openWallPaperPreviewFile(s.wallPapersDirPath(), rel)
		if err != nil {
			respondErr(w, http.StatusNotFound, "壁纸文件不存在")
			return
		}
		defer f.Close()
		w.Header().Set("Content-Type", contentType)
		w.Header().Set("Content-Length", strconv.FormatInt(info.Size(), 10))
		w.Header().Set("Content-Disposition", "inline")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.WriteHeader(http.StatusOK)
		_, _ = io.Copy(w, f)
		return
	}
	respondErr(w, http.StatusNotFound, "壁纸不存在")
}

// openWallPaperPreviewFile opens rel under baseDir only when every path
// component (including the base directory) is a regular file inside the real
// base directory after symlink resolution.
func openWallPaperPreviewFile(baseDir, rel string) (*os.File, os.FileInfo, error) {
	path, err := safeJoinUnderWallPapers(baseDir, rel)
	if err != nil {
		return nil, nil, err
	}
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return nil, nil, err
	}
	realBase, err := filepath.EvalSymlinks(absBase)
	if err != nil {
		return nil, nil, err
	}
	realPath, err := filepath.EvalSymlinks(path)
	if err != nil {
		return nil, nil, err
	}
	relCheck, err := filepath.Rel(realBase, realPath)
	if err != nil || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(os.PathSeparator)) || filepath.IsAbs(relCheck) {
		return nil, nil, errors.New("symlink escapes base dir")
	}
	info, err := os.Stat(realPath)
	if err != nil {
		return nil, nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, nil, errors.New("not a regular file")
	}
	f, err := os.Open(realPath)
	if err != nil {
		return nil, nil, err
	}
	return f, info, nil
}

func validateWallPaperImage(data []byte) (format string, width, height int, thumb []byte, thumbW, thumbH int, err error) {
	cfg, format, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		return "", 0, 0, nil, 0, 0, errors.New("图片解码失败")
	}
	if format != "jpeg" && format != "png" {
		return "", 0, 0, nil, 0, 0, errors.New("仅支持 JPG/PNG 图片")
	}
	if cfg.Width <= 0 || cfg.Height <= 0 {
		return "", 0, 0, nil, 0, 0, errors.New("图片尺寸非法")
	}
	if int64(cfg.Width)*int64(cfg.Height) > maxWallPaperPixels {
		return "", 0, 0, nil, 0, 0, errors.New("图片尺寸过大")
	}
	img, _, err := image.Decode(bytes.NewReader(data))
	if err != nil {
		return "", 0, 0, nil, 0, 0, errors.New("图片解码失败")
	}
	thumbW, thumbH, thumb, err = makeWallPaperThumbnail(img, wallPaperThumbMaxSide)
	if err != nil {
		return "", 0, 0, nil, 0, 0, err
	}
	return format, cfg.Width, cfg.Height, thumb, thumbW, thumbH, nil
}

func makeWallPaperThumbnail(img image.Image, maxSide int) (int, int, []byte, error) {
	bounds := img.Bounds()
	sw, sh := bounds.Dx(), bounds.Dy()
	if sw <= 0 || sh <= 0 {
		return 0, 0, nil, errors.New("图片尺寸非法")
	}
	scale := math.Min(float64(maxSide)/float64(sw), float64(maxSide)/float64(sh))
	if scale > 1 {
		scale = 1
	}
	dw := int(math.Round(float64(sw) * scale))
	dh := int(math.Round(float64(sh) * scale))
	if dw < 1 {
		dw = 1
	}
	if dh < 1 {
		dh = 1
	}
	dst := image.NewRGBA(image.Rect(0, 0, dw, dh))
	for y := 0; y < dh; y++ {
		sy := bounds.Min.Y + y*sh/dh
		for x := 0; x < dw; x++ {
			sx := bounds.Min.X + x*sw/dw
			dst.Set(x, y, img.At(sx, sy))
		}
	}
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, dst, &jpeg.Options{Quality: 80}); err != nil {
		return 0, 0, nil, errors.New("缩略图生成失败")
	}
	return dw, dh, buf.Bytes(), nil
}

func randomWallPaperUint64() (int64, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0, err
	}
	return int64(binary.LittleEndian.Uint64(b[:])), nil
}

func randomWallPaperPositiveID(used map[int64]bool) (int64, error) {
	for attempt := 0; attempt < 32; attempt++ {
		v, err := randomWallPaperUint64()
		if err != nil {
			return 0, err
		}
		v &= 0x7fffffffffffffff
		if v != 0 && !used[v] {
			used[v] = true
			return v, nil
		}
	}
	return 0, errors.New("生成壁纸 ID 失败")
}

func randomWallPaperAccessHash() (int64, error) {
	for attempt := 0; attempt < 32; attempt++ {
		v, err := randomWallPaperUint64()
		if err != nil {
			return 0, err
		}
		if v != 0 {
			return v, nil
		}
	}
	return 0, errors.New("生成壁纸 access_hash 失败")
}

func randomWallPaperFileReference() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(b[:]), nil
}

func formBoolValue(r *http.Request, key string) bool {
	switch strings.ToLower(strings.TrimSpace(r.FormValue(key))) {
	case "1", "true", "on", "yes":
		return true
	}
	return false
}

func formOptionalIntValue(r *http.Request, key string, min, max int) (*int, error) {
	raw := strings.TrimSpace(r.FormValue(key))
	if raw == "" {
		return nil, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v < min || v > max {
		return nil, fmt.Errorf("%s 非法", key)
	}
	return &v, nil
}

func formOptionalColorValue(r *http.Request, key string) (*int, error) {
	raw := strings.TrimSpace(r.FormValue(key))
	if raw == "" {
		return nil, nil
	}
	lower := strings.ToLower(raw)
	var v int64
	var err error
	switch {
	case strings.HasPrefix(lower, "#"):
		v, err = strconv.ParseInt(strings.TrimPrefix(lower, "#"), 16, 64)
	case strings.HasPrefix(lower, "0x"):
		v, err = strconv.ParseInt(strings.TrimPrefix(lower, "0x"), 16, 64)
	default:
		v, err = strconv.ParseInt(lower, 10, 64)
	}
	if err != nil || v < 0 || v > 0xffffff {
		return nil, fmt.Errorf("%s 颜色值非法", key)
	}
	out := int(v)
	return &out, nil
}

func sanitizeWallPaperFileName(name, fallback string) string {
	name = strings.TrimSpace(filepath.Base(strings.ReplaceAll(name, `\`, "/")))
	var b strings.Builder
	for _, r := range name {
		if r < 0x20 || r == 0x7f {
			continue
		}
		b.WriteRune(r)
	}
	name = strings.TrimSpace(b.String())
	if name == "" || name == "." || name == "/" {
		return fallback
	}
	if runes := []rune(name); len(runes) > 100 {
		name = string(runes[:100])
	}
	return name
}

func (s *Server) createDefaultWallPaper(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseMultipartForm(maxWallPaperUploadBytes); err != nil {
		respondErr(w, http.StatusBadRequest, "请求体非法或图片过大")
		return
	}
	if r.MultipartForm != nil {
		defer r.MultipartForm.RemoveAll()
	}
	file, header, err := r.FormFile("file")
	if err != nil {
		respondErr(w, http.StatusBadRequest, "请选择壁纸图片")
		return
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxWallPaperUploadBytes+1))
	if err != nil {
		respondErr(w, http.StatusBadRequest, "读取图片失败")
		return
	}
	if len(data) == 0 {
		respondErr(w, http.StatusBadRequest, "图片内容为空")
		return
	}
	if len(data) > maxWallPaperUploadBytes {
		respondErr(w, http.StatusBadRequest, "图片过大")
		return
	}
	format, width, height, thumb, thumbW, thumbH, err := validateWallPaperImage(data)
	if err != nil {
		respondErr(w, http.StatusBadRequest, err.Error())
		return
	}
	mimeType := "image/jpeg"
	ext := ".jpg"
	if format == "png" {
		mimeType = "image/png"
		ext = ".png"
	}
	settings := &wpSettingsJSON{Blur: formBoolValue(r, "blur")}
	if settings.BackgroundColor, err = formOptionalColorValue(r, "background_color"); err != nil {
		respondErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if settings.SecondBackgroundColor, err = formOptionalColorValue(r, "second_background_color"); err != nil {
		respondErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if settings.Intensity, err = formOptionalIntValue(r, "intensity", 0, 100); err != nil {
		respondErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if settings.Rotation, err = formOptionalIntValue(r, "rotation", 0, 360); err != nil {
		respondErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if !settings.Blur && settings.BackgroundColor == nil && settings.SecondBackgroundColor == nil &&
		settings.Intensity == nil && settings.Rotation == nil {
		settings = nil
	}
	dark := formBoolValue(r, "dark")
	pattern := formBoolValue(r, "pattern")
	slug := strings.TrimSpace(r.FormValue("slug"))
	if slug != "" && !wallPaperSlugPattern.MatchString(slug) {
		respondErr(w, http.StatusBadRequest, "slug 仅支持字母、数字、下划线和短横线，最长 128 字符")
		return
	}

	s.wallPapersMu.Lock()
	defer s.wallPapersMu.Unlock()
	dir := s.wallPapersDirPath()
	manifestPath, rawManifest, manifest, err := s.loadWallPaperManifest()
	if errors.Is(err, os.ErrNotExist) {
		// First upload may arrive before any wallpaper manifest exists; start
		// from an empty catalog instead of returning a 500.
		manifest = wpManifestJSON{Wallpapers: []wpJSON{}}
		rawManifest = nil
	} else if err != nil {
		respondErr(w, http.StatusInternalServerError, "读取默认壁纸失败")
		return
	}
	used := make(map[int64]bool, len(manifest.Wallpapers)*2)
	for _, wp := range manifest.Wallpapers {
		used[wp.ID] = true
		if wp.Document != nil {
			used[wp.Document.ID] = true
		}
		if slug != "" && wp.Slug == slug {
			respondErr(w, http.StatusConflict, "slug 已存在")
			return
		}
	}
	wpID, err := randomWallPaperPositiveID(used)
	if err != nil {
		respondErr(w, http.StatusInternalServerError, "生成壁纸 ID 失败")
		return
	}
	docID, err := randomWallPaperPositiveID(used)
	if err != nil {
		respondErr(w, http.StatusInternalServerError, "生成壁纸文档 ID 失败")
		return
	}
	wpAccessHash, err := randomWallPaperAccessHash()
	if err != nil {
		respondErr(w, http.StatusInternalServerError, "生成壁纸凭据失败")
		return
	}
	docAccessHash, err := randomWallPaperAccessHash()
	if err != nil {
		respondErr(w, http.StatusInternalServerError, "生成壁纸凭据失败")
		return
	}
	fileRef, err := randomWallPaperFileReference()
	if err != nil {
		respondErr(w, http.StatusInternalServerError, "生成壁纸凭据失败")
		return
	}
	if slug == "" {
		slug = "admin-" + strconv.FormatInt(wpID, 36)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		respondErr(w, http.StatusInternalServerError, "创建壁纸目录失败")
		return
	}
	docRel := "documents/" + strconv.FormatInt(docID, 10) + ext
	thumbRel := "thumbs/m/" + strconv.FormatInt(docID, 10) + ".jpg"
	docPath, err := safeJoinUnderWallPapers(dir, docRel)
	if err != nil {
		respondErr(w, http.StatusInternalServerError, "壁纸路径非法")
		return
	}
	thumbPath, err := safeJoinUnderWallPapers(dir, thumbRel)
	if err != nil {
		respondErr(w, http.StatusInternalServerError, "壁纸路径非法")
		return
	}
	if err := os.MkdirAll(filepath.Dir(docPath), 0o755); err != nil {
		respondErr(w, http.StatusInternalServerError, "创建壁纸目录失败")
		return
	}
	if err := os.MkdirAll(filepath.Dir(thumbPath), 0o755); err != nil {
		respondErr(w, http.StatusInternalServerError, "创建壁纸目录失败")
		return
	}
	if err := os.WriteFile(docPath, data, 0o644); err != nil {
		respondErr(w, http.StatusInternalServerError, "保存壁纸文件失败")
		return
	}
	if err := os.WriteFile(thumbPath, thumb, 0o644); err != nil {
		_ = os.Remove(docPath)
		respondErr(w, http.StatusInternalServerError, "保存壁纸缩略图失败")
		return
	}
	removeFiles := func() {
		_ = os.Remove(docPath)
		_ = os.Remove(thumbPath)
	}
	docSum := sha256.Sum256(data)
	thumbSum := sha256.Sum256(thumb)
	fileName := "wallpaper" + ext
	if header != nil {
		fileName = sanitizeWallPaperFileName(header.Filename, fileName)
	}
	entry := wpJSON{
		ID:         wpID,
		Type:       "wallPaper",
		Default:    true,
		Pattern:    pattern,
		Dark:       dark,
		AccessHash: wpAccessHash,
		Slug:       slug,
		Settings:   settings,
		Document: &wpDocJSON{
			ID:            docID,
			AccessHash:    docAccessHash,
			FileReference: wpJSONBytes{Base64: fileRef},
			Date:          int(time.Now().Unix()),
			MimeType:      mimeType,
			Size:          int64(len(data)),
			DCID:          2,
			File:          docRel,
			SHA256:        hex.EncodeToString(docSum[:]),
			Attributes: []wpAttrJSON{
				{Kind: "DocumentAttributeImageSize", W: width, H: height},
				{Kind: "DocumentAttributeFilename", FileName: fileName},
			},
			Thumbs: []wpThumbJSON{
				{
					Kind:   "PhotoSize",
					Type:   "m",
					W:      thumbW,
					H:      thumbH,
					Size:   len(thumb),
					File:   thumbRel,
					SHA256: hex.EncodeToString(thumbSum[:]),
				},
			},
		},
	}
	manifest.Wallpapers = append(manifest.Wallpapers, entry)
	refreshWallPaperManifestMeta(&manifest)
	if err := writeWallPaperManifestAtomic(manifestPath, &manifest); err != nil {
		removeFiles()
		respondErr(w, http.StatusInternalServerError, "写入默认壁纸配置失败")
		return
	}
	if s.cfg.ReloadWallPapers != nil {
		if err := s.cfg.ReloadWallPapers(); err != nil {
			if rawManifest == nil {
				_ = os.Remove(manifestPath)
			} else {
				_ = os.WriteFile(manifestPath, rawManifest, 0o644)
			}
			removeFiles()
			_ = s.cfg.ReloadWallPapers()
			respondErr(w, http.StatusInternalServerError, "重新加载默认壁纸失败")
			return
		}
	}
	s.recordAdminWallPaperAction(r, "wallpaper_create", fmt.Sprintf("id=%d slug=%s", wpID, slug))
	respond(w, adminWallPaperItemFromJSON(entry))
}

func (s *Server) deleteDefaultWallPaper(w http.ResponseWriter, r *http.Request, id int64) {
	s.wallPapersMu.Lock()
	defer s.wallPapersMu.Unlock()
	manifestPath, rawManifest, manifest, err := s.loadWallPaperManifest()
	if err != nil {
		respondErr(w, http.StatusInternalServerError, "读取默认壁纸失败")
		return
	}
	index := -1
	for i, wp := range manifest.Wallpapers {
		if wp.ID == id {
			index = i
			break
		}
	}
	if index < 0 {
		respondErr(w, http.StatusNotFound, "壁纸不存在")
		return
	}
	if s.data != nil {
		entry := manifest.Wallpapers[index]
		inUse, err := s.data.WallPaperReferencedKind(r.Context(), id, entry.Slug, entry.Type == "wallPaperNoFile")
		if err != nil {
			respondErr(w, http.StatusInternalServerError, "检查壁纸引用失败")
			return
		}
		if inUse {
			respondErr(w, http.StatusConflict, "壁纸仍被用户的壁纸列表、聊天设置或历史消息引用，无法删除")
			return
		}
	}
	removed := manifest.Wallpapers[index]
	manifest.Wallpapers = append(manifest.Wallpapers[:index], manifest.Wallpapers[index+1:]...)
	refreshWallPaperManifestMeta(&manifest)
	if err := writeWallPaperManifestAtomic(manifestPath, &manifest); err != nil {
		respondErr(w, http.StatusInternalServerError, "写入默认壁纸配置失败")
		return
	}
	if s.cfg.ReloadWallPapers != nil {
		if err := s.cfg.ReloadWallPapers(); err != nil {
			_ = os.WriteFile(manifestPath, rawManifest, 0o644)
			_ = s.cfg.ReloadWallPapers()
			respondErr(w, http.StatusInternalServerError, "重新加载默认壁纸失败")
			return
		}
	}
	if removed.Document != nil {
		stillUsed := map[string]bool{}
		for _, wp := range manifest.Wallpapers {
			if wp.Document == nil {
				continue
			}
			stillUsed[wp.Document.File] = true
			for _, th := range wp.Document.Thumbs {
				if th.File != "" {
					stillUsed[th.File] = true
				}
			}
		}
		dir := s.wallPapersDirPath()
		if p, err := safeJoinUnderWallPapers(dir, removed.Document.File); err == nil && !stillUsed[removed.Document.File] {
			_ = os.Remove(p)
		}
		for _, th := range removed.Document.Thumbs {
			if th.File == "" || stillUsed[th.File] {
				continue
			}
			if p, err := safeJoinUnderWallPapers(dir, th.File); err == nil {
				_ = os.Remove(p)
			}
		}
	}
	s.recordAdminWallPaperAction(r, "wallpaper_delete", fmt.Sprintf("id=%d slug=%s", id, removed.Slug))
	respond(w, M{"ok": true, "id": strconv.FormatInt(id, 10)})
}

func (s *Server) recordAdminWallPaperAction(r *http.Request, action, detail string) {
	if s.data == nil {
		return
	}
	acct := currentAccount(r)
	if acct == nil {
		return
	}
	if err := s.data.RecordAdminAction(r.Context(), acct.ID, acct.Username, action, 0, detail); err != nil {
		slog.Warn("admin: audit log", "err", err)
	}
}
