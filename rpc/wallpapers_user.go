package rpc

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"image"
	_ "image/jpeg"
	_ "image/png"
	"strconv"
	"strings"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/media"
)

const (
	wallPaperKindCatalog = "catalog"
	wallPaperKindNoFile  = "nofile"
	wallPaperKindCustom  = "custom"
	wallPaperKindTheme   = "theme"
)

// Flags stored in messages.action_int for messageActionSetChatWallPaper.
const (
	wallPaperActionFlagSame    = int32(1) << 0
	wallPaperActionFlagForBoth = int32(1) << 1
)

type wallPaperRef struct {
	Kind       string
	ID         int64
	AccessHash int64
	Slug       string
}

func (r wallPaperRef) key() string {
	return r.Kind + ":" + strconv.FormatInt(r.ID, 10)
}

// wallPaperRefExact reports same kind+ID (respecting custom access hashes).
func wallPaperRefExact(a, b wallPaperRef) bool {
	if a.Kind != b.Kind || a.ID == 0 || a.ID != b.ID {
		return false
	}
	if a.Kind == wallPaperKindCustom && a.AccessHash != 0 && b.AccessHash != 0 && a.AccessHash != b.AccessHash {
		return false
	}
	return true
}

func wallPaperRefSlug(a, b wallPaperRef) bool {
	return a.Slug != "" && b.Slug != "" && a.Slug == b.Slug
}

func wallPaperRefNoFileCross(a, b wallPaperRef) bool {
	return (a.Kind == wallPaperKindNoFile || b.Kind == wallPaperKindNoFile) && a.ID != 0 && a.ID == b.ID
}

// wallPaperRefsMatch mirrors database.sameSavedWallPaperRef: exact kind+ID,
// shared slug, or a nofile ref matching any kind by ID.
func wallPaperRefsMatch(a, b wallPaperRef) bool {
	return wallPaperRefExact(a, b) || wallPaperRefSlug(a, b) || wallPaperRefNoFileCross(a, b)
}

const (
	maxWallPaperUploadBytesRPC = 32 << 20
	maxWallPaperPixelsRPC      = 16_000_000
)

// validateWallPaperUploadData enforces the same raster/size bounds as the
// admin upload path so uploaded wallpapers are real, bounded JPEG/PNG images.
func validateWallPaperUploadData(data []byte) (string, error) {
	if len(data) == 0 || len(data) > maxWallPaperUploadBytesRPC {
		return "", errors.New("wallpaper upload size invalid")
	}
	cfg, format, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil || (format != "jpeg" && format != "png") {
		return "", errors.New("wallpaper upload is not a JPEG/PNG image")
	}
	if cfg.Width <= 0 || cfg.Height <= 0 || int64(cfg.Width)*int64(cfg.Height) > maxWallPaperPixelsRPC {
		return "", errors.New("wallpaper upload dimensions invalid")
	}
	return format, nil
}

func (e *wallPaperEntry) ref() wallPaperRef {
	kind := wallPaperKindCatalog
	if e.noFile {
		kind = wallPaperKindNoFile
	}
	return wallPaperRef{Kind: kind, ID: e.id, AccessHash: e.accessHash, Slug: e.slug}
}

// wallPaperSettingsJSONFromTL converts TL wallpaper settings to the stored JSON
// form. It always returns a non-nil value so an explicit empty settings object
// overrides catalog defaults.
func wallPaperSettingsJSONFromTL(in tg.WallPaperSettings) *wallPaperSettingsJSON {
	out := &wallPaperSettingsJSON{Blur: in.Blur, Motion: in.Motion}
	if v, ok := in.GetBackgroundColor(); ok {
		out.BackgroundColor = &v
	}
	if v, ok := in.GetSecondBackgroundColor(); ok {
		out.SecondBackgroundColor = &v
	}
	if v, ok := in.GetThirdBackgroundColor(); ok {
		out.ThirdBackgroundColor = &v
	}
	if v, ok := in.GetFourthBackgroundColor(); ok {
		out.FourthBackgroundColor = &v
	}
	if v, ok := in.GetIntensity(); ok {
		out.Intensity = &v
	}
	if v, ok := in.GetRotation(); ok {
		out.Rotation = &v
	}
	if v, ok := in.GetEmoticon(); ok && v != "" {
		out.Emoticon = v
	}
	return out
}

func encodeWallPaperSettings(s *wallPaperSettingsJSON) string {
	if s == nil {
		return ""
	}
	raw, err := json.Marshal(s)
	if err != nil {
		return ""
	}
	return string(raw)
}

func decodeWallPaperSettings(raw string) *wallPaperSettingsJSON {
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "null" {
		return nil
	}
	var s wallPaperSettingsJSON
	if err := json.Unmarshal([]byte(raw), &s); err != nil {
		return nil
	}
	return &s
}

func applyWallPaperSettingsJSON(wp tg.WallPaperClass, s *wallPaperSettingsJSON) {
	if wp == nil || s == nil {
		return
	}
	tl, ok := wallPaperSettingsToTL(s)
	if !ok {
		return
	}
	switch v := wp.(type) {
	case *tg.WallPaper:
		v.SetSettings(tl)
	case *tg.WallPaperNoFile:
		v.SetSettings(tl)
	}
}

func wallPaperSettingsJSONOfTL(wp tg.WallPaperClass) *wallPaperSettingsJSON {
	switch v := wp.(type) {
	case *tg.WallPaper:
		if s, ok := v.GetSettings(); ok {
			return wallPaperSettingsJSONFromTL(s)
		}
	case *tg.WallPaperNoFile:
		if s, ok := v.GetSettings(); ok {
			return wallPaperSettingsJSONFromTL(s)
		}
	}
	return nil
}

func storeReady(st *database.Store) bool {
	return st != nil && st.DB != nil
}

// customWallPaperTL converts a stored uploaded wallpaper to TL.
func (d *Dispatcher) customWallPaperTL(ctx context.Context, st *database.Store, viewerID int64, cw database.CustomWallPaper) (tg.WallPaperClass, bool, error) {
	if !storeReady(st) {
		return nil, false, nil
	}
	doc, err := st.GetDocument(ctx, cw.DocumentID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	out := &tg.WallPaper{
		ID:         cw.ID,
		AccessHash: cw.AccessHash,
		Slug:       cw.Slug,
		Document:   documentTL(doc),
	}
	if viewerID != 0 && cw.CreatorUserID == viewerID {
		out.SetCreator(true)
	}
	if cw.ForChat {
		out.SetPattern(true)
	}
	if s := decodeWallPaperSettings(cw.SettingsJSON); s != nil {
		if tl, ok := wallPaperSettingsToTL(s); ok {
			out.SetSettings(tl)
		}
	}
	return out, true, nil
}

// resolveWallPaperInput resolves a client InputWallPaper against the built-in
// catalog and the caller's-visible uploaded wallpapers.
func (d *Dispatcher) resolveWallPaperInput(ctx context.Context, st *database.Store, viewerID int64, input tg.InputWallPaperClass) (tg.WallPaperClass, wallPaperRef, bool, error) {
	if input == nil {
		return nil, wallPaperRef{}, false, nil
	}
	col := snapshotWallPapers()
	if e := findWallPaper(col, input); e != nil {
		return e.toTL(), e.ref(), true, nil
	}
	if tw, ref, ok := findThemeWallPaper(snapshotThemes(), input); ok {
		return tw.toTL(), ref, true, nil
	}
	if v, ok := input.(*tg.InputWallPaperNoFile); ok && v.ID != 0 {
		// A no-file input carries only an ID (solid color / gradient
		// wallpapers); accept any ID so they can be saved and unsaved. Saved
		// matching below treats nofile refs as matching any kind with that ID.
		return &tg.WallPaperNoFile{ID: v.ID}, wallPaperRef{Kind: wallPaperKindNoFile, ID: v.ID}, true, nil
	}
	if !storeReady(st) {
		return nil, wallPaperRef{}, false, nil
	}
	switch v := input.(type) {
	case *tg.InputWallPaper:
		cw, found, err := st.GetCustomWallPaper(ctx, v.ID, v.AccessHash)
		if err != nil || !found {
			return nil, wallPaperRef{}, false, err
		}
		wp, ok, err := d.customWallPaperTL(ctx, st, viewerID, cw)
		if err != nil || !ok {
			return nil, wallPaperRef{}, false, err
		}
		return wp, wallPaperRef{Kind: wallPaperKindCustom, ID: cw.ID, AccessHash: cw.AccessHash, Slug: cw.Slug}, true, nil
	case *tg.InputWallPaperSlug:
		cw, found, err := st.GetCustomWallPaperBySlug(ctx, strings.TrimSpace(v.Slug))
		if err != nil || !found {
			return nil, wallPaperRef{}, false, err
		}
		wp, ok, err := d.customWallPaperTL(ctx, st, viewerID, cw)
		if err != nil || !ok {
			return nil, wallPaperRef{}, false, err
		}
		return wp, wallPaperRef{Kind: wallPaperKindCustom, ID: cw.ID, AccessHash: cw.AccessHash, Slug: cw.Slug}, true, nil
	}
	return nil, wallPaperRef{}, false, nil
}

// resolveWallPaperRef resolves a stored wallpaper reference to TL.
func (d *Dispatcher) resolveWallPaperRef(ctx context.Context, st *database.Store, viewerID int64, ref wallPaperRef) (tg.WallPaperClass, bool, error) {
	switch ref.Kind {
	case wallPaperKindCustom:
		if !storeReady(st) {
			return nil, false, nil
		}
		var cw database.CustomWallPaper
		var found bool
		var err error
		if ref.AccessHash != 0 {
			cw, found, err = st.GetCustomWallPaper(ctx, ref.ID, ref.AccessHash)
		} else {
			cw, found, err = st.GetCustomWallPaperBySlug(ctx, ref.Slug)
		}
		if err != nil || !found {
			return nil, false, err
		}
		return d.customWallPaperTL(ctx, st, viewerID, cw)
	case wallPaperKindCatalog:
		col := snapshotWallPapers()
		e := col.byID[ref.ID]
		if e == nil || e.noFile {
			return nil, false, nil
		}
		if ref.AccessHash != 0 && e.accessHash != ref.AccessHash {
			return nil, false, nil
		}
		return e.toTL(), true, nil
	case wallPaperKindNoFile:
		col := snapshotWallPapers()
		if e := col.byNoFileID[ref.ID]; e != nil {
			return e.toTL(), true, nil
		}
		return &tg.WallPaperNoFile{ID: ref.ID}, true, nil
	case wallPaperKindTheme:
		if e, ok := findThemeWallPaperByRef(snapshotThemes(), ref); ok {
			return e.toTL(), true, nil
		}
		return nil, false, nil
	}
	return nil, false, nil
}

func (d *Dispatcher) resolveSavedWallPaper(ctx context.Context, st *database.Store, viewerID int64, saved database.SavedWallPaper) (tg.WallPaperClass, bool, error) {
	ref := wallPaperRef{Kind: saved.Kind, ID: saved.WallpaperID, AccessHash: saved.AccessHash, Slug: saved.Slug}
	wp, ok, err := d.resolveWallPaperRef(ctx, st, viewerID, ref)
	if err != nil || !ok {
		return nil, false, err
	}
	applyWallPaperSettingsJSON(wp, decodeWallPaperSettings(saved.SettingsJSON))
	return wp, true, nil
}

func (d *Dispatcher) applySavedWallPaperSettings(ctx context.Context, st *database.Store, viewerID int64, ref wallPaperRef, wp tg.WallPaperClass) error {
	if !storeReady(st) {
		return nil
	}
	saved, found, err := st.SavedWallPaper(ctx, viewerID, ref.Kind, ref.ID)
	if err != nil {
		return err
	}
	if found {
		applyWallPaperSettingsJSON(wp, decodeWallPaperSettings(saved.SettingsJSON))
	}
	return nil
}

func accountWallPapersHash(manifestHash int64, wallpapers []tg.WallPaperClass) int64 {
	h := fnv.New64a()
	_, _ = fmt.Fprintf(h, "M:%d", manifestHash)
	for _, wp := range wallpapers {
		switch v := wp.(type) {
		case *tg.WallPaper:
			_, _ = fmt.Fprintf(h, "W:%d:%d:%s", v.ID, v.AccessHash, v.Slug)
			if s, ok := v.GetSettings(); ok {
				_, _ = h.Write([]byte(s.String()))
			}
		case *tg.WallPaperNoFile:
			_, _ = fmt.Fprintf(h, "N:%d", v.ID)
			if s, ok := v.GetSettings(); ok {
				_, _ = h.Write([]byte(s.String()))
			}
		}
	}
	out := int64(h.Sum64())
	if out == 0 {
		out = 1
	}
	return out
}

// accountWallPapers renders the wallpaper list of a user: the built-in catalog
// merged with the user's saved wallpapers (settings overrides) and uploaded
// custom wallpapers.
func (d *Dispatcher) accountWallPapers(ctx context.Context, st *database.Store, viewerID int64) ([]tg.WallPaperClass, int64, error) {
	col := snapshotWallPapers()
	items := make([]tg.WallPaperClass, 0, len(col.items))
	refs := make([]wallPaperRef, 0, len(col.items))
	for _, e := range col.items {
		items = append(items, e.toTL())
		refs = append(refs, e.ref())
	}
	findIndex := func(ref wallPaperRef) int {
		// Prefer identity matches so a shared slug in the catalog (where
		// lookup uses "first wins") never steals another wallpaper's slot.
		for i := range refs {
			if wallPaperRefExact(refs[i], ref) {
				return i
			}
		}
		for i := range refs {
			if wallPaperRefSlug(refs[i], ref) {
				return i
			}
		}
		for i := range refs {
			if wallPaperRefNoFileCross(refs[i], ref) {
				return i
			}
		}
		return -1
	}
	personalized := false
	if storeReady(st) {
		saved, err := st.ListSavedWallPapers(ctx, viewerID)
		if err != nil {
			return nil, 0, err
		}
		for _, item := range saved {
			wp, ok, err := d.resolveSavedWallPaper(ctx, st, viewerID, item)
			if err != nil {
				return nil, 0, err
			}
			if !ok {
				continue
			}
			personalized = true
			ref := wallPaperRef{Kind: item.Kind, ID: item.WallpaperID, AccessHash: item.AccessHash, Slug: item.Slug}
			if idx := findIndex(ref); idx >= 0 {
				items[idx] = wp
				refs[idx] = ref
			} else {
				items = append(items, wp)
				refs = append(refs, ref)
			}
		}
		custom, err := st.ListCustomWallPapersByCreator(ctx, viewerID)
		if err != nil {
			return nil, 0, err
		}
		for _, cw := range custom {
			wp, ok, err := d.customWallPaperTL(ctx, st, viewerID, cw)
			if err != nil {
				return nil, 0, err
			}
			if !ok {
				continue
			}
			personalized = true
			ref := wallPaperRef{Kind: wallPaperKindCustom, ID: cw.ID, AccessHash: cw.AccessHash, Slug: cw.Slug}
			if findIndex(ref) >= 0 {
				// Already present through the saved list (with its settings
				// override); keep that version instead of overwriting it.
				continue
			}
			items = append(items, wp)
			refs = append(refs, ref)
		}
	}
	hash := col.hash
	if personalized {
		hash = accountWallPapersHash(col.hash, items)
	}
	return items, hash, nil
}

// chatWallPaperRecord is the stored description of a wallpaper chosen for a
// private chat or referenced by a messageActionSetChatWallPaper service message.
type chatWallPaperRecord struct {
	Kind       string                 `json:"kind"`
	ID         int64                  `json:"id"`
	AccessHash int64                  `json:"access_hash,omitempty"`
	Slug       string                 `json:"slug,omitempty"`
	Settings   *wallPaperSettingsJSON `json:"settings,omitempty"`
}

func (r chatWallPaperRecord) ref() wallPaperRef {
	return wallPaperRef{Kind: r.Kind, ID: r.ID, AccessHash: r.AccessHash, Slug: r.Slug}
}

func parseChatWallPaperRecord(raw string) (chatWallPaperRecord, bool) {
	var rec chatWallPaperRecord
	if err := json.Unmarshal([]byte(raw), &rec); err != nil {
		return chatWallPaperRecord{}, false
	}
	if rec.Kind == "" || rec.ID == 0 {
		return chatWallPaperRecord{}, false
	}
	return rec, true
}

func marshalChatWallPaperRecord(rec chatWallPaperRecord) (string, error) {
	raw, err := json.Marshal(rec)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

// chatWallPaperTLFromRecord resolves a stored record into TL, applying its
// settings override.
func (d *Dispatcher) chatWallPaperTLFromRecord(ctx context.Context, st *database.Store, viewerID int64, rec chatWallPaperRecord) (tg.WallPaperClass, bool, error) {
	wp, ok, err := d.resolveWallPaperRef(ctx, st, viewerID, rec.ref())
	if err != nil || !ok {
		return nil, false, err
	}
	if rec.Settings != nil {
		applyWallPaperSettingsJSON(wp, rec.Settings)
	}
	return wp, true, nil
}

func (d *Dispatcher) chatWallPaperTLFromJSON(ctx context.Context, st *database.Store, viewerID int64, raw string) (tg.WallPaperClass, bool) {
	rec, ok := parseChatWallPaperRecord(raw)
	if !ok {
		return nil, false
	}
	wp, ok, err := d.chatWallPaperTLFromRecord(ctx, st, viewerID, rec)
	if err != nil || !ok {
		return nil, false
	}
	return wp, true
}

func wallPaperDBError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, database.ErrWallPaperInvalid) {
		return authErr(400, "WALLPAPER_INVALID")
	}
	if errors.Is(err, database.ErrWallPaperBusy) {
		return authErr(500, "INTERNAL")
	}
	return err
}

func wallPaperErrorFromTLErr(err error) error {
	if err == nil {
		return nil
	}
	var rpcErr *tgerr.Error
	if errors.As(err, &rpcErr) && rpcErr.Code == 400 {
		return authErr(400, "WALLPAPER_FILE_INVALID")
	}
	return err
}

func randomWallPaperInt64() (int64, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0, err
	}
	v := int64(binary.LittleEndian.Uint64(b[:]) & 0x7fffffffffffffff)
	if v == 0 {
		v = 1
	}
	return v, nil
}

func registerWallPaperUserHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymAccountSaveWallPaper, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		req, ok := m.Obj().(*tg.AccountSaveWallPaperRequest)
		if !ok || req == nil {
			return nil, authErr(400, "WALLPAPER_INVALID")
		}
		_, ref, ok, err := d.resolveWallPaperInput(ctx, st, viewerID, req.Wallpaper)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, authErr(400, "WALLPAPER_INVALID")
		}
		if !storeReady(st) {
			return nil, authErr(500, "AUTH_STORE_UNAVAILABLE")
		}
		if req.Unsave {
			if err := st.UnsaveWallPaper(ctx, viewerID, ref.Kind, ref.ID); err != nil {
				return nil, err
			}
			return &tg.BoolTrue{}, nil
		}
		item := database.SavedWallPaper{
			Kind:         ref.Kind,
			WallpaperID:  ref.ID,
			AccessHash:   ref.AccessHash,
			Slug:         ref.Slug,
			SettingsJSON: encodeWallPaperSettings(wallPaperSettingsJSONFromTL(req.Settings)),
		}
		if err := st.SaveWallPaper(ctx, viewerID, item); err != nil {
			return nil, wallPaperDBError(err)
		}
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register saveWallPaper", "err", err)
	}

	if err := d.table.Add(layerx.SymAccountInstallWallPaper, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		req, ok := m.Obj().(*tg.AccountInstallWallPaperRequest)
		if !ok || req == nil {
			return nil, authErr(400, "WALLPAPER_INVALID")
		}
		_, ref, ok, err := d.resolveWallPaperInput(ctx, st, viewerID, req.Wallpaper)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, authErr(400, "WALLPAPER_INVALID")
		}
		if !storeReady(st) {
			return nil, authErr(500, "AUTH_STORE_UNAVAILABLE")
		}
		item := database.SavedWallPaper{
			Kind:         ref.Kind,
			WallpaperID:  ref.ID,
			AccessHash:   ref.AccessHash,
			Slug:         ref.Slug,
			SettingsJSON: encodeWallPaperSettings(wallPaperSettingsJSONFromTL(req.Settings)),
		}
		if err := st.InstallWallPaper(ctx, viewerID, item); err != nil {
			return nil, wallPaperDBError(err)
		}
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register installWallPaper", "err", err)
	}

	if err := d.table.Add(layerx.SymAccountResetWallPapers, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		if !storeReady(st) {
			return nil, authErr(500, "AUTH_STORE_UNAVAILABLE")
		}
		if err := st.ResetWallPapers(ctx, viewerID); err != nil {
			return nil, wallPaperDBError(err)
		}
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register resetWallPapers", "err", err)
	}

	if err := d.table.Add(layerx.SymAccountUploadWallPaper, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		if !storeReady(st) {
			return nil, authErr(500, "AUTH_STORE_UNAVAILABLE")
		}
		req, ok := m.Obj().(*tg.AccountUploadWallPaperRequest)
		if !ok || req == nil {
			return nil, authErr(400, "WALLPAPER_INVALID")
		}
		mimeType := strings.ToLower(strings.TrimSpace(req.MimeType))
		if mimeType != "image/jpeg" && mimeType != "image/png" {
			return nil, authErr(400, "WALLPAPER_MIME_INVALID")
		}
		fileID, parts, _, ok := avatarInputFileRef(req.File)
		if !ok || fileID == 0 || parts <= 0 || parts > maxFileParts {
			return nil, authErr(400, "WALLPAPER_FILE_INVALID")
		}
		owned, err := st.ListCustomWallPapersByCreator(ctx, viewerID)
		if err != nil {
			return nil, err
		}
		if len(owned) >= database.MaxCustomWallPapersPerCreator {
			return nil, authErr(400, "WALLPAPER_INVALID")
		}
		fileName := "wallpaper.jpg"
		if mimeType == "image/png" {
			fileName = "wallpaper.png"
		}
		if f, ok := req.File.(*tg.InputFile); ok && strings.TrimSpace(f.Name) != "" {
			fileName = f.Name
		} else if f, ok := req.File.(*tg.InputFileBig); ok && strings.TrimSpace(f.Name) != "" {
			fileName = f.Name
		}
		fileName = sanitizeUploadFileName(fileName, "wallpaper"+func() string {
			if mimeType == "image/png" {
				return ".png"
			}
			return ".jpg"
		}())
		ms, err := d.mediaStore()
		if err != nil {
			return nil, err
		}
		if data, readErr := readUploadBytes(ctx, ms, viewerID, fileID, parts, maxWallPaperUploadBytesRPC); readErr == nil {
			format, err := validateWallPaperUploadData(data)
			if err != nil {
				return nil, authErr(400, "WALLPAPER_FILE_INVALID")
			}
			if (format == "png" && mimeType != "image/png") || (format == "jpeg" && mimeType != "image/jpeg") {
				return nil, authErr(400, "WALLPAPER_MIME_INVALID")
			}
		} else if errors.Is(readErr, media.ErrParts) {
			// Parts may already be consumed by an earlier successful upload; let
			// createDocumentFromUpload replay that receipt or report the error.
		} else if errors.Is(readErr, media.ErrTooLarge) {
			return nil, authErr(400, "WALLPAPER_FILE_INVALID")
		} else {
			return nil, readErr
		}
		doc, err := d.createDocumentFromUpload(ctx, st, viewerID, fileID, parts, documentSpec{
			MimeType:   mimeType,
			Attributes: []database.DocumentAttribute{{Kind: database.DocAttrFilename, FileName: fileName}},
			MaxBytes:   maxWallPaperUploadBytesRPC,
		})
		if err != nil {
			return nil, wallPaperErrorFromTLErr(err)
		}
		var cw database.CustomWallPaper
		created := false
		for attempt := 0; attempt < 8; attempt++ {
			id, err := randomWallPaperInt64()
			if err != nil {
				return nil, err
			}
			accessHash, err := randomWallPaperInt64()
			if err != nil {
				return nil, err
			}
			cw = database.CustomWallPaper{
				ID:            id,
				CreatorUserID: viewerID,
				AccessHash:    accessHash,
				Slug:          "baigram" + strconv.FormatInt(id, 10),
				DocumentID:    doc.ID,
				ForChat:       req.ForChat,
				SettingsJSON:  encodeWallPaperSettings(wallPaperSettingsJSONFromTL(req.Settings)),
				CreatedAt:     int(time.Now().Unix()),
			}
			err = st.CreateCustomWallPaper(ctx, cw)
			if err == nil {
				created = true
				break
			}
			if errors.Is(err, database.ErrWallPaperDuplicate) {
				continue
			}
			if errors.Is(err, database.ErrWallPaperInvalid) {
				return nil, authErr(400, "WALLPAPER_INVALID")
			}
			if errors.Is(err, database.ErrWallPaperBusy) {
				return nil, authErr(500, "INTERNAL")
			}
			return nil, err
		}
		if !created {
			return nil, authErr(400, "WALLPAPER_INVALID")
		}
		wp, ok, err := d.customWallPaperTL(ctx, st, viewerID, cw)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, authErr(500, "INTERNAL")
		}
		return wp, nil
	}); err != nil {
		d.log.Warn("rpc: register uploadWallPaper", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesSetChatWallPaper, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		if !storeReady(st) {
			return nil, authErr(500, "AUTH_STORE_UNAVAILABLE")
		}
		req, ok := m.Obj().(*tg.MessagesSetChatWallPaperRequest)
		if !ok || req == nil {
			return nil, authErr(400, "WALLPAPER_INVALID")
		}
		// Authorization is the resolved peer identity (existing user and
		// matching access hash, self included); new chats without message
		// history may still have a wallpaper set.
		peer, err := resolveUserPeer(ctx, st, req.Peer, viewerID)
		if err != nil {
			return nil, err
		}
		now := int(time.Now().Unix())
		if req.Revert {
			if err := st.RevertChatWallPaper(ctx, viewerID, peer.ID); err != nil {
				return nil, err
			}
			return d.emptyDialogUpdates(ctx, st, viewerID, peer.ID), nil
		}
		if req.ForBoth {
			me, err := st.GetUserByID(ctx, viewerID)
			if err != nil {
				return nil, err
			}
			if !me.Premium {
				return nil, authErr(400, tg.ErrPremiumAccountRequired)
			}
		}

		var rec chatWallPaperRecord
		var ref wallPaperRef
		applying := false
		if req.ID != 0 {
			svcMsg, err := st.GetMessageInConv(ctx, viewerID, peer.ID, int64(req.ID))
			if errors.Is(err, sql.ErrNoRows) {
				return nil, authErr(400, "WALLPAPER_NOT_FOUND")
			}
			if err != nil {
				return nil, err
			}
			if svcMsg.ServiceAction != int(layerx.SymMessageActionSetChatWallPaper) {
				return nil, authErr(400, "WALLPAPER_NOT_FOUND")
			}
			parsed, ok := parseChatWallPaperRecord(svcMsg.Text)
			if !ok {
				return nil, authErr(400, "WALLPAPER_INVALID")
			}
			if settings, has := req.GetSettings(); has {
				parsed.Settings = wallPaperSettingsJSONFromTL(settings)
			}
			if _, ok, err := d.chatWallPaperTLFromRecord(ctx, st, viewerID, parsed); err != nil {
				return nil, err
			} else if !ok {
				return nil, authErr(400, "WALLPAPER_INVALID")
			}
			rec = parsed
			ref = parsed.ref()
			applying = true
		} else {
			input, hasWallpaper := req.GetWallpaper()
			if !hasWallpaper {
				return nil, authErr(400, "WALLPAPER_INVALID")
			}
			wp, resolvedRef, ok, err := d.resolveWallPaperInput(ctx, st, viewerID, input)
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, authErr(400, "WALLPAPER_INVALID")
			}
			if settings, has := req.GetSettings(); has {
				applyWallPaperSettingsJSON(wp, wallPaperSettingsJSONFromTL(settings))
			}
			rec = chatWallPaperRecord{
				Kind:       resolvedRef.Kind,
				ID:         resolvedRef.ID,
				AccessHash: resolvedRef.AccessHash,
				Slug:       resolvedRef.Slug,
				Settings:   wallPaperSettingsJSONOfTL(wp),
			}
			ref = resolvedRef
		}
		recJSON, err := marshalChatWallPaperRecord(rec)
		if err != nil {
			return nil, err
		}
		if err := st.SetChatWallPaper(ctx, viewerID, peer.ID, recJSON); err != nil {
			return nil, err
		}
		// Setting a chat wallpaper adds it to the caller's wallpaper list.
		if ref.ID != 0 {
			item := database.SavedWallPaper{
				Kind:         ref.Kind,
				WallpaperID:  ref.ID,
				AccessHash:   ref.AccessHash,
				Slug:         ref.Slug,
				SettingsJSON: encodeWallPaperSettings(rec.Settings),
			}
			if err := st.SaveWallPaper(ctx, viewerID, item); err != nil && !errors.Is(err, database.ErrWallPaperInvalid) {
				if errors.Is(err, database.ErrWallPaperBusy) {
					return nil, authErr(500, "INTERNAL")
				}
				return nil, err
			}
		}
		var peerWP tg.WallPaperClass
		forBothPeer := req.ForBoth && peer.ID != viewerID
		if forBothPeer {
			if err := st.SetChatWallPaperForced(ctx, peer.ID, viewerID, recJSON); err != nil {
				return nil, err
			}
			if wp, ok, err := d.chatWallPaperTLFromRecord(ctx, st, peer.ID, rec); err != nil {
				return nil, err
			} else if ok {
				peerWP = wp
			}
		}
		actionFlags := int32(0)
		if applying {
			actionFlags |= wallPaperActionFlagSame
		}
		if req.ForBoth {
			actionFlags |= wallPaperActionFlagForBoth
		}
		msg, fromPts, toPts, err := st.AddServiceMessageEx(ctx, database.ServiceMessageRequest{
			FromID:    viewerID,
			ToID:      peer.ID,
			Text:      recJSON,
			Action:    int(layerx.SymMessageActionSetChatWallPaper),
			ActionInt: actionFlags,
			Date:      now,
		})
		if err != nil {
			return nil, err
		}
		d.history.invalidate(viewerID, peer.ID)
		d.history.invalidate(peer.ID, viewerID)
		d.dialogs.invalidate(viewerID)
		d.dialogs.invalidate(peer.ID)
		d.pushMessageTo(ctx, st, msg, viewerID, fromPts)
		if peer.ID != viewerID {
			d.pushMessageTo(ctx, st, msg, peer.ID, toPts)
		}
		updates := []tg.UpdateClass{
			&tg.UpdateNewMessage{Message: d.messageTL(ctx, st, msg, viewerID), Pts: fromPts, PtsCount: 1},
		}
		if forBothPeer {
			// Sender-side state and the sender's other devices must learn that
			// this chat's wallpaper is now shared, mirroring the peer update.
			senderUpdate := &tg.UpdatePeerWallpaper{Peer: &tg.PeerUser{UserID: peer.ID}}
			if wp, ok, err := d.chatWallPaperTLFromRecord(ctx, st, viewerID, rec); err == nil && ok {
				senderUpdate.SetWallpaper(wp)
			}
			updates = append(updates, senderUpdate)
			d.asyncPush(viewerID, func() {
				d.pushToUser(viewerID, &tg.Updates{
					Updates: []tg.UpdateClass{senderUpdate},
					Users:   d.dialogUsers(ctx, st, viewerID, peer.ID),
					Chats:   []tg.ChatClass{},
					Date:    now,
					Seq:     0,
				})
			})
		}
		if peerWP != nil {
			peerUpdate := &tg.UpdatePeerWallpaper{Peer: &tg.PeerUser{UserID: viewerID}}
			peerUpdate.SetWallpaper(peerWP)
			peerUpdate.SetWallpaperOverridden(true)
			d.asyncPush(peer.ID, func() {
				d.pushToUser(peer.ID, &tg.Updates{
					Updates: []tg.UpdateClass{peerUpdate},
					Users:   d.dialogUsers(ctx, st, peer.ID, viewerID),
					Chats:   []tg.ChatClass{},
					Date:    now,
					Seq:     0,
				})
			})
		}
		return &tg.Updates{
			Updates: updates,
			Users:   d.dialogUsers(ctx, st, viewerID, peer.ID),
			Chats:   []tg.ChatClass{},
			Date:    now,
			Seq:     0,
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register setChatWallPaper", "err", err)
	}
}

// resolveStoredChatWallPaper resolves a user's chat wallpaper with a peer for
// UserFull. It returns ok=false when no wallpaper is stored.
func (d *Dispatcher) resolveStoredChatWallPaper(ctx context.Context, st *database.Store, ownerID, peerID int64) (tg.WallPaperClass, bool, bool, error) {
	if !storeReady(st) {
		return nil, false, false, nil
	}
	stored, found, err := st.GetChatWallPaper(ctx, ownerID, peerID)
	if err != nil || !found || stored.WallpaperJSON == "" {
		return nil, false, false, err
	}
	wp, ok := d.chatWallPaperTLFromJSON(ctx, st, ownerID, stored.WallpaperJSON)
	if !ok {
		return nil, false, stored.Overridden, nil
	}
	return wp, true, stored.Overridden, nil
}
