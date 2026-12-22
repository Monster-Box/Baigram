package rpc

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/Monster-Box/Baigram/database"
)

type themeSettingsJSON struct {
	MessageColorsAnimated bool           `json:"message_colors_animated,omitempty"`
	BaseTheme             string         `json:"base_theme,omitempty"`
	AccentColor           int            `json:"accent_color,omitempty"`
	OutboxAccentColor     *int           `json:"outbox_accent_color,omitempty"`
	MessageColors         []int          `json:"message_colors,omitempty"`
	Wallpaper             *wallPaperJSON `json:"wallpaper,omitempty"`
}

type themeJSON struct {
	ID            int64               `json:"id"`
	AccessHash    int64               `json:"access_hash,omitempty"`
	Slug          string              `json:"slug,omitempty"`
	Title         string              `json:"title,omitempty"`
	Creator       bool                `json:"creator,omitempty"`
	Default       bool                `json:"default,omitempty"`
	ForChat       bool                `json:"for_chat,omitempty"`
	Emoticon      string              `json:"emoticon,omitempty"`
	InstallsCount *int                `json:"installs_count,omitempty"`
	Document      *wallPaperDocJSON   `json:"document,omitempty"`
	Settings      []themeSettingsJSON `json:"settings,omitempty"`
}

type themeManifestJSON struct {
	FetchedAt      time.Time   `json:"fetched_at,omitempty"`
	Format         string      `json:"format,omitempty"`
	ThemesHash     int64       `json:"themes_hash"`
	ChatThemesHash int64       `json:"chat_themes_hash"`
	Themes         []themeJSON `json:"themes"`
	ChatThemes     []themeJSON `json:"chat_themes,omitempty"`
}

type themeEntry struct {
	id            int64
	accessHash    int64
	slug          string
	title         string
	creator       bool
	defaultTheme  bool
	forChat       bool
	emoticon      string
	installsCount int
	hasInstalls   bool
	doc           *wallPaperDoc
	settings      []themeSettingsJSON
}

func baseThemeToTL(name string) tg.BaseThemeClass {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "day":
		return &tg.BaseThemeDay{}
	case "night":
		return &tg.BaseThemeNight{}
	case "tinted":
		return &tg.BaseThemeTinted{}
	case "arctic":
		return &tg.BaseThemeArctic{}
	default:
		return &tg.BaseThemeClassic{}
	}
}

func baseThemeName(b tg.BaseThemeClass) string {
	switch b.(type) {
	case *tg.BaseThemeDay:
		return "day"
	case *tg.BaseThemeNight:
		return "night"
	case *tg.BaseThemeTinted:
		return "tinted"
	case *tg.BaseThemeArctic:
		return "arctic"
	case *tg.BaseThemeClassic:
		return "classic"
	}
	return ""
}

type themeWallPaper struct {
	raw wallPaperJSON
	doc *wallPaperDoc
}

func (w *themeWallPaper) toTL() tg.WallPaperClass {
	if w == nil {
		return nil
	}
	raw := w.raw
	if raw.Type == "wallPaperNoFile" {
		wp := &tg.WallPaperNoFile{ID: raw.ID, Default: raw.Default, Dark: raw.Dark}
		if s, ok := wallPaperSettingsToTL(raw.Settings); ok {
			wp.SetSettings(s)
		}
		return wp
	}
	wp := &tg.WallPaper{
		ID:         raw.ID,
		Creator:    raw.Creator,
		Default:    raw.Default,
		Pattern:    raw.Pattern,
		Dark:       raw.Dark,
		AccessHash: raw.AccessHash,
		Slug:       raw.Slug,
	}
	if w.doc != nil {
		wp.Document = w.doc.toTL()
	}
	if s, ok := wallPaperSettingsToTL(raw.Settings); ok {
		wp.SetSettings(s)
	}
	return wp
}

type themeCollection struct {
	format                string
	themes                []*themeEntry
	chatThemes            []*themeEntry
	byID                  map[int64]*themeEntry
	bySlug                map[string]*themeEntry
	chatByEmoji           map[string]*themeEntry
	docs                  map[int64]*wallPaperDoc
	themeWallPapers       map[int64]*themeWallPaper
	themeWallPapersBySlug map[string]*themeWallPaper
	themeSlugWallPaper    map[string]*themeWallPaper
}

var (
	themesMu sync.RWMutex
	themes   = newThemeCollection()
)

func newThemeCollection() *themeCollection {
	return &themeCollection{
		byID:                  make(map[int64]*themeEntry),
		bySlug:                make(map[string]*themeEntry),
		chatByEmoji:           make(map[string]*themeEntry),
		docs:                  make(map[int64]*wallPaperDoc),
		themeWallPapers:       make(map[int64]*themeWallPaper),
		themeWallPapersBySlug: make(map[string]*themeWallPaper),
		themeSlugWallPaper:    make(map[string]*themeWallPaper),
	}
}

func (e *themeEntry) wallpaperToTL(col *themeCollection, w *wallPaperJSON) tg.WallPaperClass {
	if w == nil || w.ID == 0 {
		return nil
	}
	if w.Type == "wallPaperNoFile" {
		wp := &tg.WallPaperNoFile{ID: w.ID, Default: w.Default, Dark: w.Dark}
		if s, ok := wallPaperSettingsToTL(w.Settings); ok {
			wp.SetSettings(s)
		}
		return wp
	}
	wp := &tg.WallPaper{
		ID:         w.ID,
		Creator:    w.Creator,
		Default:    w.Default,
		Pattern:    w.Pattern,
		Dark:       w.Dark,
		AccessHash: w.AccessHash,
		Slug:       w.Slug,
	}
	if w.Document != nil {
		if doc := col.docs[w.Document.ID]; doc != nil {
			wp.Document = doc.toTL()
		}
	}
	if s, ok := wallPaperSettingsToTL(w.Settings); ok {
		wp.SetSettings(s)
	}
	return wp
}

func (e *themeEntry) toTL(col *themeCollection) *tg.Theme {
	t := &tg.Theme{
		ID:         e.id,
		AccessHash: e.accessHash,
		Slug:       e.slug,
		Title:      e.title,
		Creator:    e.creator,
		Default:    e.defaultTheme,
		ForChat:    e.forChat,
	}
	if e.doc != nil {
		t.SetDocument(e.doc.toTL())
	}
	if e.emoticon != "" {
		t.SetEmoticon(e.emoticon)
	}
	if e.hasInstalls {
		t.SetInstallsCount(e.installsCount)
	}
	if len(e.settings) > 0 {
		settings := make([]tg.ThemeSettings, 0, len(e.settings))
		for _, s := range e.settings {
			ts := tg.ThemeSettings{
				BaseTheme:   baseThemeToTL(s.BaseTheme),
				AccentColor: s.AccentColor,
			}
			if s.MessageColorsAnimated {
				ts.SetMessageColorsAnimated(true)
			}
			if s.OutboxAccentColor != nil {
				ts.SetOutboxAccentColor(*s.OutboxAccentColor)
			}
			if len(s.MessageColors) > 0 {
				ts.SetMessageColors(append([]int(nil), s.MessageColors...))
			}
			if s.Wallpaper != nil {
				if wp := e.wallpaperToTL(col, s.Wallpaper); wp != nil {
					ts.SetWallpaper(wp)
				}
			}
			settings = append(settings, ts)
		}
		t.SetSettings(settings)
	}
	t.SetFlags()
	return t
}

// expandThemeSettings mirrors the official clients' chat-theme contract: each
// bundled theme only ships light/dark (classic/tinted) settings, while Android's
// picker drops themes with fewer than four base-theme settings. Expand them to
// the five bases in the client's stable order, reusing light settings for
// classic/day/arctic and dark settings for night/tinted.
func expandThemeSettings(in []themeSettingsJSON) []themeSettingsJSON {
	if len(in) == 0 {
		return nil
	}
	var light, dark *themeSettingsJSON
	for i := range in {
		s := &in[i]
		base := strings.ToLower(strings.TrimSpace(s.BaseTheme))
		if base == "tinted" || base == "night" {
			if dark == nil {
				dark = s
			}
		} else if light == nil {
			light = s
		}
	}
	if light == nil {
		light = dark
	}
	if dark == nil {
		dark = light
	}
	if light == nil {
		return nil
	}
	bases := []struct {
		name string
		dark bool
	}{
		{"classic", false},
		{"day", false},
		{"night", true},
		{"tinted", true},
		{"arctic", false},
	}
	out := make([]themeSettingsJSON, 0, len(bases))
	for _, b := range bases {
		src := *light
		if b.dark {
			src = *dark
		}
		src.BaseTheme = b.name
		if src.MessageColors != nil {
			src.MessageColors = append([]int(nil), src.MessageColors...)
		}
		if src.OutboxAccentColor != nil {
			v := *src.OutboxAccentColor
			src.OutboxAccentColor = &v
		}
		out = append(out, src)
	}
	return out
}

// themeForHash clones a theme with rotating file references stripped so the
// content hash stays stable across MEDIA_REF_SECRET rotations.
func themeForHash(theme tg.Theme) *tg.Theme {
	cp := theme
	if doc, ok := cp.Document.(*tg.Document); ok && doc != nil {
		d := *doc
		d.FileReference = nil
		cp.Document = &d
	}
	if settings, ok := cp.GetSettings(); ok {
		stripped := make([]tg.ThemeSettings, len(settings))
		for i := range settings {
			stripped[i] = settings[i]
			if wpClass, ok := stripped[i].GetWallpaper(); ok {
				if wp, ok := wpClass.(*tg.WallPaper); ok && wp != nil {
					wc := *wp
					if doc, ok := wc.Document.(*tg.Document); ok && doc != nil {
						d := *doc
						d.FileReference = nil
						wc.Document = &d
					}
					stripped[i].SetWallpaper(&wc)
				}
			}
		}
		cp.SetSettings(stripped)
	}
	return &cp
}

func themeListHash(list []tg.Theme) int64 {
	h := fnv.New64a()
	for i := range list {
		var buf bin.Buffer
		if err := themeForHash(list[i]).Encode(&buf); err != nil {
			continue
		}
		_, _ = h.Write(buf.Buf)
	}
	out := int64(h.Sum64())
	if out == 0 {
		out = 1
	}
	return out
}

// LoadThemes reads the built-in theme catalog from dir.
func LoadThemes(dir string) error {
	raw, err := os.ReadFile(filepath.Join(dir, "themes.json"))
	if err != nil {
		return fmt.Errorf("read themes manifest: %w", err)
	}
	var manifest themeManifestJSON
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return fmt.Errorf("parse themes manifest: %w", err)
	}
	next := newThemeCollection()
	next.format = manifest.Format

	addTheme := func(t themeJSON) (*themeEntry, error) {
		if t.ID == 0 {
			return nil, fmt.Errorf("theme missing id")
		}
		var doc *wallPaperDoc
		if t.Document != nil && t.Document.ID != 0 {
			d, err := loadWallPaperDocJSON(dir, t.Document, next.docs)
			if err != nil {
				return nil, fmt.Errorf("theme %d document: %w", t.ID, err)
			}
			doc = d
		}
		uniqueWallPapers := make(map[int64]bool)
		aliasOK := len(t.Settings) > 0
		var aliasRaw *wallPaperJSON
		for i := range t.Settings {
			wp := t.Settings[i].Wallpaper
			if wp == nil || wp.ID == 0 || strings.TrimSpace(wp.Slug) == "" {
				aliasOK = false
				if wp == nil || wp.ID == 0 {
					continue
				}
			} else if aliasRaw == nil {
				cp := *wp
				aliasRaw = &cp
			} else if aliasRaw.ID != wp.ID || aliasRaw.AccessHash != wp.AccessHash || aliasRaw.Slug != wp.Slug {
				aliasOK = false
			}
			var wpDoc *wallPaperDoc
			if wp.Document != nil && wp.Document.ID != 0 {
				d, err := loadWallPaperDocJSON(dir, wp.Document, next.docs)
				if err != nil {
					return nil, fmt.Errorf("theme %d settings[%d] wallpaper document: %w", t.ID, i, err)
				}
				wpDoc = d
			} else if wp.Type == "wallPaper" {
				return nil, fmt.Errorf("theme %d settings[%d] wallpaper %d missing document", t.ID, i, wp.ID)
			}
			uniqueWallPapers[wp.ID] = true
			if _, exists := next.themeWallPapers[wp.ID]; !exists {
				entry := &themeWallPaper{raw: *wp, doc: wpDoc}
				next.themeWallPapers[wp.ID] = entry
				if slug := strings.TrimSpace(wp.Slug); slug != "" {
					if _, ok := next.themeWallPapersBySlug[slug]; !ok {
						next.themeWallPapersBySlug[slug] = entry
					}
				}
			}
		}
		e := &themeEntry{
			id:           t.ID,
			accessHash:   t.AccessHash,
			slug:         t.Slug,
			title:        t.Title,
			creator:      t.Creator,
			defaultTheme: t.Default,
			forChat:      t.ForChat,
			emoticon:     t.Emoticon,
			doc:          doc,
			settings:     expandThemeSettings(t.Settings),
		}
		if t.InstallsCount != nil {
			e.installsCount = *t.InstallsCount
			e.hasInstalls = true
		}
		if _, exists := next.byID[e.id]; !exists {
			next.byID[e.id] = e
		}
		if e.slug != "" {
			if _, exists := next.bySlug[e.slug]; !exists {
				next.bySlug[e.slug] = e
			}
		}
		if e.slug != "" && aliasOK && aliasRaw != nil && len(uniqueWallPapers) == 1 {
			if wp := next.themeWallPapers[aliasRaw.ID]; wp != nil {
				if _, exists := next.themeSlugWallPaper[e.slug]; !exists {
					next.themeSlugWallPaper[e.slug] = wp
				}
			}
		}
		return e, nil
	}

	for _, t := range manifest.Themes {
		e, err := addTheme(t)
		if err != nil {
			return err
		}
		next.themes = append(next.themes, e)
	}
	for i, t := range manifest.ChatThemes {
		e, err := addTheme(t)
		if err != nil {
			return err
		}
		if i == 0 {
			e.defaultTheme = true
		}
		next.chatThemes = append(next.chatThemes, e)
		if e.emoticon != "" {
			if _, exists := next.chatByEmoji[e.emoticon]; !exists {
				next.chatByEmoji[e.emoticon] = e
			}
		}
	}
	// Fall back to chat-capable entries from the main list when the manifest
	// has no dedicated chat theme section.
	if len(next.chatThemes) == 0 {
		for _, e := range next.themes {
			if !e.forChat || e.emoticon == "" {
				continue
			}
			next.chatThemes = append(next.chatThemes, e)
			if _, exists := next.chatByEmoji[e.emoticon]; !exists {
				next.chatByEmoji[e.emoticon] = e
			}
		}
		if len(next.chatThemes) > 0 {
			next.chatThemes[0].defaultTheme = true
		}
	}

	themesMu.Lock()
	themes = next
	themesMu.Unlock()
	return nil
}

func snapshotThemes() *themeCollection {
	themesMu.RLock()
	defer themesMu.RUnlock()
	return themes
}

func findTheme(col *themeCollection, input tg.InputThemeClass) (*themeEntry, error) {
	if col == nil || input == nil {
		return nil, authErr(400, tg.ErrThemeInvalid)
	}
	switch v := input.(type) {
	case *tg.InputTheme:
		e := col.byID[v.ID]
		if e == nil || e.accessHash != v.AccessHash {
			return nil, authErr(400, tg.ErrThemeInvalid)
		}
		return e, nil
	case *tg.InputThemeSlug:
		slug := strings.TrimSpace(v.Slug)
		if slug == "" {
			return nil, authErr(400, tg.ErrThemeSlugInvalid)
		}
		e := col.bySlug[slug]
		if e == nil {
			return nil, authErr(400, tg.ErrThemeSlugInvalid)
		}
		return e, nil
	default:
		return nil, authErr(400, tg.ErrThemeInvalid)
	}
}

func lookupThemeDocument(id int64) (*wallPaperDoc, bool) {
	col := snapshotThemes()
	doc, ok := col.docs[id]
	return doc, ok
}

func themeWallPaperRef(raw wallPaperJSON) wallPaperRef {
	return wallPaperRef{Kind: wallPaperKindTheme, ID: raw.ID, AccessHash: raw.AccessHash, Slug: raw.Slug}
}

// findThemeWallPaper resolves an InputWallPaper against wallpapers embedded in
// the bundled themes, including the theme-slug alias and NoFile gradients.
func findThemeWallPaper(col *themeCollection, input tg.InputWallPaperClass) (*themeWallPaper, wallPaperRef, bool) {
	if col == nil || input == nil {
		return nil, wallPaperRef{}, false
	}
	switch v := input.(type) {
	case *tg.InputWallPaper:
		e := col.themeWallPapers[v.ID]
		if e == nil || e.raw.Type == "wallPaperNoFile" || e.raw.AccessHash != v.AccessHash {
			return nil, wallPaperRef{}, false
		}
		return e, themeWallPaperRef(e.raw), true
	case *tg.InputWallPaperSlug:
		slug := strings.TrimSpace(v.Slug)
		if slug == "" {
			return nil, wallPaperRef{}, false
		}
		if e := col.themeWallPapersBySlug[slug]; e != nil {
			return e, themeWallPaperRef(e.raw), true
		}
		if e := col.themeSlugWallPaper[slug]; e != nil {
			return e, themeWallPaperRef(e.raw), true
		}
	case *tg.InputWallPaperNoFile:
		e := col.themeWallPapers[v.ID]
		if e != nil && e.raw.Type == "wallPaperNoFile" {
			return e, themeWallPaperRef(e.raw), true
		}
	}
	return nil, wallPaperRef{}, false
}

func findThemeWallPaperByRef(col *themeCollection, ref wallPaperRef) (*themeWallPaper, bool) {
	if col == nil {
		return nil, false
	}
	if ref.AccessHash != 0 {
		e := col.themeWallPapers[ref.ID]
		if e != nil && e.raw.Type != "wallPaperNoFile" && e.raw.AccessHash == ref.AccessHash {
			return e, true
		}
		return nil, false
	}
	if slug := strings.TrimSpace(ref.Slug); slug != "" {
		if e := col.themeWallPapersBySlug[slug]; e != nil {
			return e, true
		}
		if e := col.themeSlugWallPaper[slug]; e != nil {
			return e, true
		}
	}
	if e := col.themeWallPapers[ref.ID]; e != nil && e.raw.Type == "wallPaperNoFile" {
		return e, true
	}
	return nil, false
}

const (
	maxThemeSettingsJSONBytes = 60_000
	maxThemeDocumentBytes     = 10 << 20
)

var errThemeSettingsTooLarge = errors.New("theme settings too large")

func sanitizeUploadFileName(name, fallback string) string {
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

// cloudThemeSlugBlocked reports whether a slug is already owned by a bundled
// theme or wallpaper; cloud themes must not shadow catalog lookup by slug.
func cloudThemeSlugBlocked(slug string) bool {
	slug = strings.TrimSpace(slug)
	if slug == "" {
		return false
	}
	col := snapshotThemes()
	if _, ok := col.bySlug[slug]; ok {
		return true
	}
	if col.themeSlugWallPaper[slug] != nil {
		return true
	}
	wcol := snapshotWallPapers()
	if wcol != nil {
		if _, ok := wcol.bySlug[slug]; ok {
			return true
		}
	}
	return false
}

func validThemeTitle(title string) bool {
	n := len([]rune(strings.TrimSpace(title)))
	return n > 0 && n <= 128
}

func themeUploadError(err error) error {
	if err == nil {
		return nil
	}
	var rpcErr *tgerr.Error
	if errors.As(err, &rpcErr) && rpcErr.Code == 400 {
		return authErr(400, tg.ErrThemeFileInvalid)
	}
	return err
}

func validCloudThemeSlug(slug string) bool {
	if slug == "" || len(slug) > 64 {
		return false
	}
	for _, r := range slug {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			continue
		}
		return false
	}
	return true
}

func encodeThemeSettingsInput(in []tg.InputThemeSettings) (string, error) {
	if len(in) == 0 {
		return "", nil
	}
	out := make([]themeSettingsJSON, 0, len(in))
	for _, s := range in {
		ts := themeSettingsJSON{
			MessageColorsAnimated: s.MessageColorsAnimated,
			BaseTheme:             baseThemeName(s.BaseTheme),
			AccentColor:           s.AccentColor,
		}
		if v, ok := s.GetOutboxAccentColor(); ok {
			ts.OutboxAccentColor = &v
		}
		if v, ok := s.GetMessageColors(); ok {
			ts.MessageColors = append([]int(nil), v...)
		}
		var settingsJSON *wallPaperSettingsJSON
		if ws, ok := s.GetWallpaperSettings(); ok {
			settingsJSON = wallPaperSettingsJSONFromTL(ws)
		}
		if wp, ok := s.GetWallpaper(); ok {
			w := &wallPaperJSON{Type: "wallPaperNoFile", Settings: settingsJSON}
			switch v := wp.(type) {
			case *tg.InputWallPaperNoFile:
				w.ID = v.ID
			case *tg.InputWallPaper:
				w.Type = "wallPaper"
				w.ID = v.ID
				w.AccessHash = v.AccessHash
			case *tg.InputWallPaperSlug:
				w.Type = "wallPaper"
				w.Slug = v.Slug
			}
			ts.Wallpaper = w
		} else if settingsJSON != nil {
			ts.Wallpaper = &wallPaperJSON{Type: "wallPaperNoFile", Settings: settingsJSON}
		}
		out = append(out, ts)
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return "", err
	}
	if len(raw) > maxThemeSettingsJSONBytes {
		return "", errThemeSettingsTooLarge
	}
	return string(raw), nil
}

func (d *Dispatcher) cloudThemeWallPaperTL(ctx context.Context, st *database.Store, viewerID int64, w *wallPaperJSON) tg.WallPaperClass {
	if w == nil {
		return nil
	}
	settings, hasSettings := wallPaperSettingsToTL(w.Settings)
	var input tg.InputWallPaperClass
	switch {
	case w.Type == "wallPaper" && w.ID != 0 && w.AccessHash != 0:
		input = &tg.InputWallPaper{ID: w.ID, AccessHash: w.AccessHash}
	case w.Slug != "":
		input = &tg.InputWallPaperSlug{Slug: w.Slug}
	case w.Type == "wallPaperNoFile" && w.ID != 0:
		input = &tg.InputWallPaperNoFile{ID: w.ID}
	case w.ID != 0:
		input = &tg.InputWallPaperNoFile{ID: w.ID}
	}
	if input != nil && d != nil {
		if wp, _, ok, err := d.resolveWallPaperInput(ctx, st, viewerID, input); err == nil && ok {
			if hasSettings {
				applyWallPaperSettingsJSON(wp, wallPaperSettingsJSONFromTL(settings))
			}
			return wp
		}
	}
	if w.Type == "wallPaper" || w.Slug != "" || w.AccessHash != 0 {
		wp := &tg.WallPaper{
			ID:         w.ID,
			Creator:    w.Creator,
			Default:    w.Default,
			Pattern:    w.Pattern,
			Dark:       w.Dark,
			AccessHash: w.AccessHash,
			Slug:       w.Slug,
		}
		if hasSettings {
			wp.SetSettings(settings)
		}
		return wp
	}
	wp := &tg.WallPaperNoFile{ID: w.ID, Default: w.Default, Dark: w.Dark}
	if hasSettings {
		wp.SetSettings(settings)
	}
	return wp
}

func (d *Dispatcher) cloudThemeToTL(ctx context.Context, st *database.Store, viewerID int64, ct database.CloudTheme) (*tg.Theme, error) {
	t := &tg.Theme{
		ID:         ct.ID,
		AccessHash: ct.AccessHash,
		Slug:       ct.Slug,
		Title:      ct.Title,
	}
	if viewerID != 0 && ct.CreatorUserID == viewerID {
		t.SetCreator(true)
	}
	if ct.DocumentID != 0 && storeReady(st) {
		doc, err := st.GetDocument(ctx, ct.DocumentID)
		if err == nil {
			t.SetDocument(documentTL(doc))
		} else if !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
	}
	if strings.TrimSpace(ct.SettingsJSON) != "" {
		var settings []themeSettingsJSON
		if err := json.Unmarshal([]byte(ct.SettingsJSON), &settings); err != nil {
			return nil, err
		}
		if len(settings) > 0 {
			out := make([]tg.ThemeSettings, 0, len(settings))
			for _, s := range settings {
				ts := tg.ThemeSettings{
					BaseTheme:   baseThemeToTL(s.BaseTheme),
					AccentColor: s.AccentColor,
				}
				if s.MessageColorsAnimated {
					ts.SetMessageColorsAnimated(true)
				}
				if s.OutboxAccentColor != nil {
					ts.SetOutboxAccentColor(*s.OutboxAccentColor)
				}
				if len(s.MessageColors) > 0 {
					ts.SetMessageColors(append([]int(nil), s.MessageColors...))
				}
				if s.Wallpaper != nil {
					if wp := d.cloudThemeWallPaperTL(ctx, st, viewerID, s.Wallpaper); wp != nil {
						ts.SetWallpaper(wp)
					}
				}
				out = append(out, ts)
			}
			t.SetSettings(out)
		}
	}
	t.SetFlags()
	return t, nil
}

// cloudThemeDocument validates an InputDocument supplied to create/updateTheme.
// Only the uploader's own theme documents may be attached: a cloud theme
// document becomes downloadable by any authenticated user, so accepting an
// arbitrary document would let a caller re-publish someone else's private file.
func cloudThemeDocument(ctx context.Context, st *database.Store, viewerID int64, input tg.InputDocumentClass) (int64, error) {
	v, ok := input.(*tg.InputDocument)
	if !ok || v.ID == 0 || v.AccessHash == 0 {
		return 0, authErr(400, tg.ErrDocumentInvalid)
	}
	doc, err := st.GetDocument(ctx, v.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, authErr(400, tg.ErrDocumentInvalid)
	}
	if err != nil {
		return 0, err
	}
	if doc.AccessHash != v.AccessHash || doc.OwnerID != viewerID {
		return 0, authErr(400, tg.ErrDocumentInvalid)
	}
	if !strings.HasPrefix(strings.ToLower(strings.TrimSpace(doc.MimeType)), "application/x-tgtheme-") {
		return 0, authErr(400, tg.ErrThemeMimeInvalid)
	}
	return doc.ID, nil
}

func findCloudTheme(ctx context.Context, st *database.Store, input tg.InputThemeClass) (database.CloudTheme, bool, error) {
	if !storeReady(st) || input == nil {
		return database.CloudTheme{}, false, nil
	}
	switch v := input.(type) {
	case *tg.InputTheme:
		ct, found, err := st.GetCloudThemeByID(ctx, v.ID)
		if err != nil || !found {
			return database.CloudTheme{}, false, err
		}
		if ct.AccessHash != v.AccessHash {
			return database.CloudTheme{}, false, nil
		}
		return ct, true, nil
	case *tg.InputThemeSlug:
		slug := strings.TrimSpace(v.Slug)
		if slug == "" {
			return database.CloudTheme{}, false, nil
		}
		return st.GetCloudThemeBySlug(ctx, slug)
	}
	return database.CloudTheme{}, false, nil
}

func registerThemeHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymAccountGetThemes, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		req, ok := m.Obj().(*tg.AccountGetThemesRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		col := snapshotThemes()
		format := ""
		if req != nil {
			format = req.GetFormat()
		}
		tdesktop := strings.EqualFold(format, "tdesktop")
		var entries []*themeEntry
		if tdesktop {
			// TDesktop treats account.getThemes as a cloud-theme grid and rejects
			// entries without a .tdesktop-theme document, so synthesized
			// settings-only chat themes must not be returned here.
			for _, e := range col.themes {
				if e.doc != nil {
					entries = append(entries, e)
				}
			}
		} else {
			entries = col.themes
			// Real account.getThemes only lists account themes installed via
			// theme links; fall back to the bundled chat theme catalog so the
			// Android emoji preview strip is never empty.
			if len(entries) == 0 && len(col.chatThemes) > 0 {
				entries = col.chatThemes
			}
		}
		out := make([]tg.Theme, 0, len(entries))
		for _, e := range entries {
			t := *e.toTL(col)
			if !tdesktop {
				// Android's preview strip only renders is_default=true entries.
				t.SetDefault(true)
			}
			out = append(out, t)
		}
		if st, err := authStore(d); err == nil && storeReady(st) {
			if clouds, err := st.ListCloudThemesForUser(ctx, viewerID); err == nil {
				for _, ct := range clouds {
					if tl, err := d.cloudThemeToTL(ctx, st, viewerID, ct); err == nil && tl != nil {
						out = append(out, *tl)
					}
				}
			}
		}
		hash := themeListHash(out)
		if req.Hash != 0 && req.Hash == hash {
			return &tg.AccountThemesNotModified{}, nil
		}
		return &tg.AccountThemes{
			Hash:   hash,
			Themes: out,
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register getThemes", "err", err)
	}

	if err := d.table.Add(layerx.SymAccountGetTheme, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		req, ok := m.Obj().(*tg.AccountGetThemeRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		col := snapshotThemes()
		e, err := findTheme(col, req.Theme)
		if err == nil {
			return e.toTL(col), nil
		}
		if st, storeErr := authStore(d); storeErr == nil && storeReady(st) {
			if ct, found, cloudErr := findCloudTheme(ctx, st, req.Theme); cloudErr != nil {
				return nil, cloudErr
			} else if found {
				return d.cloudThemeToTL(ctx, st, viewerID, ct)
			}
		}
		return nil, err
	}); err != nil {
		d.log.Warn("rpc: register getTheme", "err", err)
	}

	if err := d.table.Add(layerx.SymAccountGetChatThemes, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		if _, err := requireUser(ctx); err != nil {
			return nil, err
		}
		req, ok := m.Obj().(*tg.AccountGetChatThemesRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		col := snapshotThemes()
		out := make([]tg.Theme, 0, len(col.chatThemes))
		for _, e := range col.chatThemes {
			out = append(out, *e.toTL(col))
		}
		hash := themeListHash(out)
		if req.Hash != 0 && req.Hash == hash {
			return &tg.AccountThemesNotModified{}, nil
		}
		return &tg.AccountThemes{
			Hash:   hash,
			Themes: out,
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register getChatThemes", "err", err)
	}

	if err := d.table.Add(layerx.SymAccountInstallTheme, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		req, ok := m.Obj().(*tg.AccountInstallThemeRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		col := snapshotThemes()
		sel := database.InstalledTheme{Format: req.Format, Dark: req.Dark}
		hasTheme := false
		if req.Theme != nil {
			e, themeErr := findTheme(col, req.Theme)
			if themeErr == nil {
				sel.ThemeID = e.id
				sel.ThemeAccessHash = e.accessHash
				sel.ThemeSlug = e.slug
				hasTheme = true
			} else {
				ct, found, cloudErr := findCloudTheme(ctx, st, req.Theme)
				if cloudErr != nil {
					return nil, cloudErr
				}
				if !found {
					return nil, themeErr
				}
				sel.ThemeID = ct.ID
				sel.ThemeAccessHash = ct.AccessHash
				sel.ThemeSlug = ct.Slug
				hasTheme = true
			}
		}
		if req.BaseTheme != nil {
			sel.BaseTheme = baseThemeName(req.BaseTheme)
			hasTheme = true
		}
		if !hasTheme {
			return &tg.BoolTrue{}, nil
		}
		if err := st.SaveInstalledTheme(ctx, viewerID, sel); err != nil {
			return nil, err
		}
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register installTheme", "err", err)
	}

	if err := d.table.Add(layerx.SymAccountSaveTheme, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		req, ok := m.Obj().(*tg.AccountSaveThemeRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		col := snapshotThemes()
		e, err := findTheme(col, req.Theme)
		if err == nil {
			if err := st.SetThemeSaved(ctx, viewerID, e.id, e.slug, !req.Unsave); err != nil {
				return nil, err
			}
			return &tg.BoolTrue{}, nil
		}
		if ct, found, cloudErr := findCloudTheme(ctx, st, req.Theme); cloudErr != nil {
			return nil, cloudErr
		} else if found {
			if err := st.SetThemeSaved(ctx, viewerID, ct.ID, ct.Slug, !req.Unsave); err != nil {
				return nil, err
			}
			return &tg.BoolTrue{}, nil
		}
		return nil, err
	}); err != nil {
		d.log.Warn("rpc: register saveTheme", "err", err)
	}

	if err := d.table.Add(layerx.SymMessagesSetChatTheme, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		req, ok := m.Obj().(*tg.MessagesSetChatThemeRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		// Authorization is the resolved peer identity (existing user and
		// matching access hash, self included); a chat does not need prior
		// message history to have its theme set.
		peer, err := resolveUserPeer(ctx, st, req.Peer, viewerID)
		if err != nil {
			return nil, err
		}
		col := snapshotThemes()
		emoticon := ""
		switch t := req.Theme.(type) {
		case *tg.InputChatThemeEmpty:
			emoticon = ""
		case *tg.InputChatTheme:
			emoticon = strings.TrimSpace(t.Emoticon)
			if emoticon == "" {
				// An empty emoticon clears the chat theme (official clients
				// usually send InputChatThemeEmpty, but accept both).
				break
			}
			if _, ok := col.chatByEmoji[emoticon]; !ok {
				return nil, authErr(400, tg.ErrEmojiInvalid)
			}
		default:
			return nil, authErr(400, tg.ErrEmojiInvalid)
		}
		cur, err := st.ChatTheme(ctx, viewerID, peer.ID)
		if err != nil {
			return nil, err
		}
		if cur == emoticon {
			return nil, authErr(400, tg.ErrEmojiNotModified)
		}
		if err := st.SetChatTheme(ctx, viewerID, peer.ID, emoticon); err != nil {
			return nil, err
		}
		now := int(time.Now().Unix())
		msg, fromPts, toPts, err := st.AddServiceMessageEx(ctx, database.ServiceMessageRequest{
			FromID: viewerID, ToID: peer.ID,
			Text:   emoticon,
			Action: int(layerx.SymMessageActionSetChatTheme),
			Date:   now,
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
		return &tg.Updates{
			Updates: []tg.UpdateClass{
				&tg.UpdateNewMessage{Message: d.messageTL(ctx, st, msg, viewerID), Pts: fromPts, PtsCount: 1},
			},
			Users: d.dialogUsers(ctx, st, viewerID, peer.ID),
			Chats: []tg.ChatClass{},
			Date:  now,
			Seq:   0,
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register setChatTheme", "err", err)
	}

	if err := d.table.Add(layerx.SymAccountUploadTheme, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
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
		req, ok := m.Obj().(*tg.AccountUploadThemeRequest)
		if !ok || req == nil || req.File == nil {
			return nil, authErr(400, tg.ErrThemeFileInvalid)
		}
		mimeType := strings.TrimSpace(req.MimeType)
		if !strings.HasPrefix(strings.ToLower(mimeType), "application/x-tgtheme-") {
			return nil, authErr(400, tg.ErrThemeMimeInvalid)
		}
		fileID, parts, _, ok := avatarInputFileRef(req.File)
		if !ok || fileID == 0 || parts <= 0 || parts > maxFileParts {
			return nil, authErr(400, tg.ErrThemeFileInvalid)
		}
		fileName := sanitizeUploadFileName(req.FileName, "theme.attheme")
		doc, err := d.createDocumentFromUpload(ctx, st, viewerID, fileID, parts, documentSpec{
			MimeType:   mimeType,
			Attributes: []database.DocumentAttribute{{Kind: database.DocAttrFilename, FileName: fileName}},
			MaxBytes:   maxThemeDocumentBytes,
		})
		if err != nil {
			return nil, themeUploadError(err)
		}
		return documentTL(doc), nil
	}); err != nil {
		d.log.Warn("rpc: register uploadTheme", "err", err)
	}

	if err := d.table.Add(layerx.SymAccountCreateTheme, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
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
		req, ok := m.Obj().(*tg.AccountCreateThemeRequest)
		if !ok || req == nil {
			return nil, authErr(400, tg.ErrThemeInvalid)
		}
		title := strings.TrimSpace(req.Title)
		if !validThemeTitle(title) {
			return nil, authErr(400, tg.ErrThemeTitleInvalid)
		}
		slug := strings.TrimSpace(req.Slug)
		if slug != "" && (!validCloudThemeSlug(slug) || cloudThemeSlugBlocked(slug)) {
			return nil, authErr(400, tg.ErrThemeSlugInvalid)
		}
		var docID int64
		if doc, hasDoc := req.GetDocument(); hasDoc {
			docID, err = cloudThemeDocument(ctx, st, viewerID, doc)
			if err != nil {
				return nil, err
			}
		}
		var settingsJSON string
		if settings, hasSettings := req.GetSettings(); hasSettings {
			settingsJSON, err = encodeThemeSettingsInput(settings)
			if err != nil {
				if errors.Is(err, errThemeSettingsTooLarge) {
					return nil, authErr(400, tg.ErrThemeParamsInvalid)
				}
				return nil, authErr(400, tg.ErrThemeInvalid)
			}
		}
		autoSlug := slug == ""
		var created database.CloudTheme
		for attempt := 0; attempt < 8; attempt++ {
			id, err := randomWallPaperInt64()
			if err != nil {
				return nil, err
			}
			accessHash, err := randomWallPaperInt64()
			if err != nil {
				return nil, err
			}
			ct := database.CloudTheme{
				ID:            id,
				CreatorUserID: viewerID,
				AccessHash:    accessHash,
				Slug:          slug,
				Title:         title,
				DocumentID:    docID,
				SettingsJSON:  settingsJSON,
				CreatedAt:     int(time.Now().Unix()),
			}
			if autoSlug {
				ct.Slug = "t-" + strconv.FormatInt(id, 36)
				if cloudThemeSlugBlocked(ct.Slug) {
					continue
				}
			}
			if err := st.CreateCloudThemeCapped(ctx, ct, database.MaxCloudThemesPerCreator); err != nil {
				if errors.Is(err, database.ErrCloudThemeSlugTaken) || errors.Is(err, database.ErrWallPaperDuplicate) {
					if autoSlug {
						continue
					}
					return nil, authErr(400, tg.ErrThemeSlugInvalid)
				}
				if errors.Is(err, database.ErrCloudThemeLimit) || errors.Is(err, database.ErrCloudThemeInvalid) {
					return nil, authErr(400, tg.ErrThemeInvalid)
				}
				if errors.Is(err, database.ErrWallPaperBusy) {
					return nil, authErr(500, "INTERNAL")
				}
				return nil, err
			}
			created = ct
			break
		}
		if created.ID == 0 {
			return nil, authErr(400, tg.ErrThemeSlugInvalid)
		}
		return d.cloudThemeToTL(ctx, st, viewerID, created)
	}); err != nil {
		d.log.Warn("rpc: register createTheme", "err", err)
	}

	if err := d.table.Add(layerx.SymAccountUpdateTheme, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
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
		req, ok := m.Obj().(*tg.AccountUpdateThemeRequest)
		if !ok || req == nil {
			return nil, authErr(400, tg.ErrThemeInvalid)
		}
		ct, found, err := findCloudTheme(ctx, st, req.Theme)
		if err != nil {
			return nil, err
		}
		if !found || ct.CreatorUserID != viewerID {
			return nil, authErr(400, tg.ErrThemeInvalid)
		}
		if v, hasSlug := req.GetSlug(); hasSlug {
			s := strings.TrimSpace(v)
			if !validCloudThemeSlug(s) || cloudThemeSlugBlocked(s) {
				return nil, authErr(400, tg.ErrThemeSlugInvalid)
			}
			ct.Slug = s
		}
		if v, hasTitle := req.GetTitle(); hasTitle {
			if !validThemeTitle(v) {
				return nil, authErr(400, tg.ErrThemeTitleInvalid)
			}
			ct.Title = strings.TrimSpace(v)
		}
		if doc, hasDoc := req.GetDocument(); hasDoc {
			docID, err := cloudThemeDocument(ctx, st, viewerID, doc)
			if err != nil {
				return nil, err
			}
			ct.DocumentID = docID
		}
		if settings, hasSettings := req.GetSettings(); hasSettings {
			raw, err := encodeThemeSettingsInput(settings)
			if err != nil {
				if errors.Is(err, errThemeSettingsTooLarge) {
					return nil, authErr(400, tg.ErrThemeParamsInvalid)
				}
				return nil, authErr(400, tg.ErrThemeInvalid)
			}
			ct.SettingsJSON = raw
		}
		if err := st.UpdateCloudTheme(ctx, ct); err != nil {
			switch {
			case errors.Is(err, database.ErrCloudThemeSlugTaken), errors.Is(err, database.ErrWallPaperDuplicate):
				return nil, authErr(400, tg.ErrThemeSlugInvalid)
			case errors.Is(err, database.ErrCloudThemeNotFound), errors.Is(err, database.ErrCloudThemeInvalid):
				return nil, authErr(400, tg.ErrThemeInvalid)
			case errors.Is(err, database.ErrWallPaperBusy):
				return nil, authErr(500, "INTERNAL")
			default:
				return nil, err
			}
		}
		return d.cloudThemeToTL(ctx, st, viewerID, ct)
	}); err != nil {
		d.log.Warn("rpc: register updateTheme", "err", err)
	}
}
