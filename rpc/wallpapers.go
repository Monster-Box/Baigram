package rpc

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

const maxMultiWallPapers = 100

type wallPaperVector []tg.WallPaperClass

func (wallPaperVector) Encode(*bin.Buffer) error {
	return errors.New("rpc: wallPaperVector encode")
}

func (wallPaperVector) Decode(*bin.Buffer) error {
	return errors.New("rpc: wallPaperVector decode")
}

func (v wallPaperVector) EncodeVector(b *bin.Buffer) error {
	b.PutVectorHeader(len(v))
	for _, wp := range v {
		if err := wp.Encode(b); err != nil {
			return err
		}
	}
	return nil
}

func (v wallPaperVector) EncodeVectorAt(b *bin.Buffer, layer layerx.Layer) error {
	b.PutVectorHeader(len(v))
	for _, wp := range v {
		if err := layerx.Put(b, layer, wp); err != nil {
			return err
		}
	}
	return nil
}

func (v wallPaperVector) ValidateResult(m *layerx.Mark) error {
	for _, wp := range v {
		if wp == nil {
			return layerx.ErrNil
		}
		if err := m.CheckRes(wp); err != nil {
			return err
		}
	}
	return nil
}

type wallPaperJSONBytes struct {
	Base64 string `json:"__bytes__"`
}

type wallPaperAttrJSON struct {
	Kind     string `json:"_"`
	W        int    `json:"w,omitempty"`
	H        int    `json:"h,omitempty"`
	FileName string `json:"file_name,omitempty"`
}

type wallPaperThumbJSON struct {
	Kind   string              `json:"_"`
	Type   string              `json:"type"`
	W      int                 `json:"w,omitempty"`
	H      int                 `json:"h,omitempty"`
	Size   int                 `json:"size,omitempty"`
	Bytes  *wallPaperJSONBytes `json:"bytes,omitempty"`
	File   string              `json:"file,omitempty"`
	SHA256 string              `json:"sha256,omitempty"`
}

type wallPaperDocJSON struct {
	ID            int64                `json:"id"`
	AccessHash    int64                `json:"access_hash"`
	FileReference wallPaperJSONBytes   `json:"file_reference"`
	Date          int                  `json:"date"`
	MimeType      string               `json:"mime_type"`
	Size          int64                `json:"size"`
	DCID          int                  `json:"dc_id"`
	File          string               `json:"file"`
	SHA256        string               `json:"sha256"`
	Attributes    []wallPaperAttrJSON  `json:"attributes,omitempty"`
	Thumbs        []wallPaperThumbJSON `json:"thumbs,omitempty"`
}

type wallPaperSettingsJSON struct {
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

type wallPaperJSON struct {
	ID         int64                  `json:"id"`
	Type       string                 `json:"type"`
	Creator    bool                   `json:"creator,omitempty"`
	Default    bool                   `json:"default,omitempty"`
	Pattern    bool                   `json:"pattern,omitempty"`
	Dark       bool                   `json:"dark,omitempty"`
	AccessHash int64                  `json:"access_hash,omitempty"`
	Slug       string                 `json:"slug,omitempty"`
	Settings   *wallPaperSettingsJSON `json:"settings,omitempty"`
	Document   *wallPaperDocJSON      `json:"document,omitempty"`
}

type wallPaperManifestJSON struct {
	Hash       int64           `json:"hash"`
	Count      int             `json:"count"`
	Wallpapers []wallPaperJSON `json:"wallpapers"`
}

type wallPaperThumbFile struct {
	path string
	size int64
}

type wallPaperThumb struct {
	kind  string
	t     string
	w     int
	h     int
	size  int
	bytes []byte
}

func (th wallPaperThumb) toTL() tg.PhotoSizeClass {
	switch th.kind {
	case "PhotoSize":
		return &tg.PhotoSize{
			Type: th.t,
			W:    th.w,
			H:    th.h,
			Size: th.size,
		}
	case "PhotoStrippedSize":
		cp := make([]byte, len(th.bytes))
		copy(cp, th.bytes)
		return &tg.PhotoStrippedSize{Type: th.t, Bytes: cp}
	case "PhotoCachedSize":
		cp := make([]byte, len(th.bytes))
		copy(cp, th.bytes)
		return &tg.PhotoCachedSize{Type: th.t, W: th.w, H: th.h, Bytes: cp}
	case "PhotoPathSize":
		cp := make([]byte, len(th.bytes))
		copy(cp, th.bytes)
		return &tg.PhotoPathSize{Type: th.t, Bytes: cp}
	}
	return nil
}

type wallPaperDoc struct {
	id         int64
	accessHash int64
	fileRef    []byte
	date       int
	mimeType   string
	size       int64
	path       string
	attrs      []wallPaperAttrJSON
	thumbs     []wallPaperThumb
	thumbFiles map[string]wallPaperThumbFile
}

func (w *wallPaperDoc) toTL() *tg.Document {
	attrs := make([]tg.DocumentAttributeClass, 0, len(w.attrs))
	for _, a := range w.attrs {
		switch a.Kind {
		case "DocumentAttributeImageSize":
			attrs = append(attrs, &tg.DocumentAttributeImageSize{W: a.W, H: a.H})
		case "DocumentAttributeFilename":
			attrs = append(attrs, &tg.DocumentAttributeFilename{FileName: a.FileName})
		case "DocumentAttributeAnimated":
			attrs = append(attrs, &tg.DocumentAttributeAnimated{})
		}
	}
	doc := &tg.Document{
		ID:            w.id,
		AccessHash:    w.accessHash,
		FileReference: currentFileReference(w.fileRef),
		Date:          w.date,
		MimeType:      w.mimeType,
		Size:          w.size,
		DCID:          serverDC,
		Attributes:    attrs,
	}
	if len(w.thumbs) > 0 {
		thumbs := make([]tg.PhotoSizeClass, 0, len(w.thumbs))
		for _, th := range w.thumbs {
			if tl := th.toTL(); tl != nil {
				thumbs = append(thumbs, tl)
			}
		}
		if len(thumbs) > 0 {
			doc.SetThumbs(thumbs)
		}
	}
	return doc
}

func wallPaperSettingsToTL(s *wallPaperSettingsJSON) (tg.WallPaperSettings, bool) {
	if s == nil {
		return tg.WallPaperSettings{}, false
	}
	out := tg.WallPaperSettings{
		Blur:   s.Blur,
		Motion: s.Motion,
	}
	if s.BackgroundColor != nil {
		out.SetBackgroundColor(*s.BackgroundColor)
	}
	if s.SecondBackgroundColor != nil {
		out.SetSecondBackgroundColor(*s.SecondBackgroundColor)
	}
	if s.ThirdBackgroundColor != nil {
		out.SetThirdBackgroundColor(*s.ThirdBackgroundColor)
	}
	if s.FourthBackgroundColor != nil {
		out.SetFourthBackgroundColor(*s.FourthBackgroundColor)
	}
	if s.Intensity != nil {
		out.SetIntensity(*s.Intensity)
	}
	if s.Rotation != nil {
		out.SetRotation(*s.Rotation)
	}
	if s.Emoticon != "" {
		out.SetEmoticon(s.Emoticon)
	}
	return out, true
}

type wallPaperEntry struct {
	id         int64
	accessHash int64
	slug       string
	noFile     bool
	isDefault  bool
	isDark     bool
	isPattern  bool
	isCreator  bool
	settings   *wallPaperSettingsJSON
	doc        *wallPaperDoc
}

func (e *wallPaperEntry) toTL() tg.WallPaperClass {
	if e.noFile {
		wp := &tg.WallPaperNoFile{
			ID:      e.id,
			Default: e.isDefault,
			Dark:    e.isDark,
		}
		if s, ok := wallPaperSettingsToTL(e.settings); ok {
			wp.SetSettings(s)
		}
		return wp
	}
	wp := &tg.WallPaper{
		ID:         e.id,
		Creator:    e.isCreator,
		Default:    e.isDefault,
		Pattern:    e.isPattern,
		Dark:       e.isDark,
		AccessHash: e.accessHash,
		Slug:       e.slug,
	}
	if e.doc != nil {
		wp.Document = e.doc.toTL()
	}
	if s, ok := wallPaperSettingsToTL(e.settings); ok {
		wp.SetSettings(s)
	}
	return wp
}

type wallPaperCollection struct {
	hash       int64
	items      []*wallPaperEntry
	byID       map[int64]*wallPaperEntry
	bySlug     map[string]*wallPaperEntry
	byNoFileID map[int64]*wallPaperEntry
	docs       map[int64]*wallPaperDoc
}

var (
	wallPapersMu sync.RWMutex
	wallPapers   = &wallPaperCollection{
		byID:       make(map[int64]*wallPaperEntry),
		bySlug:     make(map[string]*wallPaperEntry),
		byNoFileID: make(map[int64]*wallPaperEntry),
		docs:       make(map[int64]*wallPaperDoc),
	}
)

func safeJoinUnder(baseDir, rel string) (string, error) {
	if strings.TrimSpace(rel) == "" {
		return "", fmt.Errorf("empty relative path")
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

// loadWallPaperDocJSON validates and loads a document from the catalog
// directory, caching it in cache by document id.
func loadWallPaperDocJSON(dir string, d *wallPaperDocJSON, cache map[int64]*wallPaperDoc) (*wallPaperDoc, error) {
	if d == nil || d.ID == 0 {
		return nil, fmt.Errorf("document missing id")
	}
	if doc := cache[d.ID]; doc != nil {
		return doc, nil
	}
	fileRef, err := base64.StdEncoding.DecodeString(d.FileReference.Base64)
	if err != nil {
		return nil, fmt.Errorf("doc %d file_reference: %w", d.ID, err)
	}
	docPath, err := safeJoinUnder(dir, d.File)
	if err != nil {
		return nil, fmt.Errorf("doc %d path: %w", d.ID, err)
	}
	info, err := os.Stat(docPath)
	if err != nil {
		return nil, fmt.Errorf("doc %d stat: %w", d.ID, err)
	}
	if info.Size() != d.Size {
		return nil, fmt.Errorf("doc %d size %d != %d", d.ID, info.Size(), d.Size)
	}
	doc := &wallPaperDoc{
		id:         d.ID,
		accessHash: d.AccessHash,
		fileRef:    fileRef,
		date:       d.Date,
		mimeType:   d.MimeType,
		size:       d.Size,
		path:       docPath,
		attrs:      append([]wallPaperAttrJSON(nil), d.Attributes...),
		thumbs:     make([]wallPaperThumb, 0, len(d.Thumbs)),
		thumbFiles: make(map[string]wallPaperThumbFile),
	}
	for _, th := range d.Thumbs {
		item := wallPaperThumb{
			kind: th.Kind,
			t:    th.Type,
			w:    th.W,
			h:    th.H,
			size: th.Size,
		}
		if th.Bytes != nil && th.Bytes.Base64 != "" {
			b, err := base64.StdEncoding.DecodeString(th.Bytes.Base64)
			if err != nil {
				return nil, fmt.Errorf("doc %d thumb %s bytes: %w", d.ID, th.Type, err)
			}
			item.bytes = b
		}
		if th.Kind == "PhotoSize" && th.File != "" {
			thumbPath, err := safeJoinUnder(dir, th.File)
			if err != nil {
				return nil, fmt.Errorf("doc %d thumb %s path: %w", d.ID, th.Type, err)
			}
			tinfo, err := os.Stat(thumbPath)
			if err != nil {
				return nil, fmt.Errorf("doc %d thumb %s stat: %w", d.ID, th.Type, err)
			}
			if th.Size > 0 && tinfo.Size() != int64(th.Size) {
				return nil, fmt.Errorf("doc %d thumb %s size %d != %d", d.ID, th.Type, tinfo.Size(), th.Size)
			}
			doc.thumbFiles[th.Type] = wallPaperThumbFile{path: thumbPath, size: tinfo.Size()}
		}
		doc.thumbs = append(doc.thumbs, item)
	}
	cache[doc.id] = doc
	return doc, nil
}

// LoadWallPapers reads the built-in official wallpaper catalog from dir.
func LoadWallPapers(dir string) error {
	raw, err := os.ReadFile(filepath.Join(dir, "wallpapers.json"))
	if err != nil {
		return fmt.Errorf("read wallpapers manifest: %w", err)
	}
	var manifest wallPaperManifestJSON
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return fmt.Errorf("parse wallpapers manifest: %w", err)
	}
	next := &wallPaperCollection{
		hash:       manifest.Hash,
		items:      make([]*wallPaperEntry, 0, len(manifest.Wallpapers)),
		byID:       make(map[int64]*wallPaperEntry),
		bySlug:     make(map[string]*wallPaperEntry),
		byNoFileID: make(map[int64]*wallPaperEntry),
		docs:       make(map[int64]*wallPaperDoc),
	}
	for _, w := range manifest.Wallpapers {
		switch w.Type {
		case "wallPaperNoFile":
			if w.ID == 0 {
				return fmt.Errorf("wallPaperNoFile missing id")
			}
			e := &wallPaperEntry{
				id:        w.ID,
				noFile:    true,
				isDefault: w.Default,
				isDark:    w.Dark,
				settings:  w.Settings,
			}
			next.items = append(next.items, e)
			next.byNoFileID[e.id] = e

		case "wallPaper":
			if w.ID == 0 {
				return fmt.Errorf("wallPaper missing id")
			}
			if w.Document == nil || w.Document.ID == 0 {
				return fmt.Errorf("wallPaper %d missing document", w.ID)
			}
			doc, err := loadWallPaperDocJSON(dir, w.Document, next.docs)
			if err != nil {
				return fmt.Errorf("wallPaper %d: %w", w.ID, err)
			}
			e := &wallPaperEntry{
				id:         w.ID,
				accessHash: w.AccessHash,
				slug:       w.Slug,
				isCreator:  w.Creator,
				isDefault:  w.Default,
				isPattern:  w.Pattern,
				isDark:     w.Dark,
				settings:   w.Settings,
				doc:        doc,
			}
			next.items = append(next.items, e)
			next.byID[e.id] = e
			if e.slug != "" {
				if _, exists := next.bySlug[e.slug]; !exists {
					next.bySlug[e.slug] = e
				}
			}
		default:
			return fmt.Errorf("unknown wallpaper type %q for id %d", w.Type, w.ID)
		}
	}
	wallPapersMu.Lock()
	wallPapers = next
	wallPapersMu.Unlock()
	return nil
}

func snapshotWallPapers() *wallPaperCollection {
	wallPapersMu.RLock()
	defer wallPapersMu.RUnlock()
	return wallPapers
}

func findWallPaper(col *wallPaperCollection, input tg.InputWallPaperClass) *wallPaperEntry {
	if col == nil || input == nil {
		return nil
	}
	switch v := input.(type) {
	case *tg.InputWallPaper:
		e := col.byID[v.ID]
		if e == nil || e.noFile || e.accessHash != v.AccessHash {
			return nil
		}
		return e
	case *tg.InputWallPaperSlug:
		return col.bySlug[strings.TrimSpace(v.Slug)]
	case *tg.InputWallPaperNoFile:
		return col.byNoFileID[v.ID]
	}
	return nil
}

func lookupWallPaperDocument(id int64) (*wallPaperDoc, bool) {
	col := snapshotWallPapers()
	doc, ok := col.docs[id]
	return doc, ok
}

func wallPaperStorageType(mimeType string, isThumb bool, data []byte) tg.StorageFileTypeClass {
	if isThumb {
		return storageType(data)
	}
	switch strings.ToLower(mimeType) {
	case "image/jpeg":
		return &tg.StorageFileJpeg{}
	case "image/png":
		return &tg.StorageFilePng{}
	case "image/webp":
		return &tg.StorageFileWebp{}
	default:
		return storageType(data)
	}
}

func readFileSlice(p string, offset int64, limit int) ([]byte, error) {
	f, err := os.Open(p)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	size := info.Size()
	if offset < 0 || offset > size {
		return nil, errOffsetInvalid
	}
	end := size
	if limit >= 0 && int64(limit) < end-offset {
		end = offset + int64(limit)
	}
	n := end - offset
	if n == 0 {
		return []byte{}, nil
	}
	buf := make([]byte, n)
	read, err := f.ReadAt(buf, offset)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	return buf[:read], nil
}

var errOffsetInvalid = errors.New("offset invalid")

func (d *Dispatcher) serveWallPaperDocumentFile(loc *tg.InputDocumentFileLocation, doc *wallPaperDoc, offset int64, limit int) (tg.UploadFileClass, error) {
	if loc.AccessHash != doc.accessHash {
		return nil, authErr(400, "FILE_ID_INVALID")
	}
	if err := checkFileReference(doc.fileRef, loc.FileReference); err != nil {
		return nil, err
	}
	targetPath := doc.path
	isThumb := false
	if loc.ThumbSize != "" {
		tf, ok := doc.thumbFiles[loc.ThumbSize]
		if !ok {
			return nil, authErr(400, "LOCATION_INVALID")
		}
		targetPath = tf.path
		isThumb = true
	}
	chunk, err := readFileSlice(targetPath, offset, limit)
	if errors.Is(err, errOffsetInvalid) {
		return nil, authErr(400, "OFFSET_INVALID")
	}
	if err != nil {
		d.log.Warn("rpc: read wallpaper file", "doc", doc.id, "thumb", loc.ThumbSize, "err", err)
		return nil, authErr(500, "INTERNAL")
	}
	return &tg.UploadFile{
		Type:  wallPaperStorageType(doc.mimeType, isThumb, chunk),
		Mtime: doc.date,
		Bytes: chunk,
	}, nil
}

func registerWallPaperHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymAccountGetWallPapers, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		req, ok := m.Obj().(*tg.AccountGetWallPapersRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		items, hash, err := d.accountWallPapers(ctx, st, viewerID)
		if err != nil {
			return nil, err
		}
		if req.Hash != 0 && req.Hash == hash {
			return &tg.AccountWallPapersNotModified{}, nil
		}
		return &tg.AccountWallPapers{
			Hash:       hash,
			Wallpapers: items,
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register getWallPapers", "err", err)
	}

	if err := d.table.Add(layerx.SymAccountGetWallPaper, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		req, ok := m.Obj().(*tg.AccountGetWallPaperRequest)
		if !ok || req == nil {
			return nil, authErr(400, tg.ErrWallpaperInvalid)
		}
		wp, ref, ok, err := d.resolveWallPaperInput(ctx, st, viewerID, req.Wallpaper)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, authErr(400, tg.ErrWallpaperInvalid)
		}
		if err := d.applySavedWallPaperSettings(ctx, st, viewerID, ref, wp); err != nil {
			return nil, err
		}
		return wp, nil
	}); err != nil {
		d.log.Warn("rpc: register getWallPaper", "err", err)
	}

	if err := d.table.Add(layerx.SymAccountGetMultiWallPapers, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		req, ok := m.Obj().(*tg.AccountGetMultiWallPapersRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		if len(req.Wallpapers) > maxMultiWallPapers {
			return nil, authErr(400, tg.ErrWallpaperInvalid)
		}
		var saved []database.SavedWallPaper
		if storeReady(st) {
			saved, err = st.ListSavedWallPapers(ctx, viewerID)
			if err != nil {
				return nil, err
			}
		}
		out := make(wallPaperVector, 0, len(req.Wallpapers))
		for _, input := range req.Wallpapers {
			wp, ref, ok, err := d.resolveWallPaperInput(ctx, st, viewerID, input)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
			var matched *database.SavedWallPaper
			for i := range saved {
				item := &saved[i]
				savedRef := wallPaperRef{Kind: item.Kind, ID: item.WallpaperID, AccessHash: item.AccessHash, Slug: item.Slug}
				if wallPaperRefExact(savedRef, ref) {
					matched = item
					break
				}
			}
			if matched == nil {
				for i := range saved {
					item := &saved[i]
					savedRef := wallPaperRef{Kind: item.Kind, ID: item.WallpaperID, AccessHash: item.AccessHash, Slug: item.Slug}
					if wallPaperRefSlug(savedRef, ref) {
						matched = item
						break
					}
				}
			}
			if matched == nil {
				for i := range saved {
					item := &saved[i]
					savedRef := wallPaperRef{Kind: item.Kind, ID: item.WallpaperID, AccessHash: item.AccessHash, Slug: item.Slug}
					if wallPaperRefNoFileCross(savedRef, ref) {
						matched = item
						break
					}
				}
			}
			if matched != nil {
				applyWallPaperSettingsJSON(wp, decodeWallPaperSettings(matched.SettingsJSON))
			}
			out = append(out, wp)
		}
		return out, nil
	}); err != nil {
		d.log.Warn("rpc: register getMultiWallPapers", "err", err)
	}
	registerWallPaperUserHandlers(d)
}
