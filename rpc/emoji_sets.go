package rpc

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
)

type emojiJSONBytes struct {
	Base64 string `json:"__bytes__"`
}

type emojiManifestEntry struct {
	Name string `json:"name"`
}

type emojiSetMetaJSON struct {
	ID                 int64  `json:"id"`
	AccessHash         int64  `json:"access_hash"`
	Title              string `json:"title"`
	ShortName          string `json:"short_name"`
	Count              int    `json:"count"`
	Hash               int    `json:"hash"`
	Archived           bool   `json:"archived"`
	Official           bool   `json:"official"`
	Masks              bool   `json:"masks"`
	Emojis             bool   `json:"emojis"`
	TextColor          bool   `json:"text_color"`
	ChannelEmojiStatus bool   `json:"channel_emoji_status"`
	Creator            bool   `json:"creator"`
	InstalledDate      *int   `json:"installed_date"`
}

type emojiPackJSON struct {
	Emoticon  string  `json:"emoticon"`
	Documents []int64 `json:"documents"`
}

type emojiInputSetJSON struct {
	Kind       string `json:"_"`
	ID         int64  `json:"id"`
	AccessHash int64  `json:"access_hash"`
	ShortName  string `json:"short_name"`
}

type emojiAttrJSON struct {
	Kind       string             `json:"_"`
	W          int                `json:"w"`
	H          int                `json:"h"`
	Alt        string             `json:"alt"`
	Mask       bool               `json:"mask"`
	FileName   string             `json:"file_name"`
	Stickerset *emojiInputSetJSON `json:"stickerset"`
}

type emojiDocJSON struct {
	ID            int64           `json:"id"`
	AccessHash    int64           `json:"access_hash"`
	FileReference emojiJSONBytes  `json:"file_reference"`
	Date          int             `json:"date"`
	MimeType      string          `json:"mime_type"`
	Size          int64           `json:"size"`
	DCID          int             `json:"dc_id"`
	Attributes    []emojiAttrJSON `json:"attributes"`
}

type emojiSetJSON struct {
	Set       emojiSetMetaJSON `json:"set"`
	Packs     []emojiPackJSON  `json:"packs"`
	Documents []emojiDocJSON   `json:"documents"`
}

type emojiAttr struct {
	kind          string
	w             int
	h             int
	alt           string
	mask          bool
	fileName      string
	setKind       string
	setID         int64
	setAccessHash int64
	setShortName  string
}

func (a emojiAttr) toTL() tg.DocumentAttributeClass {
	switch a.kind {
	case "DocumentAttributeImageSize":
		return &tg.DocumentAttributeImageSize{W: a.w, H: a.h}
	case "DocumentAttributeSticker":
		var set tg.InputStickerSetClass = &tg.InputStickerSetEmpty{}
		switch {
		case a.setKind == "InputStickerSetID" || a.setID != 0:
			set = &tg.InputStickerSetID{ID: a.setID, AccessHash: a.setAccessHash}
		case a.setKind == "InputStickerSetShortName" || a.setShortName != "":
			set = &tg.InputStickerSetShortName{ShortName: a.setShortName}
		}
		return &tg.DocumentAttributeSticker{
			Mask:       a.mask,
			Alt:        a.alt,
			Stickerset: set,
		}
	case "DocumentAttributeFilename":
		return &tg.DocumentAttributeFilename{FileName: a.fileName}
	case "DocumentAttributeAnimated":
		return &tg.DocumentAttributeAnimated{}
	}
	return nil
}

type emojiDoc struct {
	id         int64
	accessHash int64
	fileRef    []byte
	date       int
	mimeType   string
	size       int64
	dcID       int
	attrs      []emojiAttr
	path       string
}

func (e *emojiDoc) toTL() *tg.Document {
	attrs := make([]tg.DocumentAttributeClass, 0, len(e.attrs))
	for _, a := range e.attrs {
		if v := a.toTL(); v != nil {
			attrs = append(attrs, v)
		}
	}
	return &tg.Document{
		ID:            e.id,
		AccessHash:    e.accessHash,
		FileReference: currentFileReference(e.fileRef),
		Date:          e.date,
		MimeType:      e.mimeType,
		Size:          e.size,
		DCID:          serverDC, //follow server dc(单node)
		Attributes:    attrs,
	}
}

type emojiSet struct {
	meta  emojiSetMetaJSON
	packs []tg.StickerPack
	docs  []*emojiDoc
}

func (s *emojiSet) toTL() *tg.MessagesStickerSet {
	set := &tg.StickerSet{
		Archived:           s.meta.Archived,
		Official:           s.meta.Official,
		Masks:              s.meta.Masks,
		Emojis:             s.meta.Emojis,
		TextColor:          s.meta.TextColor,
		ChannelEmojiStatus: s.meta.ChannelEmojiStatus,
		Creator:            s.meta.Creator,
		ID:                 s.meta.ID,
		AccessHash:         s.meta.AccessHash,
		Title:              s.meta.Title,
		ShortName:          s.meta.ShortName,
		Count:              s.meta.Count,
		Hash:               s.meta.Hash,
	}
	if s.meta.InstalledDate != nil {
		set.InstalledDate = *s.meta.InstalledDate
	}
	docs := make([]tg.DocumentClass, 0, len(s.docs))
	for _, doc := range s.docs {
		docs = append(docs, doc.toTL())
	}
	return &tg.MessagesStickerSet{
		Set:       *set,
		Packs:     s.packs,
		Keywords:  []tg.StickerKeyword{},
		Documents: docs,
	}
}

type emojiSetCollection struct {
	byShort map[string]*emojiSet
	byID    map[int64]*emojiSet
	docs    map[int64]*emojiDoc
}

var (
	emojiSetsMu sync.RWMutex
	emojiSets   = &emojiSetCollection{
		byShort: make(map[string]*emojiSet),
		byID:    make(map[int64]*emojiSet),
		docs:    make(map[int64]*emojiDoc),
	}
)

// LoadEmojiSets reads the built-in animated emoji sticker sets from dir.
func LoadEmojiSets(dir string) error {
	return loadEmojiSets(dir, false)
}
func LoadDiceSets(dir string) error {
	return loadEmojiSets(dir, true)
}

func loadEmojiSets(dir string, merge bool) error {
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return fmt.Errorf("read emoji manifest: %w", err)
	}
	var manifest []emojiManifestEntry
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return fmt.Errorf("parse emoji manifest: %w", err)
	}
	next := &emojiSetCollection{
		byShort: make(map[string]*emojiSet),
		byID:    make(map[int64]*emojiSet),
		docs:    make(map[int64]*emojiDoc),
	}
	for _, entry := range manifest {
		name := strings.TrimSpace(entry.Name)
		if name == "" {
			continue
		}
		setDir := filepath.Join(dir, name)
		body, err := os.ReadFile(filepath.Join(setDir, "set.json"))
		if err != nil {
			return fmt.Errorf("read emoji set %s: %w", name, err)
		}
		var file emojiSetJSON
		if err := json.Unmarshal(body, &file); err != nil {
			return fmt.Errorf("parse emoji set %s: %w", name, err)
		}
		if file.Set.ID == 0 || file.Set.ShortName == "" {
			return fmt.Errorf("emoji set %s missing id or short_name", name)
		}
		set := &emojiSet{
			meta:  file.Set,
			packs: make([]tg.StickerPack, 0, len(file.Packs)),
			docs:  make([]*emojiDoc, 0, len(file.Documents)),
		}
		for _, pack := range file.Packs {
			set.packs = append(set.packs, tg.StickerPack{
				Emoticon:  pack.Emoticon,
				Documents: pack.Documents,
			})
		}
		for _, doc := range file.Documents {
			fileRef, err := base64.StdEncoding.DecodeString(doc.FileReference.Base64)
			if err != nil {
				return fmt.Errorf("emoji set %s doc %d file_reference: %w", name, doc.ID, err)
			}
			tgsPath := filepath.Join(setDir, "tgs", fmt.Sprintf("%d.tgs", doc.ID))
			info, err := os.Stat(tgsPath)
			if err != nil {
				return fmt.Errorf("emoji set %s doc %d tgs: %w", name, doc.ID, err)
			}
			if info.Size() != doc.Size {
				return fmt.Errorf("emoji set %s doc %d size %d != %d", name, doc.ID, info.Size(), doc.Size)
			}
			e := &emojiDoc{
				id:         doc.ID,
				accessHash: doc.AccessHash,
				fileRef:    fileRef,
				date:       doc.Date,
				mimeType:   doc.MimeType,
				size:       doc.Size,
				dcID:       doc.DCID,
				path:       tgsPath,
				attrs:      make([]emojiAttr, 0, len(doc.Attributes)),
			}
			for _, attr := range doc.Attributes {
				a := emojiAttr{
					kind:     attr.Kind,
					w:        attr.W,
					h:        attr.H,
					alt:      attr.Alt,
					mask:     attr.Mask,
					fileName: attr.FileName,
				}
				if attr.Stickerset != nil {
					a.setKind = attr.Stickerset.Kind
					a.setID = attr.Stickerset.ID
					a.setAccessHash = attr.Stickerset.AccessHash
					a.setShortName = attr.Stickerset.ShortName
				}
				e.attrs = append(e.attrs, a)
			}
			set.docs = append(set.docs, e)
			next.docs[e.id] = e
		}
		next.byShort[strings.ToLower(set.meta.ShortName)] = set
		next.byID[set.meta.ID] = set
	}
	emojiSetsMu.Lock()
	if merge {
		maps.Copy(emojiSets.byShort, next.byShort)
		maps.Copy(emojiSets.byID, next.byID)
		maps.Copy(emojiSets.docs, next.docs)
	} else {
		emojiSets = next
	}
	emojiSetsMu.Unlock()
	return nil
}

func findEmojiSet(input tg.InputStickerSetClass) *emojiSet {
	if input == nil {
		return nil
	}
	emojiSetsMu.RLock()
	defer emojiSetsMu.RUnlock()
	lookupShort := func(name string) *emojiSet {
		return emojiSets.byShort[strings.ToLower(strings.TrimSpace(name))]
	}
	switch v := input.(type) {
	case *tg.InputStickerSetAnimatedEmoji:
		return lookupShort("AnimatedEmojies")
	case *tg.InputStickerSetAnimatedEmojiAnimations:
		return lookupShort("EmojiAnimations")
	case *tg.InputStickerSetEmojiGenericAnimations:
		return lookupShort("EmojiGenericAnimations")
	case *tg.InputStickerSetDice:
		return lookupShort(diceStickerShortName(v.Emoticon))

	case *tg.InputStickerSetShortName:
		return lookupShort(v.ShortName)
	case *tg.InputStickerSetID:
		set := emojiSets.byID[v.ID]
		if set == nil || set.meta.AccessHash != v.AccessHash {
			return nil
		}
		return set
	}
	return nil
}

func lookupEmojiDocument(id int64) (*emojiDoc, bool) {
	emojiSetsMu.RLock()
	defer emojiSetsMu.RUnlock()
	doc, ok := emojiSets.docs[id]
	return doc, ok
}

func emojiInputDesc(input tg.InputStickerSetClass) string {
	switch v := input.(type) {
	case *tg.InputStickerSetAnimatedEmoji:
		return "animatedEmoji"
	case *tg.InputStickerSetAnimatedEmojiAnimations:
		return "animatedEmojiAnimations"
	case *tg.InputStickerSetEmojiGenericAnimations:
		return "emojiGenericAnimations"
	case *tg.InputStickerSetShortName:
		return "short:" + v.ShortName
	case *tg.InputStickerSetID:
		return fmt.Sprintf("id:%d", v.ID)
	case nil:
		return "nil"
	default:
		return fmt.Sprintf("%T", input)
	}
}

func registerEmojiSetHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymMessagesGetStickerSet, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		if _, err := requireUser(ctx); err != nil {
			return nil, err
		}
		req, ok := m.Obj().(*tg.MessagesGetStickerSetRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		input := emojiInputDesc(req.Stickerset)
		set := findEmojiSet(req.Stickerset)
		if set == nil {
			d.log.Debug("rpc: getStickerSet miss", "input", input, "hash", req.Hash)
			return nil, authErr(406, tg.ErrStickersetInvalid)
		}
		if req.Hash != 0 && req.Hash == set.meta.Hash {
			d.log.Debug("rpc: getStickerSet notModified", "input", input,
				"short", set.meta.ShortName, "hash", req.Hash,
				"docs", len(set.docs), "packs", len(set.packs))
			return &tg.MessagesStickerSetNotModified{}, nil
		}
		d.log.Debug("rpc: getStickerSet hit", "input", input,
			"short", set.meta.ShortName, "hash", req.Hash,
			"docs", len(set.docs), "packs", len(set.packs))
		return set.toTL(), nil
	}); err != nil {
		d.log.Warn("rpc: register getStickerSet", "err", err)
	}
}

func (d *Dispatcher) serveEmojiDocumentFile(loc *tg.InputDocumentFileLocation, doc *emojiDoc, offset int64, limit int) (tg.UploadFileClass, error) {
	if loc.ThumbSize != "" {
		d.log.Debug("rpc: emoji tgs reject", "doc", doc.id, "err", "thumb")
		return nil, authErr(400, "LOCATION_INVALID")
	}
	if loc.AccessHash != doc.accessHash {
		d.log.Debug("rpc: emoji tgs reject", "doc", doc.id, "err", "access_hash")
		return nil, authErr(400, "FILE_ID_INVALID")
	}
	if err := checkFileReference(doc.fileRef, loc.FileReference); err != nil {
		d.log.Debug("rpc: emoji tgs reject", "doc", doc.id, "err", "file_reference")
		return nil, err
	}
	data, err := os.ReadFile(doc.path)
	if err != nil {
		d.log.Warn("rpc: read emoji tgs", "doc", doc.id, "err", err)
		return nil, authErr(500, "INTERNAL")
	}
	if offset < 0 || offset > int64(len(data)) {
		d.log.Debug("rpc: emoji tgs reject", "doc", doc.id, "offset", offset, "err", "offset")
		return nil, authErr(400, "OFFSET_INVALID")
	}
	end := int64(len(data))
	if limit >= 0 && int64(limit) < end-offset {
		end = offset + int64(limit)
	}
	chunk := data[offset:end]
	d.log.Debug("rpc: emoji tgs served", "doc", doc.id,
		"offset", offset, "limit", limit, "bytes", len(chunk), "total", len(data))
	return &tg.UploadFile{
		Type:  &tg.StorageFileUnknown{},
		Mtime: doc.date,
		Bytes: chunk,
	}, nil
}

func diceStickerShortName(emoji string) string {
	switch strings.ReplaceAll(emoji, "\ufe0f", "") {
	case "\U0001f3b2":
		return "AnimatedDice2"
	case "\U0001f3af":
		return "AnimatedDart"
	case "\U0001f3b3":
		return "AnimatedBowling"
	case "\u26bd":
		return "AnimatedPenalty"
	case "\U0001f3c0":
		return "AnimatedBasketball"
	case "\U0001f3b0":
		return "SlotMachineAnimated"
	default:
		return ""
	}
}
