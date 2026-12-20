package rpc

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/media"
)

const (
	maxAvatarVideoBytes   = 10 << 20
	avatarVideoSizeType   = "u"
	avatarVideoSide       = 640
	contactVideoPhotoKind = "contact_video"
)

type avatarUploadRequest interface {
	GetFile() (tg.InputFileClass, bool)
	GetVideo() (tg.InputFileClass, bool)
	GetVideoStartTs() (float64, bool)
	GetVideoEmojiMarkup() (tg.VideoSizeClass, bool)
}

type avatarVideoSpec struct {
	videoStartTs float64
	markup       *media.Size
}

type avatarUploadSelection struct {
	file            tg.InputFileClass
	hasFile         bool
	video           tg.InputFileClass
	hasVideo        bool
	videoStartTs    float64
	hasVideoStartTs bool
	markup          tg.VideoSizeClass
	hasMarkup       bool
	spec            avatarVideoSpec
}

func (s *avatarUploadSelection) hasMedia() bool {
	return s != nil && (s.hasFile || s.hasVideo || s.hasMarkup)
}

func parseAvatarUploadRequest(req avatarUploadRequest) (*avatarUploadSelection, error) {
	sel := &avatarUploadSelection{}
	sel.file, sel.hasFile = req.GetFile()
	sel.video, sel.hasVideo = req.GetVideo()
	sel.videoStartTs, sel.hasVideoStartTs = req.GetVideoStartTs()
	sel.markup, sel.hasMarkup = req.GetVideoEmojiMarkup()

	if sel.hasFile && sel.file == nil {
		return nil, authErr(400, "PHOTO_INVALID")
	}
	if sel.hasVideo && sel.video == nil {
		return nil, authErr(400, "PHOTO_INVALID")
	}
	if sel.hasMarkup && sel.markup == nil {
		return nil, authErr(400, "PHOTO_INVALID")
	}
	if sel.hasFile && (sel.hasVideo || sel.hasMarkup) {
		return nil, authErr(400, "PHOTO_INVALID")
	}
	if sel.hasVideoStartTs && !sel.hasVideo {
		return nil, authErr(400, "PHOTO_INVALID")
	}
	if sel.hasVideoStartTs && (math.IsNaN(sel.videoStartTs) || math.IsInf(sel.videoStartTs, 0) || sel.videoStartTs < 0) {
		return nil, authErr(400, "PHOTO_INVALID")
	}
	if sel.hasMarkup {
		markup, err := parseAvatarVideoMarkup(sel.markup)
		if err != nil {
			return nil, authErr(400, "PHOTO_INVALID")
		}
		sel.spec.markup = markup
	}
	if sel.hasVideo {
		sel.spec.videoStartTs = sel.videoStartTs
	}
	return sel, nil
}

var errInvalidAvatarMarkup = errors.New("rpc: invalid avatar video markup")

func parseAvatarVideoMarkup(in tg.VideoSizeClass) (*media.Size, error) {
	switch v := in.(type) {
	case *tg.VideoSizeEmojiMarkup:
		if v == nil || v.EmojiID == 0 {
			return nil, errInvalidAvatarMarkup
		}
		colors, err := validateAvatarBackgroundColors(v.BackgroundColors)
		if err != nil {
			return nil, err
		}
		return &media.Size{
			Kind:             media.SizeKindVideoEmojiMarkup,
			EmojiID:          v.EmojiID,
			BackgroundColors: colors,
		}, nil
	case *tg.VideoSizeStickerMarkup:
		if v == nil || v.StickerID == 0 {
			return nil, errInvalidAvatarMarkup
		}
		colors, err := validateAvatarBackgroundColors(v.BackgroundColors)
		if err != nil {
			return nil, err
		}
		size := &media.Size{
			Kind:             media.SizeKindVideoStickerMarkup,
			StickerID:        v.StickerID,
			BackgroundColors: colors,
		}
		if err := fillAvatarStickerSet(size, v.Stickerset); err != nil {
			return nil, err
		}
		return size, nil
	default:
		return nil, errInvalidAvatarMarkup
	}
}

func validateAvatarBackgroundColors(colors []int) ([]int, error) {
	if len(colors) == 0 || len(colors) > 4 {
		return nil, errInvalidAvatarMarkup
	}
	out := make([]int, len(colors))
	for i, c := range colors {
		if c < 0 || c > 0xffffff {
			return nil, errInvalidAvatarMarkup
		}
		out[i] = c
	}
	return out, nil
}

func fillAvatarStickerSet(size *media.Size, in tg.InputStickerSetClass) error {
	switch s := in.(type) {
	case *tg.InputStickerSetID:
		if s == nil || s.ID == 0 {
			return errInvalidAvatarMarkup
		}
		size.StickerSetID = s.ID
		size.StickerSetAccessHash = s.AccessHash
	case *tg.InputStickerSetShortName:
		if s == nil || strings.TrimSpace(s.ShortName) == "" {
			return errInvalidAvatarMarkup
		}
		size.StickerSetShortName = s.ShortName
	case *tg.InputStickerSetAnimatedEmoji:
		size.StickerSetSystemKey = "animated_emoji"
	case *tg.InputStickerSetAnimatedEmojiAnimations:
		size.StickerSetSystemKey = "animated_emoji_animations"
	case *tg.InputStickerSetEmojiGenericAnimations:
		size.StickerSetSystemKey = "emoji_generic_animations"
	case *tg.InputStickerSetEmojiDefaultStatuses:
		size.StickerSetSystemKey = "emoji_default_statuses"
	case *tg.InputStickerSetEmojiDefaultTopicIcons:
		size.StickerSetSystemKey = "emoji_default_topic_icons"
	case *tg.InputStickerSetPremiumGifts:
		size.StickerSetSystemKey = "premium_gifts"
	default:
		return errInvalidAvatarMarkup
	}
	return nil
}

func avatarInputFileRef(in tg.InputFileClass) (clientID int64, parts int, checksum string, ok bool) {
	switch f := in.(type) {
	case *tg.InputFile:
		if f == nil {
			return 0, 0, "", false
		}
		return f.ID, f.Parts, f.MD5Checksum, true
	case *tg.InputFileBig:
		if f == nil {
			return 0, 0, "", false
		}
		return f.ID, f.Parts, "", true
	default:
		return 0, 0, "", false
	}
}

type avatarFrameExtractor interface {
	ExtractAvatar(ctx context.Context, data []byte, mimeType string) ([]byte, error)
}

type avatarVideoProber interface {
	Probe(ctx context.Context, data []byte, mimeType string) (int, int, bool)
}

func (d *Dispatcher) avatarVideoStill(ctx context.Context, video []byte, colors []int) []byte {
	if d.thumbnailer != nil && len(video) > 0 && len(video) <= media.ThumbnailMaxInputBytes {
		var frame []byte
		var err error
		if extractor, ok := d.thumbnailer.(avatarFrameExtractor); ok {
			frame, err = extractor.ExtractAvatar(ctx, video, "video/mp4")
		} else {
			frame, err = d.thumbnailer.Extract(ctx, video, "video/mp4")
		}
		if err == nil && len(frame) > 0 {
			if _, _, ok := media.Dimensions(frame); ok {
				return frame
			}
		}
	}
	return media.GenerateAvatarStill(colors)
}

func (d *Dispatcher) avatarVideoDimensions(ctx context.Context, video []byte) (int, int) {
	if prober, ok := d.thumbnailer.(avatarVideoProber); ok {
		if w, h, ok := prober.Probe(ctx, video, "video/mp4"); ok && w > 0 && h > 0 {
			return w, h
		}
	}
	return avatarVideoSide, avatarVideoSide
}

func (d *Dispatcher) writeVideoAvatarBlobs(ctx context.Context, ms *media.Store, photoID int64, video []byte, spec avatarVideoSpec) ([]media.Size, []byte, error) {
	colors := []int(nil)
	if spec.markup != nil {
		colors = spec.markup.BackgroundColors
	}
	still := d.avatarVideoStill(ctx, video, colors)
	staticSizes, thumb, err := ms.WritePhoto(ctx, photoID, still)
	if err != nil {
		return nil, nil, err
	}
	cleanup := func() {
		ms.DeletePhoto(photoID, nil)
		_ = ms.DeleteBlob(ctx, media.PhotoKey(photoID, avatarVideoSizeType))
	}
	if err := ms.WritePhotoPart(ctx, photoID, avatarVideoSizeType, video); err != nil {
		cleanup()
		return nil, nil, err
	}
	videoW, videoH := d.avatarVideoDimensions(ctx, video)
	sizes := make([]media.Size, 0, len(staticSizes)+2)
	sizes = append(sizes, staticSizes...)
	sizes = append(sizes, media.Size{
		Type:         avatarVideoSizeType,
		W:            videoW,
		H:            videoH,
		Size:         len(video),
		Kind:         media.SizeKindVideo,
		VideoStartTs: spec.videoStartTs,
	})
	if spec.markup != nil {
		sizes = append(sizes, *spec.markup)
	}
	return sizes, thumb, nil
}

func writeMarkupAvatarBlobs(ctx context.Context, ms *media.Store, photoID int64, markup media.Size) ([]media.Size, []byte, error) {
	still := media.GenerateAvatarStill(markup.BackgroundColors)
	staticSizes, thumb, err := ms.WritePhoto(ctx, photoID, still)
	if err != nil {
		return nil, nil, err
	}
	sizes := make([]media.Size, 0, len(staticSizes)+1)
	sizes = append(sizes, staticSizes...)
	sizes = append(sizes, markup)
	return sizes, thumb, nil
}

func avatarSizeDims(sizes []media.Size) (int, int) {
	for _, size := range sizes {
		if size.Kind == media.SizeKindVideo && size.W > 0 && size.H > 0 {
			return size.W, size.H
		}
	}
	return avatarVideoSide, avatarVideoSide
}

func avatarVideoIntentHash(kind string, userID, fileID int64, parts int, spec avatarVideoSpec) []byte {
	payload, _ := json.Marshal(struct {
		Kind         string      `json:"kind"`
		Owner        int64       `json:"owner"`
		FileID       int64       `json:"file_id"`
		Parts        int         `json:"parts"`
		VideoStartTs float64     `json:"video_start_ts"`
		Markup       *media.Size `json:"markup,omitempty"`
	}{kind, userID, fileID, parts, spec.videoStartTs, spec.markup})
	sum := sha256.Sum256(payload)
	return sum[:]
}

func (d *Dispatcher) deleteAvatarPhotoBlobs(ctx context.Context, ms *media.Store, photoID int64, sizesJSON []byte) {
	if len(sizesJSON) > 0 {
		ms.DeletePhoto(photoID, sizesJSON)
		return
	}
	ms.DeletePhoto(photoID, nil)
	_ = ms.DeleteBlob(ctx, media.PhotoKey(photoID, avatarVideoSizeType))
}

func (d *Dispatcher) createSelfVideoAvatarFromUpload(ctx context.Context, st *database.Store, userID int64, sel *avatarUploadSelection) (*database.Photo, error) {
	clientID, parts, checksum, ok := avatarInputFileRef(sel.video)
	if !ok {
		return nil, authErr(400, "PHOTO_INVALID")
	}
	if parts <= 0 || parts > maxFileParts {
		return nil, authErr(400, "FILE_PARTS_INVALID")
	}
	up, err := st.GetUpload(ctx, userID, clientID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, authErr(400, "PHOTO_FILE_MISSING")
	}
	if err != nil {
		return nil, err
	}
	if up.Status != 0 {
		return nil, authErr(400, "PHOTO_FILE_MISSING")
	}
	if up.Parts > 0 && up.Parts != parts {
		return nil, authErr(400, "FILE_PARTS_INVALID")
	}
	ms, err := d.mediaStore()
	if err != nil {
		return nil, err
	}
	data, err := ms.Commit(ctx, userID, clientID, parts, maxAvatarVideoBytes)
	if errors.Is(err, media.ErrParts) {
		return nil, authErr(400, "FILE_PARTS_INVALID")
	}
	if errors.Is(err, media.ErrTooLarge) {
		return nil, authErr(400, "PHOTO_INVALID")
	}
	if err != nil {
		return nil, err
	}
	if len(data) == 0 {
		return nil, authErr(400, "PHOTO_INVALID")
	}
	sum := md5.Sum(data)
	sumHex := hex.EncodeToString(sum[:])
	if checksum != "" && !strings.EqualFold(checksum, sumHex) {
		return nil, authErr(400, "MD5_CHECKSUM_INVALID")
	}
	accessHash, fileRef, err := photoSecrets()
	if err != nil {
		return nil, err
	}
	var p *database.Photo
	for attempt := 0; attempt < 3 && p == nil; attempt++ {
		photoID, err := randomPhotoID()
		if err != nil {
			return nil, err
		}
		sizes, thumb, err := d.writeVideoAvatarBlobs(ctx, ms, photoID, data, sel.spec)
		if err != nil {
			return nil, mediaStoreError(err)
		}
		sizesJSON, err := json.Marshal(sizes)
		if err != nil {
			d.deleteAvatarPhotoBlobs(ctx, ms, photoID, nil)
			return nil, err
		}
		videoW, videoH := avatarSizeDims(sizes)
		p, err = st.CreatePhotoFromUpload(ctx, photoID, userID, clientID, parts, int64(len(data)), sumHex,
			accessHash, fileRef, int(time.Now().Unix()), photoDC, videoW, videoH, sizesJSON, thumb)
		if errors.Is(err, database.ErrPhotoIDConflict) {
			d.deleteAvatarPhotoBlobs(ctx, ms, photoID, sizesJSON)
			p = nil
			continue
		}
		if errors.Is(err, database.ErrUploadNotFound) {
			d.deleteAvatarPhotoBlobs(ctx, ms, photoID, sizesJSON)
			return nil, authErr(400, "PHOTO_FILE_MISSING")
		}
		if err != nil {
			d.deleteAvatarPhotoBlobs(ctx, ms, photoID, sizesJSON)
			return nil, err
		}
	}
	if p == nil {
		return nil, authErr(500, "INTERNAL")
	}
	mediaStats.photosCreated.Add(1)
	return p, nil
}

func (d *Dispatcher) createSelfMarkupAvatar(ctx context.Context, st *database.Store, userID int64, markup media.Size) (*database.Photo, error) {
	ms, err := d.mediaStore()
	if err != nil {
		return nil, err
	}
	accessHash, fileRef, err := photoSecrets()
	if err != nil {
		return nil, err
	}
	photoID, err := randomPhotoID()
	if err != nil {
		return nil, err
	}
	sizes, thumb, err := writeMarkupAvatarBlobs(ctx, ms, photoID, markup)
	if err != nil {
		return nil, mediaStoreError(err)
	}
	sizesJSON, err := json.Marshal(sizes)
	if err != nil {
		d.deleteAvatarPhotoBlobs(ctx, ms, photoID, nil)
		return nil, err
	}
	p := &database.Photo{
		ID: photoID, OwnerID: userID, FileID: photoID, AccessHash: accessHash, FileReference: fileRef,
		Date: int(time.Now().Unix()), DCID: photoDC, Width: avatarVideoSide, Height: avatarVideoSide,
		Size: int64(len(thumb)), Sizes: sizesJSON, Thumb: thumb,
	}
	if err := st.CreateMessagePhoto(ctx, p); err != nil {
		d.deleteAvatarPhotoBlobs(ctx, ms, photoID, sizesJSON)
		return nil, err
	}
	current, err := st.SetProfilePhoto(ctx, userID, photoID, accessHash)
	if err != nil {
		_ = st.SoftDeletePhoto(ctx, photoID)
		d.deleteAvatarPhotoBlobs(ctx, ms, photoID, sizesJSON)
		return nil, err
	}
	mediaStats.photosCreated.Add(1)
	return current, nil
}

func (d *Dispatcher) createContactVideoAvatarFromUpload(ctx context.Context, st *database.Store, userID int64, sel *avatarUploadSelection) (*database.Photo, error) {
	fileID, parts, _, ok := avatarInputFileRef(sel.video)
	if !ok {
		return nil, authErr(400, "PHOTO_INVALID")
	}
	if parts <= 0 || parts > maxFileParts {
		return nil, authErr(400, "FILE_PARTS_INVALID")
	}
	intent := avatarVideoIntentHash(contactVideoPhotoKind, userID, fileID, parts, sel.spec)
	if p, ok, err := d.replayPhotoReceiptKind(ctx, st, userID, fileID, contactVideoPhotoKind, intent); err != nil || ok {
		return p, err
	}
	ms, err := d.mediaStore()
	if err != nil {
		return nil, err
	}
	data, err := readUploadBytes(ctx, ms, userID, fileID, parts, maxAvatarVideoBytes)
	if errors.Is(err, media.ErrParts) {
		return nil, authErr(400, "FILE_PARTS_INVALID")
	}
	if errors.Is(err, media.ErrTooLarge) {
		return nil, authErr(400, "PHOTO_INVALID")
	}
	if err != nil {
		return nil, err
	}
	if len(data) == 0 {
		return nil, authErr(400, "PHOTO_INVALID")
	}
	accessHash, fileRef, err := photoSecrets()
	if err != nil {
		return nil, err
	}
	photoID, err := randomPhotoID()
	if err != nil {
		return nil, err
	}
	sizes, thumb, err := d.writeVideoAvatarBlobs(ctx, ms, photoID, data, sel.spec)
	if err != nil {
		return nil, mediaStoreError(err)
	}
	sizesJSON, err := json.Marshal(sizes)
	if err != nil {
		d.deleteAvatarPhotoBlobs(ctx, ms, photoID, nil)
		return nil, err
	}
	videoW, videoH := avatarSizeDims(sizes)
	p := &database.Photo{
		ID: photoID, OwnerID: userID, AccessHash: accessHash, FileReference: fileRef,
		Date: int(time.Now().Unix()), DCID: photoDC, Width: videoW, Height: videoH,
		Size: int64(len(data)), Sizes: sizesJSON, Thumb: thumb,
	}
	if err := st.CreateMessagePhoto(ctx, p); err != nil {
		d.deleteAvatarPhotoBlobs(ctx, ms, photoID, sizesJSON)
		return nil, err
	}
	mediaStats.photosCreated.Add(1)
	winner, created, err := st.PutUploadReceipt(ctx, database.UploadReceipt{
		OwnerID: userID, FileID: fileID, Kind: contactVideoPhotoKind, IntentHash: intent, MediaID: photoID,
	})
	if err != nil {
		d.discardPhoto(ctx, st, ms, photoID, sizesJSON)
		return nil, err
	}
	if !created {
		d.discardPhoto(ctx, st, ms, photoID, sizesJSON)
		if !bytes.Equal(winner.IntentHash, intent) {
			return nil, authErr(400, "FILE_PARTS_INVALID")
		}
		existing, err := st.GetLivePhoto(ctx, winner.MediaID)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, authErr(500, "INTERNAL")
		}
		if err != nil {
			return nil, err
		}
		p = existing
	}
	d.cleanupUpload(ctx, st, ms, userID, fileID)
	return p, nil
}

func (d *Dispatcher) createContactMarkupAvatar(ctx context.Context, st *database.Store, userID int64, markup media.Size) (*database.Photo, error) {
	ms, err := d.mediaStore()
	if err != nil {
		return nil, err
	}
	accessHash, fileRef, err := photoSecrets()
	if err != nil {
		return nil, err
	}
	photoID, err := randomPhotoID()
	if err != nil {
		return nil, err
	}
	sizes, thumb, err := writeMarkupAvatarBlobs(ctx, ms, photoID, markup)
	if err != nil {
		return nil, mediaStoreError(err)
	}
	sizesJSON, err := json.Marshal(sizes)
	if err != nil {
		d.deleteAvatarPhotoBlobs(ctx, ms, photoID, nil)
		return nil, err
	}
	p := &database.Photo{
		ID: photoID, OwnerID: userID, AccessHash: accessHash, FileReference: fileRef,
		Date: int(time.Now().Unix()), DCID: photoDC, Width: avatarVideoSide, Height: avatarVideoSide,
		Size: int64(len(thumb)), Sizes: sizesJSON, Thumb: thumb,
	}
	if err := st.CreateMessagePhoto(ctx, p); err != nil {
		d.deleteAvatarPhotoBlobs(ctx, ms, photoID, sizesJSON)
		return nil, err
	}
	mediaStats.photosCreated.Add(1)
	return p, nil
}
