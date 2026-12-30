package rpc

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/media"
)

type uploadedRef struct {
	FileID int64
	Parts  int
}

type documentSpec struct {
	MimeType     string
	Attributes   []database.DocumentAttribute
	Thumb        *uploadedRef
	ForceFile    bool
	NosoundVideo bool
	MaxBytes     int64
}

func (d *Dispatcher) createPhotoFromUpload(ctx context.Context, st *database.Store, userID, fileID int64, parts int) (*database.Photo, error) {
	if parts <= 0 || parts > maxFileParts {
		return nil, authErr(400, "FILE_PARTS_INVALID")
	}
	intent := photoIntentHash(userID, fileID, parts)
	if p, ok, err := d.replayPhotoReceipt(ctx, st, userID, fileID, intent); err != nil {
		return nil, err
	} else if ok {
		return p, nil
	}
	ms, err := d.mediaStore()
	if err != nil {
		return nil, err
	}
	data, err := readUploadBytes(ctx, ms, userID, fileID, parts, maxPhotoBytes)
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
	if _, _, ok := media.Dimensions(data); !ok {
		return nil, authErr(400, "PHOTO_INVALID")
	}
	if w, h, _ := media.Dimensions(data); int64(w)*int64(h) > maxPhotoPixels {
		return nil, authErr(400, "PHOTO_INVALID")
	}
	photoID, err := randomPhotoID()
	if err != nil {
		return nil, err
	}
	accessHash, fileRef, err := photoSecrets()
	if err != nil {
		return nil, err
	}
	sizes, thumb, err := ms.WriteMessagePhoto(ctx, photoID, data)
	if err != nil {
		return nil, mediaStoreError(err)
	}
	sizesJSON, err := json.Marshal(sizes)
	if err != nil {
		ms.DeletePhoto(photoID, nil)
		return nil, err
	}
	original := sizes[len(sizes)-1]
	p := &database.Photo{
		ID: photoID, OwnerID: userID, AccessHash: accessHash, FileReference: fileRef,
		Date: int(time.Now().Unix()), DCID: photoDC, Width: original.W, Height: original.H,
		Size: int64(len(data)), Sizes: sizesJSON, Thumb: thumb,
	}
	if err := st.CreateMessagePhoto(ctx, p); err != nil {
		ms.DeletePhoto(photoID, sizesJSON)
		return nil, err
	}
	mediaStats.photosCreated.Add(1)
	winner, created, err := st.PutUploadReceipt(ctx, database.UploadReceipt{
		OwnerID: userID, FileID: fileID, Kind: database.MediaKindPhoto, IntentHash: intent, MediaID: photoID,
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

const (
	contactPhotoKind = "contact_photo"
	groupPhotoKind   = "group_photo"
)

func (d *Dispatcher) createContactPhotoFromUpload(ctx context.Context, st *database.Store, userID, fileID int64, parts int) (*database.Photo, error) {
	return d.createAvatarPhotoFromUpload(ctx, st, userID, userID, fileID, parts, contactPhotoKind)
}

// groupPhotoReceiptKind scopes the upload receipt to one group so the same
// uploaded file can be used as the avatar of several groups without the
// per-owner intent hashes colliding on a shared receipt key.
func groupPhotoReceiptKind(ownerID int64) string {
	if ownerID < 0 {
		ownerID = -ownerID
	}
	return "gp_" + strconv.FormatInt(ownerID, 16)
}

func (d *Dispatcher) createAvatarPhotoFromUpload(ctx context.Context, st *database.Store, uploaderID, ownerID, fileID int64, parts int, kind string) (*database.Photo, error) {
	if parts <= 0 || parts > maxFileParts {
		return nil, authErr(400, "FILE_PARTS_INVALID")
	}
	receiptKind := kind
	if kind == groupPhotoKind {
		receiptKind = groupPhotoReceiptKind(ownerID)
	}
	intent := avatarPhotoIntentHash(kind, ownerID, fileID, parts)
	if p, ok, err := d.replayPhotoReceiptKind(ctx, st, uploaderID, fileID, receiptKind, intent); err != nil {
		return nil, err
	} else if ok {
		return p, nil
	}
	ms, err := d.mediaStore()
	if err != nil {
		return nil, err
	}
	data, err := readUploadBytes(ctx, ms, uploaderID, fileID, parts, maxPhotoBytes)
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
	p, err := d.storeAvatarPhoto(ctx, st, ms, ownerID, data)
	if err != nil {
		return nil, err
	}
	winner, created, err := st.PutUploadReceipt(ctx, database.UploadReceipt{
		OwnerID: uploaderID, FileID: fileID, Kind: receiptKind, IntentHash: intent, MediaID: p.ID,
	})
	if err != nil {
		d.discardPhoto(ctx, st, ms, p.ID, p.Sizes)
		return nil, err
	}
	if !created {
		d.discardPhoto(ctx, st, ms, p.ID, p.Sizes)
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
	// Group avatars keep the upload parts until the periodic upload expiry so
	// the same uploaded file can be reused as another group's avatar.
	if kind != groupPhotoKind {
		d.cleanupUpload(ctx, st, ms, uploaderID, fileID)
	}
	return p, nil
}

func (d *Dispatcher) storeAvatarPhoto(ctx context.Context, st *database.Store, ms *media.Store, ownerID int64, data []byte) (*database.Photo, error) {
	w, h, ok := media.Dimensions(data)
	if !ok || int64(w)*int64(h) > maxPhotoPixels {
		return nil, authErr(400, "PHOTO_INVALID")
	}
	photoID, err := randomPhotoID()
	if err != nil {
		return nil, err
	}
	accessHash, fileRef, err := photoSecrets()
	if err != nil {
		return nil, err
	}
	sizes, thumb, err := ms.WritePhoto(ctx, photoID, data)
	if err != nil {
		return nil, mediaStoreError(err)
	}
	sizesJSON, err := json.Marshal(sizes)
	if err != nil {
		ms.DeletePhoto(photoID, nil)
		return nil, err
	}
	original := sizes[len(sizes)-1]
	p := &database.Photo{
		ID: photoID, OwnerID: ownerID, AccessHash: accessHash, FileReference: fileRef,
		Date: int(time.Now().Unix()), DCID: photoDC, Width: original.W, Height: original.H,
		Size: int64(len(data)), Sizes: sizesJSON, Thumb: thumb,
	}
	if err := st.CreateMessagePhoto(ctx, p); err != nil {
		ms.DeletePhoto(photoID, sizesJSON)
		return nil, err
	}
	mediaStats.photosCreated.Add(1)
	return p, nil
}

func (d *Dispatcher) createDocumentFromUpload(ctx context.Context, st *database.Store, userID, fileID int64, parts int, spec documentSpec) (*database.Document, error) {
	if parts <= 0 || parts > maxFileParts {
		return nil, authErr(400, "FILE_PARTS_INVALID")
	}
	if spec.MimeType == "" {
		spec.MimeType = "application/octet-stream"
	}
	if len(spec.MimeType) > 128 || isRenderableMime(spec.MimeType) {
		spec.MimeType = "application/octet-stream"
	}
	intent := documentIntentHash(userID, fileID, parts, spec)
	if doc, ok, err := d.replayDocumentReceipt(ctx, st, userID, fileID, intent); err != nil {
		return nil, err
	} else if ok {
		return doc, nil
	}
	ms, err := d.mediaStore()
	if err != nil {
		return nil, err
	}
	rc, size, err := ms.Assemble(ctx, userID, fileID, parts)
	if errors.Is(err, media.ErrParts) {
		return nil, authErr(400, "FILE_PARTS_INVALID")
	}
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	if size <= 0 {
		return nil, authErr(400, "DOCUMENT_INVALID")
	}
	if size > maxFileBytes {
		return nil, authErr(400, "MEDIA_INVALID")
	}
	if spec.MaxBytes > 0 && size > spec.MaxBytes {
		return nil, authErr(400, "FILE_PARTS_INVALID")
	}
	docID, err := randomPhotoID()
	if err != nil {
		return nil, err
	}
	accessHash, fileRef, err := documentSecrets()
	if err != nil {
		return nil, err
	}
	locationKey := fmt.Sprintf("doc:%d", docID)
	if err := ms.WriteBlob(ctx, locationKey, rc, size); err != nil {
		return nil, mediaStoreError(err)
	}
	objectKey := locationKey
	cleanupBlobs := func() {
		_ = ms.DeleteBlob(ctx, objectKey)
		if objectKey != locationKey {
			_ = ms.DeleteBlob(ctx, locationKey)
		}
	}
	if strings.EqualFold(strings.TrimSpace(spec.MimeType), "image/gif") && !spec.ForceFile {
		video, err := d.transcodeGIF(ctx, ms, locationKey, size)
		if err != nil {
			cleanupBlobs()
			d.log.Warn("media: gif transcode failed", "doc", docID, "err", err)
			if errors.Is(err, media.ErrStorageFull) {
				return nil, authErr(500, "INTERNAL")
			}
			return nil, authErr(400, "MEDIA_INVALID")
		}
		size = int64(len(video.Data))
		spec.MimeType = "video/mp4"
		spec.Attributes = gifVideoAttributes(spec.Attributes, video, spec.NosoundVideo)
		mediaStats.gifsTranscoded.Add(1)
	}
	if isVideoMime(spec.MimeType) {
		if newKey, changed, err := ms.FaststartBlob(ctx, objectKey, size, spec.MimeType); err != nil {
			d.log.Warn("media: faststart failed", "doc", docID, "err", err)
		} else if changed {
			objectKey = newKey
			mediaStats.faststartApplied.Add(1)
		}
	}
	if shouldProbeSilentVideo(spec) {
		if hasVideo, hasAudio, ok := ms.MP4TrackKinds(ctx, objectKey, size); ok && hasVideo && !hasAudio {
			spec.Attributes = markSilentVideo(spec.Attributes)
		}
	}
	if err := st.PutFileBlob(ctx, database.FileBlob{
		LocationKey: locationKey, Backend: ms.BackendName(), ObjectKey: objectKey,
		Size: size, MimeType: spec.MimeType,
	}); err != nil {
		cleanupBlobs()
		return nil, err
	}
	d.blobs.invalidate(locationKey)
	if objectKey != locationKey {
		_ = ms.DeleteBlob(ctx, locationKey)
	}
	var thumbs []database.PhotoSize
	if spec.Thumb != nil {
		thumbs = append(thumbs, d.materializeThumb(ctx, st, ms, userID, docID, *spec.Thumb)...)
	}
	if len(thumbs) == 0 && d.thumbnailer != nil && isVideoMime(spec.MimeType) && size <= media.ThumbnailMaxInputBytes {
		if frame := d.extractVideoThumb(ctx, ms, objectKey, size, spec.MimeType); len(frame) > 0 {
			thumbKey := fmt.Sprintf("doc:%d:m", docID)
			if err := ms.WriteBlob(ctx, thumbKey, bytes.NewReader(frame), int64(len(frame))); err == nil {
				_ = st.PutFileBlob(ctx, database.FileBlob{
					LocationKey: thumbKey, Backend: ms.BackendName(), ObjectKey: thumbKey,
					Size: int64(len(frame)), MimeType: "image/jpeg",
				})
				d.blobs.invalidate(thumbKey)
				w, h, _ := media.Dimensions(frame)
				thumbs = append(thumbs, database.PhotoSize{Kind: database.PhotoSizeKindDefault, Type: "m", W: w, H: h, Size: len(frame)})
			}
		}
	}
	if strings.EqualFold(strings.TrimSpace(spec.MimeType), "application/x-tgsticker") {
		spec.Attributes = normalizeTGSAttributes(spec.Attributes)
		if len(thumbs) == 0 {
			thumbs = append(thumbs, database.PhotoSize{Kind: database.PhotoSizeKindPath, Type: "j", Bytes: []byte{0x00, 0x80}})
		}
	}
	doc := &database.Document{
		ID: docID, OwnerID: userID, AccessHash: accessHash, FileReference: fileRef,
		Date: int(time.Now().Unix()), DCID: serverDC, MimeType: spec.MimeType,
		Size: size, Attributes: spec.Attributes, Thumbs: thumbs,
	}
	if err := st.CreateDocument(ctx, doc); err != nil {
		cleanupBlobs()
		_ = st.DeleteFileBlob(ctx, locationKey)
		for _, thumb := range thumbs {
			_ = ms.DeleteBlob(ctx, fmt.Sprintf("doc:%d:%s", docID, thumb.Type))
			_ = st.DeleteFileBlob(ctx, fmt.Sprintf("doc:%d:%s", docID, thumb.Type))
		}
		return nil, err
	}
	mediaStats.documentsCreated.Add(1)
	winner, created, err := st.PutUploadReceipt(ctx, database.UploadReceipt{
		OwnerID: userID, FileID: fileID, Kind: database.MediaKindDocument, IntentHash: intent, MediaID: docID,
	})
	if err != nil {
		d.discardDocument(ctx, st, ms, doc, objectKey)
		return nil, err
	}
	if !created {
		d.discardDocument(ctx, st, ms, doc, objectKey)
		if !bytes.Equal(winner.IntentHash, intent) {
			return nil, authErr(400, "FILE_PARTS_INVALID")
		}
		existing, err := st.GetDocument(ctx, winner.MediaID)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, authErr(500, "INTERNAL")
		}
		if err != nil {
			return nil, err
		}
		doc = existing
	}
	d.cleanupUpload(ctx, st, ms, userID, fileID)
	return doc, nil
}

func (d *Dispatcher) materializeThumb(ctx context.Context, st *database.Store, ms *media.Store, userID, docID int64, ref uploadedRef) []database.PhotoSize {
	data, err := readUploadBytes(ctx, ms, userID, ref.FileID, ref.Parts, maxPhotoBytes)
	d.cleanupUpload(ctx, st, ms, userID, ref.FileID)
	if err != nil || len(data) == 0 {
		return nil
	}
	w, h, _ := media.Dimensions(data)
	key := fmt.Sprintf("doc:%d:m", docID)
	if err := ms.WriteBlob(ctx, key, bytes.NewReader(data), int64(len(data))); err != nil {
		return nil
	}
	_ = st.PutFileBlob(ctx, database.FileBlob{
		LocationKey: key, Backend: ms.BackendName(), ObjectKey: key,
		Size: int64(len(data)), MimeType: "image/jpeg",
	})
	d.blobs.invalidate(key)
	return []database.PhotoSize{{Kind: database.PhotoSizeKindDefault, Type: "m", W: w, H: h, Size: len(data)}}
}

func (d *Dispatcher) replayPhotoReceiptKind(ctx context.Context, st *database.Store, userID, fileID int64, kind string, intent []byte) (*database.Photo, bool, error) {
	receipt, found, err := st.GetUploadReceipt(ctx, userID, fileID, kind)
	if err != nil || !found {
		return nil, false, err
	}
	if !bytes.Equal(receipt.IntentHash, intent) {
		return nil, false, authErr(400, "FILE_PARTS_INVALID")
	}
	p, err := st.GetLivePhoto(ctx, receipt.MediaID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, authErr(500, "INTERNAL")
	}
	if err != nil {
		return nil, false, err
	}
	return p, true, nil
}

func avatarPhotoIntentHash(kind string, ownerID, fileID int64, parts int) []byte {
	payload, _ := json.Marshal(struct {
		Kind   string `json:"kind"`
		Owner  int64  `json:"owner"`
		FileID int64  `json:"file_id"`
		Parts  int    `json:"parts"`
	}{kind, ownerID, fileID, parts})
	sum := sha256.Sum256(payload)
	return sum[:]
}

func (d *Dispatcher) replayPhotoReceipt(ctx context.Context, st *database.Store, userID, fileID int64, intent []byte) (*database.Photo, bool, error) {
	receipt, found, err := st.GetUploadReceipt(ctx, userID, fileID, database.MediaKindPhoto)
	if err != nil || !found {
		return nil, false, err
	}
	if !bytes.Equal(receipt.IntentHash, intent) {
		return nil, false, authErr(400, "FILE_PARTS_INVALID")
	}
	p, err := st.GetLivePhoto(ctx, receipt.MediaID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, authErr(500, "INTERNAL")
	}
	if err != nil {
		return nil, false, err
	}
	return p, true, nil
}

func (d *Dispatcher) replayDocumentReceipt(ctx context.Context, st *database.Store, userID, fileID int64, intent []byte) (*database.Document, bool, error) {
	receipt, found, err := st.GetUploadReceipt(ctx, userID, fileID, database.MediaKindDocument)
	if err != nil || !found {
		return nil, false, err
	}
	if !bytes.Equal(receipt.IntentHash, intent) {
		return nil, false, authErr(400, "FILE_PARTS_INVALID")
	}
	doc, err := st.GetDocument(ctx, receipt.MediaID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, authErr(500, "INTERNAL")
	}
	if err != nil {
		return nil, false, err
	}
	return doc, true, nil
}

func (d *Dispatcher) discardPhoto(ctx context.Context, st *database.Store, ms *media.Store, photoID int64, sizesJSON []byte) {
	_ = st.SoftDeletePhoto(ctx, photoID)
	ms.DeletePhoto(photoID, sizesJSON)
}

func (d *Dispatcher) discardDocument(ctx context.Context, st *database.Store, ms *media.Store, doc *database.Document, objectKey string) {
	d.documents.invalidate(doc.ID)
	d.blobs.invalidate(fmt.Sprintf("doc:%d", doc.ID))
	for _, thumb := range doc.Thumbs {
		d.blobs.invalidate(fmt.Sprintf("doc:%d:%s", doc.ID, thumb.Type))
	}
	_ = st.DeleteDocument(ctx, doc.ID)
	_ = ms.DeleteBlob(ctx, objectKey)
	_ = st.DeleteFileBlob(ctx, fmt.Sprintf("doc:%d", doc.ID))
	for _, thumb := range doc.Thumbs {
		_ = ms.DeleteBlob(ctx, fmt.Sprintf("doc:%d:%s", doc.ID, thumb.Type))
		_ = st.DeleteFileBlob(ctx, fmt.Sprintf("doc:%d:%s", doc.ID, thumb.Type))
	}
}

func (d *Dispatcher) cleanupUpload(ctx context.Context, st *database.Store, ms *media.Store, userID, fileID int64) {
	_ = st.DeleteUploadPartIndex(ctx, userID, fileID)
	_ = ms.RemoveUpload(userID, fileID)
}

const tgsFileName = "AnimatedSticker.tgs"

func (d *Dispatcher) transcodeGIF(ctx context.Context, ms *media.Store, key string, size int64) (media.GIFVideo, error) {
	if d.gifTranscoder == nil {
		return media.GIFVideo{}, errors.New("gif transcoder unavailable")
	}
	if size <= 0 || size > media.GIFTranscodeMaxInputBytes {
		return media.GIFVideo{}, errors.New("gif input size out of range")
	}
	data, ok := ms.ReadBlob(ctx, key, 0, int(size))
	if !ok || int64(len(data)) != size {
		return media.GIFVideo{}, errors.New("gif blob unreadable")
	}
	video, err := d.gifTranscoder.Transcode(ctx, data)
	if err != nil {
		return media.GIFVideo{}, err
	}
	if err := ms.WriteBlob(ctx, key, bytes.NewReader(video.Data), int64(len(video.Data))); err != nil {
		return media.GIFVideo{}, err
	}
	return video, nil
}

func (d *Dispatcher) extractVideoThumb(ctx context.Context, ms *media.Store, key string, size int64, mimeType string) []byte {
	if size <= 0 || size > media.ThumbnailMaxInputBytes {
		return nil
	}
	data, ok := ms.ReadBlob(ctx, key, 0, int(size))
	if !ok || int64(len(data)) != size {
		return nil
	}
	frame, err := d.thumbnailer.Extract(ctx, data, mimeType)
	if err != nil {
		mediaStats.thumbnailFails.Add(1)
		d.log.Warn("media: video thumbnail failed", "err", err)
		return nil
	}
	return frame
}

func isVideoMime(mimeType string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(mimeType)), "video/")
}

func shouldProbeSilentVideo(spec documentSpec) bool {
	if spec.ForceFile || spec.NosoundVideo || !strings.EqualFold(strings.TrimSpace(spec.MimeType), "video/mp4") {
		return false
	}
	hasVideo := false
	for _, attr := range spec.Attributes {
		switch attr.Kind {
		case database.DocAttrAnimated, database.DocAttrSticker, database.DocAttrAudio, database.DocAttrCustomEmoji:
			return false
		case database.DocAttrVideo:
			if attr.RoundMessage {
				return false
			}
			hasVideo = true
		}
	}
	return hasVideo
}

func markSilentVideo(attrs []database.DocumentAttribute) []database.DocumentAttribute {
	out := make([]database.DocumentAttribute, 0, len(attrs)+1)
	for _, attr := range attrs {
		if attr.Kind == database.DocAttrVideo {
			out = append(out, database.DocumentAttribute{Kind: database.DocAttrAnimated})
			attr.NoSound = true
		}
		out = append(out, attr)
	}
	return out
}

func gifVideoAttributes(attrs []database.DocumentAttribute, video media.GIFVideo, nosoundVideo bool) []database.DocumentAttribute {
	out := make([]database.DocumentAttribute, 0, len(attrs)+2)
	for _, attr := range attrs {
		if attr.Kind == database.DocAttrFilename {
			out = append(out, attr)
		}
	}
	if !nosoundVideo {
		out = append(out, database.DocumentAttribute{Kind: database.DocAttrAnimated})
	}
	out = append(out, database.DocumentAttribute{
		Kind: database.DocAttrVideo, W: video.Width, H: video.Height, Duration: video.Duration,
		SupportsStreaming: true, NoSound: true, VideoCodec: "h264",
	})
	return out
}

func normalizeTGSAttributes(attrs []database.DocumentAttribute) []database.DocumentAttribute {
	out := make([]database.DocumentAttribute, 0, len(attrs)+1)
	named := false
	for _, attr := range attrs {
		if attr.Kind == database.DocAttrFilename {
			attr.FileName = tgsFileName
			named = true
		}
		out = append(out, attr)
	}
	if !named {
		out = append(out, database.DocumentAttribute{Kind: database.DocAttrFilename, FileName: tgsFileName})
	}
	return out
}

func mediaStoreError(err error) error {
	if errors.Is(err, media.ErrStorageFull) {
		return authErr(500, "INTERNAL")
	}
	return err
}

func readUploadBytes(ctx context.Context, ms *media.Store, userID, fileID int64, parts int, max int64) ([]byte, error) {
	rc, size, err := ms.Assemble(ctx, userID, fileID, parts)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	if size > max {
		return nil, media.ErrTooLarge
	}
	data, err := io.ReadAll(io.LimitReader(rc, max+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > max {
		return nil, media.ErrTooLarge
	}
	return data, nil
}

func photoIntentHash(userID, fileID int64, parts int) []byte {
	payload, _ := json.Marshal(struct {
		Kind   string `json:"kind"`
		Owner  int64  `json:"owner"`
		FileID int64  `json:"file_id"`
		Parts  int    `json:"parts"`
	}{database.MediaKindPhoto, userID, fileID, parts})
	sum := sha256.Sum256(payload)
	return sum[:]
}

func documentIntentHash(userID, fileID int64, parts int, spec documentSpec) []byte {
	payload, _ := json.Marshal(struct {
		Kind         string                       `json:"kind"`
		Owner        int64                        `json:"owner"`
		FileID       int64                        `json:"file_id"`
		Parts        int                          `json:"parts"`
		MimeType     string                       `json:"mime_type"`
		ForceFile    bool                         `json:"force_file"`
		NosoundVideo bool                         `json:"nosound_video"`
		Attributes   []database.DocumentAttribute `json:"attributes"`
		ThumbFileID  int64                        `json:"thumb_file_id"`
		ThumbParts   int                          `json:"thumb_parts"`
		MaxBytes     int64                        `json:"max_bytes"`
	}{database.MediaKindDocument, userID, fileID, parts, spec.MimeType, spec.ForceFile, spec.NosoundVideo, spec.Attributes, thumbFileID(spec.Thumb), thumbParts(spec.Thumb), spec.MaxBytes})
	sum := sha256.Sum256(payload)
	return sum[:]
}

func thumbFileID(ref *uploadedRef) int64 {
	if ref == nil {
		return 0
	}
	return ref.FileID
}

func thumbParts(ref *uploadedRef) int {
	if ref == nil {
		return 0
	}
	return ref.Parts
}

func documentSecrets() (int64, []byte, error) {
	var buf [40]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return 0, nil, err
	}
	ref := make([]byte, 32)
	copy(ref, buf[8:])
	return int64(binary.LittleEndian.Uint64(buf[:8])), ref, nil
}
