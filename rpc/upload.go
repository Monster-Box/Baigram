package rpc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/media"
)

const maxPartBytes = 1 << 20

func registerUploadHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymUploadSaveFilePart, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.UploadSaveFilePartRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		userID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		if req.FilePart < 0 || req.FilePart >= maxFileParts {
			return nil, authErr(400, "FILE_PART_INVALID")
		}
		if len(req.Bytes) == 0 {
			return nil, authErr(400, "FILE_PART_EMPTY")
		}
		if len(req.Bytes) > maxPartBytes {
			return nil, authErr(400, "FILE_PART_TOO_BIG")
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		if err := d.checkUploadInflight(ctx, st, userID, req.FileID, req.FilePart, len(req.Bytes)); err != nil {
			return nil, err
		}
		if err := d.checkUploadFileSize(ctx, st, userID, req.FileID, len(req.Bytes)); err != nil {
			return nil, err
		}
		if err := st.SaveUploadPart(ctx, userID, req.FileID, 0); err != nil {
			if errors.Is(err, database.ErrUploadDone) {
				return nil, authErr(400, "FILE_ID_INVALID")
			}
			return nil, err
		}
		ms, err := d.mediaStore()
		if err != nil {
			return nil, err
		}
		if err := ms.SavePart(userID, req.FileID, req.FilePart, req.Bytes); err != nil {
			if errors.Is(err, media.ErrStorageFull) {
				return nil, authErr(500, "INTERNAL")
			}
			return nil, err
		}
		sum := sha256.Sum256(req.Bytes)
		if err := st.SaveUploadPartIndex(ctx, userID, req.FileID, req.FilePart, len(req.Bytes), sum[:]); err != nil {
			return nil, err
		}
		mediaStats.uploadBytes.Add(int64(len(req.Bytes)))
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register saveFilePart", "err", err)
	}

	if err := d.table.Add(layerx.SymUploadSaveBigFilePart, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.UploadSaveBigFilePartRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		userID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		if req.FileTotalParts <= 0 || req.FileTotalParts > maxFileParts {
			return nil, authErr(400, "FILE_PARTS_INVALID")
		}
		if req.FilePart < 0 || req.FilePart >= req.FileTotalParts {
			return nil, authErr(400, "FILE_PART_INVALID")
		}
		if len(req.Bytes) == 0 {
			return nil, authErr(400, "FILE_PART_EMPTY")
		}
		if len(req.Bytes) > maxPartBytes {
			return nil, authErr(400, "FILE_PART_TOO_BIG")
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		if err := d.checkUploadInflight(ctx, st, userID, req.FileID, req.FilePart, len(req.Bytes)); err != nil {
			return nil, err
		}
		if err := d.checkUploadFileSize(ctx, st, userID, req.FileID, len(req.Bytes)); err != nil {
			return nil, err
		}
		if err := st.SaveUploadPart(ctx, userID, req.FileID, req.FileTotalParts); err != nil {
			if errors.Is(err, database.ErrUploadDone) {
				return nil, authErr(400, "FILE_ID_INVALID")
			}
			return nil, err
		}
		ms, err := d.mediaStore()
		if err != nil {
			return nil, err
		}
		if err := ms.SavePart(userID, req.FileID, req.FilePart, req.Bytes); err != nil {
			if errors.Is(err, media.ErrStorageFull) {
				return nil, authErr(500, "INTERNAL")
			}
			return nil, err
		}
		sum := sha256.Sum256(req.Bytes)
		if err := st.SaveUploadPartIndex(ctx, userID, req.FileID, req.FilePart, len(req.Bytes), sum[:]); err != nil {
			return nil, err
		}
		mediaStats.uploadBytes.Add(int64(len(req.Bytes)))
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register saveBigFilePart", "err", err)
	}

	if err := d.table.Add(layerx.SymUploadGetFile, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.UploadGetFileRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		caller, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		if req.Offset < 0 {
			return nil, authErr(400, "OFFSET_INVALID")
		}
		if req.Limit < 0 {
			return nil, authErr(400, "LIMIT_INVALID")
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		limit := req.Limit
		if limit > maxPartBytes {
			limit = maxPartBytes
		}
		var photo *database.Photo
		var sizeType string
		switch loc := req.Location.(type) {
		case *tg.InputGroupCallStream:
			return d.onUploadGetGroupCallStream(ctx, loc, req.Offset, int64(limit))
		case *tg.InputDocumentFileLocation:
			return d.serveDocumentFile(ctx, st, caller, loc, req.Offset, limit)
		case *tg.InputPhotoFileLocation:
			p, err := d.photos.get(ctx, st, loc.ID)
			if errors.Is(err, sql.ErrNoRows) {
				return nil, authErr(400, "FILE_ID_INVALID")
			}
			if err != nil {
				return nil, err
			}
			if p.AccessHash != loc.AccessHash {
				return nil, authErr(400, "FILE_ID_INVALID")
			}
			if err := checkFileReference(p.FileReference, loc.FileReference); err != nil {
				return nil, err
			}
			photo = p
			sizeType = loc.ThumbSize
			if sizeType == "" {
				sizeType = "c"
			}
			showPhoto, err := d.canViewPhoto(ctx, st, caller, p)
			if err != nil {
				return nil, err
			}
			if !showPhoto {
				mediaStats.downloadsDenied.Add(1)
				return nil, authErr(400, "FILE_ID_INVALID")
			}
		case *tg.InputPeerPhotoFileLocation:
			if chatID, ok := basicGroupPeerID(loc.Peer); ok {
				p, err := st.CurrentBasicGroupPhoto(ctx, caller, chatID, loc.PhotoID)
				if errors.Is(err, sql.ErrNoRows) {
					p, err = st.CurrentBasicGroupPhotoForInvite(ctx, caller, chatID, loc.PhotoID)
				}
				if errors.Is(err, sql.ErrNoRows) {
					return nil, authErr(400, "FILE_ID_INVALID")
				}
				if err != nil {
					return nil, err
				}
				photo, sizeType = p, groupAvatarSize(p, loc.Big).Type
				break
			}
			peer, err := resolvePeerUser(ctx, st, loc.Peer, caller)
			if err != nil {
				return nil, err
			}
			overrideID, hasOverride, err := st.GetContactAvatar(ctx, caller, peer.ID)
			if err != nil {
				return nil, err
			}
			p, err := d.photos.get(ctx, st, loc.PhotoID)
			if errors.Is(err, sql.ErrNoRows) {
				return nil, authErr(400, "FILE_ID_INVALID")
			}
			if err != nil {
				return nil, err
			}
			if hasOverride && overrideID == loc.PhotoID {
				if p.OwnerID != caller {
					mediaStats.downloadsDenied.Add(1)
					return nil, authErr(400, "FILE_ID_INVALID")
				}
			} else {
				showPhoto, err := d.canViewProfilePhoto(ctx, st, peer.ID, caller)
				if err != nil {
					return nil, err
				}
				if !showPhoto || p.OwnerID != peer.ID || p.FileID == 0 {
					mediaStats.downloadsDenied.Add(1)
					return nil, authErr(400, "FILE_ID_INVALID")
				}
			}
			photo = p
			sizeType = "a"
			if loc.Big {
				sizeType = "c"
			}
		case *tg.InputFileLocation:
			if loc.VolumeID >= 0 {
				return nil, authErr(400, "LOCATION_INVALID")
			}
			photoID := -loc.VolumeID
			if photoID <= 0 {
				return nil, authErr(400, "LOCATION_INVALID")
			}
			letter, ok := legacyPhotoSizeLetter(loc.LocalID)
			if !ok {
				return nil, authErr(400, "LOCATION_INVALID")
			}
			p, err := d.photos.get(ctx, st, photoID)
			if errors.Is(err, sql.ErrNoRows) {
				return nil, authErr(400, "FILE_ID_INVALID")
			}
			if err != nil {
				return nil, err
			}
			if len(loc.FileReference) > 0 {
				if err := checkFileReference(p.FileReference, loc.FileReference); err != nil {
					return nil, err
				}
			}
			showPhoto, err := d.canViewPhoto(ctx, st, caller, p)
			if err != nil {
				return nil, err
			}
			if !showPhoto {
				mediaStats.downloadsDenied.Add(1)
				return nil, authErr(400, "FILE_ID_INVALID")
			}
			photo = p
			sizeType = letter
		case *tg.InputPhotoLegacyFileLocation:
			photoID := loc.ID
			if photoID == 0 && loc.VolumeID < 0 {
				photoID = -loc.VolumeID
			}
			if photoID <= 0 {
				return nil, authErr(400, "LOCATION_INVALID")
			}
			letter, ok := legacyPhotoSizeLetter(loc.LocalID)
			if !ok {
				return nil, authErr(400, "LOCATION_INVALID")
			}
			p, err := d.photos.get(ctx, st, photoID)
			if errors.Is(err, sql.ErrNoRows) {
				return nil, authErr(400, "FILE_ID_INVALID")
			}
			if err != nil {
				return nil, err
			}
			if p.AccessHash != loc.AccessHash {
				return nil, authErr(400, "FILE_ID_INVALID")
			}
			if err := checkFileReference(p.FileReference, loc.FileReference); err != nil {
				return nil, err
			}
			showPhoto, err := d.canViewPhoto(ctx, st, caller, p)
			if err != nil {
				return nil, err
			}
			if !showPhoto {
				mediaStats.downloadsDenied.Add(1)
				return nil, authErr(400, "FILE_ID_INVALID")
			}
			photo = p
			sizeType = letter
		default:
			return nil, authErr(400, "LOCATION_INVALID")
		}
		ms, err := d.mediaStore()
		if err != nil {
			return nil, err
		}
		data, ok := ms.ReadPhoto(photo.ID, sizeType, req.Offset, limit)
		if !ok {
			return nil, authErr(400, "FILE_ID_INVALID")
		}
		return &tg.UploadFile{Type: storageType(data), Mtime: photo.Date, Bytes: data}, nil
	}); err != nil {
		d.log.Warn("rpc: register getFile", "err", err)
	}

	if err := d.table.Add(layerx.SymUploadGetFileHashes, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		if _, err := requireUser(ctx); err != nil {
			return nil, err
		}
		return emptyVector{}, nil
	}); err != nil {
		d.log.Warn("rpc: register getFileHashes", "err", err)
	}
	registerUploadWebFileHandler(d)
}

func legacyPhotoSizeLetter(localID int) (string, bool) {
	if localID < 1 || localID > 127 {
		return "", false
	}
	ch := byte(localID)
	if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') {
		return string(ch), true
	}
	return "", false
}

type emptyVector struct{}

func (emptyVector) Encode(b *bin.Buffer) error { b.PutVectorHeader(0); return nil }

func (emptyVector) Decode(*bin.Buffer) error { return errors.New("rpc: emptyVector decode") }

func (emptyVector) EncodeVector(b *bin.Buffer) error { b.PutVectorHeader(0); return nil }

func resolvePeerUser(ctx context.Context, st *database.Store, v tg.InputPeerClass, self int64) (*database.User, error) {
	var id, access int64
	switch p := v.(type) {
	case *tg.InputPeerSelf:
		id = self
	case *tg.InputPeerUser:
		if p.UserID <= 0 {
			return nil, authErr(400, "PEER_ID_INVALID") //改rpc错误
		}
		id, access = p.UserID, p.AccessHash
	default:
		return nil, authErr(400, "PEER_ID_INVALID") //改rpc错误
	}
	u, err := st.GetUserByID(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, authErr(400, "PEER_ID_INVALID") //改rpc错误
	}
	if err != nil {
		return nil, err
	}
	if id != self && (access == 0 || u.AccessHash == 0 || u.AccessHash != access) {
		return nil, authErr(400, "PEER_ID_INVALID") //改rpc错误
	}
	return u, nil
}

func storageType(data []byte) tg.StorageFileTypeClass {
	switch {
	case len(data) >= 3 && data[0] == 0xff && data[1] == 0xd8 && data[2] == 0xff:
		return &tg.StorageFileJpeg{}
	case len(data) >= 8 && bytes.Equal(data[:8], []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}):
		return &tg.StorageFilePng{}
	case len(data) >= 6 && (string(data[:6]) == "GIF87a" || string(data[:6]) == "GIF89a"):
		return &tg.StorageFileGif{}
	case len(data) >= 12 && string(data[:4]) == "RIFF" && string(data[8:12]) == "WEBP":
		return &tg.StorageFileWebp{}
	}
	return &tg.StorageFileUnknown{}
}
