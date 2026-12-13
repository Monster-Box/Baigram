package rpc

import (
	"context"
	"crypto/md5"
	"crypto/rand"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/media"
)

const (
	photoDC        = serverDC
	maxPhotoBytes  = 10 << 20
	maxFileParts   = 20000
	maxPhotoList   = 100
	maxPhotoDelete = 1000
)

func registerPhotoHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymPhotosUpdateProfilePhoto, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhotosUpdateProfilePhotoRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		userID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		switch id := req.ID.(type) {
		case *tg.InputPhotoEmpty:
			u, err := st.ClearProfilePhoto(ctx, userID)
			if errors.Is(err, sql.ErrNoRows) {
				return nil, authErr(401, "AUTH_KEY_UNREGISTERED")
			}
			if err != nil {
				return nil, err
			}
			d.userPhotos.invalidate(userID)
			return &tg.PhotosPhoto{Photo: &tg.PhotoEmpty{}, Users: []tg.UserClass{d.userTLFor(ctx, st, u, userID)}}, nil
		case *tg.InputPhoto:
			p, err := st.SetProfilePhoto(ctx, userID, id.ID, id.AccessHash)
			if errors.Is(err, database.ErrPhotoNotFound) {
				claimed, cerr := st.ClaimSuggestedPhoto(ctx, userID, id.ID, id.AccessHash, int(layerx.SymMessageActionSuggestProfilePhoto))
				if cerr != nil {
					return nil, cerr
				}
				if claimed {
					p, err = st.SetProfilePhoto(ctx, userID, id.ID, id.AccessHash)
				}
			}
			if errors.Is(err, database.ErrPhotoNotFound) {
				return nil, authErr(400, "PHOTO_ID_INVALID")
			}
			if err != nil {
				return nil, err
			}
			u, err := st.GetUserByID(ctx, userID)
			if errors.Is(err, sql.ErrNoRows) {
				return nil, authErr(401, "AUTH_KEY_UNREGISTERED")
			}
			if err != nil {
				return nil, err
			}
			d.photos.invalidate(id.ID)
			d.userPhotos.invalidate(userID)
			return &tg.PhotosPhoto{Photo: photoTL(p), Users: []tg.UserClass{d.userTLFor(ctx, st, u, userID)}}, nil
		default:
			return nil, authErr(400, "PHOTO_ID_INVALID")
		}
	}); err != nil {
		d.log.Warn("rpc: register updateProfilePhoto", "err", err)
	}

	if err := d.table.Add(layerx.SymPhotosUploadProfilePhoto, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhotosUploadProfilePhotoRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		userID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		file, ok := req.GetFile()
		if !ok {
			return nil, authErr(400, "PHOTO_FILE_MISSING")
		}
		var clientID int64
		var parts int
		var checksum string
		switch f := file.(type) {
		case *tg.InputFile:
			clientID, parts, checksum = f.ID, f.Parts, f.MD5Checksum
		case *tg.InputFileBig:
			clientID, parts = f.ID, f.Parts
		default:
			return nil, authErr(400, "PHOTO_FILE_MISSING")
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
		data, err := ms.Commit(ctx, userID, clientID, parts, maxPhotoBytes)
		if errors.Is(err, media.ErrParts) {
			return nil, authErr(400, "FILE_PARTS_INVALID")
		}
		if errors.Is(err, media.ErrTooLarge) {
			return nil, authErr(400, "PHOTO_INVALID")
		}
		if err != nil {
			return nil, err
		}
		if w, h, ok := media.Dimensions(data); !ok {
			return nil, authErr(400, "PHOTO_INVALID")
		} else if int64(w)*int64(h) > maxPhotoPixels {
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
			sizes, thumb, err := ms.WritePhoto(ctx, photoID, data)
			if err != nil {
				return nil, err
			}
			sizesJSON, err := json.Marshal(sizes)
			if err != nil {
				ms.DeletePhoto(photoID, nil)
				return nil, err
			}
			original := sizes[len(sizes)-1]
			p, err = st.CreatePhotoFromUpload(ctx, photoID, userID, clientID, parts, int64(len(data)), sumHex,
				accessHash, fileRef, int(time.Now().Unix()), photoDC, original.W, original.H, sizesJSON, thumb)
			if errors.Is(err, database.ErrPhotoIDConflict) {
				ms.DeletePhoto(photoID, sizesJSON)
				p = nil
				continue
			}
			if errors.Is(err, database.ErrUploadNotFound) {
				ms.DeletePhoto(photoID, sizesJSON)
				return nil, authErr(400, "PHOTO_FILE_MISSING")
			}
			if err != nil {
				ms.DeletePhoto(photoID, sizesJSON)
				return nil, err
			}
		}
		if p == nil {
			return nil, authErr(500, "INTERNAL")
		}
		u, err := st.GetUserByID(ctx, userID)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, authErr(401, "AUTH_KEY_UNREGISTERED")
		}
		if err != nil {
			return nil, err
		}
		d.photos.invalidate(p.ID)
		d.userPhotos.invalidate(userID)
		return &tg.PhotosPhoto{Photo: photoTL(p), Users: []tg.UserClass{d.userTLFor(ctx, st, u, userID)}}, nil
	}); err != nil {
		d.log.Warn("rpc: register uploadProfilePhoto", "err", err)
	}

	if err := d.table.Add(layerx.SymPhotosUploadContactProfilePhoto, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhotosUploadContactProfilePhotoRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		target, err := resolveUserRef(ctx, st, req.UserID, viewerID)
		if err != nil {
			return nil, err
		}
		if target.ID == viewerID {
			return nil, authErr(400, "USER_ID_INVALID")
		}
		member, err := st.IsContact(ctx, viewerID, target.ID)
		if err != nil {
			return nil, err
		}
		if !member {
			return nil, authErr(400, "CONTACT_MISSING")
		}
		if _, ok := req.GetVideo(); ok {
			return nil, authErr(400, "PHOTO_INVALID")
		}
		if _, ok := req.GetVideoEmojiMarkup(); ok {
			return nil, authErr(400, "PHOTO_INVALID")
		}

		file, hasFile := req.GetFile()
		if !hasFile {
			if !req.Save {
				return nil, authErr(400, "NEED_ACTION_MISSING")
			}
			if err := st.SetContactAvatar(ctx, viewerID, target.ID, 0); err != nil {
				return nil, err
			}
			d.invalidateContacts(viewerID)
			d.pushContactUserUpdate(ctx, st, viewerID, target)
			aliases := d.contactAliasMapFor(ctx, st, viewerID, target.ID)
			return &tg.PhotosPhoto{
				Photo: &tg.PhotoEmpty{},
				Users: []tg.UserClass{d.userTLFor(ctx, st, contactDisplay(target, aliases), viewerID)},
			}, nil
		}

		var fileID int64
		var parts int
		switch f := file.(type) {
		case *tg.InputFile:
			fileID, parts = f.ID, f.Parts
		case *tg.InputFileBig:
			fileID, parts = f.ID, f.Parts
		default:
			return nil, authErr(400, "PHOTO_INVALID")
		}
		photo, err := d.createContactPhotoFromUpload(ctx, st, viewerID, fileID, parts)
		if err != nil {
			return nil, err
		}

		if req.Suggest {
			msg, fromPts, toPts, err := st.AddServiceMessageEx(ctx, database.ServiceMessageRequest{
				FromID: viewerID, ToID: target.ID,
				Action:    int(layerx.SymMessageActionSuggestProfilePhoto),
				MediaKind: database.MediaKindPhoto, MediaID: photo.ID,
				Date: int(time.Now().Unix()),
			})
			if err != nil {
				return nil, err
			}
			d.history.invalidate(viewerID, target.ID)
			d.history.invalidate(target.ID, viewerID)
			d.dialogs.invalidate(viewerID)
			d.dialogs.invalidate(target.ID)
			d.pushMessageTo(ctx, st, msg, viewerID, fromPts)
			d.pushMessageTo(ctx, st, msg, target.ID, toPts)
		} else {
			if err := st.SetContactAvatar(ctx, viewerID, target.ID, photo.ID); err != nil {
				return nil, err
			}
			d.invalidateContacts(viewerID)
			d.pushContactUserUpdate(ctx, st, viewerID, target)
		}

		aliases := d.contactAliasMapFor(ctx, st, viewerID, target.ID)
		return &tg.PhotosPhoto{
			Photo: photoTL(photo),
			Users: []tg.UserClass{d.userTLFor(ctx, st, contactDisplay(target, aliases), viewerID)},
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register uploadContactProfilePhoto", "err", err)
	}

	if err := d.table.Add(layerx.SymPhotosDeletePhotos, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhotosDeletePhotosRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		userID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		refs := make([]database.PhotoRef, 0, len(req.ID))
		for _, v := range req.ID {
			if p, ok := v.(*tg.InputPhoto); ok {
				refs = append(refs, database.PhotoRef{ID: p.ID, AccessHash: p.AccessHash})
			}
		}
		if len(refs) > maxPhotoDelete {
			refs = refs[:maxPhotoDelete]
		}
		deleted, err := st.DeletePhotos(ctx, userID, refs)
		if err != nil {
			return nil, err
		}
		d.userPhotos.invalidate(userID)
		d.invalidateContacts(userID)
		for _, id := range deleted {
			d.photos.invalidate(id)
		}
		return longVector(deleted), nil
	}); err != nil {
		d.log.Warn("rpc: register deletePhotos", "err", err)
	}

	if err := d.table.Add(layerx.SymPhotosGetUserPhotos, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.PhotosGetUserPhotosRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		caller, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		if req.MaxID < 0 {
			return nil, authErr(400, "MAX_ID_INVALID")
		}
		u, err := resolveUserRef(ctx, st, req.UserID, caller)
		if err != nil {
			return nil, err
		}
		target := u.ID
		showPhoto, err := d.canViewProfilePhoto(ctx, st, target, caller)
		if err != nil {
			return nil, err
		}
		aliases := d.contactAliasMapFor(ctx, st, caller, u.ID)
		users := []tg.UserClass{d.userTLVisibleFor(ctx, st, contactDisplay(u, aliases), caller, showPhoto)}
		if !showPhoto {
			return &tg.PhotosPhotos{Photos: []tg.PhotoClass{}, Users: users}, nil
		}
		limit := req.Limit
		if limit <= 0 || limit > maxPhotoList {
			limit = maxPhotoList
		}
		offset := req.Offset
		if offset < 0 {
			offset = 0
		}
		photos, total, err := st.ListPhotos(ctx, target, offset, req.MaxID, limit)
		if err != nil {
			return nil, err
		}
		list := make([]tg.PhotoClass, 0, len(photos))
		for i := range photos {
			list = append(list, photoTL(&photos[i]))
		}
		if total > offset+len(photos) {
			return &tg.PhotosPhotosSlice{Count: total, Photos: list, Users: users}, nil
		}
		return &tg.PhotosPhotos{Photos: list, Users: users}, nil
	}); err != nil {
		d.log.Warn("rpc: register getUserPhotos", "err", err)
	}
}

func (d *Dispatcher) pushContactUserUpdate(ctx context.Context, st *database.Store, viewerID int64, target *database.User) {
	aliases := d.contactAliasMapFor(ctx, st, viewerID, target.ID)
	d.pushToUser(viewerID, &tg.Updates{
		Updates: []tg.UpdateClass{&tg.UpdateUser{UserID: target.ID}},
		Users:   []tg.UserClass{d.userTLFor(ctx, st, contactDisplay(target, aliases), viewerID)},
		Chats:   []tg.ChatClass{},
		Date:    int(time.Now().Unix()),
		Seq:     0,
	})
}

func (d *Dispatcher) mediaStore() (*media.Store, error) {
	if d.media == nil {
		return nil, authErr(500, "AUTH_STORE_UNAVAILABLE")
	}
	return d.media, nil
}

func resolveUserRef(ctx context.Context, st *database.Store, v tg.InputUserClass, self int64) (*database.User, error) {
	var id, access int64
	switch u := v.(type) {
	case *tg.InputUserSelf:
		id = self
	case *tg.InputUser:
		if u.UserID <= 0 {
			return nil, authErr(400, "USER_ID_INVALID")
		}
		id, access = u.UserID, u.AccessHash
	default:
		return nil, authErr(400, "USER_ID_INVALID")
	}
	user, err := st.GetUserByID(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		if id == self {
			return nil, authErr(401, "AUTH_KEY_UNREGISTERED")
		}
		return nil, authErr(400, "USER_ID_INVALID")
	}
	if err != nil {
		return nil, err
	}
	if access != 0 || id != self {
		if user.AccessHash == 0 || user.AccessHash != access {
			return nil, authErr(400, "USER_ID_INVALID")
		}
	}
	return user, nil
}

func photoSecrets() (int64, []byte, error) {
	var buf [24]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return 0, nil, err
	}
	ref := make([]byte, 16)
	copy(ref, buf[8:])
	return int64(binary.LittleEndian.Uint64(buf[:8])), ref, nil
}

func randomPhotoID() (int64, error) {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return 0, err
	}
	id := int64(binary.LittleEndian.Uint64(buf[:]) & 0x7fffffffffffffff)
	if id == 0 {
		id = 1
	}
	return id, nil
}

func photoTL(p *database.Photo) *tg.Photo {
	var sizes []media.Size
	if len(p.Sizes) > 0 {
		_ = json.Unmarshal(p.Sizes, &sizes)
	}
	if len(sizes) == 0 {
		sizes = []media.Size{{Type: "c", W: p.Width, H: p.Height, Size: int(p.Size)}}
	}
	list := make([]tg.PhotoSizeClass, 0, len(sizes))
	for _, size := range sizes {
		list = append(list, &tg.PhotoSize{Type: size.Type, W: size.W, H: size.H, Size: size.Size})
	}
	return &tg.Photo{
		ID:            p.ID,
		AccessHash:    p.AccessHash,
		FileReference: currentFileReference(p.FileReference),
		Date:          p.Date,
		Sizes:         list,
		DCID:          p.DCID,
	}
}

type longVector []int64

func (v longVector) Encode(b *bin.Buffer) error { return v.EncodeVector(b) }

func (longVector) Decode(*bin.Buffer) error { return errors.New("rpc: longVector decode") }

func (v longVector) EncodeVector(b *bin.Buffer) error {
	b.PutVectorHeader(len(v))
	for _, id := range v {
		b.PutLong(id)
	}
	return nil
}
