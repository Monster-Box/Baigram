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
	"sync/atomic"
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
			// DrKLO Android removes the current avatar through updateProfilePhoto(InputPhotoEmpty)
			// and does not call photos.deletePhotos. Remove the current photo from the album and
			// promote the newest remaining profile photo, then push the result to every session.
			removedID, u, next, err := st.DeleteCurrentProfilePhoto(ctx, userID)
			if errors.Is(err, sql.ErrNoRows) {
				return nil, authErr(401, "AUTH_KEY_UNREGISTERED")
			}
			if err != nil {
				return nil, err
			}
			if removedID != 0 {
				d.photos.invalidate(removedID)
			}
			d.userPhotos.invalidate(userID)
			var photo tg.PhotoClass = &tg.PhotoEmpty{}
			if next != nil {
				d.photos.invalidate(next.ID)
				photo = photoTL(next)
			}
			self := d.userTLFor(ctx, st, u, userID)
			d.pushSelfPhotoUpdate(ctx, st, userID)
			return &tg.PhotosPhoto{Photo: photo, Users: []tg.UserClass{self}}, nil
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
			self := d.userTLFor(ctx, st, u, userID)
			d.pushSelfPhotoUpdate(ctx, st, userID)
			return &tg.PhotosPhoto{Photo: photoTL(p), Users: []tg.UserClass{self}}, nil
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
		sel, err := parseAvatarUploadRequest(req)
		if err != nil {
			return nil, err
		}
		if !sel.hasMedia() {
			return nil, authErr(400, "PHOTO_FILE_MISSING")
		}
		var p *database.Photo
		if sel.hasVideo {
			p, err = d.createSelfVideoAvatarFromUpload(ctx, st, userID, sel)
			if err != nil {
				return nil, err
			}
		} else if sel.hasFile {
			file := sel.file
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
		} else {
			p, err = d.createSelfMarkupAvatar(ctx, st, userID, *sel.spec.markup)
			if err != nil {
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
		self := d.userTLFor(ctx, st, u, userID)
		d.pushSelfPhotoUpdate(ctx, st, userID)
		return &tg.PhotosPhoto{Photo: photoTL(p), Users: []tg.UserClass{self}}, nil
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
		if req.Suggest {
			if err := requireSuggestHistory(ctx, st, viewerID, target.ID); err != nil {
				return nil, err
			}
		}
		sel, err := parseAvatarUploadRequest(req)
		if err != nil {
			return nil, err
		}
		if !sel.hasMedia() {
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

		var photo *database.Photo
		if sel.hasVideo {
			photo, err = d.createContactVideoAvatarFromUpload(ctx, st, viewerID, sel)
		} else if sel.hasFile {
			fileID, parts, _, ok := avatarInputFileRef(sel.file)
			if !ok {
				return nil, authErr(400, "PHOTO_INVALID")
			}
			photo, err = d.createContactPhotoFromUpload(ctx, st, viewerID, fileID, parts)
		} else {
			photo, err = d.createContactMarkupAvatar(ctx, st, viewerID, *sel.spec.markup)
		}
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
			if p, ok := v.(*tg.InputPhoto); ok && p != nil && p.ID != 0 {
				refs = append(refs, database.PhotoRef{ID: p.ID})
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
		if len(deleted) > 0 {
			d.pushSelfPhotoUpdate(ctx, st, userID)
		}
		if deleted == nil {
			deleted = []int64{}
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
		if offset < -1 {
			offset = -1
		}
		if offset < 0 && req.MaxID <= 0 {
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
		countOffset := offset
		if countOffset < 0 {
			countOffset = 0
		}
		if total > countOffset+len(photos) {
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
	if errors.Is(err, sql.ErrNoRows) && id != self && id == venueSearchBotID {
		// 场馆机器人播种失败（例如启动时头像路径异常）时仍让 users.getUsers / getFullUser 可用。
		user = venueBotFallbackUser()
		err = nil
	}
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

var lastPhotoID atomic.Int64

// randomPhotoID returns a time-ordered 63-bit ID. Profile photo history is ordered by
// (date DESC, id DESC) and paginated by id, so monotonic IDs keep upload order stable even when
// multiple avatars are uploaded within the same Unix second (date only has second precision).
func randomPhotoID() (int64, error) {
	for {
		now := time.Now().UnixNano()
		last := lastPhotoID.Load()
		if now <= last {
			now = last + 1
		}
		if lastPhotoID.CompareAndSwap(last, now) {
			return now, nil
		}
	}
}

func photoTL(p *database.Photo) *tg.Photo {
	var sizes []media.Size
	if len(p.Sizes) > 0 {
		_ = json.Unmarshal(p.Sizes, &sizes)
	}
	list := make([]tg.PhotoSizeClass, 0, len(sizes))
	var videos []tg.VideoSizeClass
	for _, size := range sizes {
		switch size.Kind {
		case media.SizeKindVideo:
			v := &tg.VideoSize{Type: size.Type, W: size.W, H: size.H, Size: size.Size}
			if size.VideoStartTs != 0 {
				v.SetVideoStartTs(size.VideoStartTs)
			}
			videos = append(videos, v)
		case media.SizeKindVideoEmojiMarkup:
			videos = append(videos, &tg.VideoSizeEmojiMarkup{
				EmojiID:          size.EmojiID,
				BackgroundColors: append([]int(nil), size.BackgroundColors...),
			})
		case media.SizeKindVideoStickerMarkup:
			videos = append(videos, &tg.VideoSizeStickerMarkup{
				Stickerset:       avatarStickerSetTL(size),
				StickerID:        size.StickerID,
				BackgroundColors: append([]int(nil), size.BackgroundColors...),
			})
		default:
			list = append(list, &tg.PhotoSize{Type: size.Type, W: size.W, H: size.H, Size: size.Size})
		}
	}
	if len(list) == 0 {
		w, h := p.Width, p.Height
		if w == 0 && h == 0 {
			w, h = avatarVideoSide, avatarVideoSide
		}
		list = append(list, &tg.PhotoSize{Type: "c", W: w, H: h, Size: int(p.Size)})
	}
	out := &tg.Photo{
		ID:            p.ID,
		AccessHash:    p.AccessHash,
		FileReference: currentFileReference(p.FileReference),
		Date:          p.Date,
		Sizes:         list,
		DCID:          p.DCID,
	}
	if len(videos) > 0 {
		out.VideoSizes = videos
	}
	return out
}

func avatarStickerSetTL(size media.Size) tg.InputStickerSetClass {
	if size.StickerSetID != 0 {
		return &tg.InputStickerSetID{ID: size.StickerSetID, AccessHash: size.StickerSetAccessHash}
	}
	if size.StickerSetShortName != "" {
		return &tg.InputStickerSetShortName{ShortName: size.StickerSetShortName}
	}
	switch size.StickerSetSystemKey {
	case "animated_emoji":
		return &tg.InputStickerSetAnimatedEmoji{}
	case "animated_emoji_animations":
		return &tg.InputStickerSetAnimatedEmojiAnimations{}
	case "emoji_generic_animations":
		return &tg.InputStickerSetEmojiGenericAnimations{}
	case "emoji_default_statuses":
		return &tg.InputStickerSetEmojiDefaultStatuses{}
	case "emoji_default_topic_icons":
		return &tg.InputStickerSetEmojiDefaultTopicIcons{}
	case "premium_gifts":
		return &tg.InputStickerSetPremiumGifts{}
	default:
		return &tg.InputStickerSetEmpty{}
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
