package rpc

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"unicode/utf16"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
	"github.com/Monster-Box/Baigram/media"
)

const maxBioLength = 70

func registerProfileHandler(d *Dispatcher) {
	if err := d.table.Add(layerx.SymAccountUpdateProfile, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AccountUpdateProfileRequest)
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

		first, last, err := parseNameUpdate(req)
		if err != nil {
			return nil, err
		}
		bio, err := parseBioUpdate(req)
		if err != nil {
			return nil, err
		}

		u, err := st.UpdateUserProfile(ctx, userID, first, last, bio)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, authErr(401, "AUTH_KEY_UNREGISTERED")
		}
		if err != nil {
			return nil, err
		}
		return d.userTLFor(ctx, st, u, userID), nil
	}); err != nil {
		d.log.Warn("rpc: register updateProfile", "err", err)
	}
}

func parseNameUpdate(req *tg.AccountUpdateProfileRequest) (first, last *string, err error) {
	if v, ok := req.GetFirstName(); ok {
		v = strings.TrimSpace(v)
		if !validName(v) {
			return nil, nil, authErr(400, "FIRSTNAME_INVALID")
		}
		first = &v
	}
	if v, ok := req.GetLastName(); ok {
		v = strings.TrimSpace(v)
		if v != "" && !validName(v) {
			return nil, nil, authErr(400, "LASTNAME_INVALID")
		}
		last = &v
	}
	return first, last, nil
}

func parseBioUpdate(req *tg.AccountUpdateProfileRequest) (*string, error) {
	if v, ok := req.GetAbout(); ok {
		if len(utf16.Encode([]rune(v))) > maxBioLength {
			return nil, authErr(400, "ABOUT_TOO_LONG")
		}
		return &v, nil
	}
	return nil, nil
}

func (d *Dispatcher) contactAvatarPhoto(ctx context.Context, st *database.Store, viewerID, targetID int64) *database.Photo {
	if viewerID == 0 || targetID == 0 || viewerID == targetID {
		return nil
	}
	photoID := d.viewerContactsFor(ctx, st, viewerID).avatarOf(targetID)
	if photoID == 0 {
		return nil
	}
	p, err := d.photos.get(ctx, st, photoID)
	if err != nil {
		return nil
	}
	return p
}

func withContactPhoto(u *database.User, p *database.Photo) *database.User {
	if p == nil {
		return u
	}
	out := *u
	out.ProfilePhotoID = p.ID
	out.ProfilePhotoDC = p.DCID
	out.ProfilePhotoThumb = p.Thumb
	return &out
}

func markPersonalPhoto(user *tg.User) {
	if user == nil {
		return
	}
	if pp, ok := user.Photo.(*tg.UserProfilePhoto); ok && pp != nil {
		pp.SetPersonal(true)
	}
}

func (d *Dispatcher) userTLFor(ctx context.Context, st *database.Store, u *database.User, viewerID int64) *tg.User {
	var vc *viewerContacts
	if u.ID != viewerID {
		vc = d.viewerContactsFor(ctx, st, viewerID)
	}
	override := d.contactAvatarPhoto(ctx, st, viewerID, u.ID)
	if override != nil {
		u = withContactPhoto(u, override)
	}
	showPhoto, err := d.canViewProfilePhoto(ctx, st, u.ID, viewerID)
	if override != nil {
		showPhoto = true
	} else if err != nil {
		showPhoto = false
	}
	user := userTLVisible(u, viewerID == u.ID, showPhoto, vc)
	if override != nil {
		markPersonalPhoto(user)
	}
	d.setUserPhotoHasVideo(ctx, st, user, showPhoto, u.ProfilePhotoID)
	user.SetStatus(d.statusForUser(ctx, st, u, viewerID))
	applySelfLangCode(ctx, user, u.ID == viewerID)
	return user
}

func applySelfLangCode(ctx context.Context, user *tg.User, self bool) {
	if !self || user == nil {
		return
	}
	if _, code, ok := sessionLanguage(ctx); ok && code != "" {
		user.SetLangCode(code)
	}
}

func (d *Dispatcher) userTLVisibleFor(ctx context.Context, st *database.Store, u *database.User, viewerID int64, showPhoto bool) *tg.User {
	var vc *viewerContacts
	if u.ID != viewerID {
		vc = d.viewerContactsFor(ctx, st, viewerID)
	}
	override := d.contactAvatarPhoto(ctx, st, viewerID, u.ID)
	if override != nil {
		u = withContactPhoto(u, override)
		showPhoto = true
	}
	user := userTLVisible(u, viewerID == u.ID, showPhoto, vc)
	if override != nil {
		markPersonalPhoto(user)
	}
	d.setUserPhotoHasVideo(ctx, st, user, showPhoto, u.ProfilePhotoID)
	user.SetStatus(d.statusForUser(ctx, st, u, viewerID))
	applySelfLangCode(ctx, user, u.ID == viewerID)
	return user
}

func (d *Dispatcher) profilePhotoHasVideo(ctx context.Context, st *database.Store, photoID int64) bool {
	if photoID == 0 {
		return false
	}
	p, err := d.photos.get(ctx, st, photoID)
	if err != nil || p == nil {
		return false
	}
	return media.PhotoHasVideo(p.Sizes)
}

func (d *Dispatcher) setUserPhotoHasVideo(ctx context.Context, st *database.Store, user *tg.User, showPhoto bool, photoID int64) {
	if !showPhoto || user == nil || photoID == 0 {
		return
	}
	pp, ok := user.Photo.(*tg.UserProfilePhoto)
	if !ok || pp == nil {
		return
	}
	if d.profilePhotoHasVideo(ctx, st, photoID) {
		pp.SetHasVideo(true)
	}
}

func userTLVisible(u *database.User, self, showPhoto bool, vc *viewerContacts) *tg.User {
	user := &tg.User{ID: u.ID}
	if u.AccessHash != 0 {
		user.SetAccessHash(u.AccessHash)
	}
	if self {
		user.SetSelf(true)
	}
	user.SetFirstName(u.FirstName)
	user.SetLastName(u.LastName)
	if u.Username != "" {
		user.SetUsername(u.Username)
	}
	if self || u.ID == OfficialUserID {
		user.SetPhone(u.Phone)
	}
	if !self {
		if vc.isContact(u.ID) {
			user.SetContact(true)
		}
		if vc.isMutual(u.ID) {
			user.SetMutualContact(true)
		}
	}
	// official service account badge, mirrors Telegram 777000
	if u.ID == OfficialUserID {
		user.SetVerified(true)
		user.SetSupport(true)
	}
	// 内置场馆搜索机器人（foursquare）
	if isVenueBotID(u.ID) {
		user.SetBot(true)
		user.SetBotInlineGeo(true)
		// TDesktop 用 bot_info_version >= 0 才会创建 BotInfo（isBot() 依赖它）
		user.SetBotInfoVersion(1)
	}
	if u.Premium {
		user.SetPremium(true)
	}
	if u.Deleted {
		user.SetDeleted(true)
	}
	if showPhoto && u.ProfilePhotoID != 0 {
		dc := u.ProfilePhotoDC
		if dc == 0 {
			dc = photoDC
		}
		photo := &tg.UserProfilePhoto{PhotoID: u.ProfilePhotoID, DCID: dc}
		if len(u.ProfilePhotoThumb) > 0 {
			photo.SetStrippedThumb(u.ProfilePhotoThumb)
		}
		user.SetPhoto(photo)
	}
	return user
}
