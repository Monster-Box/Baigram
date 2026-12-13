package rpc

import (
	"context"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func registerFullUserHandler(d *Dispatcher) {
	if err := d.table.Add(layerx.SymUsersGetFullUser, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.UsersGetFullUserRequest)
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

		u, err := resolveUserRef(ctx, st, req.ID, viewerID)
		if err != nil {
			return nil, err
		}
		self := u.ID == viewerID
		showPhoto, err := d.canViewProfilePhoto(ctx, st, u.ID, viewerID)
		if err != nil {
			return nil, err
		}
		showAbout, err := d.canViewAbout(ctx, st, u.ID, viewerID)
		if err != nil {
			return nil, err
		}
		showBirthday := self
		if !self {
			ok, err := d.canViewPrivacy(ctx, st, u.ID, viewerID, database.PrivacyKeyBirthday)
			if err != nil {
				return nil, err
			}
			showBirthday = ok
		}
		voiceAllowed := true
		if !self {
			ok, err := d.canViewPrivacy(ctx, st, u.ID, viewerID, database.PrivacyKeyVoiceMessages)
			if err != nil {
				return nil, err
			}
			voiceAllowed = ok
		}

		full := &tg.UserFull{
			ID:             u.ID,
			Settings:       tg.PeerSettings{},
			NotifySettings: tg.PeerNotifySettings{},
		}
		full.SetCanPinMessage(true)
		if top, err := st.TopPinnedMessageID(ctx, viewerID, u.ID); err == nil && top > 0 {
			full.SetPinnedMsgID(int(top))
		}
		if showAbout && u.Bio != "" {
			full.SetAbout(u.Bio) //bio简介
		}
		if showPhoto && u.ProfilePhotoID != 0 {
			if p, err := d.photos.get(ctx, st, u.ProfilePhotoID); err == nil && p != nil {
				full.SetProfilePhoto(photoTL(p)) //头像
			}
		}
		if override := d.contactAvatarPhoto(ctx, st, viewerID, u.ID); override != nil {
			full.SetPersonalPhoto(photoTL(override))
		}
		if !self {
			note, err := st.GetContactNote(ctx, viewerID, u.ID)
			if err != nil {
				return nil, err
			}
			if note != "" {
				full.SetNote(tg.TextWithEntities{Text: note})
			}
		}
		if !voiceAllowed {
			full.SetVoiceMessagesForbidden(true)
		}
		if !self {
			if disabled, err := st.PeerTranslationsDisabled(ctx, viewerID, u.ID); err == nil && disabled {
				full.SetTranslationsDisabled(true)
			}
		}
		if showBirthday && u.BirthdayDay != 0 && u.BirthdayMonth != 0 {
			b := tg.Birthday{Day: u.BirthdayDay, Month: u.BirthdayMonth}
			if u.BirthdayYear != 0 {
				b.SetYear(u.BirthdayYear)
			}
			full.SetBirthday(b)
		}

		aliases := d.contactAliasMapFor(ctx, st, viewerID, u.ID)
		user := d.userTLVisibleFor(ctx, st, contactDisplay(u, aliases), viewerID, showPhoto)
		d.setVisiblePhone(ctx, st, user, u, viewerID)
		return &tg.UsersUserFull{
			FullUser: *full,
			Users:    []tg.UserClass{user},
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register getFullUser", "err", err)
	}
}
