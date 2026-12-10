package rpc

import (
	"context"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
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
			full.SetAbout(u.Bio)//bio简介
		}
		if showPhoto && u.ProfilePhotoID != 0 {
			if p, err := d.photos.get(ctx, st, u.ProfilePhotoID); err == nil && p != nil {
				full.SetProfilePhoto(photoTL(p))//头像
			}
		}
		if self && u.BirthdayDay != 0 && u.BirthdayMonth != 0 {
			b := tg.Birthday{Day: u.BirthdayDay, Month: u.BirthdayMonth}
			if u.BirthdayYear != 0 {
				b.SetYear(u.BirthdayYear)
			}
			full.SetBirthday(b)//todo:临时处理只给自己带生日
		}

		user := d.userTLVisibleFor(ctx, st, u, viewerID, showPhoto)
		d.setVisiblePhone(ctx, st, user, u, viewerID)
		return &tg.UsersUserFull{
			FullUser: *full,
			Users:    []tg.UserClass{user},
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register getFullUser", "err", err)
	}
}
