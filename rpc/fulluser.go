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
		if showMusic, err := d.canViewPrivacy(ctx, st, u.ID, viewerID, privacyKeySavedMusic); err != nil {
			return nil, err
		} else if showMusic {
			if ids, err := st.SavedMusicIDs(ctx, u.ID); err != nil {
				return nil, err
			} else if len(ids) > 0 {
				if docs, err := orderedSavedMusicDocuments(ctx, st, ids[:1]); err != nil {
					return nil, err
				} else if len(docs) > 0 {
					full.SetSavedMusic(docs[0])
				}
			}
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
		// 语音/视频能力 + 是否被隐私拦：phone_calls_available 表示对方支持通话，
		// phone_calls_private 表示对方隐私设置禁止你打（跟 P2P 无关，P2P 在 confirmCall 时另算）
		// 机器人不支持通话：不设置 phone_calls_available/video_calls_available，客户端因此不显示呼叫按钮。
		if !self && !isVenueBotID(u.ID) {
			callsAllowed, err := d.canViewPrivacy(ctx, st, u.ID, viewerID, database.PrivacyKeyPhoneCall)
			if err != nil {
				return nil, err
			}
			// 对方支持通话（能力位，恒真）；是否被隐私拦截由 phone_calls_private 表达
			full.SetPhoneCallsAvailable(true) // 语音
			full.SetVideoCallsAvailable(true) // 视频
			if !callsAllowed {
				full.SetPhoneCallsPrivate(true)
			}
		}
		// 机器人资料：简介（What can this bot do）与隐私政策链接（.env TPA）；不设置 description_photo，
		// 避免 "What can this bot do" 区域重复显示头像图片。
		if isVenueBotID(u.ID) {
			info := tg.BotInfo{}
			info.SetUserID(u.ID)
			info.SetDescription(venueSearchBotBio)
			if policy := botPrivacyPolicy(); policy != "" {
				info.SetPrivacyPolicyURL(policy)
			}
			full.SetBotInfo(info)
		}
		if showBirthday && u.BirthdayDay != 0 && u.BirthdayMonth != 0 {
			b := tg.Birthday{Day: u.BirthdayDay, Month: u.BirthdayMonth}
			if u.BirthdayYear != 0 {
				b.SetYear(u.BirthdayYear)
			}
			full.SetBirthday(b)
		}
		// written by @showurl
		if !self {
			if ttl, _, err := st.ChatHistoryTTL(ctx, viewerID, u.ID); err == nil && ttl > 0 {
				full.SetTTLPeriod(ttl)
			}
		}
		if emoticon, err := st.ChatTheme(ctx, viewerID, u.ID); err == nil && emoticon != "" {
			full.SetTheme(&tg.ChatTheme{Emoticon: emoticon})
		}
		if wp, ok, overridden, err := d.resolveStoredChatWallPaper(ctx, st, viewerID, u.ID); err == nil {
			if ok && wp != nil {
				full.SetWallpaper(wp)
			}
			if overridden {
				full.SetWallpaperOverridden(true)
			}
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
