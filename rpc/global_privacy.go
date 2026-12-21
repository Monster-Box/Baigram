package rpc

import (
	"context"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

// registerGlobalPrivacyHandlers archive settings flags
func registerGlobalPrivacyHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymAccountGetGlobalPrivacySettings, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		userID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		g, err := st.GetGlobalPrivacySettings(ctx, userID)
		if err != nil {
			return nil, err
		}
		return tgGlobalPrivacySettings(g), nil
	}); err != nil {
		d.log.Warn("rpc: register getGlobalPrivacySettings", "err", err)
	}

	if err := d.table.Add(layerx.SymAccountSetGlobalPrivacySettings, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AccountSetGlobalPrivacySettingsRequest)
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
		g := database.GlobalPrivacySettings{
			ArchiveAndMuteNewNoncontactPeers: req.Settings.ArchiveAndMuteNewNoncontactPeers,
			KeepArchivedUnmuted:              req.Settings.KeepArchivedUnmuted,
			KeepArchivedFolders:              req.Settings.KeepArchivedFolders,
			HideReadMarks:                    req.Settings.HideReadMarks,
			NewNoncontactPeersRequirePremium: req.Settings.NewNoncontactPeersRequirePremium,
			DisplayGiftsButton:               req.Settings.DisplayGiftsButton,
		}
		if v, ok := req.Settings.GetNoncontactPeersPaidStars(); ok && v > 0 {
			g.NoncontactPeersPaidStars = v
		}
		if dg, ok := req.Settings.GetDisallowedGifts(); ok {
			var mask uint8
			if dg.DisallowUnlimitedStargifts {
				mask |= 1
			}
			if dg.DisallowLimitedStargifts {
				mask |= 2
			}
			if dg.DisallowUniqueStargifts {
				mask |= 4
			}
			if dg.DisallowPremiumGifts {
				mask |= 8
			}
			if dg.DisallowStargiftsFromChannels {
				mask |= 16
			}
			g.DisallowedGifts = mask
		}
		if err := st.SetGlobalPrivacySettings(ctx, userID, g); err != nil {
			return nil, err
		}
		saved, err := st.GetGlobalPrivacySettings(ctx, userID)
		if err != nil {
			return nil, err
		}
		return tgGlobalPrivacySettings(saved), nil
	}); err != nil {
		d.log.Warn("rpc: register setGlobalPrivacySettings", "err", err)
	}
}

func tgGlobalPrivacySettings(g database.GlobalPrivacySettings) *tg.GlobalPrivacySettings {
	out := &tg.GlobalPrivacySettings{}
	out.SetArchiveAndMuteNewNoncontactPeers(g.ArchiveAndMuteNewNoncontactPeers)
	out.SetKeepArchivedUnmuted(g.KeepArchivedUnmuted)
	out.SetKeepArchivedFolders(g.KeepArchivedFolders)
	out.SetHideReadMarks(g.HideReadMarks)
	out.SetNewNoncontactPeersRequirePremium(g.NewNoncontactPeersRequirePremium)
	out.SetDisplayGiftsButton(g.DisplayGiftsButton)
	if g.NoncontactPeersPaidStars > 0 {
		out.SetNoncontactPeersPaidStars(g.NoncontactPeersPaidStars)
	}
	if g.DisallowedGifts != 0 {
		m := g.DisallowedGifts
		out.SetDisallowedGifts(tg.DisallowedGiftsSettings{
			DisallowUnlimitedStargifts:    m&1 != 0,
			DisallowLimitedStargifts:      m&2 != 0,
			DisallowUniqueStargifts:       m&4 != 0,
			DisallowPremiumGifts:          m&8 != 0,
			DisallowStargiftsFromChannels: m&16 != 0,
		})
	}
	return out
}
