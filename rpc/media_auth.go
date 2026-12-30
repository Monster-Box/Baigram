package rpc

import (
	"context"

	"github.com/Monster-Box/Baigram/database"
)

func (d *Dispatcher) canViewDocument(ctx context.Context, st *database.Store, caller int64, doc *database.Document) (bool, error) {
	if doc.OwnerID == caller {
		return true, nil
	}
	referenced, err := st.MessageReferencesMedia(ctx, caller, database.MediaKindDocument, doc.ID)
	if err != nil || referenced {
		return referenced, err
	}
	owners, err := st.SavedMusicOwners(ctx, doc.ID)
	if err != nil {
		return false, err
	}
	for _, ownerID := range owners {
		visible, err := d.canViewPrivacy(ctx, st, ownerID, caller, privacyKeySavedMusic)
		if err != nil {
			return false, err
		}
		if visible {
			return true, nil
		}
	}
	return false, nil
}

func (d *Dispatcher) canViewBasicGroupPhotoOrInvite(ctx context.Context, st *database.Store, caller, photoID int64) (bool, error) {
	visible, err := st.CanViewBasicGroupPhoto(ctx, caller, photoID)
	if err != nil || visible {
		return visible, err
	}
	return st.CanViewBasicGroupInvitePhoto(ctx, caller, photoID)
}

func (d *Dispatcher) canViewPhoto(ctx context.Context, st *database.Store, caller int64, p *database.Photo) (bool, error) {
	if p.OwnerID < 0 {
		return d.canViewBasicGroupPhotoOrInvite(ctx, st, caller, p.ID)
	}
	if isPreview, err := st.IsWebPreviewPhoto(ctx, p.ID); err != nil {
		return false, err
	} else if isPreview {
		return true, nil
	}
	if p.OwnerID == caller {
		return true, nil
	}
	referenced, err := st.MessageReferencesMedia(ctx, caller, database.MediaKindPhoto, p.ID)
	if err != nil {
		return false, err
	}
	if referenced {
		return true, nil
	}
	// Profile photos keep a positive file_id (uploaded avatar's file row or the standalone
	// avatar photo id); message photos use file_id=0 and are only reachable through their
	// message reference above. Any live profile photo in the owner's history is viewable,
	// not only the current one.
	if p.FileID == 0 {
		return d.canViewBasicGroupPhotoOrInvite(ctx, st, caller, p.ID)
	}
	owner, err := st.GetUserByID(ctx, p.OwnerID)
	if err != nil {
		return false, err
	}
	if owner == nil {
		return false, nil
	}
	return d.canViewProfilePhoto(ctx, st, owner.ID, caller)
}

func (d *Dispatcher) canReuseDocument(ctx context.Context, st *database.Store, caller int64, doc *database.Document) (bool, error) {
	if doc.OwnerID == caller {
		return true, nil
	}
	return st.MediaReusableByUser(ctx, caller, database.MediaKindDocument, doc.ID)
}

func (d *Dispatcher) canReusePhoto(ctx context.Context, st *database.Store, caller int64, p *database.Photo) (bool, error) {
	if p.OwnerID < 0 {
		return false, nil
	}
	if p.OwnerID == caller {
		return true, nil
	}
	reusable, err := st.MediaReusableByUser(ctx, caller, database.MediaKindPhoto, p.ID)
	if err != nil {
		return false, err
	}
	if reusable {
		return true, nil
	}
	owner, err := st.GetUserByID(ctx, p.OwnerID)
	if err != nil {
		return false, err
	}
	if owner == nil || owner.ProfilePhotoID != p.ID {
		return false, nil
	}
	return d.canViewProfilePhoto(ctx, st, p.OwnerID, caller)
}
