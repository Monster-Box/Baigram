package rpc

import (
	"context"

	"github.com/Monster-Box/Baigram/database"
)

func (d *Dispatcher) canViewDocument(ctx context.Context, st *database.Store, caller int64, doc *database.Document) (bool, error) {
	if doc.OwnerID == caller {
		return true, nil
	}
	return st.MessageReferencesMedia(ctx, caller, database.MediaKindDocument, doc.ID)
}

func (d *Dispatcher) canViewPhoto(ctx context.Context, st *database.Store, caller int64, p *database.Photo) (bool, error) {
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
	owner, err := st.GetUserByID(ctx, p.OwnerID)
	if err != nil {
		return false, err
	}
	if owner == nil || owner.ProfilePhotoID != p.ID {
		return false, nil
	}
	return d.canViewProfilePhoto(ctx, st, p.OwnerID, caller)
}

func (d *Dispatcher) canReuseDocument(ctx context.Context, st *database.Store, caller int64, doc *database.Document) (bool, error) {
	if doc.OwnerID == caller {
		return true, nil
	}
	return st.MediaReusableByUser(ctx, caller, database.MediaKindDocument, doc.ID)
}

func (d *Dispatcher) canReusePhoto(ctx context.Context, st *database.Store, caller int64, p *database.Photo) (bool, error) {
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
