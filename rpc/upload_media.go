package rpc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func (d *Dispatcher) serveDocumentFile(ctx context.Context, st *database.Store, caller int64, loc *tg.InputDocumentFileLocation, offset int64, limit int) (tg.UploadFileClass, error) {
	if loc.ID == 0 {
		return nil, authErr(400, "LOCATION_INVALID")
	}
	if emojiDoc, ok := lookupEmojiDocument(loc.ID); ok {
		return d.serveEmojiDocumentFile(loc, emojiDoc, offset, limit)
	}
	// Wallpaper and theme catalogs may share a document ID while issuing
	// different file references; try every candidate that matches the access
	// hash and accept the pair whose reference validates.
	var catalogDocs []*wallPaperDoc
	if wpDoc, ok := lookupWallPaperDocument(loc.ID); ok {
		catalogDocs = append(catalogDocs, wpDoc)
	}
	if themeDoc, ok := lookupThemeDocument(loc.ID); ok {
		catalogDocs = append(catalogDocs, themeDoc)
	}
	if len(catalogDocs) > 0 {
		var refErr error
		for _, doc := range catalogDocs {
			if loc.AccessHash != doc.accessHash {
				continue
			}
			out, err := d.serveWallPaperDocumentFile(loc, doc, offset, limit)
			if err == nil {
				return out, nil
			}
			if refErr == nil {
				refErr = err
			}
		}
		if refErr != nil {
			return nil, refErr
		}
		return nil, authErr(400, "FILE_ID_INVALID")
	}
	doc, err := d.documents.get(ctx, st, loc.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, authErr(400, "FILE_ID_INVALID")
	}
	if err != nil {
		return nil, err
	}
	if doc.AccessHash != loc.AccessHash {
		return nil, authErr(400, "FILE_ID_INVALID")
	}
	if err := checkFileReference(doc.FileReference, loc.FileReference); err != nil {
		return nil, err
	}
	allowed, err := d.canViewDocument(ctx, st, caller, doc)
	if err != nil {
		return nil, err
	}
	if !allowed {
		if ok, err := st.CustomWallPaperDocumentExists(ctx, doc.ID); err == nil && ok {
			allowed = true
		}
	}
	if !allowed {
		if ok, err := st.CloudThemeDocumentExists(ctx, doc.ID); err == nil && ok {
			allowed = true
		}
	}
	if !allowed {
		mediaStats.downloadsDenied.Add(1)
		return nil, authErr(400, "FILE_ID_INVALID")
	}
	locationKey := fmt.Sprintf("doc:%d", doc.ID)
	if loc.ThumbSize != "" {
		locationKey = fmt.Sprintf("doc:%d:%s", doc.ID, loc.ThumbSize)
	}
	objectKey := locationKey
	blob, err := d.blobs.get(ctx, st, locationKey)
	if errors.Is(err, sql.ErrNoRows) {
		if loc.ThumbSize == "" {
			return nil, authErr(400, "LOCATION_INVALID")
		}
	} else if err != nil {
		return nil, err
	} else {
		objectKey = blob.ObjectKey
	}
	ms, err := d.mediaStore()
	if err != nil {
		return nil, err
	}
	data, ok := ms.ReadBlob(ctx, objectKey, offset, limit)
	if !ok {
		return nil, authErr(400, "LOCATION_INVALID")
	}
	return &tg.UploadFile{Type: storageType(data), Mtime: doc.Date, Bytes: data}, nil
}
