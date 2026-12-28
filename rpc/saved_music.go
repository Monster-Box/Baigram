package rpc

import (
	"context"
	"database/sql"
	"errors"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

const (
	maxSavedMusicPageSize = 100
	privacyKeySavedMusic  = "saved_music"
)

func registerSavedMusicHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymAccountSaveMusic, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AccountSaveMusicRequest)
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
		docID, accessHash, ok := inputDocumentIdentity(req.ID)
		if !ok {
			return nil, authErr(400, "DOCUMENT_INVALID")
		}
		doc, err := st.GetDocument(ctx, docID)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && doc.AccessHash != accessHash) {
			return nil, authErr(400, "DOCUMENT_INVALID")
		}
		if err != nil {
			return nil, err
		}
		if !req.Unsave {
			if !documentIsMusic(doc) {
				return nil, authErr(400, "DOCUMENT_INVALID")
			}
			allowed, err := d.canViewDocument(ctx, st, userID, doc)
			if err != nil {
				return nil, err
			}
			if !allowed {
				return nil, authErr(400, "DOCUMENT_INVALID")
			}
		}
		afterID := int64(0)
		if after, exists := req.GetAfterID(); exists {
			var valid bool
			afterID, _, valid = inputDocumentIdentity(after)
			if !valid || afterID == docID {
				return nil, authErr(400, "DOCUMENT_INVALID")
			}
		}
		if err := st.SaveMusic(ctx, userID, docID, afterID, req.Unsave); errors.Is(err, sql.ErrNoRows) {
			return nil, authErr(400, "DOCUMENT_INVALID")
		} else if err != nil {
			return nil, err
		}
		return &tg.BoolTrue{}, nil
	}); err != nil {
		d.log.Warn("rpc: register saveMusic", "err", err)
	}

	if err := d.table.Add(layerx.SymAccountGetSavedMusicIDs, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.AccountGetSavedMusicIDsRequest)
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
		ids, err := st.SavedMusicIDs(ctx, userID)
		if err != nil {
			return nil, err
		}
		if req.Hash != 0 && req.Hash == savedMusicHash(ids) {
			return &tg.AccountSavedMusicIDsNotModified{}, nil
		}
		return &tg.AccountSavedMusicIDs{IDs: ids}, nil
	}); err != nil {
		d.log.Warn("rpc: register getSavedMusicIds", "err", err)
	}

	if err := d.table.Add(layerx.SymUsersGetSavedMusic, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.UsersGetSavedMusicRequest)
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
		owner, err := resolveUserRef(ctx, st, req.ID, viewerID)
		if err != nil {
			return nil, err
		}
		visible, err := d.canViewPrivacy(ctx, st, owner.ID, viewerID, privacyKeySavedMusic)
		if err != nil {
			return nil, err
		}
		if !visible {
			return &tg.UsersSavedMusic{Count: 0, Documents: []tg.DocumentClass{}}, nil
		}
		ids, err := st.SavedMusicIDs(ctx, owner.ID)
		if err != nil {
			return nil, err
		}
		if req.Hash != 0 && req.Hash == savedMusicHash(ids) {
			return &tg.UsersSavedMusicNotModified{}, nil
		}
		offset := req.Offset
		if offset < 0 {
			offset = 0
		}
		if offset > len(ids) {
			offset = len(ids)
		}
		limit := req.Limit
		if limit <= 0 || limit > maxSavedMusicPageSize {
			limit = maxSavedMusicPageSize
		}
		end := offset + limit
		if end > len(ids) {
			end = len(ids)
		}
		docs, err := orderedSavedMusicDocuments(ctx, st, ids[offset:end])
		if err != nil {
			return nil, err
		}
		return &tg.UsersSavedMusic{Count: len(ids), Documents: docs}, nil
	}); err != nil {
		d.log.Warn("rpc: register getSavedMusic", "err", err)
	}

	if err := d.table.Add(layerx.SymUsersGetSavedMusicByID, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.UsersGetSavedMusicByIDRequest)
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
		owner, err := resolveUserRef(ctx, st, req.ID, viewerID)
		if err != nil {
			return nil, err
		}
		visible, err := d.canViewPrivacy(ctx, st, owner.ID, viewerID, privacyKeySavedMusic)
		if err != nil {
			return nil, err
		}
		if !visible {
			return &tg.UsersSavedMusic{Count: 0, Documents: []tg.DocumentClass{}}, nil
		}
		ids, err := st.SavedMusicIDs(ctx, owner.ID)
		if err != nil {
			return nil, err
		}
		allowed := make(map[int64]bool, len(ids))
		for _, id := range ids {
			allowed[id] = true
		}
		requested := make([]int64, 0, len(req.Documents))
		for _, item := range req.Documents {
			id, _, valid := inputDocumentIdentity(item)
			if valid && allowed[id] {
				requested = append(requested, id)
			}
		}
		docs, err := orderedSavedMusicDocuments(ctx, st, requested)
		if err != nil {
			return nil, err
		}
		return &tg.UsersSavedMusic{Count: len(docs), Documents: docs}, nil
	}); err != nil {
		d.log.Warn("rpc: register getSavedMusicByID", "err", err)
	}
}

func inputDocumentIdentity(value tg.InputDocumentClass) (id, accessHash int64, ok bool) {
	doc, ok := value.(*tg.InputDocument)
	if !ok || doc.ID <= 0 || doc.AccessHash == 0 {
		return 0, 0, false
	}
	return doc.ID, doc.AccessHash, true
}

func documentIsMusic(doc *database.Document) bool {
	if doc == nil {
		return false
	}
	for _, attr := range doc.Attributes {
		if attr.Kind == database.DocAttrAudio && !attr.Voice {
			return true
		}
	}
	return false
}

func orderedSavedMusicDocuments(ctx context.Context, st *database.Store, ids []int64) ([]tg.DocumentClass, error) {
	if len(ids) == 0 {
		return []tg.DocumentClass{}, nil
	}
	stored, err := st.GetDocuments(ctx, ids)
	if err != nil {
		return nil, err
	}
	byID := make(map[int64]*database.Document, len(stored))
	for _, doc := range stored {
		byID[doc.ID] = doc
	}
	docs := make([]tg.DocumentClass, 0, len(ids))
	for _, id := range ids {
		if doc := byID[id]; doc != nil {
			docs = append(docs, documentTL(doc))
		}
	}
	return docs, nil
}

func savedMusicHash(ids []int64) int64 {
	var hash int64
	for _, id := range ids {
		hash = hash*20261 + id + 0x80000000
	}
	return hash
}
