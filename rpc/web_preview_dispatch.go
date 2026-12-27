package rpc

import (
	"context"
	"encoding/json"
	"time"

	"github.com/Monster-Box/Baigram/database"
	"github.com/gotd/td/tg"
)

// webPageResolveJob is an async link-preview backfill for a just-sent text
// message carrying a pending placeholder.
type webPageResolveJob struct {
	senderID int64
	peerID   int64
	msgID    int
	text     string
	url      string
}

// previewBackend binds the process-wide resolver to the request's store and
// photo-minting dependencies.
func (d *Dispatcher) previewBackend(st *database.Store) previewBackend {
	b := previewBackend{store: st}
	if st == nil {
		return b
	}
	b.loadPhoto = func(ctx context.Context, photoID int64) (*tg.Photo, error) {
		p, err := st.GetLivePhoto(ctx, photoID)
		if err != nil || p == nil {
			return nil, err
		}
		return photoTL(p), nil
	}
	b.mintPhoto = func(ctx context.Context, data []byte, width, height int) (*tg.Photo, int64, error) {
		ms, err := d.mediaStore()
		if err != nil {
			return nil, 0, err
		}
		photoID, err := randomPhotoID()
		if err != nil {
			return nil, 0, err
		}
		sizes, thumb, err := ms.WritePhoto(ctx, photoID, data)
		if err != nil {
			return nil, 0, err
		}
		sizesJSON, err := json.Marshal(sizes)
		if err != nil {
			ms.DeletePhoto(photoID, nil)
			return nil, 0, err
		}
		accessHash, fileRef, err := photoSecrets()
		if err != nil {
			ms.DeletePhoto(photoID, sizesJSON)
			return nil, 0, err
		}
		photo := &database.Photo{
			ID: photoID, OwnerID: OfficialUserID, AccessHash: accessHash,
			FileReference: fileRef, Date: int(time.Now().Unix()), DCID: 2,
			Width: width, Height: height, Size: int64(len(data)),
			Sizes: sizesJSON, Thumb: thumb,
		}
		if err := st.CreateWebPreviewPhoto(ctx, photo); err != nil {
			ms.DeletePhoto(photoID, sizesJSON)
			return nil, 0, err
		}
		d.photos.invalidate(photoID)
		return photoTL(photo), photoID, nil
	}
	return b
}

// webPreview resolves the first link in a message for the interactive
// getWebPagePreview RPC (short budget: cache hit returns immediately, a miss
// cannot pin a gateway worker on a slow upstream).
func (d *Dispatcher) webPreview(ctx context.Context, st *database.Store, text string, entities ...[]tg.MessageEntityClass) tg.MessageMediaClass {
	if d.webPreviews == nil || st == nil {
		return &tg.MessageMediaEmpty{}
	}
	var ents []tg.MessageEntityClass
	if len(entities) > 0 {
		ents = entities[0]
	}
	normalized, ok := firstPreviewURL(text, ents)
	if !ok {
		return &tg.MessageMediaEmpty{}
	}
	fctx, cancel := context.WithTimeout(ctx, webpageRequestBudget)
	defer cancel()
	card, err := d.webPreviews.resolve(fctx, d.previewBackend(st), normalized)
	if err != nil || card.State != webPreviewStateDone {
		return &tg.MessageMediaEmpty{}
	}
	return card.media()
}


func (d *Dispatcher) maybeEnqueueWebPageResolve(ctx context.Context, senderID, peerID int64, msgID int, text string, entities []byte) {
	if d.webPreviews == nil || msgID <= 0 || senderID == 0 || peerID == 0 {
		return
	}
	normalized, ok := firstPreviewURL(text, decodeMessageEntities(entities))
	if !ok {
		return
	}
	st := d.store
	if st == nil {
		return
	}
	// A cached done card was already attached to the send echo; no async swap needed.
	if _, found := d.webPreviewCardForURL(context.Background(), st, normalized); found {
		return
	}
	if err := d.allowWebPreviewRequest(ctx, st, senderID); err != nil {
		return
	}
	select {
	case d.webPreviews.resolveSem <- struct{}{}:
	default:
		return
	}
	job := webPageResolveJob{senderID: senderID, peerID: peerID, msgID: msgID, text: text, url: normalized}
	go func() {
		defer func() { <-d.webPreviews.resolveSem }()
		base := d.timerCtx
		if base == nil {
			base = context.Background()
		}
		ctx, cancel := context.WithTimeout(base, webPageResolveTimeout)
		defer cancel()
		d.resolvePendingWebPage(ctx, st, job)
	}()
}

func (d *Dispatcher) resolvePendingWebPage(ctx context.Context, st *database.Store, job webPageResolveJob) {
	card, err := d.webPreviews.resolve(ctx, d.previewBackend(st), job.url)
	if err != nil {
		return // transient failure: leave placeholder pending, retryable
	}
	// Idempotency: only swap a still-pending placeholder on an unchanged message.
	msg, err := st.GetMessageInConv(ctx, job.senderID, job.peerID, int64(job.msgID))
	if err != nil || msg == nil || msg.Text != job.text || msg.MediaKind != "" ||
		msg.FromID != job.senderID || msg.ToID != job.peerID {
		return
	}
	if d.push == nil {
		return
	}
	page := card.webPage()
	senderPts, _, _, _ := st.GetUserState(ctx, job.senderID)
	peerPts, _, _, _ := st.GetUserState(ctx, job.peerID)
	upd := &tg.Updates{
		Updates: []tg.UpdateClass{&tg.UpdateWebPage{Webpage: page, Pts: senderPts}},
		Users:   []tg.UserClass{},
		Chats:   []tg.ChatClass{},
		Date:    int(time.Now().Unix()),
		Seq:     0,
	}
	d.push(job.senderID, upd)
	if job.peerID != job.senderID {
		peerUpd := &tg.Updates{
			Updates: []tg.UpdateClass{&tg.UpdateWebPage{Webpage: page, Pts: peerPts}},
			Users:   []tg.UserClass{},
			Chats:   []tg.ChatClass{},
			Date:    int(time.Now().Unix()),
			Seq:     0,
		}
		d.push(job.peerID, peerUpd)
	}
}

// webPreviewCardForURL exposes a cache-only lookup for callers that need the
// card itself (e.g. payload projection) without triggering an outbound fetch.
func (d *Dispatcher) webPreviewCardForURL(ctx context.Context, st *database.Store, rawURL string) (webPreviewCard, bool) {
	if d.webPreviews == nil || st == nil {
		return webPreviewCard{}, false
	}
	card, ok := d.webPreviews.lookup(ctx, d.previewBackend(st), rawURL)
	if ok && card.State == webPreviewStateDone {
		return card, true
	}
	return webPreviewCard{}, false
}
