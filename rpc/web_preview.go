package rpc

import (
	"bytes"
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/Monster-Box/Baigram/database"
	"github.com/gotd/td/tg"
	"golang.org/x/net/html"
	"golang.org/x/net/publicsuffix"
	"golang.org/x/sync/singleflight"
)

const (
	webPreviewStateDone  = "done"
	webPreviewStateEmpty = "empty"

	webpageRequestTimeout = 15 * time.Second
	webpageTotalTimeout   = 20 * time.Second
	webpageRequestBudget  = 6 * time.Second
	webPageResolveTimeout = 30 * time.Second
	webpageMaxRedirects   = 5
	// DefaultWebPagePreviewMaxBytes bounds both HTML and preview image bodies;
	// head metadata lives at the top of the page.
	DefaultWebPagePreviewMaxBytes = int64(5 << 20)
	// DefaultWebPagePreviewRatePerMin is the global per-minute outbound fetch
	// limit (typed preview and async send resolution share this budget).
	DefaultWebPagePreviewRatePerMin = 300
	webpageRateWindow               = time.Minute
	maxWebpageImagePixels           = int64(25_000_000)
	maxInlinePreviewImage           = 256 << 10
	webpageCacheMaxEntries          = 4096
	webpageCacheMaxBytes            = 32 << 20
	webpageCacheTTL                 = 10 * time.Minute
	webpageTitleMaxBytes            = 512
	webpageDescriptionMaxBytes      = 4096
	webpageSiteNameMaxBytes         = 255
	webpageAuthorMaxBytes           = 255
	webpageTypeMaxBytes             = 64
	webpageDisplayURLMaxBytes       = 512
	// webPageRefreshTTL is the staleness threshold for an L3 card; over-age
	// cards are returned immediately and refreshed in the background.
	webPageRefreshTTL         = 24 * time.Hour
	webPageRefreshConcurrency = 8
	webPageResolveConcurrency = 16
	// webPagePendingLifetime is the absolute deadline carried by a pending
	// placeholder. TDesktop and DrKLO treat webPagePending.date as a deadline
	// rather than a start time, so it must exceed the resolver's max duration.
	webPagePendingLifetime = 2 * time.Minute

	webpageUserAgent = "Baigram (like TwitterBot)" // useragent : telegram belike: TelegramBot (like TwitterBot)
	// you can edit it but may be blocked by some website
	//so use TelegramBot (like TwitterBot)?
	acceptHTML  = "text/html,application/xhtml+xml"
	acceptImage = "image/*"
)

var (
	errWebPageTerminal       = errors.New("web page terminal")
	errBlockedPreviewAddress = errors.New("blocked address (SSRF guard)")
)

func terminalPreviewErr(msg string) error {
	return fmt.Errorf("%w: %s", errWebPageTerminal, msg)
}

// webPreviewCard is the snapshot stored in L1/L3 and projected to TL.
type webPreviewCard struct {
	State         string
	ID            int64
	URL           string
	DisplayURL    string
	Type          string
	SiteName      string
	Title         string
	Description   string
	Author        string
	Hash          int
	HasLargeMedia bool
	PhotoID       int64
	Photo         *tg.Photo
	Image         []byte
	ImageWidth    int
	ImageHeight   int
	RefreshedAt   int64
}

func (c webPreviewCard) webPage() tg.WebPageClass {
	if c.State != webPreviewStateDone {
		return &tg.WebPageEmpty{ID: c.ID, URL: c.URL}
	}
	page := &tg.WebPage{
		ID:            c.ID,
		URL:           c.URL,
		DisplayURL:    c.DisplayURL,
		Hash:          c.Hash,
		HasLargeMedia: c.HasLargeMedia,
	}
	if c.Type != "" {
		page.SetType(c.Type)
	}
	if c.SiteName != "" {
		page.SetSiteName(c.SiteName)
	}
	if c.Title != "" {
		page.SetTitle(c.Title)
	}
	if c.Description != "" {
		page.SetDescription(c.Description)
	}
	if c.Author != "" {
		page.SetAuthor(c.Author)
	}
	if c.Photo != nil {
		page.SetPhoto(c.Photo)
	} else if len(c.Image) > 0 {
		page.SetPhoto(&tg.Photo{
			ID: c.ID, AccessHash: 1, FileReference: []byte{},
			Date: int(time.Now().Unix()), DCID: 2,
			Sizes: []tg.PhotoSizeClass{&tg.PhotoCachedSize{
				Type: "m", W: c.ImageWidth, H: c.ImageHeight, Bytes: c.Image,
			}},
		})
	}
	return page
}

func (c webPreviewCard) media() tg.MessageMediaClass {
	m := &tg.MessageMediaWebPage{Webpage: c.webPage()}
	applyWebPagePresentation(m, 0)
	return m
}

// webPageForceFlags translates client-supplied InputMediaWebPage size flags
// (Enlarge Photo / Shrink Photo) into persisted media_flags bits.
func webPageForceFlags(in tg.InputMediaClass) int {
	wp, ok := in.(*tg.InputMediaWebPage)
	if !ok {
		return 0
	}
	switch {
	case wp.ForceLargeMedia:
		return database.MediaFlagForceLarge
	case wp.ForceSmallMedia:
		return database.MediaFlagForceSmall
	}
	return 0
}

// applyWebPagePresentation projects the stored presentation bits onto the TL
// wrapper. With no stored override the server emits neither force flag and
// lets the client choose based on webPage.has_large_media.
func applyWebPagePresentation(m *tg.MessageMediaWebPage, flags int) {
	switch {
	case flags&database.MediaFlagForceLarge != 0:
		m.SetForceLargeMedia(true)
		m.SetForceSmallMedia(false)
	case flags&database.MediaFlagForceSmall != 0:
		m.SetForceLargeMedia(false)
		m.SetForceSmallMedia(true)
	default:
		m.SetForceLargeMedia(false)
		m.SetForceSmallMedia(false)
	}
}

// webPreviewStore is the durable L3 surface used by the resolver.
type webPreviewStore interface {
	GetWebPreview(ctx context.Context, hash string) (*database.WebPreview, error)
	PutWebPreview(ctx context.Context, hash string, p database.WebPreview) error
	GetLivePhoto(ctx context.Context, id int64) (*database.Photo, error)
	CreateWebPreviewPhoto(ctx context.Context, p *database.Photo) error
}

// previewBackend carries per-request store and photo-minting dependencies while
// the resolver's cache, rate limiter and HTTP client stay process-wide.
type previewBackend struct {
	store     webPreviewStore
	mintPhoto func(ctx context.Context, data []byte, width, height int) (*tg.Photo, int64, error)
	loadPhoto func(ctx context.Context, photoID int64) (*tg.Photo, error)
	userAgent string
}

type webPreviewResolver struct {
	client     *http.Client
	maxBytes   int64
	rateLimit  int
	cache      *previewCache
	refreshSem chan struct{}
	resolveSem chan struct{}
	now        func() time.Time

	mu         sync.Mutex
	fetchTimes []time.Time
}

func newWebPreviewResolver(allowPrivate bool) *webPreviewResolver {
	var transport *http.Transport
	if allowPrivate {
		// Tests only: httptest servers live on loopback. Production always uses
		// safePreviewDialContext with the SSRF IP guard.
		transport = &http.Transport{
			DialContext:       (&net.Dialer{Timeout: webpageRequestTimeout}).DialContext,
			DisableKeepAlives: true,
			Proxy:             nil,
		}
	} else {
		// Safe dial resolves and validates all IPs before connecting (defeating
		// DNS rebinding and CVE-2023-45288-style double-lookup races).
		transport = &http.Transport{
			DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
				conn, err := safePreviewDialContext(ctx, network, address)
				if err != nil {
					if errors.Is(err, errBlockedPreviewAddress) {
						return nil, terminalPreviewErr(err.Error())
					}
					return nil, err
				}
				return conn, nil
			},
			DisableKeepAlives: true,
			Proxy:             nil,
		}
	}
	client := &http.Client{
		Timeout:   webpageRequestTimeout,
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= webpageMaxRedirects {
				return fmt.Errorf("%w: too many redirects", errWebPageTerminal)
			}
			if req.URL.Scheme != "http" && req.URL.Scheme != "https" {
				return fmt.Errorf("%w: blocked redirect scheme %q", errWebPageTerminal, req.URL.Scheme)
			}
			return nil
		},
	}
	return &webPreviewResolver{
		client:     client,
		maxBytes:   DefaultWebPagePreviewMaxBytes,
		rateLimit:  DefaultWebPagePreviewRatePerMin,
		cache:      newPreviewCache(webpageCacheMaxEntries, webpageCacheTTL, time.Now),
		refreshSem: make(chan struct{}, webPageRefreshConcurrency),
		resolveSem: make(chan struct{}, webPageResolveConcurrency),
		now:        time.Now,
	}
}

// allowFetch enforces a global per-minute outbound budget (amplification defense).
func (r *webPreviewResolver) allowFetch() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	kept := r.fetchTimes[:0]
	for _, at := range r.fetchTimes {
		if now.Sub(at) <= webpageRateWindow {
			kept = append(kept, at)
		}
	}
	r.fetchTimes = kept
	if len(r.fetchTimes) >= r.rateLimit {
		return false
	}
	r.fetchTimes = append(r.fetchTimes, now)
	return true
}

// previewCache is a bounded LRU with TTL, singleflight deduplication and an
// epoch guard (a load spanning an invalidation must not write a stale value).
type previewCache struct {
	mu        sync.Mutex
	ll        *list.List
	items     map[int64]*list.Element
	cap       int
	maxBytes  int64
	bytesUsed int64
	ttl       time.Duration
	epoch     uint64
	sf        singleflight.Group
	now       func() time.Time
}

type previewCacheEntry struct {
	key     int64
	card    webPreviewCard
	bytes   int64
	expires time.Time
}

type previewCacheLoad struct {
	card      webPreviewCard
	epoch     uint64
	wasCached bool
}

func newPreviewCache(cap int, ttl time.Duration, now func() time.Time) *previewCache {
	if cap <= 0 {
		return nil
	}
	if now == nil {
		now = time.Now
	}
	return &previewCache{ll: list.New(), items: make(map[int64]*list.Element), cap: cap, maxBytes: webpageCacheMaxBytes, ttl: ttl, now: now}
}

func (c *previewCache) getOrLoad(ctx context.Context, key int64, load func() (webPreviewCard, error)) (webPreviewCard, error) {
	if c == nil {
		return load()
	}
	for {
		if card, ok := c.lookup(key); ok {
			return card, nil
		}
		res, err, _ := c.sf.Do(strconv.FormatInt(key, 10), func() (any, error) {
			if card, ok := c.lookup(key); ok {
				return previewCacheLoad{card: card, wasCached: true}, nil
			}
			epoch := c.epochSnapshot()
			card, err := load()
			if err != nil {
				return nil, err
			}
			stored := c.storeIfEpoch(key, card, epoch)
			return previewCacheLoad{card: card, epoch: epoch, wasCached: stored}, nil
		})
		if err != nil {
			return webPreviewCard{}, err
		}
		loaded := res.(previewCacheLoad)
		card := loaded.card
		// Singleflight shares the value with waiters; verify an invalidation did
		// not happen mid-load before returning the loaded card.
		if _, ok := c.lookup(key); ok {
			return card, nil
		}
		if !loaded.wasCached && c.epochSnapshot() == loaded.epoch {
			// Oversized cards are returned to the caller but intentionally bypass
			// L1. Avoid repeating the same load forever when they cannot be cached.
			return card, nil
		}
		if err := ctx.Err(); err != nil {
			return webPreviewCard{}, err
		}
	}
}

func (c *previewCache) lookup(key int64) (webPreviewCard, bool) {
	if c == nil {
		return webPreviewCard{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[key]
	if !ok {
		return webPreviewCard{}, false
	}
	ent := el.Value.(*previewCacheEntry)
	if !ent.expires.IsZero() && !ent.expires.After(c.now()) {
		c.removeLocked(el)
		return webPreviewCard{}, false
	}
	c.ll.MoveToFront(el)
	return ent.card, true
}

func (c *previewCache) peek(key int64) (webPreviewCard, bool) {
	if c == nil {
		return webPreviewCard{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[key]
	if !ok {
		return webPreviewCard{}, false
	}
	ent := el.Value.(*previewCacheEntry)
	if !ent.expires.IsZero() && !ent.expires.After(c.now()) {
		return webPreviewCard{}, false
	}
	return ent.card, true
}

func (c *previewCache) store(key int64, card webPreviewCard) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.storeLocked(key, card)
}

func (c *previewCache) storeIfEpoch(key int64, card webPreviewCard, epoch uint64) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.epoch != epoch {
		return false
	}
	return c.storeLocked(key, card)
}

func (c *previewCache) storeRefreshed(key int64, card webPreviewCard) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok && el.Value.(*previewCacheEntry).card.RefreshedAt > card.RefreshedAt {
		return // never overwrite a newer card with an older refresh
	}
	c.storeLocked(key, card)
}

func (c *previewCache) storeLocked(key int64, card webPreviewCard) bool {
	cardBytes := webPreviewCardSize(card)
	if cardBytes > c.maxBytes {
		return false
	}
	if el, ok := c.items[key]; ok {
		ent := el.Value.(*previewCacheEntry)
		c.bytesUsed -= ent.bytes
		ent.card = card
		ent.bytes = cardBytes
		ent.expires = c.now().Add(c.ttl)
		c.bytesUsed += cardBytes
		c.ll.MoveToFront(el)
	} else {
		ent := &previewCacheEntry{key: key, card: card, bytes: cardBytes, expires: c.now().Add(c.ttl)}
		c.items[key] = c.ll.PushFront(ent)
		c.bytesUsed += cardBytes
	}
	for c.ll.Len() > c.cap || c.bytesUsed > c.maxBytes {
		c.removeLocked(c.ll.Back())
	}
	return true
}

func (c *previewCache) removeLocked(el *list.Element) {
	if el == nil {
		return
	}
	ent := el.Value.(*previewCacheEntry)
	delete(c.items, ent.key)
	c.bytesUsed -= ent.bytes
	c.ll.Remove(el)
}

func (c *previewCache) invalidate(key int64) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.epoch++
	if el, ok := c.items[key]; ok {
		c.removeLocked(el)
	}
}

func (c *previewCache) epochSnapshot() uint64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.epoch
}

// resolve resolves a link preview through L1 (singleflight/LRU) and durable L3.
// Terminal failures resolve to a negatively cached empty card; transient
// failures return an error so a popular link is not poisoned by one glitch.
func (r *webPreviewResolver) resolve(ctx context.Context, b previewBackend, rawURL string) (webPreviewCard, error) {
	normalized, ok := normalizePreviewURL(rawURL)
	if !ok {
		return webPreviewCard{}, terminalPreviewErr("bad url")
	}
	id := previewID(normalized)
	hash := previewDBHash(normalized)
	card, err := r.cache.getOrLoad(ctx, id, func() (webPreviewCard, error) {
		return r.load(ctx, b, normalized, hash, id)
	})
	if err != nil {
		return webPreviewCard{}, err
	}
	// Schedule SWR only after getOrLoad has written its result to L1, so a
	// fast background refresh cannot be overwritten by the stale load.
	r.maybeRefresh(ctx, b, normalized, hash, id, card.RefreshedAt)
	return card, nil
}

// lookup reads L1 then L3 without fetching (used on the send echo to attach a
// done card directly instead of waiting for an async updateWebPage swap).
func (r *webPreviewResolver) lookup(ctx context.Context, b previewBackend, rawURL string) (webPreviewCard, bool) {
	normalized, ok := normalizePreviewURL(rawURL)
	if !ok {
		return webPreviewCard{}, false
	}
	id := previewID(normalized)
	if card, ok := r.cache.peek(id); ok {
		return card, true
	}
	card, ok := r.loadFromDB(ctx, b, normalized, previewDBHash(normalized), id)
	if ok {
		r.cache.store(id, card)
	}
	return card, ok
}

func (r *webPreviewResolver) load(ctx context.Context, b previewBackend, normalized, hash string, id int64) (webPreviewCard, error) {
	if card, ok := r.loadFromDB(ctx, b, normalized, hash, id); ok {
		return card, nil
	}
	card, err := r.fetchAndBuild(ctx, b, normalized, hash, id)
	if err != nil {
		return webPreviewCard{}, err
	}
	r.persist(ctx, b, hash, card)
	return card, nil
}

func (r *webPreviewResolver) loadFromDB(ctx context.Context, b previewBackend, normalized, hash string, id int64) (webPreviewCard, bool) {
	if b.store == nil {
		return webPreviewCard{}, false
	}
	saved, err := b.store.GetWebPreview(ctx, hash)
	if err != nil || saved == nil {
		return webPreviewCard{}, false
	}
	if saved.State != webPreviewStateDone && saved.State != webPreviewStateEmpty {
		return webPreviewCard{}, false // legacy row written before state existed
	}
	card := webPreviewCard{
		State:       saved.State,
		ID:          id,
		URL:         normalized,
		DisplayURL:  saved.DisplayURL,
		Type:        saved.Type,
		SiteName:    saved.SiteName,
		Title:       saved.Title,
		Description: saved.Description,
		Author:      saved.Author,
		Hash:        saved.ContentHash,
		PhotoID:     saved.PhotoID,
		Image:       saved.Image,
		ImageWidth:  saved.ImageWidth,
		ImageHeight: saved.ImageHeight,
		RefreshedAt: saved.RefreshedAt,
	}
	if card.DisplayURL == "" {
		card.DisplayURL = previewDisplayURL(normalized)
	}
	card = boundWebPreviewCard(card)
	if saved.ContentHash != 0 {
		card.Hash = saved.ContentHash
	}
	if card.State == webPreviewStateDone {
		if card.PhotoID != 0 && b.loadPhoto != nil {
			if photo, err := b.loadPhoto(ctx, card.PhotoID); err == nil && photo != nil {
				card.Photo = photo
			}
		}
		card.HasLargeMedia = card.Photo != nil || len(card.Image) > 0
	}
	return card, true
}

func (r *webPreviewResolver) persist(ctx context.Context, b previewBackend, hash string, card webPreviewCard) {
	if b.store == nil {
		return
	}
	rec := database.WebPreview{
		URL:         card.URL,
		Title:       card.Title,
		Description: card.Description,
		SiteName:    card.SiteName,
		DisplayURL:  card.DisplayURL,
		Type:        card.Type,
		Author:      card.Author,
		ContentHash: card.Hash,
		Image:       card.Image,
		ImageWidth:  card.ImageWidth,
		ImageHeight: card.ImageHeight,
		PhotoID:     card.PhotoID,
		State:       card.State,
		RefreshedAt: card.RefreshedAt,
		ExpiresAt:   card.RefreshedAt + int64(webPageRefreshTTL/time.Second),
	}
	if err := b.store.PutWebPreview(ctx, hash, rec); err != nil {
		// Cache persistence is best-effort; the L1 cache still holds the card.
		return
	}
}

// maybeRefresh performs a bounded background stale-while-revalidate refresh
// when an L3 hit exceeds webPageRefreshTTL, returning the old card immediately.
func (r *webPreviewResolver) maybeRefresh(ctx context.Context, b previewBackend, normalized, hash string, id int64, refreshedAt int64) {
	if refreshedAt == 0 || r.now().Unix()-refreshedAt < int64(webPageRefreshTTL/time.Second) {
		return
	}
	select {
	case r.refreshSem <- struct{}{}:
	default:
		return
	}
	go func() {
		defer func() { <-r.refreshSem }()
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), webpageTotalTimeout)
		defer cancel()
		card, err := r.fetchAndBuild(fctx, b, normalized, hash, id)
		if err != nil {
			return // transient failure: keep the old card
		}
		r.persist(fctx, b, hash, card)
		r.cache.storeRefreshed(id, card)
	}()
}

func (r *webPreviewResolver) fetchAndBuild(ctx context.Context, b previewBackend, normalized, hash string, id int64) (webPreviewCard, error) {
	ctx, cancel := context.WithTimeout(ctx, webpageTotalTimeout)
	defer cancel()

	now := r.now().Unix()
	data, contentType, err := r.fetch(ctx, b, normalized, acceptHTML)
	if err != nil {
		if isTerminalWebPageFetchError(err) {
			return emptyWebPreviewCard(normalized, id, now), nil
		}
		return webPreviewCard{}, err
	}
	if !isHTMLContentType(contentType) {
		return emptyWebPreviewCard(normalized, id, now), nil
	}
	meta := parseWebPageMeta(data, normalized)
	if meta.empty() {
		return emptyWebPreviewCard(normalized, id, now), nil
	}
	card := doneWebPreviewCard(meta, normalized, id, now)
	if meta.image != "" {
		photo, photoID, inline, width, height, ok := r.fetchImage(ctx, b, meta.image)
		if ok {
			card.Photo = photo
			card.PhotoID = photoID
			if photo == nil && len(inline) > 0 {
				card.Image = inline
				card.ImageWidth = width
				card.ImageHeight = height
			}
			card.HasLargeMedia = card.Photo != nil || len(card.Image) > 0
		}
	}
	return card, nil
}

func emptyWebPreviewCard(normalized string, id, now int64) webPreviewCard {
	return webPreviewCard{
		State:       webPreviewStateEmpty,
		ID:          id,
		URL:         normalized,
		DisplayURL:  previewDisplayURL(normalized),
		RefreshedAt: now,
	}
}

func doneWebPreviewCard(meta webpageMeta, normalized string, id, now int64) webPreviewCard {
	card := webPreviewCard{
		State:       webPreviewStateDone,
		ID:          id,
		URL:         normalized,
		DisplayURL:  previewDisplayURL(normalized),
		Type:        meta.pageType(),
		SiteName:    meta.siteName,
		Title:       meta.title,
		Description: meta.description,
		Author:      meta.author,
		RefreshedAt: now,
	}
	return boundWebPreviewCard(card)
}

// boundWebPreviewCard caps remotely supplied metadata before it reaches the
// durable cache, the L1 cache, or a TL response. Truncation is UTF-8 safe and
// happens before the content hash is computed.
func boundWebPreviewCard(card webPreviewCard) webPreviewCard {
	card.Title = truncatePreviewText(card.Title, webpageTitleMaxBytes)
	card.Description = truncatePreviewText(card.Description, webpageDescriptionMaxBytes)
	card.SiteName = truncatePreviewText(card.SiteName, webpageSiteNameMaxBytes)
	card.Author = truncatePreviewText(card.Author, webpageAuthorMaxBytes)
	card.Type = truncatePreviewText(card.Type, webpageTypeMaxBytes)
	card.DisplayURL = truncatePreviewText(card.DisplayURL, webpageDisplayURLMaxBytes)
	if len(card.Image) > maxInlinePreviewImage {
		card.Image = nil
		card.ImageWidth = 0
		card.ImageHeight = 0
	}
	card.Hash = previewContentHash(card)
	return card
}

func truncatePreviewText(value string, maxBytes int) string {
	if len(value) <= maxBytes {
		return value
	}
	var out strings.Builder
	out.Grow(maxBytes)
	for _, r := range value {
		if out.Len()+utf8.RuneLen(r) > maxBytes {
			break
		}
		out.WriteRune(r)
	}
	return out.String()
}

func webPreviewCardSize(card webPreviewCard) int64 {
	// Include a conservative fixed allowance for the card, TL photo metadata,
	// and cache/list/map bookkeeping; raw image bytes are counted exactly.
	return int64(512 + len(card.URL) + len(card.DisplayURL) + len(card.Type) +
		len(card.SiteName) + len(card.Title) + len(card.Description) + len(card.Author) + len(card.Image))
}

// fetch performs one SSRF-guarded outbound GET. Every hop re-dials through the
// safe dialer, so DNS rebinding and redirect pivots are checked on the IP that
// is actually connected to.
func (r *webPreviewResolver) fetch(ctx context.Context, b previewBackend, rawURL, accept string) ([]byte, string, error) {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return nil, "", terminalPreviewErr("bad url")
	}
	if !r.allowFetch() {
		return nil, "", errors.New("web page fetch rate limited")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, "", terminalPreviewErr("bad request")
	}
	ua := b.userAgent
	if ua == "" {
		ua = webpageUserAgent
	}
	req.Header.Set("User-Agent", ua)
	req.Header.Set("Accept", accept)
	resp, err := r.client.Do(req)
	if err != nil {
		if isTerminalWebPageFetchError(err) {
			return nil, "", err
		}
		return nil, "", fmt.Errorf("web page fetch: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		if resp.StatusCode >= 400 && resp.StatusCode < 500 {
			return nil, "", terminalPreviewErr(fmt.Sprintf("upstream status %d", resp.StatusCode))
		}
		return nil, "", fmt.Errorf("web page upstream status %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, r.maxBytes+1))
	if err != nil {
		return nil, "", fmt.Errorf("web page read body: %w", err)
	}
	if len(data) == 0 || int64(len(data)) > r.maxBytes {
		return nil, "", fmt.Errorf("web page body size %d", len(data))
	}
	ct := resp.Header.Get("Content-Type")
	if i := strings.IndexByte(ct, ';'); i >= 0 {
		ct = ct[:i]
	}
	return data, strings.TrimSpace(strings.ToLower(ct)), nil
}

func isTerminalWebPageFetchError(err error) bool {
	if errors.Is(err, errWebPageTerminal) {
		return true
	}
	var dnsErr *net.DNSError
	return errors.As(err, &dnsErr) && dnsErr.IsNotFound
}

// fetchImage best-effort mints the preview image. DecodeConfig bounds memory
// against decompression bombs before any full decode or thumbnail generation.
func (r *webPreviewResolver) fetchImage(ctx context.Context, b previewBackend, imageURL string) (*tg.Photo, int64, []byte, int, int, bool) {
	data, ct, err := r.fetch(ctx, b, imageURL, acceptImage)
	if err != nil {
		return nil, 0, nil, 0, 0, false
	}
	if ct != "" && !strings.HasPrefix(ct, "image/") {
		return nil, 0, nil, 0, 0, false
	}
	cfg, _, derr := image.DecodeConfig(bytes.NewReader(data))
	if derr != nil || cfg.Width <= 0 || cfg.Height <= 0 || int64(cfg.Width)*int64(cfg.Height) > maxWebpageImagePixels {
		return nil, 0, nil, 0, 0, false
	}
	if b.mintPhoto != nil {
		photo, id, err := b.mintPhoto(ctx, data, cfg.Width, cfg.Height)
		if err == nil && photo != nil {
			return photo, id, nil, cfg.Width, cfg.Height, true
		}
	}
	if len(data) <= maxInlinePreviewImage {
		return nil, 0, data, cfg.Width, cfg.Height, true
	}
	return nil, 0, nil, 0, 0, false
}

// webpageMeta holds metadata extracted from the HTML head (og > twitter > title/meta).
type webpageMeta struct {
	title       string
	description string
	siteName    string
	image       string
	author      string
	ogType      string
}

func (m webpageMeta) empty() bool {
	return m.title == "" && m.description == "" && m.siteName == "" && m.image == "" && m.author == ""
}

func (m webpageMeta) pageType() string {
	if m.ogType != "" {
		return m.ogType
	}
	if m.image != "" && m.title == "" && m.description == "" {
		return "photo"
	}
	return "article"
}

// parseWebPageMeta tokenizes the HTML head only (stopping at <body> or </head>)
// and resolves relative og:image URLs against baseURL.
func parseWebPageMeta(htmlBytes []byte, baseURL string) webpageMeta {
	var (
		m                          webpageMeta
		ogTitle, twTitle, docTitle string
		ogDesc, twDesc, metaDesc   string
		ogImage, twImage           string
		inTitle                    bool
	)
	z := html.NewTokenizer(bytes.NewReader(htmlBytes))
scan:
	for {
		switch z.Next() {
		case html.ErrorToken:
			break scan
		case html.StartTagToken, html.SelfClosingTagToken:
			name, hasAttr := z.TagName()
			switch string(name) {
			case "meta":
				key, content := webMetaKeyContent(z, hasAttr)
				if content == "" {
					continue
				}
				switch key {
				case "og:title":
					ogTitle = content
				case "og:description":
					ogDesc = content
				case "og:site_name":
					m.siteName = content
				case "og:type":
					m.ogType = content
				case "og:image", "og:image:url", "og:image:secure_url":
					if ogImage == "" {
						ogImage = content
					}
				case "twitter:title":
					twTitle = content
				case "twitter:description":
					twDesc = content
				case "twitter:image", "twitter:image:src":
					if twImage == "" {
						twImage = content
					}
				case "description":
					metaDesc = content
				case "author", "article:author":
					if m.author == "" {
						m.author = content
					}
				}
			case "title":
				inTitle = true
			case "body":
				break scan
			}
		case html.TextToken:
			if inTitle && docTitle == "" {
				docTitle = strings.TrimSpace(string(z.Text()))
			}
		case html.EndTagToken:
			name, _ := z.TagName()
			switch string(name) {
			case "title":
				inTitle = false
			case "head":
				break scan
			}
		}
	}
	m.title = webFirstNonEmpty(ogTitle, twTitle, docTitle)
	m.description = webFirstNonEmpty(ogDesc, twDesc, metaDesc)
	if img := webFirstNonEmpty(ogImage, twImage); img != "" {
		if abs, ok := resolveWebPreviewAbsoluteURL(baseURL, img); ok {
			m.image = abs
		}
	}
	return m
}

func webMetaKeyContent(z *html.Tokenizer, hasAttr bool) (string, string) {
	var key, content string
	for hasAttr {
		var k, v []byte
		k, v, hasAttr = z.TagAttr()
		switch strings.ToLower(string(k)) {
		case "property", "name":
			if key == "" {
				key = strings.ToLower(strings.TrimSpace(string(v)))
			}
		case "content":
			content = strings.TrimSpace(string(v))
		}
	}
	return key, content
}

func resolveWebPreviewAbsoluteURL(base, ref string) (string, bool) {
	b, err := url.Parse(base)
	if err != nil {
		return "", false
	}
	r, err := url.Parse(strings.TrimSpace(ref))
	if err != nil {
		return "", false
	}
	abs := b.ResolveReference(r)
	if abs.Scheme != "http" && abs.Scheme != "https" {
		return "", false
	}
	return abs.String(), true
}

// parsePreviewHTML is kept for compatibility; callers with a base URL should use
// parseWebPageMeta directly so relative og:image references resolve.
func parsePreviewHTML(data []byte, baseURL string) (string, string, string) {
	m := parseWebPageMeta(data, baseURL)
	return m.title, m.description, m.image
}

func previewDisplayURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return raw
	}
	return strings.TrimPrefix(u.Host, "www.")
}

// previewContentHash is a stable 31-bit hash of the card content (webPage.hash
// is a TL int used for client-side NotModified short-circuits).
func previewContentHash(c webPreviewCard) int {
	h := fnv.New32a()
	for _, s := range []string{c.URL, c.Title, c.Description, c.SiteName, c.Author, c.Type} {
		_, _ = h.Write([]byte(s))
		_, _ = h.Write([]byte{0})
	}
	return int(h.Sum32() & 0x7fffffff)
}

func isHTMLContentType(ct string) bool {
	return ct == "" || ct == "text/html" || ct == "application/xhtml+xml"
}

func webFirstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

// normalizePreviewURL produces a stable dedup key: http/https only, no userinfo,
// lowercased scheme and host, default port and fragment dropped.
func normalizePreviewURL(raw string) (string, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", false
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", false
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", false
	}
	if u.User != nil {
		return "", false
	}
	host := strings.ToLower(u.Host)
	if host == "" {
		return "", false
	}
	if h, port, ok := splitPreviewHostPort(host); ok {
		if port == "" {
			return "", false
		}
		if _, err := strconv.Atoi(port); err != nil {
			return "", false
		}
		if (scheme == "http" && port == "80") || (scheme == "https" && port == "443") {
			host = h
		}
	}
	out := scheme + "://" + host + u.EscapedPath()
	if u.RawQuery != "" {
		out += "?" + u.RawQuery
	}
	return out, true
}

func splitPreviewHostPort(host string) (string, string, bool) {
	idx := strings.LastIndexByte(host, ':')
	if idx < 0 {
		return host, "", false
	}
	if close := strings.LastIndexByte(host, ']'); close >= 0 && idx < close {
		return host, "", false
	}
	return host[:idx], host[idx+1:], true
}

func previewDBHash(normalized string) string {
	digest := sha256.Sum256([]byte(normalized))
	return hex.EncodeToString(digest[:])
}

func previewID(normalized string) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(normalized))
	id := int64(h.Sum64() & 0x7fffffffffffffff)
	if id == 0 {
		return 1
	}
	return id
}

var previewURLPattern = regexp.MustCompile(`(?i)(?:https?://[^\s<>"'）】]+|www\.[^\s<>"'）】]+|(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+(?:[a-z]{2,63}|xn--[a-z0-9-]{2,59})(?::[0-9]{1,5})?(?:[/?#][^\s<>"'）】]*)?)`)

const previewTrailingPunct = ".,;:!?)]}'\"。，、！？"

// pendingWebPreview builds the pending placeholder attached to a text send.
// Its date is an absolute deadline (strictly longer than the resolver budget).
func pendingWebPreview(text string, entities ...[]tg.MessageEntityClass) tg.MessageMediaClass {
	var ents []tg.MessageEntityClass
	if len(entities) > 0 {
		ents = entities[0]
	}
	normalized, ok := firstPreviewURL(text, ents)
	if !ok {
		return nil
	}
	return &tg.MessageMediaWebPage{
		Webpage: &tg.WebPagePending{
			ID:   previewID(normalized),
			URL:  normalized,
			Date: int(time.Now().Unix()) + int(webPagePendingLifetime/time.Second),
		},
	}
}

// firstPreviewURL extracts the first previewable, normalized URL from text and
// entities (MessageEntityTextURL inline, MessageEntityURL UTF-16 sliced, then a
// raw-text fallback for clients that do not emit URL entities).
func firstPreviewURL(text string, entities []tg.MessageEntityClass) (string, bool) {
	var units []uint16
	for _, entity := range entities {
		var candidate string
		switch e := entity.(type) {
		case *tg.MessageEntityTextURL:
			candidate = e.URL
		case *tg.MessageEntityURL:
			if units == nil {
				units = utf16.Encode([]rune(text))
			}
			candidate = slicePreviewUTF16(units, e.Offset, e.Length)
		default:
			continue
		}
		if normalized, ok := normalizePreviewURLCandidate(candidate); ok {
			return normalized, true
		}
	}
	if !strings.Contains(text, "://") && !strings.Contains(text, ".") {
		return "", false
	}
	return normalizePreviewURLCandidate(findPreviewURL(text))
}

func normalizePreviewURLCandidate(candidate string) (string, bool) {
	candidate = strings.TrimRight(strings.TrimSpace(candidate), previewTrailingPunct)
	if normalized, ok := normalizePreviewURL(candidate); ok {
		return normalized, true
	}
	if !barePreviewDomainValid(candidate) {
		return "", false
	}
	return normalizePreviewURL("https://" + candidate)
}

// barePreviewDomainValid accepts bare-domain URLs only with an ICANN TLD, no
// userinfo, and a valid host/port (ordinary dotted text is not promoted).
func barePreviewDomainValid(raw string) bool {
	if raw == "" || strings.Contains(raw, "://") || strings.ContainsAny(raw, " \t\r\n<>\"'@") {
		return false
	}
	hostPort := raw
	if cut := strings.IndexAny(hostPort, "/?#"); cut >= 0 {
		hostPort = hostPort[:cut]
	}
	if hostPort == "" {
		return false
	}
	host := hostPort
	if h, port, ok := splitPreviewHostPort(hostPort); ok {
		host = h
		n, err := strconv.Atoi(port)
		if err != nil || n <= 0 || n > 65535 {
			return false
		}
	}
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	if host == "" || strings.Contains(host, ":") || strings.HasPrefix(host, ".") || strings.HasSuffix(host, ".") {
		return false
	}
	labels := strings.Split(host, ".")
	if len(labels) < 2 {
		return false
	}
	for _, label := range labels {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for i := 0; i < len(label); i++ {
			c := label[i]
			if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' {
				continue
			}
			return false
		}
	}
	tld := labels[len(labels)-1]
	suffix, icann := publicsuffix.PublicSuffix("x." + tld)
	return icann && suffix == tld
}

func findPreviewURL(text string) string {
	for _, loc := range previewURLPattern.FindAllStringIndex(text, -1) {
		if loc[0] > 0 && (text[loc[0]-1] == '@' || strings.ContainsRune("./:+-", rune(text[loc[0]-1]))) {
			continue
		}
		raw := strings.TrimRight(text[loc[0]:loc[1]], previewTrailingPunct)
		if raw == "" {
			continue
		}
		if _, ok := normalizePreviewURL(raw); ok {
			return raw
		}
		if barePreviewDomainValid(raw) {
			return raw
		}
	}
	return ""
}

func slicePreviewUTF16(units []uint16, offset, length int) string {
	if offset < 0 || length <= 0 || offset > len(units) || length > len(units)-offset {
		return ""
	}
	return strings.TrimSpace(string(utf16.Decode(units[offset : offset+length])))
}
