package rpc

import (
	"bytes"
	"context"
	"errors"
	"image"
	"image/color"
	"image/jpeg"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Monster-Box/Baigram/database"
	"github.com/gotd/td/tg"
)

type fakeWebPreviewStore struct {
	mu       sync.Mutex
	pages    map[string]database.WebPreview
	putCount int32
	getCount int32
	photos   map[int64]*database.Photo
	photoErr error
	getErr   error
	putErr   error
}

func newFakeWebPreviewStore() *fakeWebPreviewStore {
	return &fakeWebPreviewStore{
		pages:  make(map[string]database.WebPreview),
		photos: make(map[int64]*database.Photo),
	}
}

func (f *fakeWebPreviewStore) GetWebPreview(_ context.Context, hash string) (*database.WebPreview, error) {
	atomic.AddInt32(&f.getCount, 1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.getErr != nil {
		return nil, f.getErr
	}
	p, ok := f.pages[hash]
	if !ok {
		return nil, nil
	}
	return &p, nil
}

func (f *fakeWebPreviewStore) PutWebPreview(_ context.Context, hash string, p database.WebPreview) error {
	atomic.AddInt32(&f.putCount, 1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.putErr != nil {
		return f.putErr
	}
	f.pages[hash] = p
	return nil
}

func (f *fakeWebPreviewStore) GetLivePhoto(_ context.Context, id int64) (*database.Photo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.photoErr != nil {
		return nil, f.photoErr
	}
	p, ok := f.photos[id]
	if !ok {
		return nil, errors.New("photo not found")
	}
	return p, nil
}

func (f *fakeWebPreviewStore) CreateWebPreviewPhoto(_ context.Context, p *database.Photo) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	copy := *p
	f.photos[p.ID] = &copy
	return nil
}

func testPreviewJPEG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	img.Set(0, 0, color.RGBA{R: 200, G: 100, B: 50, A: 255})
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, img, nil); err != nil {
		t.Fatalf("jpeg.Encode: %v", err)
	}
	return buf.Bytes()
}

func newTestWebPreviewResolver(t *testing.T, allowPrivate bool, rateLimit int) *webPreviewResolver {
	t.Helper()
	r := newWebPreviewResolver(allowPrivate)
	if rateLimit > 0 {
		r.rateLimit = rateLimit
	}
	t.Cleanup(func() { r.client.CloseIdleConnections() })
	return r
}

func testPreviewBackend(store *fakeWebPreviewStore) previewBackend {
	b := previewBackend{store: store}
	b.loadPhoto = func(_ context.Context, id int64) (*tg.Photo, error) {
		p, ok := store.photos[id]
		if !ok {
			return nil, errors.New("photo not found")
		}
		return &tg.Photo{ID: p.ID, AccessHash: p.AccessHash, Sizes: []tg.PhotoSizeClass{&tg.PhotoSize{Type: "m", W: p.Width, H: p.Height}}}, nil
	}
	b.mintPhoto = func(ctx context.Context, data []byte, width, height int) (*tg.Photo, int64, error) {
		cfg, _, err := image.DecodeConfig(bytes.NewReader(data))
		if err != nil {
			return nil, 0, err
		}
		store.mu.Lock()
		id := int64(len(store.photos) + 1)
		store.mu.Unlock()
		p := &database.Photo{ID: id, Width: cfg.Width, Height: cfg.Height, Size: int64(len(data))}
		if err := store.CreateWebPreviewPhoto(ctx, p); err != nil {
			return nil, 0, err
		}
		return &tg.Photo{ID: id, AccessHash: 7, Sizes: []tg.PhotoSizeClass{&tg.PhotoSize{Type: "m", W: width, H: height}}}, id, nil
	}
	return b
}

func TestParsePreviewHTML(t *testing.T) {
	title, description, image := parsePreviewHTML([]byte(`<html><head>
		<title>Fallback &amp; Title</title>
		<meta name="description" content="A description">
		<meta content="A title" property="og:title">
		<meta content="/cover.jpg" property="og:image">
		</head><body><meta property="og:title" content="Body spoof"></body></html>`), "https://example.com")
	if title != "A title" || description != "A description" || image != "https://example.com/cover.jpg" {
		t.Fatalf("preview metadata = %q %q %q", title, description, image)
	}
}

func TestParsePreviewHTMLTwitterFallback(t *testing.T) {
	title, desc, image := parsePreviewHTML([]byte(`<html><head>
		<title>Doc Title</title>
		<meta name="twitter:title" content="Tweet Title">
		<meta name="twitter:description" content="Tweet Desc">
		<meta name="twitter:image" content="https://cdn.example.com/i.png">
		</head></html>`), "https://example.com")
	if title != "Tweet Title" || desc != "Tweet Desc" || image != "https://cdn.example.com/i.png" {
		t.Fatalf("twitter metadata = %q %q %q", title, desc, image)
	}
}

func TestFindPreviewURL(t *testing.T) {
	for _, input := range []string{"example.com/path", "www.example.com", "https://example.com"} {
		if got := findPreviewURL("看看 " + input); got != input {
			t.Errorf("findPreviewURL(%q) = %q", input, got)
		}
	}
	for _, input := range []string{
		"mail user@example.com",
		"https://user:secret@example.com/x",
		"localhost:8080/admin",
		"ftp://example.com/f",
		"foo.internal/x",
	} {
		if got := findPreviewURL(input); got != "" {
			t.Errorf("findPreviewURL(%q) = %q, want empty", input, got)
		}
	}
}

func TestNormalizePreviewURL(t *testing.T) {
	cases := []struct {
		in   string
		want string
		ok   bool
	}{
		{"HTTPS://Example.COM:443/A?b=1#frag", "https://example.com/A?b=1", true},
		{"http://Example.com:80/", "http://example.com/", true},
		{"https://user:pw@example.com/", "", false},
		{"gopher://example.com/", "", false},
		{"https://example.com", "https://example.com", true},
	}
	for _, tc := range cases {
		got, ok := normalizePreviewURL(tc.in)
		if ok != tc.ok || got != tc.want {
			t.Errorf("normalizePreviewURL(%q) = %q, %v; want %q, %v", tc.in, got, ok, tc.want, tc.ok)
		}
	}
	a, _ := normalizePreviewURL("https://example.com/x#one")
	b, _ := normalizePreviewURL("https://example.com/x#two")
	if a != b || a == "" {
		t.Fatalf("fragment not stripped for stable dedup: %q vs %q", a, b)
	}
}

func TestSafePreviewDialPublicIPPolicy(t *testing.T) {
	public := []string{"1.1.1.1", "8.8.8.8", "2606:4700:4700::1111"}
	for _, s := range public {
		if !isPublicPreviewIP(net.ParseIP(s)) {
			t.Errorf("public IP %s blocked", s)
		}
	}
	private := []string{
		"127.0.0.1", "10.0.0.1", "172.16.0.1", "192.168.1.1", "169.254.169.254",
		"0.0.0.0", "100.64.0.1", "192.0.2.1", "198.18.0.1", "203.0.113.1",
		"224.0.0.1", "240.0.0.1", "::1", "fe80::1", "fc00::1", "2001:db8::1",
		"2002::1", "::ffff:127.0.0.1", "64:ff9b::10.0.0.1",
	}
	for _, s := range private {
		if isPublicPreviewIP(net.ParseIP(s)) {
			t.Errorf("private/reserved IP %s allowed", s)
		}
	}
}

func TestSafePreviewDialRejectsMixedAnswersBeforeDialing(t *testing.T) {
	var dialed int
	_, err := safePreviewDial(context.Background(), "tcp", "mix.example:80",
		func(context.Context, string) ([]net.IPAddr, error) {
			return []net.IPAddr{{IP: net.ParseIP("1.1.1.1")}, {IP: net.ParseIP("127.0.0.1")}}, nil
		},
		func(context.Context, string, string) (net.Conn, error) {
			dialed++
			return nil, errors.New("should not dial")
		})
	if !errors.Is(err, errBlockedPreviewAddress) || dialed != 0 {
		t.Fatalf("mixed DNS answer: err=%v dialed=%d", err, dialed)
	}
}

func TestWebPreviewDoneCardWithImageAndCache(t *testing.T) {
	imgBytes := testPreviewJPEG(t, 8, 6)
	var pageHits, imgHits int32
	mux := http.NewServeMux()
	mux.HandleFunc("/img.jpg", func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&imgHits, 1)
		w.Header().Set("Content-Type", "image/jpeg")
		_, _ = w.Write(imgBytes)
	})
	mux.HandleFunc("/article", func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&pageHits, 1)
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = io.WriteString(w, `<html><head><title>Fallback Title</title>
			<meta property="og:title" content="OG Title">
			<meta property="og:description" content="OG Description">
			<meta property="og:site_name" content="Example Site">
			<meta property="og:type" content="article">
			<meta property="og:image" content="/img.jpg">
			</head><body>ignored body</body></html>`)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	ctx := context.Background()
	r := newTestWebPreviewResolver(t, true, 600)
	store := newFakeWebPreviewStore()
	b := testPreviewBackend(store)
	pageURL := srv.URL + "/article"

	card, err := r.resolve(ctx, b, pageURL)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if card.State != webPreviewStateDone || card.Title != "OG Title" || card.Description != "OG Description" || card.SiteName != "Example Site" || card.Type != "article" {
		t.Fatalf("card = %+v", card)
	}
	if card.ID != previewID(pageURL) || card.ID <= 0 || card.Hash == 0 {
		t.Fatalf("card id/hash = %d/%d", card.ID, card.Hash)
	}
	if !card.HasLargeMedia || card.Photo == nil || card.Photo.ID == 0 {
		t.Fatalf("expected minted preview photo, got %+v", card)
	}
	media := card.media().(*tg.MessageMediaWebPage)
	page, ok := media.Webpage.(*tg.WebPage)
	if !ok || page.Hash != card.Hash || !page.HasLargeMedia || page.Photo == nil {
		t.Fatalf("tl page = %#v", media.Webpage)
	}
	if media.ForceLargeMedia || media.ForceSmallMedia {
		t.Fatal("server must not force a size without client input")
	}

	// Second resolution hits L1 and does not re-fetch.
	if _, err := r.resolve(ctx, b, pageURL); err != nil {
		t.Fatalf("second resolve: %v", err)
	}
	if h := atomic.LoadInt32(&pageHits); h != 1 || atomic.LoadInt32(&imgHits) != 1 {
		t.Fatalf("upstream hits page=%d img=%d, want 1/1", h, atomic.LoadInt32(&imgHits))
	}

	// A fresh resolver sharing the durable L3 store also avoids upstream hits.
	r2 := newTestWebPreviewResolver(t, true, 600)
	card2, found := r2.lookup(ctx, b, pageURL)
	if !found || card2.State != webPreviewStateDone || card2.Title != "OG Title" {
		t.Fatalf("L3 lookup = %+v, %v", card2, found)
	}
	if !card2.HasLargeMedia {
		t.Fatal("L3-loaded card lost has_large_media")
	}
	media2 := card2.media().(*tg.MessageMediaWebPage)
	page2, _ := media2.Webpage.(*tg.WebPage)
	if media2.ForceLargeMedia || media2.ForceSmallMedia || page2 == nil || !page2.HasLargeMedia || page2.Photo == nil {
		t.Fatalf("L3 large preview projection = %#v", media2)
	}
	if atomic.LoadInt32(&pageHits) != 1 {
		t.Fatalf("L3 lookup hit upstream")
	}
	if b.loadPhoto != nil {
		if _, found := r2.lookup(ctx, b, pageURL); !found {
			t.Fatal("photo was not persisted in L3")
		}
	}
}

func TestWebPreviewSingleflightDedup(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.Header().Set("Content-Type", "text/html")
		_, _ = io.WriteString(w, `<html><head><meta property="og:title" content="Concurrent"></head></html>`)
		time.Sleep(30 * time.Millisecond)
	}))
	defer srv.Close()
	r := newTestWebPreviewResolver(t, true, 600)
	b := testPreviewBackend(newFakeWebPreviewStore())
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := r.resolve(context.Background(), b, srv.URL+"/x"); err != nil {
				t.Errorf("resolve: %v", err)
			}
		}()
	}
	wg.Wait()
	if h := atomic.LoadInt32(&hits); h != 1 {
		t.Fatalf("singleflight upstream hits = %d, want 1", h)
	}
}

func TestWebPreviewTerminalFailureNegativeCached(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()
	ctx := context.Background()
	r := newTestWebPreviewResolver(t, true, 600)
	store := newFakeWebPreviewStore()
	b := testPreviewBackend(store)

	card, err := r.resolve(ctx, b, srv.URL+"/x")
	if err != nil || card.State != webPreviewStateEmpty {
		t.Fatalf("404 should be terminal-empty: card=%+v err=%v", card, err)
	}
	if _, ok := card.webPage().(*tg.WebPageEmpty); !ok {
		t.Fatalf("empty card projected as %T", card.webPage())
	}
	r2 := newTestWebPreviewResolver(t, true, 600)
	if card2, err := r2.resolve(ctx, b, srv.URL+"/x"); err != nil || card2.State != webPreviewStateEmpty {
		t.Fatalf("negative cached resolve = %+v, %v", card2, err)
	}
	if h := atomic.LoadInt32(&hits); h != 1 {
		t.Fatalf("terminal URL fetched %d times, want 1", h)
	}
}

func TestWebPreviewTransientFailureNotCached(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	r := newTestWebPreviewResolver(t, true, 600)
	b := testPreviewBackend(newFakeWebPreviewStore())
	if _, err := r.resolve(context.Background(), b, srv.URL+"/x"); err == nil {
		t.Fatal("500 should return transient error")
	}
	if _, err := r.resolve(context.Background(), b, srv.URL+"/x"); err == nil {
		t.Fatal("second 500 should still return transient error")
	}
	if h := atomic.LoadInt32(&hits); h != 2 {
		t.Fatalf("transient URL fetched %d times, want 2 (retryable)", h)
	}
}

func TestWebPreviewNoMetadataAndNonHTMLAreEmpty(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/doc" {
			w.Header().Set("Content-Type", "application/pdf")
			_, _ = w.Write([]byte("%PDF-1.4 binary"))
			return
		}
		w.Header().Set("Content-Type", "text/html")
		_, _ = io.WriteString(w, `<html><head></head><body>no meta here</body></html>`)
	}))
	defer srv.Close()
	r := newTestWebPreviewResolver(t, true, 600)
	b := testPreviewBackend(newFakeWebPreviewStore())
	for _, path := range []string{"/empty", "/doc"} {
		card, err := r.resolve(context.Background(), b, srv.URL+path)
		if err != nil || card.State != webPreviewStateEmpty {
			t.Fatalf("%s: card=%+v err=%v", path, card, err)
		}
	}
}

func TestWebPreviewSSRFBlocksLoopbackAndPrivateIPs(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.Header().Set("Content-Type", "text/html")
		_, _ = io.WriteString(w, `<html><head><meta property="og:title" content="secret"></head></html>`)
	}))
	defer srv.Close()
	ctx := context.Background()
	r := newTestWebPreviewResolver(t, false, 600) // production posture
	b := testPreviewBackend(newFakeWebPreviewStore())
	for _, raw := range []string{
		srv.URL + "/x",
		"http://127.0.0.1:80/secret",
		"http://[::1]/secret",
		"http://169.254.169.254/latest/meta-data/",
		"http://10.0.0.1/admin",
	} {
		card, err := r.resolve(ctx, b, raw)
		if err != nil || card.State != webPreviewStateEmpty {
			t.Fatalf("SSRF URL %q not blocked: card=%+v err=%v", raw, card, err)
		}
	}
	for _, raw := range []string{"http://user:pass@example.com/", "gopher://example.com/x"} {
		if _, err := r.resolve(ctx, b, raw); !errors.Is(err, errWebPageTerminal) {
			t.Fatalf("invalid URL %q should fail terminally, err=%v", raw, err)
		}
	}
	if h := atomic.LoadInt32(&hits); h != 0 {
		t.Fatalf("loopback upstream reached %d times", h)
	}
}

func TestWebPreviewRateLimit(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.Header().Set("Content-Type", "text/html")
		_, _ = io.WriteString(w, `<html><head><meta property="og:title" content="OK"></head></html>`)
	}))
	defer srv.Close()
	r := newTestWebPreviewResolver(t, true, 1)
	b := testPreviewBackend(newFakeWebPreviewStore())
	if _, err := r.resolve(context.Background(), b, srv.URL+"/one"); err != nil {
		t.Fatalf("first resolve: %v", err)
	}
	if _, err := r.resolve(context.Background(), b, srv.URL+"/two"); err == nil {
		t.Fatal("rate limit should return transient error")
	}
	if h := atomic.LoadInt32(&hits); h != 1 {
		t.Fatalf("upstream hits = %d, want 1", h)
	}
}

func TestWebPreviewStaleWhileRevalidate(t *testing.T) {
	var title atomic.Value
	title.Store("Old")
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.Header().Set("Content-Type", "text/html")
		_, _ = io.WriteString(w, `<html><head><meta property="og:title" content="`+title.Load().(string)+`"></head></html>`)
	}))
	defer srv.Close()
	ctx := context.Background()
	store := newFakeWebPreviewStore()
	b := testPreviewBackend(store)
	normalized, _ := normalizePreviewURL(srv.URL + "/article")
	hash := previewDBHash(normalized)
	id := previewID(normalized)
	store.pages[hash] = database.WebPreview{
		URL: normalized, Title: "Old", State: webPreviewStateDone,
		RefreshedAt: 1, ExpiresAt: 1, DisplayURL: previewDisplayURL(normalized),
	}

	title.Store("Fresh")
	r := newTestWebPreviewResolver(t, true, 600)
	card, err := r.resolve(ctx, b, normalized)
	if err != nil || card.Title != "Old" {
		t.Fatalf("stale hit must return old card immediately: card=%+v err=%v", card, err)
	}
	var ok bool
	for i := 0; i < 100; i++ {
		if p, err := store.GetWebPreview(ctx, hash); err == nil && p != nil && p.Title == "Fresh" && p.RefreshedAt > 1 {
			ok = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !ok {
		t.Fatalf("background stale refresh did not persist fresh card")
	}
	var freshInL1 bool
	for i := 0; i < 100; i++ {
		if card, found := r.cache.peek(id); found && card.Title == "Fresh" {
			freshInL1 = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !freshInL1 {
		t.Fatal("fresh card was not stored in L1")
	}
}

func TestWebPreviewCardWithoutImageIsNotLarge(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = io.WriteString(w, `<html><head><meta property="og:title" content="Text Only"></head></html>`)
	}))
	defer srv.Close()
	r := newTestWebPreviewResolver(t, true, 600)
	b := testPreviewBackend(newFakeWebPreviewStore())
	card, err := r.resolve(context.Background(), b, srv.URL+"/text")
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	media := card.media().(*tg.MessageMediaWebPage)
	page, _ := media.Webpage.(*tg.WebPage)
	if media.ForceLargeMedia || page == nil || page.HasLargeMedia || page.Photo != nil {
		t.Fatalf("text-only card should not request large media: %#v", media)
	}
}

func TestWebPreviewPendingDeadlineAndID(t *testing.T) {
	now := time.Now().Unix()
	media := pendingWebPreview("看看 https://EXAMPLE.com:443/a?x=1#frag")
	web, ok := media.(*tg.MessageMediaWebPage)
	if !ok {
		t.Fatalf("pending media = %T", media)
	}
	pending, ok := web.Webpage.(*tg.WebPagePending)
	if !ok {
		t.Fatalf("pending page = %T", web.Webpage)
	}
	wantURL := "https://example.com/a?x=1"
	if pending.URL != wantURL || pending.ID != previewID(wantURL) {
		t.Fatalf("pending = %+v, want url %q id %d", pending, wantURL, previewID(wantURL))
	}
	if web.ForceLargeMedia || web.ForceSmallMedia {
		t.Fatal("pending placeholder must not force size without client input")
	}
	if int64(pending.Date) < now+int64(webPagePendingLifetime/time.Second)-2 {
		t.Fatalf("pending deadline too short: %d (now=%d)", pending.Date, now)
	}
}

func TestWebPreviewCacheBoundedAndInvalidate(t *testing.T) {
	c := newPreviewCache(2, time.Hour, time.Now)
	c.store(1, webPreviewCard{ID: 1, State: webPreviewStateDone})
	c.store(2, webPreviewCard{ID: 2, State: webPreviewStateDone})
	c.store(3, webPreviewCard{ID: 3, State: webPreviewStateDone})
	if c.ll.Len() != 2 {
		t.Fatalf("cache len = %d, want 2", c.ll.Len())
	}
	if _, ok := c.peek(1); ok {
		t.Fatal("LRU did not evict oldest entry")
	}
	c.invalidate(2)
	if _, ok := c.peek(2); ok {
		t.Fatal("invalidate did not remove entry")
	}
}

func TestAutoMessageEntitiesRejectsEmailAndInvalidTLD(t *testing.T) {
	got := autoMessageEntities("mail user@example.com and foo.internal/x")
	if len(got) != 0 {
		t.Fatalf("unexpected entities for email/internal host: %+v", got)
	}
}
