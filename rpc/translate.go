package rpc

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
)

const (
	maxTranslateItems       = 20
	maxTranslateBytes       = 24 * 1024
	maxTranslateOutputBytes = 4 * maxTranslateBytes
	translateTimeout        = 8 * time.Second
	translateSlots          = 4
	maxTranslateBody        = 1 << 20
)

var (
	translateFreeURL = "https://translate.googleapis.com/translate_a/single"
	translatePaidURL = "https://translation.googleapis.com/language/translate/v2"

	translateKeyMu sync.RWMutex
	translateKey   string

	translateHTTP     = &http.Client{Timeout: translateTimeout, CheckRedirect: sameHostRedirect}
	translateSlotsCh  = make(chan struct{}, translateSlots)
	translateQuota    = newUserQuota(3, 60)
	translateInflight = newUserInflight(2)

	errTranslateQuota = errors.New("translate: quota exceeded")
)

type userInflight struct {
	mu     sync.Mutex
	limit  int
	counts map[int64]int
}

func newUserInflight(limit int) *userInflight {
	if limit < 1 {
		limit = 1
	}
	return &userInflight{limit: limit, counts: make(map[int64]int)}
}

func (u *userInflight) acquire(userID int64) bool {
	if u == nil || userID == 0 {
		return true
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.counts[userID] >= u.limit {
		return false
	}
	u.counts[userID]++
	return true
}

func (u *userInflight) release(userID int64) {
	if u == nil || userID == 0 {
		return
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if n := u.counts[userID]; n > 1 {
		u.counts[userID] = n - 1
	} else {
		delete(u.counts, userID)
	}
}

type quotaBucket struct {
	tokens float64
	last   time.Time
}

type userQuota struct {
	mu      sync.Mutex
	rate    float64
	burst   float64
	buckets map[int64]*quotaBucket
	lastGC  time.Time
}

func newUserQuota(rate, burst float64) *userQuota {
	return &userQuota{rate: rate, burst: burst, buckets: make(map[int64]*quotaBucket), lastGC: time.Now()}
}

func (q *userQuota) take(userID int64, cost int) bool {
	if q == nil || userID == 0 {
		return true
	}
	if cost < 1 {
		cost = 1
	}
	now := time.Now()
	q.mu.Lock()
	defer q.mu.Unlock()
	if now.Sub(q.lastGC) > 5*time.Minute {
		for id, b := range q.buckets {
			if now.Sub(b.last) > 10*time.Minute {
				delete(q.buckets, id)
			}
		}
		q.lastGC = now
	}
	b := q.buckets[userID]
	if b == nil {
		b = &quotaBucket{tokens: q.burst, last: now}
		q.buckets[userID] = b
	}
	b.tokens += now.Sub(b.last).Seconds() * q.rate
	if b.tokens > q.burst {
		b.tokens = q.burst
	}
	b.last = now
	if b.tokens < float64(cost) {
		return false
	}
	b.tokens -= float64(cost)
	return true
}

func sameHostRedirect(req *http.Request, via []*http.Request) error {
	if len(via) == 0 {
		return nil
	}
	if req.URL.Scheme != "https" || req.URL.Host != via[0].URL.Host {
		return http.ErrUseLastResponse
	}
	if len(via) >= 3 {
		return http.ErrUseLastResponse
	}
	return nil
}

func SetTranslateKey(key string) {
	translateKeyMu.Lock()
	translateKey = strings.TrimSpace(key)
	translateKeyMu.Unlock()
}

var translateEnabled atomic.Bool

func init() { translateEnabled.Store(true) }

func SetTranslateEnabled(enabled bool) { translateEnabled.Store(enabled) }

func registerTranslateHandler(d *Dispatcher) {
	if err := d.table.Add(layerx.SymMessagesTranslateText, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		return d.handleTranslateText(ctx, m)
	}); err != nil {
		d.log.Warn("rpc: register messages.translateText", "err", err)
	}
	if err := d.table.Add(layerx.SymMessagesTogglePeerTranslations, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		return d.handleTogglePeerTranslations(ctx, m)
	}); err != nil {
		d.log.Warn("rpc: register messages.togglePeerTranslations", "err", err)
	}
}

func (d *Dispatcher) handleTogglePeerTranslations(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
	req, ok := m.Obj().(*tg.MessagesTogglePeerTranslationsRequest)
	if !ok {
		return nil, authErr(400, "BAD_REQUEST")
	}
	viewer, err := requireUser(ctx)
	if err != nil {
		return nil, err
	}
	if !translateEnabled.Load() {
		return nil, authErr(406, "TRANSLATIONS_DISABLED")
	}
	st, err := authStore(d)
	if err != nil {
		return nil, err
	}
	peer, err := resolveUserPeer(ctx, st, req.Peer, viewer)
	if err != nil {
		return nil, err
	}
	if err := st.SetPeerTranslationsDisabled(ctx, viewer, peer.ID, req.Disabled); err != nil {
		return nil, err
	}
	return &tg.BoolTrue{}, nil
}

func (d *Dispatcher) handleTranslateText(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
	req, ok := m.Obj().(*tg.MessagesTranslateTextRequest)
	if !ok {
		return nil, authErr(400, "BAD_REQUEST")
	}
	viewer, err := requireUser(ctx)
	if err != nil {
		return nil, err
	}
	if !translateEnabled.Load() {
		return nil, authErr(406, "TRANSLATIONS_DISABLED")
	}
	to := strings.ToLower(strings.TrimSpace(req.GetToLang()))
	if !validLangCode(to) || !supportedOnly(to) {
		return nil, authErr(400, "TO_LANG_INVALID")
	}

	peer, hasPeer := req.GetPeer()
	ids, hasIDs := req.GetID()
	items, hasText := req.GetText()
	idMode := hasPeer && hasIDs && len(ids) > 0
	textMode := hasText && len(items) > 0
	if idMode == textMode {
		return nil, authErr(400, "INPUT_TEXT_EMPTY")
	}

	var texts []string
	if idMode {
		st, err := authStore(d)
		if err != nil {
			return nil, err
		}
		u, err := resolveUserPeer(ctx, st, peer, viewer)
		if err != nil {
			return nil, err
		}
		for _, id := range ids {
			if id <= 0 {
				return nil, authErr(400, "MSG_ID_INVALID")
			}
			msg, err := st.GetMessageInConv(ctx, viewer, u.ID, int64(id))
			if errors.Is(err, sql.ErrNoRows) {
				return nil, authErr(400, "MSG_ID_INVALID")
			}
			if err != nil {
				return nil, err
			}
			// Service messages carry internal payloads (theme/wallpaper JSON,
			// custom wallpaper access hashes); never send them to the external
			// translation provider. Keep the slot so results stay aligned.
			if msg.ServiceAction != 0 {
				texts = append(texts, "")
				continue
			}
			texts = append(texts, msg.Text)
		}
	} else {
		for _, item := range items {
			texts = append(texts, item.Text)
		}
	}

	if len(texts) > maxTranslateItems {
		return nil, authErr(400, "INPUT_TEXT_TOO_LONG")
	}
	total, content := 0, 0
	for _, text := range texts {
		if strings.TrimSpace(text) == "" {
			if textMode {
				return nil, authErr(400, "INPUT_TEXT_EMPTY")
			}
			continue
		}
		content++
		total += len(text)
		if total > maxTranslateBytes {
			return nil, authErr(400, "INPUT_TEXT_TOO_LONG")
		}
	}
	if content == 0 {
		if idMode {
			// Only service messages were requested; return empty translated
			// slots without calling the external provider.
			return &tg.MessagesTranslateResult{Result: make([]tg.TextWithEntities, len(texts))}, nil
		}
		return nil, authErr(400, "INPUT_TEXT_EMPTY")
	}
	if !translateQuota.take(viewer, content) {
		return nil, authErr(400, "TRANSLATE_REQ_QUOTA_EXCEEDED")
	}
	if !translateInflight.acquire(viewer) {
		return nil, authErr(400, "TRANSLATE_REQ_QUOTA_EXCEEDED")
	}
	defer translateInflight.release(viewer)

	out := &tg.MessagesTranslateResult{Result: make([]tg.TextWithEntities, len(texts))}
	produced := 0
	for i, text := range texts {
		if strings.TrimSpace(text) == "" {
			continue
		}
		translated, err := translateText(ctx, text, to)
		if err != nil {
			return nil, translateError(err)
		}
		if strings.TrimSpace(translated) == "" {
			return nil, authErr(500, "TRANSLATE_REQ_FAILED")
		}
		produced += len(translated)
		if produced > maxTranslateOutputBytes {
			return nil, authErr(500, "TRANSLATE_REQ_FAILED")
		}
		out.Result[i] = tg.TextWithEntities{Text: translated}
	}
	return out, nil
}

func translateError(err error) error {
	switch {
	case errors.Is(err, errTranslateQuota):
		return authErr(400, "TRANSLATE_REQ_QUOTA_EXCEEDED")
	case errors.Is(err, context.DeadlineExceeded):
		return authErr(500, "TRANSLATION_TIMEOUT")
	default:
		return authErr(500, "TRANSLATE_REQ_FAILED")
	}
}

func translateText(ctx context.Context, text, to string) (string, error) {
	translateKeyMu.RLock()
	key := translateKey
	translateKeyMu.RUnlock()
	if key != "" {
		return translateWithKey(ctx, key, text, to)
	}
	return translateFree(ctx, text, to)
}

func translateFree(ctx context.Context, text, to string) (string, error) {
	form := url.Values{}
	form.Set("client", "gtx")
	form.Set("sl", "auto")
	form.Set("tl", to)
	form.Set("dt", "t")
	form.Set("q", text)

	body, status, err := translateRequest(ctx, http.MethodPost, translateFreeURL,
		"application/x-www-form-urlencoded", form.Encode())
	if err != nil {
		return "", err
	}
	if status == http.StatusTooManyRequests {
		return "", errTranslateQuota
	}
	if status != http.StatusOK {
		return "", fmt.Errorf("translate: http %d", status)
	}
	return parseFreeTranslate(body)
}

func translateWithKey(ctx context.Context, key, text, to string) (string, error) {
	form := url.Values{}
	form.Set("q", text)
	form.Set("target", to)
	form.Set("format", "text")

	body, status, err := translateRequest(ctx, http.MethodPost,
		translatePaidURL+"?key="+url.QueryEscape(key), "application/x-www-form-urlencoded", form.Encode())
	if err != nil {
		return "", err
	}
	if status == http.StatusTooManyRequests {
		return "", errTranslateQuota
	}
	if status != http.StatusOK {
		return "", fmt.Errorf("translate: http %d", status)
	}

	var payload struct {
		Data struct {
			Translations []struct {
				TranslatedText string `json:"translatedText"`
			} `json:"translations"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return "", fmt.Errorf("translate: decode: %w", err)
	}
	if len(payload.Data.Translations) == 0 {
		return "", errors.New("translate: empty response")
	}
	return payload.Data.Translations[0].TranslatedText, nil
}

func translateRequest(ctx context.Context, method, target, contentType, body string) ([]byte, int, error) {
	select {
	case translateSlotsCh <- struct{}{}:
		defer func() { <-translateSlotsCh }()
	case <-ctx.Done():
		return nil, 0, ctx.Err()
	}

	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, target, reader)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("User-Agent", "Baigram/1.0")
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := translateHTTP.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxTranslateBody))
	if err != nil {
		return nil, resp.StatusCode, err
	}
	return data, resp.StatusCode, nil
}

func parseFreeTranslate(body []byte) (string, error) {
	var root []json.RawMessage
	if err := json.Unmarshal(body, &root); err != nil {
		return "", fmt.Errorf("translate: decode: %w", err)
	}
	if len(root) == 0 {
		return "", errors.New("translate: empty response")
	}
	var segments [][]json.RawMessage
	if err := json.Unmarshal(root[0], &segments); err != nil {
		return "", fmt.Errorf("translate: decode segments: %w", err)
	}
	var b strings.Builder
	for _, seg := range segments {
		if len(seg) == 0 {
			continue
		}
		var piece string
		if err := json.Unmarshal(seg[0], &piece); err != nil {
			continue
		}
		b.WriteString(piece)
	}
	if b.Len() == 0 {
		return "", errors.New("translate: no text in response")
	}
	return b.String(), nil
}

func validLangCode(code string) bool {
	if len(code) == 0 || len(code) > 16 {
		return false
	}
	for _, r := range code {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			continue
		}
		return false
	}
	return true
}

const iso6391 = "aa ab ae af ak am an ar as av ay az ba be bg bh bi bm bn bo br bs ca ce ch co cr cs cu cv cy da de dv dz ee el en eo es et eu fa ff fi fj fo fr fy ga gd gl gn gu gv ha he hi ho hr ht hu hy hz ia id ie ig ii ik io is it iu ja jv ka kg ki kj kk kl km kn ko kr ks ku kv kw ky la lb lg li ln lo lt lu lv mg mh mi mk ml mn mr ms mt my na nb nd ne ng nl nn no nr nv ny oc oj om or os pa pi pl ps pt qu rm rn ro ru rw sa sc sd se sg si sk sl sm sn so sq sr ss st su sv sw ta te tg th ti tk tl tn to tr ts tt tw ty ug uk ur uz ve vi vo wa wo xh yi yo za zh zu"

var supportedToLang = func() map[string]struct{} {
	out := make(map[string]struct{}, 200)
	for _, code := range strings.Fields(iso6391) {
		out[code] = struct{}{}
	}
	for _, alias := range []string{"zh-hans", "zh-hant", "zh-cn", "zh-tw", "pt-br", "pt-pt", "sr-latn", "uz-latn"} {
		out[alias] = struct{}{}
	}
	return out
}()

func supportedOnly(lang string) bool {
	if _, ok := supportedToLang[lang]; ok {
		return true
	}
	if i := strings.IndexByte(lang, '-'); i > 0 {
		_, ok := supportedToLang[lang[:i]]
		return ok
	}
	return false
}
