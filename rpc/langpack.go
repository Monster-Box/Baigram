package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/mtp"
)

const (
	langPackCacheSize = 8
	maxLangPackKeys   = 4096
	langPackBindings  = 4096
	defaultLangPack   = "tdesktop"
	defaultLangCode   = "en"

	langPackInflightCap = 64
	langPackRatePerSec  = 2
	langPackRateBurst   = 20
)

type langPackBucket struct {
	tokens float64
	last   time.Time
}

type langPackRateLimiter struct {
	mu      sync.Mutex
	rate    float64
	burst   float64
	buckets map[string]*langPackBucket
	lastGC  time.Time
}

func newLangPackRateLimiter(rate, burst float64) *langPackRateLimiter {
	return &langPackRateLimiter{
		rate:    rate,
		burst:   burst,
		buckets: make(map[string]*langPackBucket),
		lastGC:  time.Now(),
	}
}

func (l *langPackRateLimiter) take(key string) bool {
	if l == nil || l.rate <= 0 {
		return true
	}
	now := time.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	if now.Sub(l.lastGC) > 5*time.Minute {
		for k, b := range l.buckets {
			if now.Sub(b.last) > 10*time.Minute {
				delete(l.buckets, k)
			}
		}
		l.lastGC = now
	}
	b := l.buckets[key]
	if b == nil {
		b = &langPackBucket{tokens: l.burst, last: now}
		l.buckets[key] = b
	}
	b.tokens += now.Sub(b.last).Seconds() * l.rate
	if b.tokens > l.burst {
		b.tokens = l.burst
	}
	b.last = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

func (l *langPackRateLimiter) retryAfter(key string) int {
	if l == nil || l.rate <= 0 {
		return 1
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.buckets[key]
	if b == nil {
		return 1
	}
	need := (1 - b.tokens) / l.rate
	secs := int(need) + 1
	if secs < 1 {
		secs = 1
	}
	if secs > 60 {
		secs = 60
	}
	return secs
}

var (
	langPackRate          = newLangPackRateLimiter(langPackRatePerSec, langPackRateBurst)
	langPackInflightSlots = make(chan struct{}, langPackInflightCap)
)

func langPackClientKey(sess *mtp.Session) string {
	if sess == nil {
		return "anon"
	}
	if sess.AuthKey != nil {
		if id := sess.AuthKeyID(); id != 0 {
			return fmt.Sprintf("key:%d", id)
		}
	}
	if ip := sess.LastIP(); ip != "" {
		return "ip:" + ip
	}
	return fmt.Sprintf("sess:%d", sess.SessionID())
}

// admit 挡住预登录放大: 每客户端限速 + 全局在途上限
func (d *Dispatcher) langPackAdmit(ctx context.Context) (func(), error) {
	sess := rpcSession(ctx)
	key := langPackClientKey(sess)
	if !langPackRate.take(key) {
		return nil, authErr(420, fmt.Sprintf("FLOOD_WAIT_%d", langPackRate.retryAfter(key)))
	}
	select {
	case langPackInflightSlots <- struct{}{}:
		return func() { <-langPackInflightSlots }, nil
	case <-ctx.Done():
		return nil, authErr(500, "INTERNAL")
	}
}

func sessionLanguage(ctx context.Context) (pack, code string, ok bool) {
	sess := rpcSession(ctx)
	if sess == nil {
		return "", "", false
	}
	p, c := sess.Language()
	p = normalizePlatform(p)
	c = normalizeLangCode(c)
	if p == "" && c == "" {
		return "", "", false
	}
	return p, c, true
}

func normalizePlatform(p string) string {
	p = strings.ToLower(strings.TrimSpace(p))
	p = strings.TrimSuffix(p, "-raw")
	switch p {
	case "":
		return ""
	case "web":
		return "webk"
	}
	return strings.ReplaceAll(p, "_", "-")
}

func normalizeLangCode(c string) string {
	c = strings.ToLower(strings.TrimSpace(c))
	c = strings.ReplaceAll(c, "_", "-")
	c = strings.TrimSuffix(c, "-raw")
	switch c { //映射
	case "zh", "zh-cn", "zh-sg", "zh-chs", "chs":
		return "zh-hans"
	case "zh-tw", "zh-hk", "zh-mo", "zh-cht", "cht":
		return "zh-hant"
	case "pt":
		return "pt-br"
	case "no", "nb-no":
		return "nb"
	case "in":
		return "id"
	case "iw":
		return "he"
	}
	return c
}

func resolveLangPack(ctx context.Context, requested string) string {
	if p := normalizePlatform(requested); p != "" {
		return p
	}
	if p, _, ok := sessionLanguage(ctx); ok && p != "" {
		return p
	}
	return defaultLangPack
}

func resolveLangCode(ctx context.Context, requested string) string {
	if c := normalizeLangCode(requested); c != "" {
		return c
	}
	if _, c, ok := sessionLanguage(ctx); ok && c != "" {
		return c
	}
	return defaultLangCode
}

var (
	userLangSaved  sync.Map
	userLangWrites sync.Map
)

const userLangWriteInterval = 10 * time.Second

func (d *Dispatcher) persistUserLanguage(userID int64, platform, lang string) {
	if userID == 0 || d.store == nil || platform == "" || lang == "" {
		return
	}
	key := platform + "/" + lang
	if v, ok := userLangSaved.Load(userID); ok && v.(string) == key {
		return
	}
	now := time.Now()
	if v, ok := userLangWrites.Load(userID); ok && now.Sub(v.(time.Time)) < userLangWriteInterval {
		return
	}
	userLangSaved.Store(userID, key)
	userLangWrites.Store(userID, now)
	st := d.store
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := st.SetUserLanguage(ctx, userID, platform, lang); err != nil {
			userLangSaved.Delete(userID)
			d.log.Debug("rpc: persist user language", "err", err)
		}
	}()
}

type langPackManifest struct {
	GeneratedAt time.Time       `json:"generated_at"`
	Entries     []langPackEntry `json:"entries"`
}

type langPackEntry struct {
	Platform   string `json:"platform"`
	Lang       string `json:"lang"`
	Name       string `json:"name"`
	NativeName string `json:"native_name"`
	Official   bool   `json:"official"`
	RTL        bool   `json:"rtl,omitempty"`
	BaseLang   string `json:"base_lang_code,omitempty"`
	Plural     string `json:"plural_code,omitempty"`
	Version    int    `json:"version"`
	Strings    int    `json:"strings"`
	Translated int    `json:"translated_count"`
	File       string `json:"file"`
	Status     string `json:"status"`
}

type langPackFile struct {
	Platform        string                     `json:"platform"`
	LangCode        string                     `json:"lang_code"`
	Name            string                     `json:"name"`
	NativeName      string                     `json:"native_name"`
	Official        bool                       `json:"official"`
	RTL             bool                       `json:"rtl,omitempty"`
	BaseLangCode    string                     `json:"base_lang_code,omitempty"`
	PluralCode      string                     `json:"plural_code,omitempty"`
	StringsCount    int                        `json:"strings_count"`
	TranslatedCount int                        `json:"translated_count"`
	Version         int                        `json:"version"`
	FromVersion     int                        `json:"from_version"`
	Strings         map[string]json.RawMessage `json:"strings"`

	keysOnce sync.Once
	keys     []string
}

type langPackPlural struct {
	Zero  string `json:"zero"`
	One   string `json:"one"`
	Two   string `json:"two"`
	Few   string `json:"few"`
	Many  string `json:"many"`
	Other string `json:"other"`
}

type langPackStore struct {
	dir        string
	mu         sync.Mutex
	byPlatform map[string][]langPackEntry
	byKey      map[string]langPackEntry
	cache      map[string]*langPackFile
	used       []string
	loading    sync.Map
}

var langPackBuildSlots = make(chan struct{}, 4)

var (
	langPacksMu sync.RWMutex
	langPacks   *langPackStore
)

func LoadLangPacks(dir string) error {
	b, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return err
	}
	var m langPackManifest
	if err := json.Unmarshal(b, &m); err != nil {
		return err
	}
	s := &langPackStore{
		dir:        dir,
		byPlatform: make(map[string][]langPackEntry),
		byKey:      make(map[string]langPackEntry),
		cache:      make(map[string]*langPackFile),
	}
	for _, e := range m.Entries {
		if e.Status != "ok" || e.File == "" {
			continue
		}
		s.byKey[e.Platform+"/"+e.Lang] = e
	}
	if len(s.byKey) == 0 {
		return errors.New("manifest has no language packs")
	}
	for _, e := range s.byKey {
		s.byPlatform[e.Platform] = append(s.byPlatform[e.Platform], e)
	}
	for p := range s.byPlatform {
		list := s.byPlatform[p]
		sort.Slice(list, func(i, j int) bool { return list[i].Lang < list[j].Lang })
	}
	langPacksMu.Lock()
	langPacks = s
	langPacksMu.Unlock()
	return nil
}

// ReloadLangPacks 重新读盘并原子替换 失败保留旧数据
func ReloadLangPacks(dir string) error {
	return LoadLangPacks(dir)
}

func langPackSnapshot() *langPackStore {
	langPacksMu.RLock()
	defer langPacksMu.RUnlock()
	return langPacks
}

func (s *langPackStore) languages(platform string) ([]langPackEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	list, ok := s.byPlatform[platform]
	return list, ok
}

func (s *langPackStore) entry(platform, lang string) (langPackEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.byKey[platform+"/"+lang]
	return e, ok
}

// 兼容web客户端的措施
func (s *langPackStore) lookupLang(platform, lang string) (langPackEntry, bool) {
	if e, ok := s.entry(platform, lang); ok {
		return e, true
	}
	if i := strings.IndexByte(lang, '-'); i > 0 {
		return s.entry(platform, lang[:i])
	}
	return langPackEntry{}, false
}

func (s *langPackStore) pathFor(file string) string {
	if file == "" {
		return ""
	}
	full := filepath.Join(s.dir, filepath.FromSlash(file))
	rel, err := filepath.Rel(s.dir, full)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return ""
	}
	return full
}

func (s *langPackStore) load(e langPackEntry) (*langPackFile, error) {
	key := e.Platform + "/" + e.Lang
	s.mu.Lock()
	if p, ok := s.cache[key]; ok {
		s.touchLocked(key)
		s.mu.Unlock()
		return p, nil
	}
	guard, _ := s.loading.LoadOrStore(key, &sync.Mutex{})
	s.mu.Unlock()

	gate := guard.(*sync.Mutex)
	gate.Lock()
	defer gate.Unlock()

	s.mu.Lock()
	if p, ok := s.cache[key]; ok {
		s.touchLocked(key)
		s.mu.Unlock()
		s.loading.Delete(key)
		return p, nil
	}
	s.mu.Unlock()

	b, err := os.ReadFile(s.pathFor(e.File))
	if err != nil {
		s.loading.Delete(key)
		return nil, err
	}
	var p langPackFile
	if err := json.Unmarshal(b, &p); err != nil {
		s.loading.Delete(key)
		return nil, err
	}

	s.mu.Lock()
	s.cache[key] = &p
	s.touchLocked(key)
	s.healLocked(key, len(p.Strings))
	for len(s.cache) > langPackCacheSize && len(s.used) > 0 {
		oldest := s.used[0]
		s.used = s.used[1:]
		delete(s.cache, oldest)
	}
	s.mu.Unlock()
	s.loading.Delete(key)
	return &p, nil
}

// healLocked manifest 和包文件条数不一致时以包文件为准
func (s *langPackStore) healLocked(key string, count int) {
	e, ok := s.byKey[key]
	if !ok || e.Strings == count {
		return
	}
	e.Strings = count
	s.byKey[key] = e
	list := s.byPlatform[e.Platform]
	for i := range list {
		if list[i].Lang == e.Lang {
			list[i].Strings = count
			break
		}
	}
}

func (s *langPackStore) touchLocked(key string) {
	for i, k := range s.used {
		if k == key {
			s.used = append(s.used[:i], s.used[i+1:]...)
			break
		}
	}
	s.used = append(s.used, key)
}

func (e langPackEntry) tlLanguage() *tg.LangPackLanguage {
	l := &tg.LangPackLanguage{
		Official:        e.Official,
		Rtl:             e.RTL,
		Name:            e.Name,
		NativeName:      e.NativeName,
		LangCode:        e.Lang,
		PluralCode:      e.Plural,
		StringsCount:    e.Strings,
		TranslatedCount: e.Translated,
	}
	if e.BaseLang != "" {
		l.SetBaseLangCode(e.BaseLang)
	}
	return l
}

func (p *langPackFile) sortedKeys() []string {
	p.keysOnce.Do(func() {
		keys := make([]string, 0, len(p.Strings))
		for k := range p.Strings {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		p.keys = keys
	})
	return p.keys
}

func (p *langPackFile) tlString(key string) tg.LangPackStringClass {
	raw, ok := p.Strings[key]
	if !ok || len(raw) == 0 || string(raw) == "null" {
		return &tg.LangPackStringDeleted{Key: key}
	}
	if raw[0] == '"' {
		var v string
		if err := json.Unmarshal(raw, &v); err != nil {
			return &tg.LangPackStringDeleted{Key: key}
		}
		return &tg.LangPackString{Key: key, Value: v}
	}
	var pl langPackPlural
	if err := json.Unmarshal(raw, &pl); err != nil {
		return &tg.LangPackStringDeleted{Key: key}
	}
	other := pl.Other
	if other == "" {
		for _, v := range []string{pl.One, pl.Few, pl.Many, pl.Zero, pl.Two} {
			if v != "" {
				other = v
				break
			}
		}
	}
	s := &tg.LangPackStringPluralized{Key: key, OtherValue: other}
	if pl.Zero != "" {
		s.SetZeroValue(pl.Zero)
	}
	if pl.One != "" {
		s.SetOneValue(pl.One)
	}
	if pl.Two != "" {
		s.SetTwoValue(pl.Two)
	}
	if pl.Few != "" {
		s.SetFewValue(pl.Few)
	}
	if pl.Many != "" {
		s.SetManyValue(pl.Many)
	}
	return s
}

func (p *langPackFile) tlDifference(from int, keys []string) *tg.LangPackDifference {
	d := &tg.LangPackDifference{
		LangCode:    p.LangCode,
		FromVersion: from,
		Version:     p.Version,
		Strings:     make([]tg.LangPackStringClass, 0, len(keys)),
	}
	for _, k := range keys {
		d.Strings = append(d.Strings, p.tlString(k))
	}
	return d
}

type langPackLanguageVector []*tg.LangPackLanguage

func (v langPackLanguageVector) Encode(b *bin.Buffer) error { return v.EncodeVector(b) }

func (langPackLanguageVector) Decode(*bin.Buffer) error {
	return errors.New("rpc: langPackLanguageVector decode")
}

func (v langPackLanguageVector) EncodeVector(b *bin.Buffer) error {
	b.PutVectorHeader(len(v))
	for _, l := range v {
		if err := l.Encode(b); err != nil {
			return err
		}
	}
	return nil
}

func (v langPackLanguageVector) EncodeVectorAt(b *bin.Buffer, layer layerx.Layer) error {
	b.PutVectorHeader(len(v))
	for _, l := range v {
		if err := layerx.Put(b, layer, l); err != nil {
			return err
		}
	}
	return nil
}

func (v langPackLanguageVector) ValidateResult(m *layerx.Mark) error {
	for _, l := range v {
		if l == nil {
			return layerx.ErrNil
		}
		if err := m.CheckRes(l); err != nil {
			return err
		}
	}
	return nil
}

type langPackStringVector []tg.LangPackStringClass

func (v langPackStringVector) Encode(b *bin.Buffer) error { return v.EncodeVector(b) }

func (langPackStringVector) Decode(*bin.Buffer) error {
	return errors.New("rpc: langPackStringVector decode")
}

func (v langPackStringVector) EncodeVector(b *bin.Buffer) error {
	b.PutVectorHeader(len(v))
	for _, s := range v {
		if err := s.Encode(b); err != nil {
			return err
		}
	}
	return nil
}

func (v langPackStringVector) EncodeVectorAt(b *bin.Buffer, layer layerx.Layer) error {
	b.PutVectorHeader(len(v))
	for _, s := range v {
		if err := layerx.Put(b, layer, s); err != nil {
			return err
		}
	}
	return nil
}

func (v langPackStringVector) ValidateResult(m *layerx.Mark) error {
	for _, s := range v {
		if s == nil {
			return layerx.ErrNil
		}
		if err := m.CheckRes(s); err != nil {
			return err
		}
	}
	return nil
}

type langPackBinding struct {
	platform string
	lang     string
	version  int
}

var (
	langBindMu    sync.Mutex
	langBindings  = make(map[int64]langPackBinding)
	langBindOrder []int64
)

func langPackSessionKey(sess *mtp.Session) int64 {
	if sess == nil {
		return 0
	}
	if sess.AuthKey != nil {
		if id := sess.AuthKeyID(); id != 0 {
			return id
		}
	}
	return sess.SessionID()
}

func bindLangPack(sess *mtp.Session, platform, lang string, version int) {
	key := langPackSessionKey(sess)
	if key == 0 {
		return
	}
	langBindMu.Lock()
	defer langBindMu.Unlock()
	if _, exists := langBindings[key]; !exists {
		langBindOrder = append(langBindOrder, key)
		for len(langBindings) >= langPackBindings && len(langBindOrder) > 0 {
			oldest := langBindOrder[0]
			langBindOrder = langBindOrder[1:]
			delete(langBindings, oldest)
		}
	}
	langBindings[key] = langPackBinding{platform: platform, lang: lang, version: version}
}

func boundLangPack(sess *mtp.Session) (langPackBinding, bool) {
	key := langPackSessionKey(sess)
	if key == 0 {
		return langPackBinding{}, false
	}
	langBindMu.Lock()
	defer langBindMu.Unlock()
	b, ok := langBindings[key]
	return b, ok
}

func registerLangPackHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymLangpackGetLanguages, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		return d.handleLangPackLanguages(ctx, m)
	}); err != nil {
		d.log.Warn("rpc: register langpack.getLanguages", "err", err)
	}
	if err := d.table.Add(layerx.SymLangpackGetLanguage, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		return d.handleLangPackLanguage(ctx, m)
	}); err != nil {
		d.log.Warn("rpc: register langpack.getLanguage", "err", err)
	}
	if err := d.table.Add(layerx.SymLangpackGetLangPack, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		return d.handleLangPackGet(ctx, m)
	}); err != nil {
		d.log.Warn("rpc: register langpack.getLangPack", "err", err)
	}
	if err := d.table.Add(layerx.SymLangpackGetStrings, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		return d.handleLangPackStrings(ctx, m)
	}); err != nil {
		d.log.Warn("rpc: register langpack.getStrings", "err", err)
	}
	if err := d.table.Add(layerx.SymLangpackGetDifference, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		return d.handleLangPackDifference(ctx, m)
	}); err != nil {
		d.log.Warn("rpc: register langpack.getDifference", "err", err)
	}
}

func (d *Dispatcher) handleLangPackLanguages(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
	req, ok := m.Obj().(*tg.LangpackGetLanguagesRequest)
	if !ok {
		return nil, authErr(400, "BAD_REQUEST")
	}
	return d.langPackLanguages(ctx, req.LangPack)
}

func (d *Dispatcher) langPackLanguages(ctx context.Context, requestedPack string) (layerx.Out, error) {
	release, err := d.langPackAdmit(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	st := langPackSnapshot()
	if st == nil {
		return nil, authErr(400, "LANG_PACK_INVALID")
	}
	platform := resolveLangPack(ctx, requestedPack)
	list, ok := st.languages(platform)
	if !ok {
		return nil, authErr(400, "LANG_PACK_INVALID")
	}
	out := make(langPackLanguageVector, 0, len(list))
	for _, e := range list {
		out = append(out, e.tlLanguage())
	}
	return out, nil
}

func (d *Dispatcher) handleLangPackLanguage(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
	release, err := d.langPackAdmit(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	req, ok := m.Obj().(*tg.LangpackGetLanguageRequest)
	if !ok {
		return nil, authErr(400, "BAD_REQUEST")
	}
	st := langPackSnapshot()
	if st == nil {
		return nil, authErr(400, "LANG_PACK_INVALID")
	}
	platform := resolveLangPack(ctx, req.LangPack)
	lang := resolveLangCode(ctx, req.LangCode)
	e, ok := st.lookupLang(platform, lang)
	if !ok {
		d.log.Debug("rpc: langpack not supported", "pack", platform, "lang", lang)
		return nil, authErr(400, "LANG_CODE_NOT_SUPPORTED")
	}
	if viewer, err := requireUser(ctx); err == nil {
		d.persistUserLanguage(viewer, platform, lang)
	}
	return e.tlLanguage(), nil
}

func (d *Dispatcher) handleLangPackGet(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
	req, ok := m.Obj().(*tg.LangpackGetLangPackRequest)
	if !ok {
		return nil, authErr(400, "BAD_REQUEST")
	}
	return d.langPackGet(ctx, req.LangPack, req.LangCode)
}

func (d *Dispatcher) langPackGet(ctx context.Context, requestedPack, requestedLang string) (layerx.Out, error) {
	release, err := d.langPackAdmit(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	st := langPackSnapshot()
	if st == nil {
		return nil, authErr(400, "LANG_PACK_INVALID")
	}
	platform := resolveLangPack(ctx, requestedPack)
	lang := resolveLangCode(ctx, requestedLang)
	e, ok := st.lookupLang(platform, lang)
	if !ok {
		d.log.Debug("rpc: langpack not supported", "pack", platform, "lang", lang)
		return nil, authErr(400, "LANG_CODE_NOT_SUPPORTED")
	}
	p, err := st.load(e)
	if err != nil {
		return nil, langPackLoadErr(err)
	}
	bindLangPack(rpcSession(ctx), platform, lang, p.Version)
	if viewer, err := requireUser(ctx); err == nil {
		d.persistUserLanguage(viewer, platform, lang)
	}
	return buildLangPackFull(ctx, p, 0)
}

func (d *Dispatcher) handleLangPackStrings(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
	req, ok := m.Obj().(*tg.LangpackGetStringsRequest)
	if !ok {
		return nil, authErr(400, "BAD_REQUEST")
	}
	return d.langPackStrings(ctx, req.LangPack, req.LangCode, req.Keys)
}

func (d *Dispatcher) langPackStrings(ctx context.Context, requestedPack, requestedLang string, keys []string) (layerx.Out, error) {
	release, err := d.langPackAdmit(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	if len(keys) == 0 || len(keys) > maxLangPackKeys {
		return nil, authErr(400, "BAD_REQUEST")
	}
	st := langPackSnapshot()
	if st == nil {
		return nil, authErr(400, "LANG_PACK_INVALID")
	}
	platform := resolveLangPack(ctx, requestedPack)
	lang := resolveLangCode(ctx, requestedLang)
	e, ok := st.lookupLang(platform, lang)
	if !ok {
		d.log.Debug("rpc: langpack not supported", "pack", platform, "lang", lang)
		return nil, authErr(400, "LANG_CODE_NOT_SUPPORTED")
	}
	p, err := st.load(e)
	if err != nil {
		return nil, langPackLoadErr(err)
	}
	bindLangPack(rpcSession(ctx), platform, lang, p.Version)
	if viewer, err := requireUser(ctx); err == nil {
		d.persistUserLanguage(viewer, platform, lang)
	}
	out := make(langPackStringVector, 0, len(keys))
	for _, k := range keys {
		out = append(out, p.tlString(k))
	}
	return out, nil
}

func (d *Dispatcher) handleLangPackDifference(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
	release, err := d.langPackAdmit(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	req, ok := m.Obj().(*tg.LangpackGetDifferenceRequest)
	if !ok {
		return nil, authErr(400, "BAD_REQUEST")
	}
	if req.FromVersion < 0 {
		return nil, authErr(400, "LANG_PACK_INVALID")
	}
	st := langPackSnapshot()
	if st == nil {
		return nil, authErr(400, "LANG_PACK_INVALID")
	}
	platform := normalizePlatform(req.LangPack)
	lang := normalizeLangCode(req.LangCode)
	if platform == "" || lang == "" {
		if b, ok := boundLangPack(rpcSession(ctx)); ok {
			if platform == "" {
				platform = b.platform
			}
			if lang == "" {
				lang = b.lang
			}
		}
	}
	if platform == "" || lang == "" {
		if p, c, ok := sessionLanguage(ctx); ok {
			if platform == "" {
				platform = p
			}
			if lang == "" {
				lang = c
			}
		}
	}
	if (platform == "" || lang == "") && d.store != nil {
		if viewer, err := requireUser(ctx); err == nil {
			if p, c, err := d.store.UserLanguage(ctx, viewer); err == nil {
				if platform == "" && p != "" {
					platform = p
				}
				if lang == "" && c != "" {
					lang = c
				}
			}
		}
	}
	if platform == "" {
		platform = defaultLangPack
	}
	if lang == "" {
		lang = defaultLangCode
	}
	e, ok := st.lookupLang(platform, lang)
	if !ok {
		d.log.Debug("rpc: langpack difference not supported", "pack", platform, "lang", lang)
		return nil, authErr(400, "LANG_PACK_INVALID")
	}
	p, err := st.load(e)
	if err != nil {
		return nil, langPackLoadErr(err)
	}
	bindLangPack(rpcSession(ctx), platform, lang, p.Version)
	if viewer, err := requireUser(ctx); err == nil {
		d.persistUserLanguage(viewer, platform, lang)
	}
	if req.FromVersion == p.Version {
		return p.tlDifference(req.FromVersion, nil), nil
	}
	from := req.FromVersion
	if from > p.Version {
		from = 0
	}
	return buildLangPackFull(ctx, p, from)
}

func langPackLoadErr(err error) error {
	if errors.Is(err, os.ErrNotExist) {
		return authErr(400, "LANG_CODE_NOT_SUPPORTED")
	}
	return authErr(500, "INTERNAL")
}

func buildLangPackFull(ctx context.Context, p *langPackFile, from int) (*tg.LangPackDifference, error) {
	select {
	case langPackBuildSlots <- struct{}{}:
		defer func() { <-langPackBuildSlots }()
	case <-ctx.Done():
		return nil, authErr(500, "INTERNAL")
	}
	return p.tlDifference(from, p.sortedKeys()), nil
}
