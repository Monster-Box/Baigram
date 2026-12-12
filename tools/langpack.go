//go:build ignore

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

const (
	appID   = 17349
	appHash = "344583e45741c457fe1862106095a5eb"
)

var platformOrder = []string{"ios", "android", "macos", "tdesktop", "weba", "webk"}

type plural struct {
	Zero  string `json:"zero,omitempty"`
	One   string `json:"one,omitempty"`
	Two   string `json:"two,omitempty"`
	Few   string `json:"few,omitempty"`
	Many  string `json:"many,omitempty"`
	Other string `json:"other"`
}

type packFile struct {
	Platform        string         `json:"platform"`
	LangCode        string         `json:"lang_code"`
	Name            string         `json:"name"`
	NativeName      string         `json:"native_name"`
	Official        bool           `json:"official"`
	RTL             bool           `json:"rtl,omitempty"`
	BaseLangCode    string         `json:"base_lang_code,omitempty"`
	PluralCode      string         `json:"plural_code,omitempty"`
	StringsCount    int            `json:"strings_count"`
	TranslatedCount int            `json:"translated_count"`
	Version         int            `json:"version"`
	FromVersion     int            `json:"from_version"`
	FetchedAt       time.Time      `json:"fetched_at"`
	Strings         map[string]any `json:"strings"`
}

type entry struct {
	Platform   string    `json:"platform"`
	Lang       string    `json:"lang"`
	Name       string    `json:"name"`
	NativeName string    `json:"native_name"`
	Official   bool      `json:"official"`
	RTL        bool      `json:"rtl,omitempty"`
	BaseLang   string    `json:"base_lang_code,omitempty"`
	Plural     string    `json:"plural_code,omitempty"`
	Version    int       `json:"version"`
	Strings    int       `json:"strings"`
	Translated int       `json:"translated_count"`
	File       string    `json:"file,omitempty"`
	Bytes      int       `json:"bytes,omitempty"`
	SHA256     string    `json:"sha256,omitempty"`
	Status     string    `json:"status"`
	FetchedAt  time.Time `json:"fetched_at"`
	Error      string    `json:"error,omitempty"`
}

type manifest struct {
	GeneratedAt time.Time `json:"generated_at"`
	Source      string    `json:"source"`
	Platforms   []string  `json:"platforms"`
	Entries     []entry   `json:"entries"`
}

type job struct {
	platform string
	lang     tg.LangPackLanguage
}

func main() {
	out := flag.String("out", "data/langs", "output directory")
	platformsFlag := flag.String("platforms", strings.Join(platformOrder, ","), "comma separated platforms")
	langsFlag := flag.String("langs", "", "comma separated language codes (default: every language the server offers)")
	workers := flag.Int("workers", 4, "parallel downloads")
	rate := flag.Float64("rate", 4, "max requests per second")
	retries := flag.Int("retries", 3, "retries on FLOOD_WAIT")
	timeout := flag.Duration("timeout", 10*time.Minute, "overall timeout")
	flag.Parse()

	platforms, err := parsePlatforms(*platformsFlag)
	if err != nil {
		log.Fatalf("platforms: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	client := telegram.NewClient(appID, appHash, telegram.Options{})
	err = client.Run(ctx, func(ctx context.Context) error {
		return run(ctx, tg.NewClient(client), *out, platforms, splitList(*langsFlag), *workers, *rate, *retries)
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Fatalf("client: %v", err)
	}
}

func run(ctx context.Context, api *tg.Client, out string, platforms, want []string, workers int, rps float64, retries int) error {
	lim := newLimiter(rps, workers)

	lists := make(map[string][]tg.LangPackLanguage, len(platforms))
	total := 0
	for _, p := range platforms {
		langs, err := withFlood(ctx, retries, func() ([]tg.LangPackLanguage, error) {
			if err := lim.wait(ctx); err != nil {
				return nil, err
			}
			return api.LangpackGetLanguages(ctx, p)
		})
		if err != nil {
			fmt.Printf("%-9s getLanguages ERR %s\n", p, describe(err))
			continue
		}
		if len(want) > 0 {
			langs = filterLangs(langs, want)
		}
		lists[p] = langs
		total += len(langs)
		fmt.Printf("%-9s %d languages\n", p, len(langs))
	}
	if total == 0 {
		return errors.New("no language packs to fetch")
	}
	fmt.Printf("jobs=%d out=%s\n\n", total, out)

	var jobs []job
	for _, p := range platforms {
		for _, l := range lists[p] {
			jobs = append(jobs, job{platform: p, lang: l})
		}
	}

	var (
		mu      sync.Mutex
		results []entry
		wg      sync.WaitGroup
		sem     = make(chan struct{}, workers)
		done    int
	)

launch:
	for _, j := range jobs {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			break launch
		}
		wg.Add(1)
		go func(j job) {
			defer wg.Done()
			defer func() { <-sem }()
			e := fetchPack(ctx, api, lim, out, j, retries)
			mu.Lock()
			results = append(results, e)
			done++
			printEntry(e, done, len(jobs))
			mu.Unlock()
		}(j)
	}
	wg.Wait()

	covered := make(map[string]bool, len(jobs))
	for _, l := range lists {
		for _, one := range l {
			covered[one.LangCode] = true
		}
	}
	full := len(want) == 0 && ctx.Err() == nil && len(results) == len(jobs)
	if err := saveManifest(out, platforms, covered, full, results); err != nil {
		fmt.Fprintf(os.Stderr, "manifest: %v\n", err)
	}
	summarize(results)

	if ctx.Err() != nil {
		fmt.Fprintln(os.Stderr, "interrupted, partial results saved")
		os.Exit(130)
	}
	for _, e := range results {
		if e.Status == "error" {
			os.Exit(1)
		}
	}
	return nil
}

func fetchPack(ctx context.Context, api *tg.Client, lim *limiter, out string, j job, retries int) entry {
	e := entry{
		Platform:   j.platform,
		Lang:       j.lang.LangCode,
		Name:       j.lang.Name,
		NativeName: j.lang.NativeName,
		Official:   j.lang.Official,
		RTL:        j.lang.Rtl,
		BaseLang:   baseLang(j.lang),
		Plural:     j.lang.PluralCode,
		Translated: j.lang.TranslatedCount,
		FetchedAt:  time.Now().UTC(),
	}
	if !safeName(j.platform) || !safeName(j.lang.LangCode) {
		e.Status = "error"
		e.Error = "unsafe platform or language name"
		return e
	}
	pack, err := withFlood(ctx, retries, func() (*tg.LangPackDifference, error) {
		if err := lim.wait(ctx); err != nil {
			return nil, err
		}
		return api.LangpackGetLangPack(ctx, &tg.LangpackGetLangPackRequest{
			LangPack: j.platform,
			LangCode: j.lang.LangCode,
		})
	})
	if err != nil {
		if ctx.Err() != nil {
			e.Status = "canceled"
			return e
		}
		e.Status = "error"
		e.Error = describe(err)
		return e
	}

	pf := buildPack(j, pack)
	if len(pf.Strings) == 0 {
		e.Status = "empty"
		return e
	}
	data, err := json.Marshal(pf)
	if err != nil {
		e.Status = "error"
		e.Error = err.Error()
		return e
	}
	sum := sha256.Sum256(data)
	e.Status = "ok"
	e.Version = pf.Version
	e.Strings = len(pf.Strings)
	e.Bytes = len(data)
	e.SHA256 = hex.EncodeToString(sum[:])
	e.File = path.Join(j.platform, j.lang.LangCode+".json")
	target := filepath.Join(out, filepath.FromSlash(e.File))
	if existing, err := os.ReadFile(target); err == nil && sha256.Sum256(existing) == sum {
		return e
	}
	if err := writeAtomic(target, data); err != nil {
		e.Status = "error"
		e.Error = err.Error()
	}
	return e
}

func buildPack(j job, d *tg.LangPackDifference) *packFile {
	p := &packFile{
		Platform:        j.platform,
		LangCode:        j.lang.LangCode,
		Name:            j.lang.Name,
		NativeName:      j.lang.NativeName,
		Official:        j.lang.Official,
		RTL:             j.lang.Rtl,
		BaseLangCode:    baseLang(j.lang),
		PluralCode:      j.lang.PluralCode,
		StringsCount:    j.lang.StringsCount,
		TranslatedCount: j.lang.TranslatedCount,
		Version:         d.Version,
		FromVersion:     d.FromVersion,
		FetchedAt:       time.Now().UTC(),
		Strings:         make(map[string]any, len(d.Strings)),
	}
	for _, s := range d.Strings {
		switch v := s.(type) {
		case *tg.LangPackString:
			p.Strings[v.Key] = v.Value
		case *tg.LangPackStringPluralized:
			p.Strings[v.Key] = plural{
				Zero:  v.ZeroValue,
				One:   v.OneValue,
				Two:   v.TwoValue,
				Few:   v.FewValue,
				Many:  v.ManyValue,
				Other: v.OtherValue,
			}
		case *tg.LangPackStringDeleted:
			p.Strings[v.Key] = nil
		}
	}
	return p
}

func withFlood[T any](ctx context.Context, retries int, fn func() (T, error)) (T, error) {
	var zero T
	for i := 0; ; i++ {
		v, err := fn()
		if err == nil {
			return v, nil
		}
		var e *tgerr.Error
		if errors.As(err, &e) && e.Type == "FLOOD_WAIT" && i < retries {
			d := time.Duration(e.Argument+1) * time.Second
			fmt.Printf("flood wait %ds\n", e.Argument)
			t := time.NewTimer(d)
			select {
			case <-ctx.Done():
				t.Stop()
				return zero, ctx.Err()
			case <-t.C:
			}
			continue
		}
		return zero, err
	}
}

func safeName(s string) bool {
	if s == "" || s == "." || s == ".." || len(s) > 32 {
		return false
	}
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			continue
		}
		return false
	}
	return true
}

func baseLang(l tg.LangPackLanguage) string {
	v, _ := l.GetBaseLangCode()
	return v
}

func filterLangs(langs []tg.LangPackLanguage, want []string) []tg.LangPackLanguage {
	keep := make(map[string]bool, len(want))
	for _, w := range want {
		keep[w] = true
	}
	out := make([]tg.LangPackLanguage, 0, len(langs))
	for _, l := range langs {
		if keep[l.LangCode] {
			out = append(out, l)
		}
	}
	return out
}

func parsePlatforms(s string) ([]string, error) {
	got := splitList(s)
	if len(got) == 0 {
		return nil, errors.New("no platforms given")
	}
	known := make(map[string]bool, len(platformOrder))
	for _, p := range platformOrder {
		known[p] = true
	}
	for _, p := range got {
		if !known[p] {
			return nil, fmt.Errorf("unknown platform %q, want %s", p, strings.Join(platformOrder, " "))
		}
	}
	return got, nil
}

func splitList(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	seen := make(map[string]bool, len(parts))
	for _, p := range parts {
		p = strings.ToLower(strings.TrimSpace(p))
		if p == "" || seen[p] {
			continue
		}
		seen[p] = true
		out = append(out, p)
	}
	return out
}

type limiter struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

func newLimiter(rps float64, burst int) *limiter {
	if rps <= 0 {
		return nil
	}
	if burst < 1 {
		burst = 1
	}
	return &limiter{rate: rps, burst: float64(burst), tokens: float64(burst), last: time.Now()}
}

func (l *limiter) wait(ctx context.Context) error {
	if l == nil {
		return nil
	}
	for {
		l.mu.Lock()
		now := time.Now()
		l.tokens += now.Sub(l.last).Seconds() * l.rate
		if l.tokens > l.burst {
			l.tokens = l.burst
		}
		l.last = now
		if l.tokens >= 1 {
			l.tokens--
			l.mu.Unlock()
			return nil
		}
		need := time.Duration((1 - l.tokens) / l.rate * float64(time.Second))
		l.mu.Unlock()
		if need < time.Millisecond {
			need = time.Millisecond
		}
		t := time.NewTimer(need)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}

func writeAtomic(target string, data []byte) error {
	dir := filepath.Dir(target)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".langpack-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer func() {
		if tmp != "" {
			os.Remove(tmp)
		}
	}()
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, target); err != nil {
		return err
	}
	tmp = ""
	return nil
}

func saveManifest(out string, platforms []string, covered map[string]bool, full bool, results []entry) error {
	target := filepath.Join(out, "manifest.json")
	m := &manifest{}
	if b, err := os.ReadFile(target); err == nil {
		if err := json.Unmarshal(b, m); err != nil {
			return fmt.Errorf("parse existing manifest: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	runPlatforms := make(map[string]bool, len(platforms))
	for _, p := range platforms {
		runPlatforms[p] = true
	}
	kept := m.Entries[:0]
	for _, e := range m.Entries {
		if !runPlatforms[e.Platform] {
			kept = append(kept, e)
			continue
		}
		if e.File != "" {
			if _, err := os.Stat(filepath.Join(out, filepath.FromSlash(e.File))); errors.Is(err, os.ErrNotExist) {
				continue
			}
		}
		if full && !covered[e.Lang] {
			continue
		}
		kept = append(kept, e)
	}
	m.Entries = kept
	index := make(map[string]int, len(m.Entries))
	for i, e := range m.Entries {
		index[e.Platform+"\x00"+e.Lang] = i
	}
	for _, e := range results {
		if e.Status == "canceled" {
			continue
		}
		key := e.Platform + "\x00" + e.Lang
		if i, ok := index[key]; ok {
			m.Entries[i] = e
		} else {
			index[key] = len(m.Entries)
			m.Entries = append(m.Entries, e)
		}
	}
	rank := make(map[string]int, len(platformOrder))
	for i, p := range platformOrder {
		rank[p] = i
	}
	sort.Slice(m.Entries, func(i, j int) bool {
		a, b := m.Entries[i], m.Entries[j]
		if a.Platform != b.Platform {
			return rank[a.Platform] < rank[b.Platform]
		}
		return a.Lang < b.Lang
	})
	m.GeneratedAt = time.Now().UTC()
	m.Source = "mtproto langpack.getLangPack"
	m.Platforms = platforms
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	return writeAtomic(target, append(data, '\n'))
}

func printEntry(e entry, done, total int) {
	if e.Status == "ok" {
		fmt.Printf("[%3d/%3d] ok      %-9s %-9s %6d strings v=%d %9d bytes\n", done, total, e.Platform, e.Lang, e.Strings, e.Version, e.Bytes)
		return
	}
	msg := e.Status
	if e.Error != "" {
		msg += ": " + e.Error
	}
	fmt.Printf("[%3d/%3d] %-7s %-9s %-9s %s\n", done, total, e.Status, e.Platform, e.Lang, msg)
}

func summarize(results []entry) {
	type agg struct {
		ok, empty, canceled, failed, bytes, strings int
	}
	byPlatform := make(map[string]*agg)
	for _, e := range results {
		a := byPlatform[e.Platform]
		if a == nil {
			a = &agg{}
			byPlatform[e.Platform] = a
		}
		switch e.Status {
		case "ok":
			a.ok++
			a.bytes += e.Bytes
			a.strings += e.Strings
		case "empty":
			a.empty++
		case "canceled":
			a.canceled++
		default:
			a.failed++
		}
	}
	names := make([]string, 0, len(byPlatform))
	for n := range byPlatform {
		names = append(names, n)
	}
	sort.Slice(names, func(i, j int) bool {
		ri, rj := 0, 0
		for k, p := range platformOrder {
			if p == names[i] {
				ri = k
			}
			if p == names[j] {
				rj = k
			}
		}
		return ri < rj
	})

	fmt.Println()
	fmt.Printf("%-9s %6s %6s %8s %6s %12s %10s\n", "platform", "ok", "empty", "canceled", "failed", "bytes", "strings")
	var total agg
	for _, n := range names {
		a := byPlatform[n]
		fmt.Printf("%-9s %6d %6d %8d %6d %12d %10d\n", n, a.ok, a.empty, a.canceled, a.failed, a.bytes, a.strings)
		total.ok += a.ok
		total.empty += a.empty
		total.canceled += a.canceled
		total.failed += a.failed
		total.bytes += a.bytes
		total.strings += a.strings
	}
	fmt.Printf("%-9s %6d %6d %8d %6d %12d %10d\n", "total", total.ok, total.empty, total.canceled, total.failed, total.bytes, total.strings)
	for _, e := range results {
		if e.Status == "error" {
			fmt.Printf("failed %s/%s: %s\n", e.Platform, e.Lang, e.Error)
		}
	}
}

func describe(err error) string {
	var e *tgerr.Error
	if errors.As(err, &e) {
		return fmt.Sprintf("%d %s", e.Code, e.Message)
	}
	return err.Error()
}
