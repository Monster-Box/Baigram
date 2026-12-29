package rpc

import (
	"container/list"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
)

// 附近场馆搜索（LocationPicker 的 "Or choose a venue" 列表）。
// TDesktop 拿到 help.getConfig 的 venue_search_username（foursquare）后，会用
// messages.getInlineBotResults 带上当前地图中心点请求场馆列表；这里用 OpenStreetMap
// Overpass API 作为数据源，返回 botInlineMessageMediaVenue 结果，客户端点击后按
// messages.sendMedia(inputMediaVenue) 把场馆发成 messageVenue。
//
// 外部依赖的资源边界（坐标/query 都是客户端可控的）：
//   - query 只用于内存过滤（不发给 Overpass），截断到 64 个字符；
//   - 缓存键只用 3 位小数坐标（约 110 米，远小于 1500 米搜索半径），不包含 query；
//   - 缓存是字节上限 + 条数上限的 LRU + TTL，singleflight 合并同 key 并发查询；
//   - 上游调用受全局滑动窗口限速与并发信号量保护，失败写短负缓存（30s）；
//   - 按用户限速在 RPC handler 里用 allowGeoRate 完成。
const (
	venueSearchRadiusMeters    = 1500
	venueSearchMaxResults      = 20
	venueSearchTimeout         = 8 * time.Second
	venueSearchMaxBody         = 2 << 20
	venueSearchCacheTTL        = 5 * time.Minute
	venueSearchNegativeTTL     = 30 * time.Second
	venueSearchCacheMaxEntries = 256
	venueSearchCacheMaxBytes   = 2 << 20
	venueSearchQueryMaxRunes   = 64
	venueSearchRateLimit       = 60
	venueSearchRateWindow      = time.Minute
	venueSearchConcurrency     = 4
	// venueSearchMaxWaiters 限制同时等待场馆搜索结果的 RPC 数：即使上游变慢，
	// 场馆搜索最多占用这么多 RPC worker（其余请求立即返回空结果，不阻塞）。
	venueSearchMaxWaiters = 32
)

// overpassAPIURL 是变量，测试里注入 httptest 地址。
var overpassAPIURL = "https://overpass-api.de/api/interpreter"

// venueSearchClient 使用独立的 http.Transport（连接/握手/响应头超时），
// 避免共享 DefaultTransport 默认配置在慢上游下无限堆积连接。
var venueSearchClient = &http.Client{
	Timeout: venueSearchTimeout,
	Transport: &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:          8,
		MaxIdleConnsPerHost:   2,
		IdleConnTimeout:       30 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: 6 * time.Second,
	},
}

var (
	errVenueSearchRateLimited = errors.New("venue search: upstream rate limited")
	errVenueSearchBusy        = errors.New("venue search: too many concurrent searches")
	// venueSearchSem 限制同时进行的 Overpass 请求数（拿不到直接返回空结果，不阻塞 worker）。
	venueSearchSem = make(chan struct{}, venueSearchConcurrency)
	// venueSearchWaitSem 限制同时在途的场馆搜索调用（含等待 singleflight 的请求）。
	venueSearchWaitSem = make(chan struct{}, venueSearchMaxWaiters)
)

type venueSearchResult struct {
	VenueID   string
	Title     string
	Address   string
	VenueType string
	Lat       float64
	Lng       float64
	Distance  float64
}

func (r venueSearchResult) byteSize() int {
	return len(r.VenueID) + len(r.Title) + len(r.Address) + len(r.VenueType) + 64
}

type venueSearchCacheEntry struct {
	key     string
	results []venueSearchResult
	expires time.Time
	bytes   int
}

// venueSearchStore 是带字节/条数上限的 LRU + TTL 缓存，外加 singleflight 和全局上游限速。
type venueSearchStore struct {
	group singleflight.Group

	mu         sync.Mutex
	ll         *list.List
	items      map[string]*list.Element
	bytes      int
	fetchTimes []time.Time
}

var venueSearchCache = newVenueSearchStore()

func newVenueSearchStore() *venueSearchStore {
	return &venueSearchStore{
		ll:    list.New(),
		items: make(map[string]*list.Element),
	}
}

func (s *venueSearchStore) lookupLocked(key string, now time.Time) ([]venueSearchResult, bool) {
	el, ok := s.items[key]
	if !ok {
		return nil, false
	}
	entry := el.Value.(*venueSearchCacheEntry)
	if now.After(entry.expires) {
		s.removeLocked(el)
		return nil, false
	}
	s.ll.MoveToFront(el)
	return entry.results, true
}

func (s *venueSearchStore) removeLocked(el *list.Element) {
	entry := el.Value.(*venueSearchCacheEntry)
	s.ll.Remove(el)
	delete(s.items, entry.key)
	s.bytes -= entry.bytes
}

func (s *venueSearchStore) store(key string, results []venueSearchResult, ttl time.Duration) {
	entry := &venueSearchCacheEntry{key: key, results: results, expires: time.Now().Add(ttl)}
	for _, r := range results {
		entry.bytes += r.byteSize()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if old, ok := s.items[key]; ok {
		s.removeLocked(old)
	}
	if entry.bytes > venueSearchCacheMaxBytes {
		return
	}
	el := s.ll.PushFront(entry)
	s.items[key] = el
	s.bytes += entry.bytes
	for (len(s.items) > venueSearchCacheMaxEntries || s.bytes > venueSearchCacheMaxBytes) && s.ll.Len() > 0 {
		s.removeLocked(s.ll.Back())
	}
}

// allowFetch 是全局上游调用滑动窗口限速。
func (s *venueSearchStore) allowFetch(now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	kept := s.fetchTimes[:0]
	for _, at := range s.fetchTimes {
		if now.Sub(at) <= venueSearchRateWindow {
			kept = append(kept, at)
		}
	}
	s.fetchTimes = kept
	if len(s.fetchTimes) >= venueSearchRateLimit {
		return false
	}
	s.fetchTimes = append(s.fetchTimes, now)
	return true
}

// getOrLoad 先查缓存，miss 时通过 singleflight 合并同 key 的上游查询。
// 等待方用 DoChan 监听自己的 ctx：客户端断开/超时后立即返回，不占着 RPC worker。
// 失败结果按 venueSearchNegativeTTL 短缓存，不当作正常结果缓存 5 分钟。
func (s *venueSearchStore) getOrLoad(ctx context.Context, key string, load func(context.Context) ([]venueSearchResult, error)) ([]venueSearchResult, error) {
	now := time.Now()
	s.mu.Lock()
	if results, ok := s.lookupLocked(key, now); ok {
		s.mu.Unlock()
		return results, nil
	}
	s.mu.Unlock()
	ch := s.group.DoChan(key, func() (any, error) {
		// double-check
		s.mu.Lock()
		if results, ok := s.lookupLocked(key, time.Now()); ok {
			s.mu.Unlock()
			return results, nil
		}
		s.mu.Unlock()
		// 共享拉取不绑定首个调用方 ctx（context.WithoutCancel，fetch 内再叠 8s 超时）：
		// 等待者各自通过 select ctx.Done() 立即返回，leader 断开不会连带让其他等待者失败。
		results, err := load(context.WithoutCancel(ctx))
		if err != nil {
			// 并发槽位繁忙只是瞬时过载，不写负缓存；真实上游失败/限速写短负缓存。
			if !errors.Is(err, errVenueSearchBusy) && !errors.Is(err, context.Canceled) {
				s.store(key, nil, venueSearchNegativeTTL)
			}
			return nil, err
		}
		s.store(key, results, venueSearchCacheTTL)
		return results, nil
	})
	select {
	case res := <-ch:
		if res.Err != nil {
			return nil, res.Err
		}
		return res.Val.([]venueSearchResult), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// normalizeVenueQuery 规范化并截断查询词（只用于内存过滤，长度有上限）。
func normalizeVenueQuery(query string) string {
	query = strings.ToLower(strings.TrimSpace(query))
	if query == "" {
		return ""
	}
	runes := []rune(query)
	if len(runes) > venueSearchQueryMaxRunes {
		query = string(runes[:venueSearchQueryMaxRunes])
	}
	return strings.TrimSpace(query)
}

// searchVenues 返回 (lat,lng) 附近最多 venueSearchMaxResults 个场馆，按距离升序；
// query 非空时按名称做不区分大小写的子串过滤。外部数据源失败时返回空列表。
func searchVenues(ctx context.Context, lat, lng float64, query string) []venueSearchResult {
	// 全局在途请求上限：场馆搜索最多占用 venueSearchMaxWaiters 个 RPC worker，超出立即降级为空结果。
	select {
	case venueSearchWaitSem <- struct{}{}:
		defer func() { <-venueSearchWaitSem }()
	default:
		return []venueSearchResult{}
	}
	query = normalizeVenueQuery(query)
	key := fmt.Sprintf("%.3f,%.3f", lat, lng)
	results, err := venueSearchCache.getOrLoad(ctx, key, func(loadCtx context.Context) ([]venueSearchResult, error) {
		if !venueSearchCache.allowFetch(time.Now()) {
			return nil, errVenueSearchRateLimited
		}
		select {
		case venueSearchSem <- struct{}{}:
			defer func() { <-venueSearchSem }()
		default:
			return nil, errVenueSearchBusy
		}
		return fetchOverpassVenues(loadCtx, lat, lng)
	})
	if err != nil || len(results) == 0 {
		return []venueSearchResult{}
	}
	if query == "" {
		out := make([]venueSearchResult, len(results))
		copy(out, results)
		return out
	}
	filtered := make([]venueSearchResult, 0, len(results))
	for _, r := range results {
		if strings.Contains(strings.ToLower(r.Title), query) {
			filtered = append(filtered, r)
		}
	}
	return filtered
}

type overpassElement struct {
	Type   string  `json:"type"`
	ID     int64   `json:"id"`
	Lat    float64 `json:"lat"`
	Lon    float64 `json:"lon"`
	Center *struct {
		Lat float64 `json:"lat"`
		Lon float64 `json:"lon"`
	} `json:"center"`
	Tags map[string]string `json:"tags"`
}

type overpassResponse struct {
	Elements []overpassElement `json:"elements"`
}

func fetchOverpassVenues(ctx context.Context, lat, lng float64) ([]venueSearchResult, error) {
	ql := fmt.Sprintf(`[out:json][timeout:5];
(
  node(around:%d,%.5f,%.5f)["name"]["amenity"];
  way(around:%d,%.5f,%.5f)["name"]["amenity"];
  node(around:%d,%.5f,%.5f)["name"]["shop"];
  way(around:%d,%.5f,%.5f)["name"]["shop"];
  node(around:%d,%.5f,%.5f)["name"]["tourism"];
  node(around:%d,%.5f,%.5f)["name"]["leisure"];
);
out center 80;`, venueSearchRadiusMeters, lat, lng, venueSearchRadiusMeters, lat, lng,
		venueSearchRadiusMeters, lat, lng, venueSearchRadiusMeters, lat, lng,
		venueSearchRadiusMeters, lat, lng, venueSearchRadiusMeters, lat, lng)

	timeoutCtx, cancel := context.WithTimeout(ctx, venueSearchTimeout)
	defer cancel()
	form := url.Values{"data": {ql}}
	req, err := http.NewRequestWithContext(timeoutCtx, http.MethodPost, overpassAPIURL, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "BaiGram venue-search")
	resp, err := venueSearchClient.Do(req)
	if err != nil {
		slog.Warn("venue search: overpass request failed", "err", err)
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		slog.Warn("venue search: overpass status", "status", resp.StatusCode)
		return nil, fmt.Errorf("venue search: overpass status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, venueSearchMaxBody+1))
	if err != nil || len(body) > venueSearchMaxBody {
		slog.Warn("venue search: overpass body invalid", "err", err, "bytes", len(body))
		return nil, fmt.Errorf("venue search: overpass body invalid")
	}
	var parsed overpassResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		slog.Warn("venue search: overpass decode", "err", err)
		return nil, err
	}

	out := make([]venueSearchResult, 0, len(parsed.Elements))
	seen := make(map[string]bool, len(parsed.Elements))
	for _, el := range parsed.Elements {
		name := cleanVenueText(el.Tags["name"], maxVenueTitleLength)
		if name == "" {
			continue
		}
		elLat, elLon := el.Lat, el.Lon
		if el.Type != "node" && el.Center != nil {
			elLat, elLon = el.Center.Lat, el.Center.Lon
		}
		if !validGeoCoord(elLat, 90) || !validGeoCoord(elLon, 180) {
			continue
		}
		id := fmt.Sprintf("osm-%s-%d", el.Type, el.ID)
		if seen[id] {
			continue
		}
		seen[id] = true
		out = append(out, venueSearchResult{
			VenueID:   cleanVenueText(id, maxVenueIDLength),
			Title:     name,
			Address:   cleanVenueText(venueAddressFromTags(el.Tags), maxVenueAddressLength),
			VenueType: cleanVenueText(venueCategoryIcon(el.Tags), maxVenueProviderLength),
			Lat:       elLat,
			Lng:       elLon,
			Distance:  haversineMeters(lat, lng, elLat, elLon),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Distance < out[j].Distance })
	if len(out) > venueSearchMaxResults {
		out = out[:venueSearchMaxResults]
	}
	return out, nil
}

// cleanVenueText 去掉控制字符并按 UTF-16 长度截断，保证存入 messages.sendMedia 时
// 不超过 createVenue 的字段长度与字符校验（上游 OSM 数据不可信）。
func cleanVenueText(s string, maxUTF16 int) string {
	s = strings.ToValidUTF8(s, "")
	s = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) {
			return ' '
		}
		if isBidiControl(r) {
			return -1
		}
		return r
	}, s)
	s = strings.TrimSpace(s)
	if utf16Len(s) <= maxUTF16 {
		return s
	}
	runes := []rune(s)
	for len(runes) > 0 && utf16Len(string(runes)) > maxUTF16 {
		runes = runes[:len(runes)-1]
	}
	return strings.TrimSpace(string(runes))
}

func venueAddressFromTags(tags map[string]string) string {
	if full := strings.TrimSpace(tags["addr:full"]); full != "" {
		return full
	}
	street := strings.TrimSpace(tags["addr:street"])
	house := strings.TrimSpace(tags["addr:housenumber"])
	parts := make([]string, 0, 3)
	if street != "" {
		if house != "" {
			parts = append(parts, house+" "+street)
		} else {
			parts = append(parts, street)
		}
	}
	for _, key := range []string{"addr:city", "addr:district", "addr:state"} {
		if v := strings.TrimSpace(tags[key]); v != "" {
			parts = append(parts, v)
			break
		}
	}
	return strings.Join(parts, ", ")
}

// venueCategoryIcon 把 OSM 标签映射成 TDesktop 用来拼 Foursquare 分类图标的类型
// （https://ss3.4sqi.net/img/categories_v2/{type}_64.png，只使用实测可用的分类）。
func venueCategoryIcon(tags map[string]string) string {
	if amenity := tags["amenity"]; amenity != "" {
		switch amenity {
		case "bar", "pub", "nightclub", "biergarten", "casino":
			return "nightlife/default"
		case "school", "university", "college", "kindergarten", "library":
			return "education/default"
		case "cafe", "restaurant", "fast_food", "food_court", "ice_cream", "bakery":
			return "food/default"
		}
	}
	if tags["shop"] != "" {
		return "shops/default"
	}
	if tags["tourism"] != "" {
		return "travel/default"
	}
	if tags["leisure"] != "" {
		return "parks_outdoors/default"
	}
	return "food/default"
}

func haversineMeters(lat1, lng1, lat2, lng2 float64) float64 {
	const earthRadius = 6371000.0
	rad := math.Pi / 180
	dLat := (lat2 - lat1) * rad
	dLng := (lng2 - lng1) * rad
	a := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(lat1*rad)*math.Cos(lat2*rad)*math.Sin(dLng/2)*math.Sin(dLng/2)
	return 2 * earthRadius * math.Asin(math.Min(1, math.Sqrt(a)))
}
