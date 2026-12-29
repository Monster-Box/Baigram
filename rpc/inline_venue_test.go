package rpc

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gotd/td/tg"
)

func TestResolveVenueBotUsername(t *testing.T) {
	st := openTestStore(t)
	d := newMediaDispatcher(t, st)
	alice := newTestUser(t, st, "VenBot")

	out, err := callRPCAsErr(t, d, testSession(alice.ID), &tg.ContactsResolveUsernameRequest{
		Username: "foursquare",
	})
	if err != nil {
		t.Fatalf("resolveUsername: %v", err)
	}
	resolved, ok := out.(*tg.ContactsResolvedPeer)
	if !ok {
		t.Fatalf("response %T", out)
	}
	if len(resolved.Users) != 1 {
		t.Fatalf("users len %d", len(resolved.Users))
	}
	bot, ok := resolved.Users[0].(*tg.User)
	if !ok {
		t.Fatalf("user %T", resolved.Users[0])
	}
	if bot.ID != venueSearchBotID || bot.Username != venueSearchBotUsername {
		t.Fatalf("bot id=%d username=%q", bot.ID, bot.Username)
	}
	if !bot.Bot || !bot.BotInlineGeo {
		t.Fatalf("bot flags: bot=%v inlineGeo=%v", bot.Bot, bot.BotInlineGeo)
	}
	if hash, ok := bot.GetAccessHash(); !ok || hash != venueSearchBotAccessHash {
		t.Fatalf("bot access hash=%d ok=%v", hash, ok)
	}
}

func newVenueSearchServer(t *testing.T, elements []map[string]interface{}, calls *atomic.Int32) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != http.MethodPost {
			http.Error(w, "method", http.StatusMethodNotAllowed)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"elements": elements})
	}))
	t.Cleanup(srv.Close)
	prev := overpassAPIURL
	overpassAPIURL = srv.URL
	t.Cleanup(func() { overpassAPIURL = prev })
	return srv
}

func TestGetInlineBotResultsVenues(t *testing.T) {
	var calls atomic.Int32
	newVenueSearchServer(t, []map[string]interface{}{
		{
			"type": "node", "id": 101, "lat": 39.9050, "lon": 116.4074,
			"tags": map[string]string{"name": "Far Cafe", "amenity": "cafe", "addr:street": "Main St", "addr:housenumber": "2"},
		},
		{
			"type": "node", "id": 102, "lat": 39.9043, "lon": 116.4074,
			"tags": map[string]string{"name": "Near Coffee", "amenity": "cafe", "addr:street": "First Ave", "addr:housenumber": "1", "addr:city": "Beijing"},
		},
		{
			"type": "way", "id": 103,
			"center": map[string]float64{"lat": 39.9045, "lon": 116.4075},
			"tags":   map[string]string{"name": "Corner Shop", "shop": "convenience"},
		},
		{
			"type": "node", "id": 104, "lat": 39.9044, "lon": 116.4074,
			"tags": map[string]string{"amenity": "cafe"},
		},
	}, &calls)

	d := newMediaDispatcher(t, nil)
	sess := testSession(1001)
	bot := &tg.InputUser{UserID: venueSearchBotID, AccessHash: venueSearchBotAccessHash}
	req := func(query string, lat, long float64) *tg.MessagesGetInlineBotResultsRequest {
		return &tg.MessagesGetInlineBotResultsRequest{
			Bot:      bot,
			Peer:     &tg.InputPeerEmpty{},
			GeoPoint: &tg.InputGeoPoint{Lat: lat, Long: long},
			Query:    query,
		}
	}
	out, err := callRPCAsErr(t, d, sess, req("", 39.9042, 116.4074))
	if err != nil {
		t.Fatalf("getInlineBotResults: %v", err)
	}
	res, ok := out.(*tg.MessagesBotResults)
	if !ok {
		t.Fatalf("response %T", out)
	}
	if len(res.Results) != 3 {
		t.Fatalf("results len %d, want 3", len(res.Results))
	}
	// 按距离升序：Near Coffee(102) 最近、Corner Shop(103) 次之、Far Cafe(101) 最远；无 name 的 104 被过滤。
	order := []string{"osm-node-102", "osm-way-103", "osm-node-101"}
	for i, r := range res.Results {
		item, ok := r.(*tg.BotInlineResult)
		if !ok {
			t.Fatalf("result %d type %T", i, r)
		}
		if item.Type != "venue" {
			t.Fatalf("result %d type=%q", i, item.Type)
		}
		msg, ok := item.SendMessage.(*tg.BotInlineMessageMediaVenue)
		if !ok {
			t.Fatalf("result %d send message %T", i, item.SendMessage)
		}
		if msg.VenueID != order[i] {
			t.Fatalf("result %d venue id=%q, want %q", i, msg.VenueID, order[i])
		}
		if msg.Provider != "osm" {
			t.Fatalf("result %d provider=%q", i, msg.Provider)
		}
		if _, ok := msg.Geo.(*tg.GeoPoint); !ok {
			t.Fatalf("result %d geo %T", i, msg.Geo)
		}
	}
	nearest := res.Results[0].(*tg.BotInlineResult)
	if nearest.Title != "Near Coffee" || nearest.Description != "1 First Ave, Beijing" {
		t.Fatalf("nearest title=%q desc=%q", nearest.Title, nearest.Description)
	}
	if nearest.SendMessage.(*tg.BotInlineMessageMediaVenue).VenueType != "food/default" {
		t.Fatalf("nearest venue type %q", nearest.SendMessage.(*tg.BotInlineMessageMediaVenue).VenueType)
	}
	shop := res.Results[1].(*tg.BotInlineResult)
	if shop.SendMessage.(*tg.BotInlineMessageMediaVenue).VenueType != "shops/default" {
		t.Fatalf("shop venue type %q", shop.SendMessage.(*tg.BotInlineMessageMediaVenue).VenueType)
	}

	// 同一位置的相同查询走缓存，不再请求上游。
	again, err := callRPCAsErr(t, d, sess, req("", 39.9042, 116.4074))
	if err != nil {
		t.Fatalf("cached getInlineBotResults: %v", err)
	}
	if got := len(again.(*tg.MessagesBotResults).Results); got != 3 {
		t.Fatalf("cached results len %d", got)
	}
	if calls.Load() != 1 {
		t.Fatalf("upstream calls = %d, want 1", calls.Load())
	}
}

func TestGetInlineBotResultsQueryFilter(t *testing.T) {
	var calls atomic.Int32
	newVenueSearchServer(t, []map[string]interface{}{
		{"type": "node", "id": 201, "lat": 31.2304, "lon": 121.4737, "tags": map[string]string{"name": "Blue Bottle", "amenity": "cafe"}},
		{"type": "node", "id": 202, "lat": 31.2305, "lon": 121.4737, "tags": map[string]string{"name": "Green Tea House", "amenity": "cafe"}},
	}, &calls)

	d := newMediaDispatcher(t, nil)
	out, err := callRPCAsErr(t, d, testSession(1001), &tg.MessagesGetInlineBotResultsRequest{
		Bot:      &tg.InputUser{UserID: venueSearchBotID, AccessHash: venueSearchBotAccessHash},
		Peer:     &tg.InputPeerEmpty{},
		GeoPoint: &tg.InputGeoPoint{Lat: 31.2304, Long: 121.4737},
		Query:    "blue",
	})
	if err != nil {
		t.Fatalf("getInlineBotResults query: %v", err)
	}
	res := out.(*tg.MessagesBotResults)
	if len(res.Results) != 1 {
		t.Fatalf("filtered results len %d, want 1", len(res.Results))
	}
	msg := res.Results[0].(*tg.BotInlineResult).SendMessage.(*tg.BotInlineMessageMediaVenue)
	if msg.Title != "Blue Bottle" {
		t.Fatalf("filtered title %q", msg.Title)
	}
}

func TestGetInlineBotResultsValidation(t *testing.T) {
	d := newMediaDispatcher(t, nil)
	sess := testSession(1001)

	// 非场馆机器人。
	if _, err := callRPCAsErr(t, d, sess, &tg.MessagesGetInlineBotResultsRequest{
		Bot:      &tg.InputUser{UserID: 12345, AccessHash: 1},
		Peer:     &tg.InputPeerEmpty{},
		GeoPoint: &tg.InputGeoPoint{Lat: 1, Long: 2},
	}); err == nil {
		t.Fatal("non venue bot must fail")
	} else {
		requireRPCError(t, err, "USER_BOT_INVALID")
	}

	// 未带 geo point 时返回空结果而不是报错（客户端位置选择器始终带 geo）。
	out, err := callRPCAsErr(t, d, sess, &tg.MessagesGetInlineBotResultsRequest{
		Bot:  &tg.InputUser{UserID: venueSearchBotID, AccessHash: venueSearchBotAccessHash},
		Peer: &tg.InputPeerEmpty{},
	})
	if err != nil {
		t.Fatalf("no geo point: %v", err)
	}
	if got := len(out.(*tg.MessagesBotResults).Results); got != 0 {
		t.Fatalf("no geo results len %d, want 0", got)
	}

	// 未认证。
	if _, err := callRPCAsErr(t, d, testSession(0), &tg.MessagesGetInlineBotResultsRequest{
		Bot:      &tg.InputUser{UserID: venueSearchBotID, AccessHash: venueSearchBotAccessHash},
		Peer:     &tg.InputPeerEmpty{},
		GeoPoint: &tg.InputGeoPoint{Lat: 1, Long: 2},
	}); err == nil {
		t.Fatal("unauthenticated call must fail")
	} else {
		requireRPCError(t, err, "AUTH_KEY_UNREGISTERED")
	}
}

func TestVenueSearchSurvivesSparseUpstream(t *testing.T) {
	// 确保时间相关缓存不干扰其它用例：这里只验证空 elements 返回空列表。
	var calls atomic.Int32
	newVenueSearchServer(t, nil, &calls)
	results := searchVenues(t.Context(), 10.5, 20.5, "none")
	if len(results) != 0 {
		t.Fatalf("results len %d, want 0", len(results))
	}
}

func TestGetInlineBotResultsConcurrentSingleflight(t *testing.T) {
	var calls atomic.Int32
	newVenueSearchServer(t, []map[string]interface{}{
		{"type": "node", "id": 301, "lat": 48.8566, "lon": 2.3522, "tags": map[string]string{"name": "Paris Cafe", "amenity": "cafe"}},
	}, &calls)
	d := newMediaDispatcher(t, nil)
	bot := &tg.InputUser{UserID: venueSearchBotID, AccessHash: venueSearchBotAccessHash}
	done := make(chan error, 4)
	for i := 0; i < 4; i++ {
		go func() {
			_, err := callRPCAsErr(t, d, testSession(1001), &tg.MessagesGetInlineBotResultsRequest{
				Bot:      bot,
				Peer:     &tg.InputPeerEmpty{},
				GeoPoint: &tg.InputGeoPoint{Lat: 48.8566, Long: 2.3522},
			})
			done <- err
		}()
	}
	for i := 0; i < 4; i++ {
		if err := <-done; err != nil {
			t.Fatalf("concurrent getInlineBotResults: %v", err)
		}
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("upstream calls = %d, want 1 (singleflight must merge same location)", got)
	}
}

func TestGetInlineBotResultsUserRateLimit(t *testing.T) {
	var calls atomic.Int32
	newVenueSearchServer(t, nil, &calls)
	d := newMediaDispatcher(t, nil)
	sess := testSession(1001)
	bot := &tg.InputUser{UserID: venueSearchBotID, AccessHash: venueSearchBotAccessHash}
	req := &tg.MessagesGetInlineBotResultsRequest{
		Bot:      bot,
		Peer:     &tg.InputPeerEmpty{},
		GeoPoint: &tg.InputGeoPoint{Lat: 35.6762, Long: 139.6503},
		Query:    strings.Repeat("x", venueSearchQueryMaxRunes+50),
	}
	for i := 0; i < venueSearchRateMax; i++ {
		if _, err := callRPCAsErr(t, d, sess, req); err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
	}
	if _, err := callRPCAsErr(t, d, sess, req); err == nil {
		t.Fatal("request over per-user venue rate must fail")
	} else if !strings.Contains(err.Error(), "FLOOD_WAIT") {
		t.Fatalf("error=%v, want FLOOD_WAIT", err)
	}
}
