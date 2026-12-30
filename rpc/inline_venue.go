package rpc

import (
	"context"
	"fmt"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
)

// inline q har
func registerInlineVenueHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymMessagesGetInlineBotResults, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.MessagesGetInlineBotResultsRequest)
		if !ok {
			return nil, authErr(400, "BAD_REQUEST")
		}
		viewerID, err := requireUser(ctx)
		if err != nil {
			return nil, err
		}
		bot, ok := req.Bot.(*tg.InputUser)
		if !ok || bot == nil || bot.UserID != venueSearchBotID || bot.AccessHash != venueSearchBotAccessHash {
			return nil, authErr(400, "USER_BOT_INVALID")
		}
		// speed by user
		if err := d.allowGeoRate(ctx, d.store, "venue", viewerID, venueSearchRateMax); err != nil {
			return nil, err
		}
		results := []tg.BotInlineResultClass{}
		if point, ok := req.GetGeoPointAsNotEmpty(); ok && validGeoCoord(point.Lat, 90) && validGeoCoord(point.Long, 180) {
			for _, venue := range searchVenues(ctx, point.Lat, point.Long, req.Query) {
				results = append(results, venueInlineResult(venue))
			}
		}
		return &tg.MessagesBotResults{
			QueryID:   randomGroupedID(),
			Results:   results,
			CacheTime: 60,
			Users:     []tg.UserClass{},
		}, nil
	}); err != nil {
		d.log.Warn("rpc: register getInlineBotResults", "err", err)
	}
}

func venueInlineResult(v venueSearchResult) *tg.BotInlineResult {
	result := &tg.BotInlineResult{
		ID:   fmt.Sprintf("venue-%s", v.VenueID),
		Type: "venue",
		SendMessage: &tg.BotInlineMessageMediaVenue{
			Geo:       &tg.GeoPoint{Long: v.Lng, Lat: v.Lat},
			Title:     v.Title,
			Address:   v.Address,
			Provider:  "osm",
			VenueID:   v.VenueID,
			VenueType: v.VenueType,
		},
	}
	if v.Title != "" {
		result.SetTitle(v.Title)
	}
	if v.Address != "" {
		result.SetDescription(v.Address)
	}
	return result
}
