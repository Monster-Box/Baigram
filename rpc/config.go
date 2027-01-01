package rpc

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
)

const serverDC = 2

// 兜底config
var (
	configMu           sync.RWMutex
	configDCIP         = "127.0.0.1"
	configDCPort       = 9442
	configTestMode     = false
	configMePrefix     = "https://mepage.tv11.us/"
	configInvitePrefix = "https://mepage.tv11.us/+"
	configLinkBase     = "https://mepage.tv11.us"
	configCountryCode  = "US"
)

func SetConfigOverride(ip string, port int, testMode bool) {
	configMu.Lock()
	if ip != "" {
		configDCIP = ip
	}
	if port > 0 {
		configDCPort = port
	}
	configTestMode = testMode
	configMu.Unlock()
}

// set the me_url_prefix served to clients
func SetMePrefix(prefix string) {
	configMu.Lock()
	if prefix != "" {
		configMePrefix = prefix
	}
	configMu.Unlock()
}

// SetInvitePrefix sets the base URL prefix for private chat invite links.
// The configured value can end with "+" or "/"; a trailing "/+" is added so
// generated links look like https://example.com/+<hash>.
func SetInvitePrefix(prefix string) {
	prefix = strings.TrimRight(strings.TrimSpace(prefix), "/+")
	if prefix == "" {
		return
	}
	configMu.Lock()
	configInvitePrefix = prefix + "/+"
	configMu.Unlock()
}

// SetLinkBase sets the public link base (LINK) used in service message links
// such as confirmphone.
func SetLinkBase(prefix string) {
	prefix = strings.TrimRight(strings.TrimSpace(prefix), "/+")
	if prefix == "" {
		return
	}
	configMu.Lock()
	configLinkBase = prefix
	configMu.Unlock()
}

func linkBase() string {
	configMu.RLock()
	defer configMu.RUnlock()
	return configLinkBase
}

func invitePrefix() string {
	configMu.RLock()
	defer configMu.RUnlock()
	return configInvitePrefix
}

func inviteLink(key string) string {
	return invitePrefix() + key
}

// 离你最近的dc 应该没有人要多节点吧 :>
func SetDefaultCountryCode(raw string) bool {
	code := strings.ToUpper(strings.TrimSpace(raw))
	if len(code) != 2 {
		return false
	}
	for i := 0; i < len(code); i++ {
		if code[i] < 'A' || code[i] > 'Z' {
			return false
		}
	}
	configMu.Lock()
	configCountryCode = code
	configMu.Unlock()
	return true
}

func defaultCountryCode() string {
	configMu.RLock()
	defer configMu.RUnlock()
	return configCountryCode
}

func testModeEnabled() bool { //test mode deal
	configMu.RLock()
	defer configMu.RUnlock()
	return configTestMode
}

// tg.Config from scratch
func buildConfig() *tg.Config {
	configMu.RLock()
	ip, port, mePrefix := configDCIP, configDCPort, configMePrefix
	configMu.RUnlock()

	now := time.Now()
	c := &tg.Config{
		Date:      int(now.Unix()),
		Expires:   int(now.Add(time.Hour).Unix()),
		TestMode:  false,
		ThisDC:    serverDC,
		DCOptions: []tg.DCOption{{ID: serverDC, IPAddress: ip, Port: port, Static: true}},
		//DCTxtDomainName left empty
		ChatSizeMax:             200,
		MegagroupSizeMax:        200000,
		ForwardedCountMax:       100,
		OnlineUpdatePeriodMs:    210000,
		OfflineBlurTimeoutMs:    5000,
		OfflineIdleTimeoutMs:    30000,
		OnlineCloudTimeoutMs:    300000,
		NotifyCloudDelayMs:      30000,
		NotifyDefaultDelayMs:    1500,
		PushChatPeriodMs:        60000,
		PushChatLimit:           2,
		EditTimeLimit:           172800,
		RevokeTimeLimit:         2147483647,
		RevokePmTimeLimit:       2147483647,
		RatingEDecay:            2419200,
		StickersRecentLimit:     200,
		ChannelsReadMediaPeriod: 604800,
		CallReceiveTimeoutMs:    20000,
		CallRingTimeoutMs:       90000,
		CallConnectTimeoutMs:    30000,
		CallPacketTimeoutMs:     10000,
		MeURLPrefix:             mePrefix,
		CaptionLengthMax:        1024,
		MessageLengthMax:        4096,
		WebfileDCID:             serverDC,
	}
	//conditional fields needset Flags bits
	c.SetDefaultP2PContacts(true)
	c.SetRevokePmInbox(true)
	c.SetGifSearchUsername("gif")
	c.SetVenueSearchUsername("foursquare")
	c.SetImgSearchUsername("bing")
	c.SetReactionsDefault(&tg.ReactionEmoji{Emoticon: "👍"})
	return c
}

// wires help.getConfig
func registerConfigHandler(d *Dispatcher) {
	if err := d.table.Add(layerx.SymHelpGetConfig, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		c := buildConfig()
		if v, ok := d.langPackVersionFor(ctx); ok {
			c.SetLangPackVersion(v)
		}
		return c, nil
	}); err != nil {
		d.log.Warn("rpc: register getConfig", "err", err)
	}
}

func (d *Dispatcher) langPackVersionFor(ctx context.Context) (int, bool) {
	st := langPackSnapshot()
	if st == nil {
		return 0, false
	}
	platform := resolveLangPack(ctx, "")
	lang := resolveLangCode(ctx, "")
	if platform == "" {
		return 0, false
	}
	e, ok := st.entry(platform, lang)
	if !ok {
		return 0, false
	}
	if p, err := st.load(e); err == nil && p.Version > 0 {
		return p.Version, true
	}
	if e.Version > 0 {
		return e.Version, true
	}
	return 0, false
}
