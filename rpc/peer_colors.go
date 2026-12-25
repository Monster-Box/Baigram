package rpc

import (
	"context"
	"crypto/sha1" //telegram hash gen sha-1
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"sync"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
)

type peerColorSetData struct {
	Colors        []int `json:"colors,omitempty"`
	PaletteColors []int `json:"palette_colors,omitempty"`
	BgColors      []int `json:"bg_colors,omitempty"`
	StoryColors   []int `json:"story_colors,omitempty"`
}

type peerColorOptionData struct {
	ColorID         int               `json:"color_id"`
	Hidden          bool              `json:"hidden,omitempty"`
	ChannelMinLevel int               `json:"channel_min_level,omitempty"`
	GroupMinLevel   int               `json:"group_min_level,omitempty"`
	Colors          *peerColorSetData `json:"colors,omitempty"`
	DarkColors      *peerColorSetData `json:"dark_colors,omitempty"`
}

type peerColorsFile struct {
	Source            string                `json:"source"`
	PeerColors        []peerColorOptionData `json:"peer_colors"`
	PeerProfileColors []peerColorOptionData `json:"peer_profile_colors"`
}

var peerColorsState struct {
	mu            sync.RWMutex
	loaded        bool
	colors        []tg.HelpPeerColorOption
	colorsHash    int
	profileColors []tg.HelpPeerColorOption
	profileHash   int
}

func tlObjectHash(obj bin.Object) (int, error) {
	var buf bin.Buffer
	if err := layerx.Put(&buf, defaultLayer, obj); err != nil {
		return 0, err
	}
	sum := sha1.Sum(buf.Buf)
	return int(int32(binary.LittleEndian.Uint32(sum[sha1.Size-4:]))), nil
}

func buildPeerColorOptions(rows []peerColorOptionData, profile bool) ([]tg.HelpPeerColorOption, error) {
	out := make([]tg.HelpPeerColorOption, 0, len(rows))
	for _, row := range rows {
		opt := tg.HelpPeerColorOption{ColorID: row.ColorID}
		if row.Hidden {
			opt.SetHidden(true)
		}
		if row.ChannelMinLevel > 0 {
			opt.SetChannelMinLevel(row.ChannelMinLevel)
		}
		if row.GroupMinLevel > 0 {
			opt.SetGroupMinLevel(row.GroupMinLevel)
		}
		if profile {
			if row.Colors != nil {
				opt.SetColors(&tg.HelpPeerColorProfileSet{
					PaletteColors: append([]int(nil), row.Colors.PaletteColors...),
					BgColors:      append([]int(nil), row.Colors.BgColors...),
					StoryColors:   append([]int(nil), row.Colors.StoryColors...),
				})
			}
			if row.DarkColors != nil {
				opt.SetDarkColors(&tg.HelpPeerColorProfileSet{
					PaletteColors: append([]int(nil), row.DarkColors.PaletteColors...),
					BgColors:      append([]int(nil), row.DarkColors.BgColors...),
					StoryColors:   append([]int(nil), row.DarkColors.StoryColors...),
				})
			}
		} else {
			if row.Colors != nil {
				opt.SetColors(&tg.HelpPeerColorSet{Colors: append([]int(nil), row.Colors.Colors...)})
			}
			if row.DarkColors != nil {
				opt.SetDarkColors(&tg.HelpPeerColorSet{Colors: append([]int(nil), row.DarkColors.Colors...)})
			}
		}
		out = append(out, opt)
	}
	return out, nil
}

// peer colors are load for a json file
// use tool
// need already login session to fetch!!!!!

func LoadPeerColors(path string) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read peer colors: %w", err)
	}
	var data peerColorsFile
	if err := json.Unmarshal(raw, &data); err != nil {
		return fmt.Errorf("decode peer colors: %w", err)
	}
	if len(data.PeerColors) == 0 {
		return fmt.Errorf("peer colors file has no entries")
	}
	colors, err := buildPeerColorOptions(data.PeerColors, false)
	if err != nil {
		return err
	}
	profileColors, err := buildPeerColorOptions(data.PeerProfileColors, true)
	if err != nil {
		return err
	}
	colorsHash, err := tlObjectHash(&tg.HelpPeerColors{Colors: colors})
	if err != nil {
		return fmt.Errorf("hash peer colors: %w", err)
	}
	profileHash, err := tlObjectHash(&tg.HelpPeerColors{Colors: profileColors})
	if err != nil {
		return fmt.Errorf("hash peer profile colors: %w", err)
	}

	peerColorsState.mu.Lock()
	peerColorsState.colors = colors
	peerColorsState.colorsHash = colorsHash
	peerColorsState.profileColors = profileColors
	peerColorsState.profileHash = profileHash
	peerColorsState.loaded = true
	peerColorsState.mu.Unlock()
	return nil
}

// registerPeerColorsHandlers wires help.getPeerColors and help.getPeerProfileColors.
func registerPeerColorsHandlers(d *Dispatcher) {
	if err := d.table.Add(layerx.SymHelpGetPeerColors, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, _ := m.Obj().(*tg.HelpGetPeerColorsRequest)
		peerColorsState.mu.RLock()
		loaded := peerColorsState.loaded
		hash := peerColorsState.colorsHash
		colors := peerColorsState.colors
		peerColorsState.mu.RUnlock()
		if !loaded || (req != nil && req.Hash == hash) {
			return &tg.HelpPeerColorsNotModified{}, nil
		}
		out := make([]tg.HelpPeerColorOption, len(colors))
		copy(out, colors)
		return &tg.HelpPeerColors{Hash: hash, Colors: out}, nil
	}); err != nil {
		d.log.Warn("rpc: register getPeerColors", "err", err)
	}
	if err := d.table.Add(layerx.SymHelpGetPeerProfileColors, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, _ := m.Obj().(*tg.HelpGetPeerProfileColorsRequest)
		peerColorsState.mu.RLock()
		loaded := peerColorsState.loaded
		hash := peerColorsState.profileHash
		colors := peerColorsState.profileColors
		peerColorsState.mu.RUnlock()
		if !loaded || (req != nil && req.Hash == hash) {
			return &tg.HelpPeerColorsNotModified{}, nil
		}
		out := make([]tg.HelpPeerColorOption, len(colors))
		copy(out, colors)
		return &tg.HelpPeerColors{Hash: hash, Colors: out}, nil
	}); err != nil {
		d.log.Warn("rpc: register getPeerProfileColors", "err", err)
	}
}
