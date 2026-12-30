package rpc

import (
	"context"
	"encoding/json"
	"hash/fnv"
	"sort"
	"sync"

	"github.com/gotd/td/layerx"
	"github.com/gotd/td/tg"
)

var (
	appConfigMu         sync.RWMutex
	anonConfigJSONValue tg.JSONValueClass
	anonConfigHash      int
	anonConfigReady     bool
)

func nativeToJSONValue(v interface{}) tg.JSONValueClass {
	switch x := v.(type) {
	case nil:
		return &tg.JSONNull{}
	case bool:
		return &tg.JSONBool{Value: x}
	case float64:
		return &tg.JSONNumber{Value: x}
	case int:
		return &tg.JSONNumber{Value: float64(x)}
	case int64:
		return &tg.JSONNumber{Value: float64(x)}
	case string:
		return &tg.JSONString{Value: x}
	case []interface{}:
		items := make([]tg.JSONValueClass, 0, len(x))
		for _, item := range x {
			items = append(items, nativeToJSONValue(item))
		}
		return &tg.JSONArray{Value: items}
	case map[string]interface{}:
		//sort keys for stable encoding
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		items := make([]tg.JSONObjectValue, 0, len(keys))
		for _, k := range keys {
			items = append(items, tg.JSONObjectValue{Key: k, Value: nativeToJSONValue(x[k])})
		}
		return &tg.JSONObject{Value: items}
	default:
		return &tg.JSONNull{}
	}
}

func computeConfigHash(v interface{}) int {
	b, err := json.Marshal(v)
	if err != nil {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write(b)
	return int(int32(h.Sum32()))
}

// appconfig need map data
var defaultMapboxTokens = map[string]string{
	"maps":  "",
	"geo":   "",
	"bmaps": "",
	"bgeo":  "",
}

// appconfig need map data
func fillMapboxTokens(token string) {
	m, ok := anonAppConfigData["tdesktop_config_map"].(map[string]interface{})
	if !ok {
		return
	}
	for k, fallback := range defaultMapboxTokens {
		if token != "" {
			m[k] = token
			continue
		}
		if current, _ := m[k].(string); current == "" {
			m[k] = fallback
		}
	}
}

// SetMapboxTokens sets per-key map tokens (from env); empty values keep the current token.
func SetMapboxTokens(tokens map[string]string) {
	appConfigMu.Lock()
	defer appConfigMu.Unlock()
	for k, v := range tokens {
		if _, known := defaultMapboxTokens[k]; known && v != "" {
			defaultMapboxTokens[k] = v
		}
	}
	fillMapboxTokens("")
	if anonConfigReady {
		anonConfigJSONValue = nativeToJSONValue(anonAppConfigData)
		anonConfigHash = computeConfigHash(anonAppConfigData)
	}
}

// back map token
func SetMapboxToken(token string) {
	appConfigMu.Lock()
	defer appConfigMu.Unlock()
	fillMapboxTokens(token)
	if anonConfigReady {
		anonConfigJSONValue = nativeToJSONValue(anonAppConfigData)
		anonConfigHash = computeConfigHash(anonAppConfigData)
	}
}

func InitAnonAppConfig() {
	appConfigMu.Lock()
	defer appConfigMu.Unlock()
	fillMapboxTokens("")
	anonConfigJSONValue = nativeToJSONValue(anonAppConfigData)
	anonConfigHash = computeConfigHash(anonAppConfigData)
	anonConfigReady = true
}

// registerAppConfigHandler wires help.getAppConfig for unauthenticated clients
func registerAppConfigHandler(d *Dispatcher) {
	if err := d.table.Add(layerx.SymHelpGetAppConfig, func(ctx context.Context, m *layerx.Mark) (layerx.Out, error) {
		req, ok := m.Obj().(*tg.HelpGetAppConfigRequest)
		if !ok {
			return &tg.HelpAppConfigNotModified{}, nil
		}

		appConfigMu.RLock()
		value, hash, ready := anonConfigJSONValue, anonConfigHash, anonConfigReady
		appConfigMu.RUnlock()
		if !ready || value == nil {
			return &tg.HelpAppConfigNotModified{}, nil
		}
		//client already has this version
		if req.Hash == hash {
			return &tg.HelpAppConfigNotModified{}, nil
		}
		return &tg.HelpAppConfig{Hash: hash, Config: value}, nil
	}); err != nil {
		d.log.Warn("rpc: register getAppConfig", "err", err)
	}
}
