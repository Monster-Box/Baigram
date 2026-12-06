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


//SetMapboxToken fills tdesktop_config_map placeholders with public token.
func SetMapboxToken(token string) {
	if token == "" {
		return
	}
	if m, ok := anonAppConfigData["tdesktop_config_map"].(map[string]interface{}); ok {
		for _, k := range []string{"bgeo", "bmaps", "geo", "maps"} {
			m[k] = token
		}
	}
}

func InitAnonAppConfig() {
	value := nativeToJSONValue(anonAppConfigData)
	hash := computeConfigHash(anonAppConfigData)
	appConfigMu.Lock()
	anonConfigJSONValue = value
	anonConfigHash = hash
	anonConfigReady = true
	appConfigMu.Unlock()
}

//registerAppConfigHandler wires help.getAppConfig for unauthenticated clients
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
