package rpc

import (
	"testing"

	"github.com/gotd/td/tg"
)

func jsonObjectField(t *testing.T, value tg.JSONValueClass, key string) tg.JSONValueClass {
	t.Helper()
	obj, ok := value.(*tg.JSONObject)
	if !ok {
		t.Fatalf("config is %T, want *tg.JSONObject", value)
	}
	for _, item := range obj.Value {
		if item.Key == key {
			return item.Value
		}
	}
	t.Fatalf("appConfig missing key %q", key)
	return nil
}

func assertMapTokensNonEmpty(t *testing.T, value tg.JSONValueClass) {
	t.Helper()
	raw := jsonObjectField(t, value, "tdesktop_config_map")
	obj, ok := raw.(*tg.JSONObject)
	if !ok {
		t.Fatalf("tdesktop_config_map is %T, want *tg.JSONObject", raw)
	}
	tokens := make(map[string]string, len(obj.Value))
	for _, item := range obj.Value {
		str, ok := item.Value.(*tg.JSONString)
		if !ok {
			t.Fatalf("tdesktop_config_map[%s] is %T, want *tg.JSONString", item.Key, item.Value)
		}
		tokens[item.Key] = str.Value
	}
	for _, key := range []string{"maps", "geo", "bmaps", "bgeo"} {
		if tokens[key] == "" {
			t.Fatalf("tdesktop_config_map[%s] is empty; clients hide the location menu", key)
		}
	}
}

func TestAppConfigDeclaresMapTokens(t *testing.T) {
	t.Cleanup(func() {
		for k := range defaultMapboxTokens {
			defaultMapboxTokens[k] = ""
		}
		if m, ok := anonAppConfigData["tdesktop_config_map"].(map[string]interface{}); ok {
			for k := range defaultMapboxTokens {
				m[k] = ""
			}
		}
		InitAnonAppConfig()
	})
	// 部署时 token 由 env（MAPBOX_TOKEN_*）注入，测试里模拟注入。
	SetMapboxTokens(map[string]string{
		"maps":  "pk.test-maps",
		"geo":   "pk.test-geo",
		"bmaps": "pk.test-bmaps",
		"bgeo":  "pk.test-bgeo",
	})
	InitAnonAppConfig()
	appConfigMu.RLock()
	value := anonConfigJSONValue
	appConfigMu.RUnlock()
	assertMapTokensNonEmpty(t, value)
}

func TestSetMapboxTokenOverridesMapTokens(t *testing.T) {
	t.Cleanup(func() {
		if m, ok := anonAppConfigData["tdesktop_config_map"].(map[string]interface{}); ok {
			for k := range defaultMapboxTokens {
				m[k] = ""
			}
		}
		fillMapboxTokens("")
		InitAnonAppConfig()
	})

	SetMapboxToken("pk.test-token")
	InitAnonAppConfig()
	appConfigMu.RLock()
	value := anonConfigJSONValue
	appConfigMu.RUnlock()
	raw := jsonObjectField(t, value, "tdesktop_config_map")
	obj := raw.(*tg.JSONObject)
	for _, item := range obj.Value {
		if str := item.Value.(*tg.JSONString); str.Value != "pk.test-token" {
			t.Fatalf("tdesktop_config_map[%s]=%q, want override token", item.Key, str.Value)
		}
	}
}
