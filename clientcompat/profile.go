
package clientcompat

import (
	"github.com/gotd/td/layerx"

	"github.com/Monster-Box/Baigram/mtp"
)

type Family string

const (
	FamilyUnknown Family = "unknown"
	FamilyAndroid Family = "android"
	FamilyIOS     Family = "ios"
	FamilyDesktop Family = "desktop"
	FamilyMacOS   Family = "macos"
	FamilyWeb     Family = "web"
)

type Profile struct {
	Family         Family
	APIID          int32
	DeviceModel    string
	SystemVersion  string
	AppVersion     string
	SystemLangCode string
	LangPack       string
	LangCode       string
	Layer          layerx.Layer
}

func ProfileFromSession(sess *mtp.Session, layer layerx.Layer) Profile {
	if sess == nil {
		return Profile{Family: FamilyUnknown, Layer: layer}
	}
	info := sess.ClientDeviceInfo()
	if layer == 0 && sess.Layer() > 0 {
		layer = layerx.Layer(sess.Layer())
	}
	return Profile{
		Family:         familyOf(info),
		APIID:          info.APID,
		DeviceModel:    info.DeviceModel,
		SystemVersion:  info.SystemVersion,
		AppVersion:     info.AppVersion,
		SystemLangCode: info.SystemLangCode,
		LangPack:       info.LangPack,
		LangCode:       info.LangCode,
		Layer:          layer,
	}
}

func familyOf(info mtp.DeviceInfo) Family {
	switch info.ClientType() {
	case "android":
		return FamilyAndroid
	case "ios":
		return FamilyIOS
	case "web":
		return FamilyWeb
	case "macos":
		return FamilyMacOS
	case "desktop"://桌面版？
		switch info.APID {
		case 2040, 17349, 611335:
			return FamilyDesktop
		}
	}
	return FamilyUnknown
}
