package rpc

import (
	"context"
	"crypto/subtle"
	"strings"

	"github.com/gotd/td/layerx"
)

// apiAllowed reports whether this client app may request auth codes.
func (d *Dispatcher) apiAllowed(ctx context.Context, id int, hash string) bool {
	if d.apiStore != nil {
		if id <= 0 || hash == "" {
			return false
		}
		app, found, err := d.apiStore.GetDeveloperApp(ctx, int32(id))
		if err != nil || !found {
			return false
		}
		got := []byte(strings.ToLower(strings.TrimSpace(hash)))
		want := []byte(strings.ToLower(app.APIHash))
		return subtle.ConstantTimeCompare(got, want) == 1
	}
	if d.apiValid == nil {
		return false //改为false
	}
	if d.knownApp != nil && !d.knownApp(int32(id)) {
		return false
	}
	return d.apiValid(int32(id), hash)
}

// SetAPIValidator injects api_id/api_hash validation from store layer.
func (d *Dispatcher) SetAPIValidator(known func(int32) bool, valid func(int32, string) bool) {
	d.knownApp = known
	d.apiValid = valid
}

func isPreLogin(sym layerx.Sym) bool {
	switch sym {
	case layerx.SymHelpGetConfig,
		layerx.SymHelpGetAppConfig,
		layerx.SymHelpGetCountriesList,
		layerx.SymHelpGetNearestDC,
		layerx.SymHelpGetTimezonesList,
		layerx.SymHelpGetTermsOfServiceUpdate, // 客户端一直发这个该死的 妈的测试日志都被污染了
		layerx.SymAuthSendCode,
		layerx.SymAuthResetLoginEmail,   // Requires a live login email challenge.
		layerx.SymAuthResendCode,        //重发验证码 type: 高级版sms 普通用户device
		layerx.SymAuthCancelCode,        //取消验证码
		layerx.SymAuthReportMissingCode, // 报告验证码未收到
		layerx.SymAuthExportLoginToken,
		layerx.SymAuthImportLoginToken,
		layerx.SymAuthSignIn,
		layerx.SymAuthSignUp,
		layerx.SymAuthCheckPassword,
		layerx.SymAuthRequestPasswordRecovery,
		layerx.SymAuthRecoverPassword,
		layerx.SymAuthCheckRecoveryPassword,
		layerx.SymAccountGetPassword,
		layerx.SymAccountResetPassword,
		layerx.SymAccountDeleteAccount, // 登录流程忘记密码时客户端用 deleteAccount 触发 7 天重置
		layerx.SymAuthBindTempAuthKey,
		layerx.SymAuthLogOut, //登出加入whitelist里面
		layerx.SymLangpackGetLanguages,
		layerx.SymLangpackGetLanguage,
		layerx.SymLangpackGetLangPack,
		layerx.SymLangpackGetStrings,
		layerx.SymLangpackGetDifference:
		return true
	}
	return false
}
