package logic

import (
	"context"
	"net/url"
	"strings"
	"sync/atomic"

	"github.com/zeromicro/go-zero/core/logx"

	"git.168tzi.com/cash/common/protocol/system"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/websocket/base"
)

// OriginValidator WebSocket / SSE 升级握手 Origin 来源校验器
type OriginValidator struct {
	systemClientFn func() system.SystemClient // 注入便于测试
}

var defaultOriginValidator atomic.Pointer[OriginValidator]

// InitOriginValidator 在 main 启动时调用一次。
func InitOriginValidator() *OriginValidator {
	v := &OriginValidator{systemClientFn: GetSystemRpcClient}
	defaultOriginValidator.Store(v)
	return v
}

// GetOriginValidator 返回全局 OriginValidator，未初始化时返回 nil。
func GetOriginValidator() *OriginValidator {
	return defaultOriginValidator.Load()
}

func (v *OriginValidator) IsAllowed(origin string) bool {
	if v == nil {
		return origin == ""
	}
	if origin == "" {
		return true
	}
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" {
		logx.Errorf("OriginValidator reject malformed origin(%s) err(%v)", origin, err)
		return false
	}
	host := strings.ToLower(u.Host)

	if v.systemClientFn == nil {
		logx.Errorf("OriginValidator reject origin(%s) host(%s) reason(no system client)", origin, host)
		return false
	}
	cli := v.systemClientFn()
	if cli == nil {
		logx.Errorf("OriginValidator reject origin(%s) host(%s) reason(nil system client)", origin, host)
		return false
	}

	resp, err := cli.GetSysLinkSettingByUrl(context.Background(), &system.GetSysLinkSettingByUrlRequest{Url: host})
	if err != nil {
		logx.Errorf("OriginValidator reject origin(%s) host(%s) rpc err(%v)", origin, host, err)
		return false
	}
	if resp == nil || resp.BaseResp == nil || resp.BaseResp.Code != svcErr.Success {
		if resp != nil && resp.BaseResp != nil {
			logx.Errorf("OriginValidator reject origin(%s) host(%s) rpc code(%d) msg(%s)",
				origin, host, resp.BaseResp.Code, resp.BaseResp.Message)
		} else {
			logx.Errorf("OriginValidator reject origin(%s) host(%s) reason(empty resp)", origin, host)
		}
		return false
	}
	setting := resp.SysLinkSetting
	if setting == nil {
		logx.Errorf("OriginValidator reject origin(%s) host(%s) reason(nil setting)", origin, host)
		return false
	}
	if setting.Status != base.SysLinkSettingStatusEnabled {
		logx.Errorf("OriginValidator reject origin(%s) host(%s) reason(disabled status=%d)",
			origin, host, setting.Status)
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(setting.Url), host) {
		logx.Errorf("OriginValidator reject origin(%s) host(%s) reason(url mismatch resp=%s)",
			origin, host, setting.Url)
		return false
	}
	return true
}
