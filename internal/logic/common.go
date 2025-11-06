package logic

import (
	"context"
	"fmt"
	"net/http"

	"git.168tzi.com/cash/common/protocol/system"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/websocket/base"
	"github.com/zeromicro/go-zero/core/logx"
)

// GetRealUserIP Get the IP address of the server's connected user.
func GetRealUserIP(httpServer *http.Request) string {
	var userIP string
	if len(httpServer.Header.Get("X-Real-Ip")) > 1 && len(httpServer.Header.Get("X-Real-Port")) > 1 {
		userIP = httpServer.Header.Get("X-Real-Ip")
		userPort := httpServer.Header.Get("X-Real-Port")
		userIP += ":" + userPort
	} else {
		userIP = httpServer.RemoteAddr
	}
	return userIP
}

func GetAllPlatforms() []users.Platform {
	return []users.Platform{
		users.Platform_Web,
		users.Platform_H5,
		users.Platform_Android,
		users.Platform_IOS,
		users.Platform_PfAdmin,
		users.Platform_PfSystem,
		users.Platform_TG,
	}
}

func getUserWebSocketOnlineKey(userId int64, platform int32) string {
	return fmt.Sprintf(base.UserWebSocketOnlineFormat, userId, platform)
}

// 校验域名，通过域名获取用户loginType
func GetUserTypeByDomain(ctx context.Context, domain string) (int32, bool) {

	// 获取login_type
	resp, err := GetSystemRpcClient().GetSysLinkSettingByUrl(ctx, &system.GetSysLinkSettingByUrlRequest{Url: domain})
	if err != nil {
		logx.WithContext(ctx).Errorf("getUserTypeByDomain GetSysLinkSettingByUrl err(%v) domain(%v)", err, domain)
		return 0, false
	}
	if resp.BaseResp.Code != http.StatusOK {
		logx.WithContext(ctx).Errorf("getUserTypeByDomain GetSysLinkSettingByUrl status error, resp.BaseResp(%+v) domain(%v)", resp.BaseResp, domain)
		return 0, false
	}
	if resp.SysLinkSetting == nil || resp.SysLinkSetting.Url != domain {
		logx.WithContext(ctx).Errorf("getUserTypeByDomain GetSysLinkSettingByUrl fail to get link setting, resp(%+v) domain(%v)", resp, domain)
		return 0, false
	}

	userType := users.UserType_UserTypeMember
	switch system.LoginType(resp.SysLinkSetting.LoginType) {
	case system.LoginType_MEMBER:
		userType = users.UserType_UserTypeMember
	case system.LoginType_AGENT:
		userType = users.UserType_UserTypeAgent
	case system.LoginType_COMPANY:
		userType = users.UserType_UserTypeCompany
	case system.LoginType_ADMIN:
		userType = users.UserType_UserTypeAdmin
	default:
		logx.WithContext(ctx).Errorf("getUserTypeByDomain login type not supported, resp.SysLinkSetting.LoginType: %v", resp.SysLinkSetting.LoginType)
		return 0, false
	}

	return int32(userType), true
}

// 将用户踢下线
func KickOutUserOnline(ctx context.Context, userId int64) {
	if userId == 0 {
		return
	}
	resp, err := GetUserRpcClient().KickOutUserOnline(ctx, &users.KickOutUserOnlineRequest{
		PeerId: userId,
	})
	if err != nil {
		logx.WithContext(ctx).Errorf("KickOutUserOnline rpc request error userId: %v, err: %v", userId, err.Error())
		return
	}
	if resp.Code != http.StatusOK {
		logx.WithContext(ctx).Errorf("KickOutUserOnline code error, userId: %v, resp: %+v", userId, resp)
		return
	}
	logx.WithContext(ctx).Infof("KickOutUserOnline success, userId: %v", userId)
}
