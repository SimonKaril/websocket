package logic

import (
	"fmt"
	"net/http"

	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/websocket/base"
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
