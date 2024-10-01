package logic

import "net/http"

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
