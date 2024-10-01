package base

const (
	WsConnectExpireTime = 60
	UserWebSocket       = "cash:users:web_socket:%d"
	PreToken            = "Bearer "

	SseConnectExpireTime = 60 * 60 * 24
	UserSseRedis         = "cash:users:sse:%d:%s"
)
