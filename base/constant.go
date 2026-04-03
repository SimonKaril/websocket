package base

const (
	WsConnectExpireTime       = 60
	UserWebSocket             = "cash:users:ws:%d"
	UserWebSocketOnline       = "cash:users:web_socket:online"       // zset 集合， 存储用户在线状态
	UserWebSocketOnlineFormat = "cash:users:web_socket:online:%v:%v" // userId, paltform (users.Platfrom)
	PreToken                  = "Bearer "
	MemberOnlinePerCmpKey     = "cash:users:member:online:%d" // 公司会员在线人数
	UserOnlineByCmpPlatform   = "cash:users:online:%d:%d"     // companyId, platform

	SseConnectExpireTime = 60 * 60 * 24
	UserSseRedis         = "cash:users:sse:%d:%s"

	TopicKickoutUserLink = "cash.topic.ws.kickout.user.link"

	DomainKey = "X-Domain"
)
