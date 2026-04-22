package subscriber

import (
	"git.168tzi.com/cash/common/mq/mqMsg"
	"git.168tzi.com/cash/common/plugin/mq/broker"
	"git.168tzi.com/cash/websocket/base"
	"git.168tzi.com/cash/websocket/internal/dao/cache"
	"git.168tzi.com/cash/websocket/internal/logic"
	"github.com/zeromicro/go-zero/core/logx"
)

type SubscriberHandler struct {
	userConnCache cache.UserConnCache
	connMg        *logic.ConnMg
	adminMng      *logic.AdminConnManager
	bk            broker.Broker
}

func NewSubscriberHandler(userConnCache cache.UserConnCache, connMg *logic.ConnMg, adminMng *logic.AdminConnManager, bk broker.Broker) *SubscriberHandler {
	return &SubscriberHandler{
		userConnCache: userConnCache,
		connMg:        connMg,
		adminMng:      adminMng,
		bk:            bk,
	}
}

const (
	groupTopicWsMsgSend       = "group.id.ws.msg-send"
	groupTopicKickoutUserLink = "group.id.ws.kickout-user-link"
)

func (p *SubscriberHandler) SubscriberHandler() {
	if _, err := p.bk.Subscribe(mqMsg.TopicWsSend, p.WsMsgSenderHandler, func(opt *broker.SubscribeOptions) {
		opt.AutoAck = false
		opt.Queue = groupTopicWsMsgSend
	}); err != nil {
		logx.Errorf("register sms subscriber topic(%s) err(%v)", mqMsg.TopicWsSend, err)
		panic(0)
	}

	if _, err := p.bk.Subscribe(base.TopicKickoutUserLink, p.KickoutUsersOtherLink, func(opt *broker.SubscribeOptions) {
		opt.AutoAck = false
		opt.Queue = groupTopicKickoutUserLink
	}); err != nil {
		logx.Errorf("register sms subscriber topic(%s) err(%v)", base.TopicKickoutUserLink, err)
		panic(0)
	}
}
