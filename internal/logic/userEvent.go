package logic

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strconv"

	"git.168tzi.com/cash/common/mq/mqMsg"
	"git.168tzi.com/cash/common/plugin/mq/broker"
	"git.168tzi.com/cash/common/protocol/app"
	"github.com/mitchellh/mapstructure"
	"github.com/pkg/errors"
	"github.com/zeromicro/go-zero/core/logx"
)

func (p *UserWsInfo) handleUserEvent(ctx context.Context, wsMsg *app.WsMsg) error {
	if wsMsg == nil {
		return errors.New("wsMsg is nil")
	}

	switch wsMsg.Cmd {
	case app.WsCmdUserPageEvent:
		return p.handleUserPageEvent(ctx, wsMsg)
	default:
		return errors.New("invalid wsMsg cmd : " + wsMsg.Cmd)
	}
}

func (p *UserWsInfo) handleUserPageEvent(ctx context.Context, wsMsg *app.WsMsg) error {
	// 解析msg
	var userPageEvent mqMsg.UserEventReport
	if err := mapstructure.Decode(wsMsg.Data, &userPageEvent); err != nil {
		return errors.New("handleUserPageEvent decode data err: " + err.Error())
	}

	jwtInfo, err := GetClaimInfo(ctx, p.JwtToken, p.userType)
	if err != nil {
		return errors.New("handleUserPageEvent get claim info err: " + err.Error())
	}

	sessionHash := sha256.Sum256([]byte(p.JwtToken))
	userPageEvent.UserInfo.CompanyId = jwtInfo.CompanyId
	userPageEvent.UserInfo.UserId = jwtInfo.UserId
	userPageEvent.UserInfo.UserType = jwtInfo.UserType
	userPageEvent.UserInfo.Account = jwtInfo.Account
	userPageEvent.UserInfo.CompanyAccount = jwtInfo.CompanyAccount
	userPageEvent.UserInfo.AgentId = jwtInfo.AgentId
	userPageEvent.UserInfo.SessionId = hex.EncodeToString(sessionHash[:])

	userPageEventData, err := json.Marshal(userPageEvent)
	if err != nil {
		return errors.New("handleUserPageEvent marshal data err: " + err.Error())
	}
	logx.WithContext(ctx).Infof("handleUserPageEvent userRealtimePageEvent: %+v", userPageEvent)
	// 发送消息到MQ
	header := make(map[string]string)
	header["shardKey"] = strconv.FormatInt(p.userId, 10)
	return p.analyticsBk.Publish(mqMsg.TopicUserActivityPageEvent, &broker.Message{Body: userPageEventData, Header: header})
}
