package subscriber

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/gorilla/websocket"
	"github.com/zeromicro/go-zero/core/logx"

	"git.168tzi.com/cash/common/idMaker"
	"git.168tzi.com/cash/common/mq/mqMsg"
	"git.168tzi.com/cash/common/plugin/mq/broker"
	"git.168tzi.com/cash/common/protocol/app"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/websocket/base"
)

func (p *SubscriberHandler) WsMsgSenderHandler(event broker.Event) (err error) {
	defer func() {
		_ = event.Ack()
	}()

	wsMsg := &mqMsg.WsMessage{}
	if err = json.Unmarshal(event.Message().Body, wsMsg); err != nil {
		logx.Errorf("WsMsgSenderHandler kafka message Unmarshal err(%v)", err)
		return
	}

	traceCtx := base.NewLogCtx(wsMsg.TraceId)
	logx.WithContext(traceCtx).Infof("WsMsgSenderHandler wsMsg: %+v", wsMsg)
	if wsMsg.CompanyId != 0 && len(wsMsg.To) == 0 {
		memberIds, err := p.userConnCache.GetOnlineMemberIdsByCompany(traceCtx, wsMsg.CompanyId)
		if err != nil {
			logx.WithContext(traceCtx).Errorf("GetOnlineMemberIdsByCompany UsersCache GetOnlineMemberIdsByCompany error! err(%+v)", err)
			return err
		}
		if len(memberIds) == 0 {
			logx.WithContext(traceCtx).Infof("GetOnlineMemberIdsByCompany no member online, companyId: %d", wsMsg.CompanyId)
			return nil
		}
		wsMsg.To = memberIds
	}

	if len(wsMsg.To) == 0 {
		err = p.handleBroadcastMessage(traceCtx, wsMsg)
	} else {
		err = p.handleOtherMessage(traceCtx, wsMsg)
	}
	if err != nil {
		logx.WithContext(traceCtx).Errorf("WsMsgSenderHandler handle message err(%v)", err)
	}
	return err
}

func (p *SubscriberHandler) handleBroadcastMessage(ctx context.Context, wsMsg *mqMsg.WsMessage) error {
	sendToWebBytes := processDataToSend(wsMsg)
	p.sendAll(ctx, wsMsg, sendToWebBytes)
	return nil
}

// 发送消息给所有用户
func (p *SubscriberHandler) sendAll(ctx context.Context, wsMsg *mqMsg.WsMessage, sendToWebBytes []byte) {
	if len(wsMsg.UserType) == 0 {
		// C端用户
		p.connMg.SendAllConn(ctx, sendToWebBytes)
		// B端用户
		p.adminMng.SendAllConn(ctx, sendToWebBytes)
	} else {
		if slices.Contains(wsMsg.UserType, int32(users.UserType_UserTypeMember)) {
			// C端用户
			p.connMg.SendAllConn(ctx, sendToWebBytes)
		}
		if slices.Contains(wsMsg.UserType, int32(users.UserType_UserTypeAdmin)) ||
			slices.Contains(wsMsg.UserType, int32(users.UserType_UserTypeCompany)) ||
			slices.Contains(wsMsg.UserType, int32(users.UserType_UserTypeAgent)) {
			// B端用户
			p.adminMng.SendAllConn(ctx, sendToWebBytes)
		}
	}
}

func processDataToSend(wsMsg *mqMsg.WsMessage) []byte {
	sendMsg := &app.WsMsg{
		Cmd:     wsMsg.Cmd,
		MsgId:   wsMsg.MessageId,
		MsgTime: time.Now().UnixMilli(),
		Data:    wsMsg.Data,
	}
	if len(sendMsg.MsgId) <= 0 {
		sendMsg.MsgId = strconv.FormatInt(idMaker.GenerateId(), 10)
	}
	sendData, _ := json.Marshal(sendMsg)
	return sendData
}

func (p *SubscriberHandler) handleOtherMessage(ctx context.Context, wsMsg *mqMsg.WsMessage) error {
	for _, receiveId := range wsMsg.To {
		sendData := processDataToSend(wsMsg)
		p.sendToUserId(ctx, wsMsg, sendData, receiveId)
		// 如果是踢出用户的消息,管理链路
		if wsMsg.Cmd == app.WsCmdKickOut {
			p.adminMng.DeleteLink(ctx, receiveId)
			logx.WithContext(ctx).Infof("SubscriberHandler handleOtherMessage delete link, receiveId: %v, wsMsg: %+v", receiveId, wsMsg)
			if err := p.userConnCache.DeleteRedisConn(ctx, receiveId, wsMsg.CompanyId); err != nil {
				logx.Errorf("handleOtherMessage Del userId : %d of redis and mysql is err %s", receiveId, err)
			}
		}
	}
	return nil
}

// 发送消息给指定用户
func (p *SubscriberHandler) sendToUserId(ctx context.Context, wsMsg *mqMsg.WsMessage, sendData []byte, receiveId int64) {
	if len(wsMsg.UserType) == 0 {
		// C端用户
		p.connMg.SendMessage(ctx, sendData, receiveId)
		// B端用户
		p.adminMng.SendMessage(ctx, sendData, receiveId)
	} else {
		if slices.Contains(wsMsg.UserType, int32(users.UserType_UserTypeMember)) {
			// C端用户
			p.connMg.SendMessage(ctx, sendData, receiveId)
		}
		if slices.Contains(wsMsg.UserType, int32(users.UserType_UserTypeAdmin)) ||
			slices.Contains(wsMsg.UserType, int32(users.UserType_UserTypeCompany)) ||
			slices.Contains(wsMsg.UserType, int32(users.UserType_UserTypeAgent)) {
			// B端用户
			p.adminMng.SendMessage(ctx, sendData, receiveId)
		}
	}
}

func (p *SubscriberHandler) KickoutUsersOtherLink(event broker.Event) (err error) {
	defer func() {
		_ = event.Ack()
	}()
	msg := event.Message().Body
	wsMsg := &base.KickoutUserOtherLink{}
	if err = json.Unmarshal(msg, wsMsg); err != nil {
		logx.Errorf("KickoutUsersOtherLinkkafka message Unmarshal err(%v), msg(%v)", err, string(msg))
		return
	}

	return p.kickOutWithLinkAddr(base.NewLogCtx(wsMsg.TraceId), wsMsg)
}

// 将指定四元组的用户体下线
func (p *SubscriberHandler) kickOutWithLinkAddr(ctx context.Context, wsMsg *base.KickoutUserOtherLink) error {
	// 构建发送消息
	sendMsg := app.WsMsg{
		Cmd:     app.WsCmdKickOut,
		MsgId:   strconv.FormatInt(idMaker.GenerateId(), 10),
		MsgTime: time.Now().UnixMilli(),
	}
	sendData, _ := json.Marshal(sendMsg)

	if wsMsg.UserType <= int32(users.UserType_UserTypeMember) { // 普通用户
		conn, _ := p.connMg.GetConn(wsMsg.UserId)
		if conn != nil {
			destLinkAddr := fmt.Sprintf("%s-%s", conn.RemoteAddr().String(), conn.LocalAddr().String())
			logx.WithContext(ctx).Infof("WebSocketHandler KafkaHandler receiveId(%v), destLinkAddr(%v)", wsMsg.UserId, destLinkAddr)
			if destLinkAddr != wsMsg.LinkAddr {
				return nil
			}
			if err := conn.WriteMessage(websocket.TextMessage, sendData); err != nil {
				logx.WithContext(ctx).Errorf("kickOutWithLinkAddr WriteMessage failed %+v", err)
			}
			_ = conn.Close()
			p.connMg.DeleteConn(ctx, wsMsg.UserId)
			logx.WithContext(ctx).Infof("WebSocketHandler KafkaHandler delete conn, wsMsg: %+v", wsMsg)
		}
	} else { // 管理员用户
		p.adminMng.SendMessage(ctx, sendData, wsMsg.UserId)
		p.adminMng.DeleteLink(ctx, wsMsg.UserId)
		logx.WithContext(ctx).Errorf("SubscriberHandler adminMng DeleteLink, userId: %+v", wsMsg)
	}
	return nil
}
