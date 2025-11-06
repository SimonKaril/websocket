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
	"git.168tzi.com/cash/common/trace"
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

	if wsMsg.Cmd == app.WsCustomerServiceChange {
		wsMsg, err = p.connMg.HandleCustomerServiceMsg(wsMsg)
		if err != nil {
			logx.Errorf("WsMsgSenderHandler handleCustomerServiceMsg err(%v)", err)
			return err
		}
	}

	if len(wsMsg.To) == 0 {
		err = p.handleBroadcastMessage(wsMsg)
	} else {
		err = p.handleOtherMessage(wsMsg)
	}
	if err != nil {
		logx.Errorf("WsMsgSenderHandler handle message err(%v)", err)
	}
	return err
}

func (p *SubscriberHandler) handleBroadcastMessage(wsMsg *mqMsg.WsMessage) error {
	sendToWebBytes := processDataToSend(wsMsg)
	p.sendAll(wsMsg, sendToWebBytes)
	return nil
}

// 发送消息给所有用户
func (p *SubscriberHandler) sendAll(wsMsg *mqMsg.WsMessage, sendToWebBytes []byte) {
	if len(wsMsg.UserType) == 0 {
		// C端用户
		p.connMg.SendAllConn(context.Background(), sendToWebBytes)
		// B端用户
		p.adminMng.SendAllConn(context.Background(), sendToWebBytes)
	} else {
		if slices.Contains(wsMsg.UserType, int32(users.UserType_UserTypeMember)) {
			// C端用户
			p.connMg.SendAllConn(context.Background(), sendToWebBytes)
		}
		if slices.Contains(wsMsg.UserType, int32(users.UserType_UserTypeAdmin)) ||
			slices.Contains(wsMsg.UserType, int32(users.UserType_UserTypeCompany)) ||
			slices.Contains(wsMsg.UserType, int32(users.UserType_UserTypeAgent)) {
			// B端用户
			p.adminMng.SendAllConn(context.Background(), sendToWebBytes)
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

func (p *SubscriberHandler) handleOtherMessage(wsMsg *mqMsg.WsMessage) error {
	for _, receiveId := range wsMsg.To {
		sendData := processDataToSend(wsMsg)
		p.sendToUserId(wsMsg, sendData, receiveId)
		// 如果是踢出用户的消息,管理链路
		if wsMsg.Cmd == app.WsCmdKickOut {
			p.adminMng.DeleteLink(receiveId)
			ctx := trace.NewContextWithTrace(context.Background())
			logx.WithContext(ctx).Infof("SubscriberHandler handleOtherMessage delete link, receiveId: %v, wsMsg: %+v", receiveId, wsMsg)
			if err := p.userConnCache.DeleteRedisConn(ctx, receiveId); err != nil {
				logx.Errorf("handleOtherMessage Del userId : %d of redis and mysql is err %s", receiveId, err)
			}
		}
	}
	return nil
}

// 发送消息给指定用户
func (p *SubscriberHandler) sendToUserId(wsMsg *mqMsg.WsMessage, sendData []byte, receiveId int64) {
	if len(wsMsg.UserType) == 0 {
		// C端用户
		p.connMg.SendMessage(context.Background(), sendData, receiveId)
		// B端用户
		p.adminMng.SendMessage(context.Background(), sendData, receiveId)
	} else {
		if slices.Contains(wsMsg.UserType, int32(users.UserType_UserTypeMember)) {
			// C端用户
			p.connMg.SendMessage(context.Background(), sendData, receiveId)
		}
		if slices.Contains(wsMsg.UserType, int32(users.UserType_UserTypeAdmin)) ||
			slices.Contains(wsMsg.UserType, int32(users.UserType_UserTypeCompany)) ||
			slices.Contains(wsMsg.UserType, int32(users.UserType_UserTypeAgent)) {
			// B端用户
			p.adminMng.SendMessage(context.Background(), sendData, receiveId)
		}
	}
}

func (p *SubscriberHandler) KickoutUsersOtherLink(event broker.Event) (err error) {
	defer func() {
		_ = event.Ack()
	}()
	ctx := trace.NewContextWithTrace(context.TODO())
	wsMsg := &base.KickoutUserOtherLink{}
	if err = json.Unmarshal(event.Message().Body, wsMsg); err != nil {
		logx.WithContext(ctx).Errorf("KickoutUsersOtherLinkkafka message Unmarshal err(%v)", err)
		return
	}

	err = p.kickOutWithLinkAddr(ctx, wsMsg)
	return err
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
		p.adminMng.DeleteLink(wsMsg.UserId)
		logx.WithContext(ctx).Errorf("SubscriberHandler adminMng DeleteLink, userId: %+v", wsMsg)
	}
	return nil
}
