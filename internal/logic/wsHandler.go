package logic

import (
	"context"
	"encoding/json"
	"fmt"
	"git.168tzi.com/cash/common/idMaker"
	"git.168tzi.com/cash/common/mq/mqMsg"
	"git.168tzi.com/cash/common/plugin/mq/broker"
	"git.168tzi.com/cash/common/protocol/app"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/common/zaplog"
	"git.168tzi.com/cash/websocket/base"
	"github.com/gorilla/websocket"
	"github.com/pkg/errors"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"strconv"
	"strings"
	"time"
)

type WebSocketHandler struct {
	// 这里可以添加任何您需要的字段，比如数据库连接、配置等
	redisCli *redis.Redis
	kafka    broker.Broker
	Mg       *ConnMg
}

func NewWebSocketHandler(rdCli *redis.Redis, bk broker.Broker, mg *ConnMg) *WebSocketHandler {
	return &WebSocketHandler{
		redisCli: rdCli,
		kafka:    bk,
		Mg:       mg,
	}
}

func (p *WebSocketHandler) publishDataToMq(to, SendTime, platForm int64, Cmd, Data string) error {

	messageIdStr := strconv.FormatInt(idMaker.GenerateId(), 10)
	msg := &mqMsg.WsMessage{
		To:        []int64{to}, //userid
		Cmd:       Cmd,         // 命令  下线为 offline
		Data:      Data,        // offline 消息为四元组  其他 透传
		PlatForm:  platForm,
		MessageId: messageIdStr,
		SendTime:  SendTime, // 发送时间
	}

	bytes, _ := json.Marshal(msg)
	err := p.kafka.Publish(mqMsg.TopicWsSend, &broker.Message{
		Body: bytes,
	})
	return err
}

func (p *WebSocketHandler) KafkaHandler(event broker.Event) (err error) {
	defer func() {
		_ = event.Ack() //
	}()

	zaplog.ZapLog.Infof("收到kafka message %v", event)

	req := &mqMsg.WsMessage{}
	if err = json.Unmarshal(event.Message().Body, req); err != nil {
		zaplog.ZapLog.Errorf("kafka message Unmarshal err(%v)", err)
		return
	}
	// req.To  表示接收者是所有用户，发送给所有用户
	if len(req.To) == 0 {
		sendToWebBytes, err := p.ProcessDataToSend(event.Message().Body)
		if err != nil {
			zaplog.ZapLog.Errorf("ProcessDataToSend err(%+v) ", err)
			return err
		}
		p.Mg.SendAllConn(sendToWebBytes)
		return err
	}
	// req.To 不为nil ，处理用户列表id
	for _, receiveId := range req.To {
		//本地链接 踢下线直接发送 “kickOut”
		if req.Cmd == app.WsCmdKickOut {
			conn := p.Mg.GetConn(receiveId)
			//非本地链接
			if conn == nil {
				continue
			}
			if req.Data == nil {
				zaplog.ZapLog.Debugf("kick out (%+v)", req)
				sendToWeb := &app.WsMsg{
					Cmd:     app.WsCmdKickOut,
					MsgId:   "",
					MsgTime: time.Now().Unix(),
					Data:    nil,
				}
				sendToWebBytes, _ := json.Marshal(sendToWeb)
				if err = conn.WriteMessage(websocket.TextMessage, sendToWebBytes); err != nil {
					zaplog.ZapLog.Errorf("WriteMessage failed   %+v", err)
				}
				// 关闭ws
				_ = conn.Close()
				// 删除链路
				p.Mg.DeleteConn(receiveId)
				// 清除redis信息.删除mysql 在线状态
				if err := p.DeleteRedisConn(receiveId); err != nil {
					zaplog.ZapLog.Errorf("Del userId : %d of redis and mysql is err %s \n", req.To, err)
					return err
				}
			} else {
				// 多条链路，剔除老得线路
				linkAddr := fmt.Sprintf("%s-%s", conn.RemoteAddr().String(), conn.LocalAddr().String())
				if linkAddr == req.Data {
					sendToWeb := &app.WsMsg{
						Cmd:     app.WsCmdKickOut,
						MsgId:   "",
						MsgTime: time.Now().Unix(),
						Data:    nil,
					}
					sendToWebBytes, _ := json.Marshal(sendToWeb)
					if err = conn.WriteMessage(websocket.TextMessage, sendToWebBytes); err != nil {
						zaplog.ZapLog.Errorf("WriteMessage failed   %+v", err)
					}
					_ = conn.Close()
					p.Mg.DeleteConn(receiveId)
				}
			}
		} else {
			// 其他消息
			sendToWebBytes, err := p.ProcessDataToSend(event.Message().Body)
			if err != nil {
				zaplog.ZapLog.Errorf("ProcessDataToSend err(%+v)", err)
				return err
			}
			p.Mg.SendMessage(sendToWebBytes, receiveId)
		}
	}
	return nil
}

func (p *WebSocketHandler) GetClaimInfo(tokenString string) (int64, error) {
	if len(tokenString) < len(base.PreToken) {
		return 0, errors.New("Authorization Token is err")
	}
	token := tokenString
	if strings.Contains(token, base.PreToken) {
		token = token[len(base.PreToken):]
	}

	//var req users.VerifyLoginTokenRequest
	rest, err := users.NewUsersClient(UserClient.Conn()).VerifyLoginToken(context.Background(), &users.VerifyLoginTokenRequest{LoginToken: token})
	if err != nil {
		zaplog.ZapLog.Errorf("VerifyToken user rpc err (%+v)", err)
		return 0, err
	}
	if rest.BaseResp.Code != svcErr.Success {
		return 0, errors.New(fmt.Sprintf("%d %s", rest.BaseResp.Code, rest.BaseResp.Message))
	}
	return rest.Info.UserId, nil
}

func (p *WebSocketHandler) SetRedisConn(linkAddr string, message []byte, userId, platForm int64) error {
	webMessage := app.WsMsg{}
	err := json.Unmarshal(message, &webMessage)
	if err != nil {
		zaplog.ZapLog.Errorf("Error reading message(%+v)", err)
		return err
	}
	messageIdStr := webMessage.MsgId
	if messageIdStr == "" {
		messageIdStr = strconv.FormatInt(idMaker.GenerateId(), 10)
	}
	connInfo := &mqMsg.WsMessage{
		To:        []int64{userId},
		SendTime:  time.Now().Unix(),
		Cmd:       webMessage.Cmd,
		Data:      linkAddr,
		PlatForm:  platForm,
		MessageId: messageIdStr,
	}
	bytes, _ := json.Marshal(connInfo)
	setValue := string(bytes)
	if err := p.redisCli.Setex(fmt.Sprintf(base.UserWebSocket, userId), setValue, base.WsConnectExpireTime); err != nil {
		zaplog.ZapLog.Errorf("Set userId to redis is error  %+v\n", userId) //
		return err
	}
	return nil
}

func (p *WebSocketHandler) GetRedisConn(userId int64) (*mqMsg.WsMessage, error) {
	data, err := p.redisCli.Get(fmt.Sprintf(base.UserWebSocket, userId))
	if err != nil && !errors.Is(err, redis.Nil) {
		zaplog.ZapLog.Errorf("Set userId to redis is error  %+v", userId)
		return nil, err
	}
	if len(data) > 0 {
		var connInfo mqMsg.WsMessage
		if err = json.Unmarshal([]byte(data), &connInfo); err != nil {
			zaplog.ZapLog.Errorf("json parse err(%+v)  %v", err, userId)
			return nil, err
		}
		return &connInfo, nil
	}
	return nil, nil
}

func (p *WebSocketHandler) DeleteRedisConn(userId int64) error {
	if _, err := p.redisCli.Del(fmt.Sprintf(base.UserWebSocket, userId)); err != nil {
		zaplog.ZapLog.Errorf("delete userId to redis is error  %+v\n", userId) //
		return err
	}
	return nil
}

func (p *WebSocketHandler) TellKafkaOffline(linkAddr string, userId, platForm int64) error {
	sendTime := time.Now().Unix()
	err := p.publishDataToMq(userId, sendTime, platForm, app.WsCmdKickOut, linkAddr)
	if err != nil {
		zaplog.ZapLog.Errorf("TellKafkaOffline Websocket Send Kafka err  %+v\n", err)
		return err
	}
	return nil
}
func (p *WebSocketHandler) ProcessDataToSend(data []byte) ([]byte, error) {
	var dataInfo mqMsg.WsMessage
	if err := json.Unmarshal(data, &dataInfo); err != nil {
		zaplog.ZapLog.Errorf("json parse err(%+v) ", err)
		return nil, err
	}
	messageIdStr := dataInfo.MessageId
	if messageIdStr == "" {
		messageIdStr = strconv.FormatInt(idMaker.GenerateId(), 10)
	}
	sendToWeb := &app.WsMsg{
		Cmd:     dataInfo.Cmd,
		MsgId:   messageIdStr,
		MsgTime: dataInfo.SendTime,
		Data:    dataInfo.Data,
	}
	webBytes, err := json.Marshal(sendToWeb)
	if err != nil {
		zaplog.ZapLog.Errorf("json marshal err(%+v)", err)
		return nil, err
	}
	return webBytes, nil
}
