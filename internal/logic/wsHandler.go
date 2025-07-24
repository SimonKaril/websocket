package logic

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"git.168tzi.com/cash/common/idMaker"
	"git.168tzi.com/cash/common/mq/mqMsg"
	"git.168tzi.com/cash/common/plugin/mq/broker"
	"git.168tzi.com/cash/common/protocol/app"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/websocket/base"
	"github.com/gorilla/websocket"
	"github.com/pkg/errors"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/stores/redis"
)

type WebSocketHandler struct {
	// 这里可以添加任何您需要的字段，比如数据库连接、配置等
	redisCli *redis.Redis
	Mg       *ConnMg
	adminMng *AdminConnManager
}

func NewWebSocketHandler(rdCli *redis.Redis, mg *ConnMg, adminMng *AdminConnManager) *WebSocketHandler {
	return &WebSocketHandler{
		redisCli: rdCli,
		Mg:       mg,
		adminMng: adminMng,
	}
}

func (p *WebSocketHandler) KafkaHandler(event broker.Event) (err error) {
	defer func() {
		_ = event.Ack() //
	}()

	wsMsg := &mqMsg.WsMessage{}
	if err = json.Unmarshal(event.Message().Body, wsMsg); err != nil {
		logx.Errorf("kafka message Unmarshal err(%v)", err)
		return
	}

	logx.Infof("收到kafka message %+v", wsMsg)
	// wsMsg.To  表示接收者是所有用户，发送给所有用户
	if len(wsMsg.To) == 0 {
		sendToWebBytes, err := p.ProcessDataToSend(context.Background(), event.Message().Body)
		if err != nil {
			logx.Errorf("ProcessDataToSend err(%+v) ", err)
			return err
		}
		p.sendAll(wsMsg, sendToWebBytes)
		return err
	}
	// wsMsg.To 不为nil ，处理用户列表id
	for _, receiveId := range wsMsg.To {
		//本地链接 踢下线直接发送 “kickOut”
		if wsMsg.Cmd == app.WsCmdKickOut {
			sendMsg := &app.WsMsg{
				Cmd:     app.WsCmdKickOut,
				MsgTime: time.Now().Unix(),
			}
			sendData, _ := json.Marshal(sendMsg)
			if wsMsg.Data == nil {
				// C端用户
				if p.Mg.SendMessage(context.Background(), sendData, receiveId) {
					// 清除redis信息.删除mysql 在线状态
					if err := p.DeleteRedisConn(context.Background(), receiveId); err != nil {
						logx.Errorf("Del userId : %d of redis and mysql is err %s \n", wsMsg.To, err)
						return err
					}
				}
				// B端用户
				p.adminMng.SendMessage(context.Background(), sendData, receiveId)
				p.adminMng.DeleteLink(receiveId)
				_ = p.DeleteRedisConn(context.Background(), receiveId)
			} else {
				// C端用户
				conn, _ := p.Mg.GetConn(receiveId)
				if conn != nil {
					// 多条链路，剔除老得线路
					linkAddr := fmt.Sprintf("%s-%s", conn.RemoteAddr().String(), conn.LocalAddr().String())
					if linkAddr == wsMsg.Data {
						if err = conn.WriteMessage(websocket.TextMessage, sendData); err != nil {
							logx.Errorf("WriteMessage failed   %+v", err)
						}
						_ = conn.Close()
						logx.Infof("WebSocketHandler KafkaHandler DeleteConn%v receiveId(%v), linkAddr(%v)", receiveId, receiveId, linkAddr)
						p.Mg.DeleteConn(receiveId)
					}
				}
				// B端用户
				p.adminMng.SendMessage(context.Background(), sendData, receiveId)
				p.adminMng.DeleteLink(receiveId)
			}
		} else {
			// 其他消息
			sendData, err := p.ProcessDataToSend(context.Background(), event.Message().Body)
			if err != nil {
				logx.Errorf("ProcessDataToSend err(%+v), msg: %v", err, string(event.Message().Body))
				return err
			}
			logx.Infof("ProcessDataToSend sendData(%v)", string(sendData))
			p.sendToUserId(wsMsg, sendData, receiveId)
		}
	}
	return nil
}

// 发送消息给所有用户
func (p *WebSocketHandler) sendAll(wsMsg *mqMsg.WsMessage, sendToWebBytes []byte) {
	if len(wsMsg.UserType) == 0 {
		// C端用户
		p.Mg.SendAllConn(context.Background(), sendToWebBytes)
		// B端用户
		p.adminMng.SendAllConn(context.Background(), sendToWebBytes)
	} else {
		if slices.Contains(wsMsg.UserType, int32(users.UserType_UserTypeMember)) {
			// C端用户
			p.Mg.SendAllConn(context.Background(), sendToWebBytes)
		}
		if slices.Contains(wsMsg.UserType, int32(users.UserType_UserTypeAdmin)) ||
			slices.Contains(wsMsg.UserType, int32(users.UserType_UserTypeCompany)) ||
			slices.Contains(wsMsg.UserType, int32(users.UserType_UserTypeAgent)) {
			// B端用户
			p.adminMng.SendAllConn(context.Background(), sendToWebBytes)
		}
	}
}

// 发送消息给指定用户
func (p *WebSocketHandler) sendToUserId(wsMsg *mqMsg.WsMessage, sendData []byte, receiveId int64) {
	if len(wsMsg.UserType) == 0 {
		// C端用户
		p.Mg.SendMessage(context.Background(), sendData, receiveId)
		// B端用户
		p.adminMng.SendMessage(context.Background(), sendData, receiveId)
	} else {
		if slices.Contains(wsMsg.UserType, int32(users.UserType_UserTypeMember)) {
			// C端用户
			p.Mg.SendMessage(context.Background(), sendData, receiveId)
		}
		if slices.Contains(wsMsg.UserType, int32(users.UserType_UserTypeAdmin)) ||
			slices.Contains(wsMsg.UserType, int32(users.UserType_UserTypeCompany)) ||
			slices.Contains(wsMsg.UserType, int32(users.UserType_UserTypeAgent)) {
			// B端用户
			p.adminMng.SendMessage(context.Background(), sendData, receiveId)
		}
	}
}

func (p *WebSocketHandler) GetClaimInfo(ctx context.Context, tokenString string) (*users.JwtCustomInfo, error) {
	if len(tokenString) < len(base.PreToken) {
		return nil, errors.New("Authorization Token is err")
	}
	token := tokenString
	if strings.Contains(token, base.PreToken) {
		token = token[len(base.PreToken):]
	}

	//var req users.VerifyLoginTokenRequest
	rest, err := users.NewUsersClient(UserClient.Conn()).VerifyLoginToken(ctx, &users.VerifyLoginTokenRequest{LoginToken: token})
	if err != nil {
		logx.WithContext(ctx).Errorf("VerifyToken user rpc err (%+v) token(%s)", err, token)
		return nil, err
	}
	if rest.BaseResp.Code != svcErr.Success {
		logx.WithContext(ctx).Infof("VerifyToken user rpc resp(%+v) token(%s)", rest, token)
		return nil, errors.New(fmt.Sprintf("%d %s", rest.BaseResp.Code, rest.BaseResp.Message))
	}
	return rest.Info, nil
}

func (p *WebSocketHandler) SetRedisConn(ctx context.Context, linkAddr string, message []byte, userId, platForm int64) error {
	webMessage := app.WsMsg{}
	err := json.Unmarshal(message, &webMessage)
	if err != nil {
		logx.WithContext(ctx).Errorf("Error reading message(%+v)", err)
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

	score := time.Now().Add(time.Second * base.WsConnectExpireTime).UnixMilli()
	paltformKey := getUserWebSocketOnlineKey(userId, int32(platForm))

	err = p.redisCli.PipelinedCtx(ctx, func(pipeliner redis.Pipeliner) error {
		pipeliner.SetEx(ctx, fmt.Sprintf(base.UserWebSocket, userId), setValue, base.WsConnectExpireTime*time.Second)
		pipeliner.ZAdd(ctx, base.UserWebSocketOnline, redis.Z{
			Score:  float64(score),
			Member: paltformKey,
		})
		_, err = pipeliner.Exec(ctx)
		if err != nil {
			logx.WithContext(ctx).Errorf("SetRedisConn set user info to redis err, err: %+v, "+
				"paltformKey: %v, userId: %v", err, paltformKey, userId)
		}
		return err
	})

	if err != nil {
		logx.WithContext(ctx).Errorf("Set userId to redis is error  %+v\n", userId) //
		return err
	}
	return nil
}

func (p *WebSocketHandler) GetRedisConn(ctx context.Context, userId int64) (*mqMsg.WsMessage, error) {
	data, err := p.redisCli.Get(fmt.Sprintf(base.UserWebSocket, userId))
	if err != nil && !errors.Is(err, redis.Nil) {
		logx.WithContext(ctx).Errorf("Set userId to redis is error  %+v", userId)
		return nil, err
	}
	if len(data) > 0 {
		var connInfo mqMsg.WsMessage
		if err = json.Unmarshal([]byte(data), &connInfo); err != nil {
			logx.WithContext(ctx).Errorf("json parse err(%+v)  %v", err, userId)
			return nil, err
		}
		return &connInfo, nil
	}
	return nil, nil
}

func (p *WebSocketHandler) DeleteRedisConn(ctx context.Context, userId int64) error {
	allPlatform := GetAllPlatforms()
	platformKeys := make([]interface{}, 0, len(allPlatform))
	for _, platform := range allPlatform {
		platformKeys = append(platformKeys, getUserWebSocketOnlineKey(userId, int32(platform)))
	}

	err := p.redisCli.PipelinedCtx(ctx, func(pipeliner redis.Pipeliner) error {
		pipeliner.Del(ctx, fmt.Sprintf(base.UserWebSocket, userId))
		pipeliner.ZRem(ctx, base.UserWebSocketOnline, platformKeys...)
		_, err := pipeliner.Exec(ctx)
		return err
	})
	if err != nil {
		logx.WithContext(ctx).Errorf("delete userId to redis is error  %+v\n", userId) //
		return err
	}
	return nil
}

func (p *WebSocketHandler) TellKafkaOffline(ctx context.Context, linkAddr string, userId, platForm int64) error {
	sendTime := time.Now().Unix()
	err := p.Mg.publishDataToMq(userId, sendTime, platForm, app.WsCmdKickOut, linkAddr)
	if err != nil {
		logx.WithContext(ctx).Errorf("TellKafkaOffline Websocket Send Kafka err  %+v\n", err)
		return err
	}
	return nil
}
func (p *WebSocketHandler) ProcessDataToSend(ctx context.Context, data []byte) ([]byte, error) {
	var dataInfo mqMsg.WsMessage
	if err := json.Unmarshal(data, &dataInfo); err != nil {
		logx.WithContext(ctx).Errorf("json parse err(%+v) ", err)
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
		logx.WithContext(ctx).Errorf("json marshal err(%+v)", err)
		return nil, err
	}
	return webBytes, nil
}
