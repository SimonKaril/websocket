package logic

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pkg/errors"
	"github.com/zeromicro/go-zero/core/logx"

	"git.168tzi.com/cash/common/idMaker"
	"git.168tzi.com/cash/common/plugin/mq/broker"
	"git.168tzi.com/cash/common/plugin/mq/kafka"
	"git.168tzi.com/cash/common/protocol/app"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/common/utils"
	"git.168tzi.com/cash/websocket/base"
	"git.168tzi.com/cash/websocket/internal/dao/cache"
)

type UserWsInfo struct {
	userId      int64
	userType    int32
	companyId   int64
	connId      int64
	platFromInt int32
	linkAddr    string
	JwtToken    string

	connMg      *ConnMg
	adminMng    *AdminConnManager
	connCache   cache.UserConnCache
	bk          broker.Broker
	analyticsBk broker.Broker
}

// "Web": 1,  "H5": 2,"IOS":3,"Android": 4,"admin":5
func getTerminalCode(terminalType string) int32 {
	terminalMappings := map[string]int32{
		"Web":     int32(users.Platform_Web),
		"H5":      int32(users.Platform_H5),
		"IOS":     int32(users.Platform_IOS),
		"Android": int32(users.Platform_Android),
	}

	code, ok := terminalMappings[terminalType]
	if !ok {
		code = int32(users.Platform_Web) // 默认使用 Web 平台
	}

	return code
}

func (p *UserWsInfo) closeConnection(ctx context.Context,
	wsConn *websocket.Conn, adminMng *AdminConnManager, connMg *ConnMg, connCache cache.UserConnCache) {
	if p.userId <= 0 {
		_ = wsConn.Close()
		return
	}
	if p.userType <= int32(users.UserType_UserTypeMember) { // C端用户
		_ = wsConn.Close()
		// 删除连接
		connMg.DeleteConn(ctx, p.userId)
		if err := connCache.DeleteRedisConn(ctx, p.userId, p.companyId); err != nil {
			logx.WithContext(ctx).Errorf("connect close, delete conn err(%+v), userId(%v)", err, p.userId)
		} else {
			logx.WithContext(ctx).Infof("connect close, success to delete conn, userId(%v)", p.userId)
		}
	} else { // B端用户
		if !adminMng.DeleteConn(ctx, p.userId, p.connId) {
			_ = wsConn.Close()
		}
	}
	// 发送下线时间到消息队列
	_ = connMg.sendOfflineTimeToMq(p.userId)
	// 踢下线
	// KickOutUserOnline(ctx, p.userId)
}

func (p *UserWsInfo) handleWebSocketMessage(wsConn *websocket.Conn) error {
	traceId := utils.GetUUID()
	traceCtx := base.NewLogCtx(traceId)
	// 读取 WebSocket 消息
	mt, message, err := wsConn.ReadMessage()
	if err != nil {
		logx.WithContext(traceCtx).Errorf("Error reading userid(%v) err(%v) localAddr(%v) remoteAddr(%v)", p.userId, err, wsConn.LocalAddr().String(), wsConn.RemoteAddr().String())
		return err
	}
	// 解析 WebSocket 消息
	var wsMsg app.WsMsg
	if err := json.Unmarshal(message, &wsMsg); err != nil {
		logx.WithContext(traceCtx).Errorf("Unmarshal wsMsg error(%+v), userId(%v), message(%s)", err, p.userId, string(message))
		return fmt.Errorf("invalid websocket message")
	}
	// 用户未登录状态
	if p.userId <= 0 {
		if wsMsg.Cmd == app.WsCmdAuthorization {
			// 处理授权消息
			wsMsgAuth := &app.WsAuthorizationMsg{}
			if wsMsgAuth, err = p.handleAuthorization(traceCtx, wsConn, message, mt); err != nil {
				logx.WithContext(traceCtx).Errorf("handleAuthorization error(%+v), userId(%v), wsMsg(%+v)", err, p.userId, &wsMsg)
				return err
			}
			logx.WithContext(traceCtx).Infof("handleAuthorization wsMsgAuth, wsMsgAuth: %+v", wsMsgAuth)
			// 处理 WebSocket 链接
			_ = p.wsLinkHandler(traceCtx, wsConn, wsMsgAuth, traceId)
		} else {
			logx.WithContext(traceCtx).Errorf("userId is not valid, wsMsg(%+v)", &wsMsg)
			return fmt.Errorf("invalid websocket link")
		}
	} else {
		if err := p.processWebSocketMessage(traceCtx, wsConn, &wsMsg, message, mt); err != nil {
			logx.WithContext(traceCtx).Errorf("processWebSocketMessage error(%+v), userId(%v), wsMsg(%+v)", err, p.userId, &wsMsg)
			return err
		}
	}
	return nil
}

// 管理B端用户和C端用户的WebSocket连接
func (p *UserWsInfo) wsLinkHandler(ctx context.Context, wsConn *websocket.Conn, wsMsgAuth *app.WsAuthorizationMsg, traceId string) error {
	if p.userType <= int32(users.UserType_UserTypeMember) {
		// C端用户
		logx.WithContext(ctx).Infof("C端用户连接, userId(%v), connId(%v)", p.userId, p.connId)
		// 获取当前用户在本服务的老连接
		conn, _ := p.connMg.GetConn(p.userId)
		if conn != nil {
			sendMsg := app.WsMsg{
				Cmd:     app.WsCmdKickOut,
				MsgId:   strconv.FormatInt(idMaker.GenerateId(), 10),
				MsgTime: time.Now().Unix(),
			}
			sendData, _ := json.Marshal(sendMsg)
			if err := conn.WriteMessage(websocket.TextMessage, sendData); err != nil {
				logx.WithContext(ctx).Errorf("wsLinkHandler Websocket fail to write message err(%+v), sendToWeb(%+v), userId(%v)", err, sendMsg, p.userId)
			}
			logx.WithContext(ctx).Infof("wsLinkHandler kickout user, userId: %v, sendMsg: %+v", p.userId, sendMsg)
			_ = conn.Close()
			p.connMg.DeleteConn(ctx, p.userId)
			// 用户下线通知到users服务
			go func() {
				resp, err := GetUserRpcClient().Logout(ctx, &users.LogoutRequest{
					UserId:     p.userId,
					CompanyId:  p.companyId,
					LogoutType: 4,
				})
				if err != nil || resp.Code != svcErr.Success {
					logx.WithContext(ctx).Errorf("user Logout err(%+v), resp(%+v) userId(%v)", err, resp, p.userId)
				}
			}()
		}
		// 将WebSocket连接添加到连接映射中
		p.connMg.AddConn(p.userId, wsConn)

		// 通知其他服务让该老连接下线
		connInfo, _ := p.connCache.GetRedisConn(ctx, p.userId)
		if connInfo != nil {
			// 之前连接在其他服务,通知其他服务
			//
			_ = p.otherSeverKickoutUser(ctx, p.bk, traceId)
		}

		// 将接收到的数据存入redis
		if err := p.connCache.SetRedisConn(ctx, p.linkAddr, p.userId, p.platFromInt, p.userType, p.companyId); err != nil {
			logx.WithContext(ctx).Errorf("Set userId to redis is error  %+v", p.userId)
		}
	} else {
		// B端用户
		logx.WithContext(ctx).Infof("B端用户连接, userId(%v), connId(%v)", p.userId, p.connId)
		kickConns := p.adminMng.AddConn(p.userId, p.connId, wsMsgAuth.AuthToken, p.userType, wsConn)
		// 写状态到redis
		if err := p.connCache.SetRedisConn(ctx, p.linkAddr, p.userId, p.platFromInt, p.userType, p.companyId); err != nil {
			logx.WithContext(ctx).Errorf("Set userId to redis is error  %+v", p.userId)
		}
		// 剔除老链接
		if len(kickConns) > 0 {
			sendMsg := app.WsMsg{
				Cmd:     app.WsCmdKickOut,
				MsgId:   strconv.FormatInt(idMaker.GenerateId(), 10),
				MsgTime: time.Now().Unix(),
			}
			sendData, _ := json.Marshal(sendMsg)
			for _, conn := range kickConns {
				_ = conn.WriteMessage(websocket.TextMessage, sendData)
				_ = conn.Close()
				logx.WithContext(ctx).Infof("wsLinkHandler close conn and kickout user, userId: %v, conn: %v", p.userId, conn.RemoteAddr())
			}
		}
	}
	return nil
}

func (p *UserWsInfo) otherSeverKickoutUser(ctx context.Context, bk broker.Broker, traceId string) error {
	msg := base.KickoutUserOtherLink{
		UserId:   p.userId,
		UserType: p.userType,
		LinkAddr: p.linkAddr,
		MsgTime:  time.Now().UnixMilli(),
		TraceId:  traceId,
	}
	shardKey := strconv.FormatInt(msg.UserId, 10)
	msgData, _ := json.Marshal(msg)
	err := bk.Publish(base.TopicKickoutUserLink, kafka.NewShardMessage(
		shardKey,
		map[string]string{"header": "kickoutMsg"},
		msgData,
	))
	if err != nil {
		logx.WithContext(ctx).Errorf("otherSeverKickoutUser Websocket Send Kafka err  %+v\n", err)
		return err
	}
	return nil
}

func (p *UserWsInfo) processWebSocketMessage(ctx context.Context, wsConn *websocket.Conn, wsMsg *app.WsMsg, msg []byte, mt int) error {
	switch wsMsg.Cmd {
	case app.WsCmdAuthorization: // 处理授权命令
		_, err := p.handleAuthorization(ctx, wsConn, msg, mt)
		return err
	case app.WsCmdHeartBeat:
		return p.handleHeartbeat(ctx, wsConn, wsMsg, mt)
	case app.WsCmdUserPageEvent:
		return p.handleUserEvent(ctx, wsMsg)
	default:
		logx.WithContext(ctx).Infof("Unknown message, wsMsg: %v", wsMsg)
		return nil
	}
}

func (p *UserWsInfo) handleAuthorization(ctx context.Context, wsConn *websocket.Conn, msg []byte, mt int) (*app.WsAuthorizationMsg, error) {
	authMsg := &app.WsAuthorizationMsg{}
	wsMsg := app.WsMsg{
		Data: authMsg,
	}
	_ = json.Unmarshal(msg, &wsMsg)
	if authMsg.AuthToken == "" {
		logx.WithContext(ctx).Errorf("authorization message is invalid, wsMsg(%+v)", wsMsg)
		return nil, fmt.Errorf("authorization message is invalid")
	}

	logx.WithContext(ctx).Infof("authorization message wsMsg: %+v, authMsg: %+v", wsMsg, authMsg)

	if authMsg.XDomain == "" {
		logx.WithContext(ctx).Errorf("xDomain message is invalid, wsMsg(%+v)", wsMsg)
		return nil, fmt.Errorf("xDomain message is invalid")
	}

	userType, ok := GetUserTypeByDomain(ctx, authMsg.XDomain)
	if !ok {
		logx.WithContext(ctx).Errorf("xDomain auth failed, wsMsg(%+v)", wsMsg)
		return nil, fmt.Errorf("xDomain auth failed")
	}

	p.platFromInt = getTerminalCode(authMsg.Platform)
	tokenString := authMsg.AuthToken
	jwtInfo, err := GetClaimInfo(ctx, tokenString, userType)
	if err != nil || jwtInfo == nil {
		logx.WithContext(ctx).Errorf("GetClaimInfo err(%+v) token(%s) jwtInfo(%v)", err, tokenString, jwtInfo)
		return nil, err
	}
	p.JwtToken = tokenString
	p.userId = jwtInfo.UserId
	p.userType = jwtInfo.UserType
	p.companyId = jwtInfo.CompanyId
	sendMsg := &app.WsMsg{
		Cmd:     app.WsCmdAuthorizationAck,
		MsgId:   strconv.FormatInt(idMaker.GenerateId(), 10),
		MsgTime: time.Now().Unix(),
	}
	if len(wsMsg.MsgId) > 0 {
		sendMsg.MsgId = wsMsg.MsgId // 保持原来的消息ID
	}
	sendData, _ := json.Marshal(sendMsg)
	if err := wsConn.WriteMessage(mt, sendData); err != nil {
		logx.WithContext(ctx).Errorf("Authorization WriteMessage err(%v) mt(%v) userId(%v) sendToWeb(%+v)", err, mt, p.userId, sendMsg)
		return nil, err
	}
	return authMsg, nil
}

func GetClaimInfo(ctx context.Context, tokenString string, userType int32) (*users.JwtCustomInfo, error) {
	if len(tokenString) < len(base.PreToken) {
		return nil, errors.New("Authorization Token is err")
	}
	token := tokenString
	if strings.Contains(token, base.PreToken) {
		token = token[len(base.PreToken):]
	}

	//var req users.VerifyLoginTokenRequest
	rest, err := GetUserRpcClient().VerifyLoginToken(ctx, &users.VerifyLoginTokenRequest{LoginToken: token})
	if err != nil {
		logx.WithContext(ctx).Errorf("VerifyToken user rpc err (%+v) token(%s)", err, token)
		return nil, err
	}
	if rest.BaseResp.Code != svcErr.Success {
		logx.WithContext(ctx).Infof("VerifyToken user rpc resp(%+v) token(%s)", rest, token)
		return nil, errors.New(fmt.Sprintf("%d %s", rest.BaseResp.Code, rest.BaseResp.Message))
	}
	for _, info := range rest.Info {
		if info.UserType != userType {
			continue
		}
		return info, nil
	}

	return nil, nil
}

func (p *UserWsInfo) handleHeartbeat(ctx context.Context, wsConn *websocket.Conn, wsMsg *app.WsMsg, mt int) error {
	// 发送心跳回应消息
	sendMsg := &app.WsMsg{
		Cmd:     app.WsCmdHeartBeatAck,
		MsgTime: time.Now().Unix(),
	}
	if len(wsMsg.MsgId) > 0 {
		sendMsg.MsgId = wsMsg.MsgId // 保持原来的消息ID
	}
	sendData, _ := json.Marshal(sendMsg)
	if err := wsConn.WriteMessage(mt, sendData); err != nil {
		logx.WithContext(ctx).Errorf("Heartbeat WriteMessage err(%v) mt(%v) userId(%v) sendToWeb(%+v)", err, mt, p.userId, sendMsg)
		return err
	}
	// 更新连接状态
	if p.userType <= int32(users.UserType_UserTypeMember) {
		p.connMg.ConnExtendLife(p.userId)
	} else {
		p.adminMng.ConnExtendLife(p.userId, p.connId)
	}

	if err := p.connCache.SetRedisConn(ctx, p.linkAddr, p.userId, p.platFromInt, p.userType, p.companyId); err != nil {
		logx.WithContext(ctx).Errorf("SetRedisConn err(%+v) userId(%v) platFromInt(%v) userType(%v)", err, p.userId, p.platFromInt, p.userType)
	}
	return nil
}

type WsMessageHandler struct {
	userConnCache cache.UserConnCache
	connMg        *ConnMg
	adminMng      *AdminConnManager
	bk            broker.Broker
	analyticsBk   broker.Broker
}

func NewWsMessageHandler(userConnCache cache.UserConnCache, connMg *ConnMg, adminMng *AdminConnManager, bk, analyticsBk broker.Broker) *WsMessageHandler {
	return &WsMessageHandler{
		userConnCache: userConnCache,
		connMg:        connMg,
		adminMng:      adminMng,
		bk:            bk,
		analyticsBk:   analyticsBk,
	}

}

func (p *WsMessageHandler) ManageConnection(ctx context.Context, wsConn *websocket.Conn, remoteAddr string) {
	connId := idMaker.GenerateId()
	linkAddr := fmt.Sprintf("%s-%s", remoteAddr, wsConn.LocalAddr().String())
	userWsInfo := &UserWsInfo{
		connId:      connId,
		linkAddr:    linkAddr,
		connMg:      p.connMg,
		adminMng:    p.adminMng,
		connCache:   p.userConnCache,
		bk:          p.bk,
		analyticsBk: p.analyticsBk,
	}
	defer userWsInfo.closeConnection(ctx, wsConn, p.adminMng, p.connMg, p.userConnCache)
	for {
		select {
		case <-ctx.Done():
			logx.Errorf("Connection closed due to context cancellation, connId(%v)", connId)
			return
		default:
			if err := userWsInfo.handleWebSocketMessage(wsConn); err != nil {
				logx.Errorf("Error handling WebSocket message: %v", err)
				return
			}
		}
	}
}
