package logic

import (
	"context"
	"encoding/json"
	"fmt"
	"git.168tzi.com/cash/common/svcErr"
	"strconv"
	"time"

	"git.168tzi.com/cash/common/idMaker"
	"git.168tzi.com/cash/common/protocol/app"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/websocket/internal/config"
	"github.com/gorilla/websocket"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/zrpc"
)

var UserClient zrpc.Client

func InitUserClient(c *config.Config) {
	userClient, err := zrpc.NewClient(c.UsersRpc)
	if err != nil {
		logx.Errorf("users create err(%+v)", err)
		panic(0)
	}
	UserClient = userClient
}

type UserWsInfo struct {
	UserId      int64  `json:"userId"`
	UserType    int32  `json:"userType"`
	CompanyId   int64  `json:"companyId"`
	ConnId      int64  `json:"connId"`
	PlatFromInt int32  `json:"platFormInt"`
	LinkAddr    string `json:"linkAddr"`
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

func (p *UserWsInfo) closeConnection(wsConn *websocket.Conn, ctx context.Context, wh *WebSocketHandler) {
	if p.UserId <= 0 {
		_ = wsConn.Close()
		return
	}
	if p.UserType <= int32(users.UserType_UserTypeMember) { // C端用户
		_ = wsConn.Close()
		// 删除连接
		wh.Mg.DeleteConn(p.UserId)
		if err := wh.DeleteRedisConn(ctx, p.UserId); err != nil {
			logx.WithContext(ctx).Errorf("connect close, delete conn err(%+v), userId(%v)", err, p.UserId)
		} else {
			logx.WithContext(ctx).Infof("connect close, success to delete conn, userId(%v)", p.UserId)
		}
	} else { // B端用户
		if !wh.adminMng.DeleteConn(p.UserId, p.ConnId) {
			_ = wsConn.Close()
		}
	}
	// 发送下线时间到消息队列
	_ = wh.Mg.sendOfflineTimeToMq(p.UserId)
}

func (p *UserWsInfo) handleWebSocketMessage(wsConn *websocket.Conn, wh *WebSocketHandler) error {
	traceCtx := trace.RecreateTraceContext(context.Background(), trace.Params{})
	// 读取 WebSocket 消息
	mt, message, err := wsConn.ReadMessage()
	if err != nil {
		logx.WithContext(traceCtx).Errorf("Error reading userid(%v) err(%v) localAddr(%v) remoteAddr(%v)", p.UserId, err, wsConn.LocalAddr().String(), wsConn.RemoteAddr().String())
		return err
	}
	// 解析 WebSocket 消息
	var wsMsg app.WsMsg
	if err := json.Unmarshal(message, &wsMsg); err != nil {
		logx.WithContext(traceCtx).Errorf("Unmarshal wsMsg error(%+v), userId(%v), message(%s)", err, p.UserId, string(message))
		return fmt.Errorf("invalid websocket message")
	}
	// 用户未登录状态
	if p.UserId <= 0 {
		if wsMsg.Cmd == app.WsCmdAuthorization {
			// 处理授权消息
			if err = p.handleAuthorization(traceCtx, wsConn, wh, message, mt); err != nil {
				logx.WithContext(traceCtx).Errorf("handleAuthorization error(%+v), userId(%v), wsMsg(%+v)", err, p.UserId, &wsMsg)
				return err
			}
			// 处理 WebSocket 链接
			_ = p.wsLinkHandler(traceCtx, wsConn, wh)
		} else {
			logx.WithContext(traceCtx).Errorf("userId is not valid, wsMsg(%+v)", &wsMsg)
			return fmt.Errorf("invalid websocket link")
		}
	} else {
		if err := p.processWebSocketMessage(traceCtx, wsConn, wh, &wsMsg, message, mt); err != nil {
			logx.WithContext(traceCtx).Errorf("processWebSocketMessage error(%+v), userId(%v), wsMsg(%+v)", err, p.UserId, &wsMsg)
			return err
		}
	}
	return nil
}

// 管理B端用户和C端用户的WebSocket连接
func (p *UserWsInfo) wsLinkHandler(ctx context.Context, wsConn *websocket.Conn, wh *WebSocketHandler) error {
	connMg := wh.Mg
	if p.UserType <= int32(users.UserType_UserTypeMember) {
		// C端用户
		logx.WithContext(ctx).Infof("C端用户连接, userId(%v), connId(%v)", p.UserId, p.ConnId)
		// 获取当前用户在本服务的老连接
		conn, _ := connMg.GetConn(p.UserId)
		if conn != nil {
			sendMsg := app.WsMsg{
				Cmd:     app.WsCmdKickOut,
				MsgId:   strconv.FormatInt(idMaker.GenerateId(), 10),
				MsgTime: time.Now().Unix(),
			}
			sendData, _ := json.Marshal(sendMsg)
			if err := conn.WriteMessage(websocket.TextMessage, sendData); err != nil {
				logx.WithContext(ctx).Errorf("Websocket fail to write message err(%+v), sendToWeb(%+v), userId(%v)", err, sendMsg, p.UserId)
			}
			_ = conn.Close()
			connMg.DeleteConn(p.UserId)
			// 用户下线通知到users服务
			go func() {
				resp, err := users.NewUsersClient(UserClient.Conn()).Logout(ctx, &users.LogoutRequest{
					UserId:     p.UserId,
					CompanyId:  p.CompanyId,
					LogoutType: 4,
				})
				if err != nil || resp.Code != svcErr.Success {
					logx.WithContext(ctx).Errorf("user Logout err(%+v), resp(%+v) userId(%v)", err, resp, p.UserId)
				}
			}()
		}
		// 将WebSocket连接添加到连接映射中
		connMg.AddConn(p.UserId, wsConn)

		// 通知其他服务让该老连接下线
		connInfo, _ := wh.GetRedisConn(ctx, p.UserId)
		if connInfo != nil {
			// 之前连接在其他服务,通知其他服务
			_ = wh.TellKafkaOffline(ctx, connInfo.LinkAddr, p.UserId, int64(p.PlatFromInt))
		}

		// 将接收到的数据存入redis
		if err := wh.SetRedisConn(ctx, p.LinkAddr, p.UserId, p.PlatFromInt, p.UserType); err != nil {
			logx.WithContext(ctx).Errorf("Set userId to redis is error  %+v", p.UserId)
		}
	} else {
		// B端用户
		logx.WithContext(ctx).Infof("B端用户连接, userId(%v), connId(%v)", p.UserId, p.ConnId)
		kickConns := wh.adminMng.AddConn(p.UserId, p.ConnId, p.LinkAddr, p.UserType, wsConn)
		// 写状态到redis
		if err := wh.SetRedisConn(ctx, p.LinkAddr, p.UserId, p.PlatFromInt, p.UserType); err != nil {
			logx.WithContext(ctx).Errorf("Set userId to redis is error  %+v", p.UserId)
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
			}
		}
	}
	return nil
}

func (p *UserWsInfo) processWebSocketMessage(ctx context.Context, wsConn *websocket.Conn, wh *WebSocketHandler, wsMsg *app.WsMsg, msg []byte, mt int) error {
	switch wsMsg.Cmd {
	case app.WsCmdAuthorization: // 处理授权命令
		return p.handleAuthorization(ctx, wsConn, wh, msg, mt)
	case app.WsCmdHeartBeat:
		return p.handleHeartbeat(ctx, wsConn, wh, wsMsg, mt)
	default:
		logx.WithContext(ctx).Infof("Unknown message, wsMsg: %v", wsMsg)
		return nil
	}
}

func (p *UserWsInfo) handleAuthorization(ctx context.Context, wsConn *websocket.Conn, wh *WebSocketHandler, msg []byte, mt int) error {
	authMsg := &app.WsAuthorizationMsg{}
	wsMsg := app.WsMsg{
		Data: authMsg,
	}
	_ = json.Unmarshal(msg, &wsMsg)
	if authMsg.AuthToken == "" {
		logx.WithContext(ctx).Errorf("authorization message is invalid, wsMsg(%+v)", wsMsg)
		return fmt.Errorf("authorization message is invalid")
	}
	p.PlatFromInt = getTerminalCode(authMsg.Platform)
	tokenString := authMsg.AuthToken
	jwtInfo, err := wh.GetClaimInfo(ctx, tokenString)
	if err != nil {
		logx.WithContext(ctx).Errorf("GetClaimInfo err(%+v) token(%s)", err, tokenString)
		return err
	}
	p.UserId = jwtInfo.UserId
	p.UserType = jwtInfo.UserType
	p.CompanyId = jwtInfo.CompanyId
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
		logx.WithContext(ctx).Errorf("Authorization WriteMessage err(%v) mt(%v) userId(%v) sendToWeb(%+v)", err, mt, p.UserId, sendMsg)
		return err
	}
	return nil
}

func (p *UserWsInfo) handleHeartbeat(ctx context.Context, wsConn *websocket.Conn, wh *WebSocketHandler, wsMsg *app.WsMsg, mt int) error {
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
		logx.WithContext(ctx).Errorf("Heartbeat WriteMessage err(%v) mt(%v) userId(%v) sendToWeb(%+v)", err, mt, p.UserId, sendMsg)
		return err
	}
	// 更新连接状态
	if p.UserType <= int32(users.UserType_UserTypeMember) {
		wh.Mg.ConnExtendLife(p.UserId)
	} else {
		wh.adminMng.ConnExtendLife(p.UserId, p.ConnId)
	}

	if err := wh.SetRedisConn(ctx, p.LinkAddr, p.UserId, p.PlatFromInt, p.UserType); err != nil {
		logx.WithContext(ctx).Errorf("SetRedisConn err(%+v) userId(%v) platFromInt(%v) userType(%v)", err, p.UserId, p.PlatFromInt, p.UserType)
	}
	return nil
}

func ManageConnection(wsConn *websocket.Conn, ctx context.Context, wh *WebSocketHandler) {
	connId := idMaker.GenerateId()
	linkAddr := fmt.Sprintf("%s-%s", wsConn.RemoteAddr().String(), wsConn.LocalAddr().String())
	userWsInfo := &UserWsInfo{
		ConnId:   connId,
		LinkAddr: linkAddr,
	}
	defer userWsInfo.closeConnection(wsConn, ctx, wh)
	for {
		select {
		case <-ctx.Done():
			logx.Errorf("Connection closed due to context cancellation, connId(%v)", connId)
			return
		default:
			if err := userWsInfo.handleWebSocketMessage(wsConn, wh); err != nil {
				logx.Errorf("Error handling WebSocket message: %v", err)
				return
			}
		}
	}
}
