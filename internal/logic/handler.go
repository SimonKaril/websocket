package logic

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"git.168tzi.com/cash/common/idMaker"
	"git.168tzi.com/cash/common/protocol/app"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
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

// "webOnline": 1,  "h5Online": 2,"iosOnline":3,"androidOnline": 4,"admin":5
func getTerminalCode(terminalType string) (int64, error) {
	terminalMappings := map[string]int64{
		"webOnline":     int64(users.Platform_Web),
		"h5Online":      int64(users.Platform_H5),
		"iosOnline":     int64(users.Platform_IOS),
		"androidOnline": int64(users.Platform_Android),
	}

	code, ok := terminalMappings[terminalType]
	if !ok {
		return 0, fmt.Errorf("unknown terminal type: %s", terminalType)
	}

	return code, nil
}
func ManageConnection(wsConn *websocket.Conn, ctx context.Context, wh *WebSocketHandler, r *http.Request) {
	connMg := wh.Mg
	defer func() {
		wsConn.Close()
		tmp := ctx.Value("userId")
		if tmp != nil {
			userId := tmp.(int64)
			logx.WithContext(ctx).Errorf("DeleteConn%v manage user connection tmp(%+v), userId(%v)", userId, tmp, userId)
			connMg.DeleteConn(userId)
			err := wh.DeleteRedisConn(ctx, userId)
			if err != nil {
				logx.WithContext(ctx).Errorf("connect close,  delete conn err(%+v), userId(%v)", err, userId)
			} else {
				logx.WithContext(ctx).Infof("connect close,  success to delete conn, userId(%v)", userId)
			}
			wh.Mg.sendOfflineTimeToMq(userId)
		}
	}()
	platForm := r.URL.Query().Get("Platform")
	platFormInt, err := getTerminalCode(platForm)
	connId := idMaker.GenerateId()
	userType := int32(users.UserType_UserTypeMember)
	if err != nil {
		logx.Errorf("received:PlatForm type unknown  %v\n", err)
		return
	}
	for {
		select {
		case <-ctx.Done():
			// 如果context被取消，则关闭连接
			logx.Errorf("Connection closed due to context cancellation, connId(%v)", connId)
			return
		default:
			traceCtx := trace.RecreateTraceContext(context.Background(), trace.Params{})
			userid, err := getUserId(traceCtx, wh, r)
			if err != nil {
				logx.WithContext(traceCtx).Errorf("get user id err(%+v)", err)
				return
			}
			// 处理WebSocket消息
			mt, message, err := wsConn.ReadMessage()
			if err != nil {
				logx.WithContext(traceCtx).Errorf("Error reading userid(%v) err(%v) localAddr(%v) remoteAddr(%v)", userid, err, wsConn.LocalAddr().String(), wsConn.RemoteAddr().String())
				return
			}
			webMessage := app.WsMsg{}
			err = json.Unmarshal(message, &webMessage)
			if err != nil {
				logx.WithContext(traceCtx).Errorf("Error Unmarshal  message(%+v), err(%v),  userid(%v)", message, err, userid)
				return
			}
			logx.WithContext(traceCtx).Debugf("Received message: %+v, userid(%v)\n", webMessage, userid)
			userId := int64(0)
			tmp := ctx.Value("userId")
			if tmp != nil {
				userId = tmp.(int64)
			}
			linkAddr := fmt.Sprintf("%s-%s", wsConn.RemoteAddr().String(), wsConn.LocalAddr().String())

			// 第一次合法性验证
			if userId == 0 {
				tokenString := r.Header.Get("Authorization")
				//支持websocket 通过url参数获取认证头
				if tokenString == "" {
					tokenString = r.URL.Query().Get("Authorization")
				}
				jwtInfo, err := wh.GetClaimInfo(traceCtx, tokenString)
				if err != nil {
					logx.WithContext(traceCtx).Errorf("GetClaimInfo err(%+v) token(%s)", err, tokenString)
					_ = wsConn.Close()
					return
				}
				userId = jwtInfo.UserId
				userType = jwtInfo.UserType
				ctx = context.WithValue(ctx, "userId", userId)

				if userType <= int32(users.UserType_UserTypeMember) {
					// 如果是会员或者游客,则需要剔除之前的连接
					connInfo, _ := wh.GetRedisConn(traceCtx, userId)
					if connInfo != nil {
						conn, _ := connMg.GetConn(userId)
						if conn != nil {
							sendToWeb := &app.WsMsg{
								Cmd:     app.WsCmdKickOut,
								MsgId:   connInfo.MessageId,
								MsgTime: time.Now().Unix(),
								Data:    nil,
							}
							sendToWebBytes, _ := json.Marshal(sendToWeb)
							err = conn.WriteMessage(websocket.TextMessage, sendToWebBytes)
							if err != nil {
								logx.WithContext(traceCtx).Errorf("Websocket fail to write message err(%+v), sendToWeb(%+v), userId(%v)", err, sendToWeb, userId)
							} else {
								logx.WithContext(traceCtx).Infof("Websocket success to write message err(%+v), sendToWeb(%+v), userId(%v)", err, sendToWeb, userId)
							}
							_ = conn.Close()
							logx.WithContext(traceCtx).Infof("Authorization Check DeleteConn%v userId(%v), userType(%v)", userId, userId, userType)
							connMg.DeleteConn(userId)
							resp, err := users.NewUsersClient(UserClient.Conn()).Logout(ctx, &users.LogoutRequest{UserId: userId, CompanyId: jwtInfo.CompanyId, LogoutType: 4})
							if err != nil {
								logx.WithContext(traceCtx).Errorf("Logout err(%+v) userId(%v)", err, userId)
								return
							}
							if resp.Code != svcErr.Success {
								logx.WithContext(traceCtx).Errorf("Logout err(%+v) userId(%v)", resp.Message, userId)
								return
							}
						} else {
							// 之前连接在其他服务,通知其他服务
							_ = wh.TellKafkaOffline(traceCtx, connInfo.Data.(string), userId, platFormInt)
						}
					}
					// 将WebSocket连接添加到连接映射中
					connMg.AddConn(userId, wsConn)
					// 将接收到的数据存入redis
					if err = wh.SetRedisConn(traceCtx, linkAddr, message, userId, platFormInt); err != nil {
						logx.WithContext(traceCtx).Errorf("Set userId to redis is error  %+v", userId)
						return
					}
				} else {
					// B端用户
					kickConns := wh.adminMng.AddConn(userId, connId, tokenString, jwtInfo.UserType, wsConn)
					// 剔除老链接
					if len(kickConns) > 0 {
						sendToWeb := &app.WsMsg{
							Cmd:     app.WsCmdKickOut,
							MsgTime: time.Now().Unix(),
							Data:    "kick out",
						}
						sendToWebBytes, _ := json.Marshal(sendToWeb)
						for _, conn := range kickConns {
							_ = conn.WriteMessage(websocket.TextMessage, sendToWebBytes)
							_ = conn.Close()
						}
					}
					// 写状态到redis
					if err = wh.SetRedisConn(traceCtx, linkAddr, message, userId, platFormInt); err != nil {
						logx.WithContext(traceCtx).Errorf("Set userId to redis is error  %+v", userId)
					}
				}
			}

			// 心跳回应
			if webMessage.Cmd == app.WsCmdHeartBeat {
				messageInfo := fmt.Sprintf("Heartbeat comes from %d", userId)
				messageIdStr := strconv.FormatInt(idMaker.GenerateId(), 10)
				sendToWeb := &app.WsMsg{
					Cmd:     app.WsCmdHeartBeat,
					MsgId:   messageIdStr,
					MsgTime: time.Now().Unix(),
					Data:    messageInfo,
				}
				sendToWebBytes, _ := json.Marshal(sendToWeb)
				if userType <= int32(users.UserType_UserTypeMember) {
					err = wsConn.WriteMessage(mt, sendToWebBytes)
					if err != nil {
						// 关闭并删除链路
						logx.WithContext(traceCtx).Infof("HeartBeat DeleteConn%v Member err(%v) mt(%v) userId(%v) sendToWeb(%+v)", userId, err, mt, userId, sendToWeb)
						_ = wsConn.Close()
						connMg.DeleteConn(userId)
						err = wh.DeleteRedisConn(traceCtx, userId)
						if err != nil {
							logx.WithContext(traceCtx).Errorf("Heartbeat delete redis conn error(%+v), sendToWeb(%+v), userId(%v)", err, sendToWeb, userId)
						}
						logx.WithContext(traceCtx).Infof("Heartbeat DeleteConn%v userId(%v) sendToWeb(%+v)", userId, userId, sendToWeb)
						break
					}
					// 将接收到的数据存入redis,其他位置登录时剔出链接
					if err = wh.SetRedisConn(traceCtx, linkAddr, message, userId, platFormInt); err != nil {
						logx.WithContext(traceCtx).Errorf("Heartbeat Set userId to redis is error userId(%v) sendToWeb(%+v)\n", userId, sendToWeb)
						return
					}
					wh.Mg.ConnExtendLife(userId)
				} else {
					// B端用户
					err = wsConn.WriteMessage(mt, sendToWebBytes)
					if err != nil {
						logx.WithContext(traceCtx).Errorf("HeartBeat DeleteConn%v err(%v) mt(%v) userId(%v) sendToWeb(%+v)", userId, err, mt, userId, sendToWeb)
						if !wh.adminMng.DeleteConn(userId, connId) {
							_ = wsConn.Close()
						}
						break
					}
					wh.adminMng.ConnExtendLife(userId, connId)
					// 为redis里面的状态更新时间
					if err = wh.SetRedisConn(traceCtx, linkAddr, message, userId, platFormInt); err != nil {
						logx.WithContext(traceCtx).Errorf("Heartbeat Set userId to redis is error %d", userId)
					}
				}
			} else { // todo 其他消息处理
				logx.WithContext(traceCtx).Infof("Unknown message, webMessage: %v", webMessage)
			}
		}
	}
}

func getUserId(traceCtx context.Context, wh *WebSocketHandler, r *http.Request) (int64, error) {
	tokenString := r.Header.Get("Authorization")
	//支持websocket 通过url参数获取认证头
	if tokenString == "" {
		tokenString = r.URL.Query().Get("Authorization")
	}
	jwtInfo, err := wh.GetClaimInfo(traceCtx, tokenString)
	if err != nil {
		logx.WithContext(traceCtx).Errorf("GetClaimInfo err(%+v) token(%s)", err, tokenString)
		return 0, err
	}
	return jwtInfo.UserId, nil
}
