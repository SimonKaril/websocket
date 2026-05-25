package logic

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"git.168tzi.com/cash/common/idMaker"
	"git.168tzi.com/cash/common/mq/mqMsg"
	"git.168tzi.com/cash/common/plugin/mq/broker"
	"git.168tzi.com/cash/common/plugin/mq/kafka"
	"git.168tzi.com/cash/common/protocol/app"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/websocket/base"
	"git.168tzi.com/cash/websocket/base/sse"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/stores/redis"
)

type SSEHandler struct {
	// 这里可以添加任何您需要的字段，比如数据库连接、配置等
	redisCli *redis.Redis
	kafka    broker.Broker
	Server   *sse.Server
}

type SseGameOpenBetsRequest struct {
	GameName []string `json:"game_name"`
}

func VerifyLoginToken(ctx context.Context, tokenString string, userType int32) (int64, error) {
	if len(tokenString) < len(base.PreToken) {
		return 0, errors.New("Authorization Token is err")
	}
	token := tokenString
	if strings.Contains(token, base.PreToken) {
		token = token[len(base.PreToken):]
	}

	//var req users.VerifyLoginTokenRequest
	rest, err := GetUserRpcClient().VerifyLoginToken(ctx, &users.VerifyLoginTokenRequest{LoginToken: token})
	if err != nil {
		logx.WithContext(ctx).Errorf("VerifyToken user rpc err (%+v)", err)
		return 0, err
	}
	if rest.BaseResp.Code != svcErr.Success {
		logx.WithContext(ctx).Infof("VerifyToken user rpc resp(%+v) token(%s)", rest, token)
		return 0, errors.New(fmt.Sprintf("%d %s", rest.BaseResp.Code, rest.BaseResp.Message))
	}
	for _, info := range rest.Info {
		if info == nil || info.UserType != userType {
			continue
		}
		if info.UserType == userType {
			return info.UserId, nil
		}
	}
	return 0, nil
}

func onRegister(stream *sse.Stream, sub *sse.Subscriber) {
	if stream == nil || sub == nil {
		return
	}
	clientData := sub.URL.Query().Get("data")
	logx.Infof("clientData: %s\n", clientData)

	ctx := sub.Ctx
	// Check User Token
	userId := int64(0)
	tmp := sub.Ctx.Value("userId")
	if tmp != nil {
		userId = tmp.(int64)
	}

	xDomainInter := sub.Ctx.Value("xDomain")
	domain := ""
	if xDomainInter != nil {
		domain = xDomainInter.(string)
	}

	userType, ok := GetUserTypeByDomain(ctx, domain)
	if !ok {
		logx.WithContext(sub.Request.Context()).Errorf("SSE onRegister fail to get user type by domain, userId: %v, ok: %v", userId, ok)
		sub.Close()
		return
	}

	tokenString := sub.Request.Header.Get("Authorization")
	//  通过url参数获取认证头
	if tokenString == "" {
		tokenString = sub.URL.Query().Get("Authorization")
	}
	userId, err := VerifyLoginToken(ctx, tokenString, userType)
	if err != nil || userId == 0 {
		logx.Errorf("SSE onRegister received:ParserToken is error(%+v) tokenString(%+v) userId(%+v)\n", err, tokenString, userId)
		sub.Close()
		return
	}
	ctx = context.WithValue(ctx, "userId", userId)

	userIp := GetRealUserIP(sub.Request)
	logx.Infof("SSE onRegister userId(%+v) UserIp(%+v) Path(%s)", userId, userIp, sub.URL.Path)

	sub.UserIp = userIp
	sub.UserId = userId

	linkAddr := fmt.Sprintf("%s-%d-%s", stream.ID, userId, userIp)
	messageIdStr := strconv.FormatInt(idMaker.GenerateId(), 10)

	sseMsg, _ := SseGetRedisConn(sub.RedisCli, userId, stream.ID)
	logx.Infof("SseGetRedisConn sseMsg(%+v)", sseMsg)

	if sseMsg != nil {
		// 获取本地的 subscriber
		count := stream.GetSubscriberCount()
		logx.Infof("SseGetRedisConn CMD(%s) subCount(%d)", app.SseCmdGameOpenBets, count)

		isClosed := false
		for i := 0; i < count; i++ {
			newSub, err := stream.GetSubscriber(i)
			if err != nil {
				//logx.Errorf("GetSubscriber err(%+v) idx(%d) count(%d)", err, i, count)
				continue
			}
			if newSub.UserId != userId || newSub.Data == nil {
				continue
			}
			// 判断是否在本机
			if userIp == newSub.UserIp {
				continue
			}
			newSub.Close()
			isClosed = true

			// 删除Redis连接信息(userId, stream.ID)
			err = SseDelRedisConn(sub.RedisCli, userId, stream.ID)
			if err != nil {
				logx.Errorf("SseDelRedisConn err(%+v) userId(%+v) cmd(%+v)", err, userId, stream.ID)
			}
		}
		if !isClosed {
			// 发送踢出消息
			sendKickOutMqMessage(sub.KafkaBroker, userId, stream.ID, messageIdStr, linkAddr)
		}
	}

	switch stream.ID {
	case app.SseCmdGameOpenBets:
		// Games 飞单 获取游戏即时注单数据
		var openBets SseGameOpenBetsRequest
		if err := json.Unmarshal([]byte(clientData), &openBets); err != nil {
			logx.Errorf("SSE onRegister message Unmarshal err(%v) streamID(%+v) data(%+v)", err, stream.ID, clientData)
			return
		}
		logx.Infof("SseCmdGameOpenBets openBets(%+v)", openBets)
		sub.SetFilter(openBets.GameName...)
		sub.Data = openBets
	default:
		logx.Infof("SSE onRegister NOT Support streamID(%s)", stream.ID)
		return
	}

	err = SseSetRedisConn(sub.RedisCli, userId, stream.ID, linkAddr)
	if err != nil {
		logx.Errorf("SSE SseSetRedisConn onRegister err(%+v) linkAddr(%s)", err, linkAddr)
	}

	//logx.Infof("[channel : %s] is subscribed, subUrl(%s)\n", streamID, sub.URL)
	subData, _ := json.Marshal(sub.Data)

	sendToWeb := &app.SseMsg{
		Cmd:     app.SseCmdHeartBeat,
		MsgId:   messageIdStr,
		MsgTime: time.Now().Unix(),
		Data:    string(subData),
	}
	sendToWebJson, err := json.Marshal(sendToWeb)
	if err != nil {
		logx.Errorf("KafkaHandler SseCmdGameOpenBets marshal err(%v) data(%+v)", err, sub.Data)
		return
	}

	sseEvent := sse.Event{ID: []byte(messageIdStr), Data: sendToWebJson}
	sub.Publish(&sseEvent)
}

func onUnRegister(stream *sse.Stream, sub *sse.Subscriber) {
	logx.Infof("[channel : %s] is unsubscribed, subUrl(%s) userId(%+v) userIp(%+v)\n", stream.ID, sub.URL, sub.UserId, sub.UserIp)
	if sub.UserId > 0 {
		err := SseDelRedisConn(sub.RedisCli, sub.UserId, stream.ID)
		if err != nil {
			logx.Errorf("SseDelRedisConn err(%+v) userId(%+v) cmd(%+v)", err, sub.UserId, stream.ID)
		}
	}
}

func NewSSEHandler(rdCli *redis.Redis, bk broker.Broker) *SSEHandler {
	server := sse.NewWithCallback(onRegister, onUnRegister)
	server.AutoStream = true
	server.AutoReplay = false
	return &SSEHandler{
		redisCli: rdCli,
		kafka:    bk,
		Server:   server,
	}
}

func (p *SSEHandler) KafkaHandler(event broker.Event) error {
	defer func() {
		_ = event.Ack() //
	}()

	logx.Infof("SSE kafka message(%v)", string(event.Message().Body))

	req := &mqMsg.SseMqMessage{}
	if err := json.Unmarshal(event.Message().Body, req); err != nil {
		logx.Errorf("SSE kafka message Unmarshal err(%v)", err)
		return nil
	}

	//logx.Infof("SSE kafka req(%+v)", req)

	var stream *sse.Stream
	var sseEvent *sse.Event
	var filter string
	messageIdStr := strconv.FormatInt(idMaker.GenerateId(), 10)

	switch req.Cmd {
	case app.SseCmdKickOut:
		// 踢下线 同一用户同一时刻只能注册一个 stream
		if req.Filter == nil || req.Data == nil {
			logx.Errorf("KafkaHandler SseCmdKickOut req.Filter(%v) or req.Data(%+v) Empty", req.Filter, req.Data)
			return nil
		}

		kickOutStreamId := req.Filter.(string)
		kickOutData := req.Data.(string)
		stream = p.Server.GetStream(kickOutStreamId)

		count := stream.GetSubscriberCount()
		//logx.Infof("main CMD(%s) subCount(%d)", stream.ID, count)
		for i := 0; i < count; i++ {
			streamSub, err := stream.GetSubscriber(i)
			if err != nil {
				logx.Errorf("GetSubscriber err(%+v) idx(%d) count(%d)", err, i, count)
				continue
			}
			linkAddr := fmt.Sprintf("%s-%d-%s", kickOutStreamId, streamSub.UserId, streamSub.UserIp)
			if kickOutData == linkAddr {
				streamSub.Close()
				err = SseDelRedisConn(p.redisCli, streamSub.UserId, kickOutStreamId)
				if err != nil {
					logx.Errorf("SseDelRedisConn err(%+v) userId(%+v) cmd(%+v)", err, streamSub.UserId, kickOutStreamId)
				}
			}
		}
		return nil
	case app.SseCmdGameOpenBets:
		// Games 飞单 获取游戏即时注单数据
		if req.Filter == nil || req.Data == nil {
			logx.Errorf("KafkaHandler SseCmdGameOpenBets req.Filter(%v) or req.Data(%+v) Empty", req.Filter, req.Data)
			return nil
		}

		openBetDetailJson, err := json.Marshal(req.Data)
		if err != nil {
			logx.Errorf("KafkaHandler SseCmdGameOpenBets err(%+v) openBetDetailJson(%+v)", err, string(openBetDetailJson))
			return nil
		}

		sendToWeb := &app.SseMsg{
			Cmd:     app.SseCmdGameOpenBets,
			MsgId:   messageIdStr,
			MsgTime: time.Now().Unix(),
			Data:    string(openBetDetailJson),
		}

		//logx.Infof("SseCmdGameOpenBets data(%+v)", string(openBetDetailJson))

		sendData, err := json.Marshal(sendToWeb)
		if err != nil {
			logx.Errorf("KafkaHandler SseCmdGameOpenBets Marshal err(%v) sendToWeb(%+v)", err, sendToWeb)
			return err
		}
		//logx.Infof("SseCmdGameOpenBets sendData(%+v)", string(sendData))

		sseEvent = &sse.Event{ID: []byte(messageIdStr), Data: sendData}
		stream = p.Server.GetStream(app.SseCmdGameOpenBets)
		filter = req.Filter.(string)
	}
	if stream != nil && sseEvent != nil {
		go pushEvent(stream, sseEvent, filter)
	}
	return nil
}

func pushEvent(stream *sse.Stream, sseEvent *sse.Event, filter string) {
	if stream == nil || sseEvent == nil {
		return
	}
	count := stream.GetSubscriberCount()
	logx.Infof("KafkaHandler CMD(%s) subCount(%d) gameName(%s) data(%s)", app.SseCmdGameOpenBets, count, filter, string(sseEvent.Data))

	for i := 0; i < count; i++ {
		sub, err := stream.GetSubscriber(i)
		if err != nil {
			logx.Errorf("stream.GetSubscriber(%d) err(%+v)", i, err)
			continue
		}
		if len(filter) <= 0 {
			logx.Errorf("stream.GetSubscriber(%d) filter(%+v)", i, filter)
			sub.Publish(sseEvent)
			continue
		}
		if sub.CheckFilter(filter) {
			logx.Infof("stream CheckFilter(%d) ture filter(%+v)", i, filter)
			sub.Publish(sseEvent)
			continue
		} else {
			logx.Infof("stream CheckFilter(%d) false filter(%+v)", i, filter)
		}
	}
}

func SseGetRedisConn(redisCli *redis.Redis, userId int64, cmd string) (*mqMsg.SseMqMessage, error) {
	redisKey := fmt.Sprintf(base.UserSseRedis, userId, cmd)
	data, err := redisCli.Get(redisKey)
	logx.Infof("SseGetRedisConn key(%s) data(%s), err(%v)", redisKey, data, err)
	if err != nil && !errors.Is(err, redis.Nil) {
		logx.Errorf("SSE Set userId to redis is error  userId(%+v) cmd(%+v)\n", userId, cmd)
		return nil, err
	}
	if len(data) > 0 {
		var sseMsg mqMsg.SseMqMessage
		if err = json.Unmarshal([]byte(data), &sseMsg); err != nil {
			logx.Errorf("SSE SseMqMessage json parse err(%+v)  userId(%v) cmd(%s)", err, userId, cmd)
			return nil, err
		}
		return &sseMsg, nil
	}
	return nil, nil
}

func SseSetRedisConn(redisCli *redis.Redis, userId int64, cmd, data string) error {
	if redisCli == nil {
		return errors.New("redis client is nil")
	}
	sseMsg := mqMsg.SseMqMessage{
		To:       []int64{userId},
		Cmd:      cmd,
		Data:     data,
		SendTime: time.Now().Unix(),
	}
	sseMsgJson, _ := json.Marshal(sseMsg)
	if err := redisCli.Setex(fmt.Sprintf(base.UserSseRedis, userId, cmd), string(sseMsgJson), base.SseConnectExpireTime); err != nil {
		logx.Errorf("Set userId to redis is error userId(%+v) cmd(%+v)\n", userId, cmd)
		return err
	}
	logx.Infof("SseSetRedisConn sseMsgJson(%+v)", string(sseMsgJson))
	return nil
}

func SseDelRedisConn(redisCli *redis.Redis, userId int64, cmd string) error {
	if redisCli == nil {
		return errors.New("redis client is nil")
	}
	if _, err := redisCli.Del(fmt.Sprintf(base.UserSseRedis, userId, cmd)); err != nil {
		logx.Errorf("Del userId to redis is error userId(%+v) cmd(%+v)\n", userId, cmd)
		return err
	}
	logx.Infof("SseDelRedisConn userId(%+v) cmd(%s)", userId, cmd)
	return nil
}

func (p *SSEHandler) SseHeartBeat() {
	ticker := time.NewTicker(time.Second * 60)

	for {
		select {
		case <-ticker.C:
			streamList := p.Server.GetAllStream()
			for _, stream := range streamList {
				count := stream.GetSubscriberCount()
				//logx.Infof("main CMD(%s) subCount(%d)", stream.ID, count)
				for i := 0; i < count; i++ {
					sub, err := stream.GetSubscriber(i)
					if err != nil {
						logx.Errorf("GetSubscriber err(%+v) idx(%d) count(%d)", err, i, count)
						continue
					}

					subData, err := json.Marshal(sub.Data)
					if err != nil {
						logx.Errorf("SseCmdGameOpenBets marshal err(%v) data(%+v)", err, sub.Data)
						continue
					}
					messageIdStr := strconv.FormatInt(idMaker.GenerateId(), 10)
					sendToWeb := &app.SseMsg{
						Cmd:     app.SseCmdHeartBeat,
						MsgId:   messageIdStr,
						MsgTime: time.Now().Unix(),
						Data:    string(subData),
					}
					sendToWebJson, err := json.Marshal(sendToWeb)
					if err != nil {
						logx.Errorf("SseCmdGameOpenBets marshal err(%v) data(%+v)", err, sub.Data)
						return
					}
					//logx.Infof("SseHeartBeat(%+v)", string(sendToWebJson))
					sseEvent := sse.Event{ID: []byte(messageIdStr), Data: sendToWebJson}
					sub.Publish(&sseEvent)
				}
			}
		}
	}
}

func sendKickOutMqMessage(KafkaBroker broker.Broker, userId int64, cmd, linkAddr, messageIdStr string) {
	sseMqMsg := &mqMsg.SseMqMessage{
		To:        []int64{userId},
		Cmd:       app.SseCmdKickOut,
		MessageId: messageIdStr,
		Filter:    cmd,
		Data:      linkAddr,
		SendTime:  time.Now().Unix(),
	}
	shardKey := strconv.FormatInt(userId, 10)
	sseMsgByte, _ := json.Marshal(sseMqMsg)
	bkMsg := kafka.NewShardMessage(
		shardKey,
		map[string]string{"header": app.SseCmdKickOut},
		sseMsgByte,
	)

	err := KafkaBroker.Publish(mqMsg.TopicSseSend, bkMsg)
	if err != nil {
		logx.Errorf("KafkaSubHandler SseCmdKickOut Kafka publish TopicSseSend err:%v", err)
		return
	}
	logx.Infof("KafkaSubHandler SseCmdKickOut Kafka publish TopicSseSend(%+v)", string(sseMsgByte))
}
