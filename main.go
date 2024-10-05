package main

import (
	"context"
	"flag"
	"git.168tzi.com/cash/common/mq/kafka"
	"git.168tzi.com/cash/common/mq/mqMsg"
	"git.168tzi.com/cash/common/plugin/mq/broker"
	"git.168tzi.com/cash/common/zaplog"
	"git.168tzi.com/cash/websocket/internal/config"
	"git.168tzi.com/cash/websocket/internal/logic"
	"github.com/gorilla/websocket"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"net/http"
)

func main() {
	flag.Parse()
	if err := config.Init(); err != nil {
		panic(0)
	}

	zaplog.InitLogger(&zaplog.ZapConfig{
		LogPath:      config.Conf.Log.LogPath,
		LogLevel:     config.Conf.Log.LogPath,
		MaxBackups:   config.Conf.Log.MaxBackups,
		MaxAge:       config.Conf.Log.MaxAge,
		ServerName:   config.Conf.Log.ServerName,
		LogInConsole: true,
	})

	logic.InitLogic()

	redisCli, err := redis.NewRedis(redis.RedisConf{
		Host: config.Conf.Redis.Host,
		Type: config.Conf.Redis.Type,
		Pass: config.Conf.Redis.Pass,
	})
	if err != nil || !redisCli.Ping() {
		zaplog.ZapLog.Errorf("redis connect err(%+v)", err)
		panic(0)
	}
	bk, err := kafka.NewKafkaBroker(config.Conf.Kafka.Address, kafka.PttRandom, kafka.CnmNewest)
	if err != nil {
		zaplog.ZapLog.Errorf("init kafka broker err (%v)", err)
		panic(0)
	}
	zaplog.ZapLog.Info("init kafka broker success")
	newConn := logic.NewConnMg(redisCli)
	// B端连接管理
	adminConnManager := logic.NewAdminConnManager()
	wsHandler := logic.NewWebSocketHandler(redisCli, bk, newConn, adminConnManager)
	if _, err := bk.Subscribe(mqMsg.TopicWsSend, wsHandler.KafkaHandler, func(opt *broker.SubscribeOptions) {
		opt.AutoAck = false
	}); err != nil {
		zaplog.ZapLog.Errorf("register sms subscriber err(%v)", err)
		panic(0)
	}

	// SSE Server
	sseHandler := logic.NewSSEHandler(redisCli, bk)
	if _, err := bk.Subscribe(mqMsg.TopicSseSend, sseHandler.KafkaHandler, func(opt *broker.SubscribeOptions) {
		opt.AutoAck = false
	}); err != nil {
		zaplog.ZapLog.Errorf("register sse kafka subscriber err(%v)", err)
		panic(0)
	}

	http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		handler(wsHandler, w, r)
	})

	http.HandleFunc("/sse", func(w http.ResponseWriter, r *http.Request) {
		sseHandler.Server.ServeHTTP(redisCli, bk, w, r)
	})

	go sseHandler.SseHeartBeat()

	zaplog.ZapLog.Infof("Starting WebSocket/SSE server(%+v)", config.Conf.ListenOn)
	if err := http.ListenAndServe(config.Conf.ListenOn, nil); err != nil {
		panic(err)
	}
}

var (
	upGrader = websocket.Upgrader{
		ReadBufferSize:  1024,
		WriteBufferSize: 1024,
	}
)

// wsHandler 处理WebSocket连接
func handler(wh *logic.WebSocketHandler, w http.ResponseWriter, r *http.Request) {
	conn, err := upGrader.Upgrade(w, r, nil)
	if err != nil {
		zaplog.ZapLog.Errorf("handler upgrade error:", err)
		return
	}
	// 获取ctx
	ctx := context.Background()
	go logic.ManageConnection(conn, ctx, wh, r)
}
