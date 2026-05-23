package main

import (
	"flag"
	"log"
	"net/http"

	"github.com/gorilla/websocket"
	"github.com/zeromicro/go-zero/core/conf"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/prometheus"
	"github.com/zeromicro/go-zero/core/stores/redis"

	"git.168tzi.com/cash/common/monitoring"
	"git.168tzi.com/cash/common/mq/kafka"
	"git.168tzi.com/cash/common/mq/mqMsg"
	"git.168tzi.com/cash/common/plugin/mq/broker"
	"git.168tzi.com/cash/common/utils"
	"git.168tzi.com/cash/websocket/base"
	"git.168tzi.com/cash/websocket/internal/config"
	"git.168tzi.com/cash/websocket/internal/dao/cache"
	"git.168tzi.com/cash/websocket/internal/logic"
	"git.168tzi.com/cash/websocket/subscriber"
)

var configFile = flag.String("f", "etc/ws.yaml", "the config file")

func main() {
	flag.Parse()
	var c config.Config
	conf.MustLoad(*configFile, &c)
	// 初始化日志
	initLog(&c.Log)

	flushSentry, err := monitoring.SetupSentry(c.SentryConfig)
	if err != nil {
		log.Fatalf("sentry init failed: %v", err)
	}
	defer flushSentry()

	// 初始化逻辑
	logic.InitClient(&c)

	logic.InitOriginValidator()
	upGrader.CheckOrigin = buildCheckOrigin()

	// 初始化prometheus
	prometheus.StartAgent(c.Prometheus)

	// 初始化redis
	redisCli, err := redis.NewRedis(redis.RedisConf{
		Host: c.Redis.Host,
		Type: c.Redis.Type,
		Pass: c.Redis.Pass,
	})
	if err != nil || !redisCli.Ping() {
		logx.Errorf("redis connect err(%+v)", err)
		panic(0)
	}
	userConnCache := cache.NewUserConnOpr(redisCli, 86400)

	// 初始化kafka
	bk, err := kafka.NewKafkaBroker(c.Kafka.Address, kafka.PttRandom, kafka.CnmNewest)
	if err != nil {
		logx.Errorf("init kafka broker err (%v)", err)
		panic(0)
	}
	logx.Info("init kafka broker success")

	analyticsBk, err := kafka.NewKafkaBroker(c.Kafka.AnalyticsAddress, kafka.PttRandom, kafka.CnmNewest)
	if err != nil {
		logx.Errorf("init analytics kafka broker err (%v)", err)
		panic(0)
	}
	logx.Info("init analytics kafka broker success")

	newConn := logic.NewConnMg(redisCli, bk)
	// B端连接管理
	adminConnManager := logic.NewAdminConnManager(userConnCache, bk)

	// 订阅处理
	subscriber.NewSubscriberHandler(userConnCache, newConn, adminConnManager, bk).SubscriberHandler()

	// SSE Server
	sseHandler := logic.NewSSEHandler(redisCli, bk)
	if _, err := bk.Subscribe(mqMsg.TopicSseSend, sseHandler.KafkaHandler, func(opt *broker.SubscribeOptions) {
		opt.AutoAck = false
	}); err != nil {
		logx.Errorf("register sse kafka subscriber err(%v)", err)
		panic(0)
	}

	wsMessageHandler := logic.NewWsMessageHandler(userConnCache, newConn, adminConnManager, bk, analyticsBk)
	http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		handler(wsMessageHandler, w, r)
	})

	http.HandleFunc("/sse", func(w http.ResponseWriter, r *http.Request) {
		sseHandler.Server.ServeHTTP(redisCli, bk, w, r)
	})

	go sseHandler.SseHeartBeat()

	logx.Infof("Starting WebSocket/SSE server(%+v)", c.ListenOn)
	if err := http.ListenAndServe(c.ListenOn, nil); err != nil {
		panic(err)
	}
}

func initLog(c *config.Logx) {
	var logConf logx.LogConf
	utils.CopyStruct(c, &logConf)
	logx.MustSetup(logConf)
	logx.DisableStat()
}

// upGrader 的 CheckOrigin 在 main() 中通过 buildCheckOrigin 动态注入
// 不再依赖 gorilla websocket 默认 "接受任意 Origin" 的行为。
var (
	upGrader = websocket.Upgrader{
		ReadBufferSize:  1024,
		WriteBufferSize: 1024,
		CheckOrigin: func(r *http.Request) bool {
			// 默认拒绝；必须由 main() 通过 buildCheckOrigin 注入后才允许升级
			return false
		},
	}
)

// buildCheckOrigin 返回 Origin 白名单校验函数
//
// 由 logic.OriginValidator 在每次握手时调用 system.GetSysLinkSettingByUrl(host) 实时查询，
// 仅放行启用中的线路，无本地缓存、无静态白名单兜底。
//   - 请求未携带 Origin（原生客户端 / SDK）时放行。
//   - 携带 Origin 时严格匹配 host，不命中即拒绝；拒绝日志由 OriginValidator 内部统一打印。
func buildCheckOrigin() func(r *http.Request) bool {
	return func(r *http.Request) bool {
		return logic.GetOriginValidator().IsAllowed(r.Header.Get("Origin"))
	}
}

// wsHandler 处理WebSocket连接
func handler(wsHandler *logic.WsMessageHandler, w http.ResponseWriter, r *http.Request) {
	remoteAddr := ensureRemoteAddr(r)
	conn, err := upGrader.Upgrade(w, r, nil)
	if err != nil {
		logx.Errorf("handler upgrade error(%+v)", err)
		return
	}
	// 获取ctx
	ctx := base.NewLogCtx(utils.GetUUID())

	go wsHandler.ManageConnection(ctx, conn, remoteAddr)
}

func ensureRemoteAddr(r *http.Request) string {
	ip := r.Header.Get("X=Forwarded-For")
	if ip == "" {
		ip = r.Header.Get("X-Real-IP")
	}
	if ip == "" {
		ip = r.RemoteAddr
	}
	return ip
}
