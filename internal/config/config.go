package config

import (
	"git.168tzi.com/cash/common/monitoring"

	"github.com/zeromicro/go-zero/core/prometheus"
	"github.com/zeromicro/go-zero/zrpc"
)

type Config struct {
	ListenOn     string
	SentryConfig monitoring.SentryConfig
	Log          Logx
	Redis        Redis
	Kafka        Kafka
	UsersRpc     zrpc.RpcClientConf
	SystemRpc    zrpc.RpcClientConf
	Prometheus   prometheus.Config
}

type Redis struct {
	Host string
	Type string
	Pass string
	Key  string
}

type Etcd struct {
	Hosts []string
}
type Kafka struct {
	Address          []string // 核心业务kafka
	AnalyticsAddress []string // 非核心业务kafka(用户事件埋点等消息)
}

type Logx struct {
	ServiceName         string `json:",optional"`
	Mode                string `json:",default=console,options=[console,file,volume]"`
	Encoding            string `json:",default=json,options=[json,plain]"`
	TimeFormat          string `json:",optional"`
	Path                string `json:",default=logs"`
	Level               string `json:",default=info,options=[debug,info,error,severe]"`
	MaxContentLength    uint32 `json:",optional"`
	Compress            bool   `json:",optional"`
	Stat                bool   `json:",default=true"`
	KeepDays            int    `json:",optional"`
	StackCooldownMillis int    `json:",default=100"`
	MaxBackups          int    `json:",default=0"`
	MaxSize             int    `json:",default=0"`
	Rotation            string `json:",default=daily,options=[daily,size]"`
}
