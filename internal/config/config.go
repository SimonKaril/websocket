package config

import (
	"flag"
	"github.com/jinzhu/configor"
)

var (
	confPath string
	Conf     *Config
)

func init() {
	flag.StringVar(&confPath, "f", "etc/ws.yaml", "default config path")
}

// Init init config.
func Init() (err error) {
	Conf = new(Config)
	err = configor.Load(Conf, confPath)
	return
}

type Config struct {
	ListenOn string `yaml:"ListenOn"`
	Etcd     Etcd   `yaml:"Etcd"`
	Log      *Log   `yaml:"Log"`
	Redis    *Redis `yaml:"Redis"`
	Kafka    *Kafka `yaml:"Kafka"`
}

type Redis struct {
	Host string `yaml:"Host"`
	Type string `yaml:"Type"`
	Pass string `yaml:"Pass"`
	Key  string `yaml:"Key"`
}

type Etcd struct {
	Hosts []string `yaml:"Hosts"`
}
type Kafka struct {
	Address []string `yaml:"Address"`
}

type Log struct {
	LogPath    string `yaml:"LogPath"`    // 日志文件路径
	LogLevel   string `yaml:"LogLevel"`   //日志级别 debug/info/warn/error
	MaxBackups int    `yaml:"MaxBackups"` // 保存的文件个数
	MaxAge     int    `yaml:"MaxAge"`     // 保存的天数， 没有的话不删除
	ServerName string `yaml:"ServerName"` // 服务名称
}
type Tracer struct {
	Name     string `yaml:"Name"`
	Endpoint string `yaml:"Endpoint"`
}
