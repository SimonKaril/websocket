package logic

import (
	"sync"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/zrpc"

	"git.168tzi.com/cash/common/protocol/system"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/websocket/internal/config"
)

var (
	userClient   RpcClient
	systemClient RpcClient
)

type RpcClient struct {
	cli        zrpc.Client
	clientConf zrpc.RpcClientConf
	mtx        *sync.Mutex
}

func InitClient(c *config.Config) {
	userCli, err := zrpc.NewClient(c.UsersRpc)
	if err != nil {
		logx.Errorf("users create err(%+v)", err)
		panic(0)
	}
	userClient = RpcClient{
		cli:        userCli,
		clientConf: c.UsersRpc,
		mtx:        new(sync.Mutex),
	}
	systemCli, err := zrpc.NewClient(c.SystemRpc)
	if err != nil {
		logx.Errorf("system create err(%+v)", err)
		panic(0)
	}
	systemClient = RpcClient{
		cli:        systemCli,
		clientConf: c.SystemRpc,
		mtx:        new(sync.Mutex),
	}
}

func GetUserRpcClient() users.UsersClient {
	userClient.mtx.Lock()
	if userClient.cli == nil {
		cli, err := zrpc.NewClient(userClient.clientConf)
		if err != nil {
			logx.Errorf("new users rpc client err(%+v) c(%v)", err, userClient.clientConf)
		}
		userClient.cli = cli
	}
	userClient.mtx.Unlock()
	return users.NewUsersClient(userClient.cli.Conn())
}

func GetSystemRpcClient() system.SystemClient {
	systemClient.mtx.Lock()
	if systemClient.cli == nil {
		cli, err := zrpc.NewClient(systemClient.clientConf)
		if err != nil {
			logx.Errorf("new users rpc client err(%+v) c(%v)", err, systemClient.clientConf)
		}
		systemClient.cli = cli
	}
	systemClient.mtx.Unlock()
	return system.NewSystemClient(systemClient.cli.Conn())
}
