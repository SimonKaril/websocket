package logic

import (
	"fmt"
	"git.168tzi.com/cash/common/zaplog"
	"git.168tzi.com/cash/websocket/base"
	"github.com/gorilla/websocket"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"sync"
	"time"
)

type ConnMg struct {
	rw       sync.RWMutex
	m        map[int64]*websocket.Conn
	ticker   *time.Ticker
	interval time.Duration
	redisCli *redis.Redis
}

func NewConnMg(redisCli *redis.Redis) *ConnMg {
	conn := &ConnMg{
		rw:       sync.RWMutex{},
		m:        make(map[int64]*websocket.Conn),
		redisCli: redisCli,
		interval: base.WsConnectExpireTime * time.Second,
	}
	conn.startTimer()
	return conn
}
func (p *ConnMg) startTimer() {
	p.ticker = time.NewTicker(p.interval)
	go p.PeriodicCheck()
}

func (p *ConnMg) AddConn(userId int64, conn *websocket.Conn) *ConnMg {
	p.rw.Lock()
	defer p.rw.Unlock()
	p.m[userId] = conn
	return p
}

func (p *ConnMg) GetConn(userId int64) *websocket.Conn {
	p.rw.RLock()
	defer p.rw.RUnlock()
	return p.m[userId]
}
func (p *ConnMg) SendAllConn(data []byte) {
	p.rw.RLock()
	delMap := make(map[int64]*websocket.Conn)
	for userId, conn := range p.m {
		err := conn.WriteMessage(websocket.TextMessage, data)
		if err != nil {
			zaplog.ZapLog.Errorf("WriteMessage failed   %+v", err)
			//删除链接map
			delMap[userId] = conn
		}
	}
	p.rw.RUnlock()
	for userId, conn := range delMap {
		_ = conn.Close()
		p.DeleteConn(userId)
	}
}
func (p *ConnMg) SendMessage(data []byte, userId int64) {
	conn := p.GetConn(userId)
	if conn == nil {
		return
	}
	err := conn.WriteMessage(websocket.TextMessage, data)
	if err != nil {
		zaplog.ZapLog.Errorf("WriteMessage failed   %+v", err)
		//删除链接map
		_ = conn.Close()
		p.DeleteConn(userId)
	}
}
func (p *ConnMg) DeleteConn(userId int64) *ConnMg {
	p.rw.Lock()
	defer p.rw.Unlock()
	delete(p.m, userId)
	return p
}
func (p *ConnMg) DeleteRedisConn(userId int64) error {
	if _, err := p.redisCli.Del(fmt.Sprintf(base.UserWebSocket, userId)); err != nil {
		zaplog.ZapLog.Errorf("delete userId to redis is error  %v", userId) //
		return err
	}
	return nil
}
func (p *ConnMg) PeriodicCheck() {
	for range p.ticker.C {
		for userId, conn := range p.m {
			// 查询Redis中对应userid的键值是否过期
			ttl, err := p.redisCli.Ttl(fmt.Sprintf(base.UserWebSocket, userId))
			if err != nil {
				zaplog.ZapLog.Errorf("Error getting TTL for key '%d': %v", userId, err)
				return
			}
			switch ttl {
			case -2:
				zaplog.ZapLog.Infof("Key '%d' does not exist or has already expired.", userId)
				messageInfo := fmt.Sprintf("%d connect TimeOut", userId)
				_ = conn.WriteMessage(websocket.TextMessage, []byte(messageInfo))
				_ = conn.Close()
				p.DeleteConn(userId)
				_ = p.DeleteRedisConn(userId)
			case -1:
				zaplog.ZapLog.Infof("Key '%d' does not have an expiration set.", userId)
			default:

			}
		}
	}
}
