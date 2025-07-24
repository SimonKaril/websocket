package logic

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"
	"time"

	"git.168tzi.com/cash/common/idMaker"
	"git.168tzi.com/cash/common/mq/mqMsg"
	"git.168tzi.com/cash/common/plugin/mq/broker"
	"git.168tzi.com/cash/websocket/base"
	"github.com/gorilla/websocket"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/stores/redis"
)

type Connection struct {
	conn     *websocket.Conn
	lastTime int64
}

type Links struct {
	conns    map[int64]*Connection
	JwtToken string
	userType int32
}

type AdminConnManager struct {
	rwMg     sync.RWMutex
	mapUser  map[int64]*Links
	ticker   *time.Ticker
	interval time.Duration
}

func NewAdminConnManager() *AdminConnManager {
	mg := &AdminConnManager{
		rwMg:     sync.RWMutex{},
		mapUser:  make(map[int64]*Links),
		interval: base.WsConnectExpireTime * time.Second,
	}
	mg.startTimer()
	return mg
}

func (p *AdminConnManager) startTimer() {
	p.ticker = time.NewTicker(p.interval)
	go p.TimerHandler()
}

func (p *AdminConnManager) AddConn(userId, connId int64, jwtToken string, userType int32, conn *websocket.Conn) []*websocket.Conn {
	p.rwMg.Lock()
	defer p.rwMg.Unlock()
	isNew := true
	var kickConns []*websocket.Conn
	if links, ok := p.mapUser[userId]; ok {
		if links.JwtToken != jwtToken {
			for _, tmp := range links.conns {
				kickConns = append(kickConns, tmp.conn)
			}
			delete(p.mapUser, userId)
		} else {
			links.conns[connId] = &Connection{
				conn:     conn,
				lastTime: time.Now().Unix(),
			}
			isNew = false
		}
	}
	if isNew {
		conns := make(map[int64]*Connection)
		conns[connId] = &Connection{
			conn:     conn,
			lastTime: time.Now().Unix(),
		}
		p.mapUser[userId] = &Links{
			conns:    conns,
			JwtToken: jwtToken,
			userType: userType,
		}
	}
	return kickConns
}

func (p *AdminConnManager) SendAllConn(ctx context.Context, data []byte) {
	p.rwMg.Lock()
	defer p.rwMg.Unlock()
	for userId, links := range p.mapUser {
		delMap := make(map[int64]*Connection)
		for connId, conn := range links.conns {
			err := conn.conn.WriteMessage(websocket.TextMessage, data)
			if err != nil {
				logx.WithContext(ctx).Errorf("AdminConnManager WriteMessage failed userId%v, connId (%+v), data(%v) err(%+v)", userId, connId, string(data), err)
				//删除链接map
				delMap[connId] = conn
			} else {
				logx.WithContext(ctx).Infof("AdminConnManager WriteMessage success userId%v, connId (%+v), data(%v)", userId, connId, string(data))
			}
		}
		for connId, conn := range delMap {
			_ = conn.conn.Close()
			delete(links.conns, connId)
		}
		if len(links.conns) <= 0 {
			delete(p.mapUser, userId)
		}
	}
}

// 发送消息
func (p *AdminConnManager) SendMessage(ctx context.Context, data []byte, userId int64) {
	p.rwMg.Lock()
	defer p.rwMg.Unlock()
	if links, ok := p.mapUser[userId]; ok {
		for connId, conn := range links.conns {
			err := conn.conn.WriteMessage(websocket.TextMessage, data)
			if err != nil {
				logx.WithContext(ctx).Errorf("WriteMessage failed  userId%v , err: %+v, connId: %v, data: %v", userId, err, connId, string(data))
				//删除链接map
				_ = conn.conn.Close()
				delete(links.conns, connId)
			} else {
				logx.WithContext(ctx).Infof("WriteMessage successful  userId%v , connId: %v, data: %v", userId, connId, string(data))
			}
		}
	}
}

// 心跳续命
func (p *AdminConnManager) ConnExtendLife(userId, connId int64) {
	p.rwMg.Lock()
	defer p.rwMg.Unlock()
	if links, ok := p.mapUser[userId]; ok {
		if conn, ok := links.conns[connId]; ok {
			conn.lastTime = time.Now().Unix()
		}
	}
}

// 删除当前用户的其中一条链接
func (p *AdminConnManager) DeleteConn(userId, connId int64) bool {
	p.rwMg.Lock()
	defer p.rwMg.Unlock()
	isDel := false
	if links, ok := p.mapUser[userId]; ok {
		if conn, ok := links.conns[connId]; ok {
			isDel = true
			_ = conn.conn.Close()
			delete(links.conns, connId)
		}
		if len(links.conns) <= 0 {
			delete(p.mapUser, userId)
		}
	}
	return isDel
}

// 删除当前用户所有链接
func (p *AdminConnManager) DeleteLink(userId int64) {
	p.rwMg.Lock()
	defer p.rwMg.Unlock()
	if links, ok := p.mapUser[userId]; ok {
		for connId, conn := range links.conns {
			_ = conn.conn.Close()
			delete(links.conns, connId)
		}
	}
	delete(p.mapUser, userId)
}

func (p *AdminConnManager) TimerHandler() {
	for range p.ticker.C {
		p.rwMg.Lock()
		for userId, links := range p.mapUser {
			for connId, conn := range links.conns {
				if time.Now().Unix()-conn.lastTime > int64(p.interval.Seconds()) {
					_ = conn.conn.Close()
					delete(links.conns, connId)
				}
			}
			if len(links.conns) <= 0 {
				delete(p.mapUser, userId)
			}
		}
		p.rwMg.Unlock()
	}
}

type ConnMg struct {
	rw       sync.RWMutex
	m        map[int64]*Connection
	ticker   *time.Ticker
	interval time.Duration
	redisCli *redis.Redis
	kafka    broker.Broker
}

func NewConnMg(redisCli *redis.Redis, bk broker.Broker) *ConnMg {
	conn := &ConnMg{
		rw:       sync.RWMutex{},
		m:        make(map[int64]*Connection),
		redisCli: redisCli,
		interval: base.WsConnectExpireTime * time.Second,
		kafka:    bk,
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
	p.m[userId] = &Connection{
		conn:     conn,
		lastTime: time.Now().Unix(),
	}
	return p
}

func (p *ConnMg) GetConn(userId int64) (*websocket.Conn, error) {
	p.rw.RLock()
	defer p.rw.RUnlock()

	conn, exists := p.m[userId]
	if !exists {
		return nil, fmt.Errorf("connection not found for user ID: %d", userId)
	}
	return conn.conn, nil
}

func (p *ConnMg) SendAllConn(ctx context.Context, data []byte) {
	p.rw.RLock()
	delMap := make(map[int64]*websocket.Conn)
	for userId, conn := range p.m {
		err := conn.conn.WriteMessage(websocket.TextMessage, data)
		if err != nil {
			logx.WithContext(ctx).Errorf("SendAllConn WriteMessage failed DeleteConn%v err: %+v, data: %v", userId, err, string(data))
			//删除链接map
			delMap[userId] = conn.conn
		} else {
			logx.WithContext(ctx).Infof("SendAllConn WriteMessage success DeleteConn%v err: %+v, data: %v", userId, err, string(data))
		}
	}
	p.rw.RUnlock()
	userIdList := make([]int64, 0, len(delMap))
	for userId, conn := range delMap {
		userIdList = append(userIdList, userId)
		_ = conn.Close()
		p.DeleteConn(userId)
	}
	logx.WithContext(ctx).Infof("SendAllConn DeleteConn userIdList(%v)", userIdList)
}
func (p *ConnMg) SendMessage(ctx context.Context, data []byte, userId int64) bool {
	conn, err := p.GetConn(userId)
	if err != nil {
		// 处理连接不存在的情况
		logx.WithContext(ctx).Errorf("WriteMessage failed userId%v  err: %v, data: %v", userId, err, string(data))
		return false
	}
	if conn == nil {
		return false
	}
	err = conn.WriteMessage(websocket.TextMessage, data)
	if err != nil {
		logx.WithContext(ctx).Errorf("SendMessage WriteMessage Failed userId%v, err: %+v", userId, err)
		//删除链接map
		_ = conn.Close()
		p.DeleteConn(userId)
	} else {
		logx.WithContext(ctx).Infof("SendMessage WriteMessage Success userId%v, data: %v", userId, string(data))
	}
	return true
}
func (p *ConnMg) DeleteConn(userId int64) *ConnMg {
	p.rw.Lock()
	defer p.rw.Unlock()
	delete(p.m, userId)
	return p
}
func (p *ConnMg) DeleteRedisConn(ctx context.Context, userId int64, platforms ...int32) error {
	platformKeys := make([]interface{}, 0, len(platforms))
	if len(platforms) == 0 {
		allPlatform := GetAllPlatforms()
		for _, platform := range allPlatform {
			platformKeys = append(platformKeys, getUserWebSocketOnlineKey(userId, int32(platform)))
		}
	}
	for _, platform := range platforms {
		platformKeys = append(platformKeys, getUserWebSocketOnlineKey(userId, platform))
	}
	err := p.redisCli.PipelinedCtx(ctx, func(pipeliner redis.Pipeliner) error {
		pipeliner.Del(ctx, fmt.Sprintf(base.UserWebSocket, userId))
		pipeliner.ZRem(ctx, base.UserWebSocketOnline, platformKeys...)
		_, err := pipeliner.Exec(ctx)
		return err
	})
	if err != nil {
		logx.WithContext(ctx).Errorf("delete userId to redis is error, err: %v, userId:%v, platformKeys: %v", err, userId, platformKeys)
		return err
	}
	return nil
}
func (p *ConnMg) PeriodicCheck() {
	for range p.ticker.C {
		p.rw.Lock()
		expiredUsers := []int64{}
		for userId, connInfo := range p.m {
			if time.Now().Unix()-connInfo.lastTime > int64(p.interval.Seconds()) {
				logx.Infof("Key '%d' does not exist or has already expired.", userId)
				messageInfo := fmt.Sprintf("%d connect TimeOut", userId)
				_ = connInfo.conn.WriteMessage(websocket.TextMessage, []byte(messageInfo))
				expiredUsers = append(expiredUsers, userId)
			}
		}
		for _, userId := range expiredUsers {
			connInfo := p.m[userId]
			if connInfo != nil {
				_ = connInfo.conn.Close()
				delete(p.m, userId)
				p.sendOfflineTimeToMq(userId)
			}
		}
		p.rw.Unlock()
	}
}

// 心跳续命
func (p *ConnMg) ConnExtendLife(userId int64) {
	p.rw.Lock()
	conn, ok := p.m[userId] // 获取连接时加锁
	p.rw.Unlock()           // 尽早解锁，减小锁持有时间
	if ok {
		conn.lastTime = time.Now().Unix() // 更新最后活动时间
	}
}

func (p *ConnMg) publishDataToMq(to, SendTime, platForm int64, Cmd, Data string) error {

	messageIdStr := strconv.FormatInt(idMaker.GenerateId(), 10)
	msg := &mqMsg.WsMessage{
		To:        []int64{to}, //userid
		Cmd:       Cmd,         // 命令  下线为 offline
		Data:      Data,        // offline 消息为四元组  其他 透传
		PlatForm:  platForm,
		MessageId: messageIdStr,
		SendTime:  SendTime, // 发送时间
	}

	bytes, _ := json.Marshal(msg)
	err := p.kafka.Publish(mqMsg.TopicWsSend, &broker.Message{
		Body: bytes,
	})
	return err
}

func (p *ConnMg) sendOfflineTimeToMq(userId int64) error {
	msg := &mqMsg.OfflineTime{
		UserId:      userId,
		OfflineTime: time.Now().UnixMilli(),
	}
	bytes, _ := json.Marshal(msg)
	return p.kafka.Publish(mqMsg.TopicUpdateOfflineTime, &broker.Message{
		Body: bytes,
	})
}
