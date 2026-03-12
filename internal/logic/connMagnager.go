package logic

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/stores/redis"

	"git.168tzi.com/cash/common/mq/mqMsg"
	"git.168tzi.com/cash/common/plugin/mq/broker"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/common/utils"
	"git.168tzi.com/cash/websocket/base"
	"git.168tzi.com/cash/websocket/internal/dao/cache"
)

type Connection struct {
	conn     *websocket.Conn
	lastTime int64
}

type Links struct {
	conns    map[int64]*Connection
	JwtToken string
	userType int32
	lastTime int64 // 用户最后活动时间, 用于用户超过2h踢出用户token
}

type AdminConnManager struct {
	rwMg      sync.RWMutex
	mapUser   map[int64]*Links
	ticker    *time.Ticker
	interval  time.Duration
	userCache cache.UserConnCache
	kafka     broker.Broker
}

func NewAdminConnManager(userCache cache.UserConnCache, bk broker.Broker) *AdminConnManager {
	mg := &AdminConnManager{
		rwMg:      sync.RWMutex{},
		mapUser:   make(map[int64]*Links),
		interval:  base.WsConnectExpireTime * time.Second,
		userCache: userCache,
		kafka:     bk,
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
		if strings.TrimPrefix(links.JwtToken, base.PreToken) != strings.TrimPrefix(jwtToken, base.PreToken) {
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
			logx.WithContext(ctx).Infof("AdminConnManager SendAllConn delete user, userId: %v", userId)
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
			conn.lastTime = time.Now().Unix()  // 更新链路最后活动时间
			links.lastTime = time.Now().Unix() // 更新用户最后活动时间
		}
	}
}

// 删除当前用户的其中一条链接
func (p *AdminConnManager) DeleteConn(ctx context.Context, userId, connId int64) bool {
	p.rwMg.Lock()
	defer p.rwMg.Unlock()
	isDel := false
	if links, ok := p.mapUser[userId]; ok {
		if conn, ok2 := links.conns[connId]; ok2 {
			isDel = true
			_ = conn.conn.Close()
			delete(links.conns, connId)
		}
		if len(links.conns) <= 0 {
			// 此处不删除管理器的userId, 等待心跳定时器删除该userId
			// delete(p.mapUser, userId)
			logx.WithContext(ctx).Infof("AdminConnManager DeleteConn delete user, userId: %v", userId)
		}
	}
	return isDel
}

// 删除当前用户所有链接
func (p *AdminConnManager) DeleteLink(ctx context.Context, userId int64) {
	p.rwMg.Lock()
	defer p.rwMg.Unlock()
	if links, ok := p.mapUser[userId]; ok {
		for connId, conn := range links.conns {
			_ = conn.conn.Close()
			delete(links.conns, connId)
		}
	}
	delete(p.mapUser, userId)
	logx.WithContext(ctx).Infof("AdminConnManager DeleteLink delete user, userId: %v", userId)
}

func (p *AdminConnManager) TimerHandler() {
	for range p.ticker.C {
		p.rwMg.Lock()
		for userId, links := range p.mapUser {
			ctx := trace.RecreateTraceContext(context.TODO(), trace.Params{
				TraceID:    utils.GetUUID(),
				TracerName: "AdminConnManagerTimer",
			})
			logx.WithContext(ctx).Infof("TimerHandler links info, userId: %v, links: %+v", userId, links)
			for connId, conn := range links.conns {
				logx.WithContext(ctx).Infof("TimerHandler check expired userId: %v, connId: %v, now: %v, "+
					"conn.lastTime: %v, internal: %v", userId, connId, time.Now().Unix(), conn.lastTime, p.interval.Seconds())
				// 超过心跳时间未活动，关闭链接 1分钟
				if time.Now().Unix()-conn.lastTime > int64(p.interval.Seconds()) {
					logx.WithContext(ctx).Infof("TimerHandler start to close conn, userId: %v, connId: %v", userId, connId)
					_ = conn.conn.Close()
					delete(links.conns, connId)
					logx.WithContext(ctx).Infof("TimerHandler delete conn, userId: %v, connId: %v", userId, connId)
				}
			}
			// 用户超过2h未活动，删除用户在线状态 120分钟
			if time.Now().Unix()-links.lastTime > int64(120*p.interval.Seconds()) {
				if len(links.conns) <= 0 {
					delete(p.mapUser, userId)
				}
				// 查询redis中用户在线状态，避免误删,存在多pod情况
				info, err := p.userCache.GetRedisConn(ctx, userId)
				if info != nil {
					continue
				}
				if err != nil {
					logx.WithContext(ctx).Errorf("TimerHandler GetRedisConn failed, userId: %v, err: %+v", userId, err)
				}
				p.sendOfflineTimeToMq(userId)
				// 删除redis的token
				KickOutUserOnline(ctx, userId)
			}
		}
		p.rwMg.Unlock()
	}
}

func (p *AdminConnManager) sendOfflineTimeToMq(userId int64) error {
	msg := &mqMsg.OfflineTime{
		UserId:      userId,
		OfflineTime: time.Now().UnixMilli(),
	}
	bytes, _ := json.Marshal(msg)
	return p.kafka.Publish(mqMsg.TopicUpdateOfflineTime, &broker.Message{
		Body: bytes,
	})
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
		p.DeleteConn(ctx, userId)
		logx.WithContext(ctx).Infof("ConnMg SendAllConn DeleteConn delete user, userId: %v", userId)
	}
	logx.WithContext(ctx).Infof("SendAllConn DeleteConn userIdList(%v)", userIdList)
}

func (p *ConnMg) SendMessage(ctx context.Context, data []byte, userId int64) bool {
	conn, err := p.GetConn(userId)
	if err != nil || conn == nil {
		// 处理连接不存在的情况
		logx.WithContext(ctx).Errorf("WriteMessage failed userId%v  err: %v, data: %v", userId, err, string(data))
		return false
	}

	err = conn.WriteMessage(websocket.TextMessage, data)
	if err != nil {
		logx.WithContext(ctx).Errorf("SendMessage WriteMessage Failed userId%v, err: %+v", userId, err)
		//删除链接map
		_ = conn.Close()
	} else {
		logx.WithContext(ctx).Infof("SendMessage WriteMessage Success userId%v, data: %v", userId, string(data))
	}
	return true
}
func (p *ConnMg) DeleteConn(ctx context.Context, userId int64) *ConnMg {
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
		//mapTraceId := make(map[int64]string, len(p.m))
		for userId, connInfo := range p.m {
			if time.Now().Unix()-connInfo.lastTime > int64(p.interval.Seconds()) {
				traceId := utils.GetUUID()
				logx.WithContext(base.NewLogCtx(traceId)).Infof("Key '%d' does not exist or has already expired.", userId)
				messageInfo := fmt.Sprintf("%d connect TimeOut", userId)
				_ = connInfo.conn.WriteMessage(websocket.TextMessage, []byte(messageInfo))
				expiredUsers = append(expiredUsers, userId)
				//mapTraceId[userId] = traceId
			}
		}
		for _, userId := range expiredUsers {
			connInfo := p.m[userId]
			if connInfo != nil {
				_ = connInfo.conn.Close()
				delete(p.m, userId)
				p.sendOfflineTimeToMq(userId)
				// c端断网等会进行重连，故暂时不踢下线c端账号
				//ctx := trace.RecreateTraceContext(context.TODO(), trace.Params{
				//	TraceID:    mapTraceId[userId],
				//	TracerName: "ConnMgTimer",
				//})
				//KickOutUserOnline(ctx, userId)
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

type CompanyOtherInfo struct {
	UserId                int64  `json:"user_id"`                 // 公司ID
	EnableCustomerService int32  `json:"enable_customer_service"` // 开启客服功能
	CustomerServiceUrl    string `json:"customer_service_url"`    // 客服链接
}

func (p *ConnMg) HandleCustomerServiceMsg(ctx context.Context, wsMsg *mqMsg.WsMessage) (*mqMsg.WsMessage, error) {
	logx.WithContext(ctx).Infof("HandleCustomerServiceMsg start, wsMsg: %+v", wsMsg)
	var data CompanyOtherInfo
	jsonData, _ := json.Marshal(wsMsg.Data)
	json.Unmarshal(jsonData, &data)
	var (
		companyId = data.UserId
		pageSize  = 1000
		page      = 1
		toIds     []int64
	)

	for {
		// 分批拉取userId
		req := &users.ListUserIdsByCompanyRequest{
			CompanyId: []int64{companyId},
			Pagination: &users.Pagination{
				Page:     int64(page),
				PageSize: int64(pageSize),
			},
		}
		userIdsResp, err := GetUserRpcClient().ListUserIdsByCompany(ctx, req)
		if err != nil {
			logx.WithContext(ctx).Errorf("HandleCustomerServiceMsg ListUserIdsByCompany Failed req: %v, err: %+v", req, err)
			return nil, err
		}
		if userIdsResp.BaseResp.Code != svcErr.Success {
			logx.WithContext(ctx).Errorf("HandleCustomerServiceMsg ListUserIdsByCompany Failed req: %v, resp: %+v", req, userIdsResp)
			return nil, err
		}
		logx.WithContext(ctx).Infof("HandleCustomerServiceMsg ListUserIdsByCompany Success req: %v, resp: %+v", req, userIdsResp)
		batchUserIds := userIdsResp.UserIds
		if len(batchUserIds) == 0 {
			break
		}

		// 查询在线状态
		onlineUserIds, err := GetUserRpcClient().ListUserOnlineStatus(ctx, &users.ListUserOnlineStatusRequest{UserIds: batchUserIds})
		if err != nil {
			logx.WithContext(ctx).Errorf("HandleCustomerServiceMsg ListUserOnlineStatus Failed req: %v, err: %+v", wsMsg, err)
			return nil, err
		}
		if onlineUserIds.BaseResp.Code != svcErr.Success {
			logx.WithContext(ctx).Errorf("HandleCustomerServiceMsg ListUserOnlineStatus Failed req: %v, resp: %+v", wsMsg, onlineUserIds)
			return nil, err
		}
		logx.WithContext(ctx).Infof("HandleCustomerServiceMsg ListUserOnlineStatus Success req: %v, resp: %+v", wsMsg, onlineUserIds)

		for userId := range onlineUserIds.UserStatus {
			toIds = append(toIds, userId)
		}
		if req.Pagination.Total < int64(page*pageSize) {
			break
		}
		page++
	}
	wsMsg.To = toIds
	return wsMsg, nil
}
