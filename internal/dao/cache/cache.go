package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"git.168tzi.com/cash/common/mq/mqMsg"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/websocket/base"
	"github.com/pkg/errors"
	"github.com/samber/lo"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/stores/redis"
)

type UserConnCache interface {
	// SetRedisConn 设置用户在线状态
	SetRedisConn(ctx context.Context, linkAddr string, userId int64, platForm, userType int32, companyId int64) error
	// GetRedisConn 获取用户在线状态
	GetRedisConn(ctx context.Context, userId int64) (*mqMsg.UserConnInfo, error)
	// DeleteRedisConn 删除用户在线状态
	DeleteRedisConn(ctx context.Context, userId int64, companyId int64) error
	// 获取公司在线会员ids
	GetAllUserIdsByCompany(ctx context.Context, companyId int64) ([]int64, error)
}

type UserConnOpr struct {
	redisCli    *redis.Redis
	cacheExpire int // 缓存过期时间
}

func (p *UserConnOpr) SetRedisConn(ctx context.Context, linkAddr string, userId int64, platForm, userType int32, companyId int64) error {
	connInfo := &mqMsg.UserConnInfo{
		UserId:      userId,
		UserType:    userType,
		LinkAddr:    linkAddr,
		PlatFormInt: platForm,
		RefreshTime: time.Now().Unix(),
	}
	bytes, _ := json.Marshal(connInfo)
	setValue := string(bytes)

	score := time.Now().Add(time.Second * base.WsConnectExpireTime).UnixMilli()
	onlineKey := getUserWebSocketOnlineKey(userId, platForm)
	if err := p.redisCli.PipelinedCtx(ctx, func(pipeliner redis.Pipeliner) error {
		pipeliner.SetEx(ctx, fmt.Sprintf(base.UserWebSocket, userId), setValue, base.WsConnectExpireTime*time.Second)
		pipeliner.ZAdd(ctx, base.UserWebSocketOnline, redis.Z{
			Score:  float64(score),
			Member: onlineKey,
		})
		pipeliner.ZAdd(ctx, fmt.Sprintf(base.UserOnlinePerCompany, companyId), redis.Z{
			Score:  float64(score),
			Member: onlineKey,
		})
		if _, err := pipeliner.Exec(ctx); err != nil {
			logx.WithContext(ctx).Errorf("SetRedisConn set user info to redis err, err: %+v, "+
				"onlineKey: %v, userId: %v", err, onlineKey, userId)
			return err
		}
		return nil
	}); err != nil {
		logx.WithContext(ctx).Errorf("Set userId to redis is error  %+v\n", userId) //
		return err
	}
	return nil
}

func (p *UserConnOpr) GetRedisConn(ctx context.Context, userId int64) (*mqMsg.UserConnInfo, error) {
	data, err := p.redisCli.Get(fmt.Sprintf(base.UserWebSocket, userId))
	if err != nil && !errors.Is(err, redis.Nil) {
		logx.WithContext(ctx).Errorf("Set userId to redis is error  %+v", userId)
		return nil, err
	}
	if len(data) > 0 {
		var connInfo mqMsg.UserConnInfo
		if err = json.Unmarshal([]byte(data), &connInfo); err != nil {
			logx.WithContext(ctx).Errorf("json parse err(%+v)  %v", err, userId)
			return nil, err
		}
		return &connInfo, nil
	}
	return nil, nil
}

func (p *UserConnOpr) DeleteRedisConn(ctx context.Context, userId int64, companyId int64) error {
	allPlatform := GetAllPlatforms()
	platformKeys := make([]interface{}, 0, len(allPlatform))
	for _, platform := range allPlatform {
		platformKeys = append(platformKeys, getUserWebSocketOnlineKey(userId, int32(platform)))
	}

	err := p.redisCli.PipelinedCtx(ctx, func(pipeliner redis.Pipeliner) error {
		pipeliner.Del(ctx, fmt.Sprintf(base.UserWebSocket, userId))
		pipeliner.ZRem(ctx, base.UserWebSocketOnline, platformKeys...)
		pipeliner.ZRem(ctx, fmt.Sprintf(base.UserOnlinePerCompany, companyId), platformKeys...)

		_, err := pipeliner.Exec(ctx)
		return err
	})
	if err != nil {
		logx.WithContext(ctx).Errorf("delete userId to redis is error  %+v\n", userId) //
		return err
	}
	return nil
}

func (p *UserConnOpr) GetAllUserIdsByCompany(ctx context.Context, companyId int64) ([]int64, error) {
	now := time.Now()
	start := now.UnixMilli()
	stop := now.Add(time.Second * 60 * 60).UnixMilli() // 默认过期时间为60s 此处取60m
	pairs, err := p.redisCli.ZrangebyscoreWithScoresCtx(ctx, fmt.Sprintf(base.UserOnlinePerCompany, companyId), start, stop)
	if err != nil {
		logx.WithContext(ctx).Errorf("ListUserIdOfOnline list user online error! err: %v, start: %v, stop: %v", err, start, stop)
		return nil, err
	}

	userIds := make([]int64, 0, len(pairs))
	for _, pair := range pairs {
		if userId, ok := parseUserPair(ctx, pair, start); ok {
			userIds = append(userIds, userId)
		}
	}
	return userIds, nil
}

func NewUserConnOpr(rdsCli *redis.Redis, cacheExpire int) UserConnCache {
	opr := &UserConnOpr{
		redisCli:    rdsCli,
		cacheExpire: cacheExpire,
	}
	return opr
}

func getUserWebSocketOnlineKey(userId int64, platform int32) string {
	return fmt.Sprintf(base.UserWebSocketOnlineFormat, userId, platform)
}

func GetAllPlatforms() []users.Platform {
	return []users.Platform{
		users.Platform_Web,
		users.Platform_H5,
		users.Platform_Android,
		users.Platform_IOS,
		users.Platform_PfAdmin,
		users.Platform_PfSystem,
		users.Platform_TG,
	}
}

func parseUserPair(ctx context.Context, pair redis.Pair, start int64, platforms ...users.Platform) (int64, bool) {
	if pair.Key == "" {
		return 0, false
	}
	userIdPlatform := strings.TrimPrefix(pair.Key, base.UserWebSocketOnlineFormatPrefix)
	if userIdPlatform == "" {
		return 0, false
	}
	subInfo := strings.Split(userIdPlatform, ":")
	if len(subInfo) < 2 {
		logx.WithContext(ctx).Errorf("ListUserIdOfOnline fail to get user and paltform info, pair.Key: %v", pair.Key)
		return 0, false
	}
	userId, err := strconv.ParseInt(subInfo[0], 10, 64)
	platform, err2 := strconv.ParseInt(subInfo[1], 10, 64)
	if err != nil || err2 != nil {
		logx.WithContext(ctx).Errorf("ListUserIdOfOnline fail to parse user and paltform info, "+
			"pair.Key: %v, subInfo: %v, err: %v, err2: %v", pair.Key, subInfo, err, err2)
		return 0, false
	}
	if pair.Score < start {
		return 0, false
	}

	if len(platforms) == 0 || lo.Contains(platforms, users.Platform(platform)) {
		return userId, true
	}

	return 0, false
}
