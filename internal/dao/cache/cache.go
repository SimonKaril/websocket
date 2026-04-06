package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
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
	GetOnlineMemberIdsByCompany(ctx context.Context, companyId int64) ([]int64, error)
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
		pipeliner.SAdd(ctx, fmt.Sprintf(base.MemberOnlinePerCmpKey, companyId), userId)
		pipeliner.SAdd(ctx, fmt.Sprintf(base.UserOnlineByCmpPlatform, companyId, platForm), userId)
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
	cmpPlatformKeys := make([]string, 0, len(allPlatform))
	for _, platform := range allPlatform {
		platformKeys = append(platformKeys, getUserWebSocketOnlineKey(userId, int32(platform)))
		cmpPlatformKeys = append(cmpPlatformKeys, fmt.Sprintf(base.UserOnlineByCmpPlatform, companyId, platform))
	}

	err := p.redisCli.PipelinedCtx(ctx, func(pipeliner redis.Pipeliner) error {
		pipeliner.Del(ctx, fmt.Sprintf(base.UserWebSocket, userId))
		pipeliner.ZRem(ctx, base.UserWebSocketOnline, platformKeys...)
		pipeliner.SRem(ctx, fmt.Sprintf(base.MemberOnlinePerCmpKey, companyId), userId)
		for _, key := range cmpPlatformKeys {
			pipeliner.SRem(ctx, key, userId)
		}

		_, err := pipeliner.Exec(ctx)
		return err
	})
	if err != nil {
		logx.WithContext(ctx).Errorf("delete userId to redis is error  %+v\n", userId) //
		return err
	}
	return nil
}

func (p *UserConnOpr) GetOnlineMemberIdsByCompany(ctx context.Context, companyId int64) ([]int64, error) {
	var (
		cursor uint64
		res    []string
		err    error
		allIds = make([]int64, 0)
	)
	for {
		res, cursor, err = p.redisCli.SscanCtx(ctx, fmt.Sprintf(base.MemberOnlinePerCmpKey, companyId), cursor, "", 50)
		if err != nil {
			return nil, err
		}

		ids := lo.Map(res, func(member string, _ int) int64 {
			userId, err := strconv.ParseInt(member, 10, 64)
			if err != nil {
				return 0
			}
			return userId
		})
		allIds = append(allIds, ids...)

		if cursor == 0 {
			break
		}
	}

	return allIds, nil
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
