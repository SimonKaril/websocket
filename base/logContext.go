package base

import (
	"context"

	"github.com/zeromicro/go-zero/core/logx"

	"git.168tzi.com/cash/common/utils"
)

func NewLogCtx(traceId string) context.Context {
	if traceId == "" {
		traceId = utils.GetUUID()
	}
	return logx.ContextWithFields(context.Background(), logx.LogField{
		Key:   "traceId",
		Value: traceId,
	})
}
