package base

import (
	"bytes"
	"encoding/binary"
)

func IntToBytes(n int) []byte {
	x := int32(n)

	bytesBuffer := bytes.NewBuffer([]byte{})
	binary.Write(bytesBuffer, binary.BigEndian, x)
	return bytesBuffer.Bytes()
}

type KickoutUserOtherLink struct {
	UserId   int64  `json:"userId"`
	UserType int32  `json:"userType"`
	LinkAddr string `json:"linkAddr"`
	MsgTime  int64  `json:"msgTime"`
	TraceId  string `json:"traceId"`
}
