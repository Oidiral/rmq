package consts

import "time"

const HeartbeatTimeout = time.Second * 32

const (
	ExDirect  = "dx"
	ExFanout  = "fx"
	ExTopic   = "tx"
	ExHeaders = "hx"
	ExDlx     = "dlx"

	BDirect  = "rkb"
	BTopic   = "tb"
	BHeaders = "hb"
	BFanout  = "fb"

	QRetry = "retry"
)
