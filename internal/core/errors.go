package core

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"os"
	"strings"
)

var (
	// ErrClosed 表示引擎已关闭。
	ErrClosed = errors.New("gdl: engine closed")
	// ErrNoRange 表示服务端忽略了 Range，返回了 200。
	ErrNoRange = errors.New("gdl: server ignored the Range request")
	// ErrBadRange 表示 Content-Range 与请求的区间不符。
	ErrBadRange = errors.New("gdl: Content-Range does not match the requested range")
	// ErrSizeChanged 表示同一条通道报告的总长与已确定的总长不一致。
	ErrSizeChanged = errors.New("gdl: remote file length changed")
	// ErrBadSpec 表示任务参数不合法。
	ErrBadSpec = errors.New("gdl: invalid task spec")
	// ErrHashMismatch 表示校验和不匹配。
	ErrHashMismatch = errors.New("gdl: checksum mismatch")
	// ErrAllLanesGone 表示所有通道在 BlockTimeout 内都没恢复。
	ErrAllLanesGone = errors.New("gdl: all lanes are down")
	// ErrBadBudget 表示并发预算参数自相矛盾。
	ErrBadBudget = errors.New("gdl: invalid concurrency budget")
	// ErrNotAddressable 表示源不支持 Range，而调用了 --faddr。
	ErrNotAddressable = errors.New("gdl: source does not support addressable ranges")
)

// fatalStatus 判断一个 HTTP 状态码是否属于「这条通道对这份文件没救了」。
// 这类错误不该重试，直接摘除通道，省掉用户等待。
func fatalStatus(code int) bool {
	switch code {
	case 400, 401, 403, 404, 405, 410, 416, 451:
		return true
	}
	return false
}

// classifyErr 把一次传输错误归到上报用的分类上。
func classifyErr(err error, status int) ErrorKind {
	if err == nil {
		return ErrKindNone
	}
	if status > 0 {
		return ErrKindStatus
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return ErrKindDNS
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) {
		return ErrKindTimeout
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return ErrKindTimeout
	}
	switch {
	case errors.Is(err, ErrNoRange), errors.Is(err, ErrBadRange):
		return ErrKindRange
	case errors.Is(err, ErrSizeChanged):
		return ErrKindSize
	case errors.Is(err, ErrHashMismatch):
		return ErrKindHash
	case errors.Is(err, ErrNotAddressable):
		return ErrKindRange
	}
	if transportFatal(err) {
		return ErrKindTLS
	}
	// 连不上对端：拒绝、重置、不可达。这类既不是 DNS 也不是超时，
	// 但上层需要的分类是"网络问题"，所以单独给一个 kind。
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return ErrKindConnect
	}
	return ErrKindOther
}

// transportFatal 判断传输层错误是否属于致命类（证书问题）。
// DNS、连接重置、超时都按可重试处理。
func transportFatal(err error) bool {
	if err == nil {
		return false
	}
	var certErr *tls.CertificateVerificationError
	if errors.As(err, &certErr) {
		return true
	}
	var unknown x509.UnknownAuthorityError
	if errors.As(err, &unknown) {
		return true
	}
	var hostname x509.HostnameError
	if errors.As(err, &hostname) {
		return true
	}
	var invalid x509.CertificateInvalidError
	if errors.As(err, &invalid) {
		return true
	}
	s := err.Error()
	return strings.Contains(s, "x509:") || strings.Contains(s, "tls: failed to verify")
}
