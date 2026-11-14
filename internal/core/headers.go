package core

import (
	"fmt"
	"net/http"
	"strings"
)

// 下载请求不允许覆盖的头：决定「向哪里、要哪一段、怎么传输」，
// 被覆盖会让寻址与分片语义失效。
var downloadReserved = map[string]struct{}{
	"range":             {},
	"host":              {},
	"content-length":    {},
	"transfer-encoding": {},
	"connection":        {},
	"accept-encoding":   {},
}

// 上报请求不允许覆盖的头：握手与分帧由内核负责，改了就握不上手。
var pushReserved = map[string]struct{}{
	"host":                  {},
	"content-length":        {},
	"transfer-encoding":     {},
	"connection":            {},
	"upgrade":               {},
	"sec-websocket-key":     {},
	"sec-websocket-version": {},
}

// ParseHeaders 解析 -hds 的下载请求头（"Name: Value"，可重复）。
func ParseHeaders(pairs []string) (http.Header, error) {
	return parseHeaderPairs(pairs, downloadReserved, "download request header")
}

// ParsePushHeaders 解析 -ppa 的上报请求头。
//
// 和 -hds 分开是刻意的：上报端点与下载源的凭证互不相干，
// 混成一个参数等于把下载侧凭据发给上报端。
func ParsePushHeaders(pairs []string) (http.Header, error) {
	return parseHeaderPairs(pairs, pushReserved, "push request header")
}

func parseHeaderPairs(pairs []string, reserved map[string]struct{}, what string) (http.Header, error) {
	if len(pairs) == 0 {
		return nil, nil
	}
	h := make(http.Header, len(pairs))
	for _, p := range pairs {
		i := strings.IndexByte(p, ':')
		if i <= 0 {
			return nil, fmt.Errorf("%w: %s must be \"Name: Value\", got %q", ErrBadSpec, what, p)
		}
		k := strings.TrimSpace(p[:i])
		v := strings.TrimSpace(p[i+1:])
		if k == "" {
			return nil, fmt.Errorf("%w: %s has an empty name: %q", ErrBadSpec, what, p)
		}
		if _, bad := reserved[strings.ToLower(k)]; bad {
			return nil, fmt.Errorf("%w: %s %s is managed by the core (addressing/chunking/handshake), cannot be overridden", ErrBadSpec, what, k)
		}
		h.Add(k, v)
	}
	return h, nil
}

// applyHeaders 把用户头写进请求；同名头会覆盖内核设的默认值（如 User-Agent）。
func applyHeaders(req *http.Request, h http.Header) {
	for k, vs := range h {
		req.Header.Del(k)
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
}
