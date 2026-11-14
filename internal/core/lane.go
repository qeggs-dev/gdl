package core

import (
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// lane 是一条通道 = 一个 URL × 一个代理。
//
// 代理是按 Transport 配的，所以每条通道必须有自己的 Transport；
// 共享 Transport 会让不同代理的设置互相串。
type lane struct {
	id    int
	url   string
	proxy string
	cli   *http.Client

	state  LaneState
	consec int   // 连续失败次数
	opens  int   // 熔断过几次，用于指数退避
	window []bool
	until  time.Time

	inflight int
	cap      int // 本通道最多允许多少个在飞请求（由权重算出）

	host *hostGroup // 所属出口主机（-hpx / -hpm 的载体）

	done     int64
	lastDone int64
	speed    int64

	probeTTFB time.Duration

	okPieces   int // 索引统计用：成功完成的片数
	failPieces int // 索引统计用：失败的尝试次数

	baseCD time.Duration
	maxCD  time.Duration
}

func newLane(id int, rawURL, proxy string, opts Options) (*lane, error) {
	cli, err := newLaneClient(proxy, opts)
	if err != nil {
		return nil, err
	}
	return &lane{
		id:     id,
		url:    rawURL,
		proxy:  proxy,
		cli:    cli,
		cap:    1,
		baseCD: opts.CooldownBase,
		maxCD:  opts.CooldownMax,
	}, nil
}

// newLaneClient 造一条通道专用的 HTTP 客户端。
func newLaneClient(proxy string, opts Options) (*http.Client, error) {
	tr := &http.Transport{
		DialContext:           (&net.Dialer{Timeout: 15 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout:   15 * time.Second,
		ExpectContinueTimeout: time.Second,
		IdleConnTimeout:       90 * time.Second,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   32,
		MaxConnsPerHost:       64,
		ForceAttemptHTTP2:     true,
		// 我们自己显式发 Accept-Encoding: identity，不让 Transport 自作主张加 gzip。
		DisableCompression: true,
	}
	if proxy != "" {
		u, err := parseProxyURL(proxy)
		if err != nil {
			return nil, err
		}
		tr.Proxy = http.ProxyURL(u)
	}
	return &http.Client{Transport: tr}, nil
}

func parseProxyURL(raw string) (*url.URL, error) {
	if !strings.Contains(raw, "://") {
		raw = "http://" + raw
	}
	return url.Parse(raw)
}

func (l *lane) failRate() float64 {
	if len(l.window) == 0 {
		return 0
	}
	fails := 0
	for _, ok := range l.window {
		if !ok {
			fails++
		}
	}
	return float64(fails) / float64(len(l.window))
}

func (l *lane) pushWindow(ok bool) {
	l.window = append(l.window, ok)
	if len(l.window) > 8 {
		l.window = l.window[len(l.window)-8:]
	}
}

// recordSuccess 记录一次成功。返回 true 表示该通道刚从熔断里恢复。
func (l *lane) recordSuccess() (restored bool) {
	l.consec = 0
	l.pushWindow(true)
	if l.state == LaneHalfOpen || l.state == LaneOpen {
		l.state = LaneHealthy
		l.opens = 0
		return true
	}
	return false
}

// recordFailure 记录一次失败并按熔断规则决定是否摘除。
// 返回 true 表示这条通道刚刚进入不可用状态（调用方据此发 EvLaneDown）。
func (l *lane) recordFailure(now time.Time, fatal bool) (down bool) {
	l.consec++
	l.pushWindow(false)

	if fatal {
		l.trip(now, true)
		return true
	}
	if l.state == LaneHalfOpen {
		l.trip(now, false)
		return true
	}
	if l.consec >= 3 || (len(l.window) >= 8 && l.failRate() >= 0.5) {
		l.trip(now, false)
		return true
	}
	return false
}

// trip 打开熔断（dead=true 表示永久摘除）。
func (l *lane) trip(now time.Time, dead bool) {
	if dead {
		l.state = LaneDead
		return
	}
	l.state = LaneOpen
	l.opens++
	cd := l.baseCD
	for i := 1; i < l.opens; i++ {
		cd *= 2
		if cd >= l.maxCD {
			cd = l.maxCD
			break
		}
	}
	l.until = now.Add(cd)
}

// available 判断此刻能否给它派活。Open 到期会自动转半开。
func (l *lane) available(now time.Time) bool {
	switch l.state {
	case LaneHealthy:
		return true
	case LaneOpen:
		if !now.Before(l.until) {
			l.state = LaneHalfOpen
			return l.inflight == 0
		}
		return false
	case LaneHalfOpen:
		return l.inflight == 0
	}
	return false
}

// usable 表示这条通道当前是否可以参与派发。
// 探测中的通道还不算数——它的长度与可寻址性都没验过。
func (l *lane) usable() bool {
	switch l.state {
	case LaneHealthy, LaneOpen, LaneHalfOpen:
		return true
	}
	return false
}
