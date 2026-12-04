package core

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// PushMode 是 -pp 的上报传输方式。
type PushMode uint8

const (
	// PushBatch 默认：每批一个 POST。
	PushBatch PushMode = iota
	// PushWebSocket 对应 -ppw：一条 WebSocket 长连接，每批一个文本帧。
	PushWebSocket
	// PushStream 对应 -pps：一个长驻的 POST，body 里按 NDJSON 连续写。
	PushStream
)

func (m PushMode) String() string {
	switch m {
	case PushWebSocket:
		return "ws"
	case PushStream:
		return "stream"
	}
	return "batch"
}

// pushBatch 是 -pp 上报的负载。
type pushBatch struct {
	Seq     uint64    `json:"seq"`
	SentAt  time.Time `json:"sentAt"`
	Dropped uint64    `json:"dropped,omitempty"`
	Events  []Event   `json:"events"`
}

// pushSink 是三种传输方式的公共接口。
type pushSink interface {
	Send(ctx context.Context, payload []byte) error
	Close()
}

// ---------------------------------------------------------------- 批量 POST

type batchSink struct {
	client   *http.Client
	endpoint string
	ua       string
	hdr      http.Header
}

func (s *batchSink) Send(ctx context.Context, payload []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.endpoint, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if s.ua != "" {
		req.Header.Set("User-Agent", s.ua)
	}
	applyHeaders(req, s.hdr)
	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("gdl: push returned HTTP %d", resp.StatusCode)
	}
	return nil
}

func (s *batchSink) Close() {}

// ---------------------------------------------------------------- HTTP 流式

// streamSink 用一条长驻 POST 的请求体推事件（NDJSON，一行一批）。
type streamSink struct {
	client   *http.Client
	endpoint string
	ua       string
	hdr      http.Header
	mu     sync.Mutex
	pw     *io.PipeWriter
	cancel context.CancelFunc
}

func (s *streamSink) Send(ctx context.Context, payload []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.pw == nil {
		if err := s.connect(); err != nil {
			return err
		}
	}
	line := make([]byte, 0, len(payload)+1)
	line = append(line, payload...)
	line = append(line, '\n')
	if _, err := s.pw.Write(line); err != nil {
		s.closeLocked()
		return err
	}
	return nil
}

func (s *streamSink) connect() error {
	pr, pw := io.Pipe()
	rctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(rctx, http.MethodPost, s.endpoint, pr)
	if err != nil {
		cancel()
		pr.Close()
		return err
	}
	req.Header.Set("Content-Type", "application/x-ndjson")
	if s.ua != "" {
		req.Header.Set("User-Agent", s.ua)
	}
	applyHeaders(req, s.hdr)

	go func() {
		resp, err := s.client.Do(req)
		if err != nil {
			_ = pr.CloseWithError(err)
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		// 服务端结束了这条流：让后续写入立刻失败，触发重连。
		_ = pr.CloseWithError(fmt.Errorf("gdl: push stream ended by the server"))
	}()

	s.pw = pw
	s.cancel = cancel
	return nil
}

func (s *streamSink) closeLocked() {
	if s.pw != nil {
		_ = s.pw.Close()
		s.pw = nil
	}
	if s.cancel != nil {
		s.cancel()
		s.cancel = nil
	}
}

func (s *streamSink) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeLocked()
}

// ---------------------------------------------------------------- WebSocket

type wsSink struct {
	url     string
	timeout time.Duration
	ping    time.Duration // -wsp：ping 间隔；0 表示不做保活
	wait    time.Duration // -wspt：等待回应的窗口；0 表示等于 ping 间隔
	hdr     http.Header   // -ppa：上报鉴权头
	// inbound 处理服务端下发的文本帧（动态提交新任务）。
	inbound func([]byte)
	mu   sync.Mutex
	conn *wsConn
	ka   chan struct{}
}

// connect 主动建立连接（不等第一条事件）。入站任务需要它：
// 没有任务可上报时，订阅方也得能先连上，否则服务端无从下发。
func (s *wsSink) connect(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn != nil {
		return nil
	}
	c, err := dialWS(s.url, s.timeout, s.hdr)
	if err != nil {
		return err
	}
	c.onText = s.inbound
	s.conn = c
	s.startKeepaliveLocked(c)
	return nil
}

func (s *wsSink) Send(ctx context.Context, payload []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.conn == nil {
		c, err := dialWS(s.url, s.timeout, s.hdr)
		if err != nil {
			return err
		}
		c.onText = s.inbound
		s.conn = c
		s.startKeepaliveLocked(c)
	}
	if err := s.conn.WriteText(payload); err != nil {
		s.dropLocked()
		return err
	}
	return nil
}

// startKeepaliveLocked 起一个保活协程：每 -wsp 发一次 ping，
// 并在 -wspt（未给则等于 -wsp）之内要求收到回应，否则判超时、掐连接、下批重连。
//
// 判定统一成一条规则：**最近一次 ping 之后必须收到过任何入站帧**，
// 否则 window 一过就算死。window 取 -wspt，没给就取 -wsp——后者的含义正好是
// 「pong 必须赶在下一个 ping 之前回来」。
//
// 「被回应」按「收到了任何入站帧」算——服务端在推数据同样说明链路活着；
// 若只想认 pong，把 lastRecvAt 换成只记录 opcode 0xA 的时间戳即可。
//
// 注意：window 必须显著大于链路往返时延，否则正常连接也会被判超时。
func (s *wsSink) startKeepaliveLocked(c *wsConn) {
	if s.ping <= 0 {
		return
	}
	stop := make(chan struct{})
	s.ka = stop
	ping := s.ping
	window := s.wait
	if window <= 0 {
		window = ping
	}
	// 检查周期不能大于窗口，否则超时要等到下一个 ping 才被发现。
	period := ping
	if window < period {
		period = window
	}
	if period < time.Millisecond {
		period = time.Millisecond
	}

	go func() {
		t := time.NewTicker(period)
		defer t.Stop()
		// 退出时把自己从 sink 上摘掉，避免下一次 dropLocked 重复关闭同一个 channel。
		defer func() {
			s.mu.Lock()
			if s.ka == stop {
				s.ka = nil
			}
			s.mu.Unlock()
		}()

		nextPing := time.Now().Add(ping)
		var awaiting time.Time // 最后一个尚未被回应的 ping 的发送时刻
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				now := time.Now()

				// 收到过任何入站帧就算被回应。
				if !awaiting.IsZero() && time.Unix(0, c.lastRecvAt()).After(awaiting) {
					awaiting = time.Time{}
				}
				// 窗口内没有回应 → 判死。
				if !awaiting.IsZero() && now.Sub(awaiting) >= window {
					s.dropConn(c)
					return
				}
				// 到点发下一个 ping。
				if !now.Before(nextPing) {
					if err := c.Ping(); err != nil {
						s.dropConn(c)
						return
					}
					awaiting = now
					nextPing = now.Add(ping)
				}
			}
		}
	}()
}

// dropConn 掐掉指定连接，并让下一次 Send 重新握手。
func (s *wsSink) dropConn(c *wsConn) {
	s.mu.Lock()
	if s.conn == c {
		s.conn = nil
	}
	s.mu.Unlock()
	c.Close()
}

func (s *wsSink) dropLocked() {
	if s.ka != nil {
		close(s.ka)
		s.ka = nil
	}
	if s.conn != nil {
		s.conn.Close()
		s.conn = nil
	}
}

func (s *wsSink) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dropLocked()
}

// ---------------------------------------------------------------- pusher

// pusher 把事件推到 -pp 指定的 base_url（<base>/events）。
//
// 事件分两级：关键事件（错误 / 校验 / 状态迁移）必送，失败重试一次；
// 进度更新只保留每任务最新一条，按批合并。
//
// enqueue 是 O(1) 且绝不阻塞——它跑在调度 goroutine 上，
// 上报端再慢也不能拖住下载。
type pusher struct {
	mode     PushMode
	sink     pushSink
	endpoint string
	interval time.Duration

	mu       sync.Mutex
	critical []Event
	progress map[TaskID]Event
	dropped  uint64
	lastSeq  uint64

	// 退避：失败后按 250ms 起翻倍、5s 封顶；成功即复位。
	backoff time.Duration
	nextTry time.Time

	stop chan struct{}
	wg   sync.WaitGroup
}

const (
	pushQueueCap    = 1024
	pushBackoffBase = 250 * time.Millisecond
	pushBackoffMax  = 5 * time.Second
)

// newPusher 创建上报器。inbound 非 nil 时，WS 模式下服务端下发的文本帧
// 会交给它处理（用于动态提交新任务）；其它模式下该参数无效果。
func newPusher(base, ua string, interval time.Duration, mode PushMode, wsPing, wsPingWait time.Duration, pushHdr http.Header, inbound func([]byte)) (*pusher, error) {
	base = strings.TrimSpace(base)
	if base == "" {
		return nil, nil
	}
	lower := strings.ToLower(base)
	if !strings.HasPrefix(lower, "http://") && !strings.HasPrefix(lower, "https://") {
		return nil, fmt.Errorf("%w: -pp only accepts http/https, got %q", ErrBadSpec, base)
	}
	if interval <= 0 {
		interval = 200 * time.Millisecond
	}
	endpoint := strings.TrimSuffix(base, "/") + "/events"

	p := &pusher{
		mode:     mode,
		endpoint: endpoint,
		interval: interval,
		progress: make(map[TaskID]Event),
		stop:     make(chan struct{}),
	}

	switch mode {
	case PushWebSocket:
		wsURL := endpoint
		if strings.HasPrefix(lower, "https://") {
			wsURL = "wss://" + endpoint[len("https://"):]
		} else {
			wsURL = "ws://" + endpoint[len("http://"):]
		}
		p.sink = &wsSink{url: wsURL, timeout: 10 * time.Second, ping: wsPing, wait: wsPingWait, hdr: pushHdr, inbound: inbound}
	case PushStream:
		tr := &http.Transport{
			MaxIdleConns:        4,
			MaxIdleConnsPerHost: 2,
			IdleConnTimeout:     30 * time.Second,
			// 长驻请求不能设整体超时，只限制等响应头的时间。
			ResponseHeaderTimeout: 10 * time.Second,
		}
		p.sink = &streamSink{
			client:   &http.Client{Transport: tr}, // 不给 Timeout：这条流要一直开着
			endpoint: endpoint,
			ua:       ua,
			hdr:      pushHdr,
		}
	default:
		tr := &http.Transport{
			MaxIdleConns:        4,
			MaxIdleConnsPerHost: 2,
			IdleConnTimeout:     30 * time.Second,
		}
		p.sink = &batchSink{
			client:   &http.Client{Transport: tr, Timeout: 5 * time.Second},
			endpoint: endpoint,
			ua:       ua,
			hdr:      pushHdr,
		}
	}
	return p, nil
}

// enqueue 由调度 goroutine 调用，必须极短且不阻塞。
// Connect 主动建立上行连接（仅 WS 模式有效）。用于 -ne 的纯监听场景。
func (p *pusher) Connect(ctx context.Context) error {
	if p == nil || p.mode != PushWebSocket {
		return nil
	}
	if s, ok := p.sink.(*wsSink); ok {
		return s.connect(ctx)
	}
	return nil
}

func (p *pusher) enqueue(ev Event) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if ev.Seq > p.lastSeq {
		p.lastSeq = ev.Seq
	}
	if ev.Kind == EvTick {
		for _, f := range ev.Frames {
			p.progress[f.ID] = Event{Seq: ev.Seq, At: ev.At, Kind: EvTick, Task: f.ID, Frame: f}
		}
		return
	}
	if len(p.critical) >= pushQueueCap {
		p.critical = p.critical[1:] // 丢最旧的，记账
		p.dropped++
	}
	p.critical = append(p.critical, ev)
}

func (p *pusher) run() {
	defer p.wg.Done()
	t := time.NewTicker(p.interval)
	defer t.Stop()
	for {
		select {
		case <-p.stop:
			p.flush(true)
			return
		case <-t.C:
			p.flush(false)
		}
	}
}

func (p *pusher) stopNow() {
	select {
	case <-p.stop:
	default:
		close(p.stop)
	}
	p.wg.Wait()
}

func (p *pusher) flush(final bool) {
	// 退避期内不打扰对方；收尾那一次例外，允许最后再试一下。
	if !final {
		p.mu.Lock()
		wait := p.nextTry
		p.mu.Unlock()
		if !wait.IsZero() && time.Now().Before(wait) {
			return
		}
	}

	p.mu.Lock()
	crit := p.critical
	p.critical = nil
	prog := p.progress
	p.progress = make(map[TaskID]Event, len(prog))
	dropped := p.dropped
	p.dropped = 0
	seq := p.lastSeq
	p.mu.Unlock()

	if len(crit) == 0 && len(prog) == 0 {
		return
	}
	evs := make([]Event, 0, len(crit)+len(prog))
	evs = append(evs, crit...)
	for _, e := range prog {
		evs = append(evs, e)
	}

	body, err := json.Marshal(pushBatch{Seq: seq, SentAt: time.Now(), Dropped: dropped, Events: evs})
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := p.sink.Send(ctx, body); err != nil {
		p.fail(crit)
		return
	}
	p.ok()
}

// ok 复位退避。
func (p *pusher) ok() {
	p.mu.Lock()
	p.backoff = 0
	p.nextTry = time.Time{}
	p.mu.Unlock()
}

// fail 记一次失败：关键事件放回队头（有上限），并按指数退避安排下次尝试。
//
// 不再「立刻重试一次」——同一瞬间的第二次尝试几乎必然同样失败，
// 只是把对方又打一遍；真正的重试靠下一拍，而退避负责让下一拍间隔拉长。
func (p *pusher) fail(crit []Event) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if len(crit) > 0 {
		merged := make([]Event, 0, len(crit)+len(p.critical))
		merged = append(merged, crit...)
		merged = append(merged, p.critical...)
		if over := len(merged) - pushQueueCap; over > 0 {
			merged = merged[over:]
			p.dropped += uint64(over)
		}
		p.critical = merged
	}

	if p.backoff <= 0 {
		p.backoff = pushBackoffBase
	} else {
		p.backoff *= 2
		if p.backoff > pushBackoffMax {
			p.backoff = pushBackoffMax
		}
	}
	p.nextTry = time.Now().Add(p.backoff)
}

func (p *pusher) close() {
	if p != nil && p.sink != nil {
		p.sink.Close()
	}
}
