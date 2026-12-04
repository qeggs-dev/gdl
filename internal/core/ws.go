package core

import (
	"bufio"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/textproto"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// 这个文件是一个write-only的 WebSocket 客户端（RFC 6455），只支持把事件推出去。
//
// 之所以自己写而不引第三方库：整个项目零外部依赖，而这里需要的只是
// 「握手 + 掩码写文本帧 + 回应 ping/close」三件事，没必要为此引入一个库。
const wsGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

type wsConn struct {
	c    net.Conn
	br   *bufio.Reader
	wmu  sync.Mutex
	done chan struct{}
	once sync.Once

	// onText 处理入站文本帧（服务端 → 本端）。为 nil 时忽略。
	onText func([]byte)

	// lastRecv 是最近一次收到任何帧的时刻（纳秒）。
	// 保活判定用它而不是「收到 pong」，因为服务端也可能推数据帧——
	// 任何入站流量都证明连接还活着。
	lastRecv atomic.Int64
}

func wsAccept(key string) string {
	h := sha1.Sum([]byte(key + wsGUID))
	return base64.StdEncoding.EncodeToString(h[:])
}

// extraHeaderLines 把附加头拼成握手请求里的若干行（已排除保留头）。
func extraHeaderLines(h http.Header) string {
	if len(h) == 0 {
		return ""
	}
	var b strings.Builder
	for k, vs := range h {
		for _, v := range vs {
			b.WriteString(k)
			b.WriteString(": ")
			b.WriteString(v)
			b.WriteString("\r\n")
		}
	}
	return b.String()
}

// dialWS 完成握手并启动读循环（只用来处理 ping / close）。
//
// extra 会原样拼进握手请求，用来带鉴权头（-ppa）；保留头在解析阶段已被拒绝。
func dialWS(rawURL string, timeout time.Duration, extra http.Header) (*wsConn, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}
	var secure bool
	switch u.Scheme {
	case "ws", "http":
	case "wss", "https":
		secure = true
	default:
		return nil, fmt.Errorf("%w: WebSocket does not accept %s://", ErrBadSpec, u.Scheme)
	}

	host := u.Host
	if u.Port() == "" {
		if secure {
			host += ":443"
		} else {
			host += ":80"
		}
	}
	d := &net.Dialer{Timeout: timeout}
	var c net.Conn
	if secure {
		c, err = tls.DialWithDialer(d, "tcp", host, &tls.Config{ServerName: u.Hostname()})
	} else {
		c, err = d.Dial("tcp", host)
	}
	if err != nil {
		return nil, err
	}
	_ = c.SetDeadline(time.Now().Add(timeout))

	var kb [16]byte
	if _, err := rand.Read(kb[:]); err != nil {
		c.Close()
		return nil, err
	}
	key := base64.StdEncoding.EncodeToString(kb[:])
	path := u.RequestURI()
	if path == "" {
		path = "/"
	}
	req := "GET " + path + " HTTP/1.1\r\n" +
		"Host: " + u.Host + "\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Key: " + key + "\r\n" +
		"Sec-WebSocket-Version: 13\r\n" +
		extraHeaderLines(extra) + "\r\n"
	if _, err := io.WriteString(c, req); err != nil {
		c.Close()
		return nil, err
	}

	br := bufio.NewReader(c)
	// 注意：这里不能图省事用 http.ReadResponse —— 它对 101 会把连接包成
	// 自己的 body（io.ReadWriteCloser），我们再直接读这个 bufio.Reader
	// 就永远拿不到后续帧（实测：连接活着、服务端也回了 pong，客户端读不到）。
	// 用 textproto 手工解析，保证后续帧仍从同一个 bufio.Reader 上读。
	tp := textproto.NewReader(br)
	statusLine, err := tp.ReadLine()
	if err != nil {
		c.Close()
		return nil, err
	}
	if !strings.Contains(statusLine, " 101 ") {
		c.Close()
		return nil, fmt.Errorf("gdl: WebSocket handshake failed: %s", statusLine)
	}
	hdr, err := tp.ReadMIMEHeader()
	if err != nil {
		c.Close()
		return nil, err
	}
	if got := hdr.Get("Sec-WebSocket-Accept"); got != wsAccept(key) {
		c.Close()
		return nil, fmt.Errorf("gdl: WebSocket handshake validation failed")
	}
	_ = c.SetDeadline(time.Time{})

	w := &wsConn{c: c, br: br, done: make(chan struct{})}
	w.touch()
	go w.readLoop()
	return w, nil
}

// touch 记录一次「连接还活着」的证据。
func (w *wsConn) touch() { w.lastRecv.Store(time.Now().UnixNano()) }

// idle 返回距离上次收到任何帧过去了多久。
func (w *wsConn) idle() time.Duration {
	last := w.lastRecv.Load()
	if last == 0 {
		return 0
	}
	return time.Since(time.Unix(0, last))
}

// lastRecvAt 返回最近一次收到帧的纳秒时间戳，供保活判定比较。
func (w *wsConn) lastRecvAt() int64 { return w.lastRecv.Load() }

// Ping 发一个 ping 控制帧。
func (w *wsConn) Ping() error { return w.writeFrame(0x9, nil) }

// writeFrame 写一个客户端帧（客户端发出的帧必须掩码）。
func (w *wsConn) writeFrame(opcode byte, payload []byte) error {
	w.wmu.Lock()
	defer w.wmu.Unlock()

	_ = w.c.SetWriteDeadline(time.Now().Add(10 * time.Second))
	var hdr [14]byte
	hdr[0] = 0x80 | opcode // FIN + opcode
	n := len(payload)
	var hlen int
	switch {
	case n < 126:
		hdr[1] = 0x80 | byte(n)
		hlen = 2
	case n < 65536:
		hdr[1] = 0x80 | 126
		binary.BigEndian.PutUint16(hdr[2:], uint16(n))
		hlen = 4
	default:
		hdr[1] = 0x80 | 127
		binary.BigEndian.PutUint64(hdr[2:], uint64(n))
		hlen = 10
	}
	var mask [4]byte
	if _, err := rand.Read(mask[:]); err != nil {
		return err
	}
	copy(hdr[hlen:], mask[:])
	hlen += 4

	buf := make([]byte, n)
	for i := 0; i < n; i++ {
		buf[i] = payload[i] ^ mask[i%4]
	}
	if _, err := w.c.Write(hdr[:hlen]); err != nil {
		return err
	}
	_, err := w.c.Write(buf)
	return err
}

func (w *wsConn) WriteText(p []byte) error { return w.writeFrame(0x1, p) }

func (w *wsConn) readLoop() {
	defer close(w.done)
	for {
		op, payload, err := w.readFrame()
		if err != nil {
			w.Close()
			return
		}
				w.touch() // 收到任何帧都算活着
		switch op {
		case 0x8: // close
			w.Close()
			return
		case 0x9: // ping → pong
			_ = w.writeFrame(0xA, payload)
		case 0x1: // 文本帧：交给上层（用于动态下发新任务）
			if h := w.onText; h != nil && len(payload) > 0 {
				// 单独跑：处理器里可能要等调度循环，不能挡住读循环。
				go h(payload)
			}
		}
	}
}

// readFrame 读一个服务端帧（服务端帧不掩码）。
func (w *wsConn) readFrame() (byte, []byte, error) {
	var h [2]byte
	if _, err := io.ReadFull(w.br, h[:]); err != nil {
		return 0, nil, err
	}
	op := h[0] & 0x0F
	masked := h[1]&0x80 != 0
	n := int(h[1] & 0x7F)
	switch n {
	case 126:
		var b [2]byte
		if _, err := io.ReadFull(w.br, b[:]); err != nil {
			return 0, nil, err
		}
		n = int(binary.BigEndian.Uint16(b[:]))
	case 127:
		var b [8]byte
		if _, err := io.ReadFull(w.br, b[:]); err != nil {
			return 0, nil, err
		}
		n = int(binary.BigEndian.Uint64(b[:]))
	}
	if n < 0 || n > 1<<20 {
		return 0, nil, fmt.Errorf("gdl: WebSocket frame too large: %d", n)
	}
	var mask [4]byte
	if masked {
		if _, err := io.ReadFull(w.br, mask[:]); err != nil {
			return 0, nil, err
		}
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(w.br, payload); err != nil {
		return 0, nil, err
	}
	if masked {
		for i := 0; i < n; i++ {
			payload[i] ^= mask[i%4]
		}
	}
	return op, payload, nil
}

func (w *wsConn) Close() {
	w.once.Do(func() { _ = w.c.Close() })
}
