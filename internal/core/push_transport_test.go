package core

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// -pps：长驻 POST，body 是 NDJSON，每行一批。
func TestPushStreamMode(t *testing.T) {
	var mu sync.Mutex
	var events []Event
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/events" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		dec := json.NewDecoder(r.Body)
		for {
			var b pushBatch
			if err := dec.Decode(&b); err != nil {
				return // 客户端关流
			}
			mu.Lock()
			events = append(events, b.Events...)
			mu.Unlock()
		}
	}))
	defer srv.Close()

	runPushScenario(t, srv.URL, PushStream, func() bool {
		mu.Lock()
		defer mu.Unlock()
		for _, ev := range events {
			if ev.Kind == EvCompleted {
				return true
			}
		}
		return false
	}, true)
}

// -ppw：WebSocket 长连接，每批一个文本帧。
func TestPushWebSocketMode(t *testing.T) {
	var mu sync.Mutex
	var events []Event

	ws := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Upgrade") != "websocket" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		conn, brw, err := hj.Hijack()
		if err != nil {
			return
		}
		defer conn.Close()

		accept := wsAccept(r.Header.Get("Sec-WebSocket-Key"))
		_, _ = fmt.Fprintf(conn,
			"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n",
			accept)

		wc := &wsConn{c: conn, br: brw.Reader, done: make(chan struct{})}
		for {
			op, payload, err := wc.readFrame()
			if err != nil {
				return
			}
			switch op {
			case 0x1:
				var b pushBatch
				if json.Unmarshal(payload, &b) == nil {
					mu.Lock()
					events = append(events, b.Events...)
					mu.Unlock()
				}
			case 0x8:
				return
			}
		}
	}))
	defer ws.Close()

	runPushScenario(t, ws.URL, PushWebSocket, func() bool {
		mu.Lock()
		defer mu.Unlock()
		for _, ev := range events {
			if ev.Kind == EvCompleted {
				return true
			}
		}
		return false
	}, true)
}

// runPushScenario 跑一次完整下载，并用 done 判断是否收到期望事件。
func runPushScenario(t *testing.T, base string, mode PushMode, done func() bool, wantVerify bool) {
	t.Helper()

	data := makeData(1<<20, 71)
	fixture := &testFile{data: data}
	dl := httptest.NewServer(fixture)
	defer dl.Close()

	dir := workDir(t)
	opts := DefaultOptions()
	opts.StateDir = dir
	opts.PushURL = base
	opts.PushMode = mode
	opts.PushInterval = 20 * time.Millisecond
	opts.Budget = DefaultBudget()
	e := New(opts)
	e.Start(context.Background())
	defer e.Close()

	id, err := e.AddTask(TaskSpec{
		URLs: []string{dl.URL + "/p"}, Dir: dir, Out: "p.bin", SHA256: sha256hex(data),
	})
	if err != nil {
		t.Fatalf("AddTask: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := e.Wait(ctx, id); err != nil {
		t.Fatalf("download failed: %v", err)
	}
	assertFile(t, dir+"/p.bin", data)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if done() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("no completion event received in %s mode", mode)
}

// writeServerFrame 写一个服务端帧（服务端帧不掩码）。
func writeServerFrame(c net.Conn, opcode byte, payload []byte) error {
	var hdr [10]byte
	hdr[0] = 0x80 | opcode
	n := len(payload)
	var hlen int
	switch {
	case n < 126:
		hdr[1] = byte(n)
		hlen = 2
	case n < 65536:
		hdr[1] = 126
		hdr[2] = byte(n >> 8)
		hdr[3] = byte(n)
		hlen = 4
	default:
		hdr[1] = 127
		for i := 0; i < 8; i++ {
			hdr[2+i] = byte(uint64(n) >> (56 - 8*i))
		}
		hlen = 10
	}
	if _, err := c.Write(hdr[:hlen]); err != nil {
		return err
	}
	_, err := c.Write(payload)
	return err
}

// -wsp：按间隔发 ping，服务端回 pong，连接保持可用。
func TestWSPingKeepalive(t *testing.T) {
	var mu sync.Mutex
	pings := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hj, ok := w.(http.Hijacker)
		if !ok {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		conn, brw, err := hj.Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = fmt.Fprintf(conn,
			"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n",
			wsAccept(r.Header.Get("Sec-WebSocket-Key")))

		wc := &wsConn{c: conn, br: brw.Reader, done: make(chan struct{})}
		for {
			op, payload, err := wc.readFrame()
			if err != nil {
				return
			}
			switch op {
			case 0x9: // ping → pong
				mu.Lock()
				pings++
				mu.Unlock()
				_ = writeServerFrame(conn, 0xA, payload)
			case 0x8:
				return
			}
		}
	}))
	defer srv.Close()

	sink := &wsSink{
		url:     "ws" + srv.URL[len("http"):] + "/events",
		timeout: 2 * time.Second,
		ping:    30 * time.Millisecond,
		wait:    300 * time.Millisecond, // window==interval 是零容忍，测试里留余量
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := sink.Send(ctx, []byte(`{"seq":1}`)); err != nil {
		t.Fatalf("first send failed: %v", err)
	}
	time.Sleep(250 * time.Millisecond)

	mu.Lock()
	got := pings
	mu.Unlock()
	if got < 2 {
		t.Fatalf("want at least 2 pings, got %d", got)
	}

	// 保活期间连接必须仍然可用。
	if err := sink.Send(ctx, []byte(`{"seq":2}`)); err != nil {
		t.Fatalf("connection should still be usable after keepalive: %v", err)
	}
	sink.Close()
}

// -wsp 的判定是严格的：pong 不在下一个 ping 之前回来就断开重连。
func TestWSPingTimeoutReconnects(t *testing.T) {
	var mu sync.Mutex
	handshakes := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hj, ok := w.(http.Hijacker)
		if !ok {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		conn, brw, err := hj.Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		mu.Lock()
		handshakes++
		mu.Unlock()

		_, _ = fmt.Fprintf(conn,
			"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n",
			wsAccept(r.Header.Get("Sec-WebSocket-Key")))

		wc := &wsConn{c: conn, br: brw.Reader, done: make(chan struct{})}
		for {
			// 故意不回 pong。
			if _, _, err := wc.readFrame(); err != nil {
				return
			}
		}
	}))
	defer srv.Close()

	sink := &wsSink{
		url:     "ws" + srv.URL[len("http"):] + "/events",
		timeout: 2 * time.Second,
		ping:    30 * time.Millisecond,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := sink.Send(ctx, []byte(`{"seq":1}`)); err != nil {
		t.Fatalf("first send failed: %v", err)
	}
	// 两个间隔之后应已判定超时并掐断。
	time.Sleep(120 * time.Millisecond)
	// 下一次发送应触发重连（第二次握手）。
	if err := sink.Send(ctx, []byte(`{"seq":2}`)); err != nil {
		t.Fatalf("send after reconnect failed: %v", err)
	}

	mu.Lock()
	hs := handshakes
	mu.Unlock()
	if hs < 2 {
		t.Fatalf("want a re-handshake after the timeout (>=2), got %d", hs)
	}
	sink.Close()
}

func TestWSFrameRoundTrip(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	payloads := [][]byte{
		[]byte("short"),
		make([]byte, 200),   // 16 位长度
		make([]byte, 70000), // 64 位长度
	}
	for i := range payloads {
		for j := range payloads[i] {
			payloads[i][j] = byte(j)
		}
	}

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		br := bufio.NewReader(conn)
		wc := &wsConn{c: conn, br: br, done: make(chan struct{})}
		for range payloads {
			op, p, err := wc.readFrame()
			if err != nil || op != 0x1 {
				return
			}
			_ = p
		}
	}()

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	w := &wsConn{c: conn, br: bufio.NewReader(conn), done: make(chan struct{})}
	for _, p := range payloads {
		if err := w.WriteText(p); err != nil {
			t.Fatalf("write frame failed: %v", err)
		}
	}
}
