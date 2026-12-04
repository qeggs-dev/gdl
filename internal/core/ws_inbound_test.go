package core

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// 服务端经 WS 下发的文本帧必须交给 Options.Inbound（动态提交新任务的入口）。
func TestWSInboundTextReachesCallback(t *testing.T) {
	inbound := make(chan string, 4)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
		// 等客户端把第一条事件推上来（说明连接已建立且可用），再下发任务。
		for {
			op, _, err := wc.readFrame()
			if err != nil {
				return
			}
			if op == 0x1 {
				break
			}
		}
		_ = wc.WriteText([]byte(`{"type":"add","tasks":[{"urls":["http://127.0.0.1:1/x"]}]}`))
		// 保持连接一小会儿，等客户端处理完
		time.Sleep(150 * time.Millisecond)
	}))
	defer srv.Close()

	p, err := newPusher(srv.URL, "ua", 10*time.Millisecond, PushWebSocket, 0, 0, nil,
		func(payload []byte) { inbound <- string(payload) })
	if err != nil || p == nil {
		t.Fatalf("newPusher: %v", err)
	}
	defer p.stopNow()

	p.enqueue(Event{Kind: EvAdded, Task: 1})
	p.flush(false)

	select {
	case got := <-inbound:
		if len(got) == 0 {
			t.Fatal("回调收到的载荷为空")
		}
		t.Logf("收到入站帧: %s", got)
	case <-time.After(5 * time.Second):
		t.Fatal("服务端下发的文本帧没有到达回调")
	}
}

// 没有设置 Inbound 时，入站帧不应该引起 panic 或阻塞。
func TestWSInboundAbsentIsHarmless(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hj, ok := w.(http.Hijacker)
		if !ok {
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
		_ = wc.WriteText([]byte(`{"type":"add","tasks":[]}`))
		time.Sleep(200 * time.Millisecond)
	}))
	defer srv.Close()

	p, err := newPusher(srv.URL, "ua", 10*time.Millisecond, PushWebSocket, 0, 0, nil, nil)
	if err != nil || p == nil {
		t.Fatalf("newPusher: %v", err)
	}
	defer p.stopNow()
	p.enqueue(Event{Kind: EvAdded, Task: 1})
	p.flush(false)
	time.Sleep(300 * time.Millisecond) // 不 panic、不卡住即可
}
