package core

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// 上报头与下载头是两套保留名单，不能互相顶替。
func TestParsePushHeaders(t *testing.T) {
	h, err := ParsePushHeaders([]string{"Authorization: Bearer abc", "X-Tenant: t1"})
	if err != nil {
		t.Fatalf("normal push headers must not fail: %v", err)
	}
	if got := h.Get("Authorization"); got != "Bearer abc" {
		t.Fatalf("Authorization=%q", got)
	}

	for _, bad := range []string{"Host: evil", "Upgrade: h2c", "Sec-WebSocket-Key: x", "Content-Length: 9"} {
		if _, err := ParsePushHeaders([]string{bad}); err == nil {
			t.Errorf("%q is a reserved push header, should be rejected", bad)
		}
	}

	// -hds 允许 User-Agent，-ppa 也允许；但 Range 只对下载受限。
	if _, err := ParsePushHeaders([]string{"Range: bytes=0-1"}); err != nil {
		t.Errorf("Range is not a reserved push header, must not be rejected: %v", err)
	}
	if _, err := ParseHeaders([]string{"Authorization: x"}); err != nil {
		t.Errorf("Authorization is not a reserved download header, must not be rejected: %v", err)
	}
}

// 鉴权头要真的出现在批量上报的请求上。
func TestPushAuthHeaderBatch(t *testing.T) {
	var mu sync.Mutex
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		got = r.Header.Get("Authorization")
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	p, err := newPusher(srv.URL, "ua", time.Second, PushBatch, 0, 0,
		http.Header{"Authorization": []string{"Bearer token-1"}}, nil)
	if err != nil || p == nil {
		t.Fatalf("newPusher: %v", err)
	}
	p.enqueue(Event{Kind: EvAdded, Task: 1})
	p.flush(false)

	mu.Lock()
	defer mu.Unlock()
	if got != "Bearer token-1" {
		t.Fatalf("push request did not carry the auth header, got %q", got)
	}
}

// 鉴权头也要出现在 WebSocket 的握手请求里。
func TestPushAuthHeaderWebSocket(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	got := make(chan string, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		br := bufio.NewReader(conn)
		tp := textproto.NewReader(br)
		if _, err := tp.ReadLine(); err != nil {
			return
		}
		hdr, err := tp.ReadMIMEHeader()
		if err != nil {
			return
		}
		got <- hdr.Get("Authorization")
		_, _ = conn.Write([]byte("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " +
			wsAccept(hdr.Get("Sec-WebSocket-Key")) + "\r\n\r\n"))
		wc := &wsConn{c: conn, br: br, done: make(chan struct{})}
		for {
			if _, _, err := wc.readFrame(); err != nil {
				return
			}
		}
	}()

	srv := httptest.NewServer(http.NotFoundHandler())
	defer srv.Close()
	_ = srv

	sink := &wsSink{
		url:     "ws://" + ln.Addr().String() + "/events",
		timeout: 2 * time.Second,
		hdr:     http.Header{"Authorization": []string{"Bearer ws-token"}},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := sink.Send(ctx, []byte(`{"seq":1}`)); err != nil {
		t.Fatalf("send failed: %v", err)
	}
	sink.Close()

	select {
	case h := <-got:
		if h != "Bearer ws-token" {
			t.Fatalf("handshake did not carry the auth header, got %q", h)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no handshake request received")
	}
}

// 失败后退避：同样的时间里请求次数必须显著少于 flush 次数。
func TestPushBackoff(t *testing.T) {
	var reqs int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&reqs, 1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	p, err := newPusher(srv.URL, "ua", 10*time.Millisecond, PushBatch, 0, 0, nil, nil)
	if err != nil || p == nil {
		t.Fatalf("newPusher: %v", err)
	}

	// 直接驱动 flush：500ms 内每 5ms 一次机会，共 100 次。
	start := time.Now()
	for i := 0; i < 100; i++ {
		p.enqueue(Event{Kind: EvAdded, Task: TaskID(i)})
		p.flush(false)
		time.Sleep(5 * time.Millisecond)
	}
	elapsed := time.Since(start)
	got := atomic.LoadInt32(&reqs)

	// 250ms 起翻倍：500ms 内正常只该有 2~3 次。
	if got > 6 {
		t.Fatalf("backoff had no effect: %v elapsed with %d requests", elapsed, got)
	}
	if got < 2 {
		t.Fatalf("there should have been several attempts, got %d", got)
	}

	// 关键事件不能因为失败而丢。
	p.mu.Lock()
	queued := len(p.critical)
	p.mu.Unlock()
	if queued == 0 {
		t.Fatal("key events should return to the queue after failure, but it was empty")
	}
}

// 成功一次之后退避必须复位，否则端点恢复后要等很久才继续。
func TestPushBackoffResets(t *testing.T) {
	var fail atomic.Bool
	fail.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fail.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		var b pushBatch
		_ = json.NewDecoder(r.Body).Decode(&b)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	p, _ := newPusher(srv.URL, "ua", 10*time.Millisecond, PushBatch, 0, 0, nil, nil)
	for i := 0; i < 3; i++ {
		p.enqueue(Event{Kind: EvAdded, Task: 1})
		p.flush(false)
		time.Sleep(10 * time.Millisecond)
	}
	p.mu.Lock()
	bo := p.backoff
	p.mu.Unlock()
	if bo <= 0 {
		t.Fatal("there should be a backoff after failure")
	}

	fail.Store(false)
	// 跳过退避窗口后成功一次，退避应清零。
	p.mu.Lock()
	p.nextTry = time.Time{}
	p.mu.Unlock()
	p.enqueue(Event{Kind: EvAdded, Task: 2})
	p.flush(false)

	p.mu.Lock()
	bo2 := p.backoff
	nt := p.nextTry
	p.mu.Unlock()
	if bo2 != 0 || !nt.IsZero() {
		t.Fatalf("backoff should reset after success, got backoff=%v nextTry=%v", bo2, nt)
	}
}

// 保留头报错的文案要说明是「上报请求头」而不是下载的。
func TestPushHeaderErrorMentionsKind(t *testing.T) {
	_, err := ParsePushHeaders([]string{"Upgrade: h2c"})
	if err == nil || !strings.Contains(err.Error(), "push request header") {
		t.Fatalf("the error should mention push request headers, got %v", err)
	}
}
