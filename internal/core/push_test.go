package core

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestParseHeaders(t *testing.T) {
	h, err := ParseHeaders([]string{"Referer: https://a.example/", "Cookie: k=v", "X-Trace: 1", "X-Trace: 2"})
	if err != nil {
		t.Fatalf("normal headers must not fail: %v", err)
	}
	if got := h.Get("Referer"); got != "https://a.example/" {
		t.Fatalf("Referer=%q", got)
	}
	if len(h.Values("X-Trace")) != 2 {
		t.Fatalf("X-Trace should have two values, got %v", h.Values("X-Trace"))
	}

	for _, bad := range []string{"Range: bytes=0-1", "Host: evil", "Content-Length: 9", "Accept-Encoding: gzip", "Transfer-Encoding: chunked", "Connection: close"} {
		if _, err := ParseHeaders([]string{bad}); err == nil {
			t.Errorf("%q is a reserved header, should be rejected", bad)
		} else if !strings.Contains(err.Error(), "cannot be overridden") {
			t.Errorf("%q error should explain why, got %v", bad, err)
		}
	}

	if _, err := ParseHeaders([]string{"没有冒号"}); err == nil {
		t.Error("a missing colon should fail")
	}
}

// -hds 的请求头要真的出现在探测与分片请求上。
func TestHeadersAppliedToRequests(t *testing.T) {
	data := makeData(1<<20, 61)
	tf := &testFile{data: data}
	var mu sync.Mutex
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if v := r.Header.Get("X-Test"); v != "" {
			mu.Lock()
			seen = append(seen, v)
			mu.Unlock()
		}
		tf.ServeHTTP(w, r)
	}))
	defer srv.Close()

	h := newBudgetHarness(t, DefaultBudget())
	h.eng.opts.Headers = http.Header{"X-Test": []string{"hello"}}

	id := h.add(TaskSpec{URLs: []string{srv.URL + "/h"}, Dir: h.dir, Out: "h.bin", SHA256: sha256hex(data)})
	mustWait(t, h, id)

	mu.Lock()
	n := len(seen)
	mu.Unlock()
	if n < 2 {
		t.Fatalf("both probe and chunk requests should carry the custom header, hit %d times", n)
	}
}

// -pp：事件要真的推到 <base>/events，且带分类。
func TestPushEvents(t *testing.T) {
	var mu sync.Mutex
	var batches []pushBatch
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/events" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var b pushBatch
		if err := json.NewDecoder(r.Body).Decode(&b); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		batches = append(batches, b)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	data := makeData(1<<20, 62)
	tf := &testFile{data: data}
	dl := httptest.NewServer(tf)
	defer dl.Close()

	dir := workDir(t)
	opts := DefaultOptions()
	opts.StateDir = dir
	opts.PushURL = srv.URL
	opts.PushInterval = 20 * time.Millisecond
	opts.Budget = DefaultBudget()
	e := New(opts)
	e.Start(context.Background())
	t.Cleanup(e.Close)

	id, err := e.AddTask(TaskSpec{
		URLs: []string{dl.URL + "/p"}, Dir: dir, Out: "p.bin", SHA256: sha256hex(data),
	})
	if err != nil {
		t.Fatalf("AddTask: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30 * time.Second)
	defer cancel()
	if err := e.Wait(ctx, id); err != nil {
		t.Fatalf("download failed: %v", err)
	}

	// 等最后一批上报落地。
	deadline := time.Now().Add(3 * time.Second)
	var kinds map[EventKind]bool
	for time.Now().Before(deadline) {
		mu.Lock()
		kinds = map[EventKind]bool{}
		for _, b := range batches {
			for _, ev := range b.Events {
				kinds[ev.Kind] = true
			}
		}
		mu.Unlock()
		if kinds[EvVerifyOK] && kinds[EvCompleted] {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	for _, want := range []EventKind{EvAdded, EvMeta, EvStarted, EvVerifyStart, EvVerifyOK, EvCompleted} {
		if !kinds[want] {
			t.Errorf("push is missing event %s, got %v", want, kinds)
		}
	}
}

// 校验失败要报出 hash 分类。
func TestPushVerifyFail(t *testing.T) {
	var mu sync.Mutex
	var got []Event
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var b pushBatch
		if err := json.NewDecoder(r.Body).Decode(&b); err == nil {
			mu.Lock()
			got = append(got, b.Events...)
			mu.Unlock()
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	data := makeData(512<<10, 63)
	dl := httptest.NewServer(&testFile{data: data})
	defer dl.Close()

	dir := workDir(t)
	opts := DefaultOptions()
	opts.StateDir = dir
	opts.PushURL = srv.URL
	opts.PushInterval = 20 * time.Millisecond
	opts.Budget = DefaultBudget()
	e := New(opts)
	e.Start(context.Background())
	t.Cleanup(e.Close)

	id, err := e.AddTask(TaskSpec{
		URLs: []string{dl.URL + "/v"}, Dir: dir, Out: "v.bin", SHA256: strings.Repeat("0", 64),
	})
	if err != nil {
		t.Fatalf("AddTask: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30 * time.Second)
	defer cancel()
	if err := e.Wait(ctx, id); err == nil {
		t.Fatal("want verification to fail")
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		found := false
		for _, ev := range got {
			if ev.Kind == EvVerifyFail && ev.ErrKind == ErrKindHash {
				found = true
			}
		}
		mu.Unlock()
		if found {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no checksum-failure event with the hash kind was received")
}
