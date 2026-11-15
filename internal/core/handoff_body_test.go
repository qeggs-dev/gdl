package core

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
)

// 单独验证：200 + Content-Length 的响应体，能否被"先读一段、再接着读完"。
func TestHandoffBodyIsReadableAfterPartialRead(t *testing.T) {
	data := makeData(2<<20, 31)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
	}))
	defer srv.Close()

	ctx := context.Background()
	req, _ := http.NewRequestWithContext(context.WithoutCancel(ctx), http.MethodGet, srv.URL, nil)
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	// 先读 64 KiB（模拟探针）
	head := make([]byte, 64<<10)
	if _, err := io.ReadFull(resp.Body, head); err != nil {
		t.Fatal(err)
	}
	// 再读完剩下的
	rest, err := io.ReadAll(resp.Body)
	t.Logf("head=%d rest=%d total=%d err=%v", len(head), len(rest), len(head)+len(rest), err)
	if err != nil {
		t.Fatalf("续读失败: %v", err)
	}
	if len(head)+len(rest) != len(data) {
		t.Fatalf("读到的字节数不对: %d vs %d", len(head)+len(rest), len(data))
	}
}
