package core

import (
	"context"
	"net/http/httptest"
	"testing"
)

// 探针在文件比探测窗口还小时，应当直接把整份文件读下来并标 complete。
func TestProbeCompletesTinyFile(t *testing.T) {
	data := makeData(32<<10, 7)
	tf := &testFile{data: data, chunk: 8 << 10}
	srv := httptest.NewServer(tf)
	defer srv.Close()

	ln := &lane{id: 0, url: srv.URL + "/t", cli: srv.Client()}
	res := probeLane(context.Background(), ln, 64<<10, "", false, nil, true)
	t.Logf("total=%d rangeOK=%v complete=%v len(prefix)=%d err=%v",
		res.total, res.rangeOK, res.complete, len(res.prefix), res.err)
	if res.err != nil {
		t.Fatalf("探测失败: %v", res.err)
	}
	if !res.complete {
		t.Fatalf("32 KiB 文件配 64 KiB 探测窗口，应当整份读完：total=%d prefix=%d", res.total, len(res.prefix))
	}
}
