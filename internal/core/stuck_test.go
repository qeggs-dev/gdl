package core

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"
)

// 回归：一个片被所有通道都标记过失败时，任务必须失败，不能永远挂着。
//
// 线上症状是：.part 停在某个大小、没有 tick、没有 completed/failed，
// 状态文件里留着几段补不上的缺口。根因是 checkBlocked 只看了「有没有可用通道」，
// 没看「剩余片还能不能被任何通道接走」——通道是 healthy 的，于是阻塞计时被清零。
func TestStuckPiecesFailInsteadOfHang(t *testing.T) {
	data := makeData(2<<20, 501)
	tf := &testFile{data: data, chunk: 64 << 10, chunkDelay: 20 * time.Millisecond}
	srv := httptest.NewServer(tf)
	defer srv.Close()

	dir := workDir(t)
	b := DefaultBudget()
	b.MaxConns = 4
	b.MaxPerHost = 2

	e := New(Options{
		TickInterval: 20 * time.Millisecond,
		PieceSize:    256 << 10,
		MinPieceSize: 64 << 10,
		ProbeSize:    16 << 10,
		ProbeTimeout: 3 * time.Second,
		BlockTimeout: 600 * time.Millisecond, // 缩短，测试才跑得快
		Budget:       b,
	})
	e.Start(context.Background())
	defer e.Close()

	id, err := e.AddTask(TaskSpec{
		URLs: []string{srv.URL + "/a"}, Dir: dir, Out: "a.bin",
	})
	if err != nil {
		t.Fatalf("AddTask: %v", err)
	}

	// 等任务真正开始。这里只读已发布的帧（frameOf 是线程安全的），
	// 绝不直接摸引擎内部结构——那会和调度 goroutine 抢数据。
	deadline := time.Now().Add(10 * time.Second)
	for {
		if fr, ok := e.frameOf(id); ok && fr.State == StateActive && fr.Pending > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("任务没有进入可派发状态")
		}
		time.Sleep(5 * time.Millisecond)
	}

	e.do(func(eng *Engine) error {
		tk := eng.tasks[id]
		// 先把在飞请求全部作废，避免它们完成后又把状态推进了。
		for j := range tk.inflight {
			j.abort = abortRemove
			j.cancel()
		}
		for _, p := range tk.pieces {
			for _, ln := range tk.lanes {
				p.markFailed(ln.id, maxAttemptsPerLane)
			}
		}
		return nil
	})

	// 必须在一个 BlockTimeout 之后以失败收场，而不是挂住。
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	err = e.Wait(ctx, id)
	if err == nil {
		t.Fatal("所有通道都用尽的片应当让任务失败，实际成功完成了")
	}
	if ctx.Err() != nil {
		t.Fatalf("任务挂住了：等满 15s 仍未收场（%v）", err)
	}
	t.Logf("按预期失败: %v", err)
}
