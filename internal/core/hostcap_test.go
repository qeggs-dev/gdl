package core

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"
)

// 单主机上限必须是**全局**的：两个任务打同一个主机，合计也不能超过 -hpx。
//
// 现在的实现里 hostGroup 是按任务建的，每个任务各持一份上限，
// 于是两个任务能把这个主机撑到 2×-hpx。这个用例就是盯这条。
func TestHostCapIsGlobalAcrossTasks(t *testing.T) {
	const perHost = 2

	// 两个任务下同一份内容（只是输出文件名不同）：内容一样才好用一个服务器，
	// 也才能让它们落在同一个 host key 上。
	dataA := makeData(2<<20, 231)

	// 关键：两个任务用**同一个服务器**（同一 host:port），只是路径不同。
	tfA := &testFile{data: dataA, chunk: 64 << 10, chunkDelay: 40 * time.Millisecond}
	srvA := httptest.NewServer(tfA)
	defer srvA.Close()

	dir := workDir(t)
	b := DefaultBudget()
	b.MaxConns = 16
	b.MaxPerHost = perHost
	b.MultiHost = false
	b.MaxHostsPerRes = 1

	e := New(Options{
		TickInterval: 20 * time.Millisecond,
		PieceSize:    256 << 10,
		MinPieceSize: 64 << 10,
		ProbeSize:    16 << 10,
		ProbeTimeout: 3 * time.Second,
		BlockTimeout: 30 * time.Second,
		Budget:       b,
	})
	e.Start(context.Background())
	defer e.Close()

	idA, err := e.AddTask(TaskSpec{URLs: []string{srvA.URL + "/a"}, Dir: dir, Out: "a.bin", SHA256: sha256hex(dataA)})
	if err != nil {
		t.Fatalf("AddTask(A): %v", err)
	}
	idB, err := e.AddTask(TaskSpec{URLs: []string{srvA.URL + "/b"}, Dir: dir, Out: "b.bin", SHA256: sha256hex(dataA)})
	if err != nil {
		t.Fatalf("AddTask(B): %v", err)
	}

	// 用引擎自己发布的帧来采样：同一个 host key 上所有通道的在飞之和。
	peak := 0
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			sum := 0
			for _, id := range []TaskID{idA, idB} {
				if fr, ok := e.frameOf(id); ok {
					for _, lf := range fr.Lanes {
						if lf.Inflight > 0 {
							sum += lf.Inflight
						}
					}
				}
			}
			if sum > peak {
				peak = sum
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	for _, id := range []TaskID{idA, idB} {
		if err := e.Wait(ctx, id); err != nil {
			t.Fatalf("task %d failed: %v", id, err)
		}
	}
	close(stop)

	t.Logf("in-flight peak on one host = %d (-hpx limit %d)", peak, perHost)
	if peak > perHost {
		t.Fatalf("per-host cap not applied across tasks: peak %d > %d (each task counted separately)", peak, perHost)
	}
}
