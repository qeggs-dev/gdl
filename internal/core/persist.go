package core

import (
	"encoding/json"
	"strings"
	"os"
	"path/filepath"
	"time"
)

const stateFileName = "gdl-state.json"

// persistedTask 是断点续传的落盘形态。
//
// 只存「已落盘的区间」，不存片列表：片可以从区间和总长重新算出来，
// 存两份迟早会不一致。
type persistedTask struct {
	ID          int64      `json:"id"`
	URLs        []string   `json:"urls"`
	Proxies     []string   `json:"proxies,omitempty"`
	Dir         string     `json:"dir"`
	Out         string     `json:"out"`
	SHA256      string     `json:"sha256,omitempty"`
	Total       int64      `json:"total"`
	Done        [][2]int64 `json:"done"`
	PieceSize   int64      `json:"pieceSize,omitempty"`
	Concurrency int        `json:"concurrency,omitempty"`
}

type persistedFile struct {
	Ver     string          `json:"ver"`
	SavedAt time.Time       `json:"savedAt"`
	Tasks   []persistedTask `json:"tasks"`
}

func statePath(dir string) string { return filepath.Join(dir, stateFileName) }

func loadState(dir string) map[string]persistedTask {
	out := make(map[string]persistedTask)
	if dir == "" {
		return out
	}
	data, err := os.ReadFile(statePath(dir))
	if err != nil {
		return out
	}
	var pf persistedFile
	if err := json.Unmarshal(data, &pf); err != nil {
		return out
	}
	for _, t := range pf.Tasks {
		if t.Total <= 0 {
			continue
		}
		out[filepath.Join(t.Dir, t.Out)] = t
	}
	return out
}

// saveState 只做「采样 + 投递」：真正的磁盘写入在独立 goroutine 里完成。
//
// 本机带文件过滤驱动，一次状态文件落盘可能要上百毫秒；把它压在调度循环上，
// 直接表现为命令延迟和派发抖动，所以写盘必须离开所有者线程。
func (e *Engine) saveState() {
	data := e.encodeState()
	if len(data) == 0 {
		return
	}
	select {
	case e.saveCh <- data:
	default:
		// 队列里已有一份更旧的：丢掉它，换成最新的。
		select {
		case <-e.saveCh:
		default:
		}
		select {
		case e.saveCh <- data:
		default:
		}
	}
}

// encodeState 在所有者线程里做一份快照（纯内存，不碰磁盘）。
func (e *Engine) encodeState() []byte {
	if e.opts.StateDir == "" {
		return nil
	}
	pf := persistedFile{Ver: "gdl1", SavedAt: time.Now()}
	for _, id := range e.order {
		t := e.tasks[id]
		if t == nil || t.total <= 0 {
			continue
		}
		switch t.state {
		case StateComplete, StateRemoved, StateFailed:
			continue
		}
		if t.seq {
			continue // -seq 明确拒绝续传，不写状态
		}
		pt := persistedTask{
			ID:          int64(t.id),
			URLs:        t.spec.URLs,
			Proxies:     t.spec.Proxies,
			Dir:         t.spec.Dir,
			Out:         t.spec.Out,
			SHA256:      t.spec.SHA256,
			Total:       t.total,
			PieceSize:   t.pieceSize,
			Concurrency: t.conc,
		}
		for _, s := range t.rs.Spans() {
			pt.Done = append(pt.Done, [2]int64{s.Start, s.End})
		}
		pf.Tasks = append(pf.Tasks, pt)
	}

	data, err := json.MarshalIndent(pf, "", "  ")
	if err != nil {
		return nil
	}
	return data
}

// stateWriter 是状态文件的唯一写者。
func (e *Engine) stateWriter() {
	defer e.wg.Done()
	for {
		select {
		case <-e.ctx.Done():
			return
		case data := <-e.saveCh:
			writeStateFile(e.opts.StateDir, data)
		}
	}
}

// writeStateFile 原子落盘：先写 tmp 再改名。
func writeStateFile(dir string, data []byte) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return
	}
	final := statePath(dir)
	tmp := final + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return
	}
	_ = os.Rename(tmp, final)
}

// takeResume 取出并移除某条路径的续传记录。
// 移除是刻意的：同一条记录只接一次，避免两个任务抢同一份旧账本。
func (e *Engine) takeResume(finalPath string) (persistedTask, bool) {
	st, ok := e.resume[finalPath]
	if ok {
		delete(e.resume, finalPath)
	}
	return st, ok
}

func (e *Engine) removeState(t *task) {
	if _, ok := e.resume[t.finalPath]; ok {
		delete(e.resume, t.finalPath)
		e.saveState()
	}
}

// Unfinished 返回上次退出时**还没下完、可以续传**的任务。
//
// 状态文件的格式归内核所有：上层（比如 daemon）不该自己去解那份 JSON，
// 否则内核一改格式，上层就静默失效。这里把「读 + 过滤」收进内核，
// 调用方只需要拿到 TaskSpec 再 AddTask 一遍——账本会在 initTask 里自动接上。
//
// 读的是 New 时载入内存的那份快照，所以必须在没有并发写状态时调用；
// 因此走 e.do 走调度 goroutine，而不是直接摸 e.resume。
func (e *Engine) Unfinished() []TaskSpec {
	var out []TaskSpec
	_ = e.do(func(eng *Engine) error {
		seen := make(map[string]bool, len(eng.resume))
		for key, pt := range eng.resume {
			if pt.Total <= 0 || len(pt.URLs) == 0 || strings.TrimSpace(pt.Out) == "" {
				continue
			}
			if seen[key] {
				continue
			}
			seen[key] = true
			out = append(out, TaskSpec{
				URLs:        pt.URLs,
				Proxies:     pt.Proxies,
				Dir:         pt.Dir,
				Out:         pt.Out,
				SHA256:      pt.SHA256,
				PieceSize:   pt.PieceSize,
				Concurrency: pt.Concurrency,
			})
		}
		return nil
	})
	return out
}