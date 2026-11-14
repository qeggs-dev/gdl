package aria2

import (
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"sync"

	"gdl/internal/core"
)

// CoreBackend 把 aria2 协议接到 gdl 内核上。
//
// gid 用任务号直接映射成 16 位十六进制：aria2 的 gid 就是 16 位十六进制串，
// 这样不需要额外一张表，重启后同一个任务号仍然是同一个 gid。
type CoreBackend struct {
	eng  *core.Engine
	mu   sync.Mutex
	meta map[string]taskMeta // gid → 创建时给的目录/文件名/源
}

type taskMeta struct {
	dir  string
	out  string
	uris []string
}

// NewCoreBackend 构造适配器。
func NewCoreBackend(eng *core.Engine) *CoreBackend {
	return &CoreBackend{eng: eng, meta: make(map[string]taskMeta)}
}

func gidOf(id core.TaskID) string { return fmt.Sprintf("%016x", uint64(id)) }

func taskIDOf(gid string) (core.TaskID, error) {
	v, err := strconv.ParseUint(gid, 16, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid gid: %s", gid)
	}
	return core.TaskID(v), nil
}

// Add 处理 aria2.addUri。
func (b *CoreBackend) Add(uris []string, opts map[string]string) (string, error) {
	if len(uris) == 0 {
		return "", errors.New("no usable URI")
	}
	spec := core.TaskSpec{URLs: uris}

	if d := opts["dir"]; d != "" {
		spec.Dir = d
	}
	if o := opts["out"]; o != "" {
		spec.Out = o
	}
	if s := opts["split"]; s != "" {
		if n, err := strconv.Atoi(s); err == nil && n > 0 {
			spec.Concurrency = n
		}
	}

	id, err := b.eng.AddTask(spec)
	if err != nil {
		return "", err
	}
	gid := gidOf(id)

	b.mu.Lock()
	b.meta[gid] = taskMeta{dir: spec.Dir, out: spec.Out, uris: uris}
	b.mu.Unlock()
	return gid, nil
}

// Pause 暂停一个任务。
func (b *CoreBackend) Pause(gid string) error {
	id, err := taskIDOf(gid)
	if err != nil {
		return err
	}
	return b.eng.Pause(id)
}

// Unpause 继续一个任务。
func (b *CoreBackend) Unpause(gid string) error {
	id, err := taskIDOf(gid)
	if err != nil {
		return err
	}
	return b.eng.Resume(id)
}

// Remove 取消一个任务。
func (b *CoreBackend) Remove(gid string) error {
	id, err := taskIDOf(gid)
	if err != nil {
		return err
	}
	return b.eng.Cancel(id)
}

// Status 返回单个任务的状态。
func (b *CoreBackend) Status(gid string) (Status, bool) {
	for _, st := range b.List() {
		if st.GID == gid {
			return st, true
		}
	}
	return Status{}, false
}

// List 返回全部任务。
func (b *CoreBackend) List() []Status {
	snap, _, cancel, err := b.eng.Attach()
	if err != nil {
		return nil
	}
	defer cancel()

	out := make([]Status, 0, len(snap.Tasks))
	for _, fr := range snap.Tasks {
		out = append(out, b.convert(fr))
	}
	return out
}

// Stat 汇总成 aria2 的 getGlobalStat。
func (b *CoreBackend) Stat() GlobalStat {
	var st GlobalStat
	for _, s := range b.List() {
		switch s.State {
		case "active":
			st.NumActive++
			st.Speed += s.Speed
		case "waiting", "paused":
			st.NumWaiting++
		default:
			st.NumStopped++
		}
	}
	return st
}

// Shutdown 停掉所有任务。aria2 的 shutdown 语义是「进程退出」，
// 这里只做到「停下载」，进程生命周期由调用方决定。
func (b *CoreBackend) Shutdown() error {
	for _, st := range b.List() {
		_ = b.Remove(st.GID)
	}
	return nil
}

func (b *CoreBackend) convert(fr core.TaskFrame) Status {
	gid := gidOf(fr.ID)

	b.mu.Lock()
	meta := b.meta[gid]
	b.mu.Unlock()

	// 优先用内核上报的真实落点：CLI 加的任务没有元数据，
	// 但 TaskFrame 里已经带了最终路径。
	path := fr.Path
	dir := meta.dir
	if path != "" {
		dir = filepath.Dir(path)
	} else if meta.out != "" {
		path = filepath.Join(dir, meta.out)
	}
	if dir == "" {
		dir = "."
	}

	st := Status{
		GID:         gid,
		State:       ariaState(fr.State),
		Total:       fr.Total,
		Completed:   fr.Completed,
		Speed:       fr.Speed,
		Connections: fr.Inflight,
		Dir:         dir,
		Path:        path,
		URIs:        meta.uris,
	}
	if fr.State == core.StateFailed {
		st.ErrCode = "1"
		st.ErrMessage = fr.Err
	}
	return st
}

// ariaState 把内核状态翻译成 aria2 的状态字。
func ariaState(s core.TaskState) string {
	switch s {
	case core.StateActive:
		return "active"
	case core.StatePaused:
		return "paused"
	case core.StateComplete:
		return "complete"
	case core.StateFailed:
		return "error"
	case core.StateRemoved:
		return "removed"
	default:
		return "waiting"
	}
}
