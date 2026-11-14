package daemon

// 这里的东西**只给测试用**：生产代码已经改成调 core.Engine.Unfinished()，
// 不再镜像内核的状态文件格式。但测试需要直接读那份文件来做断言
// （比如「停止后状态文件里确实有 done 区间」），所以留在测试里。

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const stateFileName = "gdl-state.json"

func statePath(stateDir string) string { return filepath.Join(stateDir, stateFileName) }

// stateFile 对应 core 的 persistedFile（仅测试断言用）。
type stateFile struct {
	Ver     string      `json:"ver"`
	SavedAt string      `json:"savedAt"`
	Tasks   []stateTask `json:"tasks"`
}

// stateTask 对应 core 的 persistedTask（仅测试断言用）。
type stateTask struct {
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

func loadUnfinished(stateDir string) ([]stateTask, error) {
	data, err := os.ReadFile(statePath(stateDir))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var pf stateFile
	if err := json.Unmarshal(data, &pf); err != nil {
		return nil, fmt.Errorf("%s is not valid JSON: %w", statePath(stateDir), err)
	}

	out := make([]stateTask, 0, len(pf.Tasks))
	seen := make(map[string]bool, len(pf.Tasks))
	for _, t := range pf.Tasks {
		if t.Total <= 0 || len(t.URLs) == 0 || strings.TrimSpace(t.Out) == "" {
			continue
		}
		key := filepath.Join(t.Dir, t.Out)
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, t)
	}
	return out, nil
}

// doneBytes 是已落盘区间总和，只用于测试断言与日志。
func (t stateTask) doneBytes() int64 {
	var n int64
	for _, s := range t.Done {
		if s[1] > s[0] {
			n += s[1] - s[0]
		}
	}
	return n
}
