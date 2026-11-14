package core

import (
	"testing"
	"time"
)

// newStickyTask 造一个只有主机组、没有真实网络的任务，用来单测粘连判定。
func newStickyTask(minPerHost int, speeds ...int64) *task {
	t := &task{minPerHost: minPerHost}
	for i, s := range speeds {
		g := &hostGroup{key: string(rune('a' + i)), cap: 1, speed: s, inflight: 1}
		t.hosts = append(t.hosts, g)
	}
	return t
}

// 慢主机在连续两个窗口后被收回粘连权。
func TestStickyReleaseSlowHost(t *testing.T) {
	tk := newStickyTask(1, 1000, 100) // b 只有 a 的 10%

	tk.updateSticky()
	if tk.hosts[1].stickyOff {
		t.Fatal("taking it back after a single window is too eager")
	}
	tk.updateSticky()
	if !tk.hosts[1].stickyOff {
		t.Fatal("two slow windows in a row should reclaim stickiness")
	}
	if tk.hosts[0].stickyOff {
		t.Fatal("a fast host must not be reclaimed")
	}
}

// 收回之后，恢复到足够快并稳定两个窗口就还回去。
func TestStickyRestoreFastHost(t *testing.T) {
	tk := newStickyTask(1, 1000, 100)
	tk.updateSticky()
	tk.updateSticky()
	if !tk.hosts[1].stickyOff {
		t.Fatal("the first two windows should already be reclaimed")
	}

	// 提速到 60%，两个窗口后归还。
	tk.hosts[1].speed = 600
	tk.updateSticky()
	if !tk.hosts[1].stickyOff {
		t.Fatal("returning it after a single window is too eager")
	}
	tk.updateSticky()
	if tk.hosts[1].stickyOff {
		t.Fatal("two fast windows in a row should hand stickiness back")
	}
}

// 两档阈值之间（30%~50%）不应频繁翻转。
func TestStickyDeadBand(t *testing.T) {
	tk := newStickyTask(1, 1000, 400) // 40%，落在迟滞带里
	for i := 0; i < 5; i++ {
		tk.updateSticky()
	}
	if tk.hosts[1].stickyOff {
		t.Fatal("a host inside the hysteresis band must not be reclaimed")
	}

	// 已在收回状态时，落回迟滞带也不该立刻归还。
	tk.hosts[1].stickyOff = true
	for i := 0; i < 5; i++ {
		tk.updateSticky()
	}
	if !tk.hosts[1].stickyOff {
		t.Fatal("must not hand back inside the hysteresis band")
	}
}

// 空闲主机不参与判定：它速度衰减到 0，不代表它慢。
func TestStickyIgnoresIdleHost(t *testing.T) {
	tk := newStickyTask(1, 1000, 0)
	tk.hosts[1].inflight = 0 // 没有在飞请求
	for i := 0; i < 5; i++ {
		tk.updateSticky()
	}
	if tk.hosts[1].stickyOff {
		t.Fatal("an idle host must not be judged slow")
	}
}

// 没有开 -hpm 时不做任何粘连调整。
func TestStickyDisabledWithoutHpm(t *testing.T) {
	tk := newStickyTask(0, 1000, 100)
	for i := 0; i < 5; i++ {
		tk.updateSticky()
	}
	if tk.hosts[1].stickyOff {
		t.Fatal("stickiness must not change without -hpm")
	}
}

// 收回粘连权后，pickLane 的第一轮（粘连优先）必须跳过这台主机。
func TestStickyOffSkipsStickyPass(t *testing.T) {
	slow := &lane{id: 0, cap: 2, state: LaneHealthy}
	fast := &lane{id: 1, cap: 2, state: LaneHealthy}
	tk := &task{
		minPerHost: 1,
		lanes:      []*lane{slow, fast},
		primary:    map[string]bool{"a": true, "b": true},
	}
	gn := &hostGroup{key: "a", lanes: []*lane{slow}, cap: 2, stickyOff: true}
	gf := &hostGroup{key: "b", lanes: []*lane{fast}, cap: 2}
	slow.host, fast.host = gn, gf
	tk.hosts = []*hostGroup{gn, gf}

	// 第一轮要求 stickyOnly：被收回的那台必须被跳过（选中另一台是正常的）。
	if ln := tk.pickLanePass(nil, time.Now(), true, true); ln != nil && ln.id == 0 {
		t.Fatalf("the stickyOff host must not appear in a sticky round, picked %d", ln.id)
	}
	// 第二轮（不限粘连）应能选到它。
	if ln := tk.pickLanePass(nil, time.Now(), true, false); ln == nil {
		t.Fatal("a non-sticky round should still be able to use this host")
	}
}
