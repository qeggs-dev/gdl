package core

import (
	"errors"
	"testing"
)

func TestBudgetConflicts(t *testing.T) {
	cases := []struct {
		name    string
		b       Budget
		wantErr bool
	}{
		{"defaults valid", DefaultBudget(), false},
		{"dp conflicts with pm", Budget{MaxConns: 16, Planner: PlannerDynamic, MinConns: 4}, true},
		{"dp conflicts with hpm", Budget{MaxConns: 16, Planner: PlannerDynamic, MinPerHost: 2}, true},
		{"dp without pm is valid", Budget{MaxConns: 16, Planner: PlannerDynamic}, false},
		{"pm greater than px", Budget{MaxConns: 4, MinConns: 8}, true},
		{"hpm greater than hpx", Budget{MaxConns: 16, MaxPerHost: 4, MinPerHost: 8}, true},
		{"rpm greater than rpx", Budget{MaxConns: 16, MultiHost: true, MaxHostsPerRes: 2, MinHostsPerRes: 3}, true},
		{"rpm>1 without mh", Budget{MaxConns: 16, MinHostsPerRes: 2}, true},
		{"seq conflicts with mh", Budget{MaxConns: 16, Seq: true, MultiHost: true}, true},
		{"seq conflicts with rpx", Budget{MaxConns: 16, Seq: true, MaxHostsPerRes: 2}, true},
		{"seq conflicts with faddr", Budget{MaxConns: 16, Seq: true, ForceAddr: true}, true},
		{"seq alone is valid", Budget{MaxConns: 16, Seq: true}, false},
		{"px must be positive", Budget{MaxConns: 0}, true},
	}
	for _, c := range cases {
		err := c.b.Validate()
		if c.wantErr != (err != nil) {
			t.Errorf("%s: got err=%v, wantErr=%v", c.name, err, c.wantErr)
		}
		if err != nil && !errors.Is(err, ErrBadBudget) {
			t.Errorf("%s: want ErrBadBudget, got %v", c.name, err)
		}
	}
}

func TestBudgetNormalize(t *testing.T) {
	// 没开 -mh 时 -rpx 应被钳到 1，并给出警告。
	b, warns := Budget{MaxConns: 8, MaxHostsPerRes: 4}.Normalize()
	if b.MaxHostsPerRes != 1 {
		t.Fatalf("MaxHostsPerRes=%d, want clamped to 1", b.MaxHostsPerRes)
	}
	if len(warns) == 0 {
		t.Fatal("clamping should emit a warning")
	}

	// 开了 -mh 则保留原值。
	b, _ = Budget{MaxConns: 8, MultiHost: true, MaxHostsPerRes: 4}.Normalize()
	if b.MaxHostsPerRes != 4 {
		t.Fatalf("MaxHostsPerRes=%d, want 4", b.MaxHostsPerRes)
	}

	// 单主机上限不得超过全局上限。
	b, _ = Budget{MaxConns: 3, MaxPerHost: 9}.Normalize()
	if b.MaxPerHost != 3 {
		t.Fatalf("MaxPerHost=%d, want clamped to 3", b.MaxPerHost)
	}
}

func sumAlloc(m map[TaskID]int) int {
	n := 0
	for _, v := range m {
		n += v
	}
	return n
}

func TestAllocateRespectsAbsorb(t *testing.T) {
	ds := []slotDemand{
		{ID: 1, Remain: 1000, Absorb: 1}, // 只剩一个片，只能吃 1 个
		{ID: 2, Remain: 1000, Absorb: 16},
	}
	got := allocate(8, ds, func(d slotDemand) float64 { return float64(d.Remain) }, 0)
	if got[1] > 1 {
		t.Fatalf("task 1 has an absorb cap of 1, got %d", got[1])
	}
	if sumAlloc(got) != 8 {
		t.Fatalf("total seats=%d, want exactly 8", sumAlloc(got))
	}
}

func TestAllocateNoStarvation(t *testing.T) {
	// 席位够：每个有剩余工作的任务至少 1。
	ds := []slotDemand{
		{ID: 1, Remain: 1000, Absorb: 8},
		{ID: 2, Remain: 1000, Absorb: 8},
		{ID: 3, Remain: 1000, Absorb: 8},
	}
	got := allocate(4, ds, func(d slotDemand) float64 { return float64(d.Remain) }, 0)
	for _, d := range ds {
		if got[d.ID] < 1 {
			t.Fatalf("task %d got 0 seats (must not starve), alloc=%v", d.ID, got)
		}
	}
	if sumAlloc(got) != 4 {
		t.Fatalf("total seats=%d, want 4", sumAlloc(got))
	}
}

func TestAllocateRotateWhenScarce(t *testing.T) {
	// 席位比任务少：轮转保证不同 tick 轮到不同任务。
	ds := []slotDemand{
		{ID: 1, Remain: 1000, Absorb: 8},
		{ID: 2, Remain: 1000, Absorb: 8},
		{ID: 3, Remain: 1000, Absorb: 8},
	}
	seen := map[TaskID]bool{}
	for tick := 0; tick < 6; tick++ {
		got := allocate(2, ds, func(d slotDemand) float64 { return float64(d.Remain) }, tick)
		if sumAlloc(got) != 2 {
			t.Fatalf("tick %d: total seats=%d, want 2", tick, sumAlloc(got))
		}
		for _, d := range ds {
			if got[d.ID] > 0 {
				seen[d.ID] = true
			}
		}
	}
	if len(seen) != 3 {
		t.Fatalf("rotation should cover all 3 tasks, got %v", seen)
	}
}

func TestAllocateProportional(t *testing.T) {
	// 按剩余量注水：剩余量大的拿得多，比例大致正确。
	ds := []slotDemand{
		{ID: 1, Remain: 9000, Absorb: 100},
		{ID: 2, Remain: 1000, Absorb: 100},
	}
	got := allocate(10, ds, func(d slotDemand) float64 { return float64(d.Remain) }, 0)
	if got[1] != 9 || got[2] != 1 {
		t.Fatalf("want 9/1, got %v", got)
	}
}

func TestAllocateSkipsFinished(t *testing.T) {
	ds := []slotDemand{
		{ID: 1, Remain: 0, Absorb: 8}, // 已完成，不该占席位
		{ID: 2, Remain: 100, Absorb: 8},
	}
	got := allocate(8, ds, func(d slotDemand) float64 { return float64(d.Remain) }, 0)
	if got[1] != 0 {
		t.Fatalf("a finished task must not take seats, got %v", got)
	}
	if got[2] != 8 {
		t.Fatalf("the remaining seats should all go to it, got %v", got)
	}
}

func TestAllocateWithFloor(t *testing.T) {
	ds := []slotDemand{
		{ID: 1, Remain: 1000, Absorb: 8},
		{ID: 2, Remain: 1000, Absorb: 8},
	}
	// 容量 8、保底 3：每人先拿 3，再看剩下 2 怎么分。
	got := allocateWithFloor(8, ds, func(d slotDemand) float64 { return float64(d.Remain) }, 3, 0)
	if got[1] < 3 || got[2] < 3 {
		t.Fatalf("floor not applied: %v", got)
	}
	if sumAlloc(got) != 8 {
		t.Fatalf("total seats=%d, want 8", sumAlloc(got))
	}

	// 保底超过容量时按容量给，不能超发。
	got = allocateWithFloor(4, ds, func(d slotDemand) float64 { return float64(d.Remain) }, 3, 0)
	if sumAlloc(got) > 4 {
		t.Fatalf("the floor must not exceed global capacity, got %v", got)
	}

	// 吸收上限小于保底时以吸收上限为准。
	ds2 := []slotDemand{{ID: 3, Remain: 100, Absorb: 1}}
	got = allocateWithFloor(8, ds2, func(d slotDemand) float64 { return float64(d.Remain) }, 3, 0)
	if got[3] > 1 {
		t.Fatalf("must not exceed the absorb cap, got %v", got)
	}
}
