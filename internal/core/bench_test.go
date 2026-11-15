package core

import (
	"context"
	"math"
	"net/http/httptest"
	"fmt"
	"sort"
	"testing"
	"time"
)

// ---------------------------------------------------------------- 流体模拟
//
// 这一组用例不跑网络：给定「剩余量 + 吸收上限 + 全局容量」，用流体模型
// （每个席位每秒搬 1 单位）模拟 makespan。
//
// 它要回答的是「哪种分配策略能贴着下界 Σs/C」——把"感觉快多少"变成数字，
// 而且完全确定、不受机器负载影响。

// fluidPlan 是一次分配决策。
type fluidPlan map[TaskID]int

// planNaive 模拟「把全部容量堆给最大的那个文件」——不考虑吸收上限。
// 这是最直观的做法，也是把并发当"越大越好"的典型误用。
func planNaive(capacity int, remain map[TaskID]float64) fluidPlan {
	plan := fluidPlan{}
	var ids []TaskID
	for id, r := range remain {
		if r > 0 {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return plan
	}
	sort.Slice(ids, func(i, j int) bool { return remain[ids[i]] > remain[ids[j]] })

	// 全部容量只给最大的那个：多余的既不给别人，也不管它吃不吃得下。
	top := ids[0]
	x := capacity
	if float64(x) > remain[top] {
		x = int(math.Ceil(remain[top]))
	}
	plan[top] = x
	return plan
}

// planOurs 走真实的分配器：吸收上限夹逼 + 不饿死 + 整数化。
func planOurs(capacity int, remain map[TaskID]float64, absorb map[TaskID]int) fluidPlan {
	var ds []slotDemand
	for id, r := range remain {
		if r <= 0 {
			continue
		}
		ds = append(ds, slotDemand{ID: id, Remain: int64(math.Ceil(r)), Absorb: absorb[id]})
	}
	res := allocate(capacity, ds, func(d slotDemand) float64 { return float64(d.Remain) }, 0)
	return fluidPlan(res)
}

// simulate 跑一个 work-conserving 的事件循环，返回 makespan（秒）。
//
// 每到一个"某任务完成"的时刻就重新分配一次——这正是我们引擎每拍重解的抽象。
func simulate(policy string, capacity int, demands []slotDemand) float64 {
	remain := map[TaskID]float64{}
	absorb := map[TaskID]int{}
	for _, d := range demands {
		remain[d.ID] = float64(d.Remain)
		absorb[d.ID] = d.Absorb
	}

	t := 0.0
	for iter := 0; iter < 10000; iter++ {
		alive := false
		for _, r := range remain {
			if r > 0 {
				alive = true
				break
			}
		}
		if !alive {
			return t
		}

		var plan fluidPlan
		switch policy {
		case "naive":
			plan = planNaive(capacity, remain)
		default:
			plan = planOurs(capacity, remain, absorb)
		}

		next := math.Inf(1)
		// 实际推进速度受吸收上限约束：分给它 8 个席位，它也只能用 1 个，
		// 多出来的那些就是空转——naive 策略劣就劣在这里。
		eff := map[TaskID]int{}
		for id, x := range plan {
			if x > 0 && remain[id] > 0 {
				e := x
				if a := absorb[id]; a > 0 && e > a {
					e = a
				}
				eff[id] = e
				if d := remain[id] / float64(e); d < next {
					next = d
				}
			}
		}
		if math.IsInf(next, 1) {
			return math.Inf(1) // 有活却分不到任何席位：死锁
		}
		t += next
		for id, e := range eff {
			remain[id] -= next * float64(e)
			if remain[id] < 1e-9 {
				remain[id] = 0
			}
		}
	}
	return t
}

func lowerBound(capacity int, demands []slotDemand) float64 {
	var total float64
	bound := 0.0
	for _, d := range demands {
		total += float64(d.Remain)
		// 一个任务最快也就用满它的吸收上限
		if a := float64(d.Absorb); a > 0 {
			if b := float64(d.Remain) / a; b > bound {
				bound = b
			}
		}
	}
	if b := total / float64(capacity); b > bound {
		bound = b
	}
	return bound
}

// 场景一：大文件"吃不下"（吸收上限 1），把容量堆给它等于空转。
func TestFluidNaiveWastesCapacity(t *testing.T) {
	ds := []slotDemand{
		{ID: 1, Remain: 32, Absorb: 1}, // 大文件但只能一条连接
		{ID: 2, Remain: 64, Absorb: 8},
		{ID: 3, Remain: 64, Absorb: 8},
	}
	bound := lowerBound(8, ds)
	ours := simulate("ours", 8, ds)
	naive := simulate("naive", 8, ds)

	t.Logf("bound %.1f  ours %.1f  naive %.1f", bound, ours, naive)

	if ours > bound*1.01 {
		t.Fatalf("ours should track the lower bound: %.2f vs %.2f", ours, bound)
	}
	if naive <= bound*1.2 {
		t.Fatalf("naive should be clearly worse than the bound (the other two wait for it), got %.2f vs bound %.2f", naive, bound)
	}
}

// 场景二：任务多、容量小——不能饿死任何一个。
func TestFluidNoStarvation(t *testing.T) {
	ds := []slotDemand{
		{ID: 1, Remain: 4, Absorb: 8},
		{ID: 2, Remain: 4, Absorb: 8},
		{ID: 3, Remain: 4, Absorb: 8},
		{ID: 4, Remain: 4, Absorb: 8},
		{ID: 5, Remain: 4, Absorb: 8},
		{ID: 6, Remain: 4, Absorb: 8},
	}
	bound := lowerBound(3, ds)
	got := simulate("ours", 3, ds)
	if math.IsInf(got, 1) {
		t.Fatal("deadlock: some task never gets a seat")
	}
	// 容量 3、6 个任务、每个吸收上限 8：理论下界是全部做完的时间。
	if got > bound*1.2 {
		t.Fatalf("rotation had no effect: %.2f vs bound %.2f", got, bound)
	}
}

// 场景三：全都吃得下——任何 work-conserving 策略都一样好。
// 这条是给"要不要搞复杂权重"的回答：不需要，只要别让容量闲着。
func TestFluidUniformAllPoliciesOptimal(t *testing.T) {
	ds := []slotDemand{
		{ID: 1, Remain: 10, Absorb: 8},
		{ID: 2, Remain: 10, Absorb: 8},
		{ID: 3, Remain: 10, Absorb: 8},
	}
	bound := lowerBound(6, ds)
	for _, p := range []string{"ours", "naive"} {
		got := simulate(p, 6, ds)
		if math.Abs(got-bound) > 0.05 {
			t.Fatalf("%s should reach the lower bound on a uniform workload: %.2f vs %.2f", p, got, bound)
		}
	}
}

// ---------------------------------------------------------------- 真机对比

// 三个任务、两台限速服务器，比较 serial / fixed / dynamic 的实际耗时。
func TestMakespanEndToEnd(t *testing.T) {
	const (
		taskSize  = 4 << 20 // 每个 4 MiB
		perConn   = 4 << 20 // 每连接约 4 MiB/s
		measuredR = float64(perConn)
	)
	// 由 chunk/chunkDelay 决定单连接速率：64KiB / 16ms ≈ 4 MiB/s
	mk := func(seed uint64) (*testFile, []byte) {
		data := makeData(taskSize, seed)
		return &testFile{data: data, chunk: 64 << 10, chunkDelay: 16 * time.Millisecond}, data
	}

	files := make([]*testFile, 3)
	datas := make([][]byte, 3)
	var servers [3]*httptest.Server
	for i := 0; i < 3; i++ {
		files[i], datas[i] = mk(uint64(70 + i))
		servers[i] = httptest.NewServer(files[i])
		defer servers[i].Close()
	}

	run := func(name string, b Budget) time.Duration {
		dir := workDir(t)
		opts := Options{
			TickInterval: 20 * time.Millisecond,
			PieceSize:    256 << 10,
			MinPieceSize: 64 << 10,
			ProbeSize:    16 << 10,
			ProbeTimeout: 3 * time.Second,
			BlockTimeout: 10 * time.Second,
			StateDir:     "",
			Budget:       b,
		}
		e := New(opts)
		e.Start(context.Background())
		defer e.Close()

		start := time.Now()
		var ids []TaskID
		for i := 0; i < 3; i++ {
			id, err := e.AddTask(TaskSpec{
				URLs:        []string{servers[i].URL + "/f"},
				Dir:         dir,
				Out:         fmt.Sprintf("t%d.bin", i),
				SHA256:      sha256hex(datas[i]),
				Concurrency: 8,
			})
			if err != nil {
				t.Fatalf("%s: AddTask: %v", name, err)
			}
			ids = append(ids, id)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		defer cancel()
		for _, id := range ids {
			if err := e.Wait(ctx, id); err != nil {
				t.Fatalf("%s: wait failed: %v", name, err)
			}
		}
		el := time.Since(start)
		t.Logf("%-8s elapsed %v (three tasks, 4 MiB each)", name, el.Round(time.Millisecond))
		return el
	}

	base := DefaultBudget()
	base.MaxPerHost = 4
	base.MultiHost = true
	base.MaxHostsPerRes = 3

	serialB := base
	serialB.MaxConns = 1
	serialB.MaxPerHost = 1
	serial := run("serial", serialB)

	fixedB := base
	fixedB.MaxConns = 6
	fixedB.Planner = PlannerFixed
	fixed := run("fixed", fixedB)

	dynB := base
	dynB.MaxConns = 6
	dynB.Planner = PlannerDynamic
	dynamic := run("dynamic", dynB)

	// 理论下界：总字节 / (容量 × 单连接速率)
	bound := time.Duration(float64(taskSize*3) / (6 * perConn) * float64(time.Second))
	t.Logf("theoretical lower bound about %v", bound.Round(time.Millisecond))

	// 串行必须明显更慢；两种并行都该远快于串行。
	if serial < fixed*3/2 {
		t.Fatalf("serial is not clearly slower: serial=%v fixed=%v", serial, fixed)
	}
	// 两种并行都要贴近下界（留 2 倍余量给探测与启动开销）。
	// -race 下开销被放大，放宽到 4 倍：这条断言要抓的是「调度退化成串行」，
	// 不是「这台机器此刻忙不忙」。
	slack := int64(2)
	if raceEnabled {
		slack = 4
	}
	if fixed > bound*time.Duration(slack) || dynamic > bound*time.Duration(slack) {
		t.Fatalf("parallel run did not approach the bound: fixed=%v dynamic=%v bound=%v (margin %dx)", fixed, dynamic, bound, slack)
	}
	// 两种并行策略必须在同量级：曾经因为阻尼规则太粗，
	// 动态模式白白慢 14%，这条断言就是防它回潮的。
	//
	// -race 下整机负载会把这组墙钟比较放大（同一次跑里 fixed 与 dynamic
	// 相差 1.6 倍也出现过，而单独跑 3 次都稳定通过），所以 race 下放宽到
	// 2.5 倍——这条断言要拦的是"策略退化成两倍慢"，不是"这台机器忙"。
	ratio := int64(13)
	if raceEnabled {
		ratio = 25
	}
	if fixed > dynamic*time.Duration(ratio)/10 || dynamic > fixed*time.Duration(ratio)/10 {
		t.Fatalf("fixed and dynamic differ too much: %v vs %v (ratio %d/10)", fixed, dynamic, ratio)
	}
}
