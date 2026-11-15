package core

import (
	"testing"
)

// -alg 的存在是为了满足上游"Range 起点必须对齐"的要求，
// 所以分点也必须落在对齐点上；吸附后太碎就放弃拆分。
func TestSplitHonoursAlign(t *testing.T) {
	const align = 1 << 20 // 1 MiB
	e := New(Options{
		PieceSize:    8 << 20,
		MinPieceSize: 64 << 10,
		Budget:       DefaultBudget(),
	})
	tk := &task{align: align, pieceSize: 8 << 20, rs: RangeSet{}}

	// 一个 8 MiB 的片：中点 4 MiB 正好对齐
	p := newPiece(0, 8<<20)
	e.requeueSplit(tk, p)
	if len(tk.pieces) != 2 {
		t.Fatalf("应当拆成两片，实际 %d", len(tk.pieces))
	}
	for _, pp := range tk.pieces {
		if pp.start%align != 0 {
			t.Errorf("分点 %d 不是 %d 的整数倍", pp.start, align)
		}
	}
	if tk.pieces[0].end != tk.pieces[1].start {
		t.Errorf("两片不连续: %d vs %d", tk.pieces[0].end, tk.pieces[1].start)
	}

	// 起点本身不对齐（例如续传留下的缺口）也要吸附
	tk.pieces = nil
	e.requeueSplit(tk, newPiece(3<<20+1234, 9<<20+1234))
	for _, pp := range tk.pieces {
		if pp.start%align != 0 {
			t.Errorf("起点 %d 没吸附到 %d 的整数倍", pp.start, align)
		}
	}
}

// 对齐值大到无法二分时，必须整片下发，而不是发出违规或零长度的请求。
func TestSplitGivesUpWhenAlignTooCoarse(t *testing.T) {
	e := New(Options{
		PieceSize:    8 << 20,
		MinPieceSize: 1 << 20,
		Budget:       DefaultBudget(),
	})
	tk := &task{align: 16 << 20, pieceSize: 8 << 20, rs: RangeSet{}}

	p := newPiece(0, 8<<20) // 比 align 还小，任何分点吸附后都会变成 0
	e.requeueSplit(tk, p)
	if len(tk.pieces) != 1 {
		t.Fatalf("应当放弃拆分、整片下发，实际拆成 %d 片", len(tk.pieces))
	}
	if tk.pieces[0].start != 0 || tk.pieces[0].end != 8<<20 {
		t.Errorf("整片范围被改动了: [%d,%d)", tk.pieces[0].start, tk.pieces[0].end)
	}
}

// buildPieces 的片起点必须全部落在对齐点上（含续传留下的不对齐缺口）。
func TestBuildPiecesAlignsStarts(t *testing.T) {
	const align = 1 << 20
	tk := &task{
		align:     align,
		pieceSize: 4 << 20,
		total:     10<<20 + 777,
		rs:        RangeSet{},
	}
	// 人为制造一个"已经下完"的区间，让缺口起点落在不对齐的位置
	tk.rs.Add(0, 12345)

	tk.buildPieces()
	if len(tk.pieces) == 0 {
		t.Fatal("应当还有缺口要下")
	}
	for _, p := range tk.pieces {
		if p.start%align != 0 {
			t.Errorf("片起点 %d 不是 %d 的整数倍", p.start, align)
		}
		if p.end <= p.start {
			t.Errorf("片范围非法: [%d,%d)", p.start, p.end)
		}
	}
	// 末尾片必须正好到文件尾
	last := tk.pieces[len(tk.pieces)-1]
	if last.end != tk.total {
		t.Errorf("末片没到文件尾: %d vs %d", last.end, tk.total)
	}
}
