//go:build !dlplat || !cgo

package buildinfo

// variantName 是默认变体：纯 Go，零 cgo 依赖。
const variantName = "pure Go (zero cgo)"

var variantNotes = []string{
	"mmap: unavailable (a real mapping via -mp needs -tags dlplat and CGO_ENABLED=1)",
	"preallocation: direct syscall on Windows, syscall.Fallocate on Linux",
	"upside: no C toolchain needed for cross builds, one file to ship",
}
