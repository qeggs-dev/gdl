//go:build dlplat && cgo

package buildinfo

// variantName 是「带 C 平台层」的那一个变体。
const variantName = "cgo + C platform layer (-tags dlplat)"

var variantNotes = []string{
	"mmap: available (the mapping base lives only in the C struct, no uintptr round-trip on the Go side)",
	"preallocation: fallocate(FALLOC_FL_KEEP_SIZE) on Linux, FileAllocationInfo on Windows",
	"size: about 1% larger than the pure Go build (after strip)",
}
