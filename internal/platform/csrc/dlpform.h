/*
 * dlpform.h —— dlcore 平台层唯一一套 C API。
 *
 * 只在 `-tags dlplat` 且 CGO_ENABLED=1 的构建里参与编译：
 * 本目录不是 Go 包（没有 .go 文件），实现由 internal/platform/platform_cgo.go
 * 的 preamble 用 #include 拉进来。默认构建不会启动 C 编译器。
 *
 * 设计要点：
 *
 *  1. 句柄不透明。`dlpf_file` 的字段只在 .c 里定义，Go 侧永远拿不到它；
 *     映射基址（MapViewOfFile / mmap 的返回值）只保存在 C 结构体里，
 *     因此 Go 侧不需要做 uintptr → unsafe.Pointer 的往返（go vet 会拒绝那种写法）。
 *
 *  2. 返回值约定：
 *       long long  字节数；负数表示错误。
 *       int        0 成功；非 0 是错误码（Windows 上是 Win32 错误码，Unix 上是 errno）。
 *       指针       成功返回句柄；失败返回 NULL。
 *
 *  3. 线程安全性：句柄内部的映射状态只在 dlpf_map / dlpf_unmap / dlpf_close 里改，
 *     调用方保证这些调用不与读写并发。映射建立后，dlpf_write / dlpf_read 可以在多个
 *     线程里并发调用**不同偏移**（内部只是 memcpy，不碰共享状态）。
 *
 *  4. 长度语义：dlpf_open 的 total 是文件定长；total < 0 表示不改动文件长度。
 *     映射之后，落在 [0, total) 之外的读写一律报错，不会悄悄扩展文件。
 */

#ifndef DLPFORM_H
#define DLPFORM_H

#ifdef __cplusplus
extern "C" {
#endif

typedef struct dlpf_file dlpf_file; /* 不透明句柄 */

/* dlpf_open 打开（必要时创建）文件，并把长度定为 total（total < 0 表示保持不变）。 */
dlpf_file *dlpf_open(const char *path, long long total);

/* dlpf_prealloc 预分配 size 字节的磁盘空间；不改变文件长度。失败返回错误码。 */
int dlpf_prealloc(dlpf_file *f, long long size);

/* dlpf_map 建立整文件的读写映射。0 成功。 */
int dlpf_map(dlpf_file *f);

/* dlpf_write / dlpf_read：已映射时是内存拷贝，未映射时是 pwrite/pread。
 * 返回实际字节数，负数表示错误。 */
long long dlpf_write(dlpf_file *f, const void *buf, long long n, long long off);
long long dlpf_read(dlpf_file *f, void *buf, long long n, long long off);

/* dlpf_sync 把映射里的脏页与文件缓冲刷到磁盘。0 成功。 */
int dlpf_sync(dlpf_file *f);

/* dlpf_unmap 解除映射（文件保持打开、长度不变）。重复调用安全。0 成功。 */
int dlpf_unmap(dlpf_file *f);

/* dlpf_close 解除映射并关闭句柄、释放结构体。0 成功。关闭后句柄不可再用。 */
int dlpf_close(dlpf_file *f);

/* dlpf_last_error 返回最近一次错误的可读描述（线程局部缓冲，读到的可能是空串）。
 * 调用方应在失败后**立刻**读取；返回的指针由库持有，不要 free。 */
const char *dlpf_last_error(void);

#ifdef __cplusplus
}
#endif

#endif /* DLPFORM_H */
