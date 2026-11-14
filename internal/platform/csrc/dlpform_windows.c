/*
 * dlpform_windows.c —— 平台层 C 库的 Windows 实现。
 *
 * 构建标签是 dlplat && cgo，但它写在 internal/platform/platform_cgo.go 上：
 * .c 文件不支持 //go:build（go 命令只对 .go 文件解析构建约束，而且会把
 * 「目录里有 .c 却不用 cgo」的包判成错误）。所以本目录**不放任何 Go 文件**，
 * 它不是一个 Go 包；只有 platform_cgo.go 的 preamble 用 #include 把这些实现
 * 拉进编译。默认构建（不带 -tags dlplat）连 C 编译器都不会启动。
 *
 * 关键点：
 *   - CreateFileW：允许共享读写（FILE_SHARE_*），这样 core 里已经有一个
 *     Go 的 os.File 句柄时还能再开一个用于映射/预分配的句柄；
 *   - SetFileInformationByHandle(FileAllocationInfo)：真正的预分配，
 *     只改「已分配簇数」，不改文件长度；
 *   - CreateFileMappingW + MapViewOfFile：映射基址保存在 C 结构体里；
 *   - FlushViewOfFile + FlushFileBuffers：Sync 语义；
 *   - UnmapViewOfFile：关闭映射（必须先 unmap 才能 rename 临时文件，
 *     否则 Windows 会对「有活跃 section 的文件」返回 ERROR_USER_MAPPED_FILE）。
 *
 * 整个文件被 #ifdef _WIN32 包住：与 dlpform_unix.c 一起被 include 进来时，
 * 非本平台的那份编译成空单元。
 */

#ifdef _WIN32

#define WIN32_LEAN_AND_MEAN
/* Vista+ 才有 FILE_ALLOCATION_INFO / FileAllocationInfo。mingw 自己会给
 * _WIN32_WINNT（通常是 0x0601），这里只在它没定义时兜底，避免重定义告警。 */
#ifndef _WIN32_WINNT
#define _WIN32_WINNT 0x0600
#endif

#include <windows.h>

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "dlpform.h"

#if defined(_MSC_VER)
#define DLPF_TLS __declspec(thread)
#elif defined(__GNUC__)
#define DLPF_TLS __thread
#else
#define DLPF_TLS
#endif

struct dlpf_file {
	HANDLE h;             /* CreateFileW 的句柄 */
	HANDLE map;           /* CreateFileMappingW 的对象 */
	unsigned char *base;  /* MapViewOfFile 的裸指针：只在 C 侧存在 */
	long long size;       /* 建立映射时的文件长度 = 视图长度 */
	long long total;      /* 打开时要求的定长；-1 表示未指定 */
};

static DLPF_TLS char dlpf_errbuf[512];

static void dlpf_set_error(const char *what, DWORD code)
{
	/* 必须走 FormatMessageW + WideCharToMultiByte(CP_UTF8)：
	 * FormatMessageA 给的是系统代码页（中文 Windows 上是 GBK），
	 * 直接塞进 Go 字符串就是乱码。 */
	wchar_t wmsg[384];
	char msg[1024];
	DWORD n = FormatMessageW(FORMAT_MESSAGE_FROM_SYSTEM | FORMAT_MESSAGE_IGNORE_INSERTS,
	                         NULL, code, 0, wmsg,
	                         (DWORD)(sizeof(wmsg) / sizeof(wmsg[0])), NULL);
	int m = 0;

	while (n > 0 && (wmsg[n - 1] == L'\r' || wmsg[n - 1] == L'\n' ||
	                 wmsg[n - 1] == L' ' || wmsg[n - 1] == L'\t')) {
		wmsg[--n] = L'\0';
	}
	if (n > 0) {
		m = WideCharToMultiByte(CP_UTF8, 0, wmsg, (int)n, msg, (int)sizeof(msg) - 1, NULL, NULL);
	}
	if (m > 0) {
		msg[m] = '\0';
		snprintf(dlpf_errbuf, sizeof(dlpf_errbuf), "%s: %s (win32 %lu)", what, msg,
		         (unsigned long)code);
	} else {
		snprintf(dlpf_errbuf, sizeof(dlpf_errbuf), "%s: win32 error %lu", what,
		         (unsigned long)code);
	}
}

static void dlpf_set_error_text(const char *text)
{
	snprintf(dlpf_errbuf, sizeof(dlpf_errbuf), "%s", text);
}

const char *dlpf_last_error(void)
{
	return dlpf_errbuf;
}

/* UTF-8 → UTF-16：Go 传进来的路径是 UTF-8，Windows 文件 API 要宽字符。 */
static wchar_t *dlpf_wide(const char *s)
{
	int n = MultiByteToWideChar(CP_UTF8, 0, s, -1, NULL, 0);
	wchar_t *w;

	if (n <= 0) {
		return NULL;
	}
	w = (wchar_t *)malloc((size_t)n * sizeof(wchar_t));
	if (w == NULL) {
		return NULL;
	}
	if (MultiByteToWideChar(CP_UTF8, 0, s, -1, w, n) <= 0) {
		free(w);
		return NULL;
	}
	return w;
}

static void dlpf_free_file(dlpf_file *f)
{
	if (f == NULL) {
		return;
	}
	if (f->base != NULL) {
		UnmapViewOfFile(f->base);
		f->base = NULL;
	}
	if (f->map != NULL) {
		CloseHandle(f->map);
		f->map = NULL;
	}
	if (f->h != NULL && f->h != INVALID_HANDLE_VALUE) {
		CloseHandle(f->h);
		f->h = NULL;
	}
	free(f);
}

dlpf_file *dlpf_open(const char *path, long long total)
{
	wchar_t *w;
	HANDLE h;
	dlpf_file *f;

	if (path == NULL) {
		dlpf_set_error_text("open: 路径为空");
		return NULL;
	}
	w = dlpf_wide(path);
	if (w == NULL) {
		dlpf_set_error("open: 路径不是合法的 UTF-8", (DWORD)GetLastError());
		return NULL;
	}
	h = CreateFileW(w, GENERIC_READ | GENERIC_WRITE,
	                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, NULL,
	                OPEN_ALWAYS, FILE_ATTRIBUTE_NORMAL, NULL);
	free(w);
	if (h == INVALID_HANDLE_VALUE) {
		dlpf_set_error("open", GetLastError());
		return NULL;
	}

	f = (dlpf_file *)calloc(1, sizeof(*f));
	if (f == NULL) {
		CloseHandle(h);
		dlpf_set_error_text("open: 内存不足");
		return NULL;
	}
	f->h = h;
	f->total = total;

	if (total >= 0) {
		LARGE_INTEGER cur;
		if (!GetFileSizeEx(h, &cur)) {
			DWORD e = GetLastError();
			dlpf_free_file(f);
			dlpf_set_error("open: 取文件长度", e);
			return NULL;
		}
		if (cur.QuadPart != total) {
			LARGE_INTEGER np;
			np.QuadPart = total;
			if (!SetFilePointerEx(h, np, NULL, FILE_BEGIN) || !SetEndOfFile(h)) {
				DWORD e = GetLastError();
				dlpf_free_file(f);
				dlpf_set_error("open: 定长", e);
				return NULL;
			}
		}
	}
	return f;
}

int dlpf_prealloc(dlpf_file *f, long long size)
{
	FILE_ALLOCATION_INFO info;

	if (f == NULL || f->h == NULL) {
		return ERROR_INVALID_HANDLE;
	}
	if (size <= 0) {
		return 0;
	}
	info.AllocationSize.QuadPart = size;
	/* 用符号名而不是手写类号：FileAllocationInfo = 5。
	 * 注意 18 是 FileIdInfo（它要 24 字节的 FILE_ID_INFO），
	 * 拿 18 去传 FILE_ALLOCATION_INFO 只会得到 ERROR_INVALID_PARAMETER(87)。 */
	if (!SetFileInformationByHandle(f->h, FileAllocationInfo,
	                                &info, (DWORD)sizeof(info))) {
		DWORD e = GetLastError();
		dlpf_set_error("prealloc", e);
		return (int)e;
	}
	return 0;
}

int dlpf_map(dlpf_file *f)
{
	LARGE_INTEGER sz;

	if (f == NULL || f->h == NULL) {
		return ERROR_INVALID_HANDLE;
	}
	if (f->base != NULL) {
		return 0;
	}
	if (!GetFileSizeEx(f->h, &sz)) {
		DWORD e = GetLastError();
		dlpf_set_error("map: 取文件长度", e);
		return (int)e;
	}
	if (sz.QuadPart <= 0) {
		dlpf_set_error_text("map: 文件长度为 0，无法映射");
		return ERROR_INVALID_PARAMETER;
	}
	f->map = CreateFileMappingW(f->h, NULL, PAGE_READWRITE, 0, 0, NULL);
	if (f->map == NULL) {
		DWORD e = GetLastError();
		dlpf_set_error("map: CreateFileMappingW", e);
		return (int)e;
	}
	f->base = (unsigned char *)MapViewOfFile(f->map, FILE_MAP_READ | FILE_MAP_WRITE, 0, 0, 0);
	if (f->base == NULL) {
		DWORD e = GetLastError();
		CloseHandle(f->map);
		f->map = NULL;
		dlpf_set_error("map: MapViewOfFile", e);
		return (int)e;
	}
	f->size = (long long)sz.QuadPart;
	return 0;
}

int dlpf_unmap(dlpf_file *f)
{
	int rc = 0;

	if (f == NULL) {
		return 0;
	}
	if (f->base != NULL) {
		if (!UnmapViewOfFile(f->base)) {
			DWORD e = GetLastError();
			dlpf_set_error("unmap", e);
			rc = (int)e;
		}
		f->base = NULL;
		f->size = 0;
	}
	if (f->map != NULL) {
		CloseHandle(f->map);
		f->map = NULL;
	}
	return rc;
}

long long dlpf_write(dlpf_file *f, const void *buf, long long n, long long off)
{
	long long done = 0;

	if (f == NULL || f->h == NULL) {
		return -1;
	}
	if (n < 0 || off < 0 || (buf == NULL && n > 0)) {
		dlpf_set_error_text("write: 偏移或长度非法");
		return -1;
	}
	if (n == 0) {
		return 0;
	}
	if (f->base != NULL) {
		if (off > f->size || n > f->size - off) {
			dlpf_set_error_text("write: 越过映射尾部");
			return -2;
		}
		memcpy(f->base + off, buf, (size_t)n);
		return n;
	}

	/* 未映射：OVERLAPPED 指定偏移，等价于 pwrite；不用 FILE_FLAG_OVERLAPPED。 */
	while (done < n) {
		OVERLAPPED ov;
		DWORD chunk, written = 0;
		long long pos = off + done;
		long long rest = n - done;

		memset(&ov, 0, sizeof(ov));
		ov.Offset = (DWORD)((unsigned long long)pos & 0xFFFFFFFFu);
		ov.OffsetHigh = (DWORD)((unsigned long long)pos >> 32);
		chunk = (DWORD)(rest > (1 << 30) ? (1 << 30) : rest);
		if (!WriteFile(f->h, (const char *)buf + done, chunk, &written, &ov)) {
			DWORD e = GetLastError();
			dlpf_set_error("write", e);
			return -1;
		}
		if (written == 0) {
			dlpf_set_error_text("write: 未写入任何字节");
			return -1;
		}
		done += (long long)written;
	}
	return done;
}

long long dlpf_read(dlpf_file *f, void *buf, long long n, long long off)
{
	long long done = 0;

	if (f == NULL || f->h == NULL) {
		return -1;
	}
	if (n < 0 || off < 0 || (buf == NULL && n > 0)) {
		dlpf_set_error_text("read: 偏移或长度非法");
		return -1;
	}
	if (n == 0) {
		return 0;
	}
	if (f->base != NULL) {
		if (off > f->size || n > f->size - off) {
			dlpf_set_error_text("read: 越过映射尾部");
			return -2;
		}
		memcpy(buf, f->base + off, (size_t)n);
		return n;
	}

	while (done < n) {
		OVERLAPPED ov;
		DWORD chunk, got = 0;
		long long pos = off + done;
		long long rest = n - done;

		memset(&ov, 0, sizeof(ov));
		ov.Offset = (DWORD)((unsigned long long)pos & 0xFFFFFFFFu);
		ov.OffsetHigh = (DWORD)((unsigned long long)pos >> 32);
		chunk = (DWORD)(rest > (1 << 30) ? (1 << 30) : rest);
		if (!ReadFile(f->h, (char *)buf + done, chunk, &got, &ov)) {
			DWORD e = GetLastError();
			if (e == ERROR_HANDLE_EOF) {
				break;
			}
			dlpf_set_error("read", e);
			return -1;
		}
		if (got == 0) {
			break; /* 到尾部：短读由 Go 侧补 io.EOF */
		}
		done += (long long)got;
	}
	return done;
}

int dlpf_sync(dlpf_file *f)
{
	if (f == NULL || f->h == NULL) {
		return ERROR_INVALID_HANDLE;
	}
	if (f->base != NULL) {
		if (!FlushViewOfFile(f->base, 0)) {
			DWORD e = GetLastError();
			dlpf_set_error("sync: FlushViewOfFile", e);
			return (int)e;
		}
	}
	if (!FlushFileBuffers(f->h)) {
		DWORD e = GetLastError();
		dlpf_set_error("sync: FlushFileBuffers", e);
		return (int)e;
	}
	return 0;
}

int dlpf_close(dlpf_file *f)
{
	int rc;

	if (f == NULL) {
		return 0;
	}
	rc = dlpf_unmap(f);
	if (f->h != NULL && f->h != INVALID_HANDLE_VALUE) {
		if (!CloseHandle(f->h)) {
			DWORD e = GetLastError();
			dlpf_set_error("close", e);
			rc = (int)e;
		}
		f->h = NULL;
	}
	free(f);
	return rc;
}

#endif /* _WIN32 */
