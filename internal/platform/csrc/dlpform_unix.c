/*
 * dlpform_unix.c —— 平台层 C 库的 POSIX 实现。
 *
 * 构建标签是 dlplat && cgo，写在 internal/platform/platform_cgo.go 上：
 * .c 文件不支持 //go:build，本目录也不放 Go 文件（否则「有 .c 却不用 cgo」
 * 会让默认构建直接报错）。默认构建看不到这个文件。
 *
 * 与 Windows 版同一套语义：
 *   - open(O_RDWR|O_CREAT) 打开/创建；
 *   - prealloc 优先 Linux 的 fallocate(FALLOC_FL_KEEP_SIZE)：只占空间、
 *     不改文件长度，与 Windows 的 FileAllocationInfo 语义一致；
 *     不支持时退回 posix_fallocate（会把文件撑大，所以分配完再截回原长度）；
 *   - mmap(MAP_SHARED) 建立映射，基址只保存在 C 结构体里；
 *   - msync + fsync 同步；munmap 解除映射。
 *
 * 整个文件被 #ifndef _WIN32 包住，与 dlpform_windows.c 共存。
 */

#ifndef _WIN32

/* fallocate 与 FALLOC_FL_KEEP_SIZE 需要它；必须放在任何系统头之前。 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include "dlpform.h"

#if defined(_MSC_VER)
#define DLPF_TLS __declspec(thread)
#elif defined(__GNUC__)
#define DLPF_TLS __thread
#else
#define DLPF_TLS
#endif

struct dlpf_file {
	int fd;
	void *base;      /* mmap 的裸指针：只在 C 侧存在 */
	long long size;  /* 建立映射时的文件长度 = 视图长度 */
	long long total; /* 打开时要求的定长；-1 表示未指定 */
};

static DLPF_TLS char dlpf_errbuf[512];

static void dlpf_set_error(const char *what, int code)
{
	snprintf(dlpf_errbuf, sizeof(dlpf_errbuf), "%s: %s (errno %d)", what, strerror(code), code);
}

static void dlpf_set_error_text(const char *text)
{
	snprintf(dlpf_errbuf, sizeof(dlpf_errbuf), "%s", text);
}

const char *dlpf_last_error(void)
{
	return dlpf_errbuf;
}

dlpf_file *dlpf_open(const char *path, long long total)
{
	dlpf_file *f;
	int fd;

	if (path == NULL) {
		dlpf_set_error_text("open: 路径为空");
		return NULL;
	}
	fd = open(path, O_RDWR | O_CREAT, 0644);
	if (fd < 0) {
		dlpf_set_error("open", errno);
		return NULL;
	}

	f = (dlpf_file *)calloc(1, sizeof(*f));
	if (f == NULL) {
		close(fd);
		dlpf_set_error_text("open: 内存不足");
		return NULL;
	}
	f->fd = fd;
	f->base = NULL;
	f->size = 0;
	f->total = total;

	if (total >= 0) {
		struct stat st;
		if (fstat(fd, &st) != 0) {
			int e = errno;
			close(fd);
			free(f);
			dlpf_set_error("open: fstat", e);
			return NULL;
		}
		if ((long long)st.st_size != total) {
			if (ftruncate(fd, (off_t)total) != 0) {
				int e = errno;
				close(fd);
				free(f);
				dlpf_set_error("open: ftruncate", e);
				return NULL;
			}
		}
	}
	return f;
}

int dlpf_prealloc(dlpf_file *f, long long size)
{
	if (f == NULL) {
		return EINVAL;
	}
	if (size <= 0) {
		return 0;
	}

#if defined(__APPLE__)
	/* macOS 没有 posix_fallocate：退回 ftruncate（调用方此时已定长，长度不变）。 */
	if (ftruncate(f->fd, (off_t)size) != 0) {
		int e = errno;
		dlpf_set_error("prealloc: ftruncate", e);
		return e;
	}
	return 0;
#else
	{
		/* 先试 Linux 的 fallocate + FALLOC_FL_KEEP_SIZE：
		   **只占空间、不改文件长度**，与 Windows 的 FileAllocationInfo 语义一致。
		   直接用 posix_fallocate 会把文件撑到 size —— 那是 POSIX 的语义，
		   但会让同一套 API 在两个平台上行为不同（实测在 Ubuntu 上被测试抓到）。 */
#if defined(__linux__) && defined(FALLOC_FL_KEEP_SIZE)
		if (fallocate(f->fd, FALLOC_FL_KEEP_SIZE, 0, (off_t)size) == 0) {
			return 0;
		}
		if (errno != EOPNOTSUPP && errno != ENOSYS && errno != EINVAL) {
			int e = errno;
			dlpf_set_error("prealloc: fallocate", e);
			return e;
		}
#endif
		{
			/* 退化路径：posix_fallocate 会把文件撑到 size，
			   所以先记住原长度，分配完再截回去。 */
			off_t old = lseek(f->fd, 0, SEEK_END);
			int rc = posix_fallocate(f->fd, 0, (off_t)size);
			if (rc == 0) {
				/* 把长度截回原值。失败也不算致命：调用方自己会按总长写入，
				   这里只是不让「预分配」这一步偷偷改变文件长度。 */
				if (old >= 0 && ftruncate(f->fd, old) != 0) {
					dlpf_set_error("prealloc: restore length", errno);
				}
				return 0;
			}
			if (rc == EOPNOTSUPP || rc == ENOSYS || rc == EINVAL) {
				/* 文件系统不支持预分配：放弃，调用方自己定长即可。 */
				return 0;
			}
			dlpf_set_error("prealloc: posix_fallocate", rc);
			return rc;
		}
	}
#endif
}

int dlpf_map(dlpf_file *f)
{
	struct stat st;
	void *p;

	if (f == NULL) {
		return EINVAL;
	}
	if (f->base != NULL) {
		return 0;
	}
	if (fstat(f->fd, &st) != 0) {
		int e = errno;
		dlpf_set_error("map: fstat", e);
		return e;
	}
	if (st.st_size <= 0) {
		dlpf_set_error_text("map: 文件长度为 0，无法映射");
		return EINVAL;
	}
	p = mmap(NULL, (size_t)st.st_size, PROT_READ | PROT_WRITE, MAP_SHARED, f->fd, 0);
	if (p == MAP_FAILED) {
		int e = errno;
		dlpf_set_error("map: mmap", e);
		return e;
	}
	f->base = p;
	f->size = (long long)st.st_size;
	return 0;
}

int dlpf_unmap(dlpf_file *f)
{
	int rc = 0;

	if (f == NULL) {
		return 0;
	}
	if (f->base != NULL) {
		if (munmap(f->base, (size_t)f->size) != 0) {
			int e = errno;
			dlpf_set_error("unmap", e);
			rc = e;
		}
		f->base = NULL;
		f->size = 0;
	}
	return rc;
}

long long dlpf_write(dlpf_file *f, const void *buf, long long n, long long off)
{
	long long done = 0;

	if (f == NULL) {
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
		memcpy((unsigned char *)f->base + off, buf, (size_t)n);
		return n;
	}

	while (done < n) {
		ssize_t k = pwrite(f->fd, (const char *)buf + done, (size_t)(n - done),
		                   (off_t)(off + done));
		if (k < 0) {
			if (errno == EINTR) {
				continue;
			}
			dlpf_set_error("write: pwrite", errno);
			return -1;
		}
		if (k == 0) {
			dlpf_set_error_text("write: 未写入任何字节");
			return -1;
		}
		done += (long long)k;
	}
	return done;
}

long long dlpf_read(dlpf_file *f, void *buf, long long n, long long off)
{
	long long done = 0;

	if (f == NULL) {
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
		memcpy(buf, (unsigned char *)f->base + off, (size_t)n);
		return n;
	}

	while (done < n) {
		ssize_t k = pread(f->fd, (char *)buf + done, (size_t)(n - done), (off_t)(off + done));
		if (k < 0) {
			if (errno == EINTR) {
				continue;
			}
			dlpf_set_error("read: pread", errno);
			return -1;
		}
		if (k == 0) {
			break; /* 到尾部：短读由 Go 侧补 io.EOF */
		}
		done += (long long)k;
	}
	return done;
}

int dlpf_sync(dlpf_file *f)
{
	if (f == NULL) {
		return EINVAL;
	}
	if (f->base != NULL) {
		if (msync(f->base, (size_t)f->size, MS_SYNC) != 0) {
			int e = errno;
			dlpf_set_error("sync: msync", e);
			return e;
		}
	}
	if (fsync(f->fd) != 0) {
		int e = errno;
		dlpf_set_error("sync: fsync", e);
		return e;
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
	if (close(f->fd) != 0) {
		int e = errno;
		dlpf_set_error("close", e);
		rc = e;
	}
	f->fd = -1;
	free(f);
	return rc;
}

#endif /* !_WIN32 */
