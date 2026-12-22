#include "storage/distributed/posix_fs_adapter.h"

#include <dirent.h>
#include <fcntl.h>
#include <sys/ioctl.h>
#include <sys/stat.h>
#include <sys/uio.h>
#if defined(__linux__)
#include <sys/utsname.h>
#endif
#include <unistd.h>

#include <cerrno>
#include <algorithm>
#include <atomic>
#include <cstdio>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <memory>
#include <mutex>
#include <sstream>

#include <glog/logging.h>

#include "ext/dfe_loader.h"
#include "storage/distributed/dfs_io_trace.h"
#include "storage/distributed/dfs_log_limiter.h"

namespace mooncake {

namespace {

// O_DIRECT alignment assumed for direct reads: offset, buffer address and
// length must all be multiples of the filesystem block size. The shared DFS
// adapter contract uses the common 4 KiB alignment.
constexpr uint64_t kDirectIoAlignment = kDfsDirectIoAlignment;

// Single pread chunk cap so a large window never overflows ssize_t.
constexpr uint64_t kDirectIoMaxChunk = 1ULL << 30;

// Upper bound on pooled O_DIRECT staging buffers. Sized to cover the batch
// read fan-out so a fully busy pool is the common steady state; beyond this a
// read falls back to a transient allocation rather than blocking on a slot.
constexpr size_t kMaxDirectStagingBuffers = 128;
constexpr size_t kMaxDirectStagingBytes = 512ULL * 1024 * 1024;

tl::expected<void, ErrorCode> ValidateIov(const iovec* iov, int iovcnt) {
    if (iovcnt < 0 || (iovcnt > 0 && iov == nullptr)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    for (int i = 0; i < iovcnt; ++i) {
        if (!iov[i].iov_base && iov[i].iov_len > 0) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    }
    return {};
}

ErrorCode ReadOpenError() {
    return errno == ENOENT ? ErrorCode::FILE_NOT_FOUND
                           : ErrorCode::FILE_OPEN_FAIL;
}

void TracePosixIo(DfsLogLimiter& limiter, const char* syscall, const char* path,
                  int fd, const iovec* iov, int iovcnt, int64_t offset,
                  ssize_t result, int io_errno) {
    const int saved_errno = errno;
    const auto suppressed = limiter.ShouldLog();
    if (!suppressed) {
        errno = saved_errno;
        return;
    }

    const int flags = ::fcntl(fd, F_GETFL);
    const int flags_errno = flags < 0 ? errno : 0;
    int direct_flag = -1;
#ifdef O_DIRECT
    if (flags >= 0) direct_flag = (flags & O_DIRECT) != 0;
#endif
    constexpr int kSampleIovs = 8;
    uint64_t bytes = 0;
    std::ostringstream buffers;
    for (int i = 0; i < iovcnt; ++i) {
        bytes += iov[i].iov_len;
        if (i < kSampleIovs || i == iovcnt - 1) {
            buffers << " [" << i << "]=" << iov[i].iov_base << '/'
                    << iov[i].iov_len;
        }
    }
    LOG(INFO) << "DFS_IO_TRACE event=syscall syscall=" << syscall
              << " path=" << path << " pid=" << ::getpid()
              << " fd=" << fd << " fd_flags=" << flags
              << " fd_flags_errno=" << flags_errno << " o_direct=" << direct_flag
              << " offset=" << offset << " bytes=" << bytes
              << " iovcnt=" << iovcnt << " ret=" << result
              << " errno=" << io_errno << " suppressed=" << *suppressed
              << " iov_base/len:" << buffers.str();
    errno = saved_errno;
}

#if defined(__linux__) && defined(O_DIRECT)
struct BufferMapping {
    std::string permissions = "unavailable";
    std::string vm_flags = "unavailable";
    bool covers_buffer = false;
};

BufferMapping ReadBufferMapping(const iovec& buffer) {
    const auto target = reinterpret_cast<uintptr_t>(buffer.iov_base);
    std::ifstream maps("/proc/self/smaps");
    BufferMapping mapping;
    bool found = false;
    for (std::string line; std::getline(maps, line);) {
        unsigned long long start, end;
        char permissions[5];
        if (std::sscanf(line.c_str(), "%llx-%llx %4s", &start, &end,
                        permissions) == 3) {
            if (found) break;
            found = start <= target && target < end;
            if (found) {
                mapping.permissions = permissions;
                mapping.covers_buffer = buffer.iov_len <= end - target;
            }
        } else if (found && line.compare(0, 8, "VmFlags:") == 0) {
            mapping.vm_flags = line.substr(8);
            break;
        }
    }
    return mapping;
}

std::string ReadMountType(int fd);

// Probe reads use a strict fd with O_NOFOLLOW. Give them separate samples so
// they cannot consume the budget for business reads into the mapped arena.
void TraceDirectReadMapping(int fd, const iovec* iov, int iovcnt,
                            int64_t offset, ssize_t result, int io_errno) {
    const int flags = ::fcntl(fd, F_GETFL);
    const int flags_errno = flags < 0 ? errno : 0;
    const bool strict_open = flags >= 0 && (flags & O_NOFOLLOW) != 0;
    static DfsLogLimiter strict_success, strict_failure;
    static DfsLogLimiter read_success, read_failure;
    auto& limiter = strict_open ? (result >= 0 ? strict_success : strict_failure)
                                : (result >= 0 ? read_success : read_failure);
    const auto suppressed = limiter.ShouldLog();
    if (!suppressed) return;

    constexpr int kMaxSampledIovs = 8;
    uint64_t bytes = 0;
    for (int i = 0; i < iovcnt; ++i) {
        bytes += iov[i].iov_len;
    }
    struct stat file_info{};
    const int stat_error = ::fstat(fd, &file_info) == 0 ? 0 : errno;
    std::error_code path_error;
    const auto file_path = std::filesystem::read_symlink(
        "/proc/self/fd/" + std::to_string(fd), path_error);
    const auto mount_type = ReadMountType(fd);
    struct utsname system_info{};
    const bool have_kernel_release = ::uname(&system_info) == 0;
    const int sampled_iovs = std::min(iovcnt, kMaxSampledIovs);
    for (int i = 0; i < sampled_iovs; ++i) {
        const auto mapping = ReadBufferMapping(iov[i]);
        LOG(INFO) << "DFS_IO_TRACE event=dio_read_mapping pid=" << ::getpid()
                  << " fd=" << fd << " fd_flags=" << flags
                  << " fd_flags_errno=" << flags_errno
                  << " o_direct=" << (flags < 0 ? -1 : (flags & O_DIRECT) != 0)
                  << " strict_open=" << strict_open << " offset=" << offset
                  << " file_dev=" << file_info.st_dev
                  << " file_ino=" << file_info.st_ino
                  << " fstat_errno=" << stat_error
                  << " file_path=\""
                  << (path_error ? "unavailable" : file_path.string()) << '"'
                  << " mount_type=" << mount_type
                  << " bytes=" << bytes << " iovcnt=" << iovcnt
                  << " sampled_iovs=" << sampled_iovs << " iov_index=" << i
                  << " iov_base=" << iov[i].iov_base
                  << " iov_len=" << iov[i].iov_len << " ret=" << result
                  << " full_read="
                  << (result >= 0 && static_cast<uint64_t>(result) == bytes)
                  << " errno=" << io_errno << " suppressed=" << *suppressed
                  << " permissions=" << mapping.permissions
                  << " vma_covers_buffer=" << mapping.covers_buffer
                  << " vm_flags=\"" << mapping.vm_flags << '"'
                  << " kernel_release="
                  << (have_kernel_release ? system_info.release : "unavailable");
    }
}

std::string ReadMountType(int fd) {
    std::ifstream fd_info("/proc/self/fdinfo/" + std::to_string(fd));
    std::string mount_id;
    for (std::string line; std::getline(fd_info, line);) {
        if (line.compare(0, 7, "mnt_id:") == 0) {
            std::istringstream fields(line.substr(7));
            fields >> mount_id;
            break;
        }
    }
    if (mount_id.empty()) return "unavailable";

    const auto prefix = mount_id + ' ';
    std::ifstream mounts("/proc/self/mountinfo");
    for (std::string line; std::getline(mounts, line);) {
        if (line.compare(0, prefix.size(), prefix) != 0) continue;
        const auto separator = line.find(" - ");
        if (separator == std::string::npos) break;
        std::istringstream fields(line.substr(separator + 3));
        std::string type;
        if (fields >> type) return type;
        break;
    }
    return "unavailable";
}

void CompareDirectReadBuffer(int fd, const iovec* iov, int iovcnt,
                             int64_t offset) {
    constexpr size_t kMaxCompareBytes = 4 * 1024 * 1024;
    // Keep the syscall shape identical. A vector with several segments would
    // require separate allocations of the same shape to isolate memory type.
    if (iovcnt != 1 || iov[0].iov_len == 0 ||
        iov[0].iov_len > kMaxCompareBytes) {
        LOG_FIRST_N(INFO, 1)
            << "DFS_IO_TRACE event=dio_compare_skipped reason=unsupported_shape"
            << " pid=" << ::getpid() << " fd=" << fd << " offset=" << offset
            << " iovcnt=" << iovcnt;
        return;
    }
    static std::atomic<bool> attempted{false};
    if (attempted.load(std::memory_order_relaxed)) return;

    const int flags = ::fcntl(fd, F_GETFL);
    if (flags < 0 || (flags & O_DIRECT) == 0) {
        const int flags_errno = flags < 0 ? errno : 0;
        LOG_FIRST_N(INFO, 1)
            << "DFS_IO_TRACE event=dio_compare_skipped reason=no_direct_fd"
            << " pid=" << ::getpid() << " fd=" << fd << " offset=" << offset
            << " fd_flags=" << flags << " errno=" << flags_errno;
        return;
    }
    if (attempted.exchange(true, std::memory_order_relaxed)) return;
    void* raw = nullptr;
    const int alloc_error =
        ::posix_memalign(&raw, kDirectIoAlignment, iov[0].iov_len);
    if (alloc_error != 0) {
        LOG(INFO) << "DFS_IO_TRACE event=dio_compare_skipped reason=allocation"
                  << " pid=" << ::getpid() << " fd=" << fd
                  << " offset=" << offset << " errno=" << alloc_error;
        return;
    }
    std::unique_ptr<void, decltype(&::free)> plain(raw, &::free);
    const iovec plain_iov{plain.get(), iov[0].iov_len};
    LOG(INFO) << "DFS_IO_TRACE event=dio_compare_begin pid=" << ::getpid()
              << " fd=" << fd << " offset=" << offset
              << " bytes=" << iov[0].iov_len
              << " original_base=" << iov[0].iov_base;
    // Compare against the exact same file range without touching the caller's
    // buffer or using this diagnostic result to complete the request.
    ssize_t result;
    do {
        result = ::preadv(fd, &plain_iov, 1, static_cast<off_t>(offset));
    } while (result < 0 && errno == EINTR);
    const int plain_errno = result < 0 ? errno : 0;
    struct stat file_info{};
    const int stat_error = ::fstat(fd, &file_info) == 0 ? 0 : errno;
    const auto original_mapping = ReadBufferMapping(iov[0]);
    const auto plain_mapping = ReadBufferMapping(plain_iov);
    struct utsname system_info{};
    const bool have_kernel_release = ::uname(&system_info) == 0;
    LOG(INFO) << "DFS_IO_TRACE event=dio_compare pid=" << ::getpid()
              << " fd=" << fd << " fd_flags=" << flags << " o_direct=1"
              << " file_dev=" << file_info.st_dev
              << " file_ino=" << file_info.st_ino
              << " fstat_errno=" << stat_error << " offset=" << offset
              << " bytes=" << iov[0].iov_len
              << " iovcnt=1 original_base=" << iov[0].iov_base
              << " original_ret=-1 original_errno=" << EFAULT
              << " original_permissions=" << original_mapping.permissions
              << " original_vma_covers_buffer="
              << original_mapping.covers_buffer << " original_vm_flags=\""
              << original_mapping.vm_flags << '"'
              << " plain_base=" << plain.get() << " plain_ret=" << result
              << " plain_errno=" << plain_errno << " plain_full_read="
              << (result >= 0 && static_cast<size_t>(result) == iov[0].iov_len)
              << " plain_permissions=" << plain_mapping.permissions
              << " plain_vma_covers_buffer=" << plain_mapping.covers_buffer
              << " plain_vm_flags=\"" << plain_mapping.vm_flags << '"'
              << " mount_type=" << ReadMountType(fd) << " kernel_release="
              << (have_kernel_release ? system_info.release : "unavailable");

    // Recheck the initial failure after the control read. The caller still
    // owns the destination and will take its normal EFAULT path regardless of
    // the replay result, so this cannot falsely complete the request.
    ssize_t replay;
    do {
        replay = ::preadv(fd, iov, iovcnt, static_cast<off_t>(offset));
    } while (replay < 0 && errno == EINTR);
    const int replay_errno = replay < 0 ? errno : 0;
    LOG(INFO) << "DFS_IO_TRACE event=dio_compare_replay pid=" << ::getpid()
              << " fd=" << fd << " offset=" << offset
              << " original_base=" << iov[0].iov_base
              << " replay_ret=" << replay << " replay_errno=" << replay_errno
              << " replay_full_read="
              << (replay >= 0 && static_cast<size_t>(replay) == iov[0].iov_len);
}
#endif

}  // namespace

tl::expected<void, ErrorCode> PosixFsAdapter::Init(
    const std::string& mount_path) {
    mount_path_ = mount_path;
    std::error_code ec;
    if (!std::filesystem::is_directory(mount_path_, ec) || ec) {
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    return {};
}

tl::expected<void, ErrorCode> PosixFsAdapter::Shutdown() { return {}; }

tl::expected<size_t, ErrorCode> PosixFsAdapter::WriteFile(
    const std::string& path, std::span<const char> data) {
    int fd =
        ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);

    size_t total_written = 0;
    while (total_written < data.size()) {
        ssize_t ret = ::write(fd, data.data() + total_written,
                              data.size() - total_written);
        if (ret < 0) {
            int saved_errno = errno;
            ::close(fd);
            errno = saved_errno;
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }
        if (ret == 0) break;
        total_written += static_cast<size_t>(ret);
    }

    if (::close(fd) != 0) {
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }
    if (total_written != data.size()) {
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }
    return total_written;
}

tl::expected<size_t, ErrorCode> PosixFsAdapter::OverwriteFile(
    const std::string& path, std::span<const char> data) {
    int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0) return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);

    size_t total_written = 0;
    while (total_written < data.size()) {
        const ssize_t ret =
            ::pwrite(fd, data.data() + total_written,
                     data.size() - total_written,
                     static_cast<off_t>(total_written));
        if (ret < 0) {
            const int saved_errno = errno;
            ::close(fd);
            errno = saved_errno;
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }
        if (ret == 0) break;
        total_written += static_cast<size_t>(ret);
    }
    if (total_written == data.size() &&
        ::ftruncate(fd, static_cast<off_t>(data.size())) != 0) {
        total_written = 0;
    }
    if (::close(fd) != 0 || total_written != data.size()) {
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }
    return total_written;
}

tl::expected<size_t, ErrorCode> PosixFsAdapter::ReadFile(
    const std::string& path, void* buf, size_t len) {
    if (!buf && len > 0) return tl::make_unexpected(ErrorCode::INVALID_PARAMS);

    int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) return tl::make_unexpected(ReadOpenError());

    size_t total_read = 0;
    char* dest = static_cast<char*>(buf);
    while (total_read < len) {
        ssize_t ret = ::read(fd, dest + total_read, len - total_read);
        if (ret < 0) {
            int saved_errno = errno;
            ::close(fd);
            errno = saved_errno;
            return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        }
        if (ret == 0) break;
        total_read += static_cast<size_t>(ret);
    }

    if (::close(fd) != 0) {
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    return total_read;
}

tl::expected<size_t, ErrorCode> PosixFsAdapter::VectorWriteFile(
    const std::string& path, const iovec* iov, int iovcnt, off_t offset) {
    auto valid = ValidateIov(iov, iovcnt);
    if (!valid) return tl::make_unexpected(valid.error());
    if (offset < 0) return tl::make_unexpected(ErrorCode::INVALID_PARAMS);

    int fd =
        ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    auto result = WriteAt(fd, iov, iovcnt, offset);
    int saved_errno = errno;
    ::close(fd);
    errno = saved_errno;
    return result;
}

tl::expected<size_t, ErrorCode> PosixFsAdapter::VectorReadFile(
    const std::string& path, const iovec* iov, int iovcnt, off_t offset) {
    auto valid = ValidateIov(iov, iovcnt);
    if (!valid) return tl::make_unexpected(valid.error());
    if (offset < 0) return tl::make_unexpected(ErrorCode::INVALID_PARAMS);

    int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) return tl::make_unexpected(ReadOpenError());
    auto result = ReadAt(fd, const_cast<iovec*>(iov), iovcnt, offset);
    int saved_errno = errno;
    ::close(fd);
    errno = saved_errno;
    return result;
}

tl::expected<void, ErrorCode> PosixFsAdapter::DeleteFile(
    const std::string& path) {
    if (::unlink(path.c_str()) != 0) {
        if (errno == ENOENT)
            return tl::make_unexpected(ErrorCode::FILE_NOT_FOUND);
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }
    return {};
}

tl::expected<bool, ErrorCode> PosixFsAdapter::FileExists(
    const std::string& path) {
    if (::access(path.c_str(), F_OK) == 0) return true;
    if (errno == ENOENT) return false;
    return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
}

tl::expected<std::vector<std::string>, ErrorCode> PosixFsAdapter::ListFiles(
    const std::string& dir) {
    DIR* d = ::opendir(dir.c_str());
    if (!d) {
        if (errno == ENOENT)
            return tl::make_unexpected(ErrorCode::FILE_NOT_FOUND);
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }

    std::vector<std::string> result;
    while (auto* entry = ::readdir(d)) {
        std::string name = entry->d_name;
        if (name == "." || name == "..") continue;
        if (entry->d_type == DT_DIR) continue;
        if (entry->d_type == DT_UNKNOWN) {
            struct stat st;
            if (::stat((dir + "/" + name).c_str(), &st) == 0 &&
                S_ISDIR(st.st_mode)) {
                continue;
            }
        }
        result.push_back(std::move(name));
    }
    ::closedir(d);
    return result;
}

tl::expected<int, ErrorCode> PosixFsAdapter::OpenFile(const std::string& path) {
    int fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0) return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    return fd;
}

tl::expected<int, ErrorCode> PosixFsAdapter::OpenFileReadOnly(
    const std::string& path) {
    int fd;
    do {
        fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    } while (fd < 0 && errno == EINTR);
    if (fd < 0) return tl::make_unexpected(ReadOpenError());
    return fd;
}

tl::expected<int, ErrorCode> PosixFsAdapter::OpenFileReadWriteExisting(
    const std::string& path) {
    return OpenExistingFile(path);
}

tl::expected<int, ErrorCode> PosixFsAdapter::OpenExistingFile(
    const std::string& path) {
    int fd;
    do {
        fd = ::open(path.c_str(), O_RDWR | O_CLOEXEC);
    } while (fd < 0 && errno == EINTR);
    if (fd < 0) return tl::make_unexpected(ReadOpenError());
    return fd;
}

tl::expected<void, ErrorCode> PosixFsAdapter::CloseFile(int fd) {
    if (fd < 0) return tl::make_unexpected(ErrorCode::FILE_INVALID_HANDLE);
    if (::close(fd) != 0) {
        return tl::make_unexpected(ErrorCode::FILE_INVALID_HANDLE);
    }
    return {};
}

tl::expected<void, ErrorCode> PosixFsAdapter::PreallocateFile(
    const std::string& path, uint64_t size) {
    if (size > static_cast<uint64_t>(std::numeric_limits<off_t>::max())) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    int fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0) return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);

    int rc = ::ftruncate(fd, static_cast<off_t>(size));
    int saved_errno = errno;
    ::close(fd);
    errno = saved_errno;
    if (rc != 0) return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    return {};
}

tl::expected<size_t, ErrorCode> PosixFsAdapter::WriteAt(int fd,
                                                        const iovec* iov,
                                                        int iovcnt,
                                                        int64_t offset) {
    if (fd < 0 || offset < 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto valid = ValidateIov(iov, iovcnt);
    if (!valid) return tl::make_unexpected(valid.error());
    if (iovcnt == 0) return size_t{0};

    // pwritev on a cached fd goes to the page cache, so this is the buffered
    // path. Shard writes always land here; bucket writes use the same call.
    IoScope scope(this, /*write=*/true, FsIoPath::kBuffered,
                  TotalIovBytes(iov, iovcnt));
    ssize_t ret;
    do {
        ret = ::pwritev(fd, iov, iovcnt, static_cast<off_t>(offset));
    } while (ret < 0 && errno == EINTR);
    if (DfsIoTraceEnabled()) {
        static DfsLogLimiter success_log, failure_log;
        TracePosixIo(ret < 0 ? failure_log : success_log, "pwritev",
                     "buffered", fd, iov, iovcnt, offset, ret,
                     ret < 0 ? errno : 0);
    }
    if (ret < 0) {
        scope.MarkSuccess(false);
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }
    scope.MarkSuccess(true);
    return static_cast<size_t>(ret);
}

tl::expected<int, ErrorCode>
PosixFsAdapter::OpenFileDirectReadWrite(const std::string& path) {
#ifdef O_DIRECT
    int fd;
    do {
        fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_TRUNC | O_DIRECT |
                                      O_CLOEXEC,
                    0644);
    } while (fd < 0 && errno == EINTR);
    if (fd >= 0) return fd;
    if (errno == EINVAL || errno == EOPNOTSUPP || errno == ENOTSUP) {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }
    return tl::make_unexpected(ReadOpenError());
#else
    (void)path;
    return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
#endif
}

tl::expected<int, ErrorCode>
PosixFsAdapter::OpenFileDirectReadWriteExisting(const std::string& path) {
#ifdef O_DIRECT
    int fd;
    do {
        fd = ::open(path.c_str(), O_RDWR | O_DIRECT | O_CLOEXEC);
    } while (fd < 0 && errno == EINTR);
    if (DfsIoTraceEnabled()) {
        const int saved_errno = errno;
        static DfsLogLimiter success_log, failure_log;
        if (auto suppressed = (fd < 0 ? failure_log : success_log).ShouldLog()) {
            LOG(INFO) << "DFS_IO_TRACE event=open op=write path=" << path
                      << " requested_o_direct=1 fd=" << fd
                      << " errno=" << (fd < 0 ? saved_errno : 0)
                      << " suppressed=" << *suppressed;
        }
        errno = saved_errno;
    }
    if (fd >= 0) return fd;
    if (errno == EINVAL || errno == EOPNOTSUPP || errno == ENOTSUP) {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }
    return tl::make_unexpected(ReadOpenError());
#else
    (void)path;
    return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
#endif
}

tl::expected<size_t, ErrorCode> PosixFsAdapter::DirectWriteAt(
    int fd, const iovec* iov, int iovcnt, int64_t offset) {
    if (fd < 0 || offset < 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto valid = ValidateIov(iov, iovcnt);
    if (!valid) return tl::make_unexpected(valid.error());
    if (iovcnt == 0) return size_t{0};

    uint64_t total_length = 0;
    // The backend only routes 4 KiB-aligned bucket entries here. An unaligned
    // offset/iov is a caller bug (not a filesystem capability limit), so it
    // fails loudly instead of masquerading as an unsupported adapter.
    if (static_cast<uint64_t>(offset) % kDirectIoAlignment != 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    for (int i = 0; i < iovcnt; ++i) {
        if (iov[i].iov_len > std::numeric_limits<uint64_t>::max() - total_length) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        total_length += iov[i].iov_len;
        if (iov[i].iov_len == 0) continue;
        if (reinterpret_cast<uintptr_t>(iov[i].iov_base) % kDirectIoAlignment != 0 ||
            iov[i].iov_len % kDirectIoAlignment != 0) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    }
    if (total_length == 0) return size_t{0};

    IoScope scope(this, /*write=*/true, FsIoPath::kDirect, total_length);
    ssize_t ret;
    do {
        ret = ::pwritev(fd, iov, iovcnt, static_cast<off_t>(offset));
    } while (ret < 0 && errno == EINTR);
    if (DfsIoTraceEnabled()) {
        static DfsLogLimiter success_log, failure_log;
        TracePosixIo(ret < 0 ? failure_log : success_log, "pwritev", "direct",
                     fd, iov, iovcnt, offset, ret, ret < 0 ? errno : 0);
    }
    if (ret < 0) {
        const int saved_errno = errno;
        scope.MarkSuccess(false);
        if (saved_errno == EINVAL || saved_errno == EOPNOTSUPP ||
            saved_errno == ENOTSUP) {
            return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
        }
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }
    scope.MarkSuccess(true);
    return static_cast<size_t>(ret);
}

tl::expected<size_t, ErrorCode> PosixFsAdapter::ReadAt(int fd, iovec* iov,
                                                       int iovcnt,
                                                       int64_t offset) {
    if (fd < 0 || offset < 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto valid = ValidateIov(iov, iovcnt);
    if (!valid) return tl::make_unexpected(valid.error());
    if (iovcnt == 0) return size_t{0};

    IoScope scope(this, /*write=*/false, FsIoPath::kBuffered,
                  TotalIovBytes(iov, iovcnt));
    ssize_t ret;
    do {
        ret = ::preadv(fd, iov, iovcnt, static_cast<off_t>(offset));
    } while (ret < 0 && errno == EINTR);
    if (DfsIoTraceEnabled()) {
        static DfsLogLimiter success_log, failure_log;
        TracePosixIo(ret < 0 ? failure_log : success_log, "preadv", "buffered",
                     fd, iov, iovcnt, offset, ret, ret < 0 ? errno : 0);
    }
    if (ret < 0) {
        const int saved_errno = errno;
        scope.MarkSuccess(false);
        return tl::make_unexpected(saved_errno == ENOENT
                                       ? ErrorCode::FILE_NOT_FOUND
                                       : ErrorCode::FILE_READ_FAIL);
    }
    scope.MarkSuccess(true);
    return static_cast<size_t>(ret);
}

tl::expected<int, ErrorCode> PosixFsAdapter::OpenFileDirect(
    const std::string& path) {
#ifdef O_DIRECT
    int fd = ::open(path.c_str(), O_RDONLY | O_DIRECT | O_CLOEXEC);
    const int direct_errno = fd < 0 ? errno : 0;
    const bool retried = direct_errno == EINVAL || direct_errno == EOPNOTSUPP ||
                         direct_errno == ENOTSUP;
    if (retried) {
        // The filesystem does not support O_DIRECT; fall back to a buffered
        // read-only handle. DirectReadAt stays correct, it just goes through
        // the page cache.
        fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    }
    if (DfsIoTraceEnabled()) {
        const int saved_errno = errno;
        static DfsLogLimiter direct_log, retry_log, failure_log;
        auto& limiter = fd < 0 ? failure_log : (retried ? retry_log : direct_log);
        if (auto suppressed = limiter.ShouldLog()) {
            LOG(INFO) << "DFS_IO_TRACE event=open op=read path=" << path
                      << " requested_o_direct=1 direct_open_errno="
                      << direct_errno
                      << " retried_buffered=" << retried << " fd=" << fd
                      << " errno=" << (fd < 0 ? saved_errno : 0)
                      << " suppressed=" << *suppressed;
        }
        errno = saved_errno;
    }
#else
    // Platforms without O_DIRECT (e.g. macOS) get a buffered read-only
    // handle; DirectReadAt stays correct through the page cache.
    int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
#endif
    if (fd < 0) {
        if (errno == ENOENT) {
            return tl::make_unexpected(ErrorCode::FILE_NOT_FOUND);
        }
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }
    return fd;
}

tl::expected<int, ErrorCode> PosixFsAdapter::OpenFileDirectStrict(
    const std::string& path) {
#ifdef O_DIRECT
    const int fd = ::open(path.c_str(),
                          O_RDONLY | O_DIRECT | O_CLOEXEC | O_NOFOLLOW);
#else
    errno = EOPNOTSUPP;
    const int fd = -1;
#endif
    if (fd < 0) {
        if (errno == ENOENT) {
            return tl::make_unexpected(ErrorCode::FILE_NOT_FOUND);
        }
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }
    return fd;
}

PosixFsAdapter::DirectStaging::~DirectStaging() { ::free(ptr); }

PosixFsAdapter::DirectStaging* PosixFsAdapter::AcquireDirectStaging(
    size_t size) {
    // Fast path: reuse an idle slot that is already large enough.
    {
        std::lock_guard<std::mutex> lock(direct_staging_mutex_);
        for (auto& slot : direct_staging_pool_) {
            if (!slot->in_use && slot->capacity >= size) {
                slot->in_use = true;
                return slot.get();
            }
        }
        if (direct_staging_pool_.size() >= kMaxDirectStagingBuffers ||
            direct_staging_bytes_ >= kMaxDirectStagingBytes ||
            size > kMaxDirectStagingBytes - direct_staging_bytes_) {
            // Pool exhausted or capped by retained bytes; use a transient
            // allocation instead of retaining another large bounce buffer.
            return nullptr;
        }
    }

    // No reusable slot and the pool has room: allocate outside the lock so a
    // slow posix_memalign does not stall other readers.
    void* raw = nullptr;
    if (::posix_memalign(&raw, kDirectIoAlignment, size) != 0) {
        return nullptr;
    }
    auto fresh = std::make_unique<DirectStaging>();
    fresh->ptr = raw;
    fresh->capacity = size;
    fresh->in_use = true;

    std::lock_guard<std::mutex> lock(direct_staging_mutex_);
    // Re-check the cap under the lock: a concurrent reader may have appended
    // while we were allocating.
    if (direct_staging_pool_.size() >= kMaxDirectStagingBuffers ||
        size > kMaxDirectStagingBytes ||
        direct_staging_bytes_ > kMaxDirectStagingBytes - size) {
        // The pool cap may have been reached while allocation was in flight;
        // let the transient owner free this buffer instead.
        return nullptr;
    }
    DirectStaging* slot = fresh.get();
    direct_staging_pool_.push_back(std::move(fresh));
    direct_staging_bytes_ += size;
    return slot;
}

void PosixFsAdapter::ReleaseDirectStaging(DirectStaging* slot) {
    if (slot == nullptr) return;
    std::lock_guard<std::mutex> lock(direct_staging_mutex_);
    slot->in_use = false;
}

tl::expected<size_t, ErrorCode> PosixFsAdapter::DirectReadAt(int fd, iovec* iov,
                                                             int iovcnt,
                                                             int64_t offset) {
    if (fd < 0 || offset < 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto valid = ValidateIov(iov, iovcnt);
    if (!valid) return tl::make_unexpected(valid.error());
    if (iovcnt == 0) return size_t{0};

    uint64_t total_length = 0;
    bool aligned = static_cast<uint64_t>(offset) % kDirectIoAlignment == 0;
    for (int i = 0; i < iovcnt; ++i) {
        if (iov[i].iov_len >
            std::numeric_limits<uint64_t>::max() - total_length) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        total_length += iov[i].iov_len;
        if (iov[i].iov_len == 0) continue;
        aligned =
            aligned &&
            reinterpret_cast<uintptr_t>(iov[i].iov_base) % kDirectIoAlignment ==
                0 &&
            iov[i].iov_len % kDirectIoAlignment == 0;
    }
    if (total_length == 0) return size_t{0};

    if (!aligned) {
        static std::once_flag once;
        std::call_once(once, [] {
            LOG(WARNING) << "DFS direct read falling back to staged bounce "
                            "path; buffer address or length is not aligned to "
                         << kDirectIoAlignment << " bytes";
        });
    }

    // One observation per DirectReadAt call, not per internal pread: the
    // staged branch may issue several preads to cover the window, and only
    // the caller-visible call is what the caller measures.
    IoScope scope(this, /*write=*/false,
                  aligned ? FsIoPath::kDirect : FsIoPath::kStaged,
                  total_length);
    auto result = aligned ? DirectReadAtAligned(fd, iov, iovcnt, offset)
                          : DirectReadAtStaged(fd, iov, iovcnt, offset);
    scope.MarkSuccess(result.has_value());
    return result;
}

tl::expected<size_t, ErrorCode> PosixFsAdapter::DirectReadAtAligned(
    int fd, iovec* iov, int iovcnt, int64_t offset) {
    // Every direct-I/O constraint has already been checked, so preadv can
    // scatter straight into the caller's buffers without a bounce or memcpy.
    ssize_t ret;
    do {
        ret = ::preadv(fd, iov, iovcnt, static_cast<off_t>(offset));
    } while (ret < 0 && errno == EINTR);
    if (DfsIoTraceEnabled()) {
        static DfsLogLimiter success_log, efault_log, failure_log;
        const int io_errno = ret < 0 ? errno : 0;
        auto& limiter =
            ret >= 0 ? success_log : (io_errno == EFAULT ? efault_log : failure_log);
        TracePosixIo(limiter, "preadv", "direct", fd, iov, iovcnt, offset, ret,
                     io_errno);
#if defined(__linux__) && defined(O_DIRECT)
        const int saved_errno = errno;
        try {
            TraceDirectReadMapping(fd, iov, iovcnt, offset, ret, io_errno);
        } catch (...) {
            LOG_FIRST_N(WARNING, 1)
                << "DFS_IO_TRACE event=dio_read_mapping_skipped "
                   "reason=diagnostic_exception pid="
                << ::getpid() << " fd=" << fd << " offset=" << offset;
        }
        errno = saved_errno;
#endif
    }
    if (ret < 0) {
        const int saved_errno = errno;
        if (saved_errno == EFAULT) {
#if defined(__linux__) && defined(O_DIRECT)
            if (DfsDioCompareEnabled()) {
                try {
                    CompareDirectReadBuffer(fd, iov, iovcnt, offset);
                } catch (...) {
                    LOG_FIRST_N(WARNING, 1)
                        << "DFS_IO_TRACE event=dio_compare_skipped "
                           "reason=diagnostic_exception pid="
                        << ::getpid() << " fd=" << fd << " offset=" << offset;
                }
                errno = saved_errno;
            }
#endif
            return tl::make_unexpected(ErrorCode::FILE_INVALID_BUFFER);
        }
        return tl::make_unexpected(saved_errno == ENOENT
                                       ? ErrorCode::FILE_NOT_FOUND
                                       : ErrorCode::FILE_READ_FAIL);
    }
    return static_cast<size_t>(ret);
}

tl::expected<size_t, ErrorCode> PosixFsAdapter::DirectReadAtStaged(
    int fd, iovec* iov, int iovcnt, int64_t offset) {
    uint64_t total_length = 0;
    for (int i = 0; i < iovcnt; ++i) {
        if (iov[i].iov_len >
            std::numeric_limits<uint64_t>::max() - total_length) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        total_length += iov[i].iov_len;
    }

    // O_DIRECT cannot take the caller's unaligned offset/buffers, so read the
    // covering aligned window into a staging buffer and copy the requested
    // range out. The window may extend past EOF; only `need` bytes have to
    // come back. Staging buffers are pooled across reads so the 128-way batch
    // path does not hammer the allocator with a memalign/free per key.
    const uint64_t window_start =
        static_cast<uint64_t>(offset) & ~(kDirectIoAlignment - 1);
    const uint64_t skip = static_cast<uint64_t>(offset) - window_start;
    if (total_length > std::numeric_limits<uint64_t>::max() - skip) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const uint64_t need = skip + total_length;
    if (need >
        std::numeric_limits<uint64_t>::max() - (kDirectIoAlignment - 1)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const uint64_t window_size =
        (need + kDirectIoAlignment - 1) & ~(kDirectIoAlignment - 1);
    if (window_size > std::numeric_limits<size_t>::max()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    // RAII over the staging memory: hands a pooled slot back, or frees a
    // transient allocation, whichever this read ended up using.
    DirectStaging* pooled =
        AcquireDirectStaging(static_cast<size_t>(window_size));
    void* transient = nullptr;
    char* window = nullptr;
    if (pooled != nullptr) {
        window = static_cast<char*>(pooled->ptr);
    } else {
        if (::posix_memalign(&transient, kDirectIoAlignment,
                             static_cast<size_t>(window_size)) != 0) {
            return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        }
        window = static_cast<char*>(transient);
    }
    struct StagingGuard {
        PosixFsAdapter* self;
        DirectStaging* pooled;
        void* transient;
        ~StagingGuard() {
            if (pooled != nullptr) {
                self->ReleaseDirectStaging(pooled);
            } else {
                ::free(transient);
            }
        }
    } guard{this, pooled, transient};

    uint64_t done = 0;
    ErrorCode error = ErrorCode::OK;
    while (done < need) {
        const uint64_t left = std::min(window_size - done, kDirectIoMaxChunk);
        ssize_t ret;
        do {
            ret = ::pread(fd, window + done, static_cast<size_t>(left),
                          static_cast<off_t>(window_start + done));
        } while (ret < 0 && errno == EINTR);
        if (DfsIoTraceEnabled()) {
            static DfsLogLimiter success_log, failure_log;
            const iovec staging_iov{window + done, static_cast<size_t>(left)};
            TracePosixIo(ret < 0 ? failure_log : success_log, "pread", "staged",
                         fd, &staging_iov, 1,
                         static_cast<int64_t>(window_start + done), ret,
                         ret < 0 ? errno : 0);
        }
        if (ret < 0) {
            const int saved_errno = errno;
            error = saved_errno == ENOENT ? ErrorCode::FILE_NOT_FOUND
                                         : ErrorCode::FILE_READ_FAIL;
            break;
        }
        if (ret == 0) break;  // EOF before the requested range was covered
        done += static_cast<uint64_t>(ret);
    }
    if (error == ErrorCode::OK && done < need) {
        error = ErrorCode::FILE_READ_FAIL;
    }

    if (error == ErrorCode::OK) {
        const char* src = window + skip;
        uint64_t remaining = total_length;
        for (int i = 0; i < iovcnt && remaining > 0; ++i) {
            const size_t n =
                std::min(static_cast<uint64_t>(iov[i].iov_len), remaining);
            if (n > 0) {
                std::memcpy(iov[i].iov_base, src, n);
                src += n;
                remaining -= n;
            }
        }
    }

    if (error != ErrorCode::OK) return tl::make_unexpected(error);
    return static_cast<size_t>(total_length);
}

}  // namespace mooncake
