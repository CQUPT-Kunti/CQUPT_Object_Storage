#if defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif

#ifndef NOMINMAX
#define NOMINMAX
#endif
#endif

#include "raft/storage/raft_storage.h"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <limits>
#include <map>
#include <optional>
#include <sstream>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

#include "raft/common/limits.h"

#if defined(_WIN32)
#include <windows.h>
#else
#include <fcntl.h>
#include <unistd.h>
#endif

namespace raftdemo
{
  namespace
  {

    constexpr std::uint32_t kHardStateMagic = 0x54534852U; // "RHST"
    constexpr std::uint32_t kHardStateVersion = 1U;
    constexpr const char *kHardStateFileName = "hard_state.bin";
    constexpr const char *kHardStateTempFileName = "hard_state.bin.tmp";

    constexpr std::uint32_t kSegmentMagic = 0x47455352U; // "RSEG"
    constexpr std::uint32_t kSegmentVersion = 1U;
    constexpr std::size_t kSegmentHeaderBytes = 16; // magic(4) + version(4) + segment_id(8)

    constexpr std::uint32_t kWalFrameMagic = 0x464C4157U; // "WALF"
    constexpr std::uint32_t kWalFrameVersion = 1U;
    // magic(4) + version(4) + index(8) + term(8) + entry_type(4) +
    // encoding_version(4) + payload_size(4) + crc32(4)
    constexpr std::size_t kWalFrameHeaderBytes = 40;

    constexpr std::uint32_t kWalIndexMagic = 0x58444957U; // "WIDX"
    constexpr std::uint32_t kWalIndexVersion = 1U;
    constexpr std::size_t kWalIndexHeaderBytes = 16; // magic(4) + version(4) + reserved(8)
    // index(8) + segment_id(8) + offset(8) + crc32(4) + reserved(4)
    constexpr std::size_t kWalIndexRecordBytes = 32;

    constexpr const char *kLogDirName = "log";
    constexpr const char *kSegmentPrefix = "segment_";
    constexpr const char *kSegmentSuffix = ".wal";
    constexpr const char *kIndexFileName = "wal.index";
    constexpr const char *kIndexTempFileName = "wal.index.tmp";

    bool SetError(RaftStorageError *error,
                  RaftStorageErrorKind kind,
                  const std::string &message)
    {
      if (error != nullptr)
      {
        error->kind = kind;
        error->message = message;
      }
      return false;
    }

    // ---------- 小端读写（显式字节序，不依赖结构体布局） ----------

    bool WriteU32(std::ostream &out, std::uint32_t value)
    {
      unsigned char bytes[4] = {
          static_cast<unsigned char>(value & 0xFFU),
          static_cast<unsigned char>((value >> 8U) & 0xFFU),
          static_cast<unsigned char>((value >> 16U) & 0xFFU),
          static_cast<unsigned char>((value >> 24U) & 0xFFU),
      };
      out.write(reinterpret_cast<const char *>(bytes), sizeof(bytes));
      return static_cast<bool>(out);
    }

    bool WriteU64(std::ostream &out, std::uint64_t value)
    {
      unsigned char bytes[8];
      for (int i = 0; i < 8; ++i)
      {
        bytes[i] = static_cast<unsigned char>((value >> (8U * static_cast<unsigned>(i))) & 0xFFU);
      }
      out.write(reinterpret_cast<const char *>(bytes), sizeof(bytes));
      return static_cast<bool>(out);
    }

    bool WriteI64(std::ostream &out, std::int64_t value)
    {
      return WriteU64(out, static_cast<std::uint64_t>(value));
    }

    bool ReadU32(std::istream &in, std::uint32_t *value)
    {
      if (value == nullptr)
      {
        return false;
      }
      unsigned char bytes[4] = {0, 0, 0, 0};
      in.read(reinterpret_cast<char *>(bytes), sizeof(bytes));
      if (!in || in.gcount() != static_cast<std::streamsize>(sizeof(bytes)))
      {
        return false;
      }
      *value = static_cast<std::uint32_t>(bytes[0]) |
               (static_cast<std::uint32_t>(bytes[1]) << 8U) |
               (static_cast<std::uint32_t>(bytes[2]) << 16U) |
               (static_cast<std::uint32_t>(bytes[3]) << 24U);
      return true;
    }

    bool ReadU64(std::istream &in, std::uint64_t *value)
    {
      if (value == nullptr)
      {
        return false;
      }
      unsigned char bytes[8] = {0, 0, 0, 0, 0, 0, 0, 0};
      in.read(reinterpret_cast<char *>(bytes), sizeof(bytes));
      if (!in || in.gcount() != static_cast<std::streamsize>(sizeof(bytes)))
      {
        return false;
      }
      std::uint64_t result = 0;
      for (int i = 0; i < 8; ++i)
      {
        result |= (static_cast<std::uint64_t>(bytes[i]) << (8U * static_cast<unsigned>(i)));
      }
      *value = result;
      return true;
    }

    bool ReadI64(std::istream &in, std::int64_t *value)
    {
      if (value == nullptr)
      {
        return false;
      }
      std::uint64_t raw = 0;
      if (!ReadU64(in, &raw))
      {
        return false;
      }
      *value = static_cast<std::int64_t>(raw);
      return true;
    }

    // ---------- CRC32（单帧校验 + HardState + 索引记录） ----------

    class Crc32Builder
    {
    public:
      void Append(const void *data, std::size_t size)
      {
        const auto *bytes = static_cast<const unsigned char *>(data);
        for (std::size_t i = 0; i < size; ++i)
        {
          crc_ ^= static_cast<std::uint32_t>(bytes[i]);
          for (int bit = 0; bit < 8; ++bit)
          {
            const std::uint32_t mask =
                static_cast<std::uint32_t>(-(static_cast<std::int32_t>(crc_ & 1U)));
            crc_ = (crc_ >> 1U) ^ (0xEDB88320U & mask);
          }
        }
      }

      void AppendU32(std::uint32_t value)
      {
        unsigned char bytes[4] = {
            static_cast<unsigned char>(value & 0xFFU),
            static_cast<unsigned char>((value >> 8U) & 0xFFU),
            static_cast<unsigned char>((value >> 16U) & 0xFFU),
            static_cast<unsigned char>((value >> 24U) & 0xFFU),
        };
        Append(bytes, sizeof(bytes));
      }

      void AppendU64(std::uint64_t value)
      {
        unsigned char bytes[8];
        for (int i = 0; i < 8; ++i)
        {
          bytes[i] = static_cast<unsigned char>((value >> (8U * static_cast<unsigned>(i))) & 0xFFU);
        }
        Append(bytes, sizeof(bytes));
      }

      std::uint32_t Final() const { return crc_ ^ 0xFFFFFFFFU; }

    private:
      std::uint32_t crc_{0xFFFFFFFFU};
    };

    // ---------- 系统文件同步与错误信息 ----------

    std::string LastSystemErrorMessage()
    {
#if defined(_WIN32)
      const DWORD error_code = ::GetLastError();
      LPSTR buffer = nullptr;
      const DWORD flags = FORMAT_MESSAGE_ALLOCATE_BUFFER |
                          FORMAT_MESSAGE_FROM_SYSTEM |
                          FORMAT_MESSAGE_IGNORE_INSERTS;
      const DWORD length = ::FormatMessageA(flags,
                                            nullptr,
                                            error_code,
                                            MAKELANGID(LANG_NEUTRAL, SUBLANG_DEFAULT),
                                            reinterpret_cast<LPSTR>(&buffer),
                                            0,
                                            nullptr);
      if (length == 0 || buffer == nullptr)
      {
        std::ostringstream oss;
        oss << "GetLastError=" << static_cast<unsigned long>(error_code);
        return oss.str();
      }
      std::string message(buffer, length);
      ::LocalFree(buffer);
      while (!message.empty() &&
             (message.back() == '\r' || message.back() == '\n' || message.back() == ' '))
      {
        message.pop_back();
      }
      std::ostringstream oss;
      oss << message << " (GetLastError=" << static_cast<unsigned long>(error_code) << ")";
      return oss.str();
#else
      return std::strerror(errno);
#endif
    }

    bool SyncFile(const std::filesystem::path &path, std::string *error)
    {
#if defined(_WIN32)
      const HANDLE handle = ::CreateFileW(path.c_str(),
                                          GENERIC_READ | GENERIC_WRITE,
                                          FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                                          nullptr,
                                          OPEN_EXISTING,
                                          FILE_ATTRIBUTE_NORMAL,
                                          nullptr);
      if (handle == INVALID_HANDLE_VALUE)
      {
        if (error != nullptr)
        {
          *error = "CreateFileW for file flush failed: " + path.string() + ": " + LastSystemErrorMessage();
        }
        return false;
      }
      if (!::FlushFileBuffers(handle))
      {
        const std::string message = LastSystemErrorMessage();
        ::CloseHandle(handle);
        if (error != nullptr)
        {
          *error = "FlushFileBuffers failed: " + path.string() + ": " + message;
        }
        return false;
      }
      ::CloseHandle(handle);
      return true;
#else
      int flags = O_RDONLY;
#ifdef O_CLOEXEC
      flags |= O_CLOEXEC;
#endif
      const int fd = ::open(path.c_str(), flags);
      if (fd < 0)
      {
        if (error != nullptr)
        {
          *error = "open file for fsync failed: " + path.string() + ": " + LastSystemErrorMessage();
        }
        return false;
      }
      if (::fsync(fd) != 0)
      {
        const std::string message = LastSystemErrorMessage();
        ::close(fd);
        if (error != nullptr)
        {
          *error = "fsync file failed: " + path.string() + ": " + message;
        }
        return false;
      }
      if (::close(fd) != 0)
      {
        if (error != nullptr)
        {
          *error = "close file after fsync failed: " + path.string() + ": " + LastSystemErrorMessage();
        }
        return false;
      }
      return true;
#endif
    }

    bool SyncDirectory(const std::filesystem::path &path, std::string *error)
    {
#if defined(_WIN32)
      const HANDLE handle = ::CreateFileW(path.c_str(),
                                          GENERIC_WRITE,
                                          FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                                          nullptr,
                                          OPEN_EXISTING,
                                          FILE_FLAG_BACKUP_SEMANTICS,
                                          nullptr);
      if (handle == INVALID_HANDLE_VALUE)
      {
        if (error != nullptr)
        {
          *error = "CreateFileW for directory flush failed: " + path.string() + ": " + LastSystemErrorMessage();
        }
        return false;
      }
      if (!::FlushFileBuffers(handle))
      {
        const std::string message = LastSystemErrorMessage();
        ::CloseHandle(handle);
        if (error != nullptr)
        {
          *error = "FlushFileBuffers for directory failed: " + path.string() + ": " + message;
        }
        return false;
      }
      ::CloseHandle(handle);
      return true;
#else
      int flags = O_RDONLY;
#ifdef O_DIRECTORY
      flags |= O_DIRECTORY;
#endif
#ifdef O_CLOEXEC
      flags |= O_CLOEXEC;
#endif
      const int fd = ::open(path.c_str(), flags);
      if (fd < 0)
      {
        if (error != nullptr)
        {
          *error = "open directory for fsync failed: " + path.string() + ": " + LastSystemErrorMessage();
        }
        return false;
      }
      if (::fsync(fd) != 0)
      {
        const std::string message = LastSystemErrorMessage();
        ::close(fd);
        if (error != nullptr)
        {
          *error = "fsync directory failed: " + path.string() + ": " + message;
        }
        return false;
      }
      if (::close(fd) != 0)
      {
        if (error != nullptr)
        {
          *error = "close directory after fsync failed: " + path.string() + ": " + LastSystemErrorMessage();
        }
        return false;
      }
      return true;
#endif
    }

    bool AtomicReplaceFile(const std::filesystem::path &src,
                           const std::filesystem::path &dst,
                           std::string *error)
    {
      std::error_code ec;
#if defined(_WIN32)
      std::filesystem::remove(dst, ec);
      ec.clear();
#endif
      std::filesystem::rename(src, dst, ec);
      if (ec)
      {
        if (error != nullptr)
        {
          *error = "rename file failed: " + src.string() + " -> " + dst.string() + ": " + ec.message();
        }
        return false;
      }
      const std::filesystem::path parent_dir = dst.parent_path();
      if (!parent_dir.empty() && !SyncDirectory(parent_dir, error))
      {
        return false;
      }
      return true;
    }

    bool RemoveFileIfExists(const std::filesystem::path &path, std::string *error)
    {
      std::error_code ec;
      const bool exists = std::filesystem::exists(path, ec);
      if (ec)
      {
        if (error != nullptr)
        {
          *error = "check file existence failed: " + path.string() + ": " + ec.message();
        }
        return false;
      }
      if (!exists)
      {
        return true;
      }
      ec.clear();
      std::filesystem::remove(path, ec);
      if (ec)
      {
        if (error != nullptr)
        {
          *error = "remove file failed: " + path.string() + ": " + ec.message();
        }
        return false;
      }
      return true;
    }

    // ---------- 段文件命名 ----------

    std::string SegmentFileName(std::uint64_t segment_id)
    {
      std::ostringstream oss;
      oss << kSegmentPrefix << std::setw(20) << std::setfill('0') << segment_id << kSegmentSuffix;
      return oss.str();
    }

    bool ParseSegmentFileId(const std::filesystem::path &path, std::uint64_t *segment_id)
    {
      if (segment_id == nullptr)
      {
        return false;
      }
      const std::string name = path.filename().string();
      const std::size_t prefix_size = std::strlen(kSegmentPrefix);
      const std::size_t suffix_size = std::strlen(kSegmentSuffix);
      if (name.size() <= prefix_size + suffix_size ||
          name.rfind(kSegmentPrefix, 0) != 0 ||
          name.substr(name.size() - suffix_size) != kSegmentSuffix)
      {
        return false;
      }
      const std::string digits =
          name.substr(prefix_size, name.size() - prefix_size - suffix_size);
      if (digits.empty() ||
          !std::all_of(digits.begin(), digits.end(), [](unsigned char ch)
                       { return ch >= '0' && ch <= '9'; }))
      {
        return false;
      }
      try
      {
        *segment_id = static_cast<std::uint64_t>(std::stoull(digits));
      }
      catch (...)
      {
        return false;
      }
      return true;
    }

    // ---------- WAL 帧 / 索引 / HardState 结构 ----------

    struct IndexRecord
    {
      std::uint64_t index{0};
      std::uint64_t segment_id{0};
      std::uint64_t offset{0};
    };

    struct SegmentInfo
    {
      std::uint64_t segment_id{0};
      std::uint64_t first_index{0};
      std::uint64_t last_index{0};
      std::uint64_t size_bytes{0};
    };

    struct WalFrameHeader
    {
      std::uint32_t magic{0};
      std::uint32_t version{0};
      std::uint64_t index{0};
      std::uint64_t term{0};
      std::uint32_t entry_type{0};
      std::uint32_t encoding_version{0};
      std::uint32_t payload_size{0};
      std::uint32_t crc32{0};
    };

    std::size_t FrameSize(const LogEntry &entry)
    {
      return kWalFrameHeaderBytes + entry.payload.size();
    }

    std::uint32_t ComputeFrameCrc(const WalFrameHeader &header,
                                  const std::vector<std::uint8_t> &payload)
    {
      Crc32Builder crc;
      crc.AppendU32(header.magic);
      crc.AppendU32(header.version);
      crc.AppendU64(header.index);
      crc.AppendU64(header.term);
      crc.AppendU32(header.entry_type);
      crc.AppendU32(header.encoding_version);
      crc.AppendU32(header.payload_size);
      if (!payload.empty())
      {
        crc.Append(payload.data(), payload.size());
      }
      return crc.Final();
    }

    bool WriteFrameHeader(std::ostream &out, const WalFrameHeader &header)
    {
      return WriteU32(out, header.magic) &&
             WriteU32(out, header.version) &&
             WriteU64(out, header.index) &&
             WriteU64(out, header.term) &&
             WriteU32(out, header.entry_type) &&
             WriteU32(out, header.encoding_version) &&
             WriteU32(out, header.payload_size) &&
             WriteU32(out, header.crc32);
    }

    bool ReadFrameHeader(std::istream &in, WalFrameHeader *header)
    {
      if (header == nullptr)
      {
        return false;
      }
      return ReadU32(in, &header->magic) &&
             ReadU32(in, &header->version) &&
             ReadU64(in, &header->index) &&
             ReadU64(in, &header->term) &&
             ReadU32(in, &header->entry_type) &&
             ReadU32(in, &header->encoding_version) &&
             ReadU32(in, &header->payload_size) &&
             ReadU32(in, &header->crc32);
    }

    bool WriteFrame(std::ostream &out, const LogEntry &entry, std::string *error)
    {
      WalFrameHeader header;
      header.magic = kWalFrameMagic;
      header.version = kWalFrameVersion;
      header.index = entry.index;
      header.term = entry.term;
      header.entry_type = static_cast<std::uint32_t>(entry.entry_type);
      header.encoding_version = entry.encoding_version;
      header.payload_size = static_cast<std::uint32_t>(entry.payload.size());
      header.crc32 = ComputeFrameCrc(header, entry.payload);

      if (!WriteFrameHeader(out, header))
      {
        if (error != nullptr)
        {
          *error = "write WAL frame header failed";
        }
        return false;
      }
      if (!entry.payload.empty())
      {
        out.write(reinterpret_cast<const char *>(entry.payload.data()),
                  static_cast<std::streamsize>(entry.payload.size()));
        if (!out)
        {
          if (error != nullptr)
          {
            *error = "write WAL frame payload failed";
          }
          return false;
        }
      }
      return true;
    }

    bool ReadFrameAt(const std::filesystem::path &path,
                     std::uint64_t offset,
                     LogEntry *entry,
                     RaftStorageError *error)
    {
      if (entry == nullptr)
      {
        return SetError(error, RaftStorageErrorKind::kInvalidArgument,
                        "ReadFrameAt target must not be null");
      }
      std::ifstream in(path, std::ios::binary);
      if (!in.is_open())
      {
        return SetError(error, RaftStorageErrorKind::kIoError,
                        "open WAL segment failed: " + path.string());
      }
      in.seekg(static_cast<std::streamoff>(offset), std::ios::beg);
      if (!in)
      {
        return SetError(error, RaftStorageErrorKind::kIoError,
                        "seek WAL segment failed: path=" + path.string() +
                            ", offset=" + std::to_string(offset));
      }

      WalFrameHeader header;
      if (!ReadFrameHeader(in, &header))
      {
        return SetError(error, RaftStorageErrorKind::kCorruptedFrame,
                        "read WAL frame header failed: path=" + path.string() +
                            ", offset=" + std::to_string(offset));
      }
      if (header.magic != kWalFrameMagic || header.version != kWalFrameVersion)
      {
        return SetError(error, RaftStorageErrorKind::kCorruptedFrame,
                        "invalid WAL frame magic/version at path=" + path.string() +
                            ", offset=" + std::to_string(offset));
      }
      if (header.payload_size > kRaftStorageEntrySizeSanityLimitBytes)
      {
        return SetError(error, RaftStorageErrorKind::kCorruptedFrame,
                        "WAL frame payload_size exceeds sanity limit: path=" + path.string() +
                            ", offset=" + std::to_string(offset) +
                            ", payload_size=" + std::to_string(header.payload_size));
      }
      std::vector<std::uint8_t> payload(header.payload_size);
      if (header.payload_size > 0)
      {
        in.read(reinterpret_cast<char *>(payload.data()),
                static_cast<std::streamsize>(header.payload_size));
        if (!in ||
            in.gcount() != static_cast<std::streamsize>(header.payload_size))
        {
          return SetError(error, RaftStorageErrorKind::kCorruptedFrame,
                          "truncated WAL frame payload at path=" + path.string() +
                              ", offset=" + std::to_string(offset));
        }
      }
      if (ComputeFrameCrc(header, payload) != header.crc32)
      {
        return SetError(error, RaftStorageErrorKind::kCorruptedFrame,
                        "WAL frame CRC mismatch at path=" + path.string() +
                            ", offset=" + std::to_string(offset) +
                            ", index=" + std::to_string(header.index));
      }
      if (!IsKnownLogEntryType(header.entry_type))
      {
        return SetError(error, RaftStorageErrorKind::kUnsupportedFormat,
                        "unknown WAL entry_type=" + std::to_string(header.entry_type) +
                            ", path=" + path.string() +
                            ", offset=" + std::to_string(offset));
      }
      if (!IsSupportedLogEntryEncoding(header.encoding_version))
      {
        return SetError(error, RaftStorageErrorKind::kUnsupportedFormat,
                        "unsupported WAL encoding_version=" +
                            std::to_string(header.encoding_version) +
                            ", path=" + path.string() +
                            ", offset=" + std::to_string(offset));
      }

      entry->index = header.index;
      entry->term = header.term;
      entry->entry_type = static_cast<LogEntryType>(header.entry_type);
      entry->encoding_version = header.encoding_version;
      entry->payload = std::move(payload);
      return true;
    }

    // ---------- HardState 文件 ----------

    bool ReadHardStateFile(const std::filesystem::path &path,
                           RaftHardState *state,
                           bool *exists,
                           RaftStorageError *error)
    {
      if (state == nullptr || exists == nullptr)
      {
        return SetError(error, RaftStorageErrorKind::kInvalidArgument,
                        "hard state output must not be null");
      }
      *exists = false;
      std::error_code ec;
      if (!std::filesystem::exists(path, ec))
      {
        if (ec)
        {
          return SetError(error, RaftStorageErrorKind::kIoError,
                          "check hard state file failed: " + path.string() + ": " + ec.message());
        }
        return true;
      }
      *exists = true;

      std::ifstream in(path, std::ios::binary);
      if (!in.is_open())
      {
        return SetError(error, RaftStorageErrorKind::kIoError,
                        "open hard state file failed: " + path.string());
      }
      std::uint32_t magic = 0;
      std::uint32_t version = 0;
      std::uint64_t current_term = 0;
      std::int64_t voted_for = -1;
      std::uint64_t commit_index = 0;
      std::uint32_t stored_crc = 0;
      if (!ReadU32(in, &magic) || !ReadU32(in, &version) ||
          !ReadU64(in, &current_term) || !ReadI64(in, &voted_for) ||
          !ReadU64(in, &commit_index) || !ReadU32(in, &stored_crc))
      {
        return SetError(error, RaftStorageErrorKind::kHardStateInconsistent,
                        "hard state file is truncated or unreadable: " + path.string());
      }
      if (magic != kHardStateMagic || version != kHardStateVersion)
      {
        return SetError(error, RaftStorageErrorKind::kHardStateInconsistent,
                        "invalid hard state magic/version: path=" + path.string() +
                            ", magic=" + std::to_string(magic) +
                            ", version=" + std::to_string(version));
      }
      Crc32Builder crc;
      crc.AppendU32(magic);
      crc.AppendU32(version);
      crc.AppendU64(current_term);
      crc.AppendU64(static_cast<std::uint64_t>(voted_for));
      crc.AppendU64(commit_index);
      if (crc.Final() != stored_crc)
      {
        return SetError(error, RaftStorageErrorKind::kHardStateInconsistent,
                        "hard state CRC mismatch: path=" + path.string());
      }
      if (voted_for < -1)
      {
        return SetError(error, RaftStorageErrorKind::kHardStateInconsistent,
                        "invalid hard state voted_for: path=" + path.string() +
                            ", voted_for=" + std::to_string(voted_for));
      }
      state->current_term = current_term;
      state->voted_for = static_cast<int>(voted_for);
      state->commit_index = commit_index;
      return true;
    }

    bool WriteHardStateFile(const std::filesystem::path &dir,
                            const RaftHardState &state,
                            RaftStorageError *error)
    {
      std::error_code ec;
      std::filesystem::create_directories(dir, ec);
      if (ec)
      {
        return SetError(error, RaftStorageErrorKind::kIoError,
                        "create data dir failed: " + ec.message());
      }
      const std::filesystem::path temp_path = dir / kHardStateTempFileName;
      const std::filesystem::path target_path = dir / kHardStateFileName;

      std::ofstream out(temp_path, std::ios::binary | std::ios::trunc);
      if (!out.is_open())
      {
        return SetError(error, RaftStorageErrorKind::kIoError,
                        "open hard state temp file failed: " + temp_path.string());
      }
      Crc32Builder crc;
      crc.AppendU32(kHardStateMagic);
      crc.AppendU32(kHardStateVersion);
      crc.AppendU64(state.current_term);
      crc.AppendU64(static_cast<std::uint64_t>(static_cast<std::int64_t>(state.voted_for)));
      crc.AppendU64(state.commit_index);

      const bool write_ok =
          WriteU32(out, kHardStateMagic) &&
          WriteU32(out, kHardStateVersion) &&
          WriteU64(out, state.current_term) &&
          WriteI64(out, static_cast<std::int64_t>(state.voted_for)) &&
          WriteU64(out, state.commit_index) &&
          WriteU32(out, crc.Final());
      if (!write_ok)
      {
        return SetError(error, RaftStorageErrorKind::kIoError,
                        "write hard state temp file failed: " + temp_path.string());
      }
      out.flush();
      if (!out)
      {
        return SetError(error, RaftStorageErrorKind::kIoError,
                        "flush hard state temp file failed: " + temp_path.string());
      }
      out.close();

      std::string sync_error;
      if (!SyncFile(temp_path, &sync_error))
      {
        return SetError(error, RaftStorageErrorKind::kIoError, sync_error);
      }
      if (!AtomicReplaceFile(temp_path, target_path, &sync_error))
      {
        return SetError(error, RaftStorageErrorKind::kIoError, sync_error);
      }
      return true;
    }

    bool IndexMapsEqual(const std::map<std::uint64_t, IndexRecord> &lhs,
                        const std::map<std::uint64_t, IndexRecord> &rhs)
    {
      if (lhs.size() != rhs.size())
      {
        return false;
      }
      auto lit = lhs.begin();
      auto rit = rhs.begin();
      for (; lit != lhs.end() && rit != rhs.end(); ++lit, ++rit)
      {
        if (lit->first != rit->first ||
            lit->second.index != rit->second.index ||
            lit->second.segment_id != rit->second.segment_id ||
            lit->second.offset != rit->second.offset)
        {
          return false;
        }
      }
      return true;
    }

    bool ReadIndexRecordFromStream(std::istream &in, IndexRecord *record)
    {
      if (record == nullptr)
      {
        return false;
      }
      std::uint32_t crc = 0;
      std::uint32_t reserved = 0;
      if (!ReadU64(in, &record->index) ||
          !ReadU64(in, &record->segment_id) ||
          !ReadU64(in, &record->offset) ||
          !ReadU32(in, &crc) ||
          !ReadU32(in, &reserved))
      {
        return false;
      }
      Crc32Builder builder;
      builder.AppendU64(record->index);
      builder.AppendU64(record->segment_id);
      builder.AppendU64(record->offset);
      return builder.Final() == crc;
    }

    bool WriteIndexRecordToStream(std::ostream &out, const IndexRecord &record)
    {
      Crc32Builder builder;
      builder.AppendU64(record.index);
      builder.AppendU64(record.segment_id);
      builder.AppendU64(record.offset);
      return WriteU64(out, record.index) &&
             WriteU64(out, record.segment_id) &&
             WriteU64(out, record.offset) &&
             WriteU32(out, builder.Final()) &&
             WriteU32(out, 0U);
    }

    // 返回 true 且 exists=false 表示索引文件不存在；返回 true 且 exists=true 表示解析成功。
    // 返回 false 表示索引存在但损坏/失效，reason 给出原因。
    bool ReadIndexFile(const std::filesystem::path &path,
                       std::map<std::uint64_t, IndexRecord> *out,
                       bool *exists,
                       std::string *reason)
    {
      out->clear();
      *exists = false;
      std::error_code ec;
      if (!std::filesystem::exists(path, ec))
      {
        if (ec)
        {
          if (reason != nullptr)
          {
            *reason = "check index file failed: " + ec.message();
          }
          return false;
        }
        return true;
      }
      *exists = true;

      std::ifstream in(path, std::ios::binary);
      if (!in.is_open())
      {
        if (reason != nullptr)
        {
          *reason = "open index file failed: " + path.string();
        }
        return false;
      }
      std::uint32_t magic = 0;
      std::uint32_t version = 0;
      std::uint64_t reserved = 0;
      if (!ReadU32(in, &magic) || !ReadU32(in, &version) || !ReadU64(in, &reserved))
      {
        if (reason != nullptr)
        {
          *reason = "index header truncated";
        }
        return false;
      }
      if (magic != kWalIndexMagic || version != kWalIndexVersion)
      {
        if (reason != nullptr)
        {
          *reason = "invalid index magic/version: magic=" + std::to_string(magic) +
                    ", version=" + std::to_string(version);
        }
        return false;
      }

      std::optional<std::uint64_t> previous_index;
      while (true)
      {
        if (in.peek() == std::char_traits<char>::eof())
        {
          break;
        }
        IndexRecord record;
        if (!ReadIndexRecordFromStream(in, &record))
        {
          if (reason != nullptr)
          {
            *reason = "corrupted or truncated index record after index=" +
                      (previous_index.has_value()
                           ? std::to_string(*previous_index)
                           : std::string("<none>"));
          }
          return false;
        }
        if (previous_index.has_value() && record.index != *previous_index + 1)
        {
          if (reason != nullptr)
          {
            *reason = "index records not contiguous: previous=" +
                      std::to_string(*previous_index) +
                      ", current=" + std::to_string(record.index);
          }
          return false;
        }
        previous_index = record.index;
        if (!out->emplace(record.index, record).second)
        {
          if (reason != nullptr)
          {
            *reason = "duplicate index record: index=" + std::to_string(record.index);
          }
          return false;
        }
      }
      return true;
    }

    class FileRaftStorage final : public IRaftStorage
    {
    public:
      FileRaftStorage(std::string data_dir, std::size_t wal_segment_bytes)
          : data_dir_(std::move(data_dir)),
            log_dir_(std::filesystem::path(data_dir_) / kLogDirName),
            wal_segment_bytes_(wal_segment_bytes == 0
                                   ? RaftLimits{}.wal_segment_bytes
                                   : wal_segment_bytes)
      {
      }

      bool Load(RaftHardState *hard_state,
                std::vector<LogEntry> *log,
                RaftStorageRecoveryReport *report,
                RaftStorageError *error) override
      {
        if (error != nullptr)
        {
          error->Reset();
        }
        if (hard_state == nullptr || log == nullptr || report == nullptr)
        {
          return SetError(error, RaftStorageErrorKind::kInvalidArgument,
                          "Load arguments must not be null");
        }
        *hard_state = RaftHardState{};
        log->clear();
        *report = RaftStorageRecoveryReport{};
        CloseActiveStreams();
        index_.clear();
        segments_.clear();
        max_segment_id_ = 0;
        next_segment_id_ = 1;
        snapshot_safe_index_ = 0;
        log_dir_entry_dirty_ = false;

        // 1. 列出所有段文件，并检查段号是否连续（中间缺段 = 段缺失）。
        struct SegmentFile
        {
          std::uint64_t segment_id{0};
          std::filesystem::path path;
        };
        std::vector<SegmentFile> segment_files;
        std::error_code ec;
        if (std::filesystem::exists(log_dir_, ec))
        {
          if (ec)
          {
            return SetError(error, RaftStorageErrorKind::kIoError,
                            "check log dir failed: " + ec.message());
          }
          for (const auto &entry : std::filesystem::directory_iterator(log_dir_, ec))
          {
            if (ec)
            {
              break;
            }
            if (!entry.is_regular_file())
            {
              continue;
            }
            std::uint64_t segment_id = 0;
            if (!ParseSegmentFileId(entry.path(), &segment_id))
            {
              continue;
            }
            segment_files.push_back(SegmentFile{segment_id, entry.path()});
          }
          if (ec)
          {
            return SetError(error, RaftStorageErrorKind::kIoError,
                            "iterate log dir failed: " + ec.message());
          }
        }
        std::sort(segment_files.begin(), segment_files.end(),
                  [](const SegmentFile &lhs, const SegmentFile &rhs)
                  { return lhs.segment_id < rhs.segment_id; });
        for (std::size_t i = 1; i < segment_files.size(); ++i)
        {
          if (segment_files[i].segment_id != segment_files[i - 1].segment_id + 1)
          {
            return SetError(error, RaftStorageErrorKind::kMissingSegment,
                            "missing WAL segment between segment_id=" +
                                std::to_string(segment_files[i - 1].segment_id) +
                                " and segment_id=" +
                                std::to_string(segment_files[i].segment_id));
          }
        }

        // 2. 顺序扫描段文件与帧，识别 torn tail 并截断。
        std::vector<LogEntry> entries;
        std::map<std::uint64_t, IndexRecord> scanned_index;
        std::map<std::uint64_t, SegmentInfo> scanned_segments;
        bool torn_tail_truncated = false;
        std::uint64_t truncated_to_index = 0;

        for (std::size_t si = 0; si < segment_files.size(); ++si)
        {
          const bool is_last_segment = (si + 1 == segment_files.size());
          const SegmentFile &segment_file = segment_files[si];
          const std::filesystem::path segment_path = segment_file.path;

          std::uintmax_t file_size_raw = 0;
          ec.clear();
          file_size_raw = std::filesystem::file_size(segment_path, ec);
          if (ec)
          {
            return SetError(error, RaftStorageErrorKind::kIoError,
                            "stat WAL segment failed: " + segment_path.string() + ": " + ec.message());
          }
          const std::uint64_t file_size = static_cast<std::uint64_t>(file_size_raw);
          if (file_size < kSegmentHeaderBytes)
          {
            return SetError(error, RaftStorageErrorKind::kCorruptedFrame,
                            "WAL segment header truncated: " + segment_path.string());
          }

          std::ifstream in(segment_path, std::ios::binary);
          if (!in.is_open())
          {
            return SetError(error, RaftStorageErrorKind::kIoError,
                            "open WAL segment failed: " + segment_path.string());
          }
          std::uint32_t magic = 0;
          std::uint32_t version = 0;
          std::uint64_t header_segment_id = 0;
          if (!ReadU32(in, &magic) || !ReadU32(in, &version) ||
              !ReadU64(in, &header_segment_id))
          {
            return SetError(error, RaftStorageErrorKind::kCorruptedFrame,
                            "read WAL segment header failed: " + segment_path.string());
          }
          if (magic != kSegmentMagic || version != kSegmentVersion)
          {
            return SetError(error, RaftStorageErrorKind::kUnsupportedFormat,
                            "unsupported WAL segment header: path=" + segment_path.string() +
                                ", magic=" + std::to_string(magic) +
                                ", version=" + std::to_string(version));
          }
          if (header_segment_id != segment_file.segment_id)
          {
            return SetError(error, RaftStorageErrorKind::kCorruptedFrame,
                            "WAL segment header id mismatch: path=" + segment_path.string() +
                                ", header_id=" + std::to_string(header_segment_id) +
                                ", filename_id=" + std::to_string(segment_file.segment_id));
          }

          SegmentInfo segment_info;
          segment_info.segment_id = segment_file.segment_id;
          bool has_entries_in_segment = false;
          std::uint64_t offset = kSegmentHeaderBytes;
          bool segment_torn = false;
          std::uint64_t torn_offset = 0;

          while (offset < file_size)
          {
            const std::uint64_t remaining = file_size - offset;
            if (remaining < kWalFrameHeaderBytes)
            {
              if (is_last_segment)
              {
                segment_torn = true;
                torn_offset = offset;
                break;
              }
              return SetError(error, RaftStorageErrorKind::kCorruptedFrame,
                              "truncated WAL frame header in non-final segment: path=" +
                                  segment_path.string() + ", offset=" + std::to_string(offset));
            }

            WalFrameHeader header;
            if (!ReadFrameHeader(in, &header))
            {
              return SetError(error, RaftStorageErrorKind::kCorruptedFrame,
                              "read WAL frame header failed: path=" + segment_path.string() +
                                  ", offset=" + std::to_string(offset));
            }
            if (header.magic != kWalFrameMagic || header.version != kWalFrameVersion)
            {
              return SetError(error, RaftStorageErrorKind::kCorruptedFrame,
                              "invalid WAL frame magic/version: path=" + segment_path.string() +
                                  ", offset=" + std::to_string(offset) +
                                  ", magic=" + std::to_string(header.magic) +
                                  ", version=" + std::to_string(header.version));
            }
            if (header.payload_size > kRaftStorageEntrySizeSanityLimitBytes)
            {
              return SetError(error, RaftStorageErrorKind::kCorruptedFrame,
                              "WAL frame payload_size exceeds sanity limit: path=" +
                                  segment_path.string() +
                                  ", offset=" + std::to_string(offset) +
                                  ", payload_size=" + std::to_string(header.payload_size));
            }
            if (remaining - kWalFrameHeaderBytes < header.payload_size)
            {
              if (is_last_segment)
              {
                segment_torn = true;
                torn_offset = offset;
                break;
              }
              return SetError(error, RaftStorageErrorKind::kCorruptedFrame,
                              "truncated WAL frame payload in non-final segment: path=" +
                                  segment_path.string() + ", offset=" + std::to_string(offset));
            }

            std::vector<std::uint8_t> payload(header.payload_size);
            if (header.payload_size > 0)
            {
              in.read(reinterpret_cast<char *>(payload.data()),
                      static_cast<std::streamsize>(header.payload_size));
              if (!in ||
                  in.gcount() != static_cast<std::streamsize>(header.payload_size))
              {
                return SetError(error, RaftStorageErrorKind::kIoError,
                                "read WAL frame payload failed: path=" +
                                    segment_path.string() +
                                    ", offset=" + std::to_string(offset));
              }
            }
            if (ComputeFrameCrc(header, payload) != header.crc32)
            {
              return SetError(error, RaftStorageErrorKind::kCorruptedFrame,
                              "WAL frame CRC mismatch: path=" + segment_path.string() +
                                  ", offset=" + std::to_string(offset) +
                                  ", index=" + std::to_string(header.index));
            }
            if (!IsKnownLogEntryType(header.entry_type))
            {
              return SetError(error, RaftStorageErrorKind::kUnsupportedFormat,
                              "unknown WAL entry_type=" + std::to_string(header.entry_type) +
                                  ", path=" + segment_path.string() +
                                  ", offset=" + std::to_string(offset));
            }
            if (!IsSupportedLogEntryEncoding(header.encoding_version))
            {
              return SetError(error, RaftStorageErrorKind::kUnsupportedFormat,
                              "unsupported WAL encoding_version=" +
                                  std::to_string(header.encoding_version) +
                                  ", path=" + segment_path.string() +
                                  ", offset=" + std::to_string(offset));
            }

            LogEntry entry;
            entry.index = header.index;
            entry.term = header.term;
            entry.entry_type = static_cast<LogEntryType>(header.entry_type);
            entry.encoding_version = header.encoding_version;
            entry.payload = std::move(payload);

            if (!entries.empty() && entry.index != entries.back().index + 1)
            {
              return SetError(error, RaftStorageErrorKind::kNonContiguousLog,
                              "WAL log index not contiguous: expected=" +
                                  std::to_string(entries.back().index + 1) +
                                  ", actual=" + std::to_string(entry.index) +
                                  ", path=" + segment_path.string() +
                                  ", offset=" + std::to_string(offset));
            }

            if (!has_entries_in_segment)
            {
              segment_info.first_index = entry.index;
              has_entries_in_segment = true;
            }
            segment_info.last_index = entry.index;
            scanned_index[entry.index] = IndexRecord{entry.index, segment_file.segment_id, offset};
            entries.push_back(std::move(entry));
            offset += kWalFrameHeaderBytes + header.payload_size;
          }
          in.close();

          if (segment_torn)
          {
            ec.clear();
            std::filesystem::resize_file(segment_path, torn_offset, ec);
            if (ec)
            {
              return SetError(error, RaftStorageErrorKind::kIoError,
                              "truncate torn WAL tail failed: " + segment_path.string() +
                                  ": " + ec.message());
            }
            std::string sync_error;
            if (!SyncFile(segment_path, &sync_error))
            {
              return SetError(error, RaftStorageErrorKind::kIoError, sync_error);
            }
            torn_tail_truncated = true;
            truncated_to_index = entries.empty() ? 0 : entries.back().index;
            report->diagnostics.push_back(
                "torn WAL tail detected and truncated: path=" + segment_path.string() +
                ", truncated_offset=" + std::to_string(torn_offset) +
                ", truncated_to_index=" + std::to_string(truncated_to_index));
            segment_info.size_bytes = torn_offset;
          }
          else
          {
            segment_info.size_bytes = file_size;
          }

          if (has_entries_in_segment)
          {
            scanned_segments[segment_file.segment_id] = segment_info;
          }
          else
          {
            // 只有段头、没有完整帧的尾部段（rollover 后写帧前崩溃）：移除以保持恢复边界干净。
            std::string remove_error;
            if (RemoveFileIfExists(segment_path, &remove_error))
            {
              report->diagnostics.push_back(
                  "removed empty trailing WAL segment: " + segment_path.string());
            }
          }
        }

        // 3. 读取并校验 HardState。
        const std::filesystem::path hard_state_path =
            std::filesystem::path(data_dir_) / kHardStateFileName;
        bool hard_state_exists = false;
        RaftHardState loaded_hard_state;
        if (!ReadHardStateFile(hard_state_path, &loaded_hard_state, &hard_state_exists, error))
        {
          return false;
        }
        if (!hard_state_exists && !entries.empty())
        {
          return SetError(error, RaftStorageErrorKind::kHardStateInconsistent,
                          "hard state file is missing but WAL contains " +
                              std::to_string(entries.size()) + " entries");
        }
        if (hard_state_exists && !entries.empty() &&
            loaded_hard_state.commit_index > entries.back().index)
        {
          return SetError(error, RaftStorageErrorKind::kHardStateInconsistent,
                          "hard state commit_index=" +
                              std::to_string(loaded_hard_state.commit_index) +
                              " exceeds WAL last_log_index=" +
                              std::to_string(entries.back().index));
        }

        // 4. 校验索引；缺失/损坏/与扫描结果不一致时降级为扫描重建并明确记录诊断。
        const std::filesystem::path index_path = log_dir_ / kIndexFileName;
        bool index_exists = false;
        std::map<std::uint64_t, IndexRecord> loaded_index;
        std::string index_reason;
        const bool index_parse_ok =
            ReadIndexFile(index_path, &loaded_index, &index_exists, &index_reason);
        if (index_parse_ok && index_exists)
        {
          for (const auto &item : loaded_index)
          {
            if (scanned_segments.find(item.second.segment_id) == scanned_segments.end())
            {
              return SetError(error, RaftStorageErrorKind::kMissingSegment,
                              "wal.index references missing segment_id=" +
                                  std::to_string(item.second.segment_id) +
                                  ", index=" + std::to_string(item.first));
            }
          }
        }

        bool need_rebuild_index = false;
        if (!index_exists)
        {
          if (!entries.empty())
          {
            need_rebuild_index = true;
            report->diagnostics.push_back(
                "wal.index missing; rebuilt from WAL scan, entries=" +
                std::to_string(entries.size()));
          }
        }
        else if (!index_parse_ok)
        {
          need_rebuild_index = true;
          report->diagnostics.push_back(
              "wal.index corrupted (" + index_reason + "); rebuilt from WAL scan");
        }
        else if (!IndexMapsEqual(loaded_index, scanned_index))
        {
          need_rebuild_index = true;
          report->diagnostics.push_back(
              "wal.index mapping mismatch (index_entries=" +
              std::to_string(loaded_index.size()) +
              ", scanned_entries=" + std::to_string(scanned_index.size()) +
              "); rebuilt from WAL scan");
        }

        index_ = scanned_index;
        if (need_rebuild_index)
        {
          report->index_rebuilt = true;
          if (!RewriteIndexFile(error))
          {
            return false;
          }
        }
        else if (index_parse_ok && index_exists)
        {
          index_ = std::move(loaded_index);
        }

        segments_ = std::move(scanned_segments);
        max_segment_id_ = segments_.empty() ? 0 : segments_.rbegin()->first;
        next_segment_id_ = max_segment_id_ + 1;
        log_dir_entry_dirty_ = false;

        *hard_state = loaded_hard_state;
        *log = std::move(entries);
        report->hard_state_loaded = hard_state_exists;
        report->torn_tail_truncated = torn_tail_truncated;
        report->truncated_to_index = truncated_to_index;
        report->entry_count = log->size();
        report->first_log_index = log->empty() ? 0 : log->front().index;
        report->last_log_index = log->empty() ? 0 : log->back().index;
        return true;
      }

      bool Append(const std::vector<LogEntry> &entries,
                  RaftStorageError *error) override
      {
        if (error != nullptr)
        {
          error->Reset();
        }
        if (entries.empty())
        {
          return true;
        }
        for (std::size_t i = 0; i < entries.size(); ++i)
        {
          const LogEntry &entry = entries[i];
          if (!IsKnownLogEntryType(static_cast<std::uint32_t>(entry.entry_type)))
          {
            return SetError(error, RaftStorageErrorKind::kInvalidArgument,
                            "append entry has unknown entry_type at index=" +
                                std::to_string(entry.index));
          }
          if (!IsSupportedLogEntryEncoding(entry.encoding_version))
          {
            return SetError(error, RaftStorageErrorKind::kUnsupportedFormat,
                            "append entry has unsupported encoding_version=" +
                                std::to_string(entry.encoding_version) +
                                " at index=" + std::to_string(entry.index));
          }
          if (entry.payload.size() > kRaftStorageEntrySizeSanityLimitBytes)
          {
            return SetError(error, RaftStorageErrorKind::kInvalidArgument,
                            "append entry payload too large at index=" +
                                std::to_string(entry.index));
          }
          if (i > 0 && entry.index != entries[i - 1].index + 1)
          {
            return SetError(error, RaftStorageErrorKind::kNonContiguousLog,
                            "append entries are not contiguous: previous=" +
                                std::to_string(entries[i - 1].index) +
                                ", current=" + std::to_string(entry.index));
          }
        }
        if (!index_.empty())
        {
          const std::uint64_t expected = index_.rbegin()->first + 1;
          if (entries.front().index != expected)
          {
            return SetError(error, RaftStorageErrorKind::kNonContiguousLog,
                            "append starts at index=" +
                                std::to_string(entries.front().index) +
                                ", expected=" + std::to_string(expected));
          }
        }

        std::error_code ec;
        std::filesystem::create_directories(log_dir_, ec);
        if (ec)
        {
          return SetError(error, RaftStorageErrorKind::kIoError,
                          "create log dir failed: " + ec.message());
        }

        bool force_new_segment = false;
        for (const LogEntry &entry : entries)
        {
          const std::size_t frame_bytes = FrameSize(entry);
          if (active_out_.is_open() && active_segment_size_ > kSegmentHeaderBytes &&
              active_segment_size_ + frame_bytes > wal_segment_bytes_)
          {
            // 按字节阈值 rollover：切换前先把当前段落盘。
            active_out_.flush();
            if (!active_out_)
            {
              return SetError(error, RaftStorageErrorKind::kIoError,
                              "flush WAL segment before rollover failed: " +
                                  SegmentPath(active_segment_id_).string());
            }
            std::string sync_error;
            if (!SyncFile(SegmentPath(active_segment_id_), &sync_error))
            {
              return SetError(error, RaftStorageErrorKind::kIoError, sync_error);
            }
            active_out_.close();
            active_segment_id_ = 0;
            active_segment_size_ = 0;
            force_new_segment = true;
          }

          if (force_new_segment || !active_out_.is_open())
          {
            if (!EnsureActiveSegment(entry.index, force_new_segment, error))
            {
              return false;
            }
            force_new_segment = false;
          }

          const std::uint64_t offset = active_segment_size_;
          std::string write_error;
          if (!WriteFrame(active_out_, entry, &write_error))
          {
            return SetError(error, RaftStorageErrorKind::kIoError, write_error);
          }

          IndexRecord record;
          record.index = entry.index;
          record.segment_id = active_segment_id_;
          record.offset = offset;
          if (!AppendIndexRecord(record, error))
          {
            return false;
          }
          index_[record.index] = record;

          auto segment_it = segments_.find(active_segment_id_);
          if (segment_it != segments_.end())
          {
            segment_it->second.last_index = entry.index;
            segment_it->second.size_bytes = offset + frame_bytes;
          }
          active_segment_size_ = offset + frame_bytes;
        }

        active_out_.flush();
        if (!active_out_)
        {
          return SetError(error, RaftStorageErrorKind::kIoError,
                          "flush WAL segment after append failed: " +
                              SegmentPath(active_segment_id_).string());
        }
        if (index_out_.is_open())
        {
          index_out_.flush();
          if (!index_out_)
          {
            return SetError(error, RaftStorageErrorKind::kIoError,
                            "flush wal.index after append failed");
          }
        }
        return true;
      }

      bool SyncThrough(std::uint64_t index, RaftStorageError *error) override
      {
        if (error != nullptr)
        {
          error->Reset();
        }
        if (index_.empty())
        {
          if (index == 0)
          {
            return true;
          }
          return SetError(error, RaftStorageErrorKind::kInvalidArgument,
                          "sync index=" + std::to_string(index) +
                              " exceeds empty last_log_index=0");
        }
        if (index > index_.rbegin()->first)
        {
          return SetError(error, RaftStorageErrorKind::kInvalidArgument,
                          "sync index=" + std::to_string(index) +
                              " exceeds last_log_index=" +
                              std::to_string(index_.rbegin()->first));
        }

        std::string sync_error;
        if (active_out_.is_open())
        {
          active_out_.flush();
          if (!active_out_)
          {
            return SetError(error, RaftStorageErrorKind::kIoError,
                            "flush WAL segment before sync failed");
          }
          if (!SyncFile(SegmentPath(active_segment_id_), &sync_error))
          {
            return SetError(error, RaftStorageErrorKind::kIoError, sync_error);
          }
        }
        else if (!segments_.empty())
        {
          if (!SyncFile(SegmentPath(segments_.rbegin()->first), &sync_error))
          {
            return SetError(error, RaftStorageErrorKind::kIoError, sync_error);
          }
        }
        if (index_out_.is_open())
        {
          index_out_.flush();
          if (!index_out_)
          {
            return SetError(error, RaftStorageErrorKind::kIoError,
                            "flush wal.index before sync failed");
          }
        }
        std::error_code ec;
        const std::filesystem::path index_path = log_dir_ / kIndexFileName;
        if (std::filesystem::exists(index_path, ec))
        {
          if (!SyncFile(index_path, &sync_error))
          {
            return SetError(error, RaftStorageErrorKind::kIoError, sync_error);
          }
        }
        if (log_dir_entry_dirty_)
        {
          if (!SyncDirectory(log_dir_, &sync_error))
          {
            return SetError(error, RaftStorageErrorKind::kIoError, sync_error);
          }
          log_dir_entry_dirty_ = false;
        }
        return true;
      }

      bool SaveHardState(const RaftHardState &state, RaftStorageError *error) override
      {
        if (error != nullptr)
        {
          error->Reset();
        }
        return WriteHardStateFile(data_dir_, state, error);
      }

      bool ReadRange(std::uint64_t first_index,
                     std::size_t max_bytes,
                     std::vector<LogEntry> *out,
                     RaftStorageError *error) override
      {
        if (error != nullptr)
        {
          error->Reset();
        }
        if (out == nullptr)
        {
          return SetError(error, RaftStorageErrorKind::kInvalidArgument,
                          "ReadRange output must not be null");
        }
        out->clear();
        if (index_.empty())
        {
          return true;
        }
        if (first_index < index_.begin()->first)
        {
          return SetError(error, RaftStorageErrorKind::kInvalidArgument,
                          "read range first_index=" + std::to_string(first_index) +
                              " is below compacted prefix start=" +
                              std::to_string(index_.begin()->first));
        }
        if (first_index > index_.rbegin()->first)
        {
          return true;
        }
        auto it = index_.lower_bound(first_index);
        if (it == index_.end() || it->first != first_index)
        {
          return SetError(error, RaftStorageErrorKind::kCorruptedIndex,
                          "read range first_index=" + std::to_string(first_index) +
                              " is missing from wal.index");
        }

        std::size_t accumulated_bytes = 0;
        std::uint64_t expected_index = first_index;
        for (; it != index_.end(); ++it)
        {
          if (it->first != expected_index)
          {
            return SetError(error, RaftStorageErrorKind::kNonContiguousLog,
                            "wal.index gap during read: expected=" +
                                std::to_string(expected_index) +
                                ", actual=" + std::to_string(it->first));
          }
          LogEntry entry;
          if (!ReadFrameAt(SegmentPath(it->second.segment_id), it->second.offset,
                           &entry, error))
          {
            return false;
          }
          if (entry.index != it->first)
          {
            return SetError(error, RaftStorageErrorKind::kCorruptedIndex,
                            "index mapping points to wrong entry: expected_index=" +
                                std::to_string(it->first) +
                                ", frame_index=" + std::to_string(entry.index) +
                                ", segment_id=" + std::to_string(it->second.segment_id) +
                                ", offset=" + std::to_string(it->second.offset));
          }
          if (!out->empty() && max_bytes > 0 &&
              accumulated_bytes + entry.payload.size() > max_bytes)
          {
            break;
          }
          accumulated_bytes += entry.payload.size();
          out->push_back(std::move(entry));
          ++expected_index;
          if (max_bytes > 0 && accumulated_bytes >= max_bytes)
          {
            break;
          }
        }
        return true;
      }

      bool TruncateSuffix(std::uint64_t first_invalid_index,
                          RaftStorageError *error) override
      {
        if (error != nullptr)
        {
          error->Reset();
        }
        if (index_.empty())
        {
          return true;
        }
        auto it = index_.lower_bound(first_invalid_index);
        if (it == index_.end())
        {
          return true;
        }
        const IndexRecord first_removed = it->second;
        index_.erase(it, index_.end());
        CloseActiveStreams();

        std::string remove_error;
        // 删除截断点之后的整段文件。
        for (auto sit = segments_.begin(); sit != segments_.end();)
        {
          if (sit->first > first_removed.segment_id)
          {
            if (!RemoveFileIfExists(SegmentPath(sit->first), &remove_error))
            {
              return SetError(error, RaftStorageErrorKind::kIoError, remove_error);
            }
            sit = segments_.erase(sit);
          }
          else
          {
            ++sit;
          }
        }

        const std::filesystem::path cut_path = SegmentPath(first_removed.segment_id);
        if (first_removed.offset <= kSegmentHeaderBytes)
        {
          if (!RemoveFileIfExists(cut_path, &remove_error))
          {
            return SetError(error, RaftStorageErrorKind::kIoError, remove_error);
          }
          segments_.erase(first_removed.segment_id);
        }
        else
        {
          std::error_code ec;
          if (!std::filesystem::exists(cut_path, ec))
          {
            return SetError(error, RaftStorageErrorKind::kMissingSegment,
                            "WAL segment missing during truncate: " + cut_path.string());
          }
          std::filesystem::resize_file(cut_path, first_removed.offset, ec);
          if (ec)
          {
            return SetError(error, RaftStorageErrorKind::kIoError,
                            "truncate WAL segment failed: " + cut_path.string() +
                                ": " + ec.message());
          }
          std::string sync_error;
          if (!SyncFile(cut_path, &sync_error))
          {
            return SetError(error, RaftStorageErrorKind::kIoError, sync_error);
          }
        }

        if (!RebuildSegmentsFromIndex(error))
        {
          return false;
        }
        if (!RewriteIndexFile(error))
        {
          return false;
        }
        std::string sync_error;
        if (!SyncDirectory(log_dir_, &sync_error))
        {
          return SetError(error, RaftStorageErrorKind::kIoError, sync_error);
        }
        return true;
      }

      void SetSnapshotSafeIndex(std::uint64_t snapshot_index) override
      {
        snapshot_safe_index_ = snapshot_index;
      }

      std::uint64_t SnapshotSafeIndex() const override { return snapshot_safe_index_; }

      bool CompactPrefix(std::uint64_t safe_index, RaftStorageError *error) override
      {
        if (error != nullptr)
        {
          error->Reset();
        }
        if (safe_index == 0)
        {
          return SetError(error, RaftStorageErrorKind::kCompactUnsafe,
                          "compact refused: safe_index must be greater than 0");
        }
        if (snapshot_safe_index_ == 0 || safe_index > snapshot_safe_index_)
        {
          return SetError(error, RaftStorageErrorKind::kCompactUnsafe,
                          "compact refused: snapshot safety boundary not satisfied, "
                          "safe_index=" + std::to_string(safe_index) +
                              ", snapshot_safe_index=" +
                              std::to_string(snapshot_safe_index_));
        }
        if (index_.empty())
        {
          return true;
        }
        auto keep_begin = index_.upper_bound(safe_index);
        if (keep_begin == index_.begin())
        {
          return true; // 前缀已全部压缩过
        }

        CloseActiveStreams();
        std::string remove_error;
        std::string sync_error;

        if (keep_begin == index_.end())
        {
          // 全部日志都被快照覆盖：删除所有段文件与索引记录。
          for (const auto &item : segments_)
          {
            if (!RemoveFileIfExists(SegmentPath(item.first), &remove_error))
            {
              return SetError(error, RaftStorageErrorKind::kIoError, remove_error);
            }
          }
          index_.clear();
          segments_.clear();
          if (!RewriteIndexFile(error))
          {
            return false;
          }
          if (!SyncDirectory(log_dir_, &sync_error))
          {
            return SetError(error, RaftStorageErrorKind::kIoError, sync_error);
          }
          return true;
        }

        const std::uint64_t keep_first_index = keep_begin->first;
        const std::uint64_t boundary_segment_id = keep_begin->second.segment_id;
        const std::uint64_t boundary_offset = keep_begin->second.offset;

        // 若保留区从边界段开头开始，则边界段无需重写；否则把该段重写为只含保留帧。
        if (boundary_offset > kSegmentHeaderBytes)
        {
          std::vector<LogEntry> keep_entries;
          std::vector<std::uint64_t> keep_indices;
          for (auto it = keep_begin;
               it != index_.end() && it->second.segment_id == boundary_segment_id;
               ++it)
          {
            LogEntry entry;
            if (!ReadFrameAt(SegmentPath(boundary_segment_id), it->second.offset,
                             &entry, error))
            {
              return false;
            }
            if (entry.index != it->first)
            {
              return SetError(error, RaftStorageErrorKind::kCorruptedIndex,
                              "index mapping points to wrong entry during compaction: "
                              "expected_index=" + std::to_string(it->first) +
                                  ", frame_index=" + std::to_string(entry.index));
            }
            keep_entries.push_back(std::move(entry));
            keep_indices.push_back(it->first);
          }

          const std::filesystem::path segment_path = SegmentPath(boundary_segment_id);
          const std::filesystem::path temp_path =
              log_dir_ / (segment_path.filename().string() + ".tmp");
          std::vector<std::uint64_t> new_offsets;
          std::string write_error;
          if (!WriteSegmentFile(temp_path, boundary_segment_id, keep_entries,
                                &new_offsets, &write_error))
          {
            RemoveFileIfExists(temp_path, nullptr);
            return SetError(error, RaftStorageErrorKind::kIoError, write_error);
          }
          if (!SyncFile(temp_path, &write_error))
          {
            RemoveFileIfExists(temp_path, nullptr);
            return SetError(error, RaftStorageErrorKind::kIoError, write_error);
          }
          if (!AtomicReplaceFile(temp_path, segment_path, &write_error))
          {
            RemoveFileIfExists(temp_path, nullptr);
            return SetError(error, RaftStorageErrorKind::kIoError, write_error);
          }
          for (std::size_t i = 0; i < keep_indices.size(); ++i)
          {
            auto index_it = index_.find(keep_indices[i]);
            if (index_it != index_.end())
            {
              index_it->second.offset = new_offsets[i];
            }
          }
          auto segment_it = segments_.find(boundary_segment_id);
          if (segment_it != segments_.end())
          {
            segment_it->second.first_index = keep_first_index;
            segment_it->second.size_bytes = new_offsets.empty()
                                                ? kSegmentHeaderBytes
                                                : (new_offsets.back() +
                                                   FrameSize(keep_entries.back()));
          }
        }

        // 删除完全被快照覆盖的前缀段文件。
        for (auto sit = segments_.begin(); sit != segments_.end();)
        {
          if (sit->first < boundary_segment_id)
          {
            if (!RemoveFileIfExists(SegmentPath(sit->first), &remove_error))
            {
              return SetError(error, RaftStorageErrorKind::kIoError, remove_error);
            }
            sit = segments_.erase(sit);
          }
          else
          {
            ++sit;
          }
        }
        index_.erase(index_.begin(), index_.lower_bound(keep_first_index));

        if (!RebuildSegmentsFromIndex(error))
        {
          return false;
        }
        if (!RewriteIndexFile(error))
        {
          return false;
        }
        if (!SyncDirectory(log_dir_, &sync_error))
        {
          return SetError(error, RaftStorageErrorKind::kIoError, sync_error);
        }
        return true;
      }

      const std::string &DataDir() const override { return data_dir_; }

    private:
      std::filesystem::path SegmentPath(std::uint64_t segment_id) const
      {
        return log_dir_ / SegmentFileName(segment_id);
      }

      void CloseActiveStreams()
      {
        if (active_out_.is_open())
        {
          active_out_.flush();
          active_out_.close();
        }
        if (index_out_.is_open())
        {
          index_out_.flush();
          index_out_.close();
        }
        active_segment_id_ = 0;
        active_segment_size_ = 0;
      }

      bool OpenNewSegment(std::uint64_t first_index, RaftStorageError *error)
      {
        if (active_out_.is_open())
        {
          active_out_.flush();
          active_out_.close();
        }
        const std::uint64_t segment_id = next_segment_id_ == 0 ? 1 : next_segment_id_;
        const std::filesystem::path segment_path = SegmentPath(segment_id);
        active_out_.open(segment_path, std::ios::binary | std::ios::trunc);
        if (!active_out_.is_open())
        {
          return SetError(error, RaftStorageErrorKind::kIoError,
                          "create WAL segment failed: " + segment_path.string());
        }
        if (!WriteU32(active_out_, kSegmentMagic) ||
            !WriteU32(active_out_, kSegmentVersion) ||
            !WriteU64(active_out_, segment_id))
        {
          active_out_.close();
          return SetError(error, RaftStorageErrorKind::kIoError,
                          "write WAL segment header failed: " + segment_path.string());
        }
        active_out_.flush();
        if (!active_out_)
        {
          active_out_.close();
          return SetError(error, RaftStorageErrorKind::kIoError,
                          "flush WAL segment header failed: " + segment_path.string());
        }
        active_segment_id_ = segment_id;
        active_segment_size_ = kSegmentHeaderBytes;
        SegmentInfo info;
        info.segment_id = segment_id;
        info.first_index = first_index;
        info.last_index = first_index;
        info.size_bytes = kSegmentHeaderBytes;
        segments_[segment_id] = info;
        next_segment_id_ = segment_id + 1;
        max_segment_id_ = std::max(max_segment_id_, segment_id);
        log_dir_entry_dirty_ = true;
        return true;
      }

      bool EnsureActiveSegment(std::uint64_t first_index,
                               bool force_new_segment,
                               RaftStorageError *error)
      {
        if (active_out_.is_open())
        {
          return true;
        }
        std::error_code ec;
        std::filesystem::create_directories(log_dir_, ec);
        if (ec)
        {
          return SetError(error, RaftStorageErrorKind::kIoError,
                          "create log dir failed: " + ec.message());
        }
        if (!force_new_segment && !segments_.empty())
        {
          const auto it = std::prev(segments_.end());
          active_segment_id_ = it->first;
          active_segment_size_ = it->second.size_bytes;
          active_out_.open(SegmentPath(active_segment_id_),
                           std::ios::binary | std::ios::app);
          if (!active_out_.is_open())
          {
            return SetError(error, RaftStorageErrorKind::kIoError,
                            "open WAL segment for append failed: " +
                                SegmentPath(active_segment_id_).string());
          }
          return true;
        }
        return OpenNewSegment(first_index, error);
      }

      bool EnsureIndexOpenForAppend(RaftStorageError *error)
      {
        if (index_out_.is_open())
        {
          return true;
        }
        std::error_code ec;
        std::filesystem::create_directories(log_dir_, ec);
        if (ec)
        {
          return SetError(error, RaftStorageErrorKind::kIoError,
                          "create log dir failed: " + ec.message());
        }
        const std::filesystem::path index_path = log_dir_ / kIndexFileName;
        bool need_header = true;
        if (std::filesystem::exists(index_path, ec))
        {
          const std::uintmax_t size = std::filesystem::file_size(index_path, ec);
          if (!ec && size > 0)
          {
            need_header = false;
          }
        }
        index_out_.open(index_path, std::ios::binary | std::ios::app);
        if (!index_out_.is_open())
        {
          return SetError(error, RaftStorageErrorKind::kIoError,
                          "open wal.index for append failed: " + index_path.string());
        }
        if (need_header)
        {
          if (!WriteU32(index_out_, kWalIndexMagic) ||
              !WriteU32(index_out_, kWalIndexVersion) ||
              !WriteU64(index_out_, 0))
          {
            index_out_.close();
            return SetError(error, RaftStorageErrorKind::kIoError,
                            "write wal.index header failed: " + index_path.string());
          }
          index_out_.flush();
          if (!index_out_)
          {
            index_out_.close();
            return SetError(error, RaftStorageErrorKind::kIoError,
                            "flush wal.index header failed: " + index_path.string());
          }
          log_dir_entry_dirty_ = true;
        }
        return true;
      }

      bool AppendIndexRecord(const IndexRecord &record, RaftStorageError *error)
      {
        if (!EnsureIndexOpenForAppend(error))
        {
          return false;
        }
        if (!WriteIndexRecordToStream(index_out_, record))
        {
          return SetError(error, RaftStorageErrorKind::kIoError,
                          "write wal.index record failed: index=" +
                              std::to_string(record.index));
        }
        return true;
      }

      bool RewriteIndexFile(RaftStorageError *error)
      {
        if (index_out_.is_open())
        {
          index_out_.flush();
          index_out_.close();
        }
        std::error_code ec;
        std::filesystem::create_directories(log_dir_, ec);
        if (ec)
        {
          return SetError(error, RaftStorageErrorKind::kIoError,
                          "create log dir failed: " + ec.message());
        }
        const std::filesystem::path target_path = log_dir_ / kIndexFileName;
        const std::filesystem::path temp_path = log_dir_ / kIndexTempFileName;

        std::ofstream out(temp_path, std::ios::binary | std::ios::trunc);
        if (!out.is_open())
        {
          return SetError(error, RaftStorageErrorKind::kIoError,
                          "open wal.index temp file failed: " + temp_path.string());
        }
        if (!WriteU32(out, kWalIndexMagic) ||
            !WriteU32(out, kWalIndexVersion) ||
            !WriteU64(out, 0))
        {
          out.close();
          RemoveFileIfExists(temp_path, nullptr);
          return SetError(error, RaftStorageErrorKind::kIoError,
                          "write wal.index header failed");
        }
        for (const auto &item : index_)
        {
          if (!WriteIndexRecordToStream(out, item.second))
          {
            out.close();
            RemoveFileIfExists(temp_path, nullptr);
            return SetError(error, RaftStorageErrorKind::kIoError,
                            "write wal.index record failed: index=" +
                                std::to_string(item.first));
          }
        }
        out.flush();
        if (!out)
        {
          out.close();
          RemoveFileIfExists(temp_path, nullptr);
          return SetError(error, RaftStorageErrorKind::kIoError,
                          "flush wal.index temp file failed");
        }
        out.close();

        std::string sync_error;
        if (!SyncFile(temp_path, &sync_error))
        {
          RemoveFileIfExists(temp_path, nullptr);
          return SetError(error, RaftStorageErrorKind::kIoError, sync_error);
        }
        if (!AtomicReplaceFile(temp_path, target_path, &sync_error))
        {
          RemoveFileIfExists(temp_path, nullptr);
          return SetError(error, RaftStorageErrorKind::kIoError, sync_error);
        }
        return true;
      }

      bool RebuildSegmentsFromIndex(RaftStorageError *error)
      {
        segments_.clear();
        for (const auto &item : index_)
        {
          const IndexRecord &record = item.second;
          auto result = segments_.try_emplace(record.segment_id);
          SegmentInfo &info = result.first->second;
          if (result.second)
          {
            info.segment_id = record.segment_id;
            info.first_index = record.index;
          }
          info.last_index = record.index;
        }
        for (auto &item : segments_)
        {
          std::error_code ec;
          const std::filesystem::path path = SegmentPath(item.first);
          const std::uintmax_t size = std::filesystem::file_size(path, ec);
          if (ec)
          {
            return SetError(error, RaftStorageErrorKind::kIoError,
                            "stat WAL segment failed: " + path.string() + ": " + ec.message());
          }
          item.second.size_bytes = static_cast<std::uint64_t>(size);
        }
        if (!segments_.empty())
        {
          max_segment_id_ = std::max(max_segment_id_, segments_.rbegin()->first);
        }
        if (next_segment_id_ <= max_segment_id_)
        {
          next_segment_id_ = max_segment_id_ + 1;
        }
        return true;
      }

      static bool WriteSegmentFile(const std::filesystem::path &path,
                                   std::uint64_t segment_id,
                                   const std::vector<LogEntry> &entries,
                                   std::vector<std::uint64_t> *offsets,
                                   std::string *error)
      {
        std::ofstream out(path, std::ios::binary | std::ios::trunc);
        if (!out.is_open())
        {
          if (error != nullptr)
          {
            *error = "create WAL segment temp file failed: " + path.string();
          }
          return false;
        }
        if (!WriteU32(out, kSegmentMagic) ||
            !WriteU32(out, kSegmentVersion) ||
            !WriteU64(out, segment_id))
        {
          if (error != nullptr)
          {
            *error = "write WAL segment header failed: " + path.string();
          }
          return false;
        }
        std::uint64_t offset = kSegmentHeaderBytes;
        offsets->clear();
        offsets->reserve(entries.size());
        for (const LogEntry &entry : entries)
        {
          offsets->push_back(offset);
          if (!WriteFrame(out, entry, error))
          {
            return false;
          }
          offset += FrameSize(entry);
        }
        out.flush();
        if (!out)
        {
          if (error != nullptr)
          {
            *error = "flush WAL segment temp file failed: " + path.string();
          }
          return false;
        }
        out.close();
        return true;
      }

      std::string data_dir_;
      std::filesystem::path log_dir_;
      std::size_t wal_segment_bytes_{0};

      std::map<std::uint64_t, IndexRecord> index_;
      std::map<std::uint64_t, SegmentInfo> segments_;
      std::uint64_t next_segment_id_{1};
      std::uint64_t max_segment_id_{0};
      std::uint64_t snapshot_safe_index_{0};

      std::ofstream active_out_;
      std::ofstream index_out_;
      std::uint64_t active_segment_id_{0};
      std::uint64_t active_segment_size_{0};
      bool log_dir_entry_dirty_{false};
    };

  } // namespace

  const char *RaftStorageErrorKindName(RaftStorageErrorKind kind)
  {
    switch (kind)
    {
    case RaftStorageErrorKind::kNone:
      return "kNone";
    case RaftStorageErrorKind::kInvalidArgument:
      return "kInvalidArgument";
    case RaftStorageErrorKind::kIoError:
      return "kIoError";
    case RaftStorageErrorKind::kUnsupportedFormat:
      return "kUnsupportedFormat";
    case RaftStorageErrorKind::kCorruptedFrame:
      return "kCorruptedFrame";
    case RaftStorageErrorKind::kCorruptedIndex:
      return "kCorruptedIndex";
    case RaftStorageErrorKind::kMissingSegment:
      return "kMissingSegment";
    case RaftStorageErrorKind::kNonContiguousLog:
      return "kNonContiguousLog";
    case RaftStorageErrorKind::kHardStateInconsistent:
      return "kHardStateInconsistent";
    case RaftStorageErrorKind::kCompactUnsafe:
      return "kCompactUnsafe";
    }
    return "unknown";
  }

  std::string FormatRaftStorageError(const RaftStorageError &error)
  {
    if (error.Ok())
    {
      return "ok";
    }
    return std::string(RaftStorageErrorKindName(error.kind)) + ": " + error.message;
  }

  std::unique_ptr<IRaftStorage> CreateFileRaftStorage(std::string data_dir)
  {
    return CreateFileRaftStorage(std::move(data_dir), RaftLimits{}.wal_segment_bytes);
  }

  std::unique_ptr<IRaftStorage> CreateFileRaftStorage(std::string data_dir,
                                                      std::size_t wal_segment_bytes)
  {
    return std::make_unique<FileRaftStorage>(std::move(data_dir), wal_segment_bytes);
  }

} // namespace raftdemo
