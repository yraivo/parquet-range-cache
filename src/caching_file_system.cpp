#include "parquet_range_cache/caching_file_system.hpp"

#include <stdexcept>
#include <utility>

#include "arrow_file_origin.hpp"

namespace prc {

namespace {
std::string NextId() {
  static std::atomic<uint64_t> next_id{0};
  return std::to_string(next_id.fetch_add(1, std::memory_order_relaxed));
}

arrow::Status CheckFileInfo(const arrow::fs::FileInfo& info) {
  if (info.type() == arrow::fs::FileType::NotFound || info.IsDirectory()) {
    return arrow::Status::IOError("FileInfo does not describe a file");
  }
  return arrow::Status::OK();
}
}  // namespace

CachingFileSystem::CachingFileSystem(std::shared_ptr<arrow::fs::FileSystem> base,
                                     std::shared_ptr<VersionedBlockCache> cache,
                                     CacheOpenOptions defaults, OriginOpener opener)
    : FileSystem(base ? base->io_context() : arrow::io::default_io_context()),
      base_(std::move(base)), cache_(std::move(cache)), defaults_(defaults),
      opener_(std::move(opener)), cache_namespace_("caching-fs-" + NextId()) {
  if (!base_) {
    throw std::invalid_argument("CachingFileSystem requires a base filesystem");
  }
  default_async_is_sync_ = false;
}

arrow::Result<std::shared_ptr<OriginVersionHandle>> CachingFileSystem::OpenOrigin(
    const std::string& path) {
  if (opener_) {
    return opener_(path);
  }
  if (IsGcsBackedFileSystem(*base_)) {
    return OpenGcsBackedOrigin(*base_, path, cache_namespace_);
  }
  ARROW_ASSIGN_OR_RAISE(auto handle, base_->OpenInputFile(path));
  if (!handle) {
    return arrow::Status::Invalid("Filesystem returned a null RandomAccessFile");
  }
  ARROW_ASSIGN_OR_RAISE(auto size, handle->GetSize());
  if (size < 0) {
    return arrow::Status::Invalid("Opened file has a negative size");
  }
  return std::make_shared<ArrowFileOrigin>(cache_namespace_, path, NextId(),
                                          size, std::move(handle), false);
}

arrow::Result<std::string> CachingFileSystem::NormalizePath(std::string path) {
  return base_->NormalizePath(std::move(path));
}

arrow::Result<std::string> CachingFileSystem::PathFromUri(const std::string& uri) const {
  return base_->PathFromUri(uri);
}

arrow::Result<std::string> CachingFileSystem::MakeUri(std::string path) const {
  return base_->MakeUri(std::move(path));
}

arrow::Result<arrow::fs::FileInfo> CachingFileSystem::GetFileInfo(const std::string& path) {
  return base_->GetFileInfo(path);
}

arrow::Result<arrow::fs::FileInfoVector> CachingFileSystem::GetFileInfo(
    const std::vector<std::string>& paths) {
  return base_->GetFileInfo(paths);
}

arrow::Result<arrow::fs::FileInfoVector> CachingFileSystem::GetFileInfo(
    const arrow::fs::FileSelector& selector) {
  return base_->GetFileInfo(selector);
}

arrow::Future<arrow::fs::FileInfoVector> CachingFileSystem::GetFileInfoAsync(
    const std::vector<std::string>& paths) {
  return base_->GetFileInfoAsync(paths);
}

arrow::fs::FileInfoGenerator CachingFileSystem::GetFileInfoGenerator(
    const arrow::fs::FileSelector& selector) {
  return base_->GetFileInfoGenerator(selector);
}

arrow::Status CachingFileSystem::CreateDir(const std::string& path, bool recursive) {
  return base_->CreateDir(path, recursive);
}

arrow::Status CachingFileSystem::DeleteDir(const std::string& path) {
  return base_->DeleteDir(path);
}

arrow::Status CachingFileSystem::DeleteDirContents(const std::string& path, bool missing_dir_ok) {
  return base_->DeleteDirContents(path, missing_dir_ok);
}

arrow::Status CachingFileSystem::DeleteRootDirContents() {
  return base_->DeleteRootDirContents();
}

arrow::Status CachingFileSystem::DeleteFile(const std::string& path) {
  return base_->DeleteFile(path);
}

arrow::Status CachingFileSystem::Move(const std::string& src, const std::string& dest) {
  return base_->Move(src, dest);
}

arrow::Status CachingFileSystem::CopyFile(const std::string& src, const std::string& dest) {
  return base_->CopyFile(src, dest);
}

arrow::Result<std::shared_ptr<arrow::io::RandomAccessFile>> CachingFileSystem::OpenInputFile(
    const std::string& path) {
  return OpenInputFile(path, defaults_);
}

arrow::Result<std::shared_ptr<arrow::io::RandomAccessFile>> CachingFileSystem::OpenInputFile(
    const arrow::fs::FileInfo& info) {
  ARROW_RETURN_NOT_OK(CheckFileInfo(info));
  return OpenInputFile(info.path());
}

arrow::Result<std::shared_ptr<arrow::io::RandomAccessFile>> CachingFileSystem::OpenInputFile(
    const std::string& path, CacheOpenOptions options) {
  ARROW_ASSIGN_OR_RAISE(auto origin, OpenOrigin(path));
  return OpenVersionedRandomAccessFile(std::move(origin), cache_, options, io_context_);
}

arrow::Result<std::shared_ptr<arrow::io::InputStream>> CachingFileSystem::OpenInputStream(
    const std::string& path) {
  return OpenInputStream(path, defaults_);
}

arrow::Result<std::shared_ptr<arrow::io::InputStream>> CachingFileSystem::OpenInputStream(
    const arrow::fs::FileInfo& info) {
  ARROW_RETURN_NOT_OK(CheckFileInfo(info));
  return OpenInputStream(info.path());
}

arrow::Result<std::shared_ptr<arrow::io::InputStream>> CachingFileSystem::OpenInputStream(
    const std::string& path, CacheOpenOptions options) {
  ARROW_ASSIGN_OR_RAISE(auto file, OpenInputFile(path, options));
  return file;
}

arrow::Result<std::shared_ptr<arrow::io::OutputStream>> CachingFileSystem::OpenOutputStream(
    const std::string& path,
    const std::shared_ptr<const arrow::KeyValueMetadata>& metadata) {
  return base_->OpenOutputStream(path, metadata);
}

arrow::Result<std::shared_ptr<arrow::io::OutputStream>> CachingFileSystem::OpenAppendStream(
    const std::string& path,
    const std::shared_ptr<const arrow::KeyValueMetadata>& metadata) {
  return base_->OpenAppendStream(path, metadata);
}

}  // namespace prc
