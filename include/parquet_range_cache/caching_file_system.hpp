#pragma once

#include "arrow/filesystem/filesystem.h"
#include "arrow/util/future.h"
#include "parquet_range_cache/block_cache.hpp"

namespace prc {

class CachingFileSystem final : public arrow::fs::FileSystem {
 public:
  using OriginOpener = std::function<arrow::Result<std::shared_ptr<OriginVersionHandle>>(
      const std::string& path)>;

  // GCS binds the generation automatically. Other backends get a fresh cache version
  // per open and must keep opened bytes immutable. Supply an opener to share a stable
  // version across opens or to resolve paths to immutable snapshots.
  CachingFileSystem(std::shared_ptr<arrow::fs::FileSystem> base,
                    std::shared_ptr<VersionedBlockCache> cache,
                    CacheOpenOptions defaults = {}, OriginOpener opener = {});

  std::string type_name() const override { return "caching"; }
  bool Equals(const FileSystem& other) const override { return this == &other; }

  using FileSystem::CreateDir;
  using FileSystem::DeleteDirContents;
  using FileSystem::OpenOutputStream;
  using FileSystem::OpenAppendStream;

  arrow::Result<std::string> NormalizePath(std::string path) override;
  arrow::Result<std::string> PathFromUri(const std::string& uri) const override;
  arrow::Result<std::string> MakeUri(std::string path) const override;
  arrow::Result<arrow::fs::FileInfo> GetFileInfo(const std::string& path) override;
  arrow::Result<arrow::fs::FileInfoVector> GetFileInfo(
      const std::vector<std::string>& paths) override;
  arrow::Result<arrow::fs::FileInfoVector> GetFileInfo(
      const arrow::fs::FileSelector& selector) override;
  arrow::Future<arrow::fs::FileInfoVector> GetFileInfoAsync(
      const std::vector<std::string>& paths) override;
  arrow::fs::FileInfoGenerator GetFileInfoGenerator(
      const arrow::fs::FileSelector& selector) override;

  arrow::Status CreateDir(const std::string& path, bool recursive) override;
  arrow::Status DeleteDir(const std::string& path) override;
  arrow::Status DeleteDirContents(const std::string& path, bool missing_dir_ok) override;
  arrow::Status DeleteRootDirContents() override;
  arrow::Status DeleteFile(const std::string& path) override;
  arrow::Status Move(const std::string& src, const std::string& dest) override;
  arrow::Status CopyFile(const std::string& src, const std::string& dest) override;

  arrow::Result<std::shared_ptr<arrow::io::RandomAccessFile>> OpenInputFile(
      const std::string& path) override;
  arrow::Result<std::shared_ptr<arrow::io::RandomAccessFile>> OpenInputFile(
      const arrow::fs::FileInfo& info) override;
  arrow::Result<std::shared_ptr<arrow::io::RandomAccessFile>> OpenInputFile(
      const std::string& path, CacheOpenOptions options);
  arrow::Result<std::shared_ptr<arrow::io::InputStream>> OpenInputStream(
      const std::string& path) override;
  arrow::Result<std::shared_ptr<arrow::io::InputStream>> OpenInputStream(
      const arrow::fs::FileInfo& info) override;
  arrow::Result<std::shared_ptr<arrow::io::InputStream>> OpenInputStream(
      const std::string& path, CacheOpenOptions options);
  arrow::Result<std::shared_ptr<arrow::io::OutputStream>> OpenOutputStream(
      const std::string& path,
      const std::shared_ptr<const arrow::KeyValueMetadata>& metadata) override;
  arrow::Result<std::shared_ptr<arrow::io::OutputStream>> OpenAppendStream(
      const std::string& path,
      const std::shared_ptr<const arrow::KeyValueMetadata>& metadata) override;

 private:
  arrow::Result<std::shared_ptr<OriginVersionHandle>> OpenOrigin(const std::string& path);

  std::shared_ptr<arrow::fs::FileSystem> base_;
  std::shared_ptr<VersionedBlockCache> cache_;
  CacheOpenOptions defaults_;
  OriginOpener opener_;
  std::string cache_namespace_;
};

}  // namespace prc
