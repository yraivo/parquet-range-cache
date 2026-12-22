#include "parquet_range_cache/gcs_versioned_handle.hpp"

#if PRC_HAS_GCS
#include <utility>

#include "arrow_file_origin.hpp"

namespace prc {

arrow::Result<std::shared_ptr<OriginVersionHandle>> OpenGcsVersionedHandle(
    arrow::fs::GcsFileSystem& filesystem, const std::string& bucket_and_object,
    std::string cache_namespace) {
  return OpenGcsBackedOrigin(filesystem, bucket_and_object, std::move(cache_namespace));
}

arrow::Result<std::shared_ptr<OriginVersionHandle>> OpenGcsVersionedHandle(
    arrow::fs::SubTreeFileSystem& subtree_filesystem, const std::string& relative_path,
    std::string cache_namespace) {
  if (!IsGcsBackedFileSystem(subtree_filesystem)) {
    return arrow::Status::Invalid("SubTreeFileSystem is not backed by GcsFileSystem");
  }
  return OpenGcsBackedOrigin(subtree_filesystem, relative_path, std::move(cache_namespace));
}

}  // namespace prc
#endif
