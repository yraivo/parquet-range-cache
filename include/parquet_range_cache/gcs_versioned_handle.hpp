#pragma once

#include "arrow/util/config.h"
#include "parquet_range_cache/block_cache.hpp"

#if defined(ARROW_GCS) && __has_include(<arrow/filesystem/gcsfs.h>)
#define PRC_HAS_GCS 1

#include "arrow/filesystem/filesystem.h"
#include "arrow/filesystem/gcsfs.h"

namespace prc {

// cache_namespace identifies the storage endpoint and tenant in a shared cache.
arrow::Result<std::shared_ptr<OriginVersionHandle>> OpenGcsVersionedHandle(
    arrow::fs::GcsFileSystem& filesystem, const std::string& bucket_and_object,
    std::string cache_namespace);

arrow::Result<std::shared_ptr<OriginVersionHandle>> OpenGcsVersionedHandle(
    arrow::fs::SubTreeFileSystem& subtree_filesystem, const std::string& relative_path,
    std::string cache_namespace);

}  // namespace prc
#else
#define PRC_HAS_GCS 0
#endif
