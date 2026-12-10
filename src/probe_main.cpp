#include <windows.h>
#include <psapi.h>

#include <algorithm>
#include <cctype>
#include <cstdint>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

#include "arrow/config.h"
#include "arrow/io/caching.h"
#include "arrow/io/file.h"
#include "parquet/arrow/reader.h"
#include "parquet/file_reader.h"
#include "parquet/metadata.h"
#include "parquet/statistics.h"

namespace fs = std::filesystem;

namespace {

std::string ToLowerAscii(std::string s) {
  for (auto& ch : s) {
    ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
  }
  return s;
}

std::string GetModulePathWideSafe(HMODULE mod) {
  std::vector<wchar_t> buf(MAX_PATH);
  while (true) {
    DWORD len = GetModuleFileNameW(mod, buf.data(), static_cast<DWORD>(buf.size()));
    if (len == 0) {
      return {};
    }
    if (len < buf.size() - 1) {
      return fs::path(std::wstring(buf.data(), len)).generic_string();
    }
    if (buf.size() >= 32768) {
      return {};
    }
    buf.resize(buf.size() * 2);
  }
}

std::string SanitizeModuleOrFilePath(const fs::path& full_path, const fs::path& base_dir) {
  std::error_code ec;
  auto rel = fs::relative(full_path, base_dir, ec);
  if (!ec && !rel.empty() && rel.native().rfind(L"..", 0) != 0) {
    return rel.generic_string();
  }

  wchar_t sys_buf[MAX_PATH];
  UINT sys_len = GetSystemDirectoryW(sys_buf, MAX_PATH);
  if (sys_len > 0 && sys_len < MAX_PATH) {
    fs::path sys_dir(std::wstring(sys_buf, sys_len));
    auto sys_rel = fs::relative(full_path, sys_dir, ec);
    if (!ec && !sys_rel.empty() && sys_rel.native().rfind(L"..", 0) != 0) {
      return "<system32>/" + sys_rel.generic_string();
    }
  }
  return "<external>/" + full_path.filename().generic_string();
}

bool InspectLoadedModulesAndVerifyNoPython(const fs::path& base_dir,
                                           const std::string& phase_label) {
  DWORD cb_needed = 0;
  if (!EnumProcessModules(GetCurrentProcess(), nullptr, 0, &cb_needed) || cb_needed == 0) {
    std::cout << "loaded_dlls_error[" << phase_label << "]=EnumProcessModulesQueryFailed\n";
    return false;
  }
  std::vector<HMODULE> mods(cb_needed / sizeof(HMODULE) + 16);
  DWORD cb_actual = 0;
  while (true) {
    const DWORD cap_bytes = static_cast<DWORD>(mods.size() * sizeof(HMODULE));
    if (!EnumProcessModules(GetCurrentProcess(), mods.data(), cap_bytes, &cb_actual)) {
      std::cout << "loaded_dlls_error[" << phase_label << "]=EnumProcessModulesFailed\n";
      return false;
    }
    if (cb_actual <= cap_bytes) {
      break;
    }
    if (mods.size() >= 65536) {
      std::cout << "loaded_dlls_error[" << phase_label << "]=ModuleListOverflow\n";
      return false;
    }
    mods.resize(std::max(mods.size() * 2, static_cast<size_t>(cb_actual / sizeof(HMODULE)) + 32));
  }
  const size_t count = static_cast<size_t>(cb_actual / sizeof(HMODULE));
  bool python_loaded = false;

  for (size_t i = 0; i < count; ++i) {
    std::string raw_path = GetModulePathWideSafe(mods[i]);
    if (raw_path.empty()) {
      std::cout << "loaded_dlls_error[" << phase_label << "]=GetModuleFileNameFailed_idx_"
                << i << "\n";
      return false;
    }
    fs::path p(raw_path);
    std::string fname_lower = ToLowerAscii(p.filename().generic_string());
    if (fname_lower.find("python") != std::string::npos) {
      python_loaded = true;
      std::cout << "unexpected_python_module[" << phase_label
                << "]=" << SanitizeModuleOrFilePath(p, base_dir) << "\n";
    }
    if (phase_label == "post_footer" &&
        (fname_lower.find("arrow") != std::string::npos ||
         fname_lower.find("parquet") != std::string::npos ||
         fname_lower.find("msvcp140") != std::string::npos ||
         fname_lower.find("vcruntime140") != std::string::npos)) {
      std::cout << "loaded_module=" << SanitizeModuleOrFilePath(p, base_dir) << "\n";
    }
  }
  std::cout << "python_dll_loaded_" << phase_label << "=" << (python_loaded ? "true" : "false")
            << " inspected_modules_" << phase_label << "=" << count << "\n";
  if (phase_label == "post_footer") {
    std::cout << "python_dll_loaded=" << (python_loaded ? "true" : "false") << "\n";
  }
  return !python_loaded;
}

void PrintCacheOptions(const std::string& label, const arrow::io::CacheOptions& opts) {
  std::cout << "cache_options[" << label << "]: "
            << "hole_size_limit=" << opts.hole_size_limit << " ("
            << std::fixed << std::setprecision(3)
            << (static_cast<double>(opts.hole_size_limit) / (1024.0 * 1024.0)) << " MiB), "
            << "range_size_limit=" << opts.range_size_limit << " ("
            << (static_cast<double>(opts.range_size_limit) / (1024.0 * 1024.0)) << " MiB), "
            << "lazy=" << (opts.lazy ? "true" : "false") << ", "
            << "prefetch_limit=" << opts.prefetch_limit << "\n";
}

std::string CompressionName(parquet::Compression::type c) {
  switch (c) {
    case parquet::Compression::UNCOMPRESSED:
      return "UNCOMPRESSED";
    case parquet::Compression::SNAPPY:
      return "SNAPPY";
    case parquet::Compression::GZIP:
      return "GZIP";
    case parquet::Compression::BROTLI:
      return "BROTLI";
    case parquet::Compression::ZSTD:
      return "ZSTD";
    case parquet::Compression::LZ4:
    case parquet::Compression::LZ4_HADOOP:
      return "LZ4";
    default:
      return "OTHER";
  }
}

}  // namespace

int main(int argc, char** argv) {
  std::string parquet_path = "data/yellow_tripdata_2024-01.parquet";
  int64_t ttfb_ms = 35;
  int64_t bw_mib_s = 128;
  bool dump_columns = false;

  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    if (arg == "--file" && i + 1 < argc) {
      parquet_path = argv[++i];
    } else if (arg == "--ttfb-ms" && i + 1 < argc) {
      ttfb_ms = std::stoll(argv[++i]);
    } else if (arg == "--bw-mib-s" && i + 1 < argc) {
      bw_mib_s = std::stoll(argv[++i]);
    } else if (arg == "--dump-columns") {
      dump_columns = true;
    } else {
      std::cerr << "Unknown or incomplete argument: " << arg << "\n";
      return 2;
    }
  }

  const fs::path cwd = fs::current_path();
  const auto& build_info = arrow::GetBuildInfo();

  std::cout << "=== Standalone Arrow/Parquet C++20 Probe ===\n";
  std::cout << "host_msvc_full_ver=" << _MSC_FULL_VER << " msvc_lang=" << _MSVC_LANG << "\n";
  std::cout << "arrow_runtime_version=" << build_info.version_string
            << " so_version=" << build_info.full_so_version
            << " arrow_build_compiler=" << build_info.compiler_id << " "
            << build_info.compiler_version
            << " build_type=" << build_info.build_type << "\n";

  if (!InspectLoadedModulesAndVerifyNoPython(cwd, "startup")) {
    std::cerr << "Unexpected Python runtime DLL or module inspection failure at startup!\n";
    return 1;
  }

  PrintCacheOptions("Defaults", arrow::io::CacheOptions::Defaults());
  PrintCacheOptions("LazyDefaults", arrow::io::CacheOptions::LazyDefaults());
  auto net_opts = arrow::io::CacheOptions::MakeFromNetworkMetrics(ttfb_ms, bw_mib_s);
  std::ostringstream net_label;
  net_label << "MakeFromNetworkMetrics(ttfb_ms=" << ttfb_ms << ",bw_mib_s=" << bw_mib_s << ")";
  PrintCacheOptions(net_label.str(), net_opts);

  auto file_res = arrow::io::ReadableFile::Open(parquet_path);
  if (!file_res.ok()) {
    std::cerr << "Failed to open file '" << parquet_path << "': "
              << file_res.status().ToString() << "\n";
    return 1;
  }
  auto infile = *file_res;
  auto size_res = infile->GetSize();
  if (!size_res.ok()) {
    std::cerr << "Failed to get file size: " << size_res.status().ToString() << "\n";
    return 1;
  }

  try {
    auto pq_reader = parquet::ParquetFileReader::Open(infile);
    auto meta = pq_reader->metadata();
    std::cout << "parquet_file=" << SanitizeModuleOrFilePath(fs::absolute(parquet_path), cwd)
              << " file_size_bytes=" << *size_res
              << " footer_size_bytes=" << meta->size()
              << " num_columns=" << meta->num_columns()
              << " num_row_groups=" << meta->num_row_groups()
              << " num_rows=" << meta->num_rows()
              << " created_by=" << meta->created_by() << "\n";

    for (int rg = 0; rg < meta->num_row_groups(); ++rg) {
      auto rg_meta = meta->RowGroup(rg);
      std::cout << "  row_group[" << rg << "]: rows=" << rg_meta->num_rows()
                << " total_compressed_bytes=" << rg_meta->total_compressed_size()
                << " total_uncompressed_bytes=" << rg_meta->total_byte_size() << "\n";
    }

    if (dump_columns && meta->num_row_groups() > 0) {
      const auto* schema = meta->schema();
      for (int col = 0; col < meta->num_columns(); ++col) {
        const auto* col_descr = schema->Column(col);
        auto cc0 = meta->RowGroup(0)->ColumnChunk(col);
        std::cout << "  col[" << col << "] name=" << col_descr->path()->ToDotString()
                  << " physical_type=" << parquet::TypeToString(col_descr->physical_type())
                  << " codec=" << CompressionName(cc0->compression())
                  << " stats_set=" << (cc0->is_stats_set() ? "true" : "false")
                  << " logical_type="
                  << (col_descr->logical_type() ? col_descr->logical_type()->ToString() : "NONE");
        for (int rg = 0; rg < meta->num_row_groups(); ++rg) {
          auto cc = meta->RowGroup(rg)->ColumnChunk(col);
          int64_t start_off = cc->has_dictionary_page() ? cc->dictionary_page_offset()
                                                        : cc->data_page_offset();
          std::cout << " | rg" << rg << ":[off=" << start_off
                    << ",comp=" << cc->total_compressed_size() << "]";
        }
        std::cout << "\n";
      }
    }
  } catch (const std::exception& ex) {
    std::cerr << "Parquet exception: " << ex.what() << "\n";
    return 1;
  }

  if (!InspectLoadedModulesAndVerifyNoPython(cwd, "post_footer")) {
    std::cerr << "Unexpected Python runtime DLL or module inspection failure after footer read!\n";
    return 1;
  }

  std::cout << "probe_status=OK\n";
  return 0;
}
