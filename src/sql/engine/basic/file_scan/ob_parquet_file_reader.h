/*
 * Copyright (c) 2025 OceanBase.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once

#include <string>
#include <vector>

#include "sql/engine/basic/file_scan/ob_file_scan_utils.h"

namespace oceanbase
{
namespace sql
{
namespace file_scan
{

// Streaming Parquet reader.  Only the footer and one row group's column chunks
// are held in memory at a time; column pruning is supported so untouched
// columns are never decoded.
class ParquetFileReader
{
public:
  ParquetFileReader();
  ~ParquetFileReader();

  int open(const std::string &path, std::string &errmsg);
  int infer_schema(FileSchema &schema, std::string &errmsg);
  // Restrict decoding to the named columns (in schema order).  Must be called
  // before rescan().
  int set_projection(const std::vector<std::string> &names, std::string &errmsg);
  int rescan(std::string &errmsg);
  // 1 -> row, 0 -> EOF, -1 -> error.
  int next_row(std::vector<FileScalar> &row, std::string &errmsg);

  const FileSchema &schema() const { return schema_; }
  void close();

private:
  struct Impl;
  Impl *impl_;
  FileSchema schema_;
};

}  // namespace file_scan
}  // namespace sql
}  // namespace oceanbase
