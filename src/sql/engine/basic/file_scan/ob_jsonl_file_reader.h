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

#include <fstream>
#include <string>
#include <vector>

#include "sql/engine/basic/file_scan/ob_file_scan_utils.h"

namespace oceanbase
{
namespace sql
{
namespace file_scan
{

// Streaming newline-delimited JSON reader.  Only flat objects are accepted;
// nested objects/arrays are rejected with the offending line number.
class JsonlFileReader
{
public:
  JsonlFileReader();
  ~JsonlFileReader();

  int open(const std::string &path, std::string &errmsg);
  int infer_schema(FileSchema &schema, std::string &errmsg);
  int rescan(std::string &errmsg);
  int next_row(std::vector<FileScalar> &row, std::string &errmsg);

  const FileSchema &schema() const { return schema_; }
  void close();

private:
  int parse_line(const std::string &line, int64_t line_no,
                 std::vector<std::string> &keys, std::vector<FileScalar> &values,
                 std::string &errmsg);

  std::ifstream ifs_;
  std::string path_;
  FileSchema schema_;
};

}  // namespace file_scan
}  // namespace sql
}  // namespace oceanbase
