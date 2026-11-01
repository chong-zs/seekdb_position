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

#include <cstdio>
#include <string>
#include <vector>

#include "sql/engine/basic/file_scan/ob_file_scan_utils.h"

namespace oceanbase
{
namespace sql
{
namespace file_scan
{

struct CsvField
{
  std::string value_;
  bool quoted_;

  CsvField() : quoted_(false) {}
};

// Streaming CSV reader.  Records are produced one at a time and never
// materialize the whole file, so a full-file scan stays O(buffer) in memory.
class CsvFileReader
{
public:
  CsvFileReader();
  ~CsvFileReader();

  void set_delimiter(char delimiter) { delimiter_ = delimiter; }
  void set_null_token(const std::string &token) { null_token_ = token; }

  int open(const std::string &path, std::string &errmsg);
  // Full-file deterministic schema inference (sample_size = -1 semantics).
  int infer_schema(FileSchema &schema, std::string &errmsg);
  // Rewind to the first data row.  Must be called after infer_schema().
  int rescan(std::string &errmsg);
  // 1 -> row, 0 -> EOF, -1 -> error.
  int next_row(std::vector<CsvField> &fields, std::string &errmsg);

  const FileSchema &schema() const { return schema_; }
  void close();

private:
  int refill();
  int read_char(int &ch);
  void unread_char(int ch);
  int read_record(std::vector<CsvField> &fields, int64_t &line_no, bool &eof, std::string &errmsg);
  void build_schema_from_header(const std::vector<CsvField> &header, FileSchema &schema);
  int apply_value_type(FileColumnType inferred, FileColumnType &current);

  std::FILE *fp_;
  std::string buffer_;
  size_t pos_;
  bool eof_;
  bool has_pushback_;
  int pushback_;
  int64_t data_offset_;
  bool header_consumed_;
  char delimiter_;
  std::string null_token_;
  FileSchema schema_;
  int64_t current_line_;
};

}  // namespace file_scan
}  // namespace sql
}  // namespace oceanbase
