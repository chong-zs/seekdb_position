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

#include <cstdint>
#include <string>
#include <vector>

namespace oceanbase
{
namespace sql
{
namespace file_scan
{

// Logical column types produced by deterministic schema inference.
enum FileColumnType
{
  FILE_TYPE_NULL = 0,
  FILE_TYPE_BIGINT,
  FILE_TYPE_DOUBLE,
  FILE_TYPE_BOOLEAN,
  FILE_TYPE_VARCHAR,
  FILE_TYPE_DATE,
  FILE_TYPE_DATETIME,
};

const char *file_column_type_name(FileColumnType type);

struct FileColumn
{
  std::string name_;
  FileColumnType type_;
  bool nullable_;
};

// A single decoded scalar value aligned with a FileSchema column.
struct FileScalar
{
  FileColumnType type_;
  bool is_null_;
  int64_t int_value_;
  double double_value_;
  bool bool_value_;
  std::string str_value_;

  FileScalar()
      : type_(FILE_TYPE_NULL), is_null_(true), int_value_(0), double_value_(0), bool_value_(false)
  {}
};

struct FileSchema
{
  std::vector<FileColumn> columns_;

  int64_t column_index(const std::string &name) const;
};

// Deterministic widening lattice used by both CSV and JSONL inference.
FileColumnType merge_file_column_type(FileColumnType a, FileColumnType b);

// Infer the logical type of a single scalar text token. Empty/NULL -> FILE_TYPE_NULL.
FileColumnType infer_text_type(const std::string &text);

bool is_valid_date(const std::string &text);
bool is_valid_datetime(const std::string &text);
bool parse_bigint(const std::string &text, int64_t &value);
bool parse_double(const std::string &text, double &value);
bool parse_boolean(const std::string &text, bool &value);

// Fingerprint of a local file used to detect concurrent modification between
// the schema-inference pass and the scan pass.
struct FileFingerprint
{
  bool valid_;
  int64_t size_;
  int64_t mtime_ns_;
  uint64_t inode_;

  FileFingerprint() : valid_(false), size_(0), mtime_ns_(0), inode_(0) {}
  bool operator==(const FileFingerprint &other) const;
  bool operator!=(const FileFingerprint &other) const { return !(*this == other); }
};

int stat_file_fingerprint(const std::string &path, FileFingerprint &fp);

// Resolve "." / ".." and symbolic links, producing a canonical absolute path.
int canonicalize_path(const std::string &path, std::string &canonical);

// True when canonical_path is equal to, or a descendant of, root.
bool path_within_root(const std::string &canonical_path, const std::string &root);

}  // namespace file_scan
}  // namespace sql
}  // namespace oceanbase
