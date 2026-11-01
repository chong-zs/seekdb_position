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

#include "sql/engine/basic/file_scan/ob_file_scan_utils.h"

#include <cerrno>
#include <climits>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <strings.h>
#include <sys/stat.h>

namespace oceanbase
{
namespace sql
{
namespace file_scan
{

const char *file_column_type_name(FileColumnType type)
{
  const char *name = "VARCHAR";
  switch (type) {
    case FILE_TYPE_NULL:
      name = "NULL";
      break;
    case FILE_TYPE_BIGINT:
      name = "BIGINT";
      break;
    case FILE_TYPE_DOUBLE:
      name = "DOUBLE";
      break;
    case FILE_TYPE_BOOLEAN:
      name = "BOOLEAN";
      break;
    case FILE_TYPE_VARCHAR:
      name = "VARCHAR";
      break;
    case FILE_TYPE_DATE:
      name = "DATE";
      break;
    case FILE_TYPE_DATETIME:
      name = "DATETIME";
      break;
    default:
      name = "VARCHAR";
      break;
  }
  return name;
}

int64_t FileSchema::column_index(const std::string &name) const
{
  int64_t index = -1;
  for (int64_t i = 0; i < static_cast<int64_t>(columns_.size()); ++i) {
    if (columns_[i].name_ == name) {
      index = i;
      break;
    }
  }
  return index;
}

FileColumnType merge_file_column_type(FileColumnType a, FileColumnType b)
{
  FileColumnType result = FILE_TYPE_VARCHAR;
  if (a == b) {
    result = a;
  } else if (FILE_TYPE_NULL == a) {
    result = b;
  } else if (FILE_TYPE_NULL == b) {
    result = a;
  } else if (FILE_TYPE_VARCHAR == a || FILE_TYPE_VARCHAR == b) {
    result = FILE_TYPE_VARCHAR;
  } else if (FILE_TYPE_DOUBLE == a || FILE_TYPE_DOUBLE == b) {
    // DOUBLE mixes with numeric-like BOOLEAN/BIGINT, but not with temporal types.
    if (FILE_TYPE_BOOLEAN == a || FILE_TYPE_BIGINT == a
        || FILE_TYPE_BOOLEAN == b || FILE_TYPE_BIGINT == b) {
      result = FILE_TYPE_DOUBLE;
    } else {
      result = FILE_TYPE_VARCHAR;
    }
  } else if (FILE_TYPE_BOOLEAN == a && FILE_TYPE_BIGINT == b) {
    result = FILE_TYPE_BIGINT;
  } else if (FILE_TYPE_BIGINT == a && FILE_TYPE_BOOLEAN == b) {
    result = FILE_TYPE_BIGINT;
  } else if (FILE_TYPE_DATE == a && FILE_TYPE_DATETIME == b) {
    result = FILE_TYPE_DATETIME;
  } else if (FILE_TYPE_DATETIME == a && FILE_TYPE_DATE == b) {
    result = FILE_TYPE_DATETIME;
  } else {
    result = FILE_TYPE_VARCHAR;
  }
  return result;
}

static bool is_all_digits(const char *p, int64_t len)
{
  bool ok = (len > 0);
  for (int64_t i = 0; ok && i < len; ++i) {
    if (p[i] < '0' || p[i] > '9') {
      ok = false;
    }
  }
  return ok;
}

static int parse_fixed_digits(const char *p, int64_t len, int64_t &out)
{
  int ret = 0;
  out = 0;
  if (!is_all_digits(p, len)) {
    ret = -1;
  } else {
    for (int64_t i = 0; i < len; ++i) {
      out = out * 10 + (p[i] - '0');
    }
  }
  return ret;
}

static bool is_leap_year(int64_t year)
{
  return (0 == year % 4 && 0 != year % 100) || (0 == year % 400);
}

bool is_valid_date(const std::string &text)
{
  bool valid = false;
  if (text.size() == 10 && text[4] == '-' && text[7] == '-') {
    int64_t year = 0;
    int64_t month = 0;
    int64_t day = 0;
    if (0 == parse_fixed_digits(text.data(), 4, year)
        && 0 == parse_fixed_digits(text.data() + 5, 2, month)
        && 0 == parse_fixed_digits(text.data() + 8, 2, day)) {
      static const int64_t days_in_month[] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
      if (month >= 1 && month <= 12 && day >= 1) {
        int64_t max_day = days_in_month[month - 1];
        if (2 == month && is_leap_year(year)) {
          max_day = 29;
        }
        valid = (day <= max_day);
      }
    }
  }
  return valid;
}

bool is_valid_datetime(const std::string &text)
{
  bool valid = false;
  if (text.size() >= 19 && (' ' == text[10] || 'T' == text[10] || 't' == text[10])) {
    if (is_valid_date(text.substr(0, 10)) && ':' == text[13] && ':' == text[16]) {
      int64_t hour = 0;
      int64_t minute = 0;
      int64_t second = 0;
      if (0 == parse_fixed_digits(text.data() + 11, 2, hour)
          && 0 == parse_fixed_digits(text.data() + 14, 2, minute)
          && 0 == parse_fixed_digits(text.data() + 17, 2, second)
          && hour <= 23 && minute <= 59 && second <= 60) {
        valid = true;
        if (text.size() > 19) {
          // optional fractional seconds: '.' followed by 1..9 digits
          if ('.' != text[19]) {
            valid = false;
          } else {
            int64_t frac_len = static_cast<int64_t>(text.size()) - 20;
            valid = (frac_len >= 1 && frac_len <= 9 && is_all_digits(text.data() + 20, frac_len));
          }
        }
      }
    }
  }
  return valid;
}

bool parse_bigint(const std::string &text, int64_t &value)
{
  bool ok = false;
  size_t i = 0;
  if (!text.empty() && ('+' == text[0] || '-' == text[0])) {
    i = 1;
  }
  if (i < text.size() && is_all_digits(text.data() + i, static_cast<int64_t>(text.size() - i))) {
    errno = 0;
    char *end = NULL;
    long long parsed = strtoll(text.c_str(), &end, 10);
    // Overflow (ERANGE) is reported as non-BIGINT so the caller can widen to DOUBLE.
    if (0 == errno && end != NULL && *end == '\0') {
      value = static_cast<int64_t>(parsed);
      ok = true;
    }
  }
  return ok;
}

bool parse_double(const std::string &text, double &value)
{
  bool ok = false;
  if (!text.empty()) {
    bool has_special = false;
    for (size_t i = 0; i < text.size(); ++i) {
      char c = text[i];
      if (!(('0' <= c && c <= '9') || '+' == c || '-' == c || '.' == c
            || 'e' == c || 'E' == c)) {
        has_special = true;
        break;
      }
    }
    if (!has_special) {
      errno = 0;
      char *end = NULL;
      double parsed = strtod(text.c_str(), &end);
      if (end != NULL && *end == '\0') {
        value = parsed;
        ok = true;
      }
    }
  }
  return ok;
}

bool parse_boolean(const std::string &text, bool &value)
{
  bool ok = true;
  if (0 == strcasecmp(text.c_str(), "true")) {
    value = true;
  } else if (0 == strcasecmp(text.c_str(), "false")) {
    value = false;
  } else {
    ok = false;
  }
  return ok;
}

FileColumnType infer_text_type(const std::string &text)
{
  FileColumnType type = FILE_TYPE_VARCHAR;
  if (text.empty()) {
    type = FILE_TYPE_NULL;
  } else if (is_valid_date(text)) {
    type = FILE_TYPE_DATE;
  } else if (is_valid_datetime(text)) {
    type = FILE_TYPE_DATETIME;
  } else {
    bool b = false;
    int64_t i = 0;
    double d = 0;
    if (parse_boolean(text, b)) {
      type = FILE_TYPE_BOOLEAN;
    } else if (parse_bigint(text, i)) {
      type = FILE_TYPE_BIGINT;
    } else if (parse_double(text, d)) {
      type = FILE_TYPE_DOUBLE;
    } else {
      type = FILE_TYPE_VARCHAR;
    }
  }
  return type;
}

bool FileFingerprint::operator==(const FileFingerprint &other) const
{
  return valid_ == other.valid_ && size_ == other.size_ && mtime_ns_ == other.mtime_ns_
         && inode_ == other.inode_;
}

int stat_file_fingerprint(const std::string &path, FileFingerprint &fp)
{
  int ret = 0;
  struct stat st;
  if (0 != ::stat(path.c_str(), &st)) {
    ret = -1;
  } else {
    fp.valid_ = true;
    fp.size_ = static_cast<int64_t>(st.st_size);
    fp.inode_ = static_cast<uint64_t>(st.st_ino);
#if defined(__APPLE__)
    fp.mtime_ns_ = static_cast<int64_t>(st.st_mtimespec.tv_sec) * 1000000000LL
                   + static_cast<int64_t>(st.st_mtimespec.tv_nsec);
#else
    fp.mtime_ns_ = static_cast<int64_t>(st.st_mtim.tv_sec) * 1000000000LL
                   + static_cast<int64_t>(st.st_mtim.tv_nsec);
#endif
  }
  return ret;
}

int canonicalize_path(const std::string &path, std::string &canonical)
{
  int ret = 0;
  char buf[PATH_MAX];
  if (NULL == ::realpath(path.c_str(), buf)) {
    ret = -1;
  } else {
    canonical.assign(buf);
  }
  return ret;
}

bool path_within_root(const std::string &canonical_path, const std::string &root)
{
  bool within = false;
  if (root.empty() || "/" == root) {
    within = !canonical_path.empty() && '/' == canonical_path[0];
  } else {
    std::string normalized_root = root;
    while (normalized_root.size() > 1 && '/' == normalized_root[normalized_root.size() - 1]) {
      normalized_root.erase(normalized_root.size() - 1);
    }
    if (canonical_path == normalized_root) {
      within = true;
    } else if (canonical_path.size() > normalized_root.size()
               && 0 == canonical_path.compare(0, normalized_root.size(), normalized_root)
               && '/' == canonical_path[normalized_root.size()]) {
      within = true;
    }
  }
  return within;
}

}  // namespace file_scan
}  // namespace sql
}  // namespace oceanbase
