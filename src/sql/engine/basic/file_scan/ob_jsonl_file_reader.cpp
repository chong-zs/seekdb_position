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

#include "sql/engine/basic/file_scan/ob_jsonl_file_reader.h"

#include <cctype>
#include <cstring>

namespace oceanbase
{
namespace sql
{
namespace file_scan
{

JsonlFileReader::JsonlFileReader() {}

JsonlFileReader::~JsonlFileReader()
{
  close();
}

void JsonlFileReader::close()
{
  if (ifs_.is_open()) {
    ifs_.close();
  }
  schema_.columns_.clear();
}

int JsonlFileReader::open(const std::string &path, std::string &errmsg)
{
  int ret = 0;
  close();
  path_ = path;
  ifs_.open(path.c_str(), std::ios::in | std::ios::binary);
  if (!ifs_.is_open()) {
    errmsg = "cannot open file '" + path + "': " + std::strerror(errno);
    ret = -1;
  }
  return ret;
}

static void skip_ws(const char *&p, const char *end)
{
  while (p < end && ((' ' == *p) || ('\t' == *p) || ('\r' == *p) || ('\n' == *p))) {
    ++p;
  }
}

static bool parse_json_string(const char *&p, const char *end, std::string &out, std::string &errmsg)
{
  bool ok = false;
  out.clear();
  if (p >= end || '"' != *p) {
    errmsg = "expected string";
  } else {
    ++p;
    ok = true;
    while (p < end && ok) {
      char c = *p;
      if ('"' == c) {
        ++p;
        break;
      } else if ('\\' == c) {
        ++p;
        if (p >= end) {
          ok = false;
          errmsg = "unterminated escape";
          break;
        }
        char e = *p++;
        switch (e) {
          case '"': out.push_back('"'); break;
          case '\\': out.push_back('\\'); break;
          case '/': out.push_back('/'); break;
          case 'b': out.push_back('\b'); break;
          case 'f': out.push_back('\f'); break;
          case 'n': out.push_back('\n'); break;
          case 'r': out.push_back('\r'); break;
          case 't': out.push_back('\t'); break;
          case 'u': {
            if (end - p < 4) {
              ok = false;
              errmsg = "invalid unicode escape";
            } else {
              unsigned int code = 0;
              for (int i = 0; i < 4; ++i) {
                char h = *p++;
                code <<= 4;
                if (h >= '0' && h <= '9') code |= (h - '0');
                else if (h >= 'a' && h <= 'f') code |= (h - 'a' + 10);
                else if (h >= 'A' && h <= 'F') code |= (h - 'A' + 10);
                else { ok = false; errmsg = "invalid hex digit"; break; }
              }
              if (ok) {
                // encode as UTF-8
                if (code < 0x80) {
                  out.push_back(static_cast<char>(code));
                } else if (code < 0x800) {
                  out.push_back(static_cast<char>(0xC0 | (code >> 6)));
                  out.push_back(static_cast<char>(0x80 | (code & 0x3F)));
                } else {
                  out.push_back(static_cast<char>(0xE0 | (code >> 12)));
                  out.push_back(static_cast<char>(0x80 | ((code >> 6) & 0x3F)));
                  out.push_back(static_cast<char>(0x80 | (code & 0x3F)));
                }
              }
            }
            break;
          }
          default:
            ok = false;
            errmsg = "invalid escape";
            break;
        }
      } else {
        out.push_back(c);
        ++p;
      }
    }
  }
  return ok;
}

int JsonlFileReader::parse_line(const std::string &line, int64_t line_no,
                                std::vector<std::string> &keys, std::vector<FileScalar> &values,
                                std::string &errmsg)
{
  int ret = 0;
  keys.clear();
  values.clear();
  const char *p = line.data();
  const char *end = line.data() + line.size();
  skip_ws(p, end);
  if (p >= end) {
    ret = 0;
  } else if ('{' != *p) {
    errmsg = "line " + std::to_string(line_no) + ": expected a flat JSON object";
    ret = -1;
  } else {
    ++p;
    skip_ws(p, end);
    if (p < end && '}' == *p) {
      ++p;
    } else {
      while (p < end && 0 == ret) {
        std::string key;
        if (!parse_json_string(p, end, key, errmsg)) {
          errmsg = "line " + std::to_string(line_no) + ": " + errmsg;
          ret = -1;
          break;
        }
        skip_ws(p, end);
        if (p >= end || ':' != *p) {
          errmsg = "line " + std::to_string(line_no) + ": expected ':'";
          ret = -1;
          break;
        }
        ++p;
        skip_ws(p, end);
        if (p >= end) {
          errmsg = "line " + std::to_string(line_no) + ": expected value";
          ret = -1;
          break;
        }
        FileScalar scalar;
        char c = *p;
        if ('{' == c || '[' == c) {
          errmsg = "line " + std::to_string(line_no)
                   + ": nested objects/arrays are not supported";
          ret = -1;
          break;
        } else if ('"' == c) {
          std::string s;
          if (!parse_json_string(p, end, s, errmsg)) {
            errmsg = "line " + std::to_string(line_no) + ": " + errmsg;
            ret = -1;
            break;
          }
          scalar.is_null_ = false;
          scalar.str_value_ = s;
          scalar.type_ = infer_text_type(s);
          if (FILE_TYPE_NULL == scalar.type_) {
            scalar.type_ = FILE_TYPE_VARCHAR;
          }
        } else if ('t' == c && end - p >= 4 && 0 == strncmp(p, "true", 4)) {
          p += 4;
          scalar.is_null_ = false;
          scalar.type_ = FILE_TYPE_BOOLEAN;
          scalar.bool_value_ = true;
        } else if ('f' == c && end - p >= 5 && 0 == strncmp(p, "false", 5)) {
          p += 5;
          scalar.is_null_ = false;
          scalar.type_ = FILE_TYPE_BOOLEAN;
          scalar.bool_value_ = false;
        } else if ('n' == c && end - p >= 4 && 0 == strncmp(p, "null", 4)) {
          p += 4;
          scalar.is_null_ = true;
          scalar.type_ = FILE_TYPE_NULL;
        } else {
          const char *start = p;
          bool is_double = false;
          while (p < end && (('0' <= *p && *p <= '9') || '+' == *p || '-' == *p || '.' == *p
                             || 'e' == *p || 'E' == *p)) {
            if ('.' == *p || 'e' == *p || 'E' == *p) {
              is_double = true;
            }
            ++p;
          }
          std::string token(start, p - start);
          if (token.empty()) {
            errmsg = "line " + std::to_string(line_no) + ": invalid value";
            ret = -1;
            break;
          }
          scalar.is_null_ = false;
          if (is_double) {
            double d = 0;
            parse_double(token, d);
            scalar.type_ = FILE_TYPE_DOUBLE;
            scalar.double_value_ = d;
          } else {
            int64_t iv = 0;
            if (parse_bigint(token, iv)) {
              scalar.type_ = FILE_TYPE_BIGINT;
              scalar.int_value_ = iv;
            } else {
              double d = 0;
              parse_double(token, d);
              scalar.type_ = FILE_TYPE_DOUBLE;
              scalar.double_value_ = d;
            }
          }
        }
        keys.push_back(key);
        values.push_back(scalar);
        skip_ws(p, end);
        if (p < end && ',' == *p) {
          ++p;
          skip_ws(p, end);
        } else if (p < end && '}' == *p) {
          ++p;
          break;
        } else {
          errmsg = "line " + std::to_string(line_no) + ": expected ',' or '}'";
          ret = -1;
          break;
        }
      }
    }
  }
  return ret;
}

int JsonlFileReader::infer_schema(FileSchema &schema, std::string &errmsg)
{
  int ret = 0;
  if (!ifs_.is_open()) {
    errmsg = "file not open";
    ret = -1;
  } else {
    schema.columns_.clear();
    std::string line;
    int64_t line_no = 0;
    while (0 == ret && std::getline(ifs_, line)) {
      ++line_no;
      std::vector<std::string> keys;
      std::vector<FileScalar> values;
      if (0 != parse_line(line, line_no, keys, values, errmsg)) {
        ret = -1;
        break;
      }
      for (size_t i = 0; i < keys.size(); ++i) {
        int64_t idx = schema.column_index(keys[i]);
        FileColumnType vtype = values[i].is_null_ ? FILE_TYPE_NULL : values[i].type_;
        if (idx < 0) {
          FileColumn column;
          column.name_ = keys[i];
          column.type_ = vtype;
          column.nullable_ = values[i].is_null_;
          schema.columns_.push_back(column);
        } else {
          schema.columns_[idx].type_ = merge_file_column_type(schema.columns_[idx].type_, vtype);
          if (values[i].is_null_) {
            schema.columns_[idx].nullable_ = true;
          }
        }
      }
    }
    if (0 == ret) {
      if (schema.columns_.empty()) {
        errmsg = "no JSON object found";
        ret = -1;
      } else {
        for (size_t i = 0; i < schema.columns_.size(); ++i) {
          if (FILE_TYPE_NULL == schema.columns_[i].type_) {
            schema.columns_[i].type_ = FILE_TYPE_VARCHAR;
          }
          if (FILE_TYPE_VARCHAR == schema.columns_[i].type_
              && schema.columns_[i].nullable_) {
            // keep as inferred; nullability already recorded
          }
        }
        schema_ = schema;
      }
    }
  }
  return ret;
}

int JsonlFileReader::rescan(std::string &errmsg)
{
  int ret = 0;
  if (!ifs_.is_open()) {
    errmsg = "file not open";
    ret = -1;
  } else {
    ifs_.clear();
    ifs_.seekg(0, std::ios::beg);
    if (!ifs_.good() && !ifs_.eof()) {
      errmsg = "failed to rewind jsonl file";
      ret = -1;
    }
  }
  return ret;
}

int JsonlFileReader::next_row(std::vector<FileScalar> &row, std::string &errmsg)
{
  int ret = 0;
  std::string line;
  while (std::getline(ifs_, line)) {
    std::vector<std::string> keys;
    std::vector<FileScalar> values;
    if (0 != parse_line(line, 0, keys, values, errmsg)) {
      ret = -1;
      break;
    }
    if (keys.empty()) {
      continue;
    }
    row.assign(schema_.columns_.size(), FileScalar());
    for (size_t i = 0; i < keys.size(); ++i) {
      int64_t idx = schema_.column_index(keys[i]);
      if (idx >= 0) {
        row[idx] = values[i];
      }
    }
    ret = 1;
    break;
  }
  return ret;
}

}  // namespace file_scan
}  // namespace sql
}  // namespace oceanbase
