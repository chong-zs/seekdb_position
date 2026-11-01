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

#include "sql/engine/basic/file_scan/ob_csv_file_reader.h"

#include <cstring>

namespace oceanbase
{
namespace sql
{
namespace file_scan
{

static const size_t CSV_BUFFER_SIZE = 1 << 20;

CsvFileReader::CsvFileReader()
    : fp_(NULL),
      pos_(0),
      eof_(false),
      has_pushback_(false),
      pushback_(0),
      data_offset_(0),
      header_consumed_(false),
      delimiter_(','),
      current_line_(1)
{
  buffer_.reserve(CSV_BUFFER_SIZE);
}

CsvFileReader::~CsvFileReader()
{
  close();
}

void CsvFileReader::close()
{
  if (NULL != fp_) {
    ::fclose(fp_);
    fp_ = NULL;
  }
  buffer_.clear();
  pos_ = 0;
  eof_ = false;
  has_pushback_ = false;
  pushback_ = 0;
}

int CsvFileReader::open(const std::string &path, std::string &errmsg)
{
  int ret = 0;
  close();
  if (NULL == (fp_ = ::fopen(path.c_str(), "rb"))) {
    errmsg = "cannot open file '" + path + "': " + std::strerror(errno);
    ret = -1;
  } else {
    schema_.columns_.clear();
    header_consumed_ = false;
    data_offset_ = 0;
    current_line_ = 1;
  }
  return ret;
}

int CsvFileReader::refill()
{
  int ret = 0;
  char chunk[CSV_BUFFER_SIZE];
  size_t n = ::fread(chunk, 1, sizeof(chunk), fp_);
  if (n > 0) {
    if (pos_ > 0) {
      buffer_.erase(0, pos_);
      pos_ = 0;
    }
    buffer_.append(chunk, n);
  } else if (0 == n) {
    eof_ = true;
  }
  return ret;
}

int CsvFileReader::read_char(int &ch)
{
  int ret = 0;
  if (has_pushback_) {
    ch = pushback_;
    has_pushback_ = false;
    ret = 1;
  } else {
    if (pos_ >= buffer_.size()) {
      refill();
    }
    if (pos_ >= buffer_.size()) {
      ret = 0;
    } else {
      ch = static_cast<unsigned char>(buffer_[pos_++]);
      ret = 1;
    }
  }
  return ret;
}

void CsvFileReader::unread_char(int ch)
{
  has_pushback_ = true;
  pushback_ = ch;
}

int CsvFileReader::read_record(std::vector<CsvField> &fields, int64_t &line_no,
                               bool &eof, std::string &errmsg)
{
  int ret = 1;
  fields.clear();
  eof = false;
  std::string value;
  bool quoted = false;
  bool in_quotes = false;
  bool any = false;
  bool finished = false;
  CsvField field;
  while (!finished) {
    int ch = 0;
    int got = read_char(ch);
    if (0 == got) {
      if (any || !fields.empty() || !value.empty() || quoted) {
        field.value_ = value;
        field.quoted_ = quoted;
        fields.push_back(field);
        line_no = current_line_;
        ret = 1;
      } else {
        eof = true;
        ret = 0;
      }
      break;
    }
    any = true;
    if (in_quotes) {
      if ('"' == ch) {
        int nxt = 0;
        int got = read_char(nxt);
        if (1 == got && '"' == nxt) {
          value.push_back('"');
        } else {
          if (1 == got) {
            unread_char(nxt);
          }
          in_quotes = false;
        }
      } else {
        if ('\n' == ch) {
          ++current_line_;
        }
        value.push_back(static_cast<char>(ch));
      }
    } else {
      if (delimiter_ == ch) {
        field.value_ = value;
        field.quoted_ = quoted;
        fields.push_back(field);
        value.clear();
        quoted = false;
      } else if ('\n' == ch) {
        ++current_line_;
        field.value_ = value;
        field.quoted_ = quoted;
        fields.push_back(field);
        line_no = current_line_ - 1;
        finished = true;
      } else if ('\r' == ch) {
        int nxt = 0;
        int got = read_char(nxt);
        if (1 == got && '\n' != nxt) {
          unread_char(nxt);
        } else if (1 == got) {
          ++current_line_;
        }
        field.value_ = value;
        field.quoted_ = quoted;
        fields.push_back(field);
        line_no = current_line_ - 1;
        finished = true;
      } else if ('"' == ch && value.empty()) {
        in_quotes = true;
        quoted = true;
      } else {
        value.push_back(static_cast<char>(ch));
      }
    }
  }
  if (0 == ret) {
    // nothing
  }
  return ret;
}

void CsvFileReader::build_schema_from_header(const std::vector<CsvField> &header, FileSchema &schema)
{
  schema.columns_.clear();
  std::vector<std::string> used;
  for (size_t i = 0; i < header.size(); ++i) {
    std::string base = header[i].value_;
    int64_t suffix = 1;
    std::string name = base;
    bool exists = true;
    while (exists) {
      exists = false;
      for (size_t j = 0; j < used.size(); ++j) {
        if (used[j] == name) {
          exists = true;
          break;
        }
      }
      if (exists) {
        ++suffix;
        name = base + "__" + std::to_string(suffix);
      }
    }
    used.push_back(name);
    FileColumn column;
    column.name_ = name;
    column.type_ = FILE_TYPE_NULL;
    column.nullable_ = false;
    schema.columns_.push_back(column);
  }
}

int CsvFileReader::apply_value_type(FileColumnType inferred, FileColumnType &current)
{
  current = merge_file_column_type(current, inferred);
  return 0;
}

int CsvFileReader::infer_schema(FileSchema &schema, std::string &errmsg)
{
  int ret = 0;
  if (NULL == fp_) {
    errmsg = "file not open";
    ret = -1;
  } else {
    bool eof = false;
    std::vector<CsvField> header;
    int64_t line_no = 0;
    int rc = read_record(header, line_no, eof, errmsg);
    if (rc < 0) {
      ret = -1;
    } else if (0 == rc || header.empty()) {
      errmsg = "empty csv file has no header";
      ret = -1;
    } else {
      build_schema_from_header(header, schema);
      // Remember where the first data row starts, before reading the rest.
      {
        long cur = ::ftell(fp_);
        int64_t consumed_in_buffer = static_cast<int64_t>(buffer_.size() - pos_);
        data_offset_ = static_cast<int64_t>(cur) - consumed_in_buffer - (has_pushback_ ? 1 : 0);
        if (data_offset_ < 0) {
          data_offset_ = 0;
        }
      }
      std::vector<FileColumnType> types(schema.columns_.size(), FILE_TYPE_NULL);
      std::vector<bool> nullable(schema.columns_.size(), false);
      bool seen_data = false;
      while (true) {
        std::vector<CsvField> row;
        int64_t rec_line = 0;
        int r = read_record(row, rec_line, eof, errmsg);
        if (r < 0) {
          ret = -1;
          break;
        } else if (0 == r) {
          break;
        }
        seen_data = true;
        if (row.size() != schema.columns_.size()) {
          errmsg = "bad csv record at line " + std::to_string(rec_line) + ": expected "
                   + std::to_string(schema.columns_.size()) + " fields but found "
                   + std::to_string(row.size());
          ret = -1;
          break;
        }
        for (size_t i = 0; i < row.size(); ++i) {
          FileColumnType inferred = FILE_TYPE_NULL;
          if (!row[i].quoted_ && (row[i].value_.empty() || row[i].value_ == null_token_)) {
            inferred = FILE_TYPE_NULL;
            nullable[i] = true;
          } else {
            inferred = infer_text_type(row[i].value_);
            if (FILE_TYPE_NULL == inferred) {
              inferred = FILE_TYPE_VARCHAR;
            }
          }
          apply_value_type(inferred, types[i]);
        }
      }
      if (0 == ret) {
        for (size_t i = 0; i < schema.columns_.size(); ++i) {
          schema.columns_[i].type_ = (FILE_TYPE_NULL == types[i]) ? FILE_TYPE_VARCHAR : types[i];
          schema.columns_[i].nullable_ = nullable[i] || (0 == seen_data);
        }
        schema_ = schema;
        header_consumed_ = true;
      }
    }
  }
  return ret;
}

int CsvFileReader::rescan(std::string &errmsg)
{
  int ret = 0;
  if (NULL == fp_) {
    errmsg = "file not open";
    ret = -1;
  } else if (!header_consumed_) {
    errmsg = "schema not inferred before rescan";
    ret = -1;
  } else {
    buffer_.clear();
    pos_ = 0;
    eof_ = false;
    has_pushback_ = false;
    if (0 != ::fseek(fp_, static_cast<long>(data_offset_), SEEK_SET)) {
      errmsg = "failed to seek csv data offset";
      ret = -1;
    } else {
      current_line_ = 2;
    }
  }
  return ret;
}

int CsvFileReader::next_row(std::vector<CsvField> &fields, std::string &errmsg)
{
  int ret = 1;
  bool eof = false;
  int64_t line_no = 0;
  int r = read_record(fields, line_no, eof, errmsg);
  if (r < 0) {
    ret = -1;
  } else if (0 == r) {
    ret = 0;
  } else if (fields.size() != schema_.columns_.size()) {
    errmsg = "bad csv record at line " + std::to_string(line_no) + ": expected "
             + std::to_string(schema_.columns_.size()) + " fields but found "
             + std::to_string(fields.size());
    ret = -1;
  }
  return ret;
}

}  // namespace file_scan
}  // namespace sql
}  // namespace oceanbase
