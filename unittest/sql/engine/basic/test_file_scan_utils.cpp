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

#define USING_LOG_PREFIX SQL

#include <gtest/gtest.h>
#include <cstdio>
#include <fstream>
#include <string>
#include <vector>

#include "sql/engine/basic/file_scan/ob_csv_file_reader.h"
#include "sql/engine/basic/file_scan/ob_jsonl_file_reader.h"
#include "sql/engine/basic/file_scan/ob_parquet_file_reader.h"

namespace oceanbase
{
namespace sql
{
namespace file_scan
{

static std::string write_temp(const std::string &name, const std::string &content)
{
  std::string path = "/tmp/ob_file_scan_test_" + name;
  std::ofstream ofs(path.c_str(), std::ios::binary | std::ios::trunc);
  ofs.write(content.data(), static_cast<std::streamsize>(content.size()));
  ofs.close();
  return path;
}

TEST(FileScanUtils, TypeInference)
{
  EXPECT_EQ(FILE_TYPE_NULL, infer_text_type(""));
  EXPECT_EQ(FILE_TYPE_BIGINT, infer_text_type("123"));
  EXPECT_EQ(FILE_TYPE_BIGINT, infer_text_type("-42"));
  EXPECT_EQ(FILE_TYPE_DOUBLE, infer_text_type("1.5"));
  EXPECT_EQ(FILE_TYPE_DOUBLE, infer_text_type("1e3"));
  EXPECT_EQ(FILE_TYPE_BOOLEAN, infer_text_type("true"));
  EXPECT_EQ(FILE_TYPE_BOOLEAN, infer_text_type("FALSE"));
  EXPECT_EQ(FILE_TYPE_DATE, infer_text_type("2026-08-01"));
  EXPECT_EQ(FILE_TYPE_DATETIME, infer_text_type("2026-08-01 10:11:12"));
  EXPECT_EQ(FILE_TYPE_DATETIME, infer_text_type("2026-08-03T12:13:14"));
  EXPECT_EQ(FILE_TYPE_VARCHAR, infer_text_type("hello"));
  // invalid calendar dates must stay VARCHAR
  EXPECT_EQ(FILE_TYPE_VARCHAR, infer_text_type("2026-13-01"));
  EXPECT_EQ(FILE_TYPE_VARCHAR, infer_text_type("2026-02-30"));
  // numeric boundary: integer overflow widens to DOUBLE
  EXPECT_EQ(FILE_TYPE_DOUBLE, infer_text_type("99999999999999999999"));
}

TEST(FileScanUtils, TypeWidening)
{
  EXPECT_EQ(FILE_TYPE_BIGINT, merge_file_column_type(FILE_TYPE_NULL, FILE_TYPE_BIGINT));
  EXPECT_EQ(FILE_TYPE_DOUBLE, merge_file_column_type(FILE_TYPE_BIGINT, FILE_TYPE_DOUBLE));
  EXPECT_EQ(FILE_TYPE_VARCHAR, merge_file_column_type(FILE_TYPE_BIGINT, FILE_TYPE_VARCHAR));
  EXPECT_EQ(FILE_TYPE_DATETIME, merge_file_column_type(FILE_TYPE_DATE, FILE_TYPE_DATETIME));
  EXPECT_EQ(FILE_TYPE_BIGINT, merge_file_column_type(FILE_TYPE_BOOLEAN, FILE_TYPE_BIGINT));
}

TEST(FileScanUtils, CsvInferenceAndRead)
{
  std::string csv = "id,name,score,active,day,note\n"
                    "1,Alice,98.5,true,2026-08-01,\"hello,\nworld\"\n"
                    "2,Bob,87,false,,\"say \"\"hi\"\"\"\n";
  std::string path = write_temp("basic.csv", csv);
  CsvFileReader reader;
  std::string err;
  ASSERT_EQ(0, reader.open(path, err));
  FileSchema schema;
  ASSERT_EQ(0, reader.infer_schema(schema, err)) << err;
  ASSERT_EQ(6, static_cast<int>(schema.columns_.size()));
  EXPECT_EQ("id", schema.columns_[0].name_);
  EXPECT_EQ(FILE_TYPE_BIGINT, schema.columns_[0].type_);
  EXPECT_EQ(FILE_TYPE_DOUBLE, schema.columns_[2].type_);
  EXPECT_EQ(FILE_TYPE_BOOLEAN, schema.columns_[3].type_);
  EXPECT_EQ(FILE_TYPE_DATE, schema.columns_[4].type_);
  EXPECT_TRUE(schema.columns_[4].nullable_);

  ASSERT_EQ(0, reader.rescan(err)) << err;
  std::vector<CsvField> row;
  ASSERT_EQ(1, reader.next_row(row, err));
  ASSERT_EQ(6, static_cast<int>(row.size()));
  EXPECT_EQ("Alice", row[1].value_);
  EXPECT_EQ("hello,\nworld", row[5].value_);
  ASSERT_EQ(1, reader.next_row(row, err));
  EXPECT_EQ("", row[4].value_);
  EXPECT_FALSE(row[4].quoted_);
  EXPECT_EQ("say \"hi\"", row[5].value_);
  EXPECT_EQ(0, reader.next_row(row, err));
  reader.close();
  ::remove(path.c_str());
}

TEST(FileScanUtils, CsvNullTokenAndCrlf)
{
  std::string csv = "a,b\r\n1,NULL\r\n2,x\r\n";
  std::string path = write_temp("null.csv", csv);
  CsvFileReader reader;
  reader.set_null_token("NULL");
  std::string err;
  ASSERT_EQ(0, reader.open(path, err));
  FileSchema schema;
  ASSERT_EQ(0, reader.infer_schema(schema, err)) << err;
  EXPECT_TRUE(schema.columns_[1].nullable_);
  reader.close();
  ::remove(path.c_str());
}

TEST(FileScanUtils, CsvBadRowDiagnostics)
{
  std::string csv = "a,b\n1,2\n3\n";
  std::string path = write_temp("bad.csv", csv);
  CsvFileReader reader;
  std::string err;
  ASSERT_EQ(0, reader.open(path, err));
  FileSchema schema;
  EXPECT_NE(0, reader.infer_schema(schema, err));
  EXPECT_NE(std::string::npos, err.find("line"));
  reader.close();
  ::remove(path.c_str());
}

TEST(FileScanUtils, JsonlUnionSchema)
{
  std::string jsonl = "{\"id\":1,\"name\":\"Alice\",\"score\":98.5,\"active\":true}\n"
                      "{\"id\":2,\"name\":\"Bob\",\"active\":false,\"day\":\"2026-08-02\"}\n"
                      "{\"id\":3,\"name\":\"Chen\",\"score\":90,\"active\":true,\"note\":\"ok\"}\n";
  std::string path = write_temp("basic.jsonl", jsonl);
  JsonlFileReader reader;
  std::string err;
  ASSERT_EQ(0, reader.open(path, err));
  FileSchema schema;
  ASSERT_EQ(0, reader.infer_schema(schema, err)) << err;
  ASSERT_EQ(6, static_cast<int>(schema.columns_.size()));
  EXPECT_EQ("id", schema.columns_[0].name_);
  EXPECT_EQ("day", schema.columns_[4].name_);
  EXPECT_EQ(FILE_TYPE_DATE, schema.columns_[4].type_);
  EXPECT_TRUE(schema.columns_[4].nullable_);
  EXPECT_TRUE(schema.columns_[5].nullable_);

  ASSERT_EQ(0, reader.rescan(err));
  std::vector<FileScalar> row;
  ASSERT_EQ(1, reader.next_row(row, err));
  EXPECT_EQ(1, static_cast<int>(row[0].int_value_));
  ASSERT_EQ(1, reader.next_row(row, err));
  EXPECT_TRUE(row[2].is_null_);   // score missing on line 2
  ASSERT_EQ(1, reader.next_row(row, err));
  EXPECT_EQ(1, static_cast<int>(row[4].is_null_)) << "day missing on line 3";
  EXPECT_EQ("ok", row[5].str_value_);
  EXPECT_EQ(0, reader.next_row(row, err));
  reader.close();
  ::remove(path.c_str());
}

TEST(FileScanUtils, JsonlRejectsNested)
{
  std::string jsonl = "{\"id\":1,\"nested\":{\"a\":1}}\n";
  std::string path = write_temp("nested.jsonl", jsonl);
  JsonlFileReader reader;
  std::string err;
  ASSERT_EQ(0, reader.open(path, err));
  FileSchema schema;
  EXPECT_NE(0, reader.infer_schema(schema, err));
  EXPECT_NE(std::string::npos, err.find("line 1"));
  reader.close();
  ::remove(path.c_str());
}

TEST(FileScanUtils, JsonlRejectsArray)
{
  std::string jsonl = "{\"id\":1,\"arr\":[1,2]}\n";
  std::string path = write_temp("array.jsonl", jsonl);
  JsonlFileReader reader;
  std::string err;
  ASSERT_EQ(0, reader.open(path, err));
  FileSchema schema;
  EXPECT_NE(0, reader.infer_schema(schema, err));
  reader.close();
  ::remove(path.c_str());
}

TEST(FileScanUtils, FileChangeDetection)
{
  std::string path = write_temp("changing.csv", "a\n1\n");
  FileFingerprint fp1;
  ASSERT_EQ(0, stat_file_fingerprint(path, fp1));
  std::string path2 = write_temp("changing.csv", "a\n1\n2\n");
  FileFingerprint fp2;
  ASSERT_EQ(0, stat_file_fingerprint(path2, fp2));
  EXPECT_NE(fp1, fp2);
  ::remove(path.c_str());
}

TEST(FileScanUtils, PathEscapeCheck)
{
  std::string canonical;
  ASSERT_EQ(0, canonicalize_path("/tmp", canonical));
  EXPECT_TRUE(path_within_root(canonical + "/x/y", "/tmp"));
  EXPECT_FALSE(path_within_root("/etc/passwd", "/tmp"));
  EXPECT_TRUE(path_within_root("/etc/passwd", "/"));
}

TEST(FileScanUtils, ParquetReadAndPrune)
{
  const char *pq_path = getenv("FILE_SQL_SIMPLE_PARQUET");
  if (NULL == pq_path) {
    GTEST_SKIP() << "FILE_SQL_SIMPLE_PARQUET not set";
  }
  ParquetFileReader reader;
  std::string err;
  ASSERT_EQ(0, reader.open(pq_path, err)) << err;
  FileSchema schema;
  ASSERT_EQ(0, reader.infer_schema(schema, err)) << err;
  ASSERT_EQ(1, static_cast<int>(schema.columns_.size()));
  EXPECT_EQ("c1", schema.columns_[0].name_);
  std::vector<std::string> proj;
  proj.push_back("c1");
  ASSERT_EQ(0, reader.set_projection(proj, err));
  ASSERT_EQ(0, reader.rescan(err));
  std::vector<FileScalar> row;
  int64_t count = 0;
  int64_t sum = 0;
  int rc = 0;
  while ((rc = reader.next_row(row, err)) == 1) {
    ++count;
    sum += row[0].int_value_;
  }
  ASSERT_EQ(0, rc) << err;
  EXPECT_EQ(7, count);
  EXPECT_EQ(21, sum);
  reader.close();
}

}  // namespace file_scan
}  // namespace sql
}  // namespace oceanbase
