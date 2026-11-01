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

#include "sql/engine/basic/file_scan/ob_parquet_file_reader.h"

#include <cerrno>
#include <cstdint>
#include <cstring>
#include <new>
#include <string>
#include <sys/types.h>
#include <vector>

namespace oceanbase
{
namespace sql
{
namespace file_scan
{

// ---------------------------------------------------------------------------
// Snappy raw-format decompression.
// ---------------------------------------------------------------------------
static bool snappy_uncompress(const uint8_t *in, size_t in_len, std::string &out,
                              std::string &errmsg)
{
  bool ok = true;
  size_t pos = 0;
  uint64_t expected = 0;
  int shift = 0;
  bool have_len = false;
  while (pos < in_len) {
    uint8_t c = in[pos++];
    expected |= static_cast<uint64_t>(c & 0x7f) << shift;
    shift += 7;
    if (0 == (c & 0x80)) {
      have_len = true;
      break;
    }
  }
  out.clear();
  if (!have_len) {
    errmsg = "snappy: missing length preamble";
    ok = false;
  } else {
    out.reserve(static_cast<size_t>(expected));
    while (pos < in_len && ok) {
      uint8_t tag = in[pos++];
      int kind = tag & 0x03;
      if (0 == kind) {
        size_t len = (tag >> 2) + 1;
        if (len > 60) {
          int extra = static_cast<int>(len) - 60;
          size_t l = 0;
          for (int i = 0; i < extra; ++i) {
            l |= static_cast<size_t>(in[pos++]) << (8 * i);
          }
          len = l + 1;
        }
        if (pos + len > in_len) {
          errmsg = "snappy: literal overrun";
          ok = false;
          break;
        }
        out.append(reinterpret_cast<const char *>(in + pos), len);
        pos += len;
      } else {
        size_t len = 0;
        size_t offset = 0;
        if (1 == kind) {
          len = ((tag >> 2) & 0x07) + 4;
          offset = (static_cast<size_t>(tag >> 5) << 8) | in[pos++];
        } else if (2 == kind) {
          len = (tag >> 2) + 1;
          offset = static_cast<size_t>(in[pos]) | (static_cast<size_t>(in[pos + 1]) << 8);
          pos += 2;
        } else {
          len = (tag >> 2) + 1;
          offset = static_cast<size_t>(in[pos]) | (static_cast<size_t>(in[pos + 1]) << 8)
                   | (static_cast<size_t>(in[pos + 2]) << 16)
                   | (static_cast<size_t>(in[pos + 3]) << 24);
          pos += 4;
        }
        if (0 == offset || offset > out.size()) {
          errmsg = "snappy: invalid copy offset";
          ok = false;
          break;
        }
        size_t start = out.size() - offset;
        for (size_t i = 0; i < len; ++i) {
          out.push_back(out[start + i]);
        }
      }
    }
    if (ok && out.size() != expected) {
      errmsg = "snappy: size mismatch";
      ok = false;
    }
  }
  return ok;
}

// ---------------------------------------------------------------------------
// Minimal Thrift compact-protocol reader.
// ---------------------------------------------------------------------------
enum ThriftType
{
  TT_STOP = 0,
  TT_TRUE = 1,
  TT_FALSE = 2,
  TT_BYTE = 3,
  TT_I16 = 4,
  TT_I32 = 5,
  TT_I64 = 6,
  TT_DOUBLE = 7,
  TT_BINARY = 8,
  TT_LIST = 9,
  TT_SET = 10,
  TT_MAP = 11,
  TT_STRUCT = 12,
};

class ThriftCursor
{
public:
  ThriftCursor(const uint8_t *data, size_t len) : data_(data), len_(len), pos_(0) {}
  size_t pos() const { return pos_; }
  bool eof() const { return pos_ >= len_; }

  bool read_byte(uint8_t &b)
  {
    bool ok = pos_ < len_;
    if (ok) {
      b = data_[pos_++];
    }
    return ok;
  }

  bool read_varint(uint64_t &v)
  {
    bool ok = true;
    v = 0;
    int shift = 0;
    while (true) {
      if (pos_ >= len_) {
        ok = false;
        break;
      }
      uint8_t c = data_[pos_++];
      v |= static_cast<uint64_t>(c & 0x7f) << shift;
      shift += 7;
      if (0 == (c & 0x80)) {
        break;
      }
    }
    return ok;
  }

  bool read_zigzag(int64_t &v)
  {
    uint64_t n = 0;
    bool ok = read_varint(n);
    if (ok) {
      v = static_cast<int64_t>((n >> 1) ^ (~(n & 1) + 1));
    }
    return ok;
  }

  bool read_binary(std::string &s)
  {
    uint64_t n = 0;
    bool ok = read_varint(n);
    if (ok && pos_ + n <= len_) {
      s.assign(reinterpret_cast<const char *>(data_ + pos_), static_cast<size_t>(n));
      pos_ += n;
    } else {
      ok = false;
    }
    return ok;
  }

  bool skip(int type)
  {
    bool ok = true;
    switch (type) {
      case TT_TRUE:
      case TT_FALSE:
        break;
      case TT_BYTE: {
        uint8_t b = 0;
        ok = read_byte(b);
        break;
      }
      case TT_I16:
      case TT_I32:
      case TT_I64: {
        uint64_t v = 0;
        ok = read_varint(v);
        break;
      }
      case TT_DOUBLE:
        pos_ += 8;
        ok = pos_ <= len_;
        break;
      case TT_BINARY: {
        std::string s;
        ok = read_binary(s);
        break;
      }
      case TT_LIST:
      case TT_SET: {
        uint8_t h = 0;
        ok = read_byte(h);
        if (ok) {
          uint64_t size = h >> 4;
          int et = h & 0x0f;
          if (15 == size) {
            ok = read_varint(size);
          }
          for (uint64_t i = 0; ok && i < size; ++i) {
            ok = skip(et);
          }
        }
        break;
      }
      case TT_MAP: {
        uint64_t size = 0;
        ok = read_varint(size);
        if (ok && size > 0) {
          uint8_t h = 0;
          ok = read_byte(h);
          int kt = h >> 4;
          int vt = h & 0x0f;
          for (uint64_t i = 0; ok && i < size; ++i) {
            ok = skip(kt) && skip(vt);
          }
        }
        break;
      }
      case TT_STRUCT: {
        int last = 0;
        while (ok) {
          uint8_t h = 0;
          ok = read_byte(h);
          if (!ok || 0 == h) {
            break;
          }
          int delta = h >> 4;
          int t = h & 0x0f;
          int fid = 0;
          if (0 == delta) {
            int64_t zz = 0;
            ok = read_zigzag(zz);
            fid = static_cast<int>(zz);
          } else {
            fid = last + delta;
          }
          last = fid;
          (void)fid;
          ok = skip(t);
        }
        break;
      }
      default:
        ok = false;
        break;
    }
    return ok;
  }

private:
  const uint8_t *data_;
  size_t len_;
  size_t pos_;
};

// ---------------------------------------------------------------------------
// Parquet metadata.
// ---------------------------------------------------------------------------
struct PqSchemaElement
{
  int type_;
  int repetition_;
  std::string name_;
  int num_children_;
  PqSchemaElement() : type_(-1), repetition_(-1), num_children_(0) {}
};

struct PqColumnMeta
{
  int type_;
  int codec_;
  int64_t num_values_;
  int64_t total_compressed_size_;
  int64_t total_uncompressed_size_;
  int64_t data_page_offset_;
  int64_t dictionary_page_offset_;
  std::string path_;
  PqColumnMeta()
      : type_(-1), codec_(0), num_values_(0), total_compressed_size_(0),
        total_uncompressed_size_(0), data_page_offset_(0), dictionary_page_offset_(-1)
  {}
};

struct PqRowGroup
{
  std::vector<PqColumnMeta> columns_;
  int64_t num_rows_;
  PqRowGroup() : num_rows_(0) {}
};

struct PageHeaderInfo
{
  int type_;
  int32_t uncompressed_page_size_;
  int32_t compressed_page_size_;
  int32_t num_values_;
  int32_t num_nulls_;
  int32_t num_rows_;
  int encoding_;
  int32_t def_levels_byte_length_;
  int32_t rep_levels_byte_length_;
  bool is_compressed_;
  int32_t dict_num_values_;
  int32_t dict_encoding_;
  bool has_v1_;
  bool has_v2_;
  bool has_dict_;
  PageHeaderInfo()
      : type_(-1), uncompressed_page_size_(0), compressed_page_size_(0), num_values_(0),
        num_nulls_(0), num_rows_(0), encoding_(0), def_levels_byte_length_(0),
        rep_levels_byte_length_(0), is_compressed_(true), dict_num_values_(0),
        dict_encoding_(0), has_v1_(false), has_v2_(false), has_dict_(false)
  {}
};

static bool parse_page_header(const uint8_t *data, size_t len, PageHeaderInfo &ph, size_t &consumed)
{
  ThriftCursor cur(data, len);
  int last = 0;
  bool ok = true;
  while (ok) {
    uint8_t h = 0;
    if (!cur.read_byte(h)) {
      ok = false;
      break;
    }
    if (0 == h) {
      break;
    }
    int delta = h >> 4;
    int t = h & 0x0f;
    int fid = 0;
    if (0 == delta) {
      int64_t zz = 0;
      ok = cur.read_zigzag(zz);
      fid = static_cast<int>(zz);
    } else {
      fid = last + delta;
    }
    last = fid;
    if (!ok) {
      break;
    }
    if (TT_I32 == t && (1 == fid || 2 == fid || 3 == fid)) {
      int64_t v = 0;
      ok = cur.read_zigzag(v);
      if (ok) {
        if (1 == fid) ph.type_ = static_cast<int>(v);
        else if (2 == fid) ph.uncompressed_page_size_ = static_cast<int32_t>(v);
        else ph.compressed_page_size_ = static_cast<int32_t>(v);
      }
    } else if (TT_STRUCT == t && (5 == fid || 7 == fid || 8 == fid)) {
      // nested header struct
      int nlast = 0;
      while (ok) {
        uint8_t nh = 0;
        if (!cur.read_byte(nh)) {
          ok = false;
          break;
        }
        if (0 == nh) {
          break;
        }
        int nd = nh >> 4;
        int nt = nh & 0x0f;
        int nfid = 0;
        if (0 == nd) {
          int64_t zz = 0;
          ok = cur.read_zigzag(zz);
          nfid = static_cast<int>(zz);
        } else {
          nfid = nlast + nd;
        }
        nlast = nfid;
        if (!ok) {
          break;
        }
        if (5 == fid) {
          ph.has_v1_ = true;
          if (TT_I32 == nt) {
            int64_t v = 0;
            ok = cur.read_zigzag(v);
            if (ok) {
              if (1 == nfid) ph.num_values_ = static_cast<int32_t>(v);
              else if (2 == nfid) ph.encoding_ = static_cast<int>(v);
            }
          } else {
            ok = cur.skip(nt);
          }
        } else if (7 == fid) {
          ph.has_dict_ = true;
          if (TT_I32 == nt) {
            int64_t v = 0;
            ok = cur.read_zigzag(v);
            if (ok) {
              if (1 == nfid) ph.dict_num_values_ = static_cast<int32_t>(v);
              else if (2 == nfid) ph.dict_encoding_ = static_cast<int>(v);
            }
          } else {
            ok = cur.skip(nt);
          }
        } else {
          ph.has_v2_ = true;
          if (TT_I32 == nt) {
            int64_t v = 0;
            ok = cur.read_zigzag(v);
            if (ok) {
              if (1 == nfid) ph.num_values_ = static_cast<int32_t>(v);
              else if (2 == nfid) ph.num_nulls_ = static_cast<int32_t>(v);
              else if (3 == nfid) ph.num_rows_ = static_cast<int32_t>(v);
              else if (4 == nfid) ph.encoding_ = static_cast<int>(v);
              else if (5 == nfid) ph.def_levels_byte_length_ = static_cast<int32_t>(v);
              else if (6 == nfid) ph.rep_levels_byte_length_ = static_cast<int32_t>(v);
            }
          } else if (TT_TRUE == nt || TT_FALSE == nt) {
            if (7 == nfid) ph.is_compressed_ = (TT_TRUE == nt);
          } else {
            ok = cur.skip(nt);
          }
        }
      }
    } else {
      ok = cur.skip(t);
    }
  }
  consumed = cur.pos();
  return ok;
}

static FileColumnType parquet_type_to_file_type(int pq_type)
{
  // 0 BOOLEAN, 1 INT32, 2 INT64, 3 INT96, 4 FLOAT, 5 DOUBLE, 6 BYTE_ARRAY
  FileColumnType result = FILE_TYPE_VARCHAR;
  switch (pq_type) {
    case 0: result = FILE_TYPE_BOOLEAN; break;
    case 1: result = FILE_TYPE_BIGINT; break;
    case 2: result = FILE_TYPE_BIGINT; break;
    case 4: result = FILE_TYPE_DOUBLE; break;
    case 5: result = FILE_TYPE_DOUBLE; break;
    case 6: result = FILE_TYPE_VARCHAR; break;
    default: result = FILE_TYPE_VARCHAR; break;
  }
  return result;
}

// ---------------------------------------------------------------------------
// Level / index decoding helpers.
// ---------------------------------------------------------------------------
static uint32_t extract_bits(const uint8_t *data, size_t bitpos, int width)
{
  uint32_t v = 0;
  for (int i = 0; i < width; ++i) {
    size_t bp = bitpos + i;
    uint32_t bit = (data[bp >> 3] >> (bp & 7)) & 1;
    v |= bit << i;
  }
  return v;
}

static bool decode_hybrid(const uint8_t *data, size_t len, int bw,
                          std::vector<uint32_t> &out, int64_t count, size_t &consumed)
{
  bool ok = true;
  size_t pos = 0;
  out.clear();
  if (0 == bw) {
    out.assign(static_cast<size_t>(count), 0);
    consumed = 0;
  } else {
    while (pos < len && static_cast<int64_t>(out.size()) < count) {
      uint64_t header = 0;
      int shift = 0;
      while (pos < len) {
        uint8_t c = data[pos++];
        header |= static_cast<uint64_t>(c & 0x7f) << shift;
        shift += 7;
        if (0 == (c & 0x80)) {
          break;
        }
      }
      if (header & 1) {
        size_t groups = static_cast<size_t>(header >> 1);
        size_t n = groups * 8;
        size_t bytes = (n * bw + 7) / 8;
        if (pos + bytes > len) {
          ok = false;
          break;
        }
        for (size_t i = 0; i < n && static_cast<int64_t>(out.size()) < count; ++i) {
          out.push_back(extract_bits(data + pos, i * bw, bw));
        }
        pos += bytes;
      } else {
        size_t run = static_cast<size_t>(header >> 1);
        int nbytes = (bw + 7) / 8;
        if (pos + nbytes > len) {
          ok = false;
          break;
        }
        uint32_t val = 0;
        for (int i = 0; i < nbytes; ++i) {
          val |= static_cast<uint32_t>(data[pos + i]) << (8 * i);
        }
        pos += nbytes;
        for (size_t i = 0; i < run && static_cast<int64_t>(out.size()) < count; ++i) {
          out.push_back(val);
        }
      }
    }
    consumed = pos;
  }
  if (ok && static_cast<int64_t>(out.size()) < count) {
    ok = false;
  }
  return ok;
}

struct ParquetFileReader::Impl
{
  std::FILE *fp_;
  int64_t file_size_;
  std::vector<PqSchemaElement> schema_elements_;
  int64_t num_rows_;
  std::vector<PqRowGroup> row_groups_;
  std::vector<int> column_schema_index_;  // leaf column i -> schema element index
  std::vector<int> column_max_def_;
  std::vector<std::string> projection_names_;
  std::vector<int> projection_leaf_;  // projection position -> leaf column index
  std::vector<std::vector<FileScalar> > current_rg_rows_;  // emitted rows cache
  size_t rg_index_;
  size_t row_in_rg_;

  Impl()
      : fp_(NULL), file_size_(0), num_rows_(0), rg_index_(0), row_in_rg_(0)
  {}

  int load_next_row_group(const FileSchema &schema,
                          std::vector<std::vector<FileScalar> > &rows_out, std::string &errmsg);
};

ParquetFileReader::ParquetFileReader() : impl_(NULL)
{
  impl_ = new (std::nothrow) Impl();
}

ParquetFileReader::~ParquetFileReader()
{
  close();
  if (NULL != impl_) {
    delete impl_;
    impl_ = NULL;
  }
}

void ParquetFileReader::close()
{
  if (NULL != impl_ && NULL != impl_->fp_) {
    ::fclose(impl_->fp_);
    impl_->fp_ = NULL;
  }
}

static bool read_file_range(std::FILE *fp, int64_t offset, int64_t size, std::string &out)
{
  bool ok = true;
  out.resize(static_cast<size_t>(size));
  if (0 != ::fseeko(fp, static_cast<off_t>(offset), SEEK_SET)) {
    ok = false;
  } else if (size > 0) {
    size_t got = ::fread(&out[0], 1, static_cast<size_t>(size), fp);
    if (got != static_cast<size_t>(size)) {
      ok = false;
    }
  }
  return ok;
}

static bool parse_schema_element(ThriftCursor &cur, PqSchemaElement &se)
{
  int last = 0;
  bool ok = true;
  while (ok) {
    uint8_t h = 0;
    if (!cur.read_byte(h)) {
      ok = false;
      break;
    }
    if (0 == h) {
      break;
    }
    int delta = h >> 4;
    int t = h & 0x0f;
    int fid = 0;
    if (0 == delta) {
      int64_t zz = 0;
      ok = cur.read_zigzag(zz);
      fid = static_cast<int>(zz);
    } else {
      fid = last + delta;
    }
    last = fid;
    if (!ok) {
      break;
    }
    if (TT_I32 == t && (1 == fid || 2 == fid || 3 == fid || 5 == fid)) {
      int64_t v = 0;
      ok = cur.read_zigzag(v);
      if (ok) {
        if (1 == fid) se.type_ = static_cast<int>(v);
        else if (3 == fid) se.repetition_ = static_cast<int>(v);
        else if (5 == fid) se.num_children_ = static_cast<int>(v);
      }
    } else if (TT_BINARY == t && 4 == fid) {
      ok = cur.read_binary(se.name_);
    } else {
      ok = cur.skip(t);
    }
  }
  return ok;
}

static bool parse_column_meta(ThriftCursor &cur, PqColumnMeta &cm)
{
  int last = 0;
  bool ok = true;
  while (ok) {
    uint8_t h = 0;
    if (!cur.read_byte(h)) {
      ok = false;
      break;
    }
    if (0 == h) {
      break;
    }
    int delta = h >> 4;
    int t = h & 0x0f;
    int fid = 0;
    if (0 == delta) {
      int64_t zz = 0;
      ok = cur.read_zigzag(zz);
      fid = static_cast<int>(zz);
    } else {
      fid = last + delta;
    }
    last = fid;
    if (!ok) {
      break;
    }
    if (TT_I32 == t && (1 == fid || 4 == fid)) {
      int64_t v = 0;
      ok = cur.read_zigzag(v);
      if (ok) {
        if (1 == fid) cm.type_ = static_cast<int>(v);
        else cm.codec_ = static_cast<int>(v);
      }
    } else if (TT_I64 == t && (5 == fid || 6 == fid || 7 == fid || 9 == fid || 11 == fid)) {
      int64_t v = 0;
      ok = cur.read_zigzag(v);
      if (ok) {
        if (5 == fid) cm.num_values_ = v;
        else if (6 == fid) cm.total_uncompressed_size_ = v;
        else if (7 == fid) cm.total_compressed_size_ = v;
        else if (9 == fid) cm.data_page_offset_ = v;
        else cm.dictionary_page_offset_ = v;
      }
    } else if (TT_LIST == t && 3 == fid) {
      uint8_t lh = 0;
      ok = cur.read_byte(lh);
      if (ok) {
        uint64_t sz = lh >> 4;
        int et = lh & 0x0f;
        if (15 == sz) {
          ok = cur.read_varint(sz);
        }
        for (uint64_t i = 0; ok && i < sz; ++i) {
          std::string s;
          ok = cur.read_binary(s);
          if (ok && cm.path_.empty()) {
            cm.path_ = s;
          }
        }
      }
    } else {
      ok = cur.skip(t);
    }
  }
  return ok;
}

static bool parse_column_chunk(ThriftCursor &cur, PqColumnMeta &cm, bool &has_meta)
{
  int last = 0;
  bool ok = true;
  has_meta = false;
  while (ok) {
    uint8_t h = 0;
    if (!cur.read_byte(h)) {
      ok = false;
      break;
    }
    if (0 == h) {
      break;
    }
    int delta = h >> 4;
    int t = h & 0x0f;
    int fid = 0;
    if (0 == delta) {
      int64_t zz = 0;
      ok = cur.read_zigzag(zz);
      fid = static_cast<int>(zz);
    } else {
      fid = last + delta;
    }
    last = fid;
    if (!ok) {
      break;
    }
    if (TT_STRUCT == t && 3 == fid) {
      has_meta = true;
      ok = parse_column_meta(cur, cm);
    } else {
      ok = cur.skip(t);
    }
  }
  return ok;
}

static bool parse_row_group(ThriftCursor &cur, PqRowGroup &rg)
{
  int last = 0;
  bool ok = true;
  while (ok) {
    uint8_t h = 0;
    if (!cur.read_byte(h)) {
      ok = false;
      break;
    }
    if (0 == h) {
      break;
    }
    int delta = h >> 4;
    int t = h & 0x0f;
    int fid = 0;
    if (0 == delta) {
      int64_t zz = 0;
      ok = cur.read_zigzag(zz);
      fid = static_cast<int>(zz);
    } else {
      fid = last + delta;
    }
    last = fid;
    if (!ok) {
      break;
    }
    if (TT_LIST == t && 1 == fid) {
      uint8_t lh = 0;
      ok = cur.read_byte(lh);
      if (ok) {
        uint64_t sz = lh >> 4;
        int et = lh & 0x0f;
        if (15 == sz) {
          ok = cur.read_varint(sz);
        }
        for (uint64_t i = 0; ok && i < sz; ++i) {
          PqColumnMeta cm;
          bool has_meta = false;
          ok = parse_column_chunk(cur, cm, has_meta);
          rg.columns_.push_back(cm);
        }
      }
    } else if (TT_I64 == t && 3 == fid) {
      int64_t v = 0;
      ok = cur.read_zigzag(v);
      if (ok) {
        rg.num_rows_ = v;
      }
    } else {
      ok = cur.skip(t);
    }
  }
  return ok;
}

static bool parse_file_meta(const uint8_t *data, size_t len, std::vector<PqSchemaElement> &schema,
                            int64_t &num_rows, std::vector<PqRowGroup> &row_groups)
{
  ThriftCursor cur(data, len);
  int last = 0;
  bool ok = true;
  while (ok) {
    uint8_t h = 0;
    if (!cur.read_byte(h)) {
      ok = false;
      break;
    }
    if (0 == h) {
      break;
    }
    int delta = h >> 4;
    int t = h & 0x0f;
    int fid = 0;
    if (0 == delta) {
      int64_t zz = 0;
      ok = cur.read_zigzag(zz);
      fid = static_cast<int>(zz);
    } else {
      fid = last + delta;
    }
    last = fid;
    if (!ok) {
      break;
    }
    if (TT_LIST == t && 2 == fid) {
      uint8_t lh = 0;
      ok = cur.read_byte(lh);
      if (ok) {
        uint64_t sz = lh >> 4;
        int et = lh & 0x0f;
        if (15 == sz) {
          ok = cur.read_varint(sz);
        }
        for (uint64_t i = 0; ok && i < sz; ++i) {
          PqSchemaElement se;
          ok = parse_schema_element(cur, se);
          schema.push_back(se);
        }
      }
    } else if (TT_LIST == t && 4 == fid) {
      uint8_t lh = 0;
      ok = cur.read_byte(lh);
      if (ok) {
        uint64_t sz = lh >> 4;
        int et = lh & 0x0f;
        if (15 == sz) {
          ok = cur.read_varint(sz);
        }
        for (uint64_t i = 0; ok && i < sz; ++i) {
          PqRowGroup rg;
          ok = parse_row_group(cur, rg);
          row_groups.push_back(rg);
        }
      }
    } else if (TT_I64 == t && 3 == fid) {
      int64_t v = 0;
      ok = cur.read_zigzag(v);
      if (ok) {
        num_rows = v;
      }
    } else {
      ok = cur.skip(t);
    }
  }
  return ok;
}

int ParquetFileReader::open(const std::string &path, std::string &errmsg)
{
  int ret = 0;
  if (NULL == impl_) {
    errmsg = "out of memory";
    ret = -1;
  } else {
    close();
    schema_.columns_.clear();
    impl_->schema_elements_.clear();
    impl_->row_groups_.clear();
    impl_->column_schema_index_.clear();
    impl_->column_max_def_.clear();
    impl_->projection_names_.clear();
    impl_->projection_leaf_.clear();
    impl_->current_rg_rows_.clear();
    impl_->rg_index_ = 0;
    impl_->row_in_rg_ = 0;
    impl_->fp_ = ::fopen(path.c_str(), "rb");
    if (NULL == impl_->fp_) {
      errmsg = "cannot open file '" + path + "': " + std::strerror(errno);
      ret = -1;
    } else if (0 != ::fseeko(impl_->fp_, 0, SEEK_END)
               || (impl_->file_size_ = static_cast<int64_t>(::ftello(impl_->fp_))) < 12) {
      errmsg = "invalid parquet file (too small)";
      ret = -1;
    } else {
      std::string tail;
      if (!read_file_range(impl_->fp_, impl_->file_size_ - 8, 8, tail)) {
        errmsg = "failed to read parquet footer";
        ret = -1;
      } else if (0 != std::memcmp(tail.data() + 4, "PAR1", 4)) {
        errmsg = "invalid parquet magic";
        ret = -1;
      } else {
        uint32_t footer_len = static_cast<uint8_t>(tail[0])
                              | (static_cast<uint32_t>(static_cast<uint8_t>(tail[1])) << 8)
                              | (static_cast<uint32_t>(static_cast<uint8_t>(tail[2])) << 16)
                              | (static_cast<uint32_t>(static_cast<uint8_t>(tail[3])) << 24);
        if (static_cast<int64_t>(footer_len) + 8 > impl_->file_size_) {
          errmsg = "parquet footer length out of range";
          ret = -1;
        } else {
          std::string footer;
          if (!read_file_range(impl_->fp_, impl_->file_size_ - 8 - footer_len, footer_len, footer)) {
            errmsg = "failed to read parquet metadata";
            ret = -1;
          } else if (!parse_file_meta(reinterpret_cast<const uint8_t *>(footer.data()), footer.size(),
                                      impl_->schema_elements_, impl_->num_rows_, impl_->row_groups_)) {
            errmsg = "failed to parse parquet metadata";
            ret = -1;
          }
        }
      }
    }
  }
  return ret;
}

int ParquetFileReader::infer_schema(FileSchema &schema, std::string &errmsg)
{
  int ret = 0;
  if (NULL == impl_ || NULL == impl_->fp_) {
    errmsg = "file not open";
    ret = -1;
  } else if (impl_->schema_elements_.size() < 2) {
    errmsg = "parquet schema is empty";
    ret = -1;
  } else {
    schema.columns_.clear();
    // element 0 is the root group; leaves follow in schema order.
    for (size_t i = 1; i < impl_->schema_elements_.size(); ++i) {
      const PqSchemaElement &se = impl_->schema_elements_[i];
      if (se.num_children_ > 0) {
        errmsg = "nested parquet schema is not supported";
        ret = -1;
        break;
      }
      FileColumn column;
      column.name_ = se.name_;
      column.type_ = parquet_type_to_file_type(se.type_);
      column.nullable_ = (1 == se.repetition_);  // OPTIONAL
      schema.columns_.push_back(column);
      impl_->column_schema_index_.push_back(static_cast<int>(i));
      impl_->column_max_def_.push_back((1 == se.repetition_) ? 1 : 0);
    }
    if (0 == ret) {
      schema_ = schema;
    }
  }
  return ret;
}

int ParquetFileReader::set_projection(const std::vector<std::string> &names, std::string &errmsg)
{
  int ret = 0;
  if (NULL == impl_) {
    errmsg = "invalid reader";
    ret = -1;
  } else {
    impl_->projection_names_ = names;
    impl_->projection_leaf_.clear();
    for (size_t i = 0; i < names.size(); ++i) {
      int64_t idx = schema_.column_index(names[i]);
      if (idx < 0) {
        errmsg = "unknown projected column '" + names[i] + "'";
        ret = -1;
        break;
      }
      impl_->projection_leaf_.push_back(static_cast<int>(idx));
    }
  }
  return ret;
}

// Decode a single page's PLAIN values.
static bool decode_plain_values(const uint8_t *data, size_t len, int pq_type, int64_t count,
                                std::vector<FileScalar> &out, std::string &errmsg)
{
  bool ok = true;
  size_t pos = 0;
  for (int64_t i = 0; i < count && ok; ++i) {
    FileScalar v;
    v.is_null_ = false;
    if (0 == pq_type) {  // BOOLEAN
      if (pos >= len) { ok = false; break; }
      v.type_ = FILE_TYPE_BOOLEAN;
      v.bool_value_ = ((data[pos >> 3] >> (pos & 7)) & 1) != 0;
      ++pos;
    } else if (1 == pq_type) {  // INT32
      if (pos + 4 > len) { ok = false; break; }
      int32_t iv = static_cast<int32_t>(data[pos]) | (static_cast<int32_t>(data[pos + 1]) << 8)
                   | (static_cast<int32_t>(data[pos + 2]) << 16)
                   | (static_cast<int32_t>(data[pos + 3]) << 24);
      pos += 4;
      v.type_ = FILE_TYPE_BIGINT;
      v.int_value_ = iv;
    } else if (2 == pq_type) {  // INT64
      if (pos + 8 > len) { ok = false; break; }
      int64_t iv = 0;
      for (int b = 0; b < 8; ++b) {
        iv |= static_cast<int64_t>(data[pos + b]) << (8 * b);
      }
      pos += 8;
      v.type_ = FILE_TYPE_BIGINT;
      v.int_value_ = iv;
    } else if (4 == pq_type) {  // FLOAT
      if (pos + 4 > len) { ok = false; break; }
      float fv = 0;
      std::memcpy(&fv, data + pos, 4);
      pos += 4;
      v.type_ = FILE_TYPE_DOUBLE;
      v.double_value_ = fv;
    } else if (5 == pq_type) {  // DOUBLE
      if (pos + 8 > len) { ok = false; break; }
      double dv = 0;
      std::memcpy(&dv, data + pos, 8);
      pos += 8;
      v.type_ = FILE_TYPE_DOUBLE;
      v.double_value_ = dv;
    } else if (6 == pq_type) {  // BYTE_ARRAY
      if (pos + 4 > len) { ok = false; break; }
      uint32_t blen = static_cast<uint32_t>(data[pos]) | (static_cast<uint32_t>(data[pos + 1]) << 8)
                      | (static_cast<uint32_t>(data[pos + 2]) << 16)
                      | (static_cast<uint32_t>(data[pos + 3]) << 24);
      pos += 4;
      if (pos + blen > len) { ok = false; break; }
      v.type_ = FILE_TYPE_VARCHAR;
      v.str_value_.assign(reinterpret_cast<const char *>(data + pos), blen);
      pos += blen;
    } else {
      errmsg = "unsupported parquet physical type";
      ok = false;
      break;
    }
    out.push_back(v);
  }
  if (!ok && errmsg.empty()) {
    errmsg = "truncated parquet page";
  }
  return ok;
}

// Decode one column chunk into a sequence of scalars (row-aligned).
static bool decode_column_chunk(const std::string &chunk, int pq_type, int codec, int max_def,
                                int64_t num_rows, std::vector<FileScalar> &values,
                                std::string &errmsg)
{
  bool ok = true;
  const uint8_t *base = reinterpret_cast<const uint8_t *>(chunk.data());
  size_t total = chunk.size();
  size_t pos = 0;
  std::vector<FileScalar> dictionary;
  bool has_dictionary = false;
  int64_t produced = 0;
  while (ok && pos < total && produced < num_rows) {
    PageHeaderInfo ph;
    size_t header_len = 0;
    if (!parse_page_header(base + pos, total - pos, ph, header_len)) {
      errmsg = "failed to parse parquet page header";
      ok = false;
      break;
    }
    if (pos + header_len + ph.compressed_page_size_ > total) {
      errmsg = "parquet page overruns column chunk";
      ok = false;
      break;
    }
    const uint8_t *page = base + pos + header_len;
    size_t page_len = ph.compressed_page_size_;
    pos += header_len + page_len;

    if (2 == ph.type_) {
      // DICTIONARY_PAGE (only valid variant handled below)
    }
    if (2 == ph.type_ || ph.has_dict_) {
      std::string raw;
      if (1 == codec) {
        if (!snappy_uncompress(page, page_len, raw, errmsg)) {
          ok = false;
          break;
        }
      } else {
        raw.assign(reinterpret_cast<const char *>(page), page_len);
      }
      dictionary.clear();
      if (!decode_plain_values(reinterpret_cast<const uint8_t *>(raw.data()), raw.size(), pq_type,
                               ph.dict_num_values_, dictionary, errmsg)) {
        ok = false;
        break;
      }
      has_dictionary = true;
      continue;
    }

    // DATA_PAGE (V1) or DATA_PAGE_V2 (V2)
    int64_t num_values = ph.num_values_;
    std::vector<uint8_t> def_levels;
    std::string raw_values;
    const uint8_t *values_data = NULL;
    size_t values_len = 0;

    if (ph.has_v2_) {
      // levels are stored uncompressed at page start
      size_t rep_len = static_cast<size_t>(ph.rep_levels_byte_length_);
      size_t def_len = static_cast<size_t>(ph.def_levels_byte_length_);
      if (rep_len + def_len > page_len) {
        errmsg = "invalid parquet v2 level lengths";
        ok = false;
        break;
      }
      const uint8_t *def_bytes = page + rep_len;
      if (max_def > 0) {
        std::vector<uint32_t> lv;
        size_t consumed = 0;
        int bw = 1;
        while ((1 << bw) <= max_def) {
          ++bw;
        }
        if (!decode_hybrid(def_bytes, def_len, bw, lv, num_values, consumed)) {
          errmsg = "failed to decode parquet v2 definition levels";
          ok = false;
          break;
        }
        def_levels.resize(lv.size());
        for (size_t i = 0; i < lv.size(); ++i) {
          def_levels[i] = static_cast<uint8_t>(lv[i]);
        }
      } else {
        def_levels.assign(static_cast<size_t>(num_values), 0);
      }
      const uint8_t *val_bytes = page + rep_len + def_len;
      size_t val_len = page_len - rep_len - def_len;
      if (ph.is_compressed_ && 1 == codec) {
        if (!snappy_uncompress(val_bytes, val_len, raw_values, errmsg)) {
          ok = false;
          break;
        }
        values_data = reinterpret_cast<const uint8_t *>(raw_values.data());
        values_len = raw_values.size();
      } else {
        values_data = val_bytes;
        values_len = val_len;
      }
    } else {
      // V1: whole page compressed
      std::string raw;
      if (1 == codec) {
        if (!snappy_uncompress(page, page_len, raw, errmsg)) {
          ok = false;
          break;
        }
      } else {
        raw.assign(reinterpret_cast<const char *>(page), page_len);
      }
      const uint8_t *pread = reinterpret_cast<const uint8_t *>(raw.data());
      size_t rlen = raw.size();
      size_t rpos = 0;
      // repetition levels (flat => max_rep 0, none)
      // definition levels: RLE with a 4-byte length prefix
      if (max_def > 0) {
        if (rpos + 4 > rlen) {
          errmsg = "invalid parquet v1 definition level prefix";
          ok = false;
          break;
        }
        uint32_t dlen = static_cast<uint32_t>(pread[rpos]) | (static_cast<uint32_t>(pread[rpos + 1]) << 8)
                        | (static_cast<uint32_t>(pread[rpos + 2]) << 16)
                        | (static_cast<uint32_t>(pread[rpos + 3]) << 24);
        rpos += 4;
        if (rpos + dlen > rlen) {
          errmsg = "invalid parquet v1 definition level length";
          ok = false;
          break;
        }
        std::vector<uint32_t> lv;
        size_t consumed = 0;
        int bw = 1;
        while ((1 << bw) <= max_def) {
          ++bw;
        }
        if (!decode_hybrid(pread + rpos, dlen, bw, lv, num_values, consumed)) {
          errmsg = "failed to decode parquet v1 definition levels";
          ok = false;
          break;
        }
        def_levels.resize(lv.size());
        for (size_t i = 0; i < lv.size(); ++i) {
          def_levels[i] = static_cast<uint8_t>(lv[i]);
        }
        rpos += dlen;
      } else {
        def_levels.assign(static_cast<size_t>(num_values), 0);
      }
      values_data = pread + rpos;
      values_len = rlen - rpos;
    }

    // count non-null values
    int64_t non_null = 0;
    for (int64_t i = 0; i < num_values; ++i) {
      uint8_t level = (i < static_cast<int64_t>(def_levels.size())) ? def_levels[i] : 0;
      if (level >= max_def) {
        ++non_null;
      }
    }

    std::vector<FileScalar> decoded;
    int enc = ph.encoding_;
    if (8 == enc || 2 == enc) {
      // RLE_DICTIONARY / PLAIN_DICTIONARY
      if (values_len < 1) {
        errmsg = "missing parquet dictionary index bit width";
        ok = false;
        break;
      }
      int bw = values_data[0];
      std::vector<uint32_t> indices;
      size_t consumed = 0;
      if (!decode_hybrid(values_data + 1, values_len - 1, bw, indices, non_null, consumed)) {
        errmsg = "failed to decode parquet dictionary indices";
        ok = false;
        break;
      }
      if (!has_dictionary) {
        errmsg = "parquet dictionary page missing";
        ok = false;
        break;
      }
      for (size_t i = 0; i < indices.size(); ++i) {
        if (indices[i] >= dictionary.size()) {
          errmsg = "parquet dictionary index out of range";
          ok = false;
          break;
        }
        decoded.push_back(dictionary[indices[i]]);
      }
      if (!ok) {
        break;
      }
    } else {
      if (!decode_plain_values(values_data, values_len, pq_type, non_null, decoded, errmsg)) {
        ok = false;
        break;
      }
    }

    // merge nulls back into row positions
    size_t di = 0;
    for (int64_t i = 0; i < num_values && ok; ++i) {
      uint8_t level = (i < static_cast<int64_t>(def_levels.size())) ? def_levels[i] : 0;
      if (level >= max_def) {
        values.push_back(decoded[di++]);
      } else {
        FileScalar nullv;
        nullv.is_null_ = true;
        values.push_back(nullv);
      }
      ++produced;
    }
  }
  if (ok && produced < num_rows) {
    errmsg = "parquet column chunk produced too few values";
    ok = false;
  }
  return ok;
}

int ParquetFileReader::rescan(std::string &errmsg)
{
  int ret = 0;
  if (NULL == impl_ || NULL == impl_->fp_) {
    errmsg = "file not open";
    ret = -1;
  } else {
    impl_->rg_index_ = 0;
    impl_->row_in_rg_ = 0;
    impl_->current_rg_rows_.clear();
  }
  return ret;
}

// Load the next row group's projected columns into current_rg_rows_.
int ParquetFileReader::Impl::load_next_row_group(const FileSchema &schema,
    std::vector<std::vector<FileScalar> > &rows_out, std::string &errmsg)
{
  int ret = 0;
  rows_out.clear();
  if (rg_index_ >= row_groups_.size()) {
    ret = 0;  // EOF
  } else {
    PqRowGroup &rg = row_groups_[rg_index_];
    int64_t num_rows = rg.num_rows_;
    std::vector<int> leaves;
    if (!projection_leaf_.empty()) {
      leaves = projection_leaf_;
    } else {
      for (size_t i = 0; i < schema.columns_.size(); ++i) {
        leaves.push_back(static_cast<int>(i));
      }
    }
    std::vector<std::vector<FileScalar> > columns(leaves.size());
    for (size_t c = 0; c < leaves.size() && 0 == ret; ++c) {
      int leaf = leaves[c];
      if (leaf >= static_cast<int>(rg.columns_.size())) {
        errmsg = "parquet column chunk count mismatch";
        ret = -1;
        break;
      }
      PqColumnMeta &cm = rg.columns_[leaf];
      int64_t start = cm.data_page_offset_;
      if (cm.dictionary_page_offset_ >= 0 && cm.dictionary_page_offset_ < start) {
        start = cm.dictionary_page_offset_;
      }
      std::string chunk;
      if (!read_file_range(fp_, start, cm.total_compressed_size_, chunk)) {
        errmsg = "failed to read parquet column chunk";
        ret = -1;
        break;
      }
      int max_def = (leaf < static_cast<int>(column_max_def_.size()))
                        ? column_max_def_[leaf] : 0;
      if (!decode_column_chunk(chunk, cm.type_, cm.codec_, max_def, num_rows, columns[c], errmsg)) {
        ret = -1;
        break;
      }
    }
    if (0 == ret) {
      rows_out.assign(static_cast<size_t>(num_rows), std::vector<FileScalar>());
      for (int64_t r = 0; r < num_rows; ++r) {
        for (size_t c = 0; c < columns.size(); ++c) {
          if (r < static_cast<int64_t>(columns[c].size())) {
            rows_out[r].push_back(columns[c][r]);
          } else {
            rows_out[r].push_back(FileScalar());
          }
        }
      }
      ++rg_index_;
    }
  }
  return ret;
}

int ParquetFileReader::next_row(std::vector<FileScalar> &row, std::string &errmsg)
{
  int ret = 0;
  if (NULL == impl_ || NULL == impl_->fp_) {
    errmsg = "file not open";
    ret = -1;
  } else {
    if (impl_->row_in_rg_ >= impl_->current_rg_rows_.size()) {
      impl_->current_rg_rows_.clear();
      impl_->row_in_rg_ = 0;
      int rc = impl_->load_next_row_group(schema_, impl_->current_rg_rows_, errmsg);
      if (rc < 0) {
        ret = -1;
      } else if (impl_->current_rg_rows_.empty()) {
        ret = 0;
      }
    }
    if (0 == ret && impl_->row_in_rg_ < impl_->current_rg_rows_.size()) {
      row = impl_->current_rg_rows_[impl_->row_in_rg_++];
      ret = 1;
    }
  }
  return ret;
}

}  // namespace file_scan
}  // namespace sql
}  // namespace oceanbase
