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

#define USING_LOG_PREFIX STORAGE_FTS

#include "storage/fts/ob_beng_ft_parser.h"
#include "lib/allocator/ob_malloc.h"
#include "lib/allocator/page_arena.h"
#include "data_plane/fts/ob_fts_struct.h"

using namespace oceanbase::common;

namespace oceanbase
{
namespace storage
{

int ObBEngFTParser::get_next_token(
    const char *&word,
    int64_t &word_len,
    int64_t &char_len,
    int64_t &word_freq)
{
  int ret = OB_SUCCESS;
  ObDatum token;
  int64_t token_freq = 0;
  char *buf = nullptr;
  word = nullptr;
  word_len = 0;
  char_len = 0;
  word_freq = 0;
  if (OB_UNLIKELY(!is_inited_)) {
    ret = OB_NOT_INIT;
  } else if (OB_ISNULL(token_stream_)) {
    ret = OB_ERR_UNEXPECTED;
  } else if (OB_FAIL(token_stream_->get_next(token, token_freq))) {
    if (OB_ITER_END != ret) {
    }
  } else if (OB_ISNULL(token.ptr_) || OB_UNLIKELY(0 >= token.len_ || 0 >= token_freq)) {
    ret = OB_INVALID_ARGUMENT;
  } else if (OB_ISNULL(buf = static_cast<char *>(token_alloc_->alloc(token.len_)))) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
  } else {
    MEMCPY(buf, token.ptr_, token.len_);
    word = buf;
    word_len = token.len_;
    char_len = token.len_;
    word_freq = token_freq;
    LOG_DEBUG("succeed to add word", K(ObString(word_len, word)), K(word_freq));
  }
  return ret;
}

int ObBEngFTParser::init(ObFTParserParam *param)
{
  int ret = OB_SUCCESS;
  if (OB_UNLIKELY(is_inited_)) {
    ret = OB_INIT_TWICE;
  } else if (OB_ISNULL(param) || OB_UNLIKELY(!param->is_valid())) {
    ret = OB_INVALID_ARGUMENT;
  } else if (OB_UNLIKELY(UINT32_MAX < param->ft_length_)) {
    ret = OB_NOT_SUPPORTED;
  } else {
    doc_.set_string(param->fulltext_, param->ft_length_);
    analysis_ctx_.cs_ = param->cs_;
    analysis_ctx_.filter_stopword_ = false;
    analysis_ctx_.need_grouping_ = false;
    token_alloc_ = param->allocator_;
    if (OB_FAIL(english_analyzer_.init(analysis_ctx_, allocator_))) {
    } else if (OB_FAIL(segment(doc_, token_stream_))) {
    } else if (OB_ISNULL(token_stream_)) {
      ret = OB_ERR_UNEXPECTED;
    } else {
      is_inited_ = true;
    }
  }
  if (OB_FAIL(ret) && OB_UNLIKELY(!is_inited_)) {
    reset();
  }
  return ret;
}

int ObBEngFTParser::reuse(ObFTParserParam *param)
{
  int ret = OB_SUCCESS;
  if (OB_UNLIKELY(!is_inited_)) {
    ret = OB_NOT_INIT;
  } else if (OB_ISNULL(param) || OB_UNLIKELY(!param->is_valid())) {
    ret = OB_INVALID_ARGUMENT;
  } else if (OB_UNLIKELY(UINT32_MAX < param->ft_length_)) {
    ret = OB_NOT_SUPPORTED;
  } else {
    doc_.set_string(param->fulltext_, param->ft_length_);
    token_alloc_ = param->allocator_;
    if (OB_FAIL(segment(doc_, token_stream_))) {
    } else if (OB_ISNULL(token_stream_)) {
      ret = OB_ERR_UNEXPECTED;
    }
  }
  return ret;
}

void ObBEngFTParser::release()
{
  // nothing to free: token copies live in the caller's allocator, and the
  // normalizer reuses its own arena on every get_next()
}

int ObBEngFTParser::segment(
    const common::ObDatum &doc,
    share::ObITokenStream *&token_stream)
{
  int ret = OB_SUCCESS;
  if (OB_ISNULL(doc.ptr_) || OB_UNLIKELY(0 >= doc.len_)) {
    ret = OB_INVALID_ARGUMENT;
  } else if (OB_UNLIKELY(UINT32_MAX < doc.len_)) {
    ret = OB_NOT_SUPPORTED;
  } else if (OB_FAIL(english_analyzer_.analyze(doc, token_stream))) {
  }
  return ret;
}

void ObBEngFTParser::reset()
{
  analysis_ctx_.reset();
  english_analyzer_.reset();
  doc_.reset();
  token_stream_ = nullptr;
  token_alloc_ = nullptr;
  is_inited_ = false;
}

ObBasicEnglishFTParserDesc::ObBasicEnglishFTParserDesc() {}

namespace
{
// One parser per thread, kept initialized to avoid re-creating the analyzer
// pipeline (tokenizer + normalizer) on every segment() call.
struct ObBengParserTLS
{
  ObBengParserTLS()
      : alloc_(nullptr), parser_(nullptr), cs_(nullptr), in_use_(false)
  {}
  common::ObArenaAllocator *alloc_;
  ObBEngFTParser *parser_;
  // charset info pointer identifies the collation without name lookup
  const ObCharsetInfo *cs_;
  bool in_use_;
};

thread_local ObBengParserTLS t_beng_parser_tls;

void ob_beng_destroy_tls_parser(ObBengParserTLS &tls)
{
  if (OB_NOT_NULL(tls.parser_)) {
    tls.parser_->~ObBEngFTParser();
    if (OB_NOT_NULL(tls.alloc_)) {
      tls.alloc_->free(tls.parser_);
    }
    tls.parser_ = nullptr;
  }
  if (OB_NOT_NULL(tls.alloc_)) {
    OB_DELETE(ObArenaAllocator, lib::ObMemAttr("BengParserTLS"), tls.alloc_);
    tls.alloc_ = nullptr;
  }
  tls.cs_ = nullptr;
  tls.in_use_ = false;
}

int ob_beng_init_tls_parser(ObBengParserTLS &tls,
                            ObFTParserParam *param)
{
  int ret = OB_SUCCESS;
  ob_beng_destroy_tls_parser(tls);
  if (OB_ISNULL(tls.alloc_ = OB_NEW(common::ObArenaAllocator, lib::ObMemAttr("BengParserTLS")))) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
  } else if (OB_ISNULL(tls.parser_ = OB_NEWx(ObBEngFTParser, tls.alloc_, *tls.alloc_))) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
  } else if (OB_FAIL(tls.parser_->init(param))) {
  } else {
    tls.cs_ = param->cs_;
    tls.in_use_ = true;
  }
  if (OB_FAIL(ret)) {
    ob_beng_destroy_tls_parser(tls);
  }
  return ret;
}
} // namespace

int ObBasicEnglishFTParserDesc::segment(
    ObFTParserParam *param,
    ObITokenIterator *&iter) const
{
  int ret = OB_SUCCESS;
  ObBEngFTParser *parser = nullptr;
  if (OB_ISNULL(param) || OB_ISNULL(param->fulltext_) || OB_UNLIKELY(!param->is_valid())) {
    ret = OB_INVALID_ARGUMENT;
  } else {
    ObBengParserTLS &tls = t_beng_parser_tls;
    if (OB_NOT_NULL(tls.parser_) && !tls.in_use_ && tls.cs_ == param->cs_) {
      if (OB_FAIL(tls.parser_->reuse(param))) {
        ob_beng_destroy_tls_parser(tls);
      } else {
        tls.in_use_ = true;
        iter = tls.parser_;
      }
    } else if (!tls.in_use_) {
      if (OB_FAIL(ob_beng_init_tls_parser(tls, param))) {
      } else {
        iter = tls.parser_;
      }
    }
    if (OB_SUCC(ret) && OB_ISNULL(iter)) {
      // nested segment() while the pooled parser is busy
      if (OB_ISNULL(parser = OB_NEWx(ObBEngFTParser, param->allocator_, *(param->allocator_)))) {
        ret = OB_ALLOCATE_MEMORY_FAILED;
      } else if (OB_FAIL(parser->init(param))) {
      } else {
        iter = parser;
      }
    }
  }

  if (OB_FAIL(ret)) {
    OB_DELETEx(ObBEngFTParser, param->allocator_, parser);
  }

  return ret;
}

void ObBasicEnglishFTParserDesc::free_token_iter(
    ObFTParserParam *param,
    ObITokenIterator *&iter) const
{
  if (OB_NOT_NULL(iter)) {
    ObBengParserTLS &tls = t_beng_parser_tls;
    if (iter == tls.parser_ && tls.in_use_) {
      tls.parser_->release();
      tls.in_use_ = false;
      iter = nullptr;
    } else {
      abort_unless(nullptr != param);
      abort_unless(nullptr != param->allocator_);
      iter->~ObITokenIterator();
      param->allocator_->free(iter);
    }
  }
}

int ObBasicEnglishFTParserDesc::get_add_word_flag(ObAddWordFlag &flag) const
{
  int ret = OB_SUCCESS;
  flag.set_min_max_word();
  flag.set_stop_word();
  flag.set_groupby_word();
  return ret;
}

} // end namespace storage
} // end namespace oceanbase
