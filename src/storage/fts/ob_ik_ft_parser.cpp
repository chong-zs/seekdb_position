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

#include "src/storage/fts/ob_ik_ft_parser.h"

#include "lib/allocator/page_arena.h"
#include "lib/charset/ob_charset.h"
#include "lib/ob_errno.h"
#include "lib/oblog/ob_log_module.h"
#include "lib/utility/ob_macro_utils.h"
#include "lib/utility/utility.h"
#include "data_plane/fts/ob_fts_struct.h"
#include "data_plane/fts/ob_fts_parser_helper.h"
#include "storage/fts/dict/ob_ft_dict.h"
#include "storage/fts/dict/ob_ft_dict_def.h"
#include "storage/fts/dict/ob_ft_dict_hub.h"
#include "storage/fts/dict/ob_ft_range_dict.h"
#include "storage/fts/ik/ob_ik_arbitrator.h"
#include "storage/fts/ik/ob_ik_cjk_processor.h"
#include "storage/fts/ik/ob_ik_letter_processor.h"
#include "storage/fts/ik/ob_ik_processor.h"
#include "storage/fts/ik/ob_ik_quantifier_processor.h"
#include "storage/fts/ik/ob_ik_surrogate_processor.h"

namespace oceanbase
{
namespace storage
{
int ObIKFTParser::init(const ObFTParserParam &param)
{
  int ret = OB_SUCCESS;

  if (IS_INIT) {
    ret = OB_INIT_TWICE;
  } else {
    coll_type_ = ObCollationType::CS_TYPE_INVALID;
    is_smart_ = (param.ik_param_.mode_ == ObFTIKParam::Mode::SMART);
    if (OB_ISNULL(param.cs_) || OB_ISNULL(param.cs_->name)) {
      ret = OB_INVALID_ARGUMENT;
    } else if (CS_TYPE_INVALID == (coll_type_ = ObCharset::collation_type(param.cs_->name))) {
      ret = OB_INVALID_ARGUMENT;
    } else if (OB_FAIL(init_dict(param))) {
    } else if (OB_FAIL(init_ctx(param))) {
    } else if (OB_FAIL(init_segmenter(param))) {
    }

    if (OB_FAIL(ret)) {
      reset();
    } else {
      is_inited_ = true;
    }
  }

  return ret;
}

int ObIKFTParser::reuse(const ObFTParserParam &param)
{
  int ret = OB_SUCCESS;
  const bool smart = (param.ik_param_.mode_ == ObFTIKParam::Mode::SMART);
  if (OB_UNLIKELY(!is_inited_)) {
    ret = OB_NOT_INIT;
  } else if (OB_UNLIKELY(smart != is_smart_)) {
    ret = OB_ERR_UNEXPECTED;
  } else if (OB_FAIL(ctx_->reinit(param.fulltext_, param.ft_length_))) {
    STORAGE_FTS_LOG(WARN, "Failed to reinit tokenize context", K(ret));
  } else {
    for (int64_t i = 0; i < segmenter_cnt_; ++i) {
      segmenters_[i]->reset_state();
    }
  }
  return ret;
}

void ObIKFTParser::release()
{
  if (OB_NOT_NULL(ctx_)) {
    ctx_->reset_resource();
  }
  arb_.destroy_for_reuse();
  // reclaim per-document list nodes; pages are kept so the next segment()
  // never triggers fresh page faults
  doc_alloc_.reuse();
}

int ObIKFTParser::get_next_token(const char *&word,
                                 int64_t &word_len,
                                 int64_t &char_cnt,
                                 int64_t &word_freq)
{
  int ret = OB_SUCCESS;
  const char *output_word;
  int64_t len;
  int64_t offset;
  int64_t cnt;

  if (!IS_INIT) {
    ret = OB_NOT_INIT;
  } else {
    bool accept_token = false;
    while (OB_SUCC(ret) && !accept_token) {
      if (OB_FAIL(produce())) {
      } else if (OB_FAIL(ctx_->get_next_token(output_word, len, offset, cnt))) {
        if (OB_ITER_END == ret) {
          // ok, end this iter
        } else {
        }
      } else {
        bool is_stop = false;
        // if (!OB_ISNULL(dict_stop_)
        //     && OB_FAIL(dict_stop_->match(ObString(len, output_word + offset), is_stop))) {
        //   LOG_WARN("Failed to match stopwords", K(ret));
        // } else
        if (!is_stop) {
          word = output_word + offset;
          word_len = len;
          char_cnt = cnt;
          word_freq = 1;
          accept_token = true;
        } else {
        }
      }
    }
  }

  return ret;
}

int ObIKFTParser::produce()
{
  int ret = OB_SUCCESS;
  // Loop until end or has data to output
  while (OB_SUCC(ret) && ctx_->result_list().empty() && !ctx_->iter_end()) {
    if (OB_FAIL(process_next_batch())) {
      if (OB_ITER_END == ret) {
        // ok
      } else {
      }
    }
  }
  if (OB_ITER_END == ret) {
    ret = OB_SUCCESS;
  }
  return ret;
}

int ObIKFTParser::process_one_char(TokenizeContext &ctx,
                                   const char *ch,
                                   const uint8_t char_len,
                                   const ObFTCharUtil::CharType type)
{
  int ret = OB_SUCCESS;
  // proces by char with all segmenters; the current char/type are already
  // known here, so call do_process directly instead of letting every
  // processor re-fetch them from the context (8 redundant calls per char)
  for (int64_t i = 0; OB_SUCC(ret) && i < segmenter_cnt_; ++i) {
    if (OB_FAIL(segmenters_[i]->do_process(ctx, ch, char_len, type))) {
    }
  }
  return ret;
}

int ObIKFTParser::process_next_batch()
{
  int ret = OB_SUCCESS;
  ctx_->reset_resource();

  // handle next segmenter
  bool do_seg = false;

  if (ctx_->iter_end()) {
    ret = OB_ITER_END;
  } else {
    while (OB_SUCC(ret) && !do_seg && !ctx_->iter_end()) {
      const char *ch;
      uint8_t char_len = 0;
      ObFTCharUtil::CharType type = ObFTCharUtil::CharType::USELESS;
      if (OB_FAIL(ctx_->current_char(ch, char_len))) {
      } else if (OB_FAIL(ctx_->current_char_type(type))) {
      } else if (OB_FAIL(process_one_char(*ctx_, ch, char_len, type))) {
      } else {
        // 1. check segmention
        if (ctx_->handle_size() > SEGMENT_LIMIT && type == ObFTCharUtil::CharType::USELESS) {
          do_seg = true;
        }

        // 2. move to next;
        if (OB_FAIL(ctx_->step_next())) {
          if (OB_ITER_END == ret) {
          } else {
          }
        }
      } // end of one batch
    }

    if (OB_SUCC(ret) || OB_ITER_END == ret) {
      if (OB_FAIL(arb_.process(*ctx_))) {
      } else if (OB_FAIL(arb_.output_result(*ctx_))) {
      }
    } else {
      // Already logged.
    }
  }

  return ret;
}

int ObIKFTParser::init_dict(const ObFTParserParam &param)
{
  int ret = OB_SUCCESS;

  if (OB_ISNULL(hub_)) {
    ret = OB_ERR_UNEXPECTED;
  } else {
    ObFTDictDesc main_dict_desc("main_dict",
                                ObFTDictType::DICT_IK_MAIN,
                                ObCharsetType::CHARSET_UTF8MB4,
                                ObCollationType::CS_TYPE_UTF8MB4_BIN);

    ObFTDictDesc quan_dict_desc("quan_dict",
                                ObFTDictType::DICT_IK_QUAN,
                                ObCharsetType::CHARSET_UTF8MB4,
                                ObCollationType::CS_TYPE_UTF8MB4_BIN);

    ObFTDictDesc stopword_dict_desc("stopword",
                                    ObFTDictType::DICT_IK_STOP,
                                    ObCharsetType::CHARSET_UTF8MB4,
                                    ObCollationType::CS_TYPE_UTF8MB4_BIN);

    // Builtin IK dictionaries are immutable (should_read_newest_table() is
    // always false), so fetch the process-wide shared read-only dictionaries
    // instead of rebuilding range-dict wrappers on every segment() call.
    if (OB_FAIL(hub_->get_shared_dict(main_dict_desc, dict_main_))) {
      STORAGE_FTS_LOG(WARN, "Failed to get shared main dict", K(ret));
    } else if (OB_FAIL(hub_->get_shared_dict(quan_dict_desc, dict_quan_))) {
      STORAGE_FTS_LOG(WARN, "Failed to get shared quantifier dict", K(ret));
    } else if (OB_FAIL(hub_->get_shared_dict(stopword_dict_desc, dict_stop_))) {
      STORAGE_FTS_LOG(WARN, "Failed to get shared stopword dict", K(ret));
    }
  }

  return ret;
}

int ObIKFTParser::init_ctx(const ObFTParserParam &param)
{
  int ret = OB_SUCCESS;

  if (coll_type_ == common::CS_TYPE_INVALID) {
    ret = OB_INVALID_ARGUMENT;
  } else if (OB_ISNULL(ctx_ = OB_NEWx(TokenizeContext,
                                      &allocator_,
                                      coll_type_,
                                      doc_alloc_,
                                      param.fulltext_,
                                      param.ft_length_,
                                      is_smart_))) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
  } else if (OB_FAIL(ctx_->init())) {
  }
  if (OB_FAIL(ret)) {
    OB_DELETEx(TokenizeContext, &allocator_, ctx_);
  }
  return ret;
}

int ObIKFTParser::init_segmenter(const ObFTParserParam &param)
{
  int ret = OB_SUCCESS;
  // do have an order
  ObIKLetterProcessor *letter_seg = nullptr;
  ObIKQuantifierProcessor *cnqsg = nullptr;
  ObIKCJKProcessor *cjksg = nullptr;
  ObIKSurrogateProcessor *surrogate_seg = nullptr;
  if (OB_ISNULL(letter_seg = OB_NEWx(ObIKLetterProcessor, &allocator_))) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
  } else if (OB_ISNULL(dict_quan_)) {
    ret = OB_ERR_UNEXPECTED;
  } else if (OB_ISNULL(cnqsg = OB_NEWx(ObIKQuantifierProcessor, &allocator_, *dict_quan_, allocator_))) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
  } else if (OB_ISNULL(dict_main_)) {
    ret = OB_ERR_UNEXPECTED;
  } else if (OB_ISNULL(cjksg = OB_NEWx(ObIKCJKProcessor, &allocator_, *dict_main_, allocator_))) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
  } else if (OB_ISNULL(surrogate_seg = OB_NEWx(ObIKSurrogateProcessor, &allocator_))) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
  } else {
    // push back by order, quantifier is before cjk
    segmenters_[0] = letter_seg;
    segmenters_[1] = cnqsg;
    segmenters_[2] = cjksg;
    segmenters_[3] = surrogate_seg;
    segmenter_cnt_ = SEGMENTER_CNT;
  }

  if (OB_FAIL(ret)) {
    OB_DELETEx(ObIKLetterProcessor, &allocator_, letter_seg);
    OB_DELETEx(ObIKQuantifierProcessor, &allocator_, cnqsg);
    OB_DELETEx(ObIKCJKProcessor, &allocator_, cjksg);
    OB_DELETEx(ObIKSurrogateProcessor, &allocator_, surrogate_seg);
  }
  return ret;
}

void ObIKFTParser::reset()
{
  if (!OB_ISNULL(ctx_)) {
    ctx_->~TokenizeContext();
    allocator_.free(ctx_);
    ctx_ = nullptr;
  }

  for (int64_t i = 0; i < segmenter_cnt_ && i < SEGMENTER_CNT; ++i) {
    if (!OB_ISNULL(segmenters_[i])) {
      segmenters_[i]->~ObIIKProcessor();
      allocator_.free(segmenters_[i]);
      segmenters_[i] = nullptr;
    }
  }
  segmenter_cnt_ = 0;

  // shared dictionaries are owned by ObFTDictHub, only clear the references
  dict_main_ = nullptr;
  dict_quan_ = nullptr;
  dict_stop_ = nullptr;

  arb_.destroy_for_reuse();

  is_inited_ = false;
}

////////////////////////////////////////////////////////////////////////////////
// Thread-local parser pool.
//
// One segment() call used to allocate a parser, three dictionaries, a tokenize
// context, four processors and an arbitrator, and free all of them right after
// the call. Build (per row/column), TOKENIZE pressure and every MATCH query
// pay this fixed cost repeatedly. The pool keeps one initialized parser per
// thread, bound to (collation, ik mode), and rebinds it to each new document.
namespace
{
struct ObIKParserTLS
{
  ObIKParserTLS()
      : alloc_(nullptr), parser_(nullptr),
        cs_(nullptr), smart_(true), in_use_(false)
  {}
  ObArenaAllocator *alloc_;
  ObIKFTParser *parser_;
  // charset info pointer is a stable per-collation singleton, so comparing
  // pointers is an O(1) equivalent of comparing collation names
  const ObCharsetInfo *cs_;
  bool smart_;
  bool in_use_;
};

thread_local ObIKParserTLS t_ik_parser_tls;

void ob_ik_destroy_tls_parser(ObIKParserTLS &tls)
{
  if (OB_NOT_NULL(tls.parser_)) {
    tls.parser_->~ObIKFTParser();
    if (OB_NOT_NULL(tls.alloc_)) {
      tls.alloc_->free(tls.parser_);
    }
    tls.parser_ = nullptr;
  }
  if (OB_NOT_NULL(tls.alloc_)) {
    OB_DELETE(ObArenaAllocator, lib::ObMemAttr("IKParserTLS"), tls.alloc_);
    tls.alloc_ = nullptr;
  }
  tls.cs_ = nullptr;
  tls.smart_ = true;
  tls.in_use_ = false;
}

int ob_ik_init_tls_parser(ObIKParserTLS &tls,
                          ObFTDictHub *hub,
                          const ObFTParserParam &param,
                          const bool smart)
{
  int ret = OB_SUCCESS;
  ob_ik_destroy_tls_parser(tls);
  if (OB_ISNULL(tls.alloc_ = OB_NEW(ObArenaAllocator, lib::ObMemAttr("IKParserTLS")))) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
  } else if (OB_ISNULL(tls.parser_ = OB_NEWx(ObIKFTParser, tls.alloc_, *tls.alloc_, hub))) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
  } else if (OB_FAIL(tls.parser_->init(param))) {
    STORAGE_FTS_LOG(WARN, "Failed to init pooled ik parser", K(ret));
  } else {
    tls.cs_ = param.cs_;
    tls.smart_ = smart;
    tls.in_use_ = true;
  }
  if (OB_FAIL(ret)) {
    ob_ik_destroy_tls_parser(tls);
  }
  return ret;
}
} // namespace

int ObIKFTParserDesc::segment(ObFTParserParam *param, ObITokenIterator *&iter) const
{
  int ret = OB_SUCCESS;
  ObIKFTParser *parser = nullptr;
  ObFTDictHub *hub = nullptr;
  if (OB_ISNULL(param) || OB_UNLIKELY(!param->is_valid())) {
    ret = OB_INVALID_ARGUMENT;
  } else if (OB_FAIL(ObFTParseData::instance().get_dict_hub(hub))) {
  } else if (OB_ISNULL(param->cs_) || OB_ISNULL(param->cs_->name)) {
    ret = OB_INVALID_ARGUMENT;
  } else {
    const bool smart = (param->ik_param_.mode_ == ObFTIKParam::Mode::SMART);
    ObIKParserTLS &tls = t_ik_parser_tls;
    if (OB_NOT_NULL(tls.parser_) && !tls.in_use_
        && tls.cs_ == param->cs_ && tls.smart_ == smart) {
      // fast path: rebind the pooled parser to the new document
      if (OB_FAIL(tls.parser_->reuse(*param))) {
        STORAGE_FTS_LOG(WARN, "Failed to reuse pooled ik parser", K(ret));
        ob_ik_destroy_tls_parser(tls);
      } else {
        tls.in_use_ = true;
        iter = tls.parser_;
      }
    } else if (!tls.in_use_) {
      // pool empty or config mismatch: (re)build the pooled parser and use it
      // for this call directly
      if (OB_FAIL(ob_ik_init_tls_parser(tls, hub, *param, smart))) {
      } else {
        iter = tls.parser_;
      }
    }
    if (OB_SUCC(ret) && OB_ISNULL(iter)) {
      // nested segment() while the pooled parser is busy: fall back to a
      // one-shot parser allocated from the caller's allocator
      if (OB_ISNULL(parser = OB_NEWx(ObIKFTParser, param->allocator_, *(param->allocator_), hub))) {
        ret = OB_ALLOCATE_MEMORY_FAILED;
      } else if (OB_FAIL(parser->init(*param))) {
      } else {
        iter = parser;
      }
    }
  }

  if (OB_FAIL(ret)) {
    OB_DELETEx(ObIKFTParser, param->allocator_, parser);
  }

  return ret;
}

void ObIKFTParserDesc::free_token_iter(ObFTParserParam *param,
                                       ObITokenIterator *&iter) const
{
  ObIKParserTLS &tls = t_ik_parser_tls;
  if (OB_NOT_NULL(iter) && iter == tls.parser_ && tls.in_use_) {
    // return the pooled parser; keep it initialized for the next segment()
    tls.parser_->release();
    tls.in_use_ = false;
    iter = nullptr;
  } else {
    iter->~ObITokenIterator();
    param->allocator_->free(iter);
  }
}


int ObIKFTParserDesc::get_add_word_flag(ObAddWordFlag &flag) const
{
  int ret = OB_SUCCESS;
  flag.set_casedown();
  flag.set_groupby_word();
  return ret;
}

} //  namespace storage
} //  namespace oceanbase
