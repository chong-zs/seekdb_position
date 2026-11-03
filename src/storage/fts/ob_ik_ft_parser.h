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

#ifndef _OCEANBASE_STORAGE_FTS_OB_IK_FT_PARSER_H_
#define _OCEANBASE_STORAGE_FTS_OB_IK_FT_PARSER_H_

#include "lib/allocator/ob_allocator.h"
#include "lib/allocator/page_arena.h"
#include "storage/fts/dict/ob_ft_dict.h"
#include "storage/fts/dict/ob_ft_dict_def.h"
#include "storage/fts/ik/ob_ik_arbitrator.h"
#include "storage/fts/ik/ob_ik_processor.h"
#include "data_plane/fts/ob_fts_parser.h"

#include <cstdint>
namespace oceanbase
{
namespace storage
{
class ObFTDictHub;

class ObIKFTParser final : public ObITokenIterator
{
public:
  ObIKFTParser(ObIAllocator &allocator, ObFTDictHub *hub)
      : allocator_(allocator),
        doc_alloc_(lib::ObMemAttr("IKDocAlloc")),
        is_inited_(false),
        coll_type_(ObCollationType::CS_TYPE_INVALID),
        is_smart_(true),
        ctx_(nullptr),
        hub_(hub),
        segmenter_cnt_(0),
        dict_main_(nullptr),
        dict_quan_(nullptr),
        dict_stop_(nullptr)
  {
    segmenters_[0] = nullptr;
    segmenters_[1] = nullptr;
    segmenters_[2] = nullptr;
    segmenters_[3] = nullptr;
  }

  virtual ~ObIKFTParser() { reset(); }

  int init(const ObFTParserParam &param);

  // Rebind the parser to a new document. Requires that init() succeeded with
  // the same collation and ik mode. Resets the tokenize context and every
  // processor's per-document state, so no per-call allocation is needed.
  int reuse(const ObFTParserParam &param);

  // Release per-document resources after one segment() round is fully
  // consumed, so that the parser can be put back into the thread-local pool.
  void release();

  int get_next_token(const char *&word,
                     int64_t &word_len,
                     int64_t &char_cnt,
                     int64_t &word_freq) override;

  VIRTUAL_TO_STRING_KV(K(is_inited_));

private:
  int produce();

  int process_next_batch();

  int process_one_char(TokenizeContext &ctx,
                       const char *ch,
                       const uint8_t char_len,
                       const ObFTCharUtil::CharType type);

private:
  int init_dict(const ObFTParserParam &param);

  int init_segmenter(const ObFTParserParam &param);

  int init_ctx(const ObFTParserParam &param);

  void reset();

private:
  static constexpr int SEGMENTER_CNT = 4;
  static constexpr int SEGMENT_LIMIT = 1000;
  ObIAllocator &allocator_;
  // dedicated arena for per-document list nodes (token_list_/result_list_);
  // reused (pages kept) between documents so the pooled parser never grows
  ObArenaAllocator doc_alloc_;
  bool is_inited_;

  ObCollationType coll_type_;
  bool is_smart_;
  TokenizeContext *ctx_;
  ObFTDictHub *hub_;
  // fixed array instead of ObList: avoids per-node allocation and iterator
  // overhead on the per-character hot path
  ObIIKProcessor *segmenters_[SEGMENTER_CNT];
  int64_t segmenter_cnt_;
  // reused across batches/documents instead of a stack object per batch
  ObIKArbitrator arb_;

  // Shared read-only dictionaries owned by ObFTDictHub; never freed here.
  const ObIFTDict *dict_main_;
  const ObIFTDict *dict_quan_;
  const ObIFTDict *dict_stop_;

  DISABLE_COPY_ASSIGN(ObIKFTParser);
};

class ObIKFTParserDesc final : public ObIFTParserDesc
{
public:
  ObIKFTParserDesc() {}
  virtual ~ObIKFTParserDesc() = default;
  virtual int segment(ObFTParserParam *param, ObITokenIterator *&iter) const override;
  virtual void free_token_iter(ObFTParserParam *param, ObITokenIterator *&iter) const override;
  virtual int get_add_word_flag(ObAddWordFlag &flag) const override;
};

} //  namespace storage
} //  namespace oceanbase

#endif // _OCEANBASE_STORAGE_FTS_OB_IK_FT_PARSER_H_
