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

#include "sql/engine/expr/ob_expr_tokenize.h"

#include "lib/alloc/alloc_struct.h"
#include "lib/allocator/page_arena.h"
#include "lib/charset/ob_charset.h"
#include "common/json_type/ob_json_base.h"
#include "common/json_type/ob_json_tree.h"
#include "lib/ob_errno.h"
#include "lib/oblog/ob_log_module.h"
#include "lib/string/ob_string.h"
#include "lib/utility/ob_macro_utils.h"
#include "object/ob_object.h"
#include "sql/resolver/ddl/ob_fts_index_builder_util.h"
#include "share/ob_json_access_utils.h"
#include "data_plane/fts/ob_fts_parser_helper.h"
#include "data_plane/fts/dict/ob_gen_dic_loader.h"
#include "data_plane/fts/ob_fts_parser_property.h"

#define USING_LOG_PREFIX SQL_ENG
#include "sql/engine/expr/ob_expr_json_func_helper.h" // file not self-contained, there're logs inside.

namespace oceanbase
{
namespace sql
{
ObExprTokenize::ObExprTokenize(common::ObIAllocator &alloc)
    : ObStringExprOperator(alloc,
                           T_FUN_TOKENIZE,
                           N_TOKENIZE,
                           MORE_THAN_ZERO,
                           VALID_FOR_GENERATED_COL)
{
}

ObExprTokenize::~ObExprTokenize() {}

// Thread-local tokenize context: keeps an initialized ObFTParseHelper and a
// reusable ObFTWordMap so that repeated tokenize() calls skip the per-call
// helper init (json property parsing) and hash map create/destroy.
namespace
{
struct TokenizeTls
{
  TokenizeTls()
      : alloc_(nullptr), helper_(nullptr), token_map_(nullptr),
        parser_name_(), properties_(), helper_inited_(false), in_use_(false)
  {}
  common::ObArenaAllocator *alloc_;
  storage::ObFTParseHelper *helper_;
  storage::ObFTWordMap *token_map_;
  // helper configuration, deep-copied into alloc_
  common::ObString parser_name_;
  common::ObString properties_;
  bool helper_inited_;
  bool in_use_;
};

thread_local TokenizeTls t_tokenize_tls;

// lazily allocate the thread-local context; returns false when the pooled
// context is unusable (alloc failure or nested tokenize) and the caller must
// fall back to the one-shot path
bool acquire_tokenize_tls(TokenizeTls *&tls)
{
  using storage::ObFTWordMap;
  bool acquired = false;
  tls = &t_tokenize_tls;
  if (OB_NOT_NULL(tls->alloc_) && !tls->in_use_) {
    acquired = true;
  } else if (OB_ISNULL(tls->alloc_)) {
    common::ObArenaAllocator *alloc = nullptr;
    storage::ObFTParseHelper *helper = nullptr;
    storage::ObFTWordMap *token_map = nullptr;
    // helper/token_map objects must NOT live in alloc_: alloc_ is reused after
    // every tokenize() call and its pages get overwritten by per-call data.
    if (OB_ISNULL(alloc = OB_NEW(common::ObArenaAllocator, lib::ObMemAttr("TokenizeTLS")))) {
    } else if (OB_ISNULL(helper = OB_NEW(storage::ObFTParseHelper, lib::ObMemAttr("TokenizeTLS")))) {
    } else if (OB_ISNULL(token_map = OB_NEW(storage::ObFTWordMap, lib::ObMemAttr("TokenizeTLS")))) {
    } else {
      tls->alloc_ = alloc;
      tls->helper_ = helper;
      tls->token_map_ = token_map;
      tls->helper_inited_ = false;
      tls->in_use_ = false;
      acquired = true;
    }
    if (OB_ISNULL(tls->alloc_)) {
      if (OB_NOT_NULL(helper)) { OB_DELETE(ObFTParseHelper, lib::ObMemAttr("TokenizeTLS"), helper); }
      if (OB_NOT_NULL(token_map)) { OB_DELETE(ObFTWordMap, lib::ObMemAttr("TokenizeTLS"), token_map); }
      if (OB_NOT_NULL(alloc)) { OB_DELETE(ObArenaAllocator, lib::ObMemAttr("TokenizeTLS"), alloc); }
      acquired = false;
    }
  }
  return acquired;
}

void release_tokenize_tls()
{
  TokenizeTls &tls = t_tokenize_tls;
  if (OB_NOT_NULL(tls.alloc_)) {
    // keep pages allocated: no page-fault cycle on the next tokenize()
    tls.alloc_->reuse();
  }
  tls.in_use_ = false;
}
} // namespace

int ObExprTokenize::eval_tokenize(const ObExpr &expr, ObEvalCtx &ctx, ObDatum &expr_datum)
{
  int ret = OB_SUCCESS;

  ObEvalCtx::TempAllocGuard tmp_alloc_g(ctx);
  common::ObArenaAllocator &temp_allocator = tmp_alloc_g.get_allocator();

  ObIJsonBase *json_result = nullptr;
  TokenizeParam param;
  bool pooled_used = false;

  // check param num, which is checked in ObExprOperator::calc_result_typeN.
  if (OB_UNLIKELY(expr.arg_cnt_ < 1 || expr.arg_cnt_ > 3)) {
    ret = OB_INVALID_ARGUMENT;
  } else if (OB_FAIL(parse_param(expr, ctx, temp_allocator, param))) {
  } else if (OB_FAIL(tokenize_fulltext(param, param.output_mode_, temp_allocator,
                                       json_result, pooled_used))) {
  } else if (OB_FAIL(ObJsonExprHelper::pack_json_res(expr,
                                                     ctx,
                                                     temp_allocator,
                                                     json_result,
                                                     expr_datum))) {
  }

  if (pooled_used) {
    // json result has been packed; per-call memory in the pooled arena can be
    // reclaimed now (pages are kept by release_tokenize_tls)
    release_tokenize_tls();
  }

  return ret;
}

int ObExprTokenize::tokenize_fulltext(const TokenizeParam &param,
                                      TokenizeParam::OUTPUT_MODE mode,
                                      common::ObIAllocator &allocator,
                                      ObIJsonBase *&result,
                                      bool &pooled_used)
{
  int ret = OB_SUCCESS;
  const int64_t ft_word_bkt_cnt = MIN(MAX(param.fulltext_.length() / 2, 2), 997);
  int64_t doc_len = 0;

  if (TokenizeParam::OUTPUT_MODE::DEFAULT != mode && TokenizeParam::OUTPUT_MODE::ALL != mode) {
    ret = OB_INVALID_ARGUMENT;
  } else {
    TokenizeTls *tls = nullptr;
    if (acquire_tokenize_tls(tls)) {
      // pooled path: re-init helper only when the parser configuration changed
      if (!tls->helper_inited_
          || tls->parser_name_ != param.parser_name_
          || tls->properties_ != param.properties_) {
        common::ObString name_copy;
        common::ObString props_copy;
        tls->helper_->reset();
        tls->helper_inited_ = false;
        if (OB_FAIL(ob_write_string(*tls->alloc_, param.parser_name_, name_copy))) {
        } else if (OB_FAIL(ob_write_string(*tls->alloc_, param.properties_, props_copy))) {
        } else if (OB_FAIL(tls->helper_->init(tls->alloc_, name_copy, props_copy))) {
          LOG_WARN("Failed to init pooled tokenize helper", K(ret));
        } else {
          tls->parser_name_ = name_copy;
          tls->properties_ = props_copy;
          tls->helper_inited_ = true;
        }
      }
      if (OB_SUCC(ret)) {
        if (OB_ISNULL(tls->token_map_)) {
        } else if (!tls->token_map_->created()
                   || ft_word_bkt_cnt != tls->token_map_->bucket_count()) {
          // bucket count must match the one-shot path exactly: the output
          // order of tokens depends on the hash-bucket layout
          tls->token_map_->destroy();
          if (OB_FAIL(tls->token_map_->create(ft_word_bkt_cnt, common::ObMemAttr("FTWordMap")))) {
            LOG_WARN("Failed to create pooled token map", K(ret));
          }
        }
        if (OB_SUCC(ret)) {
          // clear leftovers of the previous call (segment() reuses the map as
          // well, but an empty document skips segment() entirely)
          if (OB_FAIL(tls->token_map_->reuse())) {
            LOG_WARN("Failed to reuse pooled token map", K(ret));
          }
        }
      }
      if (OB_SUCC(ret)) {
        tls->in_use_ = true;
        pooled_used = true;
        if ((0 != param.fulltext_.length())
            && OB_FAIL(tls->helper_->segment(
                   param.meta_,
                   param.fulltext_.ptr(),
                   param.fulltext_.length(),
                   doc_len,
                   *tls->token_map_))) {
        } else {
          switch (param.output_mode_) {
          case TokenizeParam::OUTPUT_MODE::DEFAULT: {
            if (OB_FAIL(tls->helper_->make_token_array_json(*tls->token_map_, result))) {
            }
            break;
          }
          case TokenizeParam::OUTPUT_MODE::ALL: {
            if (OB_FAIL(tls->helper_->make_detail_json(*tls->token_map_, doc_len, result))) {
            }
            break;
          }
          default:
            ret = OB_INVALID_ARGUMENT;
          }
        }
        if (OB_FAIL(ret)) {
          // release immediately on failure; eval_tokenize only releases on success
          release_tokenize_tls();
          pooled_used = false;
        }
      }
    } else {
      // one-shot path: same behavior as before pooling
      storage::ObFTParseHelper tokenize_helper;
      storage::ObFTWordMap token_map;
      if (OB_FAIL(tokenize_helper.init(&allocator, param.parser_name_, param.properties_))) {
      } else if (OB_FAIL(token_map.create(ft_word_bkt_cnt, common::ObMemAttr("FTWordMap")))) {
      } else if ((0 != param.fulltext_.length())
                 && OB_FAIL(tokenize_helper.segment(
                        param.meta_,
                        param.fulltext_.ptr(),
                        param.fulltext_.length(),
                        doc_len,
                        token_map))) {
      } else {
        switch (param.output_mode_) {
        case TokenizeParam::OUTPUT_MODE::DEFAULT: {
          if (OB_FAIL(tokenize_helper.make_token_array_json(token_map, result))) {
          }
          break;
        }
        case TokenizeParam::OUTPUT_MODE::ALL: {
          if (OB_FAIL(tokenize_helper.make_detail_json(token_map, doc_len, result))) {
          }
          break;
        }
        default:
          ret = OB_INVALID_ARGUMENT;
        }
      }
    }
  }
  return ret;
}

ObExprTokenize::TokenizeParam ::TokenizeParam()
  : allocator_(ObMemAttr("TokenizeParam")),
    parser_name_(ObString(OB_DEFAULT_FULLTEXT_PARSER_NAME)),
    meta_(),
    fulltext_(),
    output_mode_(OUTPUT_MODE::DEFAULT)
{
}

int ObExprTokenize::TokenizeParam::parse_json_param(const ObIJsonBase *obj)
{
  int ret = OB_SUCCESS;
  ObString str;
  ObIJsonBase *val;

  if (OB_UNLIKELY(nullptr == obj)) {
    ret = OB_INVALID_ARGUMENT;
  } else if (ObJsonNodeType::J_OBJECT != obj->json_type()) {
    ret = OB_INVALID_ARGUMENT;
  } else if (obj->element_count() == 0) {
    // no data
  } else if (OB_FAIL(obj->get_object_value(0, str, val))) {
  } else if (0 == str.case_compare(CASE_INDICATOR_STR)) {
    if (ObJsonNodeType::J_STRING != val->json_type()) {
      ret = OB_INVALID_ARGUMENT;
    } else if (0 == ObString(val->get_data_length(), val->get_data()).case_compare("UPPER")) {
    } else if (0 == ObString(val->get_data_length(), val->get_data()).case_compare("LOWER")) {
    } else {
      ret = OB_INVALID_ARGUMENT;
    }
    ret = OB_NOT_SUPPORTED;
    LOG_USER_ERROR(OB_NOT_SUPPORTED, "case indentifier");
  } else if (0 == str.case_compare(OUTPUT_MODE_STR)) {
    if (ObJsonNodeType::J_STRING != val->json_type()) {
      ret = OB_INVALID_ARGUMENT;
      LOG_USER_ERROR(OB_INVALID_ARGUMENT, "output mode should be string default or all");
    } else if (0 == ObString(val->get_data_length(), val->get_data()).case_compare("DEFAULT")) {
      output_mode_ = DEFAULT;
    } else if (0 == ObString(val->get_data_length(), val->get_data()).case_compare("ALL")) {
      output_mode_ = ALL;
    } else {
      ret = OB_INVALID_ARGUMENT;
      LOG_USER_ERROR(OB_INVALID_ARGUMENT, "output mode should be string default or all");
    }
  } else if (0 == str.case_compare(STOPWORDS_LIST_STR)) {
    ret = OB_NOT_SUPPORTED;
    LOG_USER_ERROR(OB_NOT_SUPPORTED, "stopwords");
  } else if (0 == str.case_compare(ADDITIONAL_ARGS_STR)) {
    if (ObJsonNodeType::J_ARRAY != val->json_type()) {
      ret = OB_INVALID_ARGUMENT;
      LOG_USER_ERROR(OB_INVALID_ARGUMENT, "parser arguments");
    } else {
      ObString json_str;
      if (OB_FAIL(storage::ObFTParserJsonProps::tokenize_array_to_props_json(allocator_, val, json_str))) {
        ObSqlString message;
        message.append_fmt("format in %s form", ADDITIONAL_ARGS_STR);
        LOG_USER_ERROR(OB_INVALID_ARGUMENT, message.ptr());
      } else {
        properties_ = json_str;
      }
    }
  } else {
    ret = OB_INVALID_ARGUMENT;
    ObSqlString message;
    message.append_fmt("config: %s", str.ptr());
    LOG_USER_ERROR(OB_INVALID_ARGUMENT, message.ptr());
  }
  return ret;
}

int ObExprTokenize::parse_param(const ObExpr &expr,
                                ObEvalCtx &ctx,
                                common::ObArenaAllocator &allocator,
                                TokenizeParam &param)
{
  int ret = OB_SUCCESS;

  ObDatum *parser_params_datum;
  ObString raw_parser_name = ObString::make_string(OB_DEFAULT_FULLTEXT_PARSER_NAME);

  ObEvalCtx::TempAllocGuard tmp_alloc_g(ctx);

  MultimodeAlloctor temp_allocator(tmp_alloc_g.get_allocator());

  if (OB_UNLIKELY(expr.arg_cnt_ < 1 || expr.arg_cnt_ > 3)) {
    ret = OB_INVALID_ARGUMENT;
  } else if (OB_FAIL(parse_fulltext(expr, ctx, param))) {
  } else if (OB_FAIL(parse_parser_name(expr, ctx, param))) {
  } else if (OB_FAIL(parse_parser_properties(expr, ctx, temp_allocator, param))) {
  } else if (OB_FAIL(param.reform_parser_properties(param.properties_))) {
  } else if (OB_FAIL(param.try_load_dictionary_for_ik())) {
  }
  return ret;
}

int ObExprTokenize::construct_ft_parser_inner_name(const ObString &input_str, TokenizeParam &param)
{
  int ret = OB_SUCCESS;
  storage::ObFTParser parser;

  char *parser_name_buf = nullptr;
  if (OB_ISNULL(parser_name_buf
                = static_cast<char *>(param.allocator_.alloc(storage::OB_FT_PARSER_NAME_LENGTH)))) {
    ret = OB_ALLOCATE_MEMORY_FAILED;
  } else if (OB_FAIL(parser.init(input_str))) {
  } else if (OB_FAIL(parser.serialize_to_str(parser_name_buf, storage::OB_FT_PARSER_NAME_LENGTH))) {
  } else {
    param.parser_name_ = ObString::make_string(parser_name_buf);
  }
  return ret;
}

int ObExprTokenize::calc_result_typeN(ObExprResType &type,
                                      ObExprResType *types,
                                      int64_t param_num,
                                      common::ObExprTypeCtx &type_ctx) const
{
  int ret = OB_SUCCESS;

  if (OB_UNLIKELY(param_num < 1 || param_num > 3)) {
    ret = OB_ERR_PARAM_SIZE;
    ObString expr_name(N_TOKENIZE);
    LOG_USER_ERROR(OB_ERR_PARAM_SIZE, expr_name.length(), expr_name.ptr());
  } else {
    // just okay
  }

  ObLength length = ObAccuracy::DDL_DEFAULT_ACCURACY[ObJsonType].get_length();

  if (OB_SUCC(ret)) {
    // set res type
    type.set_json();
    type.set_length(length); // keep consistent with other json expr, maybe calc it later.

    // param type set, skip charset after first param
    for (int64_t i = 1; OB_SUCC(ret) && i < param_num; ++i) {
      if (ob_is_string_type(types[i].get_type())) {
        if (types[i].get_charset_type() != CHARSET_UTF8MB4) {
          types[i].set_calc_collation_type(CS_TYPE_UTF8MB4_BIN);
        }
      }
    }

    // handle param
    if (param_num >= 2) {
      types[1].set_varchar();
    }

    if (param_num >= 3) {
      if (OB_FAIL(ObJsonExprHelper::is_valid_for_json(types, 2, N_TOKENIZE))) {
      }
    }
  }

  return ret;
}

int ObExprTokenize::cg_expr(ObExprCGCtx &op_cg_ctx,
                            const ObRawExpr &raw_expr,
                            ObExpr &rt_expr) const
{
  int ret = OB_SUCCESS;
  CK((rt_expr.arg_cnt_ >= 1 && rt_expr.arg_cnt_ <= 3));
  if (OB_SUCC(ret)) {
    // do register
    rt_expr.eval_func_ = eval_tokenize;
  }
  return ret;
}

int ObExprTokenize::parse_fulltext(const ObExpr &expr, ObEvalCtx &ctx, TokenizeParam &param)
{
  int ret = OB_SUCCESS;

  ObDatum *fulltext_datum;

  if (OB_FAIL(expr.args_[0]->eval(ctx, fulltext_datum))) {
  } else {
    if (fulltext_datum->is_null()) {
      // do nothing, return empty result
      param.fulltext_ = ObString::make_empty_string();
    } else {
      param.fulltext_ = fulltext_datum->get_string();
    }
    param.meta_.set_varchar(); // as we hardcoded in fts_index
    param.meta_.set_collation_type(expr.args_[0]->obj_meta_.get_collation_type());
  }
  return ret;
}

// Thread-local single-slot cache for the parser inner name: tokenize() is
// typically called repeatedly with the same literal parser name, and building
// the inner name costs an allocation plus serialize each time.
namespace
{
struct InnerNameTls
{
  InnerNameTls() : alloc_(nullptr), input_(), inner_() {}
  common::ObArenaAllocator *alloc_;
  common::ObString input_;
  common::ObString inner_;
};
thread_local InnerNameTls t_inner_name_tls;

// Cache for reform_parser_properties results, keyed by (parser name, input
// properties).
struct ReformTls
{
  ReformTls() : alloc_(nullptr), parser_name_(), input_(), output_() {}
  common::ObArenaAllocator *alloc_;
  common::ObString parser_name_;
  common::ObString input_;
  common::ObString output_;
};
thread_local ReformTls t_reform_tls;
} // namespace

int ObExprTokenize::parse_parser_name(const ObExpr &expr, ObEvalCtx &ctx, TokenizeParam &param)
{
  int ret = OB_SUCCESS;
  ObDatum *parser_datum = nullptr;
  ObString raw_parser_name;

  if (expr.arg_cnt_ < 2) {
    raw_parser_name = ObString::make_string(OB_DEFAULT_FULLTEXT_PARSER_NAME);
  } else if (OB_FAIL(expr.args_[1]->eval(ctx, parser_datum))) {
  } else {
    if (parser_datum->is_null()) {
      raw_parser_name = ObString::make_string(OB_DEFAULT_FULLTEXT_PARSER_NAME);
    } else {
      ObString name = parser_datum->get_string();
      raw_parser_name = name.trim();
    }
  }

  if (OB_FAIL(ret)) {
    // already logged
  } else {
    InnerNameTls &tls = t_inner_name_tls;
    if (OB_NOT_NULL(tls.alloc_) && tls.input_ == raw_parser_name) {
      param.parser_name_ = tls.inner_;
    } else {
      if (OB_FAIL(construct_ft_parser_inner_name(raw_parser_name, param))) {
      } else if (OB_ISNULL(tls.alloc_)) {
        common::ObString input_copy;
        common::ObString inner_copy;
        common::ObArenaAllocator *alloc = nullptr;
        if (OB_ISNULL(alloc = OB_NEW(common::ObArenaAllocator, lib::ObMemAttr("TkInnerName")))) {
          // cache is best-effort; keep going without it
        } else if (OB_FAIL(ob_write_string(*alloc, raw_parser_name, input_copy))) {
          OB_DELETE(ObArenaAllocator, lib::ObMemAttr("TkInnerName"), alloc);
        } else if (OB_FAIL(ob_write_string(*alloc, param.parser_name_, inner_copy))) {
          OB_DELETE(ObArenaAllocator, lib::ObMemAttr("TkInnerName"), alloc);
        } else {
          tls.alloc_ = alloc;
          tls.input_ = input_copy;
          tls.inner_ = inner_copy;
        }
      } else {
        // cache exists but input changed: rewrite in place (arena keeps pages)
        common::ObString input_copy;
        common::ObString inner_copy;
        tls.alloc_->reuse();
        if (OB_FAIL(ob_write_string(*tls.alloc_, raw_parser_name, input_copy))) {
        } else if (OB_FAIL(ob_write_string(*tls.alloc_, param.parser_name_, inner_copy))) {
        } else {
          tls.input_ = input_copy;
          tls.inner_ = inner_copy;
        }
      }
    }
  }

  return ret;
}

int ObExprTokenize::parse_parser_properties(const ObExpr &expr,
                                            ObEvalCtx &ctx,
                                            MultimodeAlloctor &mm_alloc,
                                            TokenizeParam &param)
{
  int ret = OB_SUCCESS;
  ObIJsonBase *base = nullptr;

  if (expr.arg_cnt_ < 3) {
    // do nothing
  } else {
    bool is_null = false;
    if (OB_FAIL(ObJsonExprHelper::get_json_doc(expr, ctx, mm_alloc, 2, base, is_null))) {
    } else {
      if (ObJsonNodeType::J_ARRAY != base->json_type()) {
        ret = OB_INVALID_ARGUMENT;
        LOG_USER_ERROR(OB_INVALID_ARGUMENT, "parser args should be in an array.");
      } else {
        for (uint64_t i = 0; OB_SUCC(ret) && i < base->element_count(); ++i) {
          ObIJsonBase *node = nullptr;
          if (OB_FAIL(base->get_array_element(i, node))) {
          } else if (ObJsonNodeType::J_OBJECT != (node->json_type())) {
            ret = OB_INVALID_ARGUMENT;
          } else if (OB_FAIL(param.parse_json_param(node))) {
          }
        } // for
      }
    }
  }

  return ret;
}

int ObExprTokenize::TokenizeParam::reform_parser_properties(const ObString &properties)
{
  int ret = OB_SUCCESS;
  // The reform result only depends on (parser_name_, input properties), so a
  // thread-local single-slot cache skips the json init/parse/rebuild/print flow
  // on repeated tokenize() calls with the same arguments. Note that an empty
  // input is NOT an empty output: rebuild_props_for_ddl fills default configs.
  ReformTls &tls = t_reform_tls;
  if (OB_NOT_NULL(tls.alloc_) && tls.parser_name_ == parser_name_
      && tls.input_ == properties) {
    properties_ = tls.output_;
  } else {
    storage::ObFTParserJsonProps parser_properties;

    if (OB_FAIL(parser_properties.init())) {
    } else if (OB_FAIL(parser_properties.parse_from_valid_str(properties))) {
      LOG_USER_ERROR(OB_INVALID_ARGUMENT, "parser properties invalid.");
    } else if (OB_FAIL(parser_properties.rebuild_props_for_ddl(parser_name_,
                                                               ObCollationType::CS_TYPE_UTF8MB4_BIN,
                                                               true))) {
    } else if (OB_FAIL(parser_properties.to_format_json(allocator_, properties_))) {
    }

    if (OB_SUCC(ret)) {
      common::ObString name_copy;
      common::ObString input_copy;
      common::ObString output_copy;
      if (OB_ISNULL(tls.alloc_)) {
        common::ObArenaAllocator *alloc = nullptr;
        if (OB_ISNULL(alloc = OB_NEW(ObArenaAllocator, lib::ObMemAttr("TkReform")))) {
          // cache is best-effort
        } else if (OB_FAIL(ob_write_string(*alloc, parser_name_, name_copy))) {
          OB_DELETE(ObArenaAllocator, lib::ObMemAttr("TkReform"), alloc);
        } else if (OB_FAIL(ob_write_string(*alloc, properties, input_copy))) {
          OB_DELETE(ObArenaAllocator, lib::ObMemAttr("TkReform"), alloc);
        } else if (OB_FAIL(ob_write_string(*alloc, properties_, output_copy))) {
          OB_DELETE(ObArenaAllocator, lib::ObMemAttr("TkReform"), alloc);
        } else {
          tls.alloc_ = alloc;
          tls.parser_name_ = name_copy;
          tls.input_ = input_copy;
          tls.output_ = output_copy;
        }
      } else {
        tls.alloc_->reuse();
        if (OB_FAIL(ob_write_string(*tls.alloc_, parser_name_, name_copy))) {
        } else if (OB_FAIL(ob_write_string(*tls.alloc_, properties, input_copy))) {
        } else if (OB_FAIL(ob_write_string(*tls.alloc_, properties_, output_copy))) {
        } else {
          tls.parser_name_ = name_copy;
          tls.input_ = input_copy;
          tls.output_ = output_copy;
        }
      }
    }
  }

  return ret;
}

int ObExprTokenize::TokenizeParam::try_load_dictionary_for_ik()
{
  int ret = OB_SUCCESS;
  bool need_to_load_dic = false;
  const ObCharsetType charset_type = ObCharset::charset_type_by_coll(meta_.get_collation_type());
  if (storage::ObGenDicLoader::get_instance().is_dict_loaded(
          ObString::make_string(storage::ObFTSLiteral::PARSER_NAME_IK), charset_type)) {
    // fast path: the builtin dictionary has already been loaded in this
    // process; skip the loader-map lookup (write lock) and trans check
  } else if (OB_FAIL(share::ObFtsIndexBuilderUtil::check_need_to_load_dic(
          parser_name_, need_to_load_dic))) {
  } else if (need_to_load_dic) {
    storage::ObDicLoaderHandle dic_loader_handle;
    if (OB_FAIL(storage::ObGenDicLoader::get_instance().get_dic_loader(
                    ObString::make_string(storage::ObFTSLiteral::PARSER_NAME_IK), // currently only ik, use parser_name_ without version suffix
                    charset_type,
                    dic_loader_handle))) {
    } else if (OB_UNLIKELY(!dic_loader_handle.is_valid())) {
      ret = OB_ERR_UNEXPECTED;
    } else if (OB_FAIL(dic_loader_handle.get_loader()->try_load_dictionary_in_trans())) {
    } else {
      storage::ObGenDicLoader::get_instance().mark_dict_loaded(
          ObString::make_string(storage::ObFTSLiteral::PARSER_NAME_IK), charset_type);
    }
  }
  return ret;
}

} // namespace sql
} // namespace oceanbase
