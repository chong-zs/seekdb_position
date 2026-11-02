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

#define USING_LOG_PREFIX STORAGE

#include "ob_sparse_taat_iter.h"

namespace oceanbase
{
namespace storage
{

ObSRTaaTIterImpl::ObSRTaaTIterImpl()
  : ObISparseRetrievalMergeIter(),
    iter_allocator_(nullptr),
    iter_param_(nullptr),
    dim_iter_(nullptr),
    partition_cnt_(0),
    datum_stores_(nullptr),
    datum_store_iters_(nullptr),
    skips_(nullptr),
    hash_maps_(nullptr),
    cur_map_iter_(nullptr),
    cur_map_idx_(-1),
    next_clear_map_idx_(0),
    cache_first_id_(),
    are_chunk_stores_inited_(false),
    are_chunk_stores_filled_(false),
    set_datum_func_(nullptr)
{
}

int ObSRTaaTIterImpl::init(
    ObSparseRetrievalMergeParam &iter_param,
    ObISparseRetrievalDimIter &dim_iter,
    ObIAllocator &iter_allocator)
{
  int ret = OB_SUCCESS;
  if (IS_INIT) {
    ret = OB_INIT_TWICE;
  } else if (OB_UNLIKELY(iter_param.max_batch_size_ <= 0)) {
    ret = OB_ERR_UNEXPECTED;
  } else {
    iter_allocator_ = &iter_allocator;
    iter_param_ = &iter_param;
    dim_iter_ = &dim_iter;
    input_row_cnt_ = 0;
    output_row_cnt_ = 0;
    if (iter_param_->id_proj_expr_->datum_meta_.type_ == common::ObUInt64Type) {
      set_datum_func_ = ObISparseRetrievalMergeIter::set_datum_int;
    } else {
      set_datum_func_ = ObISparseRetrievalMergeIter::set_datum_shallow;
    }
    is_inited_ = true;
  }
  return ret;
}

void ObSRTaaTIterImpl::reset()
{
  ObSRTaaTIterImpl::reuse();
  partition_cnt_ = 0;
  is_inited_ = false;
}

void ObSRTaaTIterImpl::reuse(const bool switch_tablet)
{
  if (nullptr != hash_maps_) {
    for (int64_t i = 0; i < partition_cnt_; ++i) {
      hash_maps_[i]->destroy();
    }
    hash_maps_ = nullptr;
  }
  if (nullptr != datum_stores_) {
    for (int64_t i = 0; i < partition_cnt_; ++i) {
      query::reset_spill_row_store(datum_stores_[i]);
    }
    datum_stores_ = nullptr;
  }
  if (nullptr != datum_store_iters_) {
    for (int64_t i = 0; i < partition_cnt_; ++i) {
      query::reset_spill_row_store_iterator(datum_store_iters_[i]);
    }
    datum_store_iters_ = nullptr;
  }
  skips_ = nullptr;
  cur_map_iter_ = nullptr;
  cur_map_idx_ = -1;
  next_clear_map_idx_ = 0;
  cache_first_id_.reset();
  are_chunk_stores_inited_ = false;
  are_chunk_stores_filled_ = false;
  input_row_cnt_ = 0;
  output_row_cnt_ = 0;
}

int ObSRTaaTIterImpl::get_next_row()
{
  int ret = OB_SUCCESS;
  int64_t count = 0;
  if (OB_FAIL(get_next_rows(1, count))) {
    if (OB_UNLIKELY(OB_ITER_END != ret)) {
    } else if (OB_UNLIKELY(count != 0)) {
      ret = OB_ERR_UNEXPECTED;
    }
  } else if (OB_UNLIKELY(count != 1)) {
    ret = OB_ERR_UNEXPECTED;
  }
  return ret;
}

int ObSRTaaTIterImpl::get_next_rows(const int64_t capacity, int64_t &count)
{
  int ret = OB_SUCCESS;
  if (IS_NOT_INIT) {
    ret = OB_NOT_INIT;
  } else if (OB_UNLIKELY(0 == capacity)) {
    count = 0;
  } else if (iter_param_->limit_param_->is_valid() && output_row_cnt_ >= iter_param_->limit_param_->limit_) {
    ret = OB_ITER_END;
  } else if (OB_FAIL(pre_process())) {
    if (OB_UNLIKELY(OB_ITER_END != ret)) {
    } else {
      count = 0;
    }
  } else if (OB_UNLIKELY(0 == partition_cnt_)) {
    ret = OB_ITER_END;
  } else if (!are_chunk_stores_inited_ && OB_FAIL(init_chunk_stores())) {
  } else if (!are_chunk_stores_filled_ && OB_FAIL(fill_chunk_stores())) {
  } else if (cur_map_idx_ > partition_cnt_) {
    ret = OB_ERR_UNEXPECTED;
  } else {
    if (cur_map_idx_ == partition_cnt_) {
      ret = OB_ITER_END;
    }
    while (next_clear_map_idx_ < cur_map_idx_) {
      hash_maps_[next_clear_map_idx_++]->clear();
    }
    count = 0;
    const int64_t real_capacity = MIN(capacity, iter_param_->max_batch_size_);
    while (OB_SUCC(ret) && count < real_capacity) {
      if (-1 != cur_map_idx_ && nullptr != cur_map_iter_
          && *cur_map_iter_ != hash_maps_[cur_map_idx_]->end()) {
        if (OB_FAIL(project_results(real_capacity, count))) {
        }
      } else if (OB_FAIL(load_next_hash_map())) {
        if (OB_ITER_END != ret) {
        }
      }
    }

    if ((OB_SUCC(ret) || OB_ITER_END == ret) && count > 0) {
      ObEvalCtx *eval_ctx = iter_param_->eval_ctx_;
      ObDatum &id_datum = iter_param_->id_proj_expr_->locate_expr_datum(*eval_ctx, 0);
      set_datum_func_(id_datum, cache_first_id_);
    }
  }
  return ret;
}

int ObSRTaaTIterImpl::pre_process()
{
  return OB_NOT_IMPLEMENT;
}

int ObSRTaaTIterImpl::init_chunk_stores()
{
  int ret = OB_SUCCESS;
  if (OB_UNLIKELY(are_chunk_stores_inited_)) {
    ret = OB_ERR_UNEXPECTED;
  } else if (OB_UNLIKELY(partition_cnt_ <= 0)) {
    ret = OB_ERR_UNEXPECTED;
  } else {
    // Direct-aggregation mode: the per-partition hash maps are the only
    // intermediate structure.  We no longer materialize matched posting rows
    // into spill row stores and read them back, which removes a full write+read
    // round trip over every matched posting row.
    void *buf = nullptr;
    OB_ASSERT(nullptr == hash_maps_ && nullptr == datum_stores_ && nullptr == datum_store_iters_
      && nullptr == skips_); // TODO: to be deleted
    if (OB_ISNULL(buf = iter_allocator_->alloc(sizeof(ObSRTaaTHashMap *) * partition_cnt_))) {
      ret = OB_ALLOCATE_MEMORY_FAILED;
    } else {
      hash_maps_ = static_cast<ObSRTaaTHashMap **>(buf);
    }
    for (int64_t i = 0; OB_SUCC(ret) && i < partition_cnt_; ++i) {
      if (OB_ISNULL(buf = iter_allocator_->alloc(sizeof(ObSRTaaTHashMap)))) {
        ret = OB_ALLOCATE_MEMORY_FAILED;
      } else {
        ObSRTaaTHashMap *hash_map = new (buf) ObSRTaaTHashMap();
        if (OB_FAIL(hash_map->create(10, common::ObMemAttr("FTTaatMap")))) {
        } else {
          hash_maps_[i] = hash_map;
        }
      }
    }
    if (OB_SUCC(ret)) {
      are_chunk_stores_inited_ = true;
    }
  }
  return ret;
}

int ObSRTaaTIterImpl::fill_chunk_stores()
{
  int ret = OB_SUCCESS;
  if (OB_UNLIKELY(!are_chunk_stores_inited_)) {
    ret = OB_ERR_UNEXPECTED;
  } else if (OB_UNLIKELY(are_chunk_stores_filled_)) {
    ret = OB_ERR_UNEXPECTED;
  } else {
    ObEvalCtx *eval_ctx = iter_param_->eval_ctx_;
    int64_t capacity = iter_param_->max_batch_size_;
    ObExpr *id_expr = iter_param_->id_proj_expr_;
    ObExpr *relevance_expr = iter_param_->relevance_expr_;
    const bool need_relevance = iter_param_->need_project_relevance();

    for (int64_t dim_idx = 0; OB_SUCC(ret); ) {
      if (id_expr->is_batch_result()) {
        // batched
        while (OB_SUCC(ret)) {
          int64_t count = 0;
          if (OB_FAIL(dim_iter_->get_next_batch(capacity, count))) {
            if (OB_UNLIKELY(OB_ITER_END != ret)) {
            } else if (OB_LIKELY(count > 0)) {
              ret = OB_SUCCESS;
            }
          }
          for (int64_t i = 0; OB_SUCC(ret) && i < count; ++i) {
            const ObDatum &id_datum = id_expr->locate_expr_datum(*eval_ctx, i);
            if (OB_UNLIKELY(id_datum.is_null()) || OB_ISNULL(id_datum.ptr_)) {
              ret = OB_ERR_UNEXPECTED;
            } else if (OB_FAIL(aggregate_posting_row(
                           id_datum,
                           need_relevance ? &relevance_expr->locate_expr_datum(*eval_ctx, i) : nullptr,
                           need_relevance))) {
            }
          }
        }
      } else {
        // non-batched
        while (OB_SUCC(ret)) {
          if (OB_FAIL(dim_iter_->get_next_row())) {
            if (OB_UNLIKELY(OB_ITER_END != ret)) {
            }
          } else {
            const ObDatum &id_datum = id_expr->locate_expr_datum(*eval_ctx);
            if (OB_UNLIKELY(id_datum.is_null()) || OB_ISNULL(id_datum.ptr_)) {
              ret = OB_ERR_UNEXPECTED;
            } else if (OB_FAIL(aggregate_posting_row(
                           id_datum,
                           need_relevance ? &relevance_expr->locate_expr_datum(*eval_ctx) : nullptr,
                           need_relevance))) {
            }
          }
        }
      }

      if (OB_ITER_END == ret) {
        ret = OB_SUCCESS;
      }
      if (OB_SUCC(ret)) {
        eval_ctx->reuse(eval_ctx->get_batch_size());
        if (OB_FAIL(update_dim_iter(++dim_idx))) {
          if (OB_ITER_END != ret) {
          }
        }
      }
    }

    if (OB_LIKELY(OB_ITER_END == ret)) {
      ret = OB_SUCCESS;
    }
  }
  if (OB_SUCC(ret)) {
    are_chunk_stores_filled_ = true;
  }
  return ret;
}

int ObSRTaaTIterImpl::aggregate_posting_row(
    const ObDatum &id_datum,
    const ObDatum *relevance_datum,
    const bool need_relevance)
{
  int ret = OB_SUCCESS;
  ObDocIdExt id;
  if (OB_UNLIKELY(id_datum.is_null()) || OB_ISNULL(id_datum.ptr_)) {
    ret = OB_ERR_UNEXPECTED;
  } else if (OB_FAIL(id.from_datum(id_datum))) {
  } else {
    uint64_t partition = murmurhash(id_datum.ptr_, id_datum.len_, 0) % partition_cnt_;
    ObSRTaaTHashMap *map = hash_maps_[partition];
    if (need_relevance) {
      if (OB_ISNULL(relevance_datum)) {
        ret = OB_ERR_UNEXPECTED;
      } else {
        const double cur_relevance = relevance_datum->get_double();
        double last_relevance = 0.0;
        if (OB_FAIL(map->get_refactored(id, last_relevance))) {
          if (OB_UNLIKELY(OB_HASH_NOT_EXIST != ret)) {
          } else if (OB_FAIL(map->set_refactored(id, cur_relevance, 1 /* overwrite */))) {
          }
        } else if (OB_FAIL(map->set_refactored(id, cur_relevance + last_relevance, 1 /* overwrite */))) {
        }
      }
    } else {
      if (OB_FAIL(map->set_refactored(id, 1.0, 1 /* overwrite */))) {
      }
    }
  }
  return ret;
}

int ObSRTaaTIterImpl::load_next_hash_map()
{
  int ret = OB_SUCCESS;
  ++cur_map_idx_;
  if (cur_map_idx_ >= partition_cnt_) {
    ret = OB_ITER_END;
  } else if (OB_ISNULL(iter_param_->id_proj_expr_)) {
    ret = OB_ERR_UNEXPECTED;
  } else {
    // Maps were already populated by fill_chunk_stores(); only the position of
    // the current partition iterator needs to be (re)initialized here.
    ObSRTaaTHashMap::iterator map_iter = hash_maps_[cur_map_idx_]->begin();
    void *buf = nullptr;
    if (nullptr != cur_map_iter_) {
      cur_map_iter_ = new (cur_map_iter_) ObSRTaaTHashMap::iterator(map_iter);
    } else if (OB_ISNULL(buf = iter_allocator_->alloc(sizeof(ObSRTaaTHashMap::iterator)))) {
      ret = OB_ALLOCATE_MEMORY_FAILED;
    } else {
      cur_map_iter_ = new (buf) ObSRTaaTHashMap::iterator(map_iter);
    }
  }
  return ret;
}

int ObSRTaaTIterImpl::project_results(const int64_t safe_capacity, int64_t &count)
{
  int ret = OB_SUCCESS;
  ObEvalCtx *eval_ctx = iter_param_->eval_ctx_;
  ObDatum *id_datum = iter_param_->id_proj_expr_->locate_batch_datums(*eval_ctx);
  ObExpr *relevance_expr = iter_param_->relevance_proj_expr_;
  ObDatum *relevance_datum = nullptr;
  ObExpr *filter_expr = iter_param_->filter_expr_;
  const ObLimitParam *limit_param = iter_param_->limit_param_;
  if (iter_param_->need_project_relevance()) {
    if (count == 0) {
      relevance_datum = relevance_expr->locate_datums_for_update(*eval_ctx, safe_capacity);
    } else {
      relevance_datum = relevance_expr->locate_batch_datums(*eval_ctx);
    }
  }
  for (; OB_SUCC(ret) && count < safe_capacity && *cur_map_iter_ != hash_maps_[cur_map_idx_]->end(); ++(*cur_map_iter_)) {
    ObEvalCtx::BatchInfoScopeGuard guard(*eval_ctx);
    guard.set_batch_idx(count);
    set_datum_func_(id_datum[count], (*cur_map_iter_)->first);
    if (iter_param_->need_project_relevance()) {
      relevance_datum[count].set_double((*cur_map_iter_)->second);
      relevance_expr->set_evaluated_flag(*eval_ctx);
    }
    if (0 == count) {
      cache_first_id_ = (*cur_map_iter_)->first;
    }

    bool need_project = false;
    ObDatum *filter_res = nullptr;
    if (!iter_param_->need_filter()) {
      need_project = true;
    } else {
      filter_expr->clear_evaluated_flag(*eval_ctx);
      if (OB_FAIL(filter_expr->eval(*eval_ctx, filter_res))) {
      } else {
        need_project = !(filter_res->is_null() || 0 == filter_res->get_int());
      }
    }

    if (OB_SUCC(ret) && need_project) {
      ++input_row_cnt_;
      if (limit_param->is_valid() && input_row_cnt_ <= limit_param->offset_) {
        // don't need to project, will be overwritten
      } else {
        ++output_row_cnt_;
        ++count;
        if (limit_param->is_valid() && output_row_cnt_ >= limit_param->limit_) {
          ret = OB_ITER_END;
        }
      }
    }
  }
  if (OB_SUCC(ret) && iter_param_->need_project_relevance()) {
    relevance_expr->set_evaluated_projected(*eval_ctx);
  }
  return ret;
}

int ObSRTaaTIterImpl::update_dim_iter(const int64_t dim_idx)
{
  return OB_NOT_IMPLEMENT;
}

} // namespace storage
} // namespace oceanbase
