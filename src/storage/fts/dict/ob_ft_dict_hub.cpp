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

#include "storage/fts/dict/ob_ft_dict_hub.h"

#include "lib/ob_errno.h"
#include "lib/oblog/ob_log_module.h"
#include "lib/utility/ob_macro_utils.h"
#include "storage/fts/dict/ob_ft_cache_container.h"
#include "storage/fts/dict/ob_ft_dict_def.h"
#include "storage/fts/dict/ob_ft_range_dict.h"
namespace oceanbase
{
namespace storage
{
int ObFTDictHub::init()
{
  static constexpr int K_MAX_DICT_BUCKET = 128; // for now, only built-in dicts.
  int ret = OB_SUCCESS;
  if (OB_FAIL(dict_map_.create(K_MAX_DICT_BUCKET, "dict_map"))) {
  } else if (OB_FAIL(rw_dict_lock_.init(K_MAX_DICT_BUCKET))) {
  } else {
    is_inited_ = true;
  }
  return ret;
};

int ObFTDictHub::destroy()
{
  int ret = OB_SUCCESS;
  is_inited_ = false;
  destroy_shared_dicts();
  return ret;
}

int ObFTDictHub::get_shared_dict(const ObFTDictDesc &desc, const ObIFTDict *&dict)
{
  int ret = OB_SUCCESS;
  dict = nullptr;
  const int64_t type_val = static_cast<int64_t>(desc.type_);
  if (OB_UNLIKELY(!is_inited_)) {
    ret = OB_NOT_INIT;
  } else if (OB_UNLIKELY(type_val < static_cast<int64_t>(ObFTDictType::DICT_IK_MAIN)
                         || type_val > static_cast<int64_t>(ObFTDictType::DICT_IK_STOP))) {
    ret = OB_INVALID_ARGUMENT;
  } else {
    const int64_t idx = type_val - 1;
    SharedDictEntry &entry = shared_dicts_[idx];
    ObFTRangeDict *shared = entry.dict_.load(std::memory_order_acquire);
    if (OB_NOT_NULL(shared)) {
      // lock-free fast path: published dictionaries are immutable
      dict = shared;
    } else {
      lib::ObMutexGuard guard(shared_dict_lock_);
      shared = entry.dict_.load(std::memory_order_relaxed);
      if (OB_ISNULL(shared)) {
        if (OB_FAIL(build_shared_dict_locked(desc, idx))) {
          STORAGE_FTS_LOG(WARN, "Failed to build shared dict", K(ret), K(desc.type_));
        } else {
          shared = entry.dict_.load(std::memory_order_relaxed);
        }
      }
      if (OB_SUCC(ret)) {
        dict = shared;
      }
    }
  }
  return ret;
}

int ObFTDictHub::build_shared_dict_locked(const ObFTDictDesc &desc, const int64_t idx)
{
  int ret = OB_SUCCESS;
  if (OB_UNLIKELY(idx < 0 || idx >= SHARED_DICT_CNT) || OB_UNLIKELY(OB_NOT_NULL(shared_dicts_[idx].dict_.load()))) {
    ret = OB_ERR_UNEXPECTED;
  } else {
    SharedDictEntry &entry = shared_dicts_[idx];
    ObArenaAllocator *alloc = nullptr;
    ObFTCacheRangeContainer *container = nullptr;
    ObFTRangeDict *dict = nullptr;
    if (OB_ISNULL(alloc = OB_NEW(ObArenaAllocator, lib::ObMemAttr("FTSharedDict")))) {
      ret = OB_ALLOCATE_MEMORY_FAILED;
    } else if (OB_ISNULL(container = OB_NEWx(ObFTCacheRangeContainer, alloc, *alloc))) {
      ret = OB_ALLOCATE_MEMORY_FAILED;
    } else if (OB_FAIL(load_cache(desc, *container)) && OB_ENTRY_NOT_EXIST != ret) {
      STORAGE_FTS_LOG(WARN, "Failed to load dict cache", K(ret), K(desc.type_));
    } else {
      if (OB_ENTRY_NOT_EXIST == ret) {
        ret = OB_SUCCESS;
        if (OB_FAIL(build_cache(desc, *container))) {
          STORAGE_FTS_LOG(WARN, "Failed to build dict cache", K(ret), K(desc.type_));
        }
      }
      if (OB_SUCC(ret)) {
        if (OB_ISNULL(dict = OB_NEWx(ObFTRangeDict, alloc, *alloc, container, desc))) {
          ret = OB_ALLOCATE_MEMORY_FAILED;
        } else if (OB_FAIL(dict->init())) {
          STORAGE_FTS_LOG(WARN, "Failed to init shared range dict", K(ret), K(desc.type_));
        }
      }
    }
    if (OB_SUCC(ret)) {
      entry.alloc_ = alloc;
      entry.container_ = container;
      entry.dict_.store(dict, std::memory_order_release);
    } else {
      if (OB_NOT_NULL(dict)) {
        OB_DELETEx(ObFTRangeDict, alloc, dict);
      }
      if (OB_NOT_NULL(container)) {
        OB_DELETEx(ObFTCacheRangeContainer, alloc, container);
      }
      if (OB_NOT_NULL(alloc)) {
        OB_DELETE(ObArenaAllocator, lib::ObMemAttr("FTSharedDict"), alloc);
      }
    }
  }
  return ret;
}

void ObFTDictHub::destroy_shared_dicts()
{
  for (int64_t i = 0; i < SHARED_DICT_CNT; ++i) {
    SharedDictEntry &entry = shared_dicts_[i];
    ObFTRangeDict *dict = entry.dict_.load(std::memory_order_relaxed);
    if (OB_NOT_NULL(dict)) {
      OB_DELETEx(ObFTRangeDict, entry.alloc_, dict);
      entry.dict_.store(nullptr, std::memory_order_relaxed);
    }
    if (OB_NOT_NULL(entry.container_)) {
      OB_DELETEx(ObFTCacheRangeContainer, entry.alloc_, entry.container_);
      entry.container_ = nullptr;
    }
    if (OB_NOT_NULL(entry.alloc_)) {
      OB_DELETE(ObArenaAllocator, lib::ObMemAttr("FTSharedDict"), entry.alloc_);
      entry.alloc_ = nullptr;
    }
  }
}
int ObFTDictHub::build_cache(const ObFTDictDesc &desc, ObFTCacheRangeContainer &container)
{
  int ret = OB_SUCCESS;
  ObFTDictInfoKey key(static_cast<uint64_t>(desc.type_));
  ObFTDictInfo info;
  container.reset();

  if (!is_inited_) {
    ret = OB_NOT_INIT;
  } else {
    ObBucketHashWLockGuard guard(rw_dict_lock_, key.hash());

    // try if valid with no recursive lock
    if (OB_FAIL(get_dict_info(key, info))) {
      if (OB_HASH_NOT_EXIST == ret) {
        // dict not exist, make new one, by caller
        ret = OB_ENTRY_NOT_EXIST;
      } else {
      }
    } else if (OB_FAIL(ObFTRangeDict::try_load_cache(desc, info.range_count_, container))) {
      if (OB_ENTRY_NOT_EXIST == ret) {
      } else {
      }
    }

    if (OB_FAIL(ret)) {
      if (OB_ENTRY_NOT_EXIST == ret) {
        if (OB_FAIL(ObFTRangeDict::build_cache_from_ik_dict(desc, container))) {
        } else if (FALSE_IT(info.range_count_ = container.get_handles().size())) {
        } else if (OB_FAIL(put_dict_info(key, info))) {
        }
      }
    }
  }
  return ret;
}

int ObFTDictHub::load_cache(const ObFTDictDesc &desc, ObFTCacheRangeContainer &container)
{
  int ret = OB_SUCCESS;
  ObFTDictInfo info;
  container.reset();
  ObFTDictInfoKey key(static_cast<uint64_t>(desc.type_));
  if (!is_inited_) {
    ret = OB_NOT_INIT;
  } else {
    {
      ObBucketHashRLockGuard guard(rw_dict_lock_, key.hash());
      if (OB_FAIL(get_dict_info(key, info))) {
        if (OB_HASH_NOT_EXIST == ret) {
          // dict not exist, make new one, by caller
          ret = OB_ENTRY_NOT_EXIST;
        } else {
        }
      }
    }
    if (OB_FAIL(ret)) {
    } else if (OB_FAIL(ObFTRangeDict::try_load_cache(desc, info.range_count_, container))) {
      if (OB_ENTRY_NOT_EXIST == ret) {
        // dict not exist, make new one, by caller
      } else {
      }
    }
  }

  return ret;
}


int ObFTDictHub::get_dict_info(const ObFTDictInfoKey &key, ObFTDictInfo &info)
{
  int ret = OB_SUCCESS;

  if (OB_FAIL(dict_map_.get_refactored(key, info))) {
    if (OB_HASH_NOT_EXIST != ret) {
    }
  }

  return ret;
}

int ObFTDictHub::put_dict_info(const ObFTDictInfoKey &key, const ObFTDictInfo &info)
{
  int ret = OB_SUCCESS;
  const int cover_exist_flag = 1;
  if (OB_FAIL(dict_map_.set_refactored(key, info, cover_exist_flag))) {
  }

  return ret;
}
} //  namespace storage
} //  namespace oceanbase
