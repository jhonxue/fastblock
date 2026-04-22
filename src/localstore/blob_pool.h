/* Copyright (c) 2023-2024 ChinaUnicom
 * fastblock is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

#pragma once

#include "types.h"
#include "utils/units.h"

#include <spdk/blob.h>
#include <spdk/log.h>
#include <spdk/string.h>
#include <spdk/thread.h>
#include <functional>
#include <vector>
#include <utility>
#include <atomic>
#include <chrono>

using pool_create_complete = std::function<void (void *arg, int objerrno)>;

class blob_pool;

/**
 * blob_pool 配置结构
 * 支持通过配置文件自定义预分配参数
 */
struct blob_pool_config {
    uint32_t blob_clusters = 4;              // 每个 blob 的 cluster 数量 (默认 4MB)
    uint32_t init_blob_num = 64;             // 初始预分配 blob 数量 (默认 64)
    uint32_t min_free_blob_num = 32;         // 最小空闲 blob 阈值 (默认 32)
    uint32_t max_blob_num = 128;             // 最大 blob 数量上限 (默认 128)
    uint32_t alloc_batch_size = 16;          // 每次批量分配的数量 (默认 16)
    uint64_t poller_period_us = 5000;        // 后台 poller 周期 (默认 5ms)
    bool     async_refill_enabled = true;    // 是否启用异步补充 (默认启用)
    
    // 从配置文件加载 (可选实现)
    static blob_pool_config from_json(const std::string& json_path);
};

/**
 * blob_pool 统计指标
 * 用于监控和性能分析
 */
struct blob_pool_stats {
    std::atomic<uint64_t> total_allocations{0};      // 总分配次数
    std::atomic<uint64_t> total_deallocations{0};    // 总释放次数
    std::atomic<uint64_t> pool_hits{0};              // 从池中直接获取的次数
    std::atomic<uint64_t> pool_misses{0};            // 池中无空闲 blob 的次数
    std::atomic<uint64_t> refill_count{0};           // 后台补充次数
    std::atomic<uint64_t> current_free_count{0};     // 当前空闲 blob 数量
    std::atomic<uint64_t> peak_free_count{0};        // 峰值空闲 blob 数量
    std::atomic<uint64_t> min_free_count{0};         // 最小空闲 blob 数量记录
    
    void reset() {
        total_allocations = 0;
        total_deallocations = 0;
        pool_hits = 0;
        pool_misses = 0;
        refill_count = 0;
        current_free_count = 0;
        peak_free_count = 0;
        min_free_count = UINT64_MAX;
    }
    
    // 获取命中率
    double hit_rate() const {
        uint64_t total = pool_hits + pool_misses;
        if (total == 0) return 0.0;
        return (double)pool_hits / total;
    }
    
    // 获取统计信息字符串
    std::string to_string() const {
        return std::string("blob_pool_stats: ") +
               "allocations=" + std::to_string(total_allocations.load()) +
               ", deallocations=" + std::to_string(total_deallocations.load()) +
               ", hits=" + std::to_string(pool_hits.load()) +
               ", misses=" + std::to_string(pool_misses.load()) +
               ", hit_rate=" + std::to_string(hit_rate() * 100) + "%" +
               ", refill_count=" + std::to_string(refill_count.load()) +
               ", current_free=" + std::to_string(current_free_count.load()) +
               ", peak_free=" + std::to_string(peak_free_count.load());
    }
};

struct pool_create_ctx {
  blob_pool* pool;

  pool_create_complete cb_fn;
  void* arg;

  free_xattr xattr;
  blob_type type;
  uint64_t idx;
  uint64_t max;
  fb_blob blob;
};

struct pool_delete_ctx {
  blob_pool* pool;

  pool_create_complete cb_fn;
  void* arg;

  fb_blob blob;
};

/**
 * 加速blob的申请。
 * 
 * 改进版本：
 * 1. 支持可配置参数
 * 2. 添加监控统计指标
 * 3. 改进异步预分配策略
 * 4. 支持按需增长和收缩
 */
class blob_pool {
public:
  // 使用默认配置构造
  blob_pool() : _config(blob_pool_config{}) {
    _cluster_size = 1_MB;
    _blob_size = _cluster_size * _config.blob_clusters;
  }
  
  // 使用自定义配置构造
  blob_pool(const blob_pool_config& config) : _config(config) {
    _cluster_size = 1_MB;
    _blob_size = _cluster_size * _config.blob_clusters;
  }

  void set_blobstore(struct spdk_blob_store* bs) { _bs = bs; }

  bool has_free_blob() { 
    bool has = _blobs.size() > 0;
    // 更新统计
    if (!has) {
      _stats.pool_misses++;
    }
    return has;
  }

  fb_blob get() {
      if (!_blobs.size()) {
        SPDK_ERRLOG("blob_pool: illegal call get. pool have no free blob!\n");
        _stats.pool_misses++;
        return {};
      }

      fb_blob ret = _blobs.back();
      _blobs.pop_back();
      
      // 更新统计
      _stats.total_allocations++;
      _stats.pool_hits++;
      _stats.current_free_count = _blobs.size();
      if (_blobs.size() < _stats.min_free_count.load()) {
        _stats.min_free_count = _blobs.size();
      }
      
      SPDK_DEBUGLOG(blob_log, "blob_pool: get blob. pool size:%lu\n", _blobs.size());
      return ret;
  }

  void put(fb_blob blob) {
      // 检查是否超过最大数量限制
      if (_blobs.size() >= _config.max_blob_num) {
          // 超过限制，直接删除 blob
          SPDK_INFOLOG(blob_log, "blob_pool: pool full (size=%lu, max=%u), deleting blob\n",
                       _blobs.size(), _config.max_blob_num);
          delete_single_blob(blob, [](void*, int){}, nullptr);
          _stats.total_deallocations++;
          return;
      }
      
      _blobs.push_back(blob);
      
      // 更新统计
      _stats.total_deallocations++;
      _stats.current_free_count = _blobs.size();
      if (_blobs.size() > _stats.peak_free_count.load()) {
        _stats.peak_free_count = _blobs.size();
      }
      
      SPDK_DEBUGLOG(blob_log, "blob_pool: put blob. pool size:%lu\n", _blobs.size());
  }

  void start(pool_create_complete cb_fn, void* arg)  {
      SPDK_INFOLOG(blob_log, "blob_pool: start with config: init_num=%u, min_free=%u, max=%u, batch=%u\n",
                   _config.init_blob_num, _config.min_free_blob_num, 
                   _config.max_blob_num, _config.alloc_batch_size);
      
      // 初始化统计
      _stats.reset();
      
      // 启动后台 poller
      if (_config.async_refill_enabled) {
          _worker_poller = SPDK_POLLER_REGISTER(worker_poll, this, _config.poller_period_us);
      }
      
      // 开始初始预分配
      allocate_blob(_config.init_blob_num, std::move(cb_fn), arg);
  }

  void stop(pool_create_complete cb_fn, void* arg) {
      spdk_poller_unregister(&_worker_poller);
      
      // 输出最终统计信息
      SPDK_NOTICELOG("blob_pool: final stats - %s\n", _stats.to_string().c_str());
      
      deallocate_blob(std::move(cb_fn), arg);
  }

  size_t size() { return _blobs.size(); }
  
  // 获取统计信息
  const blob_pool_stats& stats() const { return _stats; }
  
  // 获取配置信息
  const blob_pool_config& config() const { return _config; }
  
  // 获取当前状态描述
  std::string dump_state() const {
      return std::string("blob_pool state: ") +
             "free_count=" + std::to_string(_blobs.size()) +
             ", working=" + (_working ? "true" : "false") +
             ", config(init=" + std::to_string(_config.init_blob_num) +
             ", min_free=" + std::to_string(_config.min_free_blob_num) +
             ", max=" + std::to_string(_config.max_blob_num) + ")";
  }

private:
  /**
   * 异步删除单个 blob
   */
  void delete_single_blob(fb_blob blob, pool_create_complete cb_fn, void* arg) {
      pool_create_ctx* ctx = new pool_create_ctx;
      ctx->pool = this;
      ctx->cb_fn = std::move(cb_fn);
      ctx->arg = arg;
      ctx->blob = blob;

      spdk_blob_close(ctx->blob.blob, blob_close_complete, ctx);
  }

  /**
   * deallocate和allocate的不同之处在于：allocate每次poller都会调用，而deallocate只有在pool停止时调用一次
   */
  void deallocate_blob(pool_create_complete cb_fn, void* arg) {
      if (size() == 0) {
          cb_fn(arg, 0);
          return;
      }

      pool_create_ctx* ctx = new pool_create_ctx;
      ctx->pool = this;
      ctx->cb_fn = std::move(cb_fn);
      ctx->arg = arg;
      ctx->blob = get();

      spdk_blob_close(ctx->blob.blob, blob_close_complete, ctx);
  }

  static void blob_close_complete(void *arg, int bperrno) {
      pool_create_ctx *ctx = (struct pool_create_ctx *)arg;

      if (bperrno) {
          SPDK_ERRLOG("blob_pool: close failed:%s\n", spdk_strerror(bperrno));
          ctx->cb_fn(ctx->arg, bperrno);
          delete ctx;
          return;
      }

      spdk_bs_delete_blob(ctx->pool->_bs, ctx->blob.blobid, blob_delete_complete, ctx);
  }

  static void blob_delete_complete(void *arg, int bperrno) {
      pool_create_ctx *ctx = (struct pool_create_ctx *)arg;

      if (bperrno) {
          SPDK_ERRLOG("blob_pool: delete failed:%s\n", spdk_strerror(bperrno));
          ctx->cb_fn(ctx->arg, bperrno);
          delete ctx;
          return;
      }

      if (ctx->pool->size()) {
        ctx->blob = ctx->pool->get();
        spdk_blob_close(ctx->blob.blob, blob_close_complete, ctx);
        return;
      }

      SPDK_NOTICELOG("blob_pool: delete all success!\n");
      ctx->cb_fn(ctx->arg, 0);
      delete ctx;
      return;
  }

private:
  /**
   * 空闲blob数量小于 min_free_blob_num 时，尝试申请blob
   * 改进：更智能的补充策略
   */
  static int worker_poll(void *arg) {
      blob_pool* ctx = (blob_pool*)arg;
      return ctx->maybe_alloc_blob() ? SPDK_POLLER_BUSY : SPDK_POLLER_IDLE;
  }

  bool maybe_alloc_blob() {
      if (is_working()) { return false; }

      if (need_alloc_blob()) {
          // 计算需要分配的数量
          uint64_t needed = _config.min_free_blob_num - _blobs.size();
          uint64_t alloc_number = std::min(needed + _config.alloc_batch_size, 
                                           (uint64_t)_config.max_blob_num - _blobs.size());
          
          if (alloc_number > 0) {
              SPDK_INFOLOG(blob_log, "blob_pool: refilling, current=%lu, min_free=%u, allocating=%lu\n",
                           _blobs.size(), _config.min_free_blob_num, alloc_number);
              
              _stats.refill_count++;
              allocate_blob(alloc_number, [](void*, int){ }, nullptr);
              return true;
          }
      }
      return false;
  }

  bool need_alloc_blob() { 
      return _blobs.size() < _config.min_free_blob_num && 
             _blobs.size() < _config.max_blob_num; 
  }

  void allocate_blob(uint64_t number, pool_create_complete cb_fn, void* arg) {
      if (is_working()) {
          cb_fn(arg, -EBUSY);
          return;
      }

      if (number == 0) {
          exit_working();
          cb_fn(arg, 0);
          return;
      }

      // 限制最大分配数量
      uint64_t available_space = _config.max_blob_num - _blobs.size();
      if (number > available_space) {
          number = available_space;
          SPDK_INFOLOG(blob_log, "blob_pool: limiting allocation to %lu (max=%u, current=%lu)\n",
                       number, _config.max_blob_num, _blobs.size());
      }

      if (number == 0) {
          exit_working();
          cb_fn(arg, 0);
          return;
      }

      enter_working();
      pool_create_ctx* ctx = new pool_create_ctx;

      ctx->pool = this;
      ctx->cb_fn = std::move(cb_fn);
      ctx->arg = arg;
      ctx->type = blob_type::free;
      ctx->idx = 0;
      ctx->max = number;
      ctx->xattr = free_xattr();

      create_blob(ctx);
  }

  void create_blob(pool_create_ctx* ctx)  {
      struct spdk_blob_opts opts;

      spdk_blob_opts_init(&opts, sizeof(opts));
      opts.num_clusters = _config.blob_clusters;
      opts.thin_provision = false;
      opts.xattrs.names = (char**)free_xattr::xattr_names;
      opts.xattrs.count = free_xattr::xattr_count;
      opts.xattrs.ctx = &(ctx->xattr);
      opts.xattrs.get_value = free_xattr::get_xattr_value;
      spdk_bs_create_blob_ext(_bs, &opts, create_blob_complete, ctx);
  }

  static void create_blob_complete(void *arg, spdk_blob_id blobid, int bperrno)  {
      pool_create_ctx *ctx = (struct pool_create_ctx *)arg;

      if (bperrno) {
          SPDK_ERRLOG("blob_pool: create failed:%s\n", spdk_strerror(bperrno));
          ctx->pool->exit_working();
          ctx->cb_fn(ctx->arg, 0);
          delete ctx;
          return;
      }

      ctx->blob.blobid = blobid;
      spdk_bs_open_blob(ctx->pool->_bs, blobid, open_blob_complete, ctx);
  }

  static void open_blob_complete(void *arg, struct spdk_blob *blob, int bperrno)  {
      pool_create_ctx *ctx = (struct pool_create_ctx *)arg;

      if (bperrno) {
          SPDK_ERRLOG("blob_pool: open failed:%s\n", spdk_strerror(bperrno));
          ctx->pool->exit_working();
          ctx->cb_fn(ctx->arg, 0);
          delete ctx;
          return;
      }

      ctx->blob.blob = blob;
      ctx->pool->_blobs.push_back(std::exchange(ctx->blob, {}));

      // 更新统计
      ctx->pool->_stats.current_free_count = ctx->pool->_blobs.size();
      if (ctx->pool->_blobs.size() > ctx->pool->_stats.peak_free_count.load()) {
        ctx->pool->_stats.peak_free_count = ctx->pool->_blobs.size();
      }

      ctx->idx++;
      if (ctx->idx < ctx->max) {
          ctx->pool->create_blob(ctx);
          return;
      }

      SPDK_INFOLOG(blob_log, "blob_pool: alloc all success. idx:%lu max:%lu pool size:%lu\n",
                      ctx->idx, ctx->max, ctx->pool->_blobs.size());
      ctx->pool->exit_working();
      ctx->cb_fn(ctx->arg, 0);
      delete ctx;
      return;
  }


private:
  bool is_working() { return _working; }
  void enter_working() { _working = true; }
  void exit_working() { _working = false; }

private:
  struct spdk_blob_store* _bs;
  std::vector<fb_blob>    _blobs;

  struct spdk_poller *_worker_poller = nullptr;
  bool                _working = false;
  
  // 配置参数
  blob_pool_config    _config;
  uint32_t            _cluster_size;
  uint32_t            _blob_size;
  
  // 统计指标
  blob_pool_stats     _stats;
};

// 全局配置加载函数声明
void load_blob_pool_config(const std::string& config_path);
blob_pool_config get_global_blob_pool_config();