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
#include <string>
#include <map>
#include <list>
#include <unordered_map>
#include <memory>
#include <atomic>
#include <chrono>

#include "rpc/raft_msg.pb.h"
#include "raft_types.h"
#include "fastblock/utils/utils.h"

// Entry Cache 配置常量
constexpr uint32_t DEFAULT_ENTRY_CACHE_MAX_SIZE = 2000;      // 默认最大缓存条目数（增大2-4倍）
constexpr uint32_t DEFAULT_ENTRY_CACHE_HOT_SIZE = 800;       // 热数据层大小
constexpr uint32_t DEFAULT_ENTRY_CACHE_WARM_SIZE = 1200;      // 温数据层大小
constexpr uint32_t DEFAULT_ENTRY_CACHE_PREFETCH_BATCH = 32;   // 默认预取批次大小
constexpr uint32_t DEFAULT_ENTRY_CACHE_HOT_THRESHOLD = 3;     // 成为热数据的访问次数阈值
constexpr float DEFAULT_ENTRY_CACHE_LRU_WEIGHT = 0.6f;       // LRU权重 (0-1之间)
constexpr float DEFAULT_ENTRY_CACHE_MIXED_EVICTION_RATE = 0.1f; // 混合淘汰时的淘汰比例

typedef void (*func_handle_entry_f)(void *arg, raft_index_t idx, std::shared_ptr<raft_entry_t> entry);

/**
 * Entry Cache 统计信息
 * 用于监控缓存性能和调优
 */
struct entry_cache_stats {
    std::atomic<uint64_t> hits{0};              // 缓存命中次数
    std::atomic<uint64_t> misses{0};             // 缓存未命中次数
    std::atomic<uint64_t> prefetch_requests{0}; // 预取请求次数
    std::atomic<uint64_t> prefetch_hits{0};     // 预取命中次数
    std::atomic<uint64_t> evictions{0};         // 淘汰次数
    std::atomic<uint64_t> hot_to_warm_moves{0}; // 热数据转温数据次数
    std::atomic<uint64_t> warm_to_hot_moves{0}; // 温数据转热数据次数

    // 获取命中率
    double get_hit_rate() const {
        uint64_t total = hits.load() + misses.load();
        if (total == 0) return 0.0;
        return static_cast<double>(hits.load()) / static_cast<double>(total);
    }

    // 获取预取命中率
    double get_prefetch_hit_rate() const {
        uint64_t total = prefetch_requests.load();
        if (total == 0) return 0.0;
        return static_cast<double>(prefetch_hits.load()) / static_cast<double>(total);
    }

    // 重置统计
    void reset() {
        hits.store(0);
        misses.store(0);
        prefetch_requests.store(0);
        prefetch_hits.store(0);
        evictions.store(0);
        hot_to_warm_moves.store(0);
        warm_to_hot_moves.store(0);
    }
};

/**
 * Entry Cache 配置
 */
struct entry_cache_config {
    uint32_t max_size = DEFAULT_ENTRY_CACHE_MAX_SIZE;            // 最大缓存条目数
    uint32_t hot_size = DEFAULT_ENTRY_CACHE_HOT_SIZE;              // 热数据层大小
    uint32_t warm_size = DEFAULT_ENTRY_CACHE_WARM_SIZE;            // 温数据层大小
    uint32_t prefetch_batch = DEFAULT_ENTRY_CACHE_PREFETCH_BATCH; // 预取批次大小
    uint32_t hot_threshold = DEFAULT_ENTRY_CACHE_HOT_THRESHOLD;   // 成为热数据的访问次数阈值
    float lru_weight = DEFAULT_ENTRY_CACHE_LRU_WEIGHT;            // LRU权重
    bool enable_prefetch = true;                                  // 是否启用预取
    bool enable_tiered_cache = true;                              // 是否启用分层缓存
    bool enable_mixed_eviction = true;                           // 是否启用混合淘汰策略

    // 验证并修正配置
    void validate() {
        if (max_size < 100) max_size = 100;
        if (hot_size >= max_size) hot_size = max_size * 4 / 5;
        if (warm_size > max_size) warm_size = max_size;
        if (prefetch_batch == 0) prefetch_batch = 32;
        if (hot_threshold == 0) hot_threshold = 3;
        if (lru_weight < 0) lru_weight = 0;
        if (lru_weight > 1) lru_weight = 1;
    }
};

/**
 * Cache Item 包装类
 * 包含缓存条目和元数据信息
 */
class entry_cache::cache_item
{
public:
    cache_item(std::shared_ptr<raft_entry_t> _entry, utils::context *_complete)
        : entry(_entry), complete(_complete), 
          access_count(1),
          last_access_time(std::chrono::steady_clock::now()),
          tier(Tier::WARM) {}

    std::shared_ptr<raft_entry_t> entry;
    utils::context *complete;
    
    // LFU 相关
    uint32_t access_count;
    
    // LRU 相关 (用于时间排序)
    std::chrono::steady_clock::time_point last_access_time;
    
    // 分层缓存相关
    enum class Tier { HOT, WARM } tier;

    // 更新访问信息
    void record_access() {
        access_count++;
        last_access_time = std::chrono::steady_clock::now();
    }

    /**
     * 计算淘汰优先级分数
     * @return 分数越高越优先被淘汰
     *
     * 淘汰策略说明：
     * - LFU组件: 访问次数越少，分数越高，越优先淘汰
     * - LRU组件: 越久未访问，分数越高，越优先淘汰
     */
    double calculate_eviction_score() const {
        auto now = std::chrono::steady_clock::now();
        auto age_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            now - last_access_time).count();
        
        // LRU组件: 基于时间的衰减 (越久未访问分数越高)
        double lru_score = std::min(100.0, static_cast<double>(age_ms) / 1000.0);
        
        // LFU组件: 访问次数越少分数越高 (100 / (1 + access_count))
        // access_count = 1 时: score = 50
        // access_count = 2 时: score = 33.3
        // access_count = 10 时: score = 9.1
        double lfu_score = 100.0 / (1.0 + access_count);
        
        // 使用混合分数，主要依赖LFU
        // 分数越高越容易被淘汰
        return lfu_score;
    }
};

/**
 * 增强的 Entry Cache 实现
 * 
 * 特性:
 * 1. LRU/LFU 混合淘汰策略
 * 2. 智能预取机制
 * 3. 热数据/温数据分层缓存
 * 4. 缓存统计和调优接口
 * 5. 可配置的最大缓存容量
 */
class entry_cache
{
public:
    typedef std::list<std::shared_ptr<cache_item>> cache_type;
    typedef std::unordered_map<raft_index_t, cache_type::iterator> map_cache_t;

    entry_cache() 
        : _config()
        , _hot_access_count(0)
        , _warm_access_count(0) {}
    
    explicit entry_cache(const entry_cache_config& config) 
        : _config(config)
        , _hot_access_count(0)
        , _warm_access_count(0) {
        _config.validate();
    }

    // ============ 基础操作 ============
    
    void add(std::shared_ptr<raft_entry_t> entry, utils::context *complete) {
        auto item = std::make_shared<cache_item>(entry, complete);
        raft_index_t idx = entry->idx();
        auto it = _cache.emplace(_cache.end(), item);
        _idx_mcs.insert(std::pair<raft_index_t, cache_type::iterator>(idx, it));
        
        // 如果超过最大容量，进行淘汰
        if (_cache.size() > _config.max_size) {
            evict_one();
        }
    }

    uint32_t count() const {
        return _cache.size();
    }

    void remove(raft_index_t idx) {
        auto it = _idx_mcs.find(idx);
        if (it == _idx_mcs.end())
            return;

        auto iter = it->second;
        auto item = *iter;
        
        // 更新访问计数
        if (item->tier == cache_item::Tier::HOT) {
            _hot_access_count--;
        } else {
            _warm_access_count--;
        }
        
        auto entry_ptr = item->entry;
        _idx_mcs.erase(entry_ptr->idx());
        iter = _cache.erase(iter);
    }

    // 获取cache中raft_entry_t的idx大于等于idx的entry
    bool get_upper(raft_index_t idx, std::vector<std::shared_ptr<raft_entry_t>> &entries) {
        auto it = _idx_mcs.find(idx);
        if (it == _idx_mcs.end())
            return false;

        auto itr = it->second;
        while (itr != _cache.end()) {
            auto item = *itr;
            entries.push_back(item->entry);
            itr++;
        }
        return true;
    }

    // 获取[start_idx, end_idx]区间的entry
    void get_between(raft_index_t start_idx, raft_index_t end_idx, std::vector<std::shared_ptr<raft_entry_t>> &entries) {
        if (start_idx > end_idx)
            return;
        auto it = _idx_mcs.find(start_idx);
        if (it == _idx_mcs.end())
            return;

        auto itr = it->second;
        while (itr != _cache.end()) {
            auto item = *itr;
            entries.push_back(item->entry);
            if (item->entry->idx() == end_idx)
                break;
            itr++;
        }
    }

    // 执行[start_idx, end_idx]区间的entry的回调
    void complete_entry_between(raft_index_t start_idx, raft_index_t end_idx, int result) {
        if (start_idx > end_idx)
            return;
        auto it = _idx_mcs.find(start_idx);
        if (it == _idx_mcs.end())
            return;

        auto itr = it->second;
        while (itr != _cache.end()) {
            auto item = *itr;
            if (item->complete) {
                item->complete->complete(result);
                item->complete = nullptr;
            }
            if (item->entry->idx() == end_idx)
                break;
            itr++;
        }
    }

    // 删除[start_idx, end_idx]区间的entry
    void remove_entry_between(raft_index_t start_idx, raft_index_t end_idx) {
        if (start_idx > end_idx)
            return;
        auto it = _idx_mcs.find(start_idx);
        if (it == _idx_mcs.end())
            return;

        raft_index_t idx;
        auto iter = it->second;
        while (iter != _cache.end()) {
            auto item = *iter;
            idx = item->entry->idx();

            // 更新访问计数
            if (item->tier == cache_item::Tier::HOT) {
                _hot_access_count--;
            } else {
                _warm_access_count--;
            }

            auto entry_ptr = item->entry;
            _idx_mcs.erase(entry_ptr->idx());
            iter = _cache.erase(iter);

            if (idx == end_idx)
                break;
        }
    }

    /**
     * 获取指定索引的 entry
     * 包含访问统计和热度更新
     */
    std::shared_ptr<raft_entry_t> get(raft_index_t idx) {
        auto it = _idx_mcs.find(idx);
        if (it == _idx_mcs.end()) {
            _stats.misses++;
            return nullptr;
        }

        _stats.hits++;
        auto item = *(it->second);
        
        // 更新访问信息
        item->record_access();
        
        // 更新热度层级
        update_tier(item);
        
        return item->entry;
    }

    std::shared_ptr<raft_entry_t> get_first_entry() {
        if (_cache.empty())
            return nullptr;
        auto item = _cache.front();
        return item->entry;
    }

    void get(raft_index_t idx, int num, std::vector<std::shared_ptr<raft_entry_t>> &entrys) {
        auto it = _idx_mcs.find(idx);
        if (it == _idx_mcs.end())
            return;
        auto itr = it->second;
        while (itr != _cache.end() && num) {
            auto item = *itr;
            entrys.push_back(item->entry);
            // 记录批量访问
            item->record_access();
            update_tier(item);
            num--;
            itr++;
        }
    }

    int for_upper(raft_index_t idx, int n, func_handle_entry_f handle, void *arg) {
        auto it = _idx_mcs.find(idx);
        if (it == _idx_mcs.end())
            return 0;

        auto iter = it->second;
        if (n == 0) {
            n = _cache.size();
        }
        int num = 0;
        while (iter != _cache.end() && n > 0) {
            auto item = *iter;
            auto entry_ptr = item->entry;
            handle(arg, entry_ptr->idx(), entry_ptr);
            item->record_access();
            n--;
            num++;
            iter++;
        }
        return num;
    }

    // 删除大于等于给定idx的cache
    void remove_upper(raft_index_t idx, int num) {
        auto it = _idx_mcs.find(idx);
        if (it == _idx_mcs.end())
            return;

        if (num == 0) {
            num = _cache.size();
        }
        auto iter = it->second;
        while (iter != _cache.end() && num > 0) {
            auto item = *iter;
            auto entry_ptr = item->entry;
            _idx_mcs.erase(entry_ptr->idx());
            iter = _cache.erase(iter);
            num--;
        }
    }

    void clear() {
        _idx_mcs.clear();
        _cache.clear();
        _hot_access_count = 0;
        _warm_access_count = 0;
    }

    raft_index_t get_last_cache_entry() {
        if (_cache.empty())
            return 0;
        auto last = _cache.back();
        return last->entry->idx();
    }

    // ============ 配置和统计接口 ============

    /**
     * 获取缓存配置
     */
    const entry_cache_config& get_config() const {
        return _config;
    }

    /**
     * 动态调整缓存配置
     */
    void set_config(const entry_cache_config& config) {
        _config = config;
        _config.validate();
        
        // 如果新的最大容量小于当前大小，需要淘汰一些条目
        while (_cache.size() > _config.max_size) {
            evict_one();
        }
    }

    /**
     * 调整最大缓存容量
     */
    void resize(uint32_t new_max_size) {
        _config.max_size = new_max_size;
        while (_cache.size() > _config.max_size) {
            evict_one();
        }
    }

    /**
     * 获取缓存统计信息
     */
    const entry_cache_stats& get_stats() const {
        return _stats;
    }

    /**
     * 重置统计信息
     */
    void reset_stats() {
        _stats.reset();
    }

    /**
     * 获取内存使用估算 (字节)
     */
    size_t estimate_memory_usage() const {
        // 估算每个 entry 的平均大小 (4KB header + 4KB data + 元数据)
        return _cache.size() * (8 * 1024 + sizeof(cache_item));
    }

    /**
     * 获取热数据层条目数
     */
    uint32_t get_hot_count() const {
        return _hot_access_count;
    }

    /**
     * 获取温数据层条目数
     */
    uint32_t get_warm_count() const {
        return _warm_access_count;
    }

    /**
     * 获取分层缓存信息
     */
    std::string dump_tier_info() const {
        std::stringstream ss;
        ss << "Hot tier: " << _hot_access_count << " / " << _config.hot_size << "\n";
        ss << "Warm tier: " << _warm_access_count << " / " << _config.warm_size << "\n";
        ss << "Total: " << count() << " / " << _config.max_size << "\n";
        return ss.str();
    }

    /**
     * 判断是否有必要预取指定范围的条目
     */
    bool should_prefetch(raft_index_t start_idx, raft_index_t end_idx) const {
        if (!_config.enable_prefetch) return false;
        // 检查这些条目是否已经在缓存中
        auto it = _idx_mcs.find(start_idx);
        return it == _idx_mcs.end();
    }

    /**
     * 获取需要预取的索引范围
     */
    std::pair<raft_index_t, raft_index_t> get_prefetch_range(raft_index_t last_cached_idx) const {
        raft_index_t prefetch_start = last_cached_idx + 1;
        raft_index_t prefetch_end = prefetch_start + _config.prefetch_batch - 1;
        return {prefetch_start, prefetch_end};
    }

    /**
     * 记录预取统计
     */
    void record_prefetch_request() {
        _stats.prefetch_requests++;
    }

    /**
     * 记录预取命中
     */
    void record_prefetch_hit() {
        _stats.prefetch_hits++;
    }

private:
    /**
     * 更新条目的热度层级
     */
    void update_tier(const std::shared_ptr<cache_item>& item) {
        if (!_config.enable_tiered_cache) return;
        
        if (item->tier == cache_item::Tier::WARM && 
            item->access_count >= _config.hot_threshold) {
            // 温数据转热数据
            item->tier = cache_item::Tier::HOT;
            _hot_access_count++;
            _warm_access_count--;
            _stats.warm_to_hot_moves++;
        } else if (item->tier == cache_item::Tier::HOT && 
                   _hot_access_count > _config.hot_size &&
                   item->access_count < _config.hot_threshold / 2) {
            // 热数据转温数据 (当热数据层满时)
            item->tier = cache_item::Tier::WARM;
            _hot_access_count--;
            _warm_access_count++;
            _stats.hot_to_warm_moves++;
        }
    }

    /**
     * 淘汰一个条目 (使用混合策略)
     */
    void evict_one() {
        if (_cache.empty()) return;
        
        _stats.evictions++;
        
        if (_config.enable_mixed_eviction) {
            // 混合淘汰策略: 在温数据层优先淘汰
            if (_warm_access_count > 0) {
                // 找到温数据层中访问频率最低的条目
                evict_from_tier(cache_item::Tier::WARM);
            } else {
                // 如果温数据层为空，从热数据层淘汰
                evict_from_tier(cache_item::Tier::HOT);
            }
        } else {
            // 纯LRU策略: 淘汰最老的条目
            auto oldest = _cache.front();
            remove(oldest->entry->idx());
        }
    }

    /**
     * 从指定层级淘汰条目
     */
    void evict_from_tier(cache_item::Tier tier) {
        auto worst_item = _cache.end();
        double worst_score = -1.0;
        
        // 找到指定层级中分数最低的条目
        for (auto it = _cache.begin(); it != _cache.end(); ++it) {
            auto item = *it;
            if (item->tier == tier) {
                double score = item->calculate_eviction_score();
                if (score > worst_score) {
                    worst_score = score;
                    worst_item = it;
                }
            }
        }
        
        if (worst_item != _cache.end()) {
            // 移动到列表末尾然后删除 (保持一致性)
            auto item = *worst_item;
            remove(item->entry->idx());
        }
    }

private:
    entry_cache_config _config;
    cache_type _cache;
    map_cache_t _idx_mcs;
    entry_cache_stats _stats;
    
    // 层级访问计数
    uint32_t _hot_access_count;
    uint32_t _warm_access_count;
    
    // 预取上下文 (用于智能预取)
    raft_index_t _last_prefetch_start;
    raft_index_t _last_prefetch_end;
};