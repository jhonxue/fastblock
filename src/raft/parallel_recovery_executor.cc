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

#include "parallel_recovery_executor.h"
#include "raft_server.h"

parallel_recovery_executor::parallel_recovery_executor()
    : _raft(nullptr), _num_shards(4), _batch_size(16) {
}

parallel_recovery_executor::~parallel_recovery_executor() {
    stop();
}

int parallel_recovery_executor::init(raft_server_t* raft, const raft::recovery_scheduler_config& config) {
    _raft = raft;
    _num_shards = config.max_concurrent_pg;
    _batch_size = config.batch_size;
    
    SPDK_INFOLOG(pg_group, "Parallel recovery executor initialized with %d shards, batch size %d\n",
            _num_shards, _batch_size);
    
    return 0;
}

void parallel_recovery_executor::start() {
    _running = true;
    SPDK_INFOLOG(pg_group, "Parallel recovery executor started\n");
}

void parallel_recovery_executor::stop() {
    _running = false;
    _is_recovering = false;
    SPDK_INFOLOG(pg_group, "Parallel recovery executor stopped\n");
}

int parallel_recovery_executor::execute_parallel_recovery(std::shared_ptr<raft_node> node, 
                                                         recovery_callback completed_cb) {
    if (!_running.load() || !_raft) {
        SPDK_ERRLOG("Recovery executor not running or not initialized\n");
        return -1;
    }
    
    if (!raft::raft_server_t::raft_is_leader()) {
        SPDK_WARNLOG("Cannot start recovery: not the leader\n");
        return -1;
    }
    
    // 创建恢复上下文
    auto ctx = std::make_shared<parallel_recovery_context>();
    ctx->target_node = node;
    ctx->completion_cb = completed_cb;
    
    {
        std::lock_guard<std::mutex> lock(_ctx_mutex);
        _current_ctx = ctx;
    }
    
    // 计算恢复范围
    raft_index_t next_idx = node->raft_node_get_next_idx();
    raft_index_t current_idx = _raft->raft_get_current_idx();
    
    if (next_idx >= current_idx) {
        SPDK_DEBUGLOG(pg_group, "Node %d already up to date, no recovery needed\n", 
                node->raft_node_get_id());
        if (completed_cb) {
            completed_cb(_raft->raft_get_pool_id(), _raft->raft_get_pg_id(), true, "");
        }
        return 0;
    }
    
    _total_entries = current_idx - next_idx + 1;
    _recovered_entries = 0;
    
    // 创建数据分片进行并行恢复
    ctx->shards = create_data_shards(next_idx, current_idx, _num_shards);
    ctx->start_time = std::chrono::steady_clock::now();
    
    // 开始并行恢复
    for (const auto& shard : ctx->shards) {
        execute_shard_recovery(shard, ctx);
    }
    
    _is_recovering = true;
    
    SPDK_DEBUGLOG(pg_group, "Started parallel recovery for node %d with %lu shards, "
            "entries [%ld - %ld]\n", node->raft_node_get_id(), ctx->shards.size(), 
            next_idx, current_idx);
    
    return 0;
}

void parallel_recovery_executor::schedule_next_batch(std::shared_ptr<raft_node> node) {
    if (!_running.load() || !_is_recovering.load()) {
        return;
    }
    
    std::shared_ptr<parallel_recovery_context> ctx;
    {
        std::lock_guard<std::mutex> lock(_ctx_mutex);
        ctx = _current_ctx;
    }
    
    if (!ctx) {
        return;
    }
    
    // 查找还未开始的shard并执行
    for (auto& shard : ctx->shards) {
        if (!shard.is_recovering && !shard.is_completed) {
            execute_shard_recovery(shard, ctx);
            break;
        }
    }
}

void parallel_recovery_executor::execute_shard_recovery(const data_shard& shard, 
                                                        std::shared_ptr<parallel_recovery_context> ctx) {
    if (!_running.load()) {
        return;
    }
    
    // 使用常量表达式定义每次恢复的最大条目数
    constexpr long recovery_max_entry_num = 100;
    
    // 增加活跃操作计数
    {
        std::lock_guard<std::mutex> lock(_operation_mutex);
        _active_operations++;
    }
    
    // 计算此shard需要恢复的条目范围
    raft_index_t shard_start = shard.start_idx;
    raft_index_t shard_end = shard.end_idx;
    
    SPDK_DEBUGLOG(pg_group, "Executing shard recovery [%ld - %ld] for node %d\n",
            shard_start, shard_end, ctx->target_node->raft_node_get_id());
    
    // 启动异步恢复任务
    std::thread([this, shard_start, shard_end, ctx]() {
        auto node = ctx->target_node;
        raft_index_t current_idx = shard_start;
        
        // 分批恢复，每次恢复recovery_max_entry_num个条目
        while (current_idx <= shard_end && _running.load()) {
            raft_index_t batch_end = std::min(current_idx + recovery_max_entry_num - 1, shard_end);
            
            // 执行条目恢复
            execute_entry_recovery(current_idx, batch_end, node, ctx);
            
            current_idx = batch_end + 1;
            
            // 短暂休眠以允许其他任务执行
            if (current_idx <= shard_end) {
                std::this_thread::sleep_for(std::chrono::microseconds(100));
            }
        }
        
        // 减少活跃操作计数
        {
            std::lock_guard<std::mutex> lock(_operation_mutex);
            _active_operations--;
        }
        
        // 标记shard完成
        ctx->completed_shards++;
        
        // 检查是否全部完成
        handle_recovery_completion(ctx, true);
    }).detach();
}

void parallel_recovery_executor::execute_entry_recovery(raft_index_t start_idx, raft_index_t end_idx,
                                                       std::shared_ptr<raft_node> node,
                                                       std::shared_ptr<parallel_recovery_context> ctx) {
    if (!_raft || !_running.load()) {
        return;
    }
    
    // 检查冲突
    // 这里简化处理，实际应用中需要根据具体的对象信息进行冲突检测
    auto log = _raft->raft_get_log();
    std::vector<std::shared_ptr<raft_entry_t>> entries;
    log->log_get_from_idx(start_idx, end_idx - start_idx + 1, entries);
    
    if (entries.empty()) {
        // 尝试从磁盘恢复
        raft_get_log()->disk_read(
            start_idx,
            end_idx,
            [this, start_idx, end_idx, node, ctx](std::vector<raft_entry_t>&& disk_entries, int rberrno) {
                if (rberrno != 0) {
                    SPDK_ERRLOG("Failed to read entries from disk [%ld - %ld]\n", start_idx, end_idx);
                    ctx->failed_shards++;
                    return;
                }
                
                // 发送恢复的entries
                send_recovery_entries(std::move(disk_entries), node, ctx);
            });
        return;
    }
    
    // 发送恢复的entries
    send_recovery_entries(std::move(entries), node, ctx);
}

void parallel_recovery_executor::send_recovery_entries(std::vector<std::shared_ptr<raft_entry_t>> entries,
                                                      std::shared_ptr<raft_node> node,
                                                      std::shared_ptr<parallel_recovery_context> ctx) {
    if (!_raft || entries.empty()) {
        return;
    }
    
    raft_index_t first_idx = entries.front()->get_index();
    raft_index_t last_idx = entries.back()->get_index();
    
    // 创建append entries消息
    msg_appendentries_t* ae = _raft->create_appendentries(node, first_idx);
    
    for (auto& entry : entries) {
        auto entry_ptr = ae->add_entries();
        *entry_ptr = *entry;
        
        // 检测并记录可能有冲突的对象
        // 注意：这里需要根据实际的应用逻辑来检测冲突
        // 比如检查entry中的对象名称
    }
    
    // 发送entries
    auto& client = _raft->raft_get_client_proto();
    int ret = client.send_appendentries(_raft, node->raft_node_get_id(), ae);
    
    if (ret == err::E_SUCCESS) {
        // 更新进度
        _recovered_entries += entries.size();
        
        // 更新节点的match idx
        node->raft_node_set_match_idx(last_idx);
        
        SPDK_DEBUGLOG(pg_group, "Sent %lu entries [%ld - %ld] to node %d\n",
                entries.size(), first_idx, last_idx, node->raft_node_get_id());
    } else {
        SPDK_WARNLOG("Failed to send entries to node %d: %d\n", node->raft_node_get_id(), ret);
    }
}

void parallel_recovery_executor::handle_recovery_completion(std::shared_ptr<parallel_recovery_context> ctx, 
                                                           bool success) {
    // 检查是否所有shard都已完成
    int total_shards = ctx->shards.size();
    int completed = ctx->completed_shards.load();
    int failed = ctx->failed_shards.load();
    
    if (completed + failed < total_shards) {
        return;
    }
    
    // 计算恢复时间
    auto end_time = std::chrono::steady_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(
        end_time - ctx->start_time).count();
    
    bool all_success = (failed == 0);
    
    // 清理冲突跟踪
    cleanup_conflict_tracking();
    
    SPDK_INFOLOG(pg_group, "Parallel recovery completed for node %d: %d/%d shards succeeded, "
            "time: %ld ms, entries recovered: %ld/%ld\n",
            ctx->target_node->raft_node_get_id(), completed, total_shards,
            duration, _recovered_entries.load(), _total_entries.load());
    
    // 执行回调
    if (ctx->completion_cb) {
        ctx->completion_cb(_raft->raft_get_pool_id(), _raft->raft_get_pg_id(), 
                          all_success, all_success ? "" : "partial failure");
    }
    
    _is_recovering = false;
}

std::vector<parallel_recovery_executor::data_shard> 
parallel_recovery_executor::create_data_shards(raft_index_t start_idx, raft_index_t end_idx, int num_shards) {
    std::vector<data_shard> shards;
    
    if (num_shards <= 0 || start_idx > end_idx) {
        return shards;
    }
    
    raft_index_t total_entries = end_idx - start_idx + 1;
    raft_index_t entries_per_shard = total_entries / num_shards;
    
    if (entries_per_shard == 0) {
        entries_per_shard = 1;
        num_shards = total_entries;
    }
    
    for (int i = 0; i < num_shards; i++) {
        data_shard shard;
        shard.start_idx = start_idx + i * entries_per_shard;
        
        if (i == num_shards - 1) {
            // 最后一个shard包含剩余的所有条目
            shard.end_idx = end_idx;
        } else {
            shard.end_idx = shard.start_idx + entries_per_shard - 1;
        }
        
        shard.size = shard.end_idx - shard.start_idx + 1;
        shards.push_back(shard);
    }
    
    SPDK_DEBUGLOG(pg_group, "Created %d data shards for range [%ld - %ld]\n",
            (int)shards.size(), start_idx, end_idx);
    
    return shards;
}

bool parallel_recovery_executor::detect_conflict(const std::string& object_name, raft_index_t entry_idx) {
    std::lock_guard<std::mutex> lock(_conflict_mutex);
    
    auto it = _conflict_map.find(object_name);
    if (it != _conflict_map.end()) {
        // 检测到同一个对象在短时间内有不同的entry
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - it->second.time).count();
        
        if (elapsed < 1000) {  // 1秒内的冲突检测阈值
            return true;
        }
    }
    
    return false;
}

void parallel_recovery_executor::update_conflict_tracking(const std::string& object_name, 
                                                          raft_index_t entry_idx) {
    std::lock_guard<std::mutex> lock(_conflict_mutex);
    
    // 清理过期的条目
    if (_conflict_map.size() > _max_conflict_entries) {
        auto it = _conflict_map.begin();
        while (it != _conflict_map.end()) {
            auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(
                std::chrono::steady_clock::now() - it->second.time).count();
            if (elapsed > 10) {  // 10秒过期
                it = _conflict_map.erase(it);
            } else {
                ++it;
            }
        }
    }
    
    _conflict_map[object_name] = {object_name, entry_idx, std::chrono::steady_clock::now()};
}

void parallel_recovery_executor::cleanup_conflict_tracking() {
    std::lock_guard<std::mutex> lock(_conflict_mutex);
    _conflict_map.clear();
}

raft::recovery_progress parallel_recovery_executor::get_progress() const {
    raft::recovery_progress progress;
    
    progress.pool_id = _raft ? _raft->raft_get_pool_id() : 0;
    progress.pg_id = _raft ? _raft->raft_get_pg_id() : 0;
    progress.current_index = _recovered_entries.load();
    progress.total_bytes = _total_entries.load();
    progress.active_operations = _active_operations.load();
    
    if (_total_entries.load() > 0) {
        progress.progress_percent = (float)_recovered_entries.load() / _total_entries.load() * 100.0f;
    }
    
    // 计算预估剩余时间
    if (_is_recovering.load()) {
        auto elapsed = std::chrono::steady_clock::now() - 
            (_current_ctx ? _current_ctx->start_time : std::chrono::steady_clock::now());
        auto elapsed_sec = std::chrono::duration_cast<std::chrono::seconds>(elapsed).count();
        
        auto recovered = _recovered_entries.load();
        if (recovered > 0 && elapsed_sec > 0) {
            float rate = (float)recovered / elapsed_sec;
            auto remaining = (size_t)((_total_entries.load() - recovered) / rate);
            progress.estimated_time_remaining = std::chrono::seconds(remaining);
        }
    }
    
    return progress;
}

void parallel_recovery_executor::set_completion_callback(recovery_callback cb) {
    std::lock_guard<std::mutex> lock(_callback_mutex);
    _completion_callback = cb;
}

void parallel_recovery_executor::optimize_schedule_order(uint64_t pool_id, uint64_t pg_id, 
                                                         std::shared_ptr<raft_node> target_node) {
    // 根据数据局部性优化调度顺序
    // PG的数据通常按照一致性哈希分布，可以根据目标节点的物理位置优化调度
    
    std::lock_guard<std::mutex> lock(_schedule_mutex);
    
    // 计算PG的调度优先级
    // 距离目标节点更近的PG可以优先恢复
    auto key = std::make_pair(pool_id, pg_id);
    _pg_schedule_priority[pool_id][pg_id] = 0;  // 初始化优先级
}

// Recovery Coordinator implementation

void recovery_coordinator::register_recovery_task(uint64_t pool_id, uint64_t pg_id, int priority) {
    std::lock_guard<std::mutex> lock(_mutex);
    
    uint64_t task_id = (pool_id << 32) | pg_id;
    
    // 检查是否已存在
    if (_active_tasks_set.find(task_id) != _active_tasks_set.end()) {
        return;
    }
    
    task_info info(pool_id, pg_id, priority);
    _pending_tasks.push(info);
    _task_priorities[task_id] = priority;
    
    SPDK_DEBUGLOG(pg_group, "Registered recovery task for pool %lu pg %lu priority %d\n",
            pool_id, pg_id, priority);
    
    _cv.notify_one();
}

void recovery_coordinator::unregister_recovery_task(uint64_t pool_id, uint64_t pg_id) {
    std::lock_guard<std::mutex> lock(_mutex);
    
    uint64_t task_id = (pool_id << 32) | pg_id;
    _active_tasks_set.erase(task_id);
    _task_priorities.erase(task_id);
    
    SPDK_DEBUGLOG(pg_group, "Unregistered recovery task for pool %lu pg %lu\n", pool_id, pg_id);
}

uint64_t recovery_coordinator::get_next_task() {
    std::lock_guard<std::mutex> lock(_mutex);
    
    // 检查是否允许启动新任务
    if (_active_tasks.load() >= MAX_CONCURRENT_RECOVERIES) {
        return 0;
    }
    
    if (_pending_tasks.empty()) {
        return 0;
    }
    
    auto task = _pending_tasks.top();
    _pending_tasks.pop();
    
    return task.task_id;
}

bool recovery_coordinator::can_start_recovery(uint64_t pool_id, uint64_t pg_id) {
    std::lock_guard<std::mutex> lock(_mutex);
    
    if (_active_tasks.load() >= MAX_CONCURRENT_RECOVERIES) {
        return false;
    }
    
    uint64_t task_id = (pool_id << 32) | pg_id;
    
    // 检查是否有依赖任务正在执行
    for (auto active_id : _active_tasks_set) {
        // 这里可以实现更复杂的依赖检查逻辑
        // 比如检查是否有共享资源的冲突
    }
    
    return true;
}

void recovery_coordinator::mark_task_started(uint64_t pool_id, uint64_t pg_id) {
    std::lock_guard<std::mutex> lock(_mutex);
    
    uint64_t task_id = (pool_id << 32) | pg_id;
    _active_tasks_set.insert(task_id);
    _active_tasks++;
    
    SPDK_DEBUGLOG(pg_group, "Marked task started for pool %lu pg %lu, active: %d\n",
            pool_id, pg_id, _active_tasks.load());
}

void recovery_coordinator::mark_task_completed(uint64_t pool_id, uint64_t pg_id) {
    std::lock_guard<std::mutex> lock(_mutex);
    
    uint64_t task_id = (pool_id << 32) | pg_id;
    _active_tasks_set.erase(task_id);
    
    if (_active_tasks.load() > 0) {
        _active_tasks--;
    }
    
    SPDK_DEBUGLOG(pg_group, "Marked task completed for pool %lu pg %lu, active: %d\n",
            pool_id, pg_id, _active_tasks.load());
    
    _cv.notify_one();
}

int recovery_coordinator::get_task_priority(uint64_t pool_id, uint64_t pg_id) const {
    uint64_t task_id = (pool_id << 32) | pg_id;
    auto it = _task_priorities.find(task_id);
    
    if (it != _task_priorities.end()) {
        return it->second;
    }
    
    return 0;
}