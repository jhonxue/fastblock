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

#include <atomic>
#include <vector>
#include <map>
#include <queue>
#include <set>
#include <memory>
#include <functional>
#include <future>

#include "raft/raft.h"
#include "raft/recovery_scheduler.h"
#include "spdk/log.h"

/**
 * @brief 并行恢复执行器
 * 
 * 负责实际执行并行恢复操作，支持：
 * 1. 多个PG之间的并行恢复
 * 2. 每个PG内部多个对象的并行恢复
 * 3. 数据分片并行拉取
 * 4. 冲突检测和处理
 * 5. 恢复进度协调
 */
class parallel_recovery_executor {
public:
    using recovery_callback = std::function<void(uint64_t, uint64_t, bool, const std::string&)>;
    
    /**
     * @brief 构造函数
     */
    parallel_recovery_executor();
    
    /**
     * @brief 析构函数
     */
    ~parallel_recovery_executor();
    
    /**
     * @brief 初始化执行器
     * @param raft RAFT服务器
     * @param config 配置参数
     * @return 成功返回0
     */
    int init(raft_server_t* raft, const raft::recovery_scheduler_config& config);
    
    /**
     * @brief 启动执行器
     */
    void start();
    
    /**
     * @brief 停止执行器
     */
    void stop();
    
    /**
     * @brief 执行并行恢复
     * @param node 目标节点
     * @param completed_cb 完成回调
     * @return 成功返回0
     */
    int execute_parallel_recovery(std::shared_ptr<raft_node> node, recovery_callback completed_cb);
    
    /**
     * @brief 调度下一个恢复批次
     * @param node 目标节点
     */
    void schedule_next_batch(std::shared_ptr<raft_node> node);
    
    /**
     * @brief 获取当前恢复进度
     * @return 恢复进度
     */
    raft::recovery_progress get_progress() const;
    
    /**
     * @brief 设置完成回调
     * @param cb 回调函数
     */
    void set_completion_callback(recovery_callback cb);
    
    /**
     * @brief 检查是否正在恢复
     * @return 是否正在恢复
     */
    bool is_recovering() const { return _is_recovering.load(); }
    
    /**
     * @brief 获取已恢复的entry数量
     * @return 已恢复的entry数量
     */
    raft_index_t get_recovered_entries() const { return _recovered_entries.load(); }
    
    /**
     * @brief 更新调度方向（根据实际PG分布优化调度顺序）
     * @param pool_id 池ID
     * @param pg_id PG ID
     * @param target_node 目标节点
     */
    void optimize_schedule_order(uint64_t pool_id, uint64_t pg_id, std::shared_ptr<raft_node> target_node);

private:
    /**
     * @brief 数据分片信息
     */
    struct data_shard {
        raft_index_t start_idx;      // 分片起始索引
        raft_index_t end_idx;        // 分片结束索引
        size_t size;                 // 分片大小
        std::vector<std::string> object_names;  // 包含的对象
        bool is_recovering;          // 是否正在恢复
        bool is_completed;           // 是否已完成
        
        data_shard() : start_idx(0), end_idx(0), size(0), is_recovering(false), is_completed(false) {}
    };
    
    /**
     * @brief 并发恢复上下文
     */
    struct parallel_recovery_context {
        std::shared_ptr<raft_node> target_node;
        std::vector<data_shard> shards;  // 数据分片
        std::atomic<int> active_shards{0};
        std::atomic<int> completed_shards{0};
        std::atomic<int> failed_shards{0};
        std::chrono::steady_clock::time_point start_time;
        recovery_callback completion_cb;
        
        parallel_recovery_context() : start_time(std::chrono::steady_clock::now()) {}
    };
    
    /**
     * @brief 执行单个分片恢复
     */
    void execute_shard_recovery(const data_shard& shard, std::shared_ptr<parallel_recovery_context> ctx);
    
    /**
     * @brief 执行条目恢复任务
     */
    void execute_entry_recovery(raft_index_t start_idx, raft_index_t end_idx,
                               std::shared_ptr<raft_node> node,
                               std::shared_ptr<parallel_recovery_context> ctx);
    
    /**
     * @brief 处理恢复完成事件
     */
    void handle_recovery_completion(std::shared_ptr<parallel_recovery_context> ctx, bool success);
    
    /**
     * @brief 创建数据分片
     */
    std::vector<data_shard> create_data_shards(raft_index_t start_idx, raft_index_t end_idx, int num_shards);
    
    /**
     * @brief 检测数据冲突
     */
    bool detect_conflict(const std::string& object_name, raft_index_t entry_idx);
    
    /**
     * @brief 更新冲突跟踪
     */
    void update_conflict_tracking(const std::string& object_name, raft_index_t entry_idx);
    
    /**
     * @brief 清理冲突跟踪
     */
    void cleanup_conflict_tracking();
    
    raft_server_t* _raft;
    std::atomic<bool> _running{false};
    std::atomic<bool> _is_recovering{false};
    
    // 分片配置
    int _num_shards;
    int _batch_size;
    
    // 进度跟踪
    std::atomic<raft_index_t> _recovered_entries{0};
    std::atomic<raft_index_t> _total_entries{0};
    std::atomic<size_t> _bytes_recovered{0};
    
    // 并发控制
    std::atomic<int32_t> _active_operations{0};
    std::mutex _operation_mutex;
    
    // 冲突跟踪
    struct conflict_entry {
        std::string object_name;
        raft_index_t entry_idx;
        std::chrono::steady_clock::time_point time;
    };
    std::map<std::string, conflict_entry> _conflict_map;
    std::mutex _conflict_mutex;
    const size_t _max_conflict_entries = 10000;
    
    // 当前恢复上下文
    std::shared_ptr<parallel_recovery_context> _current_ctx;
    std::mutex _ctx_mutex;
    
    // 完成回调
    recovery_callback _completion_callback;
    std::mutex _callback_mutex;
    
    // 调度顺序优化
    std::map<uint64_t, std::map<uint64_t, int>> _pg_schedule_priority;
    std::mutex _schedule_mutex;
};

/**
 * @brief 恢复协调器
 * 
 * 负责多个PG之间的恢复协调，避免资源竞争和冲突
 */
class recovery_coordinator {
public:
    recovery_coordinator() = default;
    ~recovery_coordinator() = default;
    
    /**
     * @brief 注册恢复任务
     * @param pool_id 池ID
     * @param pg_id PG ID
     * @param priority 优先级
     */
    void register_recovery_task(uint64_t pool_id, uint64_t pg_id, int priority);
    
    /**
     * @brief 注销恢复任务
     * @param pool_id 池ID
     * @param pg_id PG ID
     */
    void unregister_recovery_task(uint64_t pool_id, uint64_t pg_id);
    
    /**
     * @brief 获取下一个调度任务
     * @return 任务标识（pool_id << 32 | pg_id），无任务返回0
     */
    uint64_t get_next_task();
    
    /**
     * @brief 检查是否可以开始特定PG的恢复
     * @param pool_id 池ID
     * @param pg_id PG ID
     * @return 可以开始返回true
     */
    bool can_start_recovery(uint64_t pool_id, uint64_t pg_id);
    
    /**
     * @brief 获取当前活跃的恢复任务数量
     * @return 活跃任务数
     */
    int get_active_count() const { return _active_tasks.load(); }
    
    /**
     * @brief 标记任务开始
     * @param pool_id 池ID
     * @param pg_id PG ID
     */
    void mark_task_started(uint64_t pool_id, uint64_t pg_id);
    
    /**
     * @brief 标记任务完成
     * @param pool_id 池ID
     * @param pg_id PG ID
     */
    void mark_task_completed(uint64_t pool_id, uint64_t pg_id);
    
    /**
     * @brief 获取任务优先级
     * @param pool_id 池ID
     * @param pg_id PG ID
     * @return 优先级
     */
    int get_task_priority(uint64_t pool_id, uint64_t pg_id) const;

private:
    struct task_info {
        uint64_t pool_id;
        uint64_t pg_id;
        int priority;
        uint64_t task_id;  // pool_id << 32 | pg_id
        std::chrono::steady_clock::time_point submit_time;
        
        task_info(uint64_t pool, uint64_t pg, int prio)
            : pool_id(pool), pg_id(pg), priority(prio),
              task_id((pool << 32) | pg),
              submit_time(std::chrono::steady_clock::now()) {}
        
        bool operator<(const task_info& other) const {
            // 优先级高的先调度，优先级相同时提交时间早的先调度
            if (priority != other.priority) {
                return priority > other.priority;  // 注意：priority值越大优先级越高
            }
            return submit_time < other.submit_time;
        }
    };
    
    std::priority_queue<task_info> _pending_tasks;
    std::set<uint64_t> _active_tasks_set;
    std::map<uint64_t, int> _task_priorities;
    
    std::mutex _mutex;
    std::condition_variable _cv;
    std::atomic<int> _active_tasks{0};
    
    static constexpr int MAX_CONCURRENT_RECOVERIES = 4;
};