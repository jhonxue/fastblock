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
#include <memory>
#include <vector>
#include <queue>
#include <mutex>
#include <condition_variable>
#include <functional>
#include <thread>
#include <chrono>

#include "raft/raft.h"
#include "spdk/log.h"

constexpr int32_t DEFAULT_RECOVERY_POOL_SIZE = 4;           // 默认恢复线程池大小
constexpr int32_t DEFAULT_RECOVERY_MAX_CONCURRENT_PG = 8;   // 最大并发恢复的PG数量
constexpr int32_t DEFAULT_RECOVERY_MAX_OBJECTS_PER_PG = 16;  // 每个PG最大并发恢复对象数
constexpr int32_t DEFAULT_RECOVERY_THROTTLE_BPS = 10485760;  // 默认带宽限制 10MB/s

namespace raft {

/**
 * @brief 并行恢复任务状态
 */
enum class recovery_task_state {
    PENDING,      // 等待调度
    RUNNING,      // 正在执行
    COMPLETED,    // 已完成
    FAILED,       // 失败
    CANCELLED     // 取消
};

/**
 * @brief 单个对象恢复任务
 */
struct object_recovery_task {
    std::string object_name;
    raft_index_t entry_index;      // 对应的raft entry index
    uint32_t chunk_idx;            // 分块索引
    uint32_t total_chunks;         // 总分块数
    void* buffer;                  // 用于存储数据的缓冲区
    size_t buffer_size;
    
    object_recovery_task() 
        : entry_index(0), chunk_idx(0), total_chunks(1), buffer(nullptr), buffer_size(0) {}
};

/**
 * @brief PG级别的恢复任务
 */
struct pg_recovery_task {
    uint64_t pool_id;
    uint64_t pg_id;
    std::shared_ptr<raft_node> target_node;
    raft_index_t start_index;
    raft_index_t end_index;
    std::vector<object_recovery_task> object_tasks;
    std::atomic<recovery_task_state> state{recovery_task_state::PENDING};
    std::atomic<int> active_object_recoveries{0};   // 当前活动的对象恢复数
    std::atomic<int> completed_object_recoveries{0}; // 已完成的对象恢复数
    std::atomic<int> failed_object_recoveries{0};   // 失败的对象恢复数
    std::chrono::steady_clock::time_point start_time;
    std::chrono::steady_clock::time_point end_time;
    
    pg_recovery_task(uint64_t pool, uint64_t pg, std::shared_ptr<raft_node> node,
                     raft_index_t start, raft_index_t end)
        : pool_id(pool), pg_id(pg), target_node(node), start_index(start), end_index(end) {}
};

/**
 * @brief 恢复进度信息
 */
struct recovery_progress {
    uint64_t pool_id;
    uint64_t pg_id;
    uint32_t node_id;
    raft_index_t current_index;
    raft_index_t target_index;
    float progress_percent;
    size_t bytes_recovered;
    size_t total_bytes;
    uint32_t active_operations;
    std::chrono::seconds estimated_time_remaining;
    
    recovery_progress() 
        : pool_id(0), pg_id(0), node_id(0), current_index(0), target_index(0),
          progress_percent(0.0f), bytes_recovered(0), total_bytes(0), active_operations(0) {}
};

/**
 * @brief 恢复统计信息
 */
struct recovery_statistics {
    std::atomic<uint64_t> total_recoveries{0};
    std::atomic<uint64_t> completed_recoveries{0};
    std::atomic<uint64_t> failed_recoveries{0};
    std::atomic<uint64_t> total_bytes_recovered{0};
    std::atomic<uint64_t> total_objects_recovered{0};
    std::atomic<uint64_t> active_recoveries{0};
    std::atomic<uint64_t> peak_concurrent_recoveries{0};
    
    // 时间统计（毫秒）
    std::atomic<uint64_t> total_recovery_time_ms{0};
    std::atomic<uint64_t> avg_recovery_time_ms{0};
    
    void record_completion(bool success, uint64_t time_ms, size_t bytes, uint32_t objects);
};

/**
 * @brief 恢复调度器配置
 */
struct recovery_scheduler_config {
    int32_t pool_size;              // 线程池大小
    int32_t max_concurrent_pg;      // 最大并发PG恢复数
    int32_t max_objects_per_pg;    // 每个PG最大并发对象数
    int32_t throttle_bps;           // 带宽限制（字节/秒）
    int32_t batch_size;             // 批处理大小
    int32_t queue_depth;            // 任务队列深度
    
    recovery_scheduler_config()
        : pool_size(DEFAULT_RECOVERY_POOL_SIZE),
          max_concurrent_pg(DEFAULT_RECOVERY_MAX_CONCURRENT_PG),
          max_objects_per_pg(DEFAULT_RECOVERY_MAX_OBJECTS_PER_PG),
          throttle_bps(DEFAULT_RECOVERY_THROTTLE_BPS),
          batch_size(16),
          queue_depth(256) {}
};

/**
 * @brief 并行恢复调度器
 * 
 * 负责管理并行恢复的调度和执行，主要功能：
 * 1. 多PG并行恢复
 * 2. 单PG内多对象并行恢复
 * 3. 恢复进度追踪
 * 4. 带宽限制和流量控制
 * 5. 恢复统计和监控
 */
class recovery_scheduler {
public:
    /**
     * @brief 获取单例实例
     */
    static recovery_scheduler& instance();
    
    /**
     * @brief 初始化调度器
     * @param config 配置参数
     * @return 成功返回0
     */
    int init(const recovery_scheduler_config& config);
    
    /**
     * @brief 停止调度器
     */
    void shutdown();
    
    /**
     * @brief 提交并行恢复任务
     * @param pool_id 池ID
     * @param pg_id PG ID
     * @param node 目标节点
     * @param start_index 起始索引
     * @param end_index 结束索引
     * @return 任务ID，失败返回-1
     */
    int submit_recovery_task(uint64_t pool_id, uint64_t pg_id,
                            std::shared_ptr<raft_node> node,
                            raft_index_t start_index, raft_index_t end_index);
    
    /**
     * @brief 提交单个对象恢复任务
     * @param task 对象恢复任务
     * @param pg_task PG任务指针
     * @param callback 完成回调
     * @return 成功返回0
     */
    int submit_object_recovery(object_recovery_task&& task,
                             std::shared_ptr<pg_recovery_task> pg_task,
                             std::function<void(bool, const std::string&)> callback);
    
    /**
     * @brief 取消恢复任务
     * @param pool_id 池ID
     * @param pg_id PG ID
     * @return 成功返回0
     */
    int cancel_recovery_task(uint64_t pool_id, uint64_t pg_id);
    
    /**
     * @brief 暂停恢复任务
     * @param pool_id 池ID
     * @param pg_id PG ID
     * @return 成功返回0
     */
    int pause_recovery_task(uint64_t pool_id, uint64_t pg_id);
    
    /**
     * @brief 恢复暂停的任务
     * @param pool_id 池ID
     * @param pg_id PG ID
     * @return 成功返回0
     */
    int resume_recovery_task(uint64_t pool_id, uint64_t pg_id);
    
    /**
     * @brief 获取恢复进度
     * @param pool_id 池ID
     * @param pg_id PG ID
     * @return 恢复进度信息
     */
    recovery_progress get_progress(uint64_t pool_id, uint64_t pg_id);
    
    /**
     * @brief 获取所有活跃的恢复进度
     * @return 恢复进度列表
     */
    std::vector<recovery_progress> get_all_progress();
    
    /**
     * @brief 获取恢复统计信息
     * @return 统计信息
     */
    recovery_statistics get_statistics() const { return _stats; }
    
    /**
     * @brief 设置带宽限制
     * @param bps 带宽限制（字节/秒）
     */
    void set_throttle(uint32_t bps);
    
    /**
     * @brief 获取当前并发度
     * @return 当前活跃的恢复操作数
     */
    int32_t get_current_concurrency() const;
    
    /**
     * @brief 检查是否可以接受新任务
     * @param priority 优先级
     * @return 可以接受返回true
     */
    bool can_accept_task(int priority = 0);
    
    /**
     * @brief 获取队列长度
     * @return 待处理任务数
     */
    size_t get_queue_length() const;

private:
    recovery_scheduler();
    ~recovery_scheduler();
    
    recovery_scheduler(const recovery_scheduler&) = delete;
    recovery_scheduler& operator=(const recovery_scheduler&) = delete;
    
    // 内部方法
    void worker_thread();
    void schedule_tasks();
    void execute_object_recovery(object_recovery_task& task,
                                 std::shared_ptr<pg_recovery_task> pg_task,
                                 std::function<void(bool, const std::string&)> callback);
    void update_progress(std::shared_ptr<pg_recovery_task> task);
    void cleanup_completed_tasks();
    
    // 配置
    recovery_scheduler_config _config;
    
    // 线程池
    std::vector<std::thread> _workers;
    std::atomic<bool> _running{false};
    
    // 任务队列
    std::queue<std::shared_ptr<pg_recovery_task>> _pending_tasks;
    std::mutex _tasks_mutex;
    std::condition_variable _tasks_cv;
    
    // 活跃任务管理
    std::map<std::pair<uint64_t, uint64_t>, std::shared_ptr<pg_recovery_task>> _active_tasks;
    std::mutex _active_mutex;
    
    // 已完成任务
    std::deque<std::shared_ptr<pg_recovery_task>> _completed_tasks;
    std::mutex _completed_mutex;
    
    // 并发控制
    std::atomic<int32_t> _active_recoveries{0};
    std::atomic<int32_t> _active_pg_recoveries{0};
    
    // 统计信息
    recovery_statistics _stats;
    
    // 带宽控制
    std::atomic<uint64_t> _bytes_throttled{0};
    std::chrono::steady_clock::time_point _throttle_window_start;
    std::mutex _throttle_mutex;
    
    // 亲和性管理
    std::vector<int> _cpu_affinity;
    
    // 优先级队列支持（预留）
    struct priority_task {
        int priority;
        std::shared_ptr<pg_recovery_task> task;
        bool operator<(const priority_task& other) const {
            return priority < other.priority;
        }
    };
    std::priority_queue<priority_task> _priority_queue;
    
    // 回调管理
    using recovery_callback = std::function<void(uint64_t, uint64_t, bool, const std::string&)>;
    std::vector<recovery_callback> _completion_callbacks;
    std::mutex _callbacks_mutex;
};

} // namespace raft