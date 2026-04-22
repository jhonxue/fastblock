# Parallel Recovery 设计文档

## 1. 概述

### 1.1 背景
在当前实现中，OSD 故障恢复是串行进行的，导致恢复时间长、数据不可用时间增加。为了加速故障恢复过程，需要实现并行化恢复。

### 1.2 设计目标
- 使用线程池并行处理多个 PG 的恢复
- 每个 PG 内部也可以并行恢复多个对象
- 控制并发度避免压垮源端 OSD
- 保证数据一致性（防止幻读）
- 添加进度追踪和状态报告

## 2. 架构设计

### 2.1 核心组件

```
┌──────────────────────────────────────────────────────────────┐
│                    Parallel Recovery 架构                      │
├──────────────────────────────────────────────────────────────┤
│                                                               │
│  ┌──────────────────┐      ┌──────────────────────────────┐   │
│  │ Recovery         │      │ Recovery Scheduler           │   │
│  │ Coordinator      │─────▶│ (单例，跨PG协调)            │   │
│  └──────────────────┘      └──────────────────────────────┘   │
│           │                         │                        │
│           │                         ▼                        │
│           │              ┌──────────────────────────────┐     │
│           │              │ Recovery Thread Pool         │     │
│           │              │ (relection_scheduler)        │     │
│           │              │ - Worker Threads            │     │
│           │              │ - Task Queue                │     │
│           │              │ - Throttle Control          │     │
│           │              └──────────────────────────────┘     │
│           │                         │                        │
│           └─────────────────────────┼────────────────────    │
│                                     │                        │
│                                     ▼                        │
│              ┌──────────────────────────────────────────┐    │
│              │ parallel_recovery_executor              │    │
│              │ - 数据分片并行                           │    │
│              │ - 条目批量恢复                           │    │
│              │ - 冲突检测和处理                         │    │
│              └──────────────────────────────────────────┘    │
│                                     │                        │
│                                     ▼                        │
│              ┌──────────────────────────────────────────┐    │
│              │ raft_server_t                            │    │
│              │ - 原有 recovery 逻辑                      │    │
│              │ - 新增并行恢复入口                       │    │
│              └──────────────────────────────────────────┘    │
│                                                               │
└───────────────────────────────────────────────────────────────┘
```

### 2.2 组件职责

#### Recovery Scheduler (恢复调度器)
- 管理全局恢复线程池
- 维护任务队列
- 控制并发度
- 带宽限制
- 恢复进度追踪

#### Recovery Coordinator (恢复协调器)
- 跨 PG 的恢复任务协调
- 优先级调度
- 资源竞争管理

#### Parallel Recovery Executor (并行恢复执行器)
- 数据分片
- 条目批量恢复
- 冲突检测

## 3. 详细设计

### 3.1 并行恢复调度器 (recovery_scheduler)

#### 核心数据结构

```cpp
// 恢复任务状态
enum class recovery_task_state {
    PENDING,      // 等待调度
    RUNNING,      // 正在执行
    COMPLETED,    // 已完成
    FAILED,       // 失败
    CANCELLED     // 取消
};

// PG级别恢复任务
struct pg_recovery_task {
    uint64_t pool_id;
    uint64_t pg_id;
    std::shared_ptr<raft_node> target_node;
    raft_index_t start_index;
    raft_index_t end_index;
    std::atomic<recovery_task_state> state;
    std::atomic<int> active_object_recoveries;
    std::atomic<int> completed_object_recoveries;
};

// 恢复进度
struct recovery_progress {
    float progress_percent;
    size_t bytes_recovered;
    uint32_t active_operations;
    std::chrono::seconds estimated_time_remaining;
};
```

#### 配置参数

```cpp
struct recovery_scheduler_config {
    int32_t pool_size;              // 线程池大小，默认4
    int32_t max_concurrent_pg;     // 最大并发PG恢复数，默认8
    int32_t max_objects_per_pg;     // 每个PG最大并发对象数，默认16
    int32_t throttle_bps;          // 带宽限制（字节/秒），默认10MB/s
    int32_t batch_size;            // 批处理大小，默认16
    int32_t queue_depth;           // 任务队列深度，默认256
};
```

### 3.2 并行恢复执行器 (parallel_recovery_executor)

#### 数据分片策略

```cpp
// 将恢复范围分成多个分片并行执行
std::vector<data_shard> create_data_shards(raft_index_t start_idx, 
                                           raft_index_t end_idx, 
                                           int num_shards) {
    // 计算每个分片的大小
    raft_index_t total_entries = end_idx - start_idx + 1;
    raft_index_t entries_per_shard = total_entries / num_shards;
    
    // 创建分片
    for (int i = 0; i < num_shards; i++) {
        data_shard shard;
        shard.start_idx = start_idx + i * entries_per_shard;
        shard.end_idx = (i == num_shards - 1) ? end_idx 
                                              : shard.start_idx + entries_per_shard - 1;
    }
}
```

#### 并发控制机制

```cpp
class recovery_coordinator {
    // 最大并发恢复数
    static constexpr int MAX_CONCURRENT_RECOVERIES = 4;
    
    // 检查是否可以开始新的恢复
    bool can_start_recovery(uint64_t pool_id, uint64_t pg_id) {
        return _active_tasks.load() < MAX_CONCURRENT_RECOVERIES;
    }
};
```

### 3.3 冲突检测机制

```cpp
class parallel_recovery_executor {
    // 冲突跟踪映射
    std::map<std::string, conflict_entry> _conflict_map;
    
    // 检测冲突（同一对象在短时间内有多个更新）
    bool detect_conflict(const std::string& object_name, raft_index_t entry_idx) {
        auto it = _conflict_map.find(object_name);
        if (it != _conflict_map.end()) {
            auto elapsed = now() - it->second.time;
            if (elapsed < 1000ms) {  // 1秒内检测到同一对象更新
                return true;
            }
        }
        return false;
    }
};
```

## 4. 并行恢复流程

### 4.1 入口点

```cpp
void raft_server_t::dispatch_recovery(std::shared_ptr<raft_node> node) {
    // 原有逻辑检查...
    
    if (node->raft_node_get_match_idx() == raft_get_current_idx()) {
        node->raft_node_set_recovering(false);
        cfg_change_check(0, node->raft_node_get_match_idx());
        return;
    }
    
    // 启动并行恢复
    if (_parallel_recovery_executor) {
        _parallel_recovery_executor->execute_parallel_recovery(
            node,
            [this](uint64_t pool_id, uint64_t pg_id, bool success, const std::string& error) {
                // 恢复完成回调
                if (success) {
                    dispatch_recovery(node);  // 继续后续恢复
                }
            }
        );
    } else {
        // 降级到串行恢复
        do_recovery(node);
    }
}
```

### 4.2 分片并行恢复

```cpp
void parallel_recovery_executor::execute_parallel_recovery(
    std::shared_ptr<raft_node> node,
    recovery_callback completed_cb) {
    
    // 创建恢复上下文
    auto ctx = std::make_shared<parallel_recovery_context>();
    ctx->target_node = node;
    ctx->completion_cb = completed_cb;
    
    // 计算恢复范围并创建分片
    raft_index_t start_idx = node->raft_node_get_next_idx();
    raft_index_t end_idx = raft_get_current_idx();
    ctx->shards = create_data_shards(start_idx, end_idx, _num_shards);
    
    // 并行启动所有分片恢复
    for (const auto& shard : ctx->shards) {
        std::thread([this, shard, ctx]() {
            execute_shard_recovery(shard, ctx);
        }).detach();
    }
}
```

### 4.3 分片内批量恢复

```cpp
void parallel_recovery_executor::execute_shard_recovery(
    const data_shard& shard,
    std::shared_ptr<parallel_recovery_context> ctx) {
    
    raft_index_t current_idx = shard.start_idx;
    constexpr long batch_size = 100;  // 每次恢复100条
    
    while (current_idx <= shard.end_idx && _running.load()) {
        raft_index_t batch_end = std::min(current_idx + batch_size - 1, shard.end_idx);
        
        // 批量恢复
        execute_entry_recovery(current_idx, batch_end, ctx->target_node, ctx);
        
        current_idx = batch_end + 1;
    }
    
    ctx->completed_shards++;
    handle_recovery_completion(ctx, true);
}
```

## 5. 并发控制

### 5.1 三层并发控制

```
┌────────────────────────────────────────┐
│ L1: 全局并发限制 (Recovery Scheduler)   │
│     - 最大同时恢复的PG数               │
│     - 线程池大小                       │
└────────────────────────────────────────┘
                │
                ▼
┌────────────────────────────────────────┐
│ L2: PG内并发限制 (Parallel Executor)   │
│     - 每个PG的最大并发分片数           │
│     - 每个分片的最大并发对象数         │
└────────────────────────────────────────┘
                │
                ▼
┌────────────────────────────────────────┐
│ L3: 带宽限制 (Throttle)                │
│     - 全局字节/秒限制                  │
│     - 流控窗口                        │
└────────────────────────────────────────┘
```

### 5.2 优先级调度

```cpp
// 优先级定义
enum class recovery_priority {
    CRITICAL = 3,   // 关键数据，需要立即恢复
    HIGH = 2,      // 高优先级数据
    NORMAL = 1,    // 普通数据
    LOW = 0        // 低优先级，可以延迟
};

// 优先级调度
void recovery_coordinator::register_recovery_task(uint64_t pool_id, 
                                                   uint64_t pg_id, 
                                                   int priority) {
    task_info info(pool_id, pg_id, priority);
    _pending_tasks.push(info);  // 优先级队列自动排序
}
```

## 6. 进度追踪

### 6.1 恢复进度实时监控

```cpp
// 获取恢复进度
raft::recovery_progress progress = executor.get_progress();

SPDLOG_INFO("Recovery Progress: {:.1f}% ({}/{}) active_ops: {} ETA: {}s",
    progress.progress_percent,
    progress.current_index,
    progress.target_index,
    progress.active_operations,
    progress.estimated_time_remaining.count());
```

### 6.2 统计收集

```cpp
struct recovery_statistics {
    std::atomic<uint64_t> total_recoveries;
    std::atomic<uint64_t> completed_recoveries;
    std::atomic<uint64_t> failed_recoveries;
    std::atomic<uint64_t> total_bytes_recovered;
    std::atomic<uint64_t> peak_concurrent_recoveries;
    std::atomic<uint64_t> avg_recovery_time_ms;
};
```

## 7. 性能优化建议

### 7.1 参数调优

| 参数 | 默认值 | 建议调整 | 说明 |
|------|--------|----------|------|
| pool_size | 4 | CPU核数/2 | 线程池大小 |
| max_concurrent_pg | 8 | 节点OSD数 | 最大并发PG数 |
| max_objects_per_pg | 16 | 网络带宽/MBQ | 每PG并发对象数 |
| throttle_bps | 10MB | 网络带宽*0.8 | 带宽限制 |
| batch_size | 16 | 64 | 批处理大小 |

### 7.2 监控指标

- 当前活动恢复数
- 恢复吞吐量 (MB/s)
- 恢复延迟
- 失败率
- 等待队列长度

## 8. 兼容性

- 与现有 recovery 逻辑完全兼容
- 原有 `do_recovery()` 函数保持不变，仅在并行恢复失败时降级使用
- 对上层应用完全透明

## 9. 测试建议

1. **并发恢复测试**：同时触发多个 PG 恢复
2. **大数据量测试**：大数据量下的恢复性能
3. **冲突检测测试**：高并发下的数据一致性
4. **降级测试**：线程池故障时的降级处理
5. **性能对比测试**：并行 vs 串行恢复性能对比