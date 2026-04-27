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

#include "partition_manager.h"
#include "fastblock/rpc/osd_msg.pb.h"
#include "raft/raft.h"

#include <memory>
#include <functional>
#include <vector>
#include <map>
#include <atomic>
#include <mutex>
#include <string>
#include <chrono>

// ============================================================================
// PG Split Feature Configuration
// ============================================================================
// WARNING: The lightweight split feature is EXPERIMENTAL and does NOT
// migrate object data. Only child PG metadata is created. This may cause
// DATA LOSS in production environments!
//
// =============================================================================
// Control mechanisms (dual-layer safety):
// =============================================================================
// 1. COMPILE-TIME FLAG (compile-time enable/disable):
//    - Set '#define FB_ENABLE_PG_SPLIT_FEATURE true' to enable at compile time
//    - Set '#define FB_ENABLE_PG_SPLIT_FEATURE false' to disable (default)
//
// 2. RUNTIME ENVIRONMENT VARIABLE (runtime override):
//    - Requires compile-time flag to be 'true' first
//    - Set 'export FB_ALLOW_PG_SPLIT=1' to enable at runtime
//    - Set 'export FB_ALLOW_PG_SPLIT=y' or 'export FB_ALLOW_PG_SPLIT=Y' to enable
//
// =============================================================================
// Default behavior:
// - Feature is disabled at compile time for safety
// - Even when enabled, must set FB_ALLOW_PG_SPLIT=1 to activate at runtime
// =============================================================================
//
// TODO: Remove this flag once full data migration is implemented.
#define FB_ENABLE_PG_SPLIT_FEATURE false

namespace fastblock {
namespace osd {

// Forward declaration for feature gate check
bool is_pg_split_feature_enabled();

/**
 * @brief PG 分裂状态枚举
 */
enum class SplitState {
    IDLE,               // 空闲，无分裂操作
    SPLITTING,          // 正在分裂中
    SPLIT_COMPLETE,     // 分裂完成
    SPLIT_FAILED        // 分裂失败
};

/**
 * @brief 单个 PG 分裂任务的信息
 */
struct split_task {
    uint64_t pool_id;           // 池 ID
    uint64_t parent_pg_id;      // 父 PG ID
    unsigned old_pg_num;        // 分裂前的 pg_num
    unsigned new_pg_num;        // 分裂后的 pg_num
    unsigned split_bits;        // 分裂位数
    std::vector<uint64_t> child_pg_ids;  // 子 PG ID 列表
    SplitState state;           // 当前状态
    int error_code;             // 错误码
};

/**
 * @brief PG 分裂任务完成回调
 */
using split_complete_callback = std::function<void(
    uint64_t pool_id, 
    uint64_t parent_pg_id, 
    const std::vector<uint64_t>& child_pg_ids, 
    bool success,
    int error_code)>;

/**
 * @brief PG 分裂处理器
 * 
 * 负责处理 OSD 端的 PG 分裂操作，包括：
 * - 接收 Monitor 发来的 PGSplitMapping 消息
 * - 执行父 PG 数据到子 PG 的迁移
 * - 管理分裂状态和进度
 */
class pg_split_handler {
public:
    /**
     * @brief 构造函数
     * @param pm 分区管理器引用
     */
    explicit pg_split_handler(partition_manager& pm);
    
    /**
     * @brief 析构函数
     */
    ~pg_split_handler();

    // 禁止拷贝
    pg_split_handler(const pg_split_handler&) = delete;
    pg_split_handler& operator=(const pg_split_handler&) = delete;

    /**
     * @brief 处理 PGSplitMapping 消息
     * 
     * 当 OSD 接收到 Monitor 发来的 PG 分裂映射消息时调用此函数
     * 
     * @param pool_id 池 ID
     * @param parent_pg_id 父 PG ID
     * @param child_pg_ids 子 PG ID 列表
     * @param old_pg_num 分裂前的 pg_num
     * @param new_pg_num 分裂后的 pg_num
     * @param callback 完成回调
     */
    void handle_split_mapping(
        uint64_t pool_id,
        uint64_t parent_pg_id,
        const std::vector<uint64_t>& child_pg_ids,
        unsigned old_pg_num,
        unsigned new_pg_num,
        split_complete_callback callback);

    /**
     * @brief 处理单个 PG 的分裂任务
     * 
     * @param task 分裂任务
     */
    void process_split_task(std::shared_ptr<split_task> task);

    /**
     * @brief 获取分裂状态
     * 
     * @param pool_id 池 ID
     * @param pg_id PG ID
     * @return SplitState
     */
    SplitState get_split_state(uint64_t pool_id, uint64_t pg_id);

    /**
     * @brief 获取正在进行的分裂任务数量
     * @return 分裂任务数
     */
    size_t get_active_split_count() const {
        return _split_tasks.size();
    }

    /**
     * @brief 取消指定 PG 的分裂操作
     * 
     * @param pool_id 池 ID
     * @param pg_id PG ID
     * @return true 如果成功取消
     */
    bool cancel_split(uint64_t pool_id, uint64_t pg_id);

    /**
     * @brief 检查是否需要分裂
     * 
     * 使用 client::pgsplit 类判断 PG 是否需要分裂
     * 
     * @param pg_id PG ID
     * @param old_pg_num 分裂前的 pg_num
     * @param new_pg_num 分裂后的 pg_num
     * @return true 如果该 PG 需要分裂
     */
    static bool is_child_pg(uint64_t pg_id, unsigned old_pg_num, unsigned new_pg_num);

    /**
     * @brief 获取父 PG ID
     * 
     * @param pg_id PG ID
     * @param old_pg_num 分裂前的 pg_num
     * @return 父 PG ID
     */
    static uint64_t get_parent_pg(uint64_t pg_id, unsigned old_pg_num);

    /**
     * @brief 计算子 PG 列表
     * 
     * @param parent_pg_id 父 PG ID
     * @param split_bits 分裂位数
     * @param old_pg_num 分裂前的 pg_num
     * @return 子 PG ID 列表
     */
    static std::vector<uint64_t> calc_child_pgs(
        uint64_t parent_pg_id,
        unsigned split_bits,
        unsigned old_pg_num);

    /**
     * @brief 计算分裂位数
     * 
     * @param old_pg_num 分裂前的 pg_num
     * @param new_pg_num 分裂后的 pg_num
     * @return 分裂位数
     */
    static unsigned calc_split_bits(unsigned old_pg_num, unsigned new_pg_num);

private:
    /**
     * @brief 执行数据迁移
     * 
     * 从父 PG 迁移数据到子 PG
     * 
     * @param task 分裂任务
     */
    void _do_data_migration(std::shared_ptr<split_task> task);

    /**
     * @brief 创建子 PG
     * 
     * @param task 分裂任务
     */
    void _create_child_pgs(std::shared_ptr<split_task> task);

    /**
     * @brief 标记分裂完成
     * 
     * @param task 分裂任务
     */
    void _complete_split(std::shared_ptr<split_task> task, bool success, int error_code);

    /**
     * @brief 生成任务 key
     */
    static std::string _make_task_key(uint64_t pool_id, uint64_t pg_id) {
        return std::to_string(pool_id) + "." + std::to_string(pg_id);
    }

    partition_manager& _pm;
    
    // 分裂任务表：key = "pool_id.pg_id"
    std::map<std::string, std::shared_ptr<split_task>> _split_tasks;
    
    // 互斥锁保护分裂任务表
    std::mutex _tasks_mutex;
    
    // 分裂任务计数器（用于统计）
    std::atomic<uint64_t> _split_request_count{0};
    std::atomic<uint64_t> _split_success_count{0};
    std::atomic<uint64_t> _split_fail_count{0};
    
    // 类内静态 revision 生成器（跨实例共享，确保唯一性）
    static std::atomic<int64_t> _revision_generator;
};

}  // namespace osd
}  // namespace fastblock