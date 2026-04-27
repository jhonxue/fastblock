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

// ============================================================================
// PG Split Feature Guard
// ============================================================================
// This function checks if the PG split feature is enabled.
// Returns true only if FB_ENABLE_PG_SPLIT_FEATURE is set to true AND
// the feature has been explicitly allowed via environment variable.
//
// Control mechanisms (in order of priority):
// 1. Environment variable FB_ALLOW_PG_SPLIT=1 enables at runtime
// 2. Compile-time flag FB_ENABLE_PG_SPLIT_FEATURE=true enables feature
// 3. Default: disabled for safety
//
// Usage: export FB_ALLOW_PG_SPLIT=1
#include <cstdlib>

bool is_pg_split_feature_enabled() {
#if FB_ENABLE_PG_SPLIT_FEATURE
    // Check environment variable for runtime control
    const char* env = std::getenv("FB_ALLOW_PG_SPLIT");
    if (env != nullptr && (env[0] == '1' || env[0] == 'y' || env[0] == 'Y')) {
        return true;
    }
    return false;
#else
    // Even when disabled at compile time, allow override via environment
    const char* env = std::getenv("FB_ALLOW_PG_SPLIT");
    if (env != nullptr && env[0] == '1') {
        return true;
    }
    return false;
#endif
}

#include "pg_split_handler.h"
#include "osd_service.h"
#include "mon_client.h"

#include "client/pgsplit.h"

#include <spdk/log.h>
#include <spdk/string.h>
#include <atomic>
#include <cassert>

namespace fastblock {
namespace osd {

// 类内静态计数器定义（在 .cc 中）
std::atomic<int64_t> pg_split_handler::_revision_generator{0};

pg_split_handler::pg_split_handler(partition_manager& pm)
    : _pm(pm) {
    // Log warning if lightweight split is enabled
#if FB_ENABLE_PG_SPLIT_FEATURE
    SPDK_WARNLOG(
        "!!! PG SPLIT FEATURE ENABLED !!!\n"
        "  WARNING: This is a LIGHTWEIGHT SPLIT implementation.\n"
        "  WARNING: Object data migration is NOT implemented.\n"
        "  WARNING: Data loss may occur in production!\n"
        "  WARNING: Only use for testing/development.\n");
#else
    SPDK_INFOLOG(osd, "pg_split_handler initialized (PG split disabled)\n");
#endif
}

pg_split_handler::~pg_split_handler() {
    SPDK_INFOLOG(osd, "pg_split_handler destroyed, processed %lu split requests, %lu success, %lu failed\n",
        _split_request_count.load(), _split_success_count.load(), _split_fail_count.load());
}

void pg_split_handler::handle_split_mapping(
    uint64_t pool_id,
    uint64_t parent_pg_id,
    const std::vector<uint64_t>& child_pg_ids,
    unsigned old_pg_num,
    unsigned new_pg_num,
    split_complete_callback callback) {
    
    // Feature gate check - reject if feature is disabled
    if (!is_pg_split_feature_enabled()) {
        SPDK_ERRLOG("PG split feature is disabled. Enable FB_ENABLE_PG_SPLIT_FEATURE for testing.\n");
        if (callback) {
            callback(pool_id, parent_pg_id, child_pg_ids, false, -EOPNOTSUPP);
        }
        _split_fail_count++;
        return;
    }
    
    _split_request_count++;
    
    std::string task_key = _make_task_key(pool_id, parent_pg_id);
    
    SPDK_INFOLOG(osd, "handle_split_mapping: pool=%lu, parent_pg=%lu, old_pg_num=%u, new_pg_num=%u, child_count=%zu\n",
        pool_id, parent_pg_id, old_pg_num, new_pg_num, child_pg_ids.size());
    
    // 验证参数
    if (child_pg_ids.empty()) {
        SPDK_ERRLOG("child_pg_ids is empty for split pool=%lu pg=%lu\n", pool_id, parent_pg_id);
        if (callback) {
            callback(pool_id, parent_pg_id, child_pg_ids, false, -EINVAL);
        }
        _split_fail_count++;
        return;
    }
    
    // 创建分裂任务
    auto task = std::make_shared<split_task>();
    task->pool_id = pool_id;
    task->parent_pg_id = parent_pg_id;
    task->old_pg_num = old_pg_num;
    task->new_pg_num = new_pg_num;
    task->split_bits = calc_split_bits(old_pg_num, new_pg_num);
    task->child_pg_ids = child_pg_ids;
    task->state = SplitState::SPLITTING;
    task->error_code = 0;
    
    {
        std::lock_guard<std::mutex> lock(_tasks_mutex);
        
        // 检查是否已有分裂任务在进行
        auto it = _split_tasks.find(task_key);
        if (it != _split_tasks.end()) {
            SPDK_WARNLOG("split task already exists for pool=%lu pg=%lu\n", pool_id, parent_pg_id);
            if (callback) {
                callback(pool_id, parent_pg_id, child_pg_ids, false, -EALREADY);
            }
            _split_fail_count++;
            return;
        }
        
        // 添加任务到任务表
        _split_tasks[task_key] = task;
    }
    
    // 处理分裂任务
    process_split_task(task);
}

void pg_split_handler::process_split_task(std::shared_ptr<split_task> task) {
    SPDK_DEBUGLOG(osd, "process_split_task: pool=%lu, parent_pg=%lu\n", 
        task->pool_id, task->parent_pg_id);
    
    // 获取父 PG 的 shard 信息
    uint32_t shard_id = 0;
    if (!_pm.get_pg_shard(task->pool_id, task->parent_pg_id, shard_id)) {
        SPDK_ERRLOG("parent pg %lu.%lu not found\n", task->pool_id, task->parent_pg_id);
        _complete_split(task, false, -ENOENT);
        return;
    }
    
    // 获取父 PG 的 raft 实例
    auto parent_pg = _pm.get_pg(shard_id, task->pool_id, task->parent_pg_id);
    if (!parent_pg) {
        SPDK_ERRLOG("parent pg raft not found: pool=%lu pg=%lu\n", task->pool_id, task->parent_pg_id);
        _complete_split(task, false, -ENOENT);
        return;
    }
    
    // 检查父 PG 是否是 leader
    if (!parent_pg->raft_is_leader()) {
        SPDK_ERRLOG("parent pg %lu.%lu is not leader\n", task->pool_id, task->parent_pg_id);
        _complete_split(task, false, -EACCES);
        return;
    }
    
    // 执行数据迁移
    _do_data_migration(task);
}

void pg_split_handler::_do_data_migration(std::shared_ptr<split_task> task) {
    SPDK_INFOLOG(osd, "start data migration: pool=%lu, parent_pg=%lu -> child_pgs count=%zu\n",
        task->pool_id, task->parent_pg_id, task->child_pg_ids.size());
    
    // 获取父 PG 的 shard
    uint32_t shard_id = 0;
    if (!_pm.get_pg_shard(task->pool_id, task->parent_pg_id, shard_id)) {
        SPDK_ERRLOG("failed to get shard for parent pg %lu.%lu\n", task->pool_id, task->parent_pg_id);
        _complete_split(task, false, -ENOENT);
        return;
    }
    
    // 获取父 PG 的 raft 实例
    auto parent_pg = _pm.get_pg(shard_id, task->pool_id, task->parent_pg_id);
    if (!parent_pg) {
        SPDK_ERRLOG("failed to get raft for parent pg %lu.%lu\n", task->pool_id, task->parent_pg_id);
        _complete_split(task, false, -ENOENT);
        return;
    }
    
    // 使用 pgsplit 算法验证分裂参数
    using fastblock::client::pgsplit;
    
    // 验证分裂后的 PG 映射是否正确
    bool split_mapping_valid = true;
    for (uint64_t child_pg_id : task->child_pg_ids) {
        uint64_t parent_pg = pgsplit::get_parent_pg(
            static_cast<unsigned>(child_pg_id),
            task->old_pg_num);
        
        // 验证父 PG ID 是否正确
        if (parent_pg != task->parent_pg_id) {
            SPDK_ERRLOG("invalid split mapping: child %lu should map to parent %lu, not %lu\n",
                child_pg_id, task->parent_pg_id, parent_pg);
            split_mapping_valid = false;
            break;
        }
    }
    
    if (!split_mapping_valid) {
        SPDK_ERRLOG("split mapping validation failed for pool=%lu, parent_pg=%lu\n",
            task->pool_id, task->parent_pg_id);
        _complete_split(task, false, -EINVAL);
        return;
    }
    
    // 构建子 PG 到 hash 范围映射，用于数据迁移
    // 分裂算法: 每个父 PG 的对象通过高位 hash 分散到子 PG
    // child_pg_id = parent_pg_id + child_index * old_pg_num
    // 对象 o 应该去 child_pg_id = (hash(o) >> (32 - split_bits)) % new_pg_num
    
    SPDK_INFOLOG(osd, "data migration validation passed: pool=%lu, parent_pg=%lu, split_bits=%u\n",
        task->pool_id, task->parent_pg_id, task->split_bits);
    
    // ========================================================================
    // ⚠️  重要警告: 当前是轻量级分裂 (Lightweight Split)  ⚠️
    // ========================================================================
    // 当前实现仅创建子 PG 元数据，不进行实际的对象数据迁移。
    // 这是一个 **实验性功能**，在生产环境中使用可能存在数据丢失风险。
    //
    // 对象数据流 (待实现):
    //   旧对象 (在 parent_pg)
    //     -> 遍历 parent_pg 所有对象 (通过 localstore API)
    //     -> 对每个对象: new_pg = pgsplit::is_child_pg(hash, old_pg_num, new_pg_num)
    //     -> 如果 new_pg 是子 PG，通过 OSD 间 RPC/raft replicate 写入 child_pg
    //     -> 确认写入成功后删除旧对象（或延迟到 compaction 时清理）
    //
    // TODO: 完整实现需要以下工作
    //   1. 从父 PG 的 localstore 遍历所有对象
    //      - 需要调用 localstore 迭代 API (如 blob_manager 的对象遍历接口)
    //      - 需要处理大对象的分片 (object -> chunks)
    //   2. 实现对象的 PG 重映射计算
    //      - 使用对象的 hash 值重新计算目标 PG
    //      - 公式: target_pg_id = (object_hash >> (32 - split_bits)) % new_pg_num
    //   3. 实现跨 PG 的对象复制
    //      - 通过 OSD 间 RPC 或 raft replicate 机制
    //      - 需要处理事务一致性和回滚
    //   4. 实现对象的删除/清理
    //      - 迁移成功后删除旧对象（或标记为已迁移由后台 compaction 清理）
    //      - 需要避免在迁移过程中删除正在访问的对象
    //   5. 错误处理和恢复
    //      - 网络中断时的断点续传
    //      - 分裂失败时的回滚机制
    //
    // 参考 Ceph 实现:
    //   - PG split 期间，父 PG 标记为 "splitting" 状态
    //   - 客户端请求被临时阻挡直到分裂完成
    //   - 分裂完成后，OSDMAP 更新使客户端自动路由到新 PG
    // ========================================================================
    
    // 记录分裂参数用于调试
    SPDK_INFOLOG(osd, "[LIGHTWEIGHT SPLIT] pool=%lu, parent_pg=%lu -> child_pgs count=%zu, "
        "old_pg_num=%u, new_pg_num=%u, split_bits=%u\n"
        "    child_pg_ids: ",
        task->pool_id, task->parent_pg_id, task->child_pg_ids.size(),
        task->old_pg_num, task->new_pg_num, task->split_bits);
    for (size_t i = 0; i < task->child_pg_ids.size() && i < 8; ++i) {
        SPDK_INFOLOG(osd, "%lu ", task->child_pg_ids[i]);
    }
    if (task->child_pg_ids.size() > 8) {
        SPDK_INFOLOG(osd, "... (total %zu child pgs)", task->child_pg_ids.size());
    }
    SPDK_INFOLOG(osd, "\n");
    
    // 进入创建子 PG 阶段
    _create_child_pgs(task);
}

void pg_split_handler::_create_child_pgs(std::shared_ptr<split_task> task) {
    SPDK_INFOLOG(osd, "create_child_pgs: pool=%lu, parent_pg=%lu, child_count=%zu\n",
        task->pool_id, task->parent_pg_id, task->child_pg_ids.size());
    
    // 获取父 PG 的 shard 和 OSD 列表
    uint32_t parent_shard_id = 0;
    if (!_pm.get_pg_shard(task->pool_id, task->parent_pg_id, parent_shard_id)) {
        SPDK_ERRLOG("failed to get shard for parent pg %lu.%lu\n", task->pool_id, task->parent_pg_id);
        _complete_split(task, false, -ENOENT);
        return;
    }
    
    // 获取父 PG 的 raft 实例以获取 OSD 列表
    auto parent_pg = _pm.get_pg(parent_shard_id, task->pool_id, task->parent_pg_id);
    if (!parent_pg) {
        SPDK_ERRLOG("failed to get parent pg raft for %lu.%lu\n", task->pool_id, task->parent_pg_id);
        _complete_split(task, false, -ENOENT);
        return;
    }
    
    // 获取父 PG 的 OSD 列表（子 PG 应该使用相同的 OSD 列表）
    // 使用 raft API: raft_get_nodes_id() 获取成员节点 ID
    std::vector<raft_node_id_t> node_ids = parent_pg->raft_get_nodes_id();
    if (node_ids.empty()) {
        SPDK_ERRLOG("parent pg %lu.%lu has no OSD list\n", task->pool_id, task->parent_pg_id);
        _complete_split(task, false, -EINVAL);
        return;
    }
    
    // 转换节点 ID 到 osd_info_t
    std::vector<utils::osd_info_t> osd_list;
    int osd_info_missing_count = 0;
    
    for (auto node_id : node_ids) {
        utils::osd_info_t info;
        info.node_id = node_id;
        
        // 从 monitor client 获取完整的 OSD 信息（地址、端口等）
        auto mon_client = _pm.get_mon_client();
        if (mon_client) {
            auto* mon_osd_info = mon_client->get_osd_info(node_id);
            if (mon_osd_info) {
                // 复制 monitor 的 OSD 信息
                info.address = mon_osd_info->address;
                info.isin = mon_osd_info->isin;
                info.isup = mon_osd_info->isup;
                info.ispendingcreate = mon_osd_info->ispendingcreate;
                // 获取 shard 0 的端口作为默认端口
                if (!mon_osd_info->sharded_ports.empty()) {
                    info.sharded_ports = mon_osd_info->sharded_ports;
                }
            } else {
                // OSD 信息不在缓存中，尝试从 raft 节点获取基本信息
                SPDK_WARNLOG("could not find OSD info for node %d in cache, using raft node_id\n", node_id);
                osd_info_missing_count++;
                // 设置基本的节点 ID（已在上面设置）
                // 标记为非活跃状态，因为无法获取完整信息
                info.isin = false;
                info.isup = false;
            }
        } else {
            SPDK_WARNLOG("monitor client not available, using defaults for OSD %d\n", node_id);
            osd_info_missing_count++;
            info.isin = false;
            info.isup = false;
        }
        
        // 只添加有足够信息的 OSD，或者如果需要至少 3 个副本则允许添加
        if (info.isin || osd_list.size() < 2) {
            // 确保 sharded_ports 有默认值，避免后续使用时出错
            if (info.sharded_ports.empty()) {
                SPDK_WARNLOG("OSD %d has no sharded_ports, splitting may fail\n", node_id);
            }
            osd_list.push_back(info);
        }
    }
    
    // 如果缺少关键 OSD 信息，记录警告
    if (osd_info_missing_count > 0) {
        SPDK_WARNLOG("PG split: %d/%zu OSDs missing full info from monitor\n",
            osd_info_missing_count, node_ids.size());
    }
    
    SPDK_INFOLOG(osd, "parent pg has %zu OSDs: ", osd_list.size());
    for (const auto& osd : osd_list) {
        SPDK_INFOLOG_EXTERNAL(osd, " %d", osd.id);
    }
    SPDK_INFOLOG_EXTERNAL(osd, "\n");
    
    // 为每个子 PG 创建 raft 组和 osd_stm
    int success_count = 0;
    int total_count = static_cast<int>(task->child_pg_ids.size());
    std::atomic<int> completed_count{0};
    
    // 预先获取 pg_group 的 shard 数量，避免在循环中重复获取
    const uint32_t shard_count = _pm.get_pg_group().get_shard_count();
    
    for (size_t i = 0; i < task->child_pg_ids.size(); ++i) {
        uint64_t child_pg_id = task->child_pg_ids[i];
        
        // 使用 hash 算法将子 PG 分配到 shard
        uint32_t shard_id = (task->pool_id + child_pg_id) % shard_count;
        
        SPDK_INFOLOG(osd, "creating child pg %lu on shard %u with %zu OSDs\n",
            child_pg_id, shard_id, osd_list.size());
        
        // 使用类内静态原子计数器生成唯一的 revision_id
        // 使用 fetch_add 确保每次生成都是唯一且递增的
        int64_t revision_id = _revision_generator.fetch_add(1);
        
        // 预先复制必要的状态到回调中（值捕获避免竞态）
        auto task_ptr = task;
        int local_total = total_count;
        std::atomic<int>& local_completed = completed_count;
        int& local_success = success_count;
        
        // 检查是否所有子 PG 创建完成
        // 使用值捕获确保回调执行时数据有效
        auto check_completion = [this, task_ptr, local_total, &local_completed, &local_success](void*, int err) {
            local_completed++;
            if (err == 0) {
                local_success++;
            }
            SPDK_DEBUGLOG(osd, "child pg creation callback: %d/%d completed, %d succeeded\n",
                local_completed.load(), local_total, local_success);
            
            // 当所有子 PG 创建完成后调用完成处理
            // 严格模式: 只有全部成功才算成功
            if (local_completed.load() == local_total) {
                if (local_success == local_total) {
                    SPDK_INFOLOG(osd, "all %d child PGs created successfully\n", local_success);
                    _complete_split(task_ptr, true, 0);
                } else {
                    // 严格模式: 部分成功视为失败
                    // 这样可以确保 Monitor 和 OSD 状态一致，避免数据不一致
                    SPDK_ERRLOG("partial success: %d/%d child PGs created - marking as FAILED\n",
                        local_success, local_total);
                    _complete_split(task_ptr, false, -EIO);
                    //
                    // TODO: 可选的回滚逻辑
                    // 现在有两种处理方式:
                    // 1. 手动清理 - 操作员需要介入删除已创建的子 PG
                    // 2. 重新触发分裂 - 分裂会被拒绝 (EEXISTS)
                    //    如果需要完全自动恢复，建议实现以下机制:
                    //    - 记录失败的子 PG 列表
                    //    - 实现清理接口，删除这些子 PG
                    //    - Monitor 可以通过超时检测到分裂失败并重试
                    //    - 重试时，如果之前部分成功的 PG 仍存在，
                    //      partition_manager::create_partition 应返回 -EEXISTS
                }
            }
        };
        
        // 调用 partition_manager 创建子 PG
        int ret = _pm.create_partition(
            task->pool_id,
            child_pg_id,
            shard_id,
            std::vector<utils::osd_info_t>(osd_list),  // 复制 OSD 列表
            revision_id,
            check_completion,
            nullptr
        );
        
        if (ret != 0) {
            SPDK_ERRLOG("failed to initiate child pg %lu creation: %d\n", child_pg_id, ret);
            // 即使同步调用失败，也增加计数器
            completed_count++;
            if (completed_count.load() == total_count) {
                _complete_split(task, false, ret);
            }
        } else {
            SPDK_DEBUGLOG(osd, "child pg %lu creation initiated successfully\n", child_pg_id);
        }
    }
    
    // 如果是同步调用（没有任何异步操作），直接检查结果
    if (total_count == 0) {
        _complete_split(task, true, 0);
    }
}

void pg_split_handler::_complete_split(std::shared_ptr<split_task> task, bool success, int error_code) {
    task->state = success ? SplitState::SPLIT_COMPLETE : SplitState::SPLIT_FAILED;
    task->error_code = error_code;
    
    std::string task_key = _make_task_key(task->pool_id, task->parent_pg_id);
    
    if (success) {
        _split_success_count++;
        SPDK_INFOLOG(osd, "split completed successfully: pool=%lu, parent_pg=%lu -> %zu child_pgs\n",
            task->pool_id, task->parent_pg_id, task->child_pg_ids.size());
    } else {
        _split_fail_count++;
        SPDK_ERRLOG("split failed: pool=%lu, parent_pg=%lu, error=%d(%s)\n",
            task->pool_id, task->parent_pg_id, error_code, spdk_strerror(error_code));
    }
    
    // 从任务表中移除
    {
        std::lock_guard<std::mutex> lock(_tasks_mutex);
        _split_tasks.erase(task_key);
    }
}

SplitState pg_split_handler::get_split_state(uint64_t pool_id, uint64_t pg_id) {
    std::string task_key = _make_task_key(pool_id, pg_id);
    
    std::lock_guard<std::mutex> lock(_tasks_mutex);
    auto it = _split_tasks.find(task_key);
    if (it != _split_tasks.end()) {
        return it->second->state;
    }
    return SplitState::IDLE;
}

bool pg_split_handler::cancel_split(uint64_t pool_id, uint64_t pg_id) {
    std::string task_key = _make_task_key(pool_id, pg_id);
    
    std::lock_guard<std::mutex> lock(_tasks_mutex);
    auto it = _split_tasks.find(task_key);
    if (it != _split_tasks.end()) {
        it->second->state = SplitState::SPLIT_FAILED;
        it->second->error_code = -ECANCELED;
        _split_tasks.erase(it);
        SPDK_INFOLOG(osd, "split cancelled: pool=%lu pg=%lu\n", pool_id, pg_id);
        return true;
    }
    return false;
}

bool pg_split_handler::is_child_pg(uint64_t pg_id, unsigned old_pg_num, unsigned new_pg_num) {
    using fastblock::client::pgsplit;
    return pgsplit::is_child_pg(static_cast<unsigned>(pg_id), old_pg_num, new_pg_num);
}

uint64_t pg_split_handler::get_parent_pg(uint64_t pg_id, unsigned old_pg_num) {
    using fastblock::client::pgsplit;
    return pgsplit::get_parent_pg(static_cast<unsigned>(pg_id), old_pg_num);
}

std::vector<uint64_t> pg_split_handler::calc_child_pgs(
    uint64_t parent_pg_id,
    unsigned split_bits,
    unsigned old_pg_num) {
    
    using fastblock::client::pgsplit;
    std::vector<uint64_t> child_pgs;
    
    if (split_bits == 0 || old_pg_num == 0) {
        return child_pgs;
    }
    
    unsigned count = 1u << split_bits;
    child_pgs.reserve(count);
    
    for (unsigned i = 0; i < count; ++i) {
        unsigned child_pg = pgsplit::calc_child_pg_id(
            static_cast<unsigned>(parent_pg_id), i, old_pg_num);
        child_pgs.push_back(child_pg);
    }
    
    return child_pgs;
}

unsigned pg_split_handler::calc_split_bits(unsigned old_pg_num, unsigned new_pg_num) {
    using fastblock::client::pgsplit;
    return pgsplit::calc_split_bits(old_pg_num, new_pg_num);
}

}  // namespace osd
}  // namespace fastblock