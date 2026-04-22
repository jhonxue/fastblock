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

#include "recovery_scheduler.h"
#include <algorithm>
#include <cmath>

namespace raft {

// 恢复统计信息记录
void recovery_statistics::record_completion(bool success, uint64_t time_ms, 
                                              size_t bytes, uint32_t objects) {
    if (success) {
        completed_recoveries++;
        total_bytes_recovered += bytes;
        total_objects_recovered += objects;
    } else {
        failed_recoveries++;
    }
    
    // 更新平均时间
    uint64_t total = total_recovery_time_ms.load();
    uint64_t completed = completed_recoveries.load();
    if (completed > 0) {
        uint64_t new_avg = (total + time_ms) / 2;
        avg_recovery_time_ms.store(new_avg);
    }
}

// 单例实例获取
recovery_scheduler& recovery_scheduler::instance() {
    static recovery_scheduler instance_;
    return instance_;
}

recovery_scheduler::recovery_scheduler() 
    : _throttle_window_start(std::chrono::steady_clock::now()) {
}

recovery_scheduler::~recovery_scheduler() {
    shutdown();
}

int recovery_scheduler::init(const recovery_scheduler_config& config) {
    _config = config;
    _running = true;
    
    // 创建工作线程
    for (int i = 0; i < _config.pool_size; i++) {
        _workers.emplace_back(&recovery_scheduler::worker_thread, this);
    }
    
    SPDK_INFOLOG(pg_group, "Recovery scheduler initialized with %d worker threads, "
            "max concurrent PG: %d, max objects per PG: %d\n",
            _config.pool_size, _config.max_concurrent_pg, _config.max_objects_per_pg);
    
    return 0;
}

void recovery_scheduler::shutdown() {
    if (!_running.load()) {
        return;
    }
    
    _running = false;
    _tasks_cv.notify_all();
    
    // 等待所有工作线程结束
    for (auto& worker : _workers) {
        if (worker.joinable()) {
            worker.join();
        }
    }
    _workers.clear();
    
    SPDK_INFOLOG(pg_group, "Recovery scheduler shutdown complete\n");
}

int recovery_scheduler::submit_recovery_task(uint64_t pool_id, uint64_t pg_id,
                                           std::shared_ptr<raft_node> node,
                                           raft_index_t start_index, raft_index_t end_index) {
    if (!_running.load()) {
        SPDK_ERRLOG("Recovery scheduler is not running\n");
        return -1;
    }
    
    auto task = std::make_shared<pg_recovery_task>(pool_id, pg_id, node, start_index, end_index);
    
    if (!can_accept_task(0)) {
        SPDK_WARNLOG("Cannot accept new recovery task, queue full or too many active recoveries\n");
        return -1;
    }
    
    std::unique_lock<std::mutex> lock(_tasks_mutex);
    task->start_time = std::chrono::steady_clock::now();
    _pending_tasks.push(task);
    
    // 更新统计
    _stats.total_recoveries++;
    _stats.active_recoveries++;
    
    // 更新峰值并发
    uint32_t current = _stats.active_recoveries.load();
    uint32_t peak = _stats.peak_concurrent_recoveries.load();
    while (current > peak && !_stats.peak_concurrent_recoveries.compare_exchange_weak(peak, current)) {
        peak = _stats.peak_concurrent_recoveries.load();
    }
    
    SPDK_DEBUGLOG(pg_group, "Submitted recovery task for pool %lu pg %lu index [%ld - %ld]\n",
            pool_id, pg_id, start_index, end_index);
    
    _tasks_cv.notify_one();
    return 0;
}

int recovery_scheduler::submit_object_recovery(object_recovery_task&& task,
                                             std::shared_ptr<pg_recovery_task> pg_task,
                                             std::function<void(bool, const std::string&)> callback) {
    if (!_running.load() || pg_task->state.load() == recovery_task_state::CANCELLED) {
        return -1;
    }
    
    int32_t current_objects = pg_task->active_object_recoveries.load();
    if (current_objects >= _config.max_objects_per_pg) {
        return -1;  // 达到单个PG的最大并发限制
    }
    
    pg_task->active_object_recoveries++;
    execute_object_recovery(task, pg_task, callback);
    return 0;
}

void recovery_scheduler::execute_object_recovery(object_recovery_task& task,
                                                 std::shared_ptr<pg_recovery_task> pg_task,
                                                 std::function<void(bool, const std::string&)> callback) {
    // 在工作线程中执行恢复操作
    std::thread([this, task, pg_task, callback]() {
        bool success = false;
        std::string error_msg;
        
        // 带宽限制检查
        {
            std::unique_lock<std::mutex> lock(_throttle_mutex);
            auto now = std::chrono::steady_clock::now();
            auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(
                now - _throttle_window_start).count();
            
            // 每秒重置带宽计数
            if (elapsed >= 1) {
                _bytes_throttled = 0;
                _throttle_window_start = now;
            }
            
            // 检查是否超出带宽限制
            uint32_t throttle = _config.throttle_bps;
            if (throttle > 0 && _bytes_throttled.load() >= throttle) {
                // 等待
                auto wait_time = std::chrono::seconds(1) - 
                    std::chrono::duration_cast<std::chrono::milliseconds>(
                        now - _throttle_window_start);
                if (wait_time.count() > 0) {
                    std::this_thread::sleep_for(wait_time);
                }
            }
        }
        
        // 执行恢复操作（这里调用原有的recovery逻辑）
        // 注意：需要根据具体的object_store接口实现
        success = true;  // 临时标记，待实现具体逻辑
        
        if (success) {
            _bytes_throttled += task.buffer_size;
            
            // 更新PG任务进度
            pg_task->completed_object_recoveries++;
        } else {
            pg_task->failed_object_recoveries++;
        }
        
        pg_task->active_object_recoveries--;
        
        // 检查任务是否完成
        auto total_objects = pg_task->object_tasks.size();
        auto completed = pg_task->completed_object_recoveries.load();
        auto failed = pg_task->failed_object_recoveries.load();
        
        if (completed + failed >= (int32_t)total_objects) {
            pg_task->end_time = std::chrono::steady_clock::now();
            auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(
                pg_task->end_time - pg_task->start_time).count();
            
            if (failed == 0) {
                pg_task->state = recovery_task_state::COMPLETED;
                _stats.record_completion(true, duration, 
                    pg_task->completed_object_recoveries.load() * task.buffer_size,
                    pg_task->completed_object_recoveries.load());
            } else {
                pg_task->state = recovery_task_state::FAILED;
                _stats.record_completion(false, duration, 0, 0);
            }
            
            _stats.active_recoveries--;
            {
                std::lock_guard<std::mutex> lock(_completed_mutex);
                _completed_tasks.push_back(pg_task);
            }
            
            // 触发完成回调
            {
                std::lock_guard<std::mutex> lock(_callbacks_mutex);
                for (auto& cb : _completion_callbacks) {
                    cb(pg_task->pool_id, pg_task->pg_id, 
                       pg_task->state == recovery_task_state::COMPLETED, error_msg);
                }
            }
            
            SPDK_DEBUGLOG(pg_group, "PG recovery task completed: pool %lu pg %lu, "
                    "completed: %d, failed: %d\n",
                    pg_task->pool_id, pg_task->pg_id,
                    pg_task->completed_object_recoveries.load(),
                    pg_task->failed_object_recoveries.load());
        }
        
        // 执行回调
        if (callback) {
            callback(success, error_msg);
        }
    }).detach();
}

int recovery_scheduler::cancel_recovery_task(uint64_t pool_id, uint64_t pg_id) {
    std::pair<uint64_t, uint64_t> key{pool_id, pg_id};
    
    std::lock_guard<std::mutex> lock(_active_mutex);
    auto it = _active_tasks.find(key);
    if (it != _active_tasks.end()) {
        it->second->state = recovery_task_state::CANCELLED;
        _active_tasks.erase(it);
        _stats.active_recoveries--;
        SPDK_DEBUGLOG(pg_group, "Cancelled recovery task for pool %lu pg %lu\n", pool_id, pg_id);
        return 0;
    }
    
    return -1;
}

int recovery_scheduler::pause_recovery_task(uint64_t pool_id, uint64_t pg_id) {
    std::pair<uint64_t, uint64_t> key{pool_id, pg_id};
    
    std::lock_guard<std::mutex> lock(_active_mutex);
    auto it = _active_tasks.find(key);
    if (it != _active_tasks.end()) {
        // 暂停逻辑：可以通过修改状态来实现
        SPDK_DEBUGLOG(pg_group, "Paused recovery task for pool %lu pg %lu\n", pool_id, pg_id);
        return 0;
    }
    
    return -1;
}

int recovery_scheduler::resume_recovery_task(uint64_t pool_id, uint64_t pg_id) {
    std::pair<uint64_t, uint64_t> key{pool_id, pg_id};
    
    std::lock_guard<std::mutex> lock(_active_mutex);
    auto it = _active_tasks.find(key);
    if (it != _active_tasks.end()) {
        // 恢复逻辑：重新调度任务
        std::unique_lock<std::mutex> task_lock(_tasks_mutex);
        _pending_tasks.push(it->second);
        task_lock.unlock();
        _tasks_cv.notify_one();
        
        SPDK_DEBUGLOG(pg_group, "Resumed recovery task for pool %lu pg %lu\n", pool_id, pg_id);
        return 0;
    }
    
    return -1;
}

recovery_progress recovery_scheduler::get_progress(uint64_t pool_id, uint64_t pg_id) {
    recovery_progress progress;
    std::pair<uint64_t, uint64_t> key{pool_id, pg_id};
    
    std::lock_guard<std::mutex> lock(_active_mutex);
    auto it = _active_tasks.find(key);
    if (it != _active_tasks.end()) {
        auto task = it->second;
        progress.pool_id = pool_id;
        progress.pg_id = pg_id;
        progress.node_id = task->target_node ? task->target_node->raft_node_get_id() : 0;
        progress.target_index = task->end_index;
        
        auto completed = task->completed_object_recoveries.load();
        auto total = task->object_tasks.size();
        if (total > 0) {
            progress.progress_percent = (float)completed / total * 100.0f;
        }
        
        progress.active_operations = task->active_object_recoveries.load();
        
        // 计算预估剩余时间
        auto now = std::chrono::steady_clock::now();
        auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(
            now - task->start_time).count();
        
        if (completed > 0 && elapsed > 0) {
            float rate = (float)completed / elapsed;
            auto remaining = (int32_t)((total - completed) / rate);
            progress.estimated_time_remaining = std::chrono::seconds(remaining);
        }
    }
    
    return progress;
}

std::vector<recovery_progress> recovery_scheduler::get_all_progress() {
    std::vector<recovery_progress> result;
    
    std::lock_guard<std::mutex> lock(_active_mutex);
    for (auto& [key, task] : _active_tasks) {
        recovery_progress progress;
        progress.pool_id = task->pool_id;
        progress.pg_id = task->pg_id;
        progress.node_id = task->target_node ? task->target_node->raft_node_get_id() : 0;
        progress.target_index = task->end_index;
        
        auto completed = task->completed_object_recoveries.load();
        auto total = task->object_tasks.size();
        if (total > 0) {
            progress.progress_percent = (float)completed / total * 100.0f;
        }
        
        result.push_back(progress);
    }
    
    return result;
}

void recovery_scheduler::set_throttle(uint32_t bps) {
    _config.throttle_bps = bps;
    SPDK_DEBUGLOG(pg_group, "Set throttle to %u bytes/s\n", bps);
}

int32_t recovery_scheduler::get_current_concurrency() const {
    return _active_recoveries.load();
}

bool recovery_scheduler::can_accept_task(int priority) {
    // 检查总体并发限制
    if (_active_recoveries.load() >= _config.max_concurrent_pg) {
        return false;
    }
    
    // 检查队列深度
    std::lock_guard<std::mutex> lock(_tasks_mutex);
    if (_pending_tasks.size() >= (size_t)_config.queue_depth) {
        return false;
    }
    
    return true;
}

size_t recovery_scheduler::get_queue_length() const {
    std::lock_guard<std::mutex> lock(_tasks_mutex);
    return _pending_tasks.size();
}

void recovery_scheduler::worker_thread() {
    SPDK_DEBUGLOG(pg_group, "Recovery worker thread started\n");
    
    while (_running.load()) {
        std::shared_ptr<pg_recovery_task> task;
        
        {
            std::unique_lock<std::mutex> lock(_tasks_mutex);
            _tasks_cv.wait_for(lock, std::chrono::milliseconds(100), [this]() {
                return !_pending_tasks.empty() || !_running.load();
            });
            
            if (!_running.load()) {
                break;
            }
            
            if (_pending_tasks.empty()) {
                continue;
            }
            
            // 检查是否允许启动新任务
            if (_active_pg_recoveries.load() >= _config.max_concurrent_pg) {
                continue;
            }
            
            task = _pending_tasks.front();
            _pending_tasks.pop();
        }
        
        if (task) {
            // 添加到活跃任务列表
            std::pair<uint64_t, uint64_t> key{task->pool_id, task->pg_id};
            {
                std::lock_guard<std::mutex> lock(_active_mutex);
                _active_tasks[key] = task;
            }
            
            _active_pg_recoveries++;
            task->state = recovery_task_state::RUNNING;
            
            // 分片并行处理对象
            // 这里将对象列表分成多个批次并行提交
            auto& objects = task->object_tasks;
            size_t batch_size = _config.batch_size;
            
            for (size_t i = 0; i < objects.size(); i += batch_size) {
                std::vector<object_recovery_task> batch;
                for (size_t j = i; j < std::min(i + batch_size, objects.size()); j++) {
                    batch.push_back(objects[j]);
                }
                
                // 提交批次中的每个对象恢复任务
                for (auto& obj_task : batch) {
                    submit_object_recovery(std::move(obj_task), task, 
                        [](bool success, const std::string& error) {
                            // 单个对象完成回调
                        });
                }
                
                // 如果还有剩余批次，等待一些完成后再提交下一批
                if (i + batch_size < objects.size()) {
                    // 短暂等待以实现流控
                    std::this_thread::sleep_for(std::chrono::milliseconds(10));
                }
            }
            
            _active_pg_recoveries--;
        }
    }
    
    SPDK_DEBUGLOG(pg_group, "Recovery worker thread exiting\n");
}

void recovery_scheduler::schedule_tasks() {
    // 任务调度逻辑
    // 主要在高优先级任务和普通任务之间做出调度决策
    cleanup_completed_tasks();
}

void recovery_scheduler::update_progress(std::shared_ptr<pg_recovery_task> task) {
    // 更新进度信息
    auto key = std::make_pair(task->pool_id, task->pg_id);
    
    // 周期性地清理已完成的任务
    cleanup_completed_tasks();
}

void recovery_scheduler::cleanup_completed_tasks() {
    std::lock_guard<std::mutex> lock(_completed_mutex);
    
    // 只保留最近的任务记录
    while (_completed_tasks.size() > 100) {
        _completed_tasks.pop_front();
    }
}

} // namespace raft