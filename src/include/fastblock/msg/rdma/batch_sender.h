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

/**
 * @file batch_sender.h
 * @brief RPC 批量发送优化模块
 * 
 * 该模块实现了 RPC 请求的批量发送机制，通过将多个 RDMA Work Request 
 * 合并为一次 ibv_post_send() 调用，减少 Doorbell（MMIO 写操作）的次数，
 * 从而提升吞吐量。
 * 
 * 优化策略：
 * 1. 数量触发：累积达到 batch_size 时立即发送
 * 2. 超时触发：等待超过 batch_timeout 时强制发送，避免延迟过高
 * 3. WR 链表合并：将多个 WR 串联成一个链表，单次 post_send
 */

#pragma once

#include "fastblock/msg/rdma/socket.h"
#include "fastblock/msg/rdma/transport_data.h"
#include "fastblock/utils/fmt.h"

#include <spdk/log.h>
#include <spdk/thread.h>

#include <chrono>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <deque>

namespace msg {
namespace rdma {

/**
 * @brief 批量发送配置选项
 */
struct batch_send_options {
    /**
     * @brief 批量发送的请求数量阈值
     * 当累积的请求数量达到此值时，立即触发批量发送
     * 默认值：8（建议范围 8-16）
     */
    size_t batch_size{8};
    
    /**
     * @brief 批量发送的超时时间（微秒）
     * 当第一个请求进入批量队列后，等待此时间后强制发送
     * 避免请求在队列中等待过久导致延迟增加
     * 默认值：10us（在高吞吐场景下几乎不会触发）
     */
    std::chrono::microseconds batch_timeout{std::chrono::microseconds{10}};
    
    /**
     * @brief 是否启用批量发送
     * 可通过配置关闭批量发送功能，保持原有行为
     * 默认值：true
     */
    bool enabled{true};
    
    /**
     * @brief 最大批量大小限制
     * 防止批量过大导致资源耗尽或延迟过高
     * 默认值：64
     */
    size_t max_batch_size{64};
    
    friend std::ostream& operator<<(std::ostream& os, const batch_send_options& o) {
        os << "[batch_send]\n";
        os << "  batch_size: " << o.batch_size << "\n";
        os << "  batch_timeout_us: " << o.batch_timeout.count() << "\n";
        os << "  enabled: " << std::boolalpha << o.enabled << "\n";
        os << "  max_batch_size: " << o.max_batch_size << "\n";
        return os;
    }
};

/**
 * @brief 批量发送统计指标
 * 用于监控批量发送的效果和性能
 */
struct batch_send_stats {
    /**
     * @brief 批量发送总次数
     */
    uint64_t batch_send_count{0};
    
    /**
     * @brief 单次发送总次数（未合并的发送）
     */
    uint64_t single_send_count{0};
    
    /**
     * @brief 总发送的 WR 数量
     */
    uint64_t total_wr_sent{0};
    
    /**
     * @brief 总节省的 Doorbell 次数
     * 计算：total_wr_sent - (batch_send_count + single_send_count)
     */
    uint64_t doorbell_saved{0};
    
    /**
     * @brief 因超时触发的批量发送次数
     */
    uint64_t timeout_triggers{0};
    
    /**
     * @brief 因数量触发的批量发送次数
     */
    uint64_t size_triggers{0};
    
    /**
     * @brief 批量发送失败的次数
     */
    uint64_t failed_count{0};
    
    /**
     * @brief 计算平均批量大小
     */
    double avg_batch_size() const noexcept {
        if (batch_send_count == 0) return 0.0;
        auto total_batched = total_wr_sent - single_send_count;
        return static_cast<double>(total_batched) / batch_send_count;
    }
    
    /**
     * @brief 计算 Doorbell 节省率
     */
    double doorbell_save_rate() const noexcept {
        if (total_wr_sent == 0) return 0.0;
        return static_cast<double>(doorbell_saved) / total_wr_sent * 100.0;
    }
    
    /**
     * @brief 重置统计
     */
    void reset() noexcept {
        batch_send_count = 0;
        single_send_count = 0;
        total_wr_sent = 0;
        doorbell_saved = 0;
        timeout_triggers = 0;
        size_triggers = 0;
        failed_count = 0;
    }
    
    /**
     * @brief 格式化输出统计信息
     */
    std::string fmt() const {
        return FB_FMT_7(
            "batch_send_stats: {batch_send_count: %1%, single_send_count: %2%, "
            "total_wr_sent: %3%, doorbell_saved: %4%, avg_batch_size: %5%, "
            "doorbell_save_rate: %6$%, failed_count: %7%}",
            batch_send_count, single_send_count, total_wr_sent, doorbell_saved,
            avg_batch_size(), doorbell_save_rate(), failed_count);
    }
};

/**
 * @brief 批量发送队列中的请求项
 */
struct batch_request_item {
    /**
     * @brief 待发送的 transport_data
     */
    transport_data* data{nullptr};
    
    /**
     * @brief 发送类型：metadata 或 read
     */
    enum class send_type {
        metadata,   // 发送元数据（IBV_WR_SEND）
        read        // 发送 RDMA Read（IBV_WR_RDMA_READ）
    };
    send_type type{send_type::metadata};
    
    /**
     * @brief WR ID 生成函数
     */
    std::function<uint64_t()> wr_id_gen;
    
    /**
     * @brief 完成回调（可选）
     */
    std::optional<std::function<void(int)>> completion_cb{std::nullopt};
    
    batch_request_item() = default;
    
    batch_request_item(
        transport_data* d, 
        send_type t, 
        std::function<uint64_t()> gen,
        std::optional<std::function<void(int)>> cb = std::nullopt)
        : data{d}, type{t}, wr_id_gen{gen}, completion_cb{cb} {}
};

/**
 * @brief 批量发送器
 * 
 * 负责管理批量发送队列，实现请求合并和优化发送
 */
class batch_sender {
public:
    
    batch_sender() = delete;
    
    /**
     * @brief 构造批量发送器
     * @param sock RDMA socket 引用
     * @param opts 批量发送配置选项
     * @param stats 统计指标引用（可选）
     */
    batch_sender(
        socket& sock, 
        const batch_send_options& opts,
        batch_send_stats& stats)
        : _sock{sock}
        , _opts{opts}
        , _stats{stats}
        , _batch_queue{}
        , _first_request_time{std::nullopt} {}
    
    batch_sender(const batch_sender&) = delete;
    batch_sender(batch_sender&&) = delete;
    batch_sender& operator=(const batch_sender&) = delete;
    batch_sender& operator=(batch_sender&&) = delete;
    
    ~batch_sender() noexcept = default;
    
public:
    
    /**
     * @brief 将请求加入批量发送队列
     * @param item 批量请求项
     * @return 是否立即需要处理（队列已满或超时）
     */
    bool enqueue(batch_request_item&& item) {
        if (!_opts.enabled) {
            // 批量发送未启用，直接发送单个请求
            send_single(std::move(item), true);
            return false;  // 返回false表示请求已处理，无需批量发送
        }
        
        _batch_queue.push_back(std::move(item));
        
        // 记录第一个请求的时间
        if (!_first_request_time.has_value()) {
            _first_request_time = std::chrono::system_clock::now();
        }
        
        // 检查是否达到批量大小阈值
        if (_batch_queue.size() >= _opts.batch_size) {
            return true;  // 需要立即发送
        }
        
        // 检查是否超过最大批量大小（安全保护）
        if (_batch_queue.size() >= _opts.max_batch_size) {
            return true;
        }
        
        return false;  // 继续累积
    }
    
    /**
     * @brief 检查是否应该触发批量发送
     * 基于超时和数量两个条件
     * @return 是否需要发送
     */
    bool should_send() const noexcept {
        if (!_opts.enabled || _batch_queue.empty()) {
            return false;
        }
        
        // 数量触发
        if (_batch_queue.size() >= _opts.batch_size) {
            return true;
        }
        
        // 超时触发
        if (_first_request_time.has_value()) {
            auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::system_clock::now() - _first_request_time.value());
            if (elapsed >= _opts.batch_timeout) {
                return true;
            }
        }
        
        return false;
    }
    
    /**
     * @brief 获取队列大小
     */
    size_t queue_size() const noexcept {
        return _batch_queue.size();
    }
    
    /**
     * @brief 队列是否为空
     */
    bool empty() const noexcept {
        return _batch_queue.empty();
    }
    
    /**
     * @brief 执行批量发送
     * 将队列中的所有请求合并为一次 ibv_post_send 调用
     * @param should_signal 是否需要发送信号（signaled completion）
     * @return 发送结果，nullptr 表示成功
     */
    std::unique_ptr<socket::post_send_result> 
    flush(bool should_signal = false) {
        if (_batch_queue.empty()) {
            return nullptr;
        }
        
        auto batch_size = _batch_queue.size();
        
        // 构建 WR 链表
        ::ibv_send_wr* head_wr{nullptr};
        ::ibv_send_wr* prev_wr{nullptr};
        
        for (auto& item : _batch_queue) {
            ::ibv_send_wr* wr{nullptr};
            
            if (item.type == batch_request_item::send_type::metadata) {
                wr = item.data->make_send_request(item.wr_id_gen, false);
            } else {
                wr = item.data->make_read_request(item.wr_id_gen, false);
            }
            
            if (!head_wr) {
                head_wr = wr;
                if (should_signal) {
                    wr->send_flags |= IBV_SEND_SIGNALED;
                }
            } else {
                prev_wr->next = wr;
            }
            prev_wr = wr;
        }
        
        // 链表结尾
        if (prev_wr) {
            prev_wr->next = nullptr;
        }
        
        // 执行批量发送（单次 Doorbell）
        auto result = _sock.send(head_wr);
        
        // 更新统计
        if (result) {
            _stats.failed_count++;
            // 标记失败的 WR
            for (auto& item : _batch_queue) {
                if (item.type == batch_request_item::send_type::metadata) {
                    item.data->mark_bad_send(result->bad_wr);
                } else {
                    item.data->mark_bad_read(result->bad_wr);
                }
            }
        } else {
            _stats.batch_send_count++;
            _stats.total_wr_sent += batch_size;
            _stats.doorbell_saved += (batch_size - 1);
            
            // 判断触发原因
            if (_first_request_time.has_value()) {
                auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::system_clock::now() - _first_request_time.value());
                if (elapsed >= _opts.batch_timeout) {
                    _stats.timeout_triggers++;
                } else {
                    _stats.size_triggers++;
                }
            }
        }
        
        // 清空队列
        _batch_queue.clear();
        _first_request_time = std::nullopt;
        
        return result;
    }
    
    /**
     * @brief 发送单个请求（非批量模式）
     * 当批量发送禁用或请求需要立即发送时使用
     */
    std::unique_ptr<socket::post_send_result>
    send_single(batch_request_item&& item, bool should_signal = false) {
        ::ibv_send_wr* wr{nullptr};
        
        if (item.type == batch_request_item::send_type::metadata) {
            wr = item.data->make_send_request(item.wr_id_gen, should_signal);
        } else {
            wr = item.data->make_read_request(item.wr_id_gen, should_signal);
        }
        
        auto result = _sock.send(wr);
        
        // 更新统计
        if (result) {
            _stats.failed_count++;
            if (item.type == batch_request_item::send_type::metadata) {
                item.data->mark_bad_send(result->bad_wr);
            } else {
                item.data->mark_bad_read(result->bad_wr);
            }
        } else {
            _stats.single_send_count++;
            _stats.total_wr_sent++;
        }
        
        return result;
    }
    
    /**
     * @brief 强制清空队列（用于连接关闭等场景）
     */
    void force_flush() {
        if (!_batch_queue.empty()) {
            flush(false);
        }
    }
    
    /**
     * @brief 获取统计信息
     */
    const batch_send_stats& get_stats() const noexcept {
        return _stats;
    }
    
private:
    
    socket& _sock;
    const batch_send_options& _opts;
    batch_send_stats& _stats;
    
    /**
     * @brief 批量发送队列
     */
    std::deque<batch_request_item> _batch_queue;
    
    /**
     * @brief 第一个请求进入队列的时间
     * 用于超时判断
     */
    std::optional<std::chrono::system_clock::time_point> _first_request_time;
};

} // namespace rdma
} // namespace msg