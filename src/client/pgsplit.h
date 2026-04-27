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

#include <cstdint>
#include <vector>
#include <string>
#include <stdexcept>
#include <utility>

namespace fastblock {
namespace client {

/**
 * @brief PG 分裂相关异常
 */
class pgsplit_exception : public std::runtime_error {
public:
    explicit pgsplit_exception(const std::string& msg) : std::runtime_error(msg) {}
};

/**
 * @brief PG 分裂算法
 * 
 * 实现与 Ceph 兼容的 PG 分裂算法，支持 pg_num 2^n 约束优化
 * 
 * 性能目标: < 10ns/op (O(1) 时间复杂度，无内存分配)
 * 
 * 数学模型:
 * - old_pg_num = N, new_pg_num = 2^k * N
 * - parent_pg = hash(object) % old_pg_num
 * - child_pg = parent_pg + child_index * old_pg_num
 */
class pgsplit {
public:
    // ==================== 基础工具函数 ====================
    
    /**
     * @brief 判断是否为 2 的幂次方
     * 
     * 使用位运算特性: n & (n-1) == 0 表示 n 是 2 的幂次方
     * 
     * @param n 待检查的数
     * @return true 如果 n 是 2 的幂次方
     */
    static constexpr bool is_power_of_two(unsigned n) {
        return n > 0 && (n & (n - 1)) == 0;
    }
    
    /**
     * @brief 验证 pg_num 是否有效 (必须是 2 的幂次方且 > 0)
     * 
     * @param pg_num pg 数量
     * @return true 如果有效
     */
    static constexpr bool is_valid_pg_num(unsigned pg_num) {
        return is_power_of_two(pg_num);
    }
    
    // ==================== 核心 API ====================
    
    /**
     * @brief 计算分裂位数
     * 
     * split_bits = log2(new_pg_num / old_pg_num)
     * 
     * @param old_pg_num 分裂前的 pg_num
     * @param new_pg_num 分裂后的 pg_num
     * @return 分裂位数 (0 表示没有分裂或无效)
     * @note 性能: O(1) 位运算
     */
    static unsigned calc_split_bits(unsigned old_pg_num, unsigned new_pg_num) {
        // 无增长或减少
        if (new_pg_num <= old_pg_num) {
            return 0;
        }
        
        // old_pg_num 为 0 无效
        if (old_pg_num == 0) {
            return 0;
        }
        
        // 检查是否为整数倍
        unsigned ratio = new_pg_num / old_pg_num;
        if (new_pg_num % old_pg_num != 0) {
            return 0;  // 非整数倍，不支持
        }
        
        // 检查是否为 2 的幂次方
        if (!is_power_of_two(ratio)) {
            return 0;  // 非幂次方分裂（需要通用算法支持）
        }
        
        // 计算位数
        unsigned bits = 0;
        unsigned temp = ratio;
        while (temp > 1) {
            temp >>= 1;
            bits++;
        }
        return bits;
    }
    
    /**
     * @brief 判断 PG 是否是分裂产生的子 PG
     * 
     * @param pg_id 待检查的 PG ID
     * @param old_pg_num 分裂前的 pg_num
     * @param new_pg_num 分裂后的 pg_num
     * @return true 如果该 PG 是由分裂产生的子 PG (pg_id >= old_pg_num)
     * @note 性能: O(1)
     */
    static bool is_child_pg(unsigned pg_id, unsigned old_pg_num, unsigned new_pg_num) {
        // 没有分裂发生
        if (new_pg_num <= old_pg_num) {
            return false;
        }
        
        // pg_id 超出新范围
        if (pg_id >= new_pg_num) {
            return false;
        }
        
        // 子 PG 的 ID 范围: [old_pg_num, new_pg_num)
        return pg_id >= old_pg_num;
    }
    
    /**
     * @brief 计算 PG 的父 PG ID
     * 
     * 公式: parent_pg = pg_id % old_pg_num
     * 
     * @param pg_id PG ID
     * @param old_pg_num 分裂前的 pg_num
     * @return 父 PG ID
     * @note 性能: O(1) 取模运算
     */
    static unsigned get_parent_pg(unsigned pg_id, unsigned old_pg_num) {
        if (old_pg_num == 0) {
            throw pgsplit_exception("old_pg_num cannot be 0");
        }
        return pg_id % old_pg_num;
    }
    
    /**
     * @brief 判断 PG 是否是父 PG
     * 
     * @param pg_id PG ID
     * @param old_pg_num 分裂前的 pg_num
     * @return true 如果是父 PG (pg_id < old_pg_num)
     * @note 性能: O(1)
     */
    static bool is_parent_pg(unsigned pg_id, unsigned old_pg_num) {
        return pg_id < old_pg_num;
    }
    
    /**
     * @brief 判断 PG 是否需要参与分裂
     * 
     * 用于判断一个 PG 在分裂过程中是否需要处理其数据
     * 
     * @param pg_id PG ID
     * @param old_pg_num 分裂前的 pg_num
     * @param new_pg_num 分裂后的 pg_num
     * @return true 如果该 PG 需要参与分裂过程 (必须是父 PG)
     * @note 性能: O(1)
     */
    static bool should_split(unsigned pg_id, unsigned old_pg_num, unsigned new_pg_num) {
        // 没有分裂发生
        if (new_pg_num <= old_pg_num) {
            return false;
        }
        
        // pg_id 超出范围
        if (pg_id >= new_pg_num) {
            return false;
        }
        
        // 只有父 PG 需要参与分裂
        return pg_id < old_pg_num;
    }
    
    /**
     * @brief 计算 PG 在父 PG 子 PG 中的索引
     * 
     * @param pg_id PG ID
     * @param old_pg_num 分裂前的 pg_num
     * @return 子 PG 索引 (0 到 2^split_bits-1)
     * @note 性能: O(1) 除法运算
     */
    static unsigned get_child_index(unsigned pg_id, unsigned old_pg_num) {
        if (old_pg_num == 0) {
            throw pgsplit_exception("old_pg_num cannot be 0");
        }
        return pg_id / old_pg_num;
    }
    
    /**
     * @brief 计算单个子 PG ID
     * 
     * 公式: child_pg = parent_pg_id + child_index * old_pg_num
     * 
     * @param parent_pg_id 父 PG ID
     * @param child_index 子 PG 索引
     * @param old_pg_num 分裂前的 pg_num
     * @return 子 PG ID
     * @note 性能: O(1) 乘法运算
     */
    static unsigned calc_child_pg_id(unsigned parent_pg_id, unsigned child_index, unsigned old_pg_num) {
        if (old_pg_num == 0) {
            throw pgsplit_exception("old_pg_num cannot be 0");
        }
        return parent_pg_id + child_index * old_pg_num;
    }
    
    /**
     * @brief 计算所有子 PG 列表
     * 
     * @param parent_pg_id 父 PG ID
     * @param split_bits 分裂位数
     * @param old_pg_num 分裂前的 pg_num
     * @param out_child_pgs 输出缓冲区 (最少需要 1 << split_bits 个元素)
     * @param max_count 输出缓冲区最大容量
     * @return 实际写入的子 PG 数量
     * @note 性能: O(2^split_bits) 
     */
    static unsigned calc_child_pgs(
        unsigned parent_pg_id, 
        unsigned split_bits, 
        unsigned old_pg_num,
        unsigned* out_child_pgs,
        unsigned max_count) {
        
        if (old_pg_num == 0) {
            throw pgsplit_exception("old_pg_num cannot be 0");
        }
        
        unsigned child_count = 1u << split_bits;
        if (child_count > max_count) {
            throw pgsplit_exception("output buffer too small");
        }
        
        for (unsigned i = 0; i < child_count; ++i) {
            out_child_pgs[i] = parent_pg_id + i * old_pg_num;
        }
        
        return child_count;
    }
    
    // ==================== 参数验证 API ====================
    
    /**
     * @brief 验证 pg_num 是否是 2 的幂次方
     * 
     * @param pg_num pg 数量
     * @param pg_name 用于错误信息的名称
     * @throws pgsplit_exception 如果不是 2 的幂次方
     */
    static void validate_pg_num_or_throw(unsigned pg_num, const char* pg_name) {
        if (!is_valid_pg_num(pg_num)) {
            throw pgsplit_exception(
                std::string(pg_name) + " must be a power of 2, got " + std::to_string(pg_num));
        }
    }
    
    /**
     * @brief 验证分裂参数是否有效 (2^n 约束)
     * 
     * @param old_pg_num 旧 pg_num
     * @param new_pg_num 新 pg_num
     * @return true 如果有效 (old > 0, new > old, new/old 是 2 的幂次方)
     */
    static bool is_valid_split(unsigned old_pg_num, unsigned new_pg_num) {
        if (old_pg_num == 0) return false;
        if (new_pg_num <= old_pg_num) return false;
        if (new_pg_num % old_pg_num != 0) return false;
        
        unsigned ratio = new_pg_num / old_pg_num;
        return is_power_of_two(ratio);
    }
    
    /**
     * @brief 验证分裂参数，无效则抛异常
     * 
     * @param old_pg_num 旧 pg_num
     * @param new_pg_num 新 pg_num
     * @throws pgsplit_exception 如果参数无效
     */
    static void validate_split_or_throw(unsigned old_pg_num, unsigned new_pg_num) {
        if (old_pg_num == 0) {
            throw pgsplit_exception("old_pg_num cannot be 0");
        }
        
        if (new_pg_num <= old_pg_num) {
            throw pgsplit_exception("new_pg_num must be greater than old_pg_num");
        }
        
        if (new_pg_num % old_pg_num != 0) {
            throw pgsplit_exception("new_pg_num must be multiple of old_pg_num");
        }
        
        unsigned ratio = new_pg_num / old_pg_num;
        if (!is_power_of_two(ratio)) {
            throw pgsplit_exception("split ratio (new_pg_num/old_pg_num) must be power of 2");
        }
    }
    
    // ==================== 辅助 API ====================
    
    /**
     * @brief 计算下一次有效的 pg_num
     * 
     * 如果 pg_num 不是 2 的幂次方，返回最近的较大 2 的幂次方
     * 如果已经是 2 的幂次方，返回 2 倍
     * 
     * @param current_pg_num 当前的 pg_num
     * @return 下一个推荐的 pg_num
     */
    static unsigned next_recommended_pg_num(unsigned current_pg_num) {
        if (current_pg_num == 0) {
            return 2;
        }
        
        if (is_power_of_two(current_pg_num)) {
            return current_pg_num * 2;
        }
        
        // 找到最近的较大 2 的幂次方
        unsigned n = 1;
        while (n <= current_pg_num) {
            n <<= 1;
        }
        return n;
    }
    
    /**
     * @brief 获取 pg_num 对应的位数
     * 
     * @param pg_num pg 数量 (必须是 2 的幂次方)
     * @return log2(pg_num)
     */
    static unsigned pg_num_to_bits(unsigned pg_num) {
        if (pg_num == 0) {
            throw pgsplit_exception("pg_num cannot be 0");
        }
        
        unsigned bits = 0;
        while ((1u << bits) < pg_num) {
            bits++;
        }
        return bits;
    }
    
    /**
     * @brief 获取分裂的统计信息
     */
    struct split_stats {
        unsigned parent_count;          // 父 PG 数量
        unsigned child_count;           // 子 PG 总数
        unsigned split_bits;            // 分裂位数
        unsigned children_per_parent;  // 每个父 PG 的子 PG 数
    };
    
    /**
     * @brief 获取分裂统计信息
     * 
     * @param old_pg_num 旧 pg_num
     * @param new_pg_num 新 pg_num
     * @return split_stats 结构
     */
    static split_stats get_split_stats(unsigned old_pg_num, unsigned new_pg_num) {
        split_stats stats;
        stats.parent_count = old_pg_num;
        stats.child_count = new_pg_num - old_pg_num;
        stats.split_bits = calc_split_bits(old_pg_num, new_pg_num);
        stats.children_per_parent = 1u << stats.split_bits;
        return stats;
    }
    
    /**
     * @brief 获取 pg_num 的有效范围
     */
    struct pg_num_range {
        unsigned min_pg_num;  // 最小有效 pg_num (通常为 32)
        unsigned max_pg_num;  // 最大有效 pg_num (通常为 PG_NUM_MAX)
    };
    
    /**
     * @brief 检查 pg_num 是否在有效范围内
     */
    static constexpr bool is_pg_num_in_range(unsigned pg_num, unsigned min_pg_num, unsigned max_pg_num) {
        return pg_num >= min_pg_num && pg_num <= max_pg_num;
    }
};

// ==================== 静态断言 ====================

// 验证 pgsplit 类的关键属性 (2的幂次方，覆盖常用范围)
static_assert(pgsplit::is_power_of_two(1), "1 should be power of 2");
static_assert(pgsplit::is_power_of_two(2), "2 should be power of 2");
static_assert(pgsplit::is_power_of_two(4), "4 should be power of 2");
static_assert(pgsplit::is_power_of_two(8), "8 should be power of 2");
static_assert(pgsplit::is_power_of_two(16), "16 should be power of 2");
static_assert(pgsplit::is_power_of_two(32), "32 should be power of 2");
static_assert(pgsplit::is_power_of_two(64), "64 should be power of 2");
static_assert(pgsplit::is_power_of_two(128), "128 should be power of 2");
static_assert(pgsplit::is_power_of_two(256), "256 should be power of 2");
static_assert(pgsplit::is_power_of_two(512), "512 should be power of 2");
static_assert(pgsplit::is_power_of_two(1024), "1024 should be power of 2");
static_assert(pgsplit::is_power_of_two(2048), "2048 should be power of 2");
static_assert(pgsplit::is_power_of_two(4096), "4096 should be power of 2");
static_assert(pgsplit::is_power_of_two(8192), "8192 should be power of 2");
static_assert(pgsplit::is_power_of_two(16384), "16384 should be power of 2");
static_assert(pgsplit::is_power_of_two(32768), "32768 should be power of 2");
static_assert(pgsplit::is_power_of_two(65536), "65536 should be power of 2");

// 验证非 2 的幂次方
static_assert(!pgsplit::is_power_of_two(0), "0 should not be power of 2");
static_assert(!pgsplit::is_power_of_two(3), "3 should not be power of 2");
static_assert(!pgsplit::is_power_of_two(5), "5 should not be power of 2");
static_assert(!pgsplit::is_power_of_two(6), "6 should not be power of 2");
static_assert(!pgsplit::is_power_of_two(7), "7 should not be power of 2");
static_assert(!pgsplit::is_power_of_two(9), "9 should not be power of 2");
static_assert(!pgsplit::is_power_of_two(10), "10 should not be power of 2");
static_assert(!pgsplit::is_power_of_two(12), "12 should not be power of 2");
static_assert(!pgsplit::is_power_of_two(15), "15 should not be power of 2");
static_assert(!pgsplit::is_power_of_two(50), "50 should not be power of 2");
static_assert(!pgsplit::is_power_of_two(100), "100 should not be power of 2");
static_assert(!pgsplit::is_power_of_two(1000), "1000 should not be power of 2");
static_assert(!pgsplit::is_power_of_two(1023), "1023 should not be power of 2");
static_assert(!pgsplit::is_power_of_two(1025), "1025 should not be power of 2");

// 验证 pg_num 有效性 (覆盖常用范围)
static_assert(pgsplit::is_valid_pg_num(32), "32 should be valid pg_num");
static_assert(pgsplit::is_valid_pg_num(64), "64 should be valid pg_num");
static_assert(pgsplit::is_valid_pg_num(128), "128 should be valid pg_num");
static_assert(pgsplit::is_valid_pg_num(256), "256 should be valid pg_num");
static_assert(pgsplit::is_valid_pg_num(512), "512 should be valid pg_num");
static_assert(pgsplit::is_valid_pg_num(1024), "1024 should be valid pg_num");
static_assert(pgsplit::is_valid_pg_num(2048), "2048 should be valid pg_num");
static_assert(pgsplit::is_valid_pg_num(4096), "4096 should be valid pg_num");
static_assert(!pgsplit::is_valid_pg_num(0), "0 should not be valid pg_num");
static_assert(!pgsplit::is_valid_pg_num(1), "1 should not be valid pg_num (below min)");
static_assert(!pgsplit::is_valid_pg_num(3), "3 should not be valid pg_num");
static_assert(!pgsplit::is_valid_pg_num(50), "50 should not be valid pg_num");
static_assert(!pgsplit::is_valid_pg_num(100), "100 should not be valid pg_num");

}  // namespace client
}  // namespace fastblock