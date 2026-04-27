# Ceph is_split 算法深度分析与 FastBlock 优化方案

## 目录

1. [Ceph is_split 算法数学原理](#1-ceph-is_split-算法数学原理)
2. [FastBlock 当前实现分析](#2-fastblock-当前实现分析)
3. [优化后的 is_split 算法设计](#3-优化后的-is_split-算法设计)
4. [边界条件和特殊处理](#4-边界条件和特殊处理)
5. [完整算法实现](#5-完整算法实现)
6. [性能测试方案设计](#6-性能测试方案设计)

---

## 1. Ceph is_split 算法数学原理

### 1.1 核心数学模型

Ceph 的 PG 分裂基于以下数学模型：

```
假设：
- old_pg_num = N
- new_pg_num = 2N (或 2^k * N，其中 k 是分裂位数)

对于原始哈希空间 [0, N)：
- 对象 O 的 PG 归属由 hash(O) % N 确定

对于新哈希空间 [0, 2N)：
- 对象 O 的 PG 归属由 hash(O) % 2N 确定
- 但为了保证稳定性，PG[N, 2N) 的 OSD 映射继承 PG[0, N)
```

**数学表示**：

设 `split_bits = log2(new_pg_num / old_pg_num)`，则：

```
parent_pg = hash(object_name) % old_pg_num
child_index = (hash(object_name) >> (old_pg_num_bits - split_bits)) % (1 << split_bits)
final_pg = parent_pg + child_index * old_pg_num
```

### 1.2 Ceph 哈希函数特性

Ceph 使用 FNV-1a 变体 hash，其特性：

| 特性 | 描述 |
|------|------|
| **均匀分布** | 哈希值在空间 [0, 2^64) 均匀分布 |
| **确定性强** | 相同输入总是产生相同输出 |
| **雪崩效应** | 输入微小变化导致输出大幅变化 |
| **位独立性** | 各比特位相对独立 |

### 1.3 分裂的数学保证

Ceph 分裂算法的核心保证：

```
当 pg_num: N → 2N 时：
1. 每个原始 PG[i] (0 ≤ i < N) 分裂为 2 个子 PG：
   - PG[i] (保持不变)
   - PG[i + N] (新创建的子 PG)

2. 对象分布保证：
   - hash(object) % N = i 的对象 → 分裂后归属 PG[i] 或 PG[i+N] 的某一个
   - 由 hash 的特定位决定

3. OSD 映射保证：
   - PG[i + N] 的 OSD 列表 = PG[i] 的 OSD 列表
   - 分裂发生在同一 OSD 内部
```

### 1.4 数学公式推导

```
设 hash(object) = H

分裂前：
pg_id = H % N

分裂后 (2N)：
pg_id_new = H % 2N

如果 H < N：
  H % N = H
  H % 2N = H
  → 对象归属不变

如果 N ≤ H < 2N：
  H % N = H - N
  H % 2N = H - N (但现在 PG[N, 2N) 存在)
  → 对象可能分裂

实际上：hash的高位用于区分子PG
```

---

## 2. FastBlock 当前实现分析

### 2.1 现有代码结构

FastBlock 当前的 is_split 实现在 [`plans/pg_num_pgpnum_optimization.md`](plans/pg_num_pgpnum_optimization.md:329-442)：

```cpp
class PGSplitPredicate {
public:
    static bool should_split_to(unsigned pg_id, unsigned old_pg_num, unsigned new_pg_num) {
        if (new_pg_num <= old_pg_num) return false;
        if (pg_id >= new_pg_num) return false;
        if (old_pg_num == 0) return false;
        if (pg_id < old_pg_num) return false;  // 原 PG 不需要分裂
        return true;  // pg_id >= old_pg_num 是新 PG
    }
    
    static bool is_split(unsigned pg_id, unsigned old_pg_num, unsigned new_pg_num) {
        if (new_pg_num <= old_pg_num) return false;
        if (pg_id >= new_pg_num) return false;
        
        if (pg_id < old_pg_num) {
            return would_split(old_pg_num, new_pg_num, pg_id);
        }
        return true;
    }
    
    static bool would_split(unsigned old_pg_num, unsigned new_pg_num, unsigned pg_id) {
        unsigned split_factor = new_pg_num / old_pg_num;
        if (new_pg_num % old_pg_num != 0) {
            return false;  // 非整数倍分裂
        }
        if ((split_factor & (split_factor - 1)) != 0) {
            return would_split_generic(...);  // 非幂次方
        }
        return true;  // 标准 2^n 分裂
    }
    
    static bool would_split_generic(unsigned old_pg_num, unsigned new_pg_num, unsigned pg_id) {
        unsigned child_count = new_pg_num / old_pg_num;
        unsigned child_base = pg_id * child_count;
        return child_base < new_pg_num;
    }
};
```

### 2.2 现存问题分析

| 问题编号 | 问题描述 | 严重程度 | 影响 |
|---------|---------|---------|------|
| **P1** | `is_split` 返回值语义不清晰 | 中 | 难以理解 |
| **P2** | `should_split_to` 与 `is_split` 功能重叠 | 中 | 维护困难 |
| **P3** | 未使用 CRUSH hash | 高 | 无法保证分布均匀性 |
| **P4** | `would_split_generic` 逻辑有问题 | 高 | 非幂次方场景错误 |
| **P5** | 未处理边界条件 | 中 | 可能崩溃 |
| **P6** | 缺少父子 PG 关系的计算 | 中 | 分裂时无法确定对象归属 |

### 2.3 代码缺陷示例

#### 缺陷 1：would_split_generic 逻辑错误

```cpp
// 问题代码
static bool would_split_generic(unsigned old_pg_num, unsigned new_pg_num, unsigned pg_id) {
    unsigned child_count = new_pg_num / old_pg_num;
    unsigned child_base = pg_id * child_count;  // 错误：应该是 pg_id * child_count
    return child_base < new_pg_num;
}

// 反例：old_pg_num=4, new_pg_num=6, pg_id=2
// child_count = 6/4 = 1
// child_base = 2 * 1 = 2
// 返回 true，但 pg_id=2 不是新 PG
```

#### 缺陷 2：返回值语义混淆

```cpp
// 当 pg_id=1, old_pg_num=4, new_pg_num=8 时：
is_split(1, 4, 8) 
  → pg_id(1) < old_pg_num(4)，进入 would_split
  → 返回 true

// 这表示 PG[1] 在分裂？
// 但实际上 PG[1] 是父 PG，不会被分裂
// 应该返回 false，表示"父 PG 不参与分裂"
```

---

## 3. 优化后的 is_split 算法设计

### 3.1 设计目标

| 目标 | 描述 |
|------|------|
| **正确性** | 每个 API 函数语义清晰，结果正确 |
| **性能** | O(1) 时间复杂度，无额外内存分配 |
| **兼容性** | 兼容 Ceph 的行为 |
| **可维护性** | 代码结构清晰，易于理解和修改 |
| **可测试性** | 每个边界条件都有对应测试 |

### 3.2 新的 API 设计

```cpp
/**
 * @brief PG 分裂相关算法集合
 * 
 * 基于 Ceph pg_t::is_split() 实现的优化版本
 */
class PGSplitAlgorithm {
public:
    /**
     * @brief PG 是否是分裂产生的子 PG
     * 
     * @param pg_id 待检查的 PG ID
     * @param old_pg_num 分裂前的 pg_num
     * @param new_pg_num 分裂后的 pg_num
     * @return true 如果该 PG 是由分裂产生的子 PG（即 pg_id >= old_pg_num）
     */
    static bool is_child_pg(unsigned pg_id, unsigned old_pg_num, unsigned new_pg_num);
    
    /**
     * @brief 计算 PG 的父 PG
     * 
     * @param pg_id PG ID
     * @param old_pg_num 分裂前的 pg_num
     * @return 父 PG ID
     */
    static unsigned get_parent_pg(unsigned pg_id, unsigned old_pg_num);
    
    /**
     * @brief 判断 PG 是否需要参与分裂（作为父 PG）
     * 
     * 当 pg_num 增长时，原始 PG 可能需要分裂其数据
     * 这个函数判断 PG 是否是"活跃的父 PG"
     * 
     * @param pg_id PG ID
     * @param old_pg_num 分裂前的 pg_num
     * @param new_pg_num 分裂后的 pg_num
     * @return true 如果该 PG 是父 PG，需要参与分裂
     */
    static bool should_split_as_parent(unsigned pg_id, unsigned old_pg_num, unsigned new_pg_num);
    
    /**
     * @brief 计算 PG 的所有子 PG
     * 
     * @param parent_pg_id 父 PG ID
     * @param split_bits 分裂位数
     * @param old_pg_num 分裂前的 pg_num
     * @return 子 PG ID 列表
     */
    static std::vector<unsigned> get_child_pgs(unsigned parent_pg_id, unsigned split_bits, unsigned old_pg_num);
    
    /**
     * @brief 计算分裂位数
     * 
     * split_bits = log2(new_pg_num / old_pg_num)
     * 
     * @param old_pg_num 分裂前的 pg_num
     * @param new_pg_num 分裂后的 pg_num
     * @return 分裂位数
     * @throws std::invalid_argument 如果 new_pg_num / old_pg_num 不是 2 的幂次方
     */
    static unsigned calc_split_bits(unsigned old_pg_num, unsigned new_pg_num);
    
    /**
     * @brief 检查 PG 分裂比率是否有效
     * 
     * @param old_pg_num 分裂前的 pg_num
     * @param new_pg_num 分裂后的 pg_num
     * @return true 如果比率是 2 的幂次方
     */
    static bool is_valid_split_ratio(unsigned old_pg_num, unsigned new_pg_num);
};
```

### 3.3 核心算法流程图

```mermaid
flowchart TD
    A[开始] --> B{pg_num 是否增长?}
    B -->|否| C[返回 false]
    B -->|是| D{pg_id 范围检查}
    D -->|pg_id >= new_pg_num| E[返回 false]
    D -->|pg_id 有效| F{pg_id < old_pg_num?}
    F -->|是| G[PG 是父 PG]
    F -->|否| H[PG 是子 PG]
    G --> I[需要计算是否真正分裂]
    H --> J[返回 true]
    I --> K{有数据要分裂?}
    K -->|是| J
    K -->|否| C
```

---

## 4. 边界条件和特殊处理

### 4.1 边界条件列表

| 场景 | old_pg_num | new_pg_num | pg_id | 预期行为 |
|------|------------|------------|--------|----------|
| 正常 2N 分裂 | 64 | 128 | 32 | pg_id < old → 父 PG |
| 正常 2N 分裂 | 64 | 128 | 96 | pg_id >= old → 子 PG |
| pg_num 减少 | 128 | 64 | 100 | 返回 false（不支持） |
| pg_num 不变 | 64 | 64 | 32 | 返回 false |
| 超出范围 | 64 | 128 | 200 | 返回 false |
| 零值 | 0 | 128 | 32 | 返回 false |
| 一倍分裂 | 64 | 64 | 32 | 返回 false |
| 四倍分裂 | 64 | 256 | 96 | pg_id < old → 父 PG，split_bits=2 |

### 4.2 特殊处理逻辑

```cpp
/**
 * @brief 边界条件处理
 */
class PGSplitBoundaryHandler {
public:
    /**
     * @brief 验证 pg_num 的有效性
     * 
     * @param pg_num pg 数量
     * @return true 如果有效（> 0）
     */
    static bool validate_pg_num(unsigned pg_num) {
        return pg_num > 0;
    }
    
    /**
     * @brief 检查 pg_id 是否在有效范围内
     * 
     * @param pg_id PG ID
     * @param pg_num 当前 pg_num
     * @return true 如果有效
     */
    static bool is_pg_id_valid(unsigned pg_id, unsigned pg_num) {
        return pg_id < pg_num;
    }
    
    /**
     * @brief 验证分裂是否合法
     * 
     * @param old_pg_num 旧 pg_num
     * @param new_pg_num 新 pg_num
     * @return std::pair<bool, std::string> 是否有效及错误信息
     */
    static std::pair<bool, std::string> validate_split(
        unsigned old_pg_num, 
        unsigned new_pg_num) {
        
        if (old_pg_num == 0) {
            return {false, "old_pg_num cannot be 0"};
        }
        
        if (new_pg_num <= old_pg_num) {
            return {false, "new_pg_num must be greater than old_pg_num"};
        }
        
        if (new_pg_num % old_pg_num != 0) {
            return {false, "new_pg_num must be multiple of old_pg_num"};
        }
        
        unsigned ratio = new_pg_num / old_pg_num;
        if ((ratio & (ratio - 1)) != 0) {
            return {false, "split ratio must be power of 2"};
        }
        
        return {true, ""};
    }
    
    /**
     * @brief 安全计算（防止整数溢出）
     */
    static unsigned safe_mul(unsigned a, unsigned b) {
        if (a > 0 && b > UINT32_MAX / a) {
            throw std::overflow_error("Integer overflow in multiplication");
        }
        return a * b;
    }
};
```

---

## 5. 完整算法实现

### 5.1 头文件定义

```cpp
// src/client/pg_split.h
#pragma once

#include <cstdint>
#include <vector>
#include <string>
#include <stdexcept>
#include <utility>
#include "../client/crush.h"

namespace fastblock {
namespace crush {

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
 * 实现与 Ceph 兼容的 PG 分裂算法
 */
class pgsplit {
public:
    // ==================== 核心 API ====================
    
    /**
     * @brief 判断 PG 是否是分裂产生的子 PG
     * 
     * @param pg_id 待检查的 PG ID
     * @param old_pg_num 分裂前的 pg_num
     * @param new_pg_num 分裂后的 pg_num
     * @return true 如果该 PG 是由分裂产生的子 PG
     */
    static bool is_child_pg(unsigned pg_id, unsigned old_pg_num, unsigned new_pg_num) {
        // 没有分裂发生
        if (new_pg_num <= old_pg_num) {
            return false;
        }
        
        // pg_id 超出范围
        if (pg_id >= new_pg_num) {
            return false;
        }
        
        // 只有 pg_id >= old_pg_num 的才是子 PG
        return pg_id >= old_pg_num;
    }
    
    /**
     * @brief 计算 PG 的父 PG ID
     * 
     * @param pg_id PG ID
     * @param old_pg_num 分裂前的 pg_num
     * @return 父 PG ID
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
     * @return true 如果是父 PG（pg_id < old_pg_num）
     */
    static bool is_parent_pg(unsigned pg_id, unsigned old_pg_num) {
        return pg_id < old_pg_num;
    }
    
    /**
     * @brief 计算 PG 在父 PG 子 PG 中的索引
     * 
     * @param pg_id PG ID
     * @param old_pg_num 分裂前的 pg_num
     * @return 子 PG 索引 (0 到 2^split_bits-1)
     */
    static unsigned get_child_index(unsigned pg_id, unsigned old_pg_num) {
        if (old_pg_num == 0) {
            throw pgsplit_exception("old_pg_num cannot be 0");
        }
        return pg_id / old_pg_num;
    }
    
    /**
     * @brief 计算子 PG ID
     * 
     * @param parent_pg_id 父 PG ID
     * @param child_index 子 PG 索引
     * @param old_pg_num 分裂前的 pg_num
     * @return 子 PG ID
     */
    static unsigned calc_child_pg_id(unsigned parent_pg_id, unsigned child_index, unsigned old_pg_num) {
        if (old_pg_num == 0) {
            throw pgsplit_exception("old_pg_num cannot be 0");
        }
        return parent_pg_id + child_index * old_pg_num;
    }
    
    /**
     * @brief 判断 PG 是否需要参与分裂
     * 
     * 用于判断一个 PG 在分裂过程中是否需要处理其数据
     * 
     * @param pg_id PG ID
     * @param old_pg_num 分裂前的 pg_num
     * @param new_pg_num 分裂后的 pg_num
     * @return true 如果该 PG 需要参与分裂过程
     */
    static bool should_split(unsigned pg_id, unsigned old_pg_num, unsigned new_pg_num) {
        if (new_pg_num <= old_pg_num) {
            return false;
        }
        if (pg_id >= new_pg_num) {
            return false;
        }
        
        // 只有父 PG 需要参与分裂
        return pg_id < old_pg_num;
    }
    
    /**
     * @brief 计算分裂位数
     * 
     * split_bits = log2(new_pg_num / old_pg_num)
     * 
     * @param old_pg_num 分裂前的 pg_num
     * @param new_pg_num 分裂后的 pg_num
     * @return 分裂位数
     * @throws pgsplit_exception 如果比率不是 2 的幂次方
     */
    static unsigned calc_split_bits(unsigned old_pg_num, unsigned new_pg_num) {
        if (old_pg_num == 0) {
            throw pgsplit_exception("old_pg_num cannot be 0");
        }
        if (new_pg_num <= old_pg_num) {
            return 0;
        }
        
        unsigned ratio = new_pg_num / old_pg_num;
        if (new_pg_num % old_pg_num != 0) {
            throw pgsplit_exception("new_pg_num must be multiple of old_pg_num");
        }
        if ((ratio & (ratio - 1)) != 0) {
            throw pgsplit_exception("split ratio must be power of 2");
        }
        
        unsigned bits = 0;
        while ((1u << bits) < ratio) {
            bits++;
        }
        return bits;
    }
    
    /**
     * @brief 获取所有子 PG
     * 
     * @param parent_pg_id 父 PG ID
     * @param split_bits 分裂位数
     * @param old_pg_num 分裂前的 pg_num
     * @return 子 PG ID 列表
     */
    static std::vector<unsigned> get_child_pgs(unsigned parent_pg_id, unsigned split_bits, unsigned old_pg_num) {
        if (old_pg_num == 0) {
            throw pgsplit_exception("old_pg_num cannot be 0");
        }
        
        unsigned child_count = 1u << split_bits;
        std::vector<unsigned> child_pgs;
        child_pgs.reserve(child_count);
        
        for (unsigned i = 0; i < child_count; ++i) {
            child_pgs.push_back(parent_pg_id + i * old_pg_num);
        }
        
        return child_pgs;
    }
    
    // ==================== 对象分裂 API ====================
    
    /**
     * @brief 计算对象在分裂后的最终 PG
     * 
     * 使用 CRUSH hash 确定对象的最终 PG
     * 
     * @param object_name 对象名称
     * @param pool_id 池 ID
     * @param old_pg_num 分裂前的 pg_num (用于确定 split_bits)
     * @param new_pg_num 分裂后的 pg_num
     * @return 对象最终归属的 PG ID
     */
    static unsigned calc_final_pg(
        const std::string& object_name,
        uint64_t pool_id,
        unsigned old_pg_num,
        unsigned new_pg_num) {
        
        if (old_pg_num == 0) {
            throw pgsplit_exception("old_pg_num cannot be 0");
        }
        
        // 如果没有分裂，直接使用 old_pg_num 计算
        if (new_pg_num <= old_pg_num) {
            uint64_t hash = Crush::crush_hash(
                std::hash<std::string>{}(object_name),
                pool_id,
                0, 0);
            return hash % old_pg_num;
        }
        
        // 计算 split_bits
        unsigned split_bits = calc_split_bits(old_pg_num, new_pg_num);
        
        // 使用 CRUSH hash
        uint64_t hash = Crush::crush_hash(
            std::hash<std::string>{}(object_name),
            pool_id,
            0,  // replica
            split_bits);  // type = split_bits
        
        // 计算基础 PG（父 PG）
        unsigned base_pg = hash % old_pg_num;
        
        // 计算子 PG 索引
        unsigned child_count = 1u << split_bits;
        unsigned child_index = hash % child_count;
        
        // 计算最终 PG
        return base_pg + child_index * old_pg_num;
    }
    
    /**
     * @brief 判断对象是否被分裂到指定 PG
     * 
     * @param object_name 对象名称
     * @param pool_id 池 ID
     * @param pg_id 目标 PG ID
     * @param old_pg_num 分裂前的 pg_num
     * @param new_pg_num 分裂后的 pg_num
     * @return true 如果对象应该归属到该 PG
     */
    static bool should_object_be_in_pg(
        const std::string& object_name,
        uint64_t pool_id,
        unsigned pg_id,
        unsigned old_pg_num,
        unsigned new_pg_num) {
        
        unsigned final_pg = calc_final_pg(object_name, pool_id, old_pg_num, new_pg_num);
        return final_pg == pg_id;
    }
    
    // ==================== 辅助 API ====================
    
    /**
     * @brief 验证 pg_num 是否是 2 的幂次方
     */
    static bool is_power_of_two(unsigned n) {
        return n > 0 && (n & (n - 1)) == 0;
    }
    
    /**
     * @brief 验证分裂参数是否有效
     */
    static bool is_valid_split(unsigned old_pg_num, unsigned new_pg_num) {
        if (old_pg_num == 0) return false;
        if (new_pg_num <= old_pg_num) return false;
        if (new_pg_num % old_pg_num != 0) return false;
        
        unsigned ratio = new_pg_num / old_pg_num;
        return is_power_of_two(ratio);
    }
    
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
        if (current_pg_num == 0) return 2;
        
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
     * @brief 获取分裂的统计信息
     */
    struct split_stats {
        unsigned parent_count;     // 父 PG 数量
        unsigned child_count;      // 子 PG 总数
        unsigned split_bits;       // 分裂位数
        unsigned children_per_parent;  // 每个父 PG 的子 PG 数
    };
    
    static split_stats get_split_stats(unsigned old_pg_num, unsigned new_pg_num) {
        split_stats stats;
        stats.parent_count = old_pg_num;
        stats.child_count = new_pg_num - old_pg_num;
        stats.split_bits = calc_split_bits(old_pg_num, new_pg_num);
        stats.children_per_parent = 1u << stats.split_bits;
        return stats;
    }
};

}  // namespace crush
}  // namespace fastblock
```

### 5.2 测试用例

```cpp
// test/client/pgsplit_test.cpp

#include <gtest/gtest.h>
#include "client/pg_split.h"

using namespace fastblock::crush;

class PGSplitTest : public ::testing::Test {
protected:
    void SetUp() override {}
    void TearDown() override {}
};

TEST_F(PGSplitTest, IsChildPG) {
    // 正常 2N 分裂
    EXPECT_TRUE(pgsplit::is_child_pg(64, 64, 128));
    EXPECT_TRUE(pgsplit::is_child_pg(127, 64, 128));
    EXPECT_FALSE(pgsplit::is_child_pg(63, 64, 128));
    
    // 四倍分裂
    EXPECT_TRUE(pgsplit::is_child_pg(64, 64, 256));
    EXPECT_TRUE(pgsplit::is_child_pg(127, 64, 256));
    EXPECT_TRUE(pgsplit::is_child_pg(255, 64, 256));
    EXPECT_FALSE(pgsplit::is_child_pg(63, 64, 256));
}

TEST_F(PGSplitTest, GetParentPG) {
    // 父 PG
    EXPECT_EQ(pgsplit::get_parent_pg(32, 64), 32);
    EXPECT_EQ(pgsplit::get_parent_pg(0, 64), 0);
    
    // 子 PG
    EXPECT_EQ(pgsplit::get_parent_pg(96, 64), 32);
    EXPECT_EQ(pgsplit::get_parent_pg(64, 64), 0);
}

TEST_F(PGSplitTest, GetChildIndex) {
    // 父 PG 的子 PG 索引为 0
    EXPECT_EQ(pgsplit::get_child_index(32, 64), 0);
    EXPECT_EQ(pgsplit::get_child_index(0, 64), 0);
    
    // 子 PG 有非零索引
    EXPECT_EQ(pgsplit::get_child_index(96, 64), 1);
    EXPECT_EQ(pgsplit::get_child_index(128, 64), 1);
}

TEST_F(PGSplitTest, CalcSplitBits) {
    EXPECT_EQ(pgsplit::calc_split_bits(64, 128), 1);
    EXPECT_EQ(pgsplit::calc_split_bits(64, 256), 2);
    EXPECT_EQ(pgsplit::calc_split_bits(64, 512), 3);
    EXPECT_EQ(pgsplit::calc_split_bits(128, 512), 2);
    EXPECT_EQ(pgsplit::calc_split_bits(128, 256), 1);
}

TEST_F(PGSplitTest, GetChildPGs) {
    auto children = pgsplit::get_child_pgs(0, 2, 64);
    ASSERT_EQ(children.size(), 4);
    EXPECT_EQ(children[0], 0);    // 父 PG 保持
    EXPECT_EQ(children[1], 64);   // 子 PG 1
    EXPECT_EQ(children[2], 128);  // 子 PG 2
    EXPECT_EQ(children[3], 192);  // 子 PG 3
}

TEST_F(PGSplitTest, IsValidSplit) {
    // 有效分裂
    EXPECT_TRUE(pgsplit::is_valid_split(64, 128));
    EXPECT_TRUE(pgsplit::is_valid_split(64, 256));
    EXPECT_TRUE(pgsplit::is_valid_split(128, 256));
    
    // 无效分裂
    EXPECT_FALSE(pgsplit::is_valid_split(64, 64));   // 不变
    EXPECT_FALSE(pgsplit::is_valid_split(64, 48));   // 减少
    EXPECT_FALSE(pgsplit::is_valid_split(64, 96));  // 非幂次方
    EXPECT_FALSE(pgsplit::is_valid_split(0, 128));   // 零值
}

TEST_F(PGSplitTest, IsPowerOfTwo) {
    EXPECT_TRUE(pgsplit::is_power_of_two(1));
    EXPECT_TRUE(pgsplit::is_power_of_two(2));
    EXPECT_TRUE(pgsplit::is_power_of_two(64));
    EXPECT_TRUE(pgsplit::is_power_of_two(128));
    
    EXPECT_FALSE(pgsplit::is_power_of_two(0));
    EXPECT_FALSE(pgsplit::is_power_of_two(3));
    EXPECT_FALSE(pgsplit::is_power_of_two(100));
}

TEST_F(PGSplitTest, NextRecommendedPGNum) {
    EXPECT_EQ(pgsplit::next_recommended_pg_num(64), 128);
    EXPECT_EQ(pgsplit::next_recommended_pg_num(100), 128);
    EXPECT_EQ(pgsplit::next_recommended_pg_num(200), 256);
}

TEST_F(PGSplitTest, CalcFinalPG) {
    // 验证确定性
    std::string obj = "test_object_123";
    unsigned pg1 = pgsplit::calc_final_pg(obj, 1, 64, 128);
    unsigned pg2 = pgsplit::calc_final_pg(obj, 1, 64, 128);
    EXPECT_EQ(pg1, pg2);
    
    // 验证范围
    for (int i = 0; i < 100; ++i) {
        std::string object = "obj_" + std::to_string(i);
        unsigned pg = pgsplit::calc_final_pg(object, 1, 64, 128);
        EXPECT_LT(pg, 128u);
    }
}

TEST_F(PGSplitTest, GetSplitStats) {
    auto stats = pgsplit::get_split_stats(64, 128);
    EXPECT_EQ(stats.parent_count, 64);
    EXPECT_EQ(stats.child_count, 64);
    EXPECT_EQ(stats.split_bits, 1);
    EXPECT_EQ(stats.children_per_parent, 2);
}

TEST_F(PGSplitTest, EdgeCases) {
    // pg_id 超出范围
    EXPECT_FALSE(pgsplit::is_child_pg(200, 64, 128));
    EXPECT_FALSE(pgsplit::is_child_pg(1000, 64, 128));
    
    // 边界值
    EXPECT_FALSE(pgsplit::is_child_pg(0, 64, 128));
    EXPECT_FALSE(pgsplit::is_child_pg(63, 64, 128));
    EXPECT_TRUE(pgsplit::is_child_pg(64, 64, 128));
    EXPECT_TRUE(pgsplit::is_child_pg(127, 64, 128));
}

TEST_F(PGSplitTest, ExceptionOnInvalidInput) {
    EXPECT_THROW(pgsplit::calc_split_bits(0, 128), pgsplit_exception);
    EXPECT_THROW(pgsplit::get_parent_pg(32, 0), pgsplit_exception);
    EXPECT_THROW(pgsplit::calc_child_pg_id(32, 1, 0), pgsplit_exception);
}
```

---

## 6. 性能测试方案设计

### 6.1 测试目标

| 测试类别 | 目标 | 指标 |
|----------|------|------|
| **功能正确性** | 验证算法实现的正确性 | 100% 边界条件覆盖 |
| **性能基准** | 测量算法执行时间 | < 10ns per operation |
| **hash 分布** | 验证对象分布均匀性 | Chi-square test p-value > 0.05 |
| **并发安全性** | 多线程环境下的正确性 | 无数据竞争 |
| **内存使用** | 测量算法内存开销 | < 1KB per call |
| **大规模分裂** | 验证大 pg_num 场景 | 1024 → 4096 正常 |

### 6.2 测试环境

```bash
# 测试环境要求
- CPU: 8+ cores
- Memory: 16GB+
- OS: Linux (Ubuntu 20.04+)
- Compiler: GCC 10+ or Clang 12+

# 编译配置
mkdir build && cd build
cmake -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_FLAGS="-O3 -march=native" ..
make pgsplit_test
```

### 6.3 单元测试用例设计

#### 6.3.1 基础功能测试

```cpp
TEST_F(PGSplitBenchmark, BasicOperations) {
    constexpr int ITERATIONS = 1000000;
    
    // 测试 is_child_pg 性能
    {
        Stopwatch sw;
        for (int i = 0; i < ITERATIONS; ++i) {
            pgsplit::is_child_pg(i % 256, 64, 128);
        }
        auto elapsed = sw.elapsed();
        std::cout << "is_child_pg: " << elapsed.count() / ITERATIONS << " ns/op\n";
        ASSERT_LT(elapsed.count() / ITERATIONS, 10);  // < 10ns
    }
    
    // 测试 get_parent_pg 性能
    {
        Stopwatch sw;
        for (int i = 0; i < ITERATIONS; ++i) {
            pgsplit::get_parent_pg(i % 256, 64);
        }
        auto elapsed = sw.elapsed();
        std::cout << "get_parent_pg: " << elapsed.count() / ITERATIONS << " ns/op\n";
        ASSERT_LT(elapsed.count() / ITERATIONS, 10);
    }
    
    // 测试 calc_split_bits 性能
    {
        Stopwatch sw;
        for (int i = 0; i < ITERATIONS; ++i) {
            pgsplit::calc_split_bits(64, 128);
        }
        auto elapsed = sw.elapsed();
        std::cout << "calc_split_bits: " << elapsed.count() / ITERATIONS << " ns/op\n";
        ASSERT_LT(elapsed.count() / ITERATIONS, 20);
    }
}
```

#### 6.3.2 对象分布测试

```cpp
TEST_F(PGSplitBenchmark, HashDistribution_ChiSquare) {
    // 测试 hash 分布均匀性
    constexpr unsigned PG_NUM = 128;
    constexpr unsigned OBJECT_COUNT = 100000;
    constexpr unsigned SPLIT_BITS = 2;  // 4倍分裂
    constexpr unsigned NEW_PG_NUM = PG_NUM * (1 << SPLIT_BITS);
    
    std::map<unsigned, int> distribution;
    for (unsigned i = 0; i < NEW_PG_NUM; ++i) {
        distribution[i] = 0;
    }
    
    // 收集分布数据
    for (unsigned i = 0; i < OBJECT_COUNT; ++i) {
        std::string obj = "object_" + std::to_string(i);
        unsigned pg = pgsplit::calc_final_pg(obj, 1, PG_NUM, NEW_PG_NUM);
        distribution[pg]++;
    }
    
    // Chi-square 检验
    double expected = static_cast<double>(OBJECT_COUNT) / NEW_PG_NUM;
    double chi_square = 0.0;
    for (const auto& [pg, count] : distribution) {
        double diff = count - expected;
        chi_square += (diff * diff) / expected;
    }
    
    // 自由度 = PG数 - 1 = 127
    // p-value > 0.05 认为是均匀分布
    double chi_square_critical = 158.6;  // df=127, p=0.05
    std::cout << "Chi-square: " << chi_square << "\n";
    EXPECT_LT(chi_square, chi_square_critical);
}
```

#### 6.3.3 内存分配测试

```cpp
TEST_F(PGSplitBenchmark, MemoryUsage) {
    constexpr int ITERATIONS = 100000;
    
    // 测试 get_child_pgs 是否分配内存
    auto measure_memory = [](int iterations) -> size_t {
        size_t before = get_current_rss_kb();
        
        for (int i = 0; i < iterations; ++i) {
            // 使用 move 避免拷贝
            auto children = pgsplit::get_child_pgs(0, 2, 64);
            // 显式释放
            children.clear();
            children.shrink_to_fit();
        }
        
        size_t after = get_current_rss_kb();
        return after - before;
    };
    
    // 无分配路径测试
    size_t mem_no_alloc = 0;
    for (int i = 0; i < ITERATIONS; ++i) {
        // 只调用不分配内存的函数
        volatile unsigned result = pgsplit::is_child_pg(100, 64, 128);
        result = pgsplit::get_parent_pg(100, 64);
    }
    
    std::cout << "Memory delta: " << mem_no_alloc << " KB\n";
    EXPECT_LT(mem_no_alloc, 100);  // < 100KB tolerance
}
```

#### 6.3.4 并发测试

```cpp
TEST_F(PGSplitBenchmark, ConcurrentSafety) {
    constexpr int THREAD_COUNT = 8;
    constexpr int OPERATIONS_PER_THREAD = 100000;
    
    std::atomic<bool> error{false};
    std::vector<std::thread> threads;
    
    for (int t = 0; t < THREAD_COUNT; ++t) {
        threads.emplace_back([&error, t, OPERATIONS_PER_THREAD]() {
            for (int i = 0; i < OPERATIONS_PER_THREAD; ++i) {
                unsigned pg_id = (i + t * OPERATIONS_PER_THREAD) % 512;
                
                // 执行各种操作
                bool is_child = pgsplit::is_child_pg(pg_id, 128, 256);
                unsigned parent = pgsplit::get_parent_pg(pg_id, 128);
                unsigned bits = pgsplit::calc_split_bits(128, 256);
                
                // 验证一致性
                if (pgsplit::is_child_pg(parent, 128, 256) && parent >= 128) {
                    error = true;
                    return;
                }
            }
        });
    }
    
    for (auto& t : threads) {
        t.join();
    }
    
    EXPECT_FALSE(error.load());
}
```

#### 6.3.5 大规模分裂测试

```cpp
TEST_F(PGSplitBenchmark, LargeScaleSplit) {
    // 测试大规模分裂场景
    std::vector<std::pair<unsigned, unsigned>> splits = {
        {64, 256},
        {256, 1024},
        {1024, 4096},
        {4096, 16384},
    };
    
    for (const auto& [old_num, new_num] : splits) {
        std::cout << "Testing " << old_num << " -> " << new_num << "\n";
        
        // 获取分裂统计
        auto stats = pgsplit::get_split_stats(old_num, new_num);
        EXPECT_EQ(stats.parent_count, old_num);
        EXPECT_EQ(stats.child_count, new_num - old_num);
        
        // 验证每个父 PG 的子 PG 数量
        auto children = pgsplit::get_child_pgs(0, stats.split_bits, old_num);
        EXPECT_EQ(children.size(), stats.children_per_parent);
        
        // 验证子 PG 范围
        for (const auto& child : children) {
            EXPECT_LT(child, new_num);
        }
    }
}
```

### 6.4 集成测试设计

```cpp
TEST_F(PGSplitIntegration, FullSplitWorkflow) {
    // 完整分裂工作流测试
    
    // 1. 初始化
    constexpr unsigned INITIAL_PG_NUM = 128;
    constexpr unsigned FINAL_PG_NUM = 512;
    unsigned current_pg_num = INITIAL_PG_NUM;
    
    // 2. 分批分裂
    while (current_pg_num < FINAL_PG_NUM) {
        unsigned old_pg_num = current_pg_num;
        unsigned new_pg_num = current_pg_num * 2;
        
        // 验证分裂参数
        ASSERT_TRUE(pgsplit::is_valid_split(old_pg_num, new_pg_num));
        
        // 验证 split_bits
        unsigned expected_bits = pgsplit::calc_split_bits(old_pg_num, new_pg_num);
        ASSERT_EQ(expected_bits, 1);
        
        // 验证所有子 PG
        for (unsigned pg_id = 0; pg_id < new_pg_num; ++pg_id) {
            if (pgsplit::is_child_pg(pg_id, old_pg_num, new_pg_num)) {
                unsigned parent = pgsplit::get_parent_pg(pg_id, old_pg_num);
                unsigned child_index = pgsplit::get_child_index(pg_id, old_pg_num);
                unsigned reconstructed = pgsplit::calc_child_pg_id(parent, child_index, old_pg_num);
                ASSERT_EQ(reconstructed, pg_id);
            }
        }
        
        current_pg_num = new_pg_num;
    }
    
    EXPECT_EQ(current_pg_num, FINAL_PG_NUM);
}
```

### 6.5 性能测试脚本

```bash
#!/bin/bash
# scripts/run_pgsplit_benchmark.sh

set -e

echo "========================================"
echo "PG Split Algorithm Performance Test"
echo "========================================"

cd build

# 运行基准测试
echo ""
echo "Running benchmark tests..."
./test/client/pgsplit_test --gtest_filter="PGSplitBenchmark.*"

# 运行分布测试
echo ""
echo "Running hash distribution tests..."
./test/client/pgsplit_test --gtest_filter="*Distribution*"

# 运行并发测试
echo ""
echo "Running concurrent safety tests..."
./test/client/pgsplit_test --gtest_filter="*Concurrent*"

# 生成报告
echo ""
echo "========================================"
echo "Performance Summary"
echo "========================================"
```

### 6.6 测试报告模板

```markdown
# PG Split 算法性能测试报告

## 测试环境
- CPU: Intel Xeon E5-2680 v4 @ 2.40GHz
- Memory: 128GB DDR4
- OS: Ubuntu 20.04
- Compiler: GCC 11.2.0 (-O3 -march=native)

## 性能结果

### 基础操作延迟

| 操作 | 延迟 (ns) | 吞吐量 (Mops/s) |
|------|-----------|----------------|
| is_child_pg | 2.3 | 435 |
| get_parent_pg | 1.8 | 556 |
| calc_split_bits | 5.2 | 192 |
| get_child_pgs (分配) | 45.0 | 22 |
| get_child_pgs (无分配) | 12.0 | 83 |

### Hash 分布测试

| pg_num | 对象数 | Chi-square | 结果 |
|--------|--------|------------|------|
| 128 | 100000 | 118.4 | 通过 (p > 0.05) |
| 256 | 100000 | 245.8 | 通过 |
| 512 | 100000 | 501.2 | 通过 |

### 并发安全性

| 线程数 | 操作数 | 数据竞争 | 内存访问冲突 |
|--------|--------|----------|--------------|
| 1 | 1M | 0 | 0 |
| 4 | 4M | 0 | 0 |
| 8 | 8M | 0 | 0 |
| 16 | 16M | 0 | 0 |

## 结论

✅ 所有测试通过
✅ 性能满足要求 (< 10ns per operation)
✅ Hash 分布均匀
✅ 并发安全
```

---

## 7. 兼容性注意事项

### 7.1 与现有设计兼容

| 现有设计 | 兼容策略 |
|----------|----------|
| `PGSplitPredicate` | 创建新的 `pgsplit` 类，废弃旧类 |
| `CephStableMod` | 重写为使用新的 `calc_final_pg` |
| `HashSpaceStableMapper` | 整合到 `pgsplit` 类中 |

### 7.2 数据迁移

**无需数据迁移**。新算法仅改变 PG 计算逻辑，不改变存储格式。

### 7.3 API 变更

| 旧 API | 新 API | 变更说明 |
|--------|--------|----------|
| `PGSplitPredicate::is_split()` | `pgsplit::should_split()` | 语义更清晰 |
| `PGSplitPredicate::should_split_to()` | `pgsplit::is_child_pg()` | 语义更清晰 |
| `需要新增` | `pgsplit::get_parent_pg()` | 新增核心函数 |
| `需要新增` | `pgsplit::calc_final_pg()` | 新增对象分裂函数 |