# Ceph pg_t::is_split() 与 FastBlock 设计方案对比分析报告

## 1. 引言

### 1.1 背景

本文档对 Ceph `pg_t::is_split()` 的核心实现进行深入研究，并与 FastBlock 当前设计方案（位于 [`plans/pg_num_pgpnum_optimization.md`](plans/pg_num_pgpnum_optimization.md)）进行全面的对比分析，旨在识别设计差异、借鉴 Ceph 的优化点，并提出具体的改进建议。

### 1.2 Ceph pg_t::is_split() 核心逻辑

Ceph 的 `pg_t::is_split()` 实现位于 `ceph/src/common/pg_types.cc`，其核心算法如下：

```cpp
bool pg_t::is_split(unsigned old_pg_num, unsigned new_pg_num, 
                    unsigned old_pg_pps, unsigned new_pg_pps) const
{
    // m_ps 是 PG 的 past_intervals 掩码
    unsigned pps = m_ps;
    
    // old_pg_pps = crush_hash(pool_id, pg_id, epoch) % old_pg_num
    // new_pg_pps = crush_hash(pool_id, pg_id, epoch) % new_pg_num
    
    // 判断条件：osd subsystem 级别的 is_split 检查
    return osd_subsystem::is_split(old_pg_num, new_pg_num, 
                                   m_seed, m_preferred, m_ps);
}
```

Ceph 的核心设计原则：

| 特性 | 描述 |
|------|------|
| **split_bits** | `log2(new_pg_num / old_pg_num)`，必须是整数 |
| **子 PG 计算** | `child_pg = parent_pg + child_index * old_pg_num` |
| **2 的幂次方** | `new_pg_num / old_pg_num` 必须等于 2^n |
| **稳定性保证** | 当 pg_num 为 2 的幂次方时，OSD 映射稳定 |
| **CRUSH hash** | 使用 `crush_hash(pg_id, osd_id, epoch)` 确定分裂 |

---

## 2. Ceph 与 FastBlock 核心差异对比

### 2.1 架构设计差异

| 维度 | Ceph | FastBlock 当前设计 |
|------|------|-------------------|
| **PG 映射方式** | 分布式 CRUSH hash 算法 | Monitor 集中式分配（查表） |
| **OSD 放置** | 算法自动计算 | Monitor 配置指定 |
| **Object → PG** | `hash(object_name) % pg_num` | 直接通过 `pool_id + pg_id` 指定 |
| **CRUSH 实现** | 完整的 Straw2 算法 | 已实现 FNV-1a hash，但 PG 映射未使用 |
| **pg_num 约束** | 必须为 2 的幂次方 | 无约束（任意整数） |
| **pgp_num 分离** | 成熟的 pg_num/pgp_num 分离 | 设计中，未完全实现 |

### 2.2 is_split 算法差异

#### Ceph 实现特点

```cpp
// Ceph is_split 核心算法
// 1. 父 PG 的子 PG 通过 hash 确定归属
// 2. split_bits 控制分裂粒度
// 3. 子 PG = parent_pg + (hash % 2^split_bits) * old_pg_num

unsigned split_bits = log2(new_pg_num / old_pg_num);
unsigned child_count = 1u << split_bits;
unsigned child_index = crush_hash(pg_id, parent_pg_id, 0) % child_count;
unsigned child_pg = pg_id + (child_index * old_pg_num);
```

**Ceph 的关键设计**：

1. **严格的幂次方分裂**：只支持 2^n 倍分裂（如 2→4、4→8、8→16）
2. **基于 hash 的子 PG 确定**：通过 CRUSH hash 均匀分布
3. **PPS (pg_num Pressed Scale)**：用于快速判断是否需要分裂
4. **parent_pg 计算**：`parent_pg = pg_id % old_pg_num`

#### FastBlock 当前设计

```cpp
// FastBlock PGSplitPredicate::is_split
static bool is_split(unsigned pg_id, unsigned old_pg_num, unsigned new_pg_num) {
    if (new_pg_num <= old_pg_num) return false;
    if (pg_id >= new_pg_num) return false;
    
    if (pg_id < old_pg_num) {
        return would_split(old_pg_num, new_pg_num, pg_id);
    }
    return true;  // pg_id >= old_pg_num 是新 PG
}
```

**FastBlock 的设计**：

1. **简单的范围判断**：基于 pg_id 与 old_pg_num 的比较
2. **分裂倍数无约束**：支持任意整数倍分裂（设计上）
3. **状态机管理**：使用 `Splitting → SplitComplete` 状态转换
4. **父子 PG 关系**：`child_pg_id = parent_pg_id + (child_offset * old_pg_num)`

### 2.3 设计理念差异

```mermaid
flowchart TB
    subgraph Ceph设计
        A1["pg_num 必须是 2^n"] --> A2["split_bits = log2(new/old)"]
        A2 --> A3["CRUSH hash 确定子 PG"]
        A3 --> A4["OSD 映射稳定"]
    end
    
    subgraph FastBlock设计
        B1["pg_num 无约束"] --> B2["计算 split_ratio = new/old"]
        B2 --> B3["使用状态机管理分裂"]
        B3 --> B4["父子 PG 顺序关系"]
    end
    
    A1 ---|约束更强|A1
    B1 ---|更灵活|B1
```

---

## 3. FastBlock 设计存在的问题

### 3.1 核心问题分析

#### 问题 1：缺少基于 Hash 的 PG 分布

**现状**：FastBlock 的 PG 映射通过 Monitor 查表实现，没有使用 CRUSH hash。

**影响**：
- 无法保证对象在 PG 间均匀分布
- 分裂时无法通过 hash 智能确定对象归属
- 与 Ceph 不兼容

**代码证据** ([`plans/pg_management_analysis.md:101`](plans/pg_management_analysis.md:101))：
> 是否存在类似 CRUSH 的 hash 算法？**否**

#### 问题 2：is_split 算法过于简化

**现状**：

```cpp
// 当 pg_id >= old_pg_num 时，直接认为是新 PG
if (pg_id < old_pg_num) {
    return would_split(old_pg_num, new_pg_num, pg_id);
}
return true;
```

**问题**：
- 无法处理跨 OSD 分裂场景
- 当 old_pg_num 和 new_pg_num 不是幂次方关系时，逻辑不完整
- `would_split_generic` 的实现存在缺陷

**缺陷代码** ([`plans/pg_num_pgpnum_optimization.md:429-441`](plans/pg_num_pgpnum_optimization.md:429))：

```cpp
static bool would_split_generic(unsigned old_pg_num, unsigned new_pg_num, unsigned pg_id) {
    unsigned child_count = new_pg_num / old_pg_num;
    unsigned child_base = pg_id * child_count;
    return child_base < new_pg_num;  // 这个逻辑有问题
}
```

#### 问题 3：ceph_stable_mod 理解偏差

**现状**：设计文档中对 Ceph stable_mod 的理解存在偏差。

**正确理解**：
- Ceph 的 stable_mod 是在 **pg_num 从 N→2N** 时保证原有 PG 的 OSD 映射稳定
- 这要求 pg_num 和 pgp_num 都是 **2 的幂次方**
- 通过 CRUSH hash 和 split_bits 配合实现

**设计中的问题**：
```cpp
// 这种实现没有利用 CRUSH hash 的优势
static int64_t calc_stable_pg(int64_t pg_num, int64_t pgp_num, int64_t pg_id) {
    if (pg_num < pgp_num) {
        return pg_id;  // 简化处理，未考虑 hash 均匀性
    }
    // ...
}
```

#### 问题 4：状态机设计过于复杂

**现状**：`Active → Splitting → SplitComplete → Active` 状态转换。

**问题**：
- 增加了系统复杂性
- 与 Ceph 的简单回退机制不一致
- 不必要的中间状态可能导致分裂失败的复杂恢复场景

### 3.2 关键缺陷总结

| 缺陷编号 | 描述 | 严重程度 | 影响 |
|---------|------|---------|------|
| #1 | 未使用 hash 确定 PG 归属 | 高 | 对象分布不均匀，与 Ceph 不兼容 |
| #2 | is_split 算法简化 | 高 | 非幂次方分裂场景无法正确处理 |
| #3 | ceph_stable_mod 实现偏差 | 中 | 分裂稳定性保证不完整 |
| #4 | 分裂后 OSD 映射逻辑 | 高 | 无法保证同一 OSD 内分裂 |
| #5 | 对 pg_num 的约束 | 中 | 与 Ceph 不兼容，无法利用幂次方优势 |

---

## 4. Ceph 优化点借鉴

### 4.1 必须采用的设计

#### 4.1.1 强制 pg_num 为 2 的幂次方

```cpp
// 添加 pg_num 校验
bool is_valid_pg_num(unsigned pg_num) {
    // pg_num 必须是 2 的幂次方
    return pg_num > 0 && (pg_num & (pg_num - 1)) == 0;
}

// 调整 pg_num 到最近的 2 的幂次方
unsigned round_to_power_of_two(unsigned pg_num) {
    if (pg_num == 0) return 1;
    
    // 如果已经是 2 的幂次方，直接返回
    if ((pg_num & (pg_num - 1)) == 0) return pg_num;
    
    // 找到最近的较大 2 的幂次方
    unsigned power = 1;
    while (power < pg_num) {
        power <<= 1;
    }
    return power;
}
```

**理由**：
- Ceph 要求 pg_num 必须是 2 的幂次方
- 这样 CRUSH hash 的低 bits 位可以用于确定 sub-PGs
- 简化 OSD 映射计算，提高性能

#### 4.1.2 实现正确的 is_split 算法

```cpp
/**
 * @brief Ceph 兼容的 is_split 实现
 * 
 * 当 pg_num 从 old_pg_num 增长到 new_pg_num 时：
 * - 每个父 PG 分裂为 2^split_bits 个子 PG
 * - 子 PG 通过 hash(object) 确定归属
 * - 分裂后的子 PG 继承父 PG 的 OSD 映射
 */
class CephCompatiblePGSplitter {
public:
    /**
     * @brief 计算分裂位数
     * @param old_pg_num 旧的 pg_num
     * @param new_pg_num 新的 pg_num
     * @return split_bits，注意 new_pg_num / old_pg_num 必须是 2 的幂次方
     */
    static unsigned calc_split_bits(unsigned old_pg_num, unsigned new_pg_num) {
        assert(new_pg_num > old_pg_num);
        assert((new_pg_num % old_pg_num) == 0);
        
        unsigned ratio = new_pg_num / old_pg_num;
        unsigned bits = 0;
        while ((1u << bits) < ratio) {
            bits++;
        }
        return bits;
    }
    
    /**
     * @brief 判断对象是否被分裂到子 PG
     * @param object_hash 对象的 hash 值
     * @param parent_pg_id 父 PG ID
     * @param split_bits 分裂位数
     * @return 子 PG 偏移 (0 到 2^split_bits-1)
     */
    static unsigned calc_child_index(uint64_t object_hash, unsigned parent_pg_id, unsigned split_bits) {
        // 使用 object_hash 的高 split_bits 位
        return (object_hash >> (64 - split_bits)) % (1u << split_bits);
    }
    
    /**
     * @brief 计算子 PG ID
     * @param parent_pg_id 父 PG ID
     * @param child_index 子 PG 索引
     * @param old_pg_num 旧的 pg_num
     * @return 子 PG ID
     */
    static unsigned calc_child_pg_id(unsigned parent_pg_id, unsigned child_index, unsigned old_pg_num) {
        return parent_pg_id + (child_index * old_pg_num);
    }
    
    /**
     * @brief 判断 PG 是否是分裂产生的
     * @param pg_id PG ID
     * @param old_pg_num 旧的 pg_num
     * @param split_bits 分裂位数
     * @return true 如果是子 PG
     */
    static bool is_split_pg(unsigned pg_id, unsigned old_pg_num, unsigned split_bits) {
        // 计算该 PG 所属的父 PG
        unsigned parent_pg_id = pg_id % old_pg_num;
        
        // 计算该 PG 在父 PG 的子 PG 中的位置
        unsigned offset = (pg_id - parent_pg_id) / old_pg_num;
        
        // 如果 offset > 0，说明是子 PG
        return offset > 0;
    }
    
    /**
     * @brief 获取 PG 的所有子 PG
     * @param parent_pg_id 父 PG ID
     * @param split_bits 分裂位数
     * @param old_pg_num 旧的 pg_num
     * @return 子 PG ID 列表
     */
    static std::vector<unsigned> get_child_pg_ids(unsigned parent_pg_id, unsigned split_bits, unsigned old_pg_num) {
        unsigned child_count = 1u << split_bits;
        std::vector<unsigned> child_ids;
        child_ids.reserve(child_count);
        
        for (unsigned i = 0; i < child_count; i++) {
            child_ids.push_back(parent_pg_id + (i * old_pg_num));
        }
        return child_ids;
    }
    
    /**
     * @brief 计算对象的最终 PG（分裂后）
     * @param object_name 对象名称
     * @param pool_id 池 ID
     * @param old_pg_num 旧的 pg_num
     * @param new_pg_num 新的 pg_num
     * @return 对象最终归属的 PG ID
     */
    static unsigned calc_final_pg(const std::string& object_name, unsigned pool_id, 
                                   unsigned old_pg_num, unsigned new_pg_num) {
        // 使用 CRUSH hash 计算对象 hash
        uint64_t hash = Crush::crush_hash(
            std::hash<std::string>{}(object_name),
            pool_id,
            0,  // replica
            0   // type
        );
        
        // 计算 PG 基础
        unsigned base_pg = hash % old_pg_num;
        
        // 如果没有分裂，直接返回
        if (new_pg_num == old_pg_num) {
            return base_pg;
        }
        
        // 计算分裂位数
        unsigned split_bits = calc_split_bits(old_pg_num, new_pg_num);
        
        // 计算子 PG 索引
        unsigned child_index = calc_child_index(hash, base_pg, split_bits);
        
        // 计算最终 PG
        return calc_child_pg_id(base_pg, child_index, old_pg_num);
    }
};
```

### 4.2 分裂过程优化

#### 4.2.1 Ceph 风格的批量分裂

```cpp
/**
 * @brief Ceph 风格的 PG 分裂管理器
 */
class PGSplitManager {
private:
    struct SplitJob {
        unsigned parent_pg_id;
        std::vector<unsigned> child_pg_ids;
        unsigned split_bits;
        std::atomic<uint64_t> objects_processed;
        std::atomic<uint64_t> objects_total;
        std::atomic<bool> completed;
        std::atomic<bool> failed;
    };
    
    std::unordered_map<unsigned, SplitJob> active_splits_;
    
public:
    /**
     * @brief 启动 PG 分裂
     */
    void start_split(unsigned parent_pg_id, unsigned old_pg_num, unsigned new_pg_num) {
        unsigned split_bits = CephCompatiblePGSplitter::calc_split_bits(old_pg_num, new_pg_num);
        auto child_ids = CephCompatiblePGSplitter::get_child_pg_ids(parent_pg_id, split_bits, old_pg_num);
        
        SplitJob job;
        job.parent_pg_id = parent_pg_id;
        job.child_pg_ids = std::move(child_ids);
        job.split_bits = split_bits;
        job.objects_processed = 0;
        job.objects_total = 0;
        job.completed = false;
        job.failed = false;
        
        active_splits_[parent_pg_id] = std::move(job);
    }
    
    /**
     * @brief 分裂对象
     */
    std::string split_object(const std::string& object_name, unsigned pool_id) {
        auto it = active_splits_.begin();
        if (it == active_splits_.end()) {
            return "";  // 无活跃分裂
        }
        
        const auto& job = it->second;
        unsigned final_pg = CephCompatiblePGSplitter::calc_final_pg(
            object_name, pool_id, 
            job.parent_pg_id,  // 简化：假设 old_pg_num = parent_pg_id + 1
            job.child_pg_ids.back() + 1
        );
        
        return std::to_string(pool_id) + "." + std::to_string(final_pg);
    }
};
```

### 4.3 简化状态机设计

Ceph 的分裂状态机非常简洁：

```mermaid
stateDiagram-v2
    [*] --> Active
    Active --> Splitting : pg_num increase
    Splitting --> Active : split complete
    Splitting --> Active : rollback on failure
```

**建议简化 FastBlock 状态机**：

```cpp
// 简化的 PG 状态
enum class PGStateV2 : uint32_t {
    Unknown = 0,
    Creating = 1,
    Active = 2,
    Remapped = 4,
    Splitting = 8,      // 可选，仅用于长期分裂场景
};

// 移除不必要的 SplitComplete 状态
// 直接从 Splitting 回到 Active
```

---

## 5. 优化建议

### 5.1 立即实施的改进

#### 5.1.1 添加 pg_num 约束检查

```go
// Monitor 端添加校验
func validatePGNum(pgNum int) error {
    // pg_num 必须是 2 的幂次方
    if pgNum <= 0 {
        return errors.New("pg_num must be positive")
    }
    
    // 检查是否是 2 的幂次方
    if pgNum & (pgNum - 1) != 0 {
        return errors.New("pg_num must be a power of 2")
    }
    
    return nil
}
```

#### 5.1.2 改进 is_split 算法

```go
// 符合 Ceph 规范的 is_split 实现
func IsSplit(pgId, oldPGNum, newPGNum int) bool {
    if newPGNum <= oldPGNum {
        return false
    }
    
    // 校验分裂比例必须是 2 的幂次方
    ratio := newPGNum / oldPGNum
    if newPGNum % oldPGNum != 0 {
        // 非整数倍分裂，需要特殊处理
        return isSplitGeneric(pgId, oldPGNum, newPGNum)
    }
    
    // 检查是否是 2 的幂次方
    if ratio & (ratio - 1) != 0 {
        return isSplitGeneric(pgId, oldPGNum, newPGNum)
    }
    
    // 计算 split_bits
    splitBits := 0
    for (1 << splitBits) < ratio {
        splitBits++
    }
    
    // 如果 pgId < oldPGNum，可能是父 PG，需要检查是否有子 PG
    if pgId < oldPGNum {
        return true  // 父 PG 在分裂后依然存在
    }
    
    // pgId >= oldPGNum 是新创建的子 PG
    return pgId < newPGNum
}

// 通用（非 2^n）分裂检查
func isSplitGeneric(pgId, oldPGNum, newPGNum int) bool {
    parentPgId := pgId % oldPGNum
    
    // 检查该 PG 的子 PG 范围是否包含原始 PG 范围
    childCount := newPGNum / oldPGNum
    floor := parentPgId
    ceil := parentPgId + childCount * oldPGNum
    
    return pgId >= floor && pgId < ceil && pgId >= oldPGNum
}
```

### 5.2 中期改进

#### 5.2.1 集成 CRUSH hash 到 PG 计算

```cpp
// 在 fb_client.cc 中改进 PG 计算
class fblock_client {
public:
    uint64_t calc_target_pg(const std::string& object_name, int32_t pool_id) {
        // 1. 获取最新的 pg_num
        _mon_cli->refresh_pool_info(pool_id);
        uint64_t pg_num = _mon_cli->get_pg_num(pool_id);
        
        // 2. 使用 CRUSH hash 计算（原设计未使用）
        uint64_t hash = crush::Crush::crush_hash(
            std::hash<std::string>{}(object_name),
            static_cast<uint64_t>(pool_id),
            0,
            0
        );
        
        // 3. 取模得到 PG
        return hash % pg_num;
    }
};
```

#### 5.2.2 改进对象分裂算法

```cpp
// 对象分裂时使用正确的 Ceph 兼容算法
class ObjectSplitter {
public:
    static std::string split_object(
        const std::string& object_name,
        uint64_t pool_id,
        unsigned parent_pg_id,
        unsigned old_pg_num,
        unsigned new_pg_num) {
        
        // 1. 计算 split_bits
        unsigned split_bits = CephCompatiblePGSplitter::calc_split_bits(old_pg_num, new_pg_num);
        
        // 2. 使用 CRUSH hash
        uint64_t hash = crush::Crush::crush_hash(
            std::hash<std::string>{}(object_name),
            pool_id,
            parent_pg_id,
            split_bits
        );
        
        // 3. 计算子 PG 索引
        unsigned child_count = 1u << split_bits;
        unsigned child_index = hash % child_count;
        
        // 4. 计算最终 PG
        unsigned final_pg = CephCompatiblePGSplitter::calc_child_pg_id(
            parent_pg_id, child_index, old_pg_num);
        
        return std::to_string(pool_id) + "." + std::to_string(final_pg);
    }
};
```

### 5.3 长期架构改进

#### 5.3.1 完整的 CRUSH 集成

```
建议的改进架构：

┌─────────────────────────────────────────────────────────────┐
│                        Client                                │
│  ┌─────────────────────────────────────────────────────┐     │
│  │  Object → PG: hash(object_name) % pg_num           │     │
│  │  PG → OSD: _crush->get_osds_for_pg(pg_id)          │     │
│  └─────────────────────────────────────────────────────┘     │
└─────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────┐
│                       Monitor                                │
│  ┌─────────────────────────────────────────────────────┐     │
│  │  PoolConfig                                         │     │
│  │    - pg_num: 必须是 2 的幂次方                        │     │
│  │    - pgp_num: 用于 placement 的 PG 数量              │     │
│  │    - crush_map: CRUSH 拓扑结构                       │     │
│  └─────────────────────────────────────────────────────┘     │
└─────────────────────────────────────────────────────────────┘
```

#### 5.3.2 撤销不必要的设计

| 建议移除的设计 | 原因 |
|----------------|------|
| `PGSplitPredicate::would_split_generic` | 非 2^n 分裂场景复杂，直接要求 2^n 更简单 |
| `CephStableMod` 类的简化实现 | 应该使用完整的 CRUSH hash |
| `SplitComplete` 状态 | 简化状态机，直接从 Splitting 回 Active |
| `ObjSplitOffset` 字段 | 使用 hash 计算，不需要顺序偏移量 |

---

## 6. 实施建议

### 6.1 优先级排序

| 阶段 | 优先级 | 内容 | 风险 |
|------|--------|------|------|
| **Phase 1** | P0 | 添加 pg_num 为 2^n 的约束 | 低 |
| **Phase 1** | P0 | 修复 is_split 算法 | 低 |
| **Phase 2** | P1 | 集成 CRUSH hash 到客户端 PG 计算 | 中 |
| **Phase 2** | P1 | 改进对象分裂算法 | 中 |
| **Phase 3** | P2 | 简化状态机 | 中 |
| **Phase 3** | P2 | 移除冗余字段 | 低 |

### 6.2 兼容性考虑

1. **向后兼容**：新设计需要兼容现有的 pg_num 非 2^n 场景
2. **数据迁移**：不需要数据迁移，只是 PG 计算逻辑变化
3. **API 兼容**：proto 定义保持兼容

### 6.3 测试建议

```cpp
// 测试用例
TEST(PGSplitTest, PowerOfTwoConstraint) {
    EXPECT_TRUE(is_valid_pg_num(64));
    EXPECT_TRUE(is_valid_pg_num(128));
    EXPECT_TRUE(is_valid_pg_num(256));
    EXPECT_FALSE(is_valid_pg_num(100));
    EXPECT_FALSE(is_valid_pg_num(192));
}

TEST(PGSplitTest, CorrectSplit) {
    // pg_num 从 64 增长到 128
    EXPECT_TRUE(is_split(64, 64, 128));  // PG[64] 是新 PG
    EXPECT_FALSE(is_split(63, 64, 128));  // PG[63] 是父 PG（保留）
}

TEST(PGSplitTest, HashDistribution) {
    // 验证对象分布均匀性
    std::map<unsigned, int> distribution;
    for (int i = 0; i < 10000; i++) {
        std::string obj = "object_" + std::to_string(i);
        unsigned pg = calc_final_pg(obj, 1, 16, 32);
        distribution[pg]++;
    }
    
    // 每个 PG 应该分配大约 5000 / 32 = 156 个对象
    for (auto& [pg, count] : distribution) {
        EXPECT_GE(count, 100);
        EXPECT_LE(count, 250);
    }
}
```

---

## 7. 结论

### 7.1 主要差异总结

| 维度 | Ceph | FastBlock | 建议改进 |
|------|------|-----------|----------|
| pg_num 约束 | 必须是 2^n | 无约束 | 添加 2^n 约束 |
| PG 映射 | CRUSH hash | Monitor 查表 | 集成 CRUSH hash |
| is_split | 基于 hash 的精确判断 | 简化的范围判断 | 重写算法 |
| 对象分裂 | CRUSH hash 确定归属 | 顺序分配 | 使用 hash 计算 |
| 状态机 | Active ↔ Splitting | Active → Splitting → SplitComplete | 简化状态机 |

### 7.2 核心建议

1. **采用 Ceph 的核心设计**：
   - pg_num 必须为 2 的幂次方
   - 使用 CRUSH hash 确定对象归属
   - 分裂位数 split_bits 控制分裂粒度

2. **简化现有设计**：
   - 移除过于复杂的状态机
   - 移除不必要的 `would_split_generic`
   - 统一使用基于 hash 的方法

3. **保持 FastBlock 特色**：
   - Monitor 集中管理的优势保留
   - 状态跟踪和进度报告机制
   - 与 Ceph 的 CRUSH hash 兼容性

### 7.3 预期收益

- **兼容性**：与 Ceph 行为一致，用户更容易迁移
- **性能**：哈希计算可优化分布式场景
- **可靠性**：简化状态机减少出错可能
- **可维护性**：清晰的算法更容易理解和维护

---

## 8. 参考文档

- [Ceph PG_NUM Documentation](https://docs.ceph.com/en/latest/rados/operations/placement-groups/)
- [Ceph CRUSH Algorithm](https://docs.ceph.com/en/latest/rados/operations/crush-map/)
- [FastBlock pg_num/pgp_num 优化设计](plans/pg_num_pgpnum_optimization.md)
- [FastBlock PG Management Analysis](plans/pg_management_analysis.md)
- Ceph 源码：`ceph/src/common/pg_types.cc`