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
#include <string>
#include <vector>
#include <memory>
#include <functional>
#include <unordered_set>

namespace crush {

/**
 * @brief CRUSH层级枚举
 * 
 * 定义CRUSH层级结构中的各个层级，从根节点到OSD设备
 */
enum class Level : int {
    ROOT = 0,    ///< 根节点层
    RACK = 1,    ///< 机架层
    HOST = 2,    ///< 主机层
    OSD = 3      ///< OSD设备层
};

/**
 * @brief CRUSH桶结构
 * 
 * 表示CRUSH层级结构中的一个节点，可以是中间桶或叶节点(OSD)
 */
struct CrushBucket {
    int id;                                    ///< 节点唯一ID，负数为内部桶，非负为OSD
    Level level;                               ///< 节点层级
    std::string name;                          ///< 节点名称
    std::vector<int> items;                    ///< 子节点ID列表
    std::vector<double> weights;               ///< 子节点权重
    double weight_sum;                         ///< 权重总和

    CrushBucket() : id(0), level(Level::ROOT), weight_sum(0.0) {}
    
    CrushBucket(int id, Level level, const std::string& name)
        : id(id), level(level), name(name), weight_sum(0.0) {}

    /**
     * @brief 添加子节点及其权重
     * @param item 子节点ID
     * @param weight 子节点权重
     */
    void add_item(int item, double weight) {
        items.push_back(item);
        weights.push_back(weight);
        weight_sum += weight;
    }

    /**
     * @brief 获取子节点数量
     * @return 子节点数量
     */
    size_t size() const { return items.size(); }

    /**
     * @brief 检查是否为叶节点(OSD)
     * @return 如果是OSD则返回true
     */
    bool is_leaf() const { return id >= 0; }
};

/**
 * @brief CRUSH规则操作类型
 */
enum class RuleOp {
    TAKE,     ///< 从指定bucket开始
    CHOOSE,   ///< 选择指定数量的item
    EMIT      ///< 输出结果
};

/**
 * @brief CRUSH规则步
 */
struct CrushRuleStep {
    RuleOp op;
    int arg1;  // choose的num或take/emit的bucket id
    int arg2;  // choose的类型(firstn/indep)或replica数
};

/**
 * @brief CRUSH规则
 * 
 * 定义数据如何映射到OSD的规则
 */
struct CrushRule {
    Level first_level;      ///< 第一选择层级
    Level last_level;      ///< 最后选择层级
    int replica_count;     ///< 副本数
    std::vector<CrushRuleStep> steps;

    CrushRule() : first_level(Level::ROOT), last_level(Level::OSD), replica_count(3) {}

    explicit CrushRule(int replicas, Level first = Level::ROOT, Level last = Level::OSD)
        : first_level(first), last_level(last), replica_count(replicas) {}

    /**
     * @brief 构建标准的三副本选择规则
     * 
     * 规则为: take(root) -> choose(3, host) -> choose(1, osd) -> emit
     */
    void make_replicated_rule() {
        steps.clear();
        steps.push_back({RuleOp::TAKE, -1, 0});  // take root
        steps.push_back({RuleOp::CHOOSE, replica_count, static_cast<int>(Level::HOST)});
        steps.push_back({RuleOp::CHOOSE, 1, static_cast<int>(Level::OSD)});
        steps.push_back({RuleOp::EMIT, 0, 0});
    }
};

/**
 * @brief CRUSH映射图
 *
 * 包含所有bucket和OSD的信息
 */
struct CrushMap {
    std::vector<CrushBucket> buckets;   ///< 所有bucket，按-ID索引 (id=-2 -> buckets[2])
    std::vector<double> osd_weights;    ///< OSD权重数组，索引为OSD ID
    int root_id;                        ///< 根节点ID

    CrushMap() : root_id(-1), max_bucket_id(0) {}
    int max_bucket_id;  // Track the minimum (most negative) bucket ID

    /**
     * @brief 添加bucket
     * @param bucket 要添加的bucket
     */
    void add_bucket(const CrushBucket& bucket) {
        if (bucket.id >= 0) {
            // OSD，需要确保osd_weights足够大
            if (bucket.id >= static_cast<int>(osd_weights.size())) {
                osd_weights.resize(bucket.id + 1, 0.0);
            }
            if (bucket.size() > 0 && bucket.size() == bucket.weights.size()) {
                osd_weights[bucket.id] = bucket.weight_sum;
            }
        }
        if (bucket.id < 0) {
            // Track the most negative bucket ID to ensure proper allocation
            if (bucket.id < -static_cast<int>(buckets.size()) + 1) {
                // Need to resize to accommodate this bucket
                // +1 because id=-1 should result in index 1 at minimum
                int required_size = -bucket.id + 1;
                if (required_size > static_cast<int>(buckets.size())) {
                    buckets.resize(required_size);
                }
            }
            buckets[-bucket.id] = bucket;
        }
        if (bucket.level == Level::ROOT) {
            root_id = bucket.id;
        }
    }

    /**
     * @brief 获取bucket
     * @param id bucket ID (负数表示内部bucket, -1=root, -2, -3... 为其他层级的bucket)
     * @return bucket指针，如果不存在返回nullptr
     */
    CrushBucket* get_bucket(int id) {
        if (id >= 0) return nullptr;  // OSD不是bucket，是leaf节点
        int idx = -id;
        // buckets数组用-id作为索引存储bucket
        // id=-1 -> idx=1, id=-2 -> idx=2, 以此类推
        // idx=0 是无效的（id=0，即OSD，不是bucket）
        if (idx < 0 || idx >= static_cast<int>(buckets.size())) {
            return nullptr;
        }
        return &buckets[idx];
    }

    /**
     * @brief 获取OSD权重
     * @param osd_id OSD ID
     * @return OSD权重，如果不存在返回0
     */
    double get_osd_weight(int osd_id) const {
        if (osd_id < 0 || osd_id >= static_cast<int>(osd_weights.size())) {
            return 0.0;
        }
        return osd_weights[osd_id];
    }

    /**
     * @brief 设置OSD权重
     * @param osd_id OSD ID
     * @param weight 权重值
     */
    void set_osd_weight(int osd_id, double weight) {
        if (osd_id >= 0) {
            if (osd_id >= static_cast<int>(osd_weights.size())) {
                osd_weights.resize(osd_id + 1, 0.0);
            }
            osd_weights[osd_id] = weight;
        }
    }

    /**
     * @brief 获取根节点
     * @return 根节点指针
     */
    CrushBucket* get_root() {
        return get_bucket(root_id);
    }

    /**
     * @brief 检查OSD是否存在
     * @param osd_id OSD ID
     * @return 如果存在返回true
     */
    bool osd_exists(int osd_id) const {
        return osd_id >= 0 && osd_id < static_cast<int>(osd_weights.size());
    }
};

/**
 * @brief CRUSH算法类
 * 
 * 实现CRUSH算法的核心功能，包括straw2选择算法
 */
class Crush {
public:
    Crush() = default;

    /**
     * @brief 构造CRUSH实例
     * @param map CRUSH映射图
     * @param rule CRUSH规则
     */
    explicit Crush(std::shared_ptr<CrushMap> map, std::shared_ptr<CrushRule> rule);

    ~Crush() = default;

    // 禁用拷贝
    Crush(const Crush&) = delete;
    Crush& operator=(const Crush&) = delete;

    // 允许移动
    Crush(Crush&&) = default;
    Crush& operator=(Crush&&) = default;

    /**
     * @brief CRUSH 64位hash函数
     *
     * 基于Ceph的CRUSH hash实现，使用FNV-1a的变体
     * 计算 hash(x, y, z, w) 组合hash
     *
     * @param v1 第一个输入值 (例如 PG ID)
     * @param v2 第二个输入值 (例如 Bucket ID)
     * @param v3 第三个输入值 (例如 Replica number)
     * @param v4 第四个输入值 (例如 Item ID)
     * @return 64位hash值
     */
    static uint64_t crush_hash(uint64_t v1, uint64_t v2, uint64_t v3, uint64_t v4 = 0);

    /**
     * @brief 从bucket中选择一个item (straw2算法)
     * 
     * @param bucket 要选择的bucket
     * @param pg_id PG ID
     * @param replica 副本索引
     * @param type 类型（用于hash）
     * @param avoid 要避免的OSD集合
     * @return 选择的item ID，如果是-1表示失败
     */
    static int crush_bucket_choose_straw2(
        const CrushBucket& bucket,
        uint64_t pg_id,
        int replica,
        int type,
        const std::unordered_set<int>* avoid = nullptr);

    /**
     * @brief 递归选择OSD
     * 
     * @param bucket 当前bucket
     * @param pg_id PG ID
     * @param replica 副本索引
     * @param avoid 要避免的OSD集合
     * @return 选中的OSD ID
     */
    static int crush_choose_attempt(
        const CrushBucket& bucket,
        uint64_t pg_id,
        int replica,
        const std::unordered_set<int>& avoid);

    /**
     * @brief 获取PG的所有OSD副本
     * 
     * @param pg_id PG ID
     * @param replica_count 副本数
     * @param avoid 要避免的OSD集合
     * @return OSD ID列表
     */
    std::vector<int> crush_get_osds(
        uint64_t pg_id,
        int replica_count,
        const std::unordered_set<int>* avoid = nullptr) const;

    /**
     * @brief 获取特定PG的OSD
     * 
     * @param pg_id PG ID
     * @param avoid 要避免的OSD集合
     * @return OSD ID列表
     */
    std::vector<int> get_osds_for_pg(
        uint64_t pg_id,
        const std::unordered_set<int>* avoid = nullptr) const;

    /**
     * @brief 根据规则获取OSD
     * 
     * @param pg_id PG ID
     * @param avoid 要避免的OSD集合
     * @return OSD ID列表
     */
    std::vector<int> get_osds(
        uint64_t pg_id,
        const std::unordered_set<int>* avoid = nullptr) const;

    /**
     * @brief 设置CRUSH映射
     * @param map CRUSH映射
     */
    void set_map(std::shared_ptr<CrushMap> map) { _crush_map = map; }

    /**
     * @brief 设置CRUSH规则
     * @param rule CRUSH规则
     */
    void set_rule(std::shared_ptr<CrushRule> rule) { _crush_rule = rule; }

    /**
     * @brief 获取CRUSH映射
     * @return CRUSH映射引用
     */
    const CrushMap& get_map() const { return *_crush_map; }

    /**
     * @brief 获取CRUSH规则
     * @return CRUSH规则引用
     */
    const CrushRule& get_rule() const { return *_crush_rule; }

private:
    std::shared_ptr<CrushMap> _crush_map;   ///< CRUSH映射
    std::shared_ptr<CrushRule> _crush_rule; ///< CRUSH规则
};

/**
 * @brief 创建默认的CRUSH测试拓扑
 * 
 * 创建一个包含root、rack、host和OSD的简单测试拓扑
 * 结构如下:
 *   root (id=-1)
 *   ├── rack0 (id=-2)
 *   │   ├── host0 (id=-3)
 *   │   │   ├── osd0 (id=0)
 *   │   │   └── osd1 (id=1)
 *   │   └── host1 (id=-4)
 *   │       ├── osd2 (id=2)
 *   │       └── osd3 (id=3)
 *   └── rack1 (id=-5)
 *       ├── host2 (id=-6)
 *       │   ├── osd4 (id=4)
 *       │   └── osd5 (id=5)
 *       └── host3 (id=-7)
 *           ├── osd6 (id=6)
 *           └── osd7 (id=7)
 * 
 * @return CRUSH映射
 */
std::shared_ptr<CrushMap> create_default_crush_map();

/**
 * @brief 创建CRUSH实例
 * 
 * 使用默认参数创建CRUSH实例
 * 
 * @return CRUSH实例
 */
std::shared_ptr<Crush> create_default_crush();

}  // namespace crush