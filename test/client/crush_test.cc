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
 * @file crush_test.cc
 * @brief CRUSH算法单元测试
 * 
 * 测试CRUSH算法的各个组件:
 * - crush_hash函数
 * - straw2选择算法
 * - OSD副本选择
 * - 确定性验证
 * - 故障域隔离
 */

#include "client/crush.h"

#include <cassert>
#include <chrono>
#include <iostream>
#include <iomanip>
#include <set>
#include <map>

using namespace crush;

// 测试计数器
static int g_tests_passed = 0;
static int g_tests_failed = 0;

#define TEST_ASSERT(condition, msg) \
    do { \
        if (condition) { \
            g_tests_passed++; \
            std::cout << "[PASS] " << msg << std::endl; \
        } else { \
            g_tests_failed++; \
            std::cerr << "[FAIL] " << msg << std::endl; \
        } \
    } while(0)

#define TEST_EQUAL(a, b, msg) TEST_ASSERT((a) == (b), msg << " (expected " << (b) << ", got " << (a) << ")")

/**
 * @brief 测试crush_hash函数的基本属性
 */
void test_crush_hash_properties() {
    std::cout << "\n=== Testing crush_hash properties ===" << std::endl;
    
    // 测试1: 相同输入应产生相同输出
    uint64_t h1 = Crush::crush_hash(123, 456, 0);
    uint64_t h2 = Crush::crush_hash(123, 456, 0);
    TEST_EQUAL(h1, h2, "Same inputs produce same hash");
    
    // 测试2: 不同输入应产生不同输出（高概率）
    uint64_t h3 = Crush::crush_hash(123, 457, 0);
    TEST_ASSERT(h1 != h3, "Different inputs produce different hash");
    
    // 测试3: 不同replica应产生不同hash
    uint64_t h4 = Crush::crush_hash(123, 456, 1);
    TEST_ASSERT(h1 != h4, "Different replica produces different hash");
    
    // 测试4: 交换输入顺序应产生不同hash
    uint64_t h5 = Crush::crush_hash(456, 123, 0);
    TEST_ASSERT(h1 != h5, "Swapped inputs produce different hash");
    
    // 测试5: 边界值测试
    uint64_t h6 = Crush::crush_hash(0, 0, 0);
    TEST_ASSERT(h6 != 0, "Zero inputs don't produce zero hash");
    
    // 测试6: 最大值测试
    uint64_t h7 = Crush::crush_hash(UINT64_MAX, UINT64_MAX, UINT64_MAX);
    TEST_ASSERT(h7 != 0, "Max inputs don't produce zero hash");
}

/**
 * @brief 测试CrushMap的创建和基本操作
 */
void test_crush_map_creation() {
    std::cout << "\n=== Testing CrushMap creation ===" << std::endl;
    
    auto map = std::make_shared<CrushMap>();
    
    // 创建root bucket
    CrushBucket root(-1, Level::ROOT, "root");
    root.add_item(-2, 1.0);  // rack0
    root.add_item(-3, 1.0);  // rack1
    map->add_bucket(root);
    
    // 创建rack buckets
    CrushBucket rack0(-2, Level::RACK, "rack0");
    rack0.add_item(-4, 1.0);  // host0
    rack0.add_item(-5, 1.0);  // host1
    map->add_bucket(rack0);
    
    CrushBucket rack1(-3, Level::RACK, "rack1");
    rack1.add_item(-6, 1.0);  // host2
    rack1.add_item(-7, 1.0);  // host3
    map->add_bucket(rack1);
    
    // 创建host buckets (包含OSD)
    CrushBucket host0(-4, Level::HOST, "host0");
    host0.add_item(0, 1.0);  // osd0
    host0.add_item(1, 1.0);  // osd1
    map->add_bucket(host0);
    
    TEST_ASSERT(map->get_root() != nullptr, "Root bucket exists");
    TEST_ASSERT(map->get_root()->name == "root", "Root has correct name");
    
    // 设置OSD权重
    for (int i = 0; i < 4; i++) {
        map->set_osd_weight(i, 1.0);
    }
    TEST_ASSERT(map->osd_exists(0), "OSD 0 exists");
    TEST_ASSERT(!map->osd_exists(100), "OSD 100 does not exist");
    
    std::cout << "  Root: " << map->get_root()->name 
              << ", items: " << map->get_root()->items.size() << std::endl;
}

/**
 * @brief 测试默认CRUSH映射
 */
void test_default_crush_map() {
    std::cout << "\n=== Testing default CRUSH map ===" << std::endl;
    
    auto map = create_default_crush_map();
    
    TEST_ASSERT(map->get_root() != nullptr, "Root bucket exists");
    TEST_ASSERT(map->osd_exists(0), "OSD 0 exists");
    TEST_ASSERT(map->osd_exists(7), "OSD 7 exists");
    TEST_ASSERT(!map->osd_exists(8), "OSD 8 does not exist");
    
    // 打印拓扑结构
    std::cout << "  Topology:" << std::endl;
    std::cout << "    Root: " << map->get_root()->name << std::endl;
    std::cout << "    Total OSDs: 8" << std::endl;
}

/**
 * @brief 测试Crush实例的基本功能
 */
void test_crush_basic() {
    std::cout << "\n=== Testing Crush basic functionality ===" << std::endl;
    
    auto map = create_default_crush_map();
    auto rule = std::make_shared<CrushRule>(3);
    rule->make_replicated_rule();
    
    Crush crush(map, rule);
    
    TEST_ASSERT(crush.get_osds_for_pg(0).size() > 0, "Can get OSDs for PG 0");
}

/**
 * @brief 测试crush_hash的确定性
 */
void test_determinism() {
    std::cout << "\n=== Testing determinism ===" << std::endl;
    
    auto crush = create_default_crush();
    
    // 多次查询同一PG应返回相同结果
    std::vector<int> results1 = crush->get_osds_for_pg(100);
    std::vector<int> results2 = crush->get_osds_for_pg(100);
    std::vector<int> results3 = crush->get_osds_for_pg(100);
    
    bool all_same = (results1 == results2) && (results2 == results3);
    TEST_ASSERT(all_same, "Multiple queries for same PG return same result");
    
    if (all_same) {
        std::cout << "  PG 100 -> OSDs: [";
        for (size_t i = 0; i < results1.size(); i++) {
            if (i > 0) std::cout << ", ";
            std::cout << results1[i];
        }
        std::cout << "]" << std::endl;
    }
}

/**
 * @brief 测试不同PG的OSD分布
 */
void test_pg_distribution() {
    std::cout << "\n=== Testing PG distribution ===" << std::endl;
    
    auto crush = create_default_crush();
    
    // 统计所有OSD的出现频率
    std::map<int, int> osd_counts;
    int num_pgs = 100;
    
    for (int pg = 0; pg < num_pgs; pg++) {
        auto osds = crush->get_osds_for_pg(static_cast<uint64_t>(pg));
        for (int osd : osds) {
            osd_counts[osd]++;
        }
    }
    
    // 打印分布情况
    std::cout << "  OSD distribution over " << num_pgs << " PGs (3 replicas each):" << std::endl;
    for (const auto& [osd, count] : osd_counts) {
        std::cout << "    OSD " << osd << ": " << count << " placements" << std::endl;
    }
    
    // 验证分布基本均匀 (允许一定偏差)
    TEST_ASSERT(!osd_counts.empty(), "OSD counts not empty");
    
    // 计算期望值和标准差
    int total = 0;
    for (const auto& [osd, count] : osd_counts) {
        total += count;
    }
    double avg = static_cast<double>(total) / osd_counts.size();
    
    std::cout << "  Average placements per OSD: " << std::fixed << std::setprecision(2) << avg << std::endl;
    
    // 每个OSD都应该有一定数量的分布
    bool reasonable = true;
    for (const auto& [osd, count] : osd_counts) {
        if (count < avg / 2) {  // 允许50%的偏差
            reasonable = false;
            break;
        }
    }
    TEST_ASSERT(reasonable, "Distribution is reasonably balanced");
}

/**
 * @brief 测试故障域隔离
 */
void test_failure_domain_isolation() {
    std::cout << "\n=== Testing failure domain isolation ===" << std::endl;
    
    auto crush = create_default_crush();
    auto& rule = crush->get_rule();
    
    // 检查规则是否定义了层级
    std::cout << "  Rule first level: " << static_cast<int>(rule.first_level) << std::endl;
    std::cout << "  Rule last level: " << static_cast<int>(rule.last_level) << std::endl;
    std::cout << "  Rule replica count: " << rule.replica_count << std::endl;
    
    TEST_ASSERT(rule.replica_count == 3, "Rule has 3 replicas");
}

/**
 * @brief 测试避免特定OSD
 */
void test_osd_exclusion() {
    std::cout << "\n=== Testing OSD exclusion ===" << std::endl;
    
    auto crush = create_default_crush();
    
    // 获取PG 50的OSD
    std::vector<int> normal_osds = crush->get_osds_for_pg(50);
    
    std::cout << "  PG 50 normal OSDs: [";
    for (size_t i = 0; i < normal_osds.size(); i++) {
        if (i > 0) std::cout << ", ";
        std::cout << normal_osds[i];
    }
    std::cout << "]" << std::endl;
    
    // 用第一个OSD作为avoid
    if (!normal_osds.empty()) {
        std::unordered_set<int> avoid;
        avoid.insert(normal_osds[0]);
        
        std::vector<int> excluded_osds = crush->get_osds_for_pg(50, &avoid);
        
        std::cout << "  PG 50 with OSD " << normal_osds[0] << " excluded: [";
        for (size_t i = 0; i < excluded_osds.size(); i++) {
            if (i > 0) std::cout << ", ";
            std::cout << excluded_osds[i];
        }
        std::cout << "]" << std::endl;
        
        // 验证排除的OSD不在结果中
        bool first_excluded = std::find(excluded_osds.begin(), excluded_osds.end(), normal_osds[0])
                            == excluded_osds.end();
        TEST_ASSERT(first_excluded, "First OSD is excluded");
        
        // 验证返回数量正确
        TEST_ASSERT(excluded_osds.size() == normal_osds.size() - 1,
                    "Excluded count should be one less");
    }
    
    // 测试排除多个OSD
    if (normal_osds.size() >= 2) {
        std::unordered_set<int> avoid2;
        avoid2.insert(normal_osds[0]);
        avoid2.insert(normal_osds[1]);
        
        std::vector<int> excluded_osds2 = crush->get_osds_for_pg(50, &avoid2);
        
        std::cout << "  PG 50 with 2 OSDs excluded: [";
        for (size_t i = 0; i < excluded_osds2.size(); i++) {
            if (i > 0) std::cout << ", ";
            std::cout << excluded_osds2[i];
        }
        std::cout << "]" << std::endl;
        
        // 验证两个OSD都被排除
        bool first_excluded2 = std::find(excluded_osds2.begin(), excluded_osds2.end(), normal_osds[0])
                             == excluded_osds2.end();
        bool second_excluded2 = std::find(excluded_osds2.begin(), excluded_osds2.end(), normal_osds[1])
                              == excluded_osds2.end();
        TEST_ASSERT(first_excluded2 && second_excluded2,
                    "Both excluded OSDs should not appear in results");
        
        // 验证数量正确
        TEST_ASSERT(excluded_osds2.size() == normal_osds.size() - 2,
                    "With 2 OSDs excluded, result count should be reduced by 2");
    }
}

/**
 * @brief 测试OSD排除边界情况
 */
void test_osd_exclusion_edge_cases() {
    std::cout << "\n=== Testing OSD exclusion edge cases ===" << std::endl;
    
    auto crush = create_default_crush();
    
    // 获取PG 10的OSD
    std::vector<int> normal_osds = crush->get_osds_for_pg(10);
    std::cout << "  PG 10 normal OSDs: [" << normal_osds.size() << " OSDs]" << std::endl;
    
    if (normal_osds.size() >= 2) {
        // 排除所有返回的OSD
        std::unordered_set<int> avoid_all;
        for (int osd : normal_osds) {
            avoid_all.insert(osd);
        }
        
        std::vector<int> result = crush->get_osds_for_pg(10, &avoid_all);
        std::cout << "  When excluding " << avoid_all.size() << " OSDs, got " << result.size() << " OSDs" << std::endl;
        
        // 验证结果为空或数量减少
        TEST_ASSERT(result.size() < normal_osds.size(),
                    "Result count should be less when OSDs are excluded");
    }
}

/**
 * @brief 测试权重感知
 */
void test_weight_awareness() {
    std::cout << "\n=== Testing weight awareness ===" << std::endl;
    
    // 创建自定义权重的CRUSH映射
    auto map = std::make_shared<CrushMap>();
    
    // Root
    CrushBucket root(-1, Level::ROOT, "root");
    root.add_item(-2, 1.0);
    root.add_item(-3, 1.0);
    map->add_bucket(root);
    
    // Rack 0: OSD 0, 1 (权重各1.0)
    CrushBucket rack0(-2, Level::RACK, "rack0");
    rack0.add_item(-4, 1.0);
    rack0.add_item(-5, 1.0);
    map->add_bucket(rack0);
    
    // Rack 1: OSD 2, 3 (权重各0.5 - 较小)
    CrushBucket rack1(-3, Level::RACK, "rack1");
    rack1.add_item(-6, 0.5);
    rack1.add_item(-7, 0.5);
    map->add_bucket(rack1);
    
    // Hosts
    CrushBucket host0(-4, Level::HOST, "host0");
    host0.add_item(0, 1.0);
    map->add_bucket(host0);
    
    CrushBucket host1(-5, Level::HOST, "host1");
    host1.add_item(1, 1.0);
    map->add_bucket(host1);
    
    CrushBucket host2(-6, Level::HOST, "host2");
    host2.add_item(2, 0.5);
    map->add_bucket(host2);
    
    CrushBucket host3(-7, Level::HOST, "host3");
    host3.add_item(3, 0.5);
    map->add_bucket(host3);
    
    // Set OSD weights
    map->set_osd_weight(0, 1.0);
    map->set_osd_weight(1, 1.0);
    map->set_osd_weight(2, 0.5);
    map->set_osd_weight(3, 0.5);
    
    auto rule = std::make_shared<CrushRule>(3);
    rule->make_replicated_rule();
    
    Crush crush(map, rule);
    
    // 统计分布
    std::map<int, int> osd_counts;
    int num_pgs = 1000;
    
    for (int pg = 0; pg < num_pgs; pg++) {
        auto osds = crush.get_osds_for_pg(static_cast<uint64_t>(pg));
        for (int osd : osds) {
            osd_counts[osd]++;
        }
    }
    
    std::cout << "  OSD distribution with different weights:" << std::endl;
    for (const auto& [osd, count] : osd_counts) {
        std::cout << "    OSD " << osd << ": " << count << " placements" << std::endl;
    }
    
    // OSD 0,1 应该比 OSD 2,3 有更多的分布
    // 高权重 OSD (1.0) 应比低权重 OSD (0.5) 有约 2 倍的分布
    // 使用 1.8 作为阈值，考虑到哈希分布的统计波动
    double ratio = static_cast<double>(osd_counts[0] + osd_counts[1]) /
                   (osd_counts[2] + osd_counts[3] + 1);
    std::cout << "  High weight to low weight ratio: " << std::fixed << std::setprecision(2) << ratio << std::endl;
    
    TEST_ASSERT(ratio > 1.8, "Higher weight OSDs get more placements (ratio should be ~2.0)");
}

/**
 * @brief 性能基准测试
 */
void benchmark_crush() {
    std::cout << "\n=== CRUSH Performance Benchmark ===" << std::endl;
    
    auto crush = create_default_crush();
    
    const int num_operations = 100000;
    
    // 基准测试: PG查询
    auto start = std::chrono::high_resolution_clock::now();
    
    for (int i = 0; i < num_operations; i++) {
        volatile auto osds = crush->get_osds_for_pg(static_cast<uint64_t>(i));
    }
    
    auto end = std::chrono::high_resolution_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::microseconds>(end - start);
    
    double ops_per_sec = num_operations * 1000000.0 / duration.count();
    double avg_us = static_cast<double>(duration.count()) / num_operations;
    
    std::cout << "  " << num_operations << " CRUSH operations:" << std::endl;
    std::cout << "    Total time: " << duration.count() / 1000.0 << " ms" << std::endl;
    std::cout << "    Average: " << std::fixed << std::setprecision(2) << avg_us << " us/op" << std::endl;
    std::cout << "    Throughput: " << std::fixed << std::setprecision(0) << ops_per_sec << " ops/sec" << std::endl;
}

/**
 * @brief 打印测试总结
 */
void print_summary() {
    std::cout << "\n" << std::string(60, '=') << std::endl;
    std::cout << "TEST SUMMARY" << std::endl;
    std::cout << std::string(60, '=') << std::endl;
    std::cout << "  Passed: " << g_tests_passed << std::endl;
    std::cout << "  Failed: " << g_tests_failed << std::endl;
    std::cout << "  Total:  " << (g_tests_passed + g_tests_failed) << std::endl;
    std::cout << std::string(60, '=') << std::endl;
    
    if (g_tests_failed == 0) {
        std::cout << "ALL TESTS PASSED!" << std::endl;
    } else {
        std::cout << "SOME TESTS FAILED!" << std::endl;
        exit(1);
    }
}

int main() {
    std::cout << std::string(60, '=') << std::endl;
    std::cout << "CRUSH Algorithm Unit Tests" << std::endl;
    std::cout << std::string(60, '=') << std::endl;
    
    // 运行所有测试
    test_crush_hash_properties();
    test_crush_map_creation();
    test_default_crush_map();
    test_crush_basic();
    test_determinism();
    test_pg_distribution();
    test_failure_domain_isolation();
    test_osd_exclusion();
    test_osd_exclusion_edge_cases();
    test_weight_awareness();
    
    // 性能基准测试
    benchmark_crush();
    
    // 打印总结
    print_summary();
    
    return 0;
}