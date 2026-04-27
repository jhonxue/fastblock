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
 * @file pgsplit_test.cc
 * @brief PG分裂算法单元测试
 * 
 * 测试内容:
 * - is_power_of_two() - 2的幂次方判断
 * - is_valid_pg_num() - pg_num有效性验证
 * - calc_split_bits() - 分裂位数计算
 * - is_child_pg() - 子PG判断
 * - get_parent_pg() - 父PG计算
 * - should_split() - 分裂判定
 * - calc_child_pgs() - 子PG列表计算
 * - 性能基准测试 (< 10ns/op)
 * - 哈希分布均匀性测试 (Chi-square)
 */

#include "client/pgsplit.h"

#include <cassert>
#include <iostream>
#include <iomanip>
#include <vector>
#include <map>
#include <cmath>
#include <chrono>
#include <random>

using namespace fastblock::client;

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

// ==================== 基础工具函数测试 ====================

/**
 * @brief 测试 is_power_of_two 函数
 */
void test_is_power_of_two() {
    std::cout << "\n=== Testing is_power_of_two ===" << std::endl;
    
    // 测试2的幂次方
    TEST_ASSERT(pgsplit::is_power_of_two(1) == true, "1 is power of 2");
    TEST_ASSERT(pgsplit::is_power_of_two(2) == true, "2 is power of 2");
    TEST_ASSERT(pgsplit::is_power_of_two(4) == true, "4 is power of 2");
    TEST_ASSERT(pgsplit::is_power_of_two(8) == true, "8 is power of 2");
    TEST_ASSERT(pgsplit::is_power_of_two(16) == true, "16 is power of 2");
    TEST_ASSERT(pgsplit::is_power_of_two(32) == true, "32 is power of 2");
    TEST_ASSERT(pgsplit::is_power_of_two(64) == true, "64 is power of 2");
    TEST_ASSERT(pgsplit::is_power_of_two(128) == true, "128 is power of 2");
    TEST_ASSERT(pgsplit::is_power_of_two(256) == true, "256 is power of 2");
    TEST_ASSERT(pgsplit::is_power_of_two(512) == true, "512 is power of 2");
    TEST_ASSERT(pgsplit::is_power_of_two(1024) == true, "1024 is power of 2");
    TEST_ASSERT(pgsplit::is_power_of_two(2048) == true, "2048 is power of 2");
    TEST_ASSERT(pgsplit::is_power_of_two(4096) == true, "4096 is power of 2");
    
    // 测试非2的幂次方
    TEST_ASSERT(pgsplit::is_power_of_two(0) == false, "0 is not power of 2");
    TEST_ASSERT(pgsplit::is_power_of_two(3) == false, "3 is not power of 2");
    TEST_ASSERT(pgsplit::is_power_of_two(5) == false, "5 is not power of 2");
    TEST_ASSERT(pgsplit::is_power_of_two(6) == false, "6 is not power of 2");
    TEST_ASSERT(pgsplit::is_power_of_two(7) == false, "7 is not power of 2");
    TEST_ASSERT(pgsplit::is_power_of_two(9) == false, "9 is not power of 2");
    TEST_ASSERT(pgsplit::is_power_of_two(10) == false, "10 is not power of 2");
    TEST_ASSERT(pgsplit::is_power_of_two(12) == false, "12 is not power of 2");
    TEST_ASSERT(pgsplit::is_power_of_two(15) == false, "15 is not power of 2");
    TEST_ASSERT(pgsplit::is_power_of_two(50) == false, "50 is not power of 2");
    TEST_ASSERT(pgsplit::is_power_of_two(100) == false, "100 is not power of 2");
    TEST_ASSERT(pgsplit::is_power_of_two(1000) == false, "1000 is not power of 2");
}

/**
 * @brief 测试 is_valid_pg_num 函数
 */
void test_is_valid_pg_num() {
    std::cout << "\n=== Testing is_valid_pg_num ===" << std::endl;
    
    // 有效的pg_num
    TEST_ASSERT(pgsplit::is_valid_pg_num(1) == true, "1 is valid pg_num");
    TEST_ASSERT(pgsplit::is_valid_pg_num(2) == true, "2 is valid pg_num");
    TEST_ASSERT(pgsplit::is_valid_pg_num(32) == true, "32 is valid pg_num");
    TEST_ASSERT(pgsplit::is_valid_pg_num(64) == true, "64 is valid pg_num");
    TEST_ASSERT(pgsplit::is_valid_pg_num(128) == true, "128 is valid pg_num");
    TEST_ASSERT(pgsplit::is_valid_pg_num(256) == true, "256 is valid pg_num");
    TEST_ASSERT(pgsplit::is_valid_pg_num(512) == true, "512 is valid pg_num");
    TEST_ASSERT(pgsplit::is_valid_pg_num(1024) == true, "1024 is valid pg_num");
    
    // 无效的pg_num
    TEST_ASSERT(pgsplit::is_valid_pg_num(0) == false, "0 is not valid pg_num");
    TEST_ASSERT(pgsplit::is_valid_pg_num(3) == false, "3 is not valid pg_num");
    TEST_ASSERT(pgsplit::is_valid_pg_num(50) == false, "50 is not valid pg_num");
    TEST_ASSERT(pgsplit::is_valid_pg_num(100) == false, "100 is not valid pg_num");
    TEST_ASSERT(pgsplit::is_valid_pg_num(333) == false, "333 is not valid pg_num");
    TEST_ASSERT(pgsplit::is_valid_pg_num(999) == false, "999 is not valid pg_num");
}

// ==================== 核心API测试 ====================

/**
 * @brief 测试 calc_split_bits 函数
 */
void test_calc_split_bits() {
    std::cout << "\n=== Testing calc_split_bits ===" << std::endl;
    
    // 有效分裂: 64 -> 128 (1 bit)
    TEST_EQUAL(pgsplit::calc_split_bits(64, 128), 1, "64 -> 128 is 1 bit");
    
    // 有效分裂: 64 -> 256 (2 bits)
    TEST_EQUAL(pgsplit::calc_split_bits(64, 256), 2, "64 -> 256 is 2 bits");
    
    // 有效分裂: 64 -> 512 (3 bits)
    TEST_EQUAL(pgsplit::calc_split_bits(64, 512), 3, "64 -> 512 is 3 bits");
    
    // 有效分裂: 128 -> 256 (1 bit)
    TEST_EQUAL(pgsplit::calc_split_bits(128, 256), 1, "128 -> 256 is 1 bit");
    
    // 有效分裂: 32 -> 256 (3 bits)
    TEST_EQUAL(pgsplit::calc_split_bits(32, 256), 3, "32 -> 256 is 3 bits");
    
    // 有效分裂: 256 -> 512 (1 bit)
    TEST_EQUAL(pgsplit::calc_split_bits(256, 512), 1, "256 -> 512 is 1 bit");
    
    // 有效分裂: 512 -> 1024 (1 bit)
    TEST_EQUAL(pgsplit::calc_split_bits(512, 1024), 1, "512 -> 1024 is 1 bit");
    
    // 无效分裂: 无增长
    TEST_EQUAL(pgsplit::calc_split_bits(64, 64), 0, "64 -> 64 is 0 bits (no split)");
    TEST_EQUAL(pgsplit::calc_split_bits(64, 32), 0, "64 -> 32 is 0 bits (decrease)");
    
    // 无效分裂: 非整数倍
    TEST_EQUAL(pgsplit::calc_split_bits(64, 192), 0, "64 -> 192 is 0 bits (not power of 2 ratio)");
    
    // 无效分裂: 非幂次方比率
    TEST_EQUAL(pgsplit::calc_split_bits(64, 320), 0, "64 -> 320 is 0 bits (not integer ratio)");
    
    // 边界情况
    TEST_EQUAL(pgsplit::calc_split_bits(0, 64), 0, "old_pg_num=0 is invalid");
    TEST_EQUAL(pgsplit::calc_split_bits(64, 0), 0, "new_pg_num=0 is invalid");
}

/**
 * @brief 测试 is_child_pg 函数
 */
void test_is_child_pg() {
    std::cout << "\n=== Testing is_child_pg ===" << std::endl;
    
    // 分裂: 64 -> 128
    // 子PG范围: [64, 128)
    TEST_ASSERT(pgsplit::is_child_pg(64, 64, 128) == true, "pg_id=64 is child PG (first)");
    TEST_ASSERT(pgsplit::is_child_pg(65, 64, 128) == true, "pg_id=65 is child PG");
    TEST_ASSERT(pgsplit::is_child_pg(100, 64, 128) == true, "pg_id=100 is child PG");
    TEST_ASSERT(pgsplit::is_child_pg(127, 64, 128) == true, "pg_id=127 is child PG (last)");
    
    // 父PG范围: [0, 64)
    TEST_ASSERT(pgsplit::is_child_pg(0, 64, 128) == false, "pg_id=0 is not child PG (parent)");
    TEST_ASSERT(pgsplit::is_child_pg(32, 64, 128) == false, "pg_id=32 is not child PG (parent)");
    TEST_ASSERT(pgsplit::is_child_pg(63, 64, 128) == false, "pg_id=63 is not child PG (parent)");
    
    // 超出范围
    TEST_ASSERT(pgsplit::is_child_pg(128, 64, 128) == false, "pg_id=128 is out of range");
    TEST_ASSERT(pgsplit::is_child_pg(200, 64, 128) == false, "pg_id=200 is out of range");
    
    // 无分裂情况
    TEST_ASSERT(pgsplit::is_child_pg(32, 64, 64) == false, "no split case");
    
    // 分裂: 32 -> 128 (2 bits, 4x)
    // 子PG范围: [32, 128)
    TEST_ASSERT(pgsplit::is_child_pg(32, 32, 128) == true, "pg_id=32 is child PG (1st child range)");
    TEST_ASSERT(pgsplit::is_child_pg(63, 32, 128) == true, "pg_id=63 is child PG");
    TEST_ASSERT(pgsplit::is_child_pg(96, 32, 128) == false, "pg_id=96 is not child PG");
}

/**
 * @brief 测试 get_parent_pg 函数
 */
void test_get_parent_pg() {
    std::cout << "\n=== Testing get_parent_pg ===" << std::endl;
    
    // 分裂: 64 -> 128
    // 子PG的父PG = pg_id % 64
    TEST_EQUAL(pgsplit::get_parent_pg(64, 64), 0, "parent of 64 is 0");
    TEST_EQUAL(pgsplit::get_parent_pg(65, 64), 1, "parent of 65 is 1");
    TEST_EQUAL(pgsplit::get_parent_pg(127, 64), 63, "parent of 127 is 63");
    
    // 父PG的父PG = 自己
    TEST_EQUAL(pgsplit::get_parent_pg(0, 64), 0, "parent of 0 is 0");
    TEST_EQUAL(pgsplit::get_parent_pg(32, 64), 32, "parent of 32 is 32");
    TEST_EQUAL(pgsplit::get_parent_pg(63, 64), 63, "parent of 63 is 63");
    
    // 分裂: 32 -> 128
    TEST_EQUAL(pgsplit::get_parent_pg(32, 32), 0, "parent of 32 (in 128 pool) is 0");
    TEST_EQUAL(pgsplit::get_parent_pg(63, 32), 31, "parent of 63 (in 128 pool) is 31");
    TEST_EQUAL(pgsplit::get_parent_pg(96, 32), 0, "parent of 96 (in 128 pool) is 0");
    TEST_EQUAL(pgsplit::get_parent_pg(127, 32), 31, "parent of 127 (in 128 pool) is 31");
    
    // 边界情况
    TEST_EQUAL(pgsplit::get_parent_pg(0, 1), 0, "parent of 0 with old=1 is 0");
    TEST_EQUAL(pgsplit::get_parent_pg(1023, 1024), 1023, "parent of 1023 with old=1024 is 1023");
}

/**
 * @brief 测试 should_split 函数
 */
void test_should_split() {
    std::cout << "\n=== Testing should_split ===" << std::endl;
    
    // 分裂: 64 -> 128
    // 需要分裂的PG: [0, 64) (父PG)
    TEST_ASSERT(pgsplit::should_split(0, 64, 128) == true, "pg_id=0 should split");
    TEST_ASSERT(pgsplit::should_split(32, 64, 128) == true, "pg_id=32 should split");
    TEST_ASSERT(pgsplit::should_split(63, 64, 128) == true, "pg_id=63 should split");
    
    // 不需要分裂的PG: [64, 128) (子PG)
    TEST_ASSERT(pgsplit::should_split(64, 64, 128) == false, "pg_id=64 should not split (child)");
    TEST_ASSERT(pgsplit::should_split(100, 64, 128) == false, "pg_id=100 should not split (child)");
    TEST_ASSERT(pgsplit::should_split(127, 64, 128) == false, "pg_id=127 should not split (child)");
    
    // 超出范围
    TEST_ASSERT(pgsplit::should_split(128, 64, 128) == false, "pg_id=128 out of range");
    
    // 无分裂情况
    TEST_ASSERT(pgsplit::should_split(32, 64, 64) == false, "no split case");
    TEST_ASSERT(pgsplit::should_split(32, 128, 64) == false, "decrease case");
}

/**
 * @brief 测试 is_parent_pg 函数
 */
void test_is_parent_pg() {
    std::cout << "\n=== Testing is_parent_pg ===" << std::endl;
    
    // old_pg_num = 64
    TEST_ASSERT(pgsplit::is_parent_pg(0, 64) == true, "pg_id=0 is parent PG");
    TEST_ASSERT(pgsplit::is_parent_pg(32, 64) == true, "pg_id=32 is parent PG");
    TEST_ASSERT(pgsplit::is_parent_pg(63, 64) == true, "pg_id=63 is parent PG");
    TEST_ASSERT(pgsplit::is_parent_pg(64, 64) == false, "pg_id=64 is not parent PG");
    TEST_ASSERT(pgsplit::is_parent_pg(100, 64) == false, "pg_id=100 is not parent PG");
    TEST_ASSERT(pgsplit::is_parent_pg(127, 64) == false, "pg_id=127 is not parent PG");
}

/**
 * @brief 测试 get_child_index 函数
 */
void test_get_child_index() {
    std::cout << "\n=== Testing get_child_index ===" << std::endl;
    
    // 分裂: 64 -> 128, split_bits = 1
    // child_index = pg_id / 64
    TEST_EQUAL(pgsplit::get_child_index(64, 64), 0, "child_index of 64 is 0");
    TEST_EQUAL(pgsplit::get_child_index(65, 64), 1, "child_index of 65 is 1");
    TEST_EQUAL(pgsplit::get_child_index(127, 64), 1, "child_index of 127 is 1");
    
    // 分裂: 32 -> 128, split_bits = 2
    // child_index = pg_id / 32
    TEST_EQUAL(pgsplit::get_child_index(32, 32), 1, "child_index of 32 is 1");
    TEST_EQUAL(pgsplit::get_child_index(63, 32), 1, "child_index of 63 is 1");
    TEST_EQUAL(pgsplit::get_child_index(64, 32), 2, "child_index of 64 is 2");
    TEST_EQUAL(pgsplit::get_child_index(95, 32), 2, "child_index of 95 is 2");
    TEST_EQUAL(pgsplit::get_child_index(96, 32), 3, "child_index of 96 is 3");
    TEST_EQUAL(pgsplit::get_child_index(127, 32), 3, "child_index of 127 is 3");
}

/**
 * @brief 测试 calc_child_pg_id 函数
 */
void test_calc_child_pg_id() {
    std::cout << "\n=== Testing calc_child_pg_id ===" << std::endl;
    
    // 分裂: 64 -> 128, split_bits = 1
    // parent_pg_id=32 的子PG: 32 + 0*64=32, 32 + 1*64=96
    TEST_EQUAL(pgsplit::calc_child_pg_id(32, 0, 64), 32, "child 0 of parent 32 is 32");
    TEST_EQUAL(pgsplit::calc_child_pg_id(32, 1, 64), 96, "child 1 of parent 32 is 96");
    
    // parent_pg_id=0 的子PG: 0, 64
    TEST_EQUAL(pgsplit::calc_child_pg_id(0, 0, 64), 0, "child 0 of parent 0 is 0");
    TEST_EQUAL(pgsplit::calc_child_pg_id(0, 1, 64), 64, "child 1 of parent 0 is 64");
    
    // 分裂: 32 -> 128, split_bits = 2
    // parent_pg_id=16 的子PG: 16 + i*32 (i=0,1,2,3)
    TEST_EQUAL(pgsplit::calc_child_pg_id(16, 0, 32), 16, "child 0 of parent 16 is 16");
    TEST_EQUAL(pgsplit::calc_child_pg_id(16, 1, 32), 48, "child 1 of parent 16 is 48");
    TEST_EQUAL(pgsplit::calc_child_pg_id(16, 2, 32), 80, "child 2 of parent 16 is 80");
    TEST_EQUAL(pgsplit::calc_child_pg_id(16, 3, 32), 112, "child 3 of parent 16 is 112");
}

/**
 * @brief 测试 calc_child_pgs 函数
 */
void test_calc_child_pgs() {
    std::cout << "\n=== Testing calc_child_pgs ===" << std::endl;
    
    // 分裂: 64 -> 128, split_bits = 1 (2个子PG)
    {
        unsigned out_child_pgs[4];
        unsigned count = pgsplit::calc_child_pgs(32, 1, 64, out_child_pgs, 4);
        TEST_EQUAL(count, 2, "split 64->128 produces 2 children");
        TEST_EQUAL(out_child_pgs[0], 32, "first child is 32");
        TEST_EQUAL(out_child_pgs[1], 96, "second child is 96");
    }
    
    // 分裂: 32 -> 128, split_bits = 2 (4个子PG)
    {
        unsigned out_child_pgs[4];
        unsigned count = pgsplit::calc_child_pgs(16, 2, 32, out_child_pgs, 4);
        TEST_EQUAL(count, 4, "split 32->128 produces 4 children");
        TEST_EQUAL(out_child_pgs[0], 16, "first child is 16");
        TEST_EQUAL(out_child_pgs[1], 48, "second child is 48");
        TEST_EQUAL(out_child_pgs[2], 80, "third child is 80");
        TEST_EQUAL(out_child_pgs[3], 112, "fourth child is 112");
    }
    
    // 分裂: 64 -> 256, split_bits = 2 (4个子PG)
    {
        unsigned out_child_pgs[8];
        unsigned count = pgsplit::calc_child_pgs(32, 2, 64, out_child_pgs, 8);
        TEST_EQUAL(count, 4, "split 64->256 produces 4 children");
        TEST_EQUAL(out_child_pgs[0], 32, "first child is 32");
        TEST_EQUAL(out_child_pgs[1], 96, "second child is 96");
        TEST_EQUAL(out_child_pgs[2], 160, "third child is 160");
        TEST_EQUAL(out_child_pgs[3], 224, "fourth child is 224");
    }
}

// ==================== 参数验证API测试 ====================

/**
 * @brief 测试 is_valid_split 函数
 */
void test_is_valid_split() {
    std::cout << "\n=== Testing is_valid_split ===" << std::endl;
    
    // 有效分裂
    TEST_ASSERT(pgsplit::is_valid_split(64, 128) == true, "64->128 is valid");
    TEST_ASSERT(pgsplit::is_valid_split(64, 256) == true, "64->256 is valid");
    TEST_ASSERT(pgsplit::is_valid_split(32, 128) == true, "32->128 is valid");
    TEST_ASSERT(pgsplit::is_valid_split(128, 256) == true, "128->256 is valid");
    
    // 无效分裂
    TEST_ASSERT(pgsplit::is_valid_split(0, 64) == false, "old=0 is invalid");
    TEST_ASSERT(pgsplit::is_valid_split(64, 64) == false, "no increase is invalid");
    TEST_ASSERT(pgsplit::is_valid_split(64, 32) == false, "decrease is invalid");
    TEST_ASSERT(pgsplit::is_valid_split(64, 192) == false, "192/64 not power of 2");
    TEST_ASSERT(pgsplit::is_valid_split(64, 320) == false, "320/64 not integer");
}

/**
 * @brief 测试 next_recommended_pg_num 函数
 */
void test_next_recommended_pg_num() {
    std::cout << "\n=== Testing next_recommended_pg_num ===" << std::endl;
    
    // 从2的幂次方开始
    TEST_EQUAL(pgsplit::next_recommended_pg_num(1), 2, "next after 1 is 2");
    TEST_EQUAL(pgsplit::next_recommended_pg_num(2), 4, "next after 2 is 4");
    TEST_EQUAL(pgsplit::next_recommended_pg_num(64), 128, "next after 64 is 128");
    TEST_EQUAL(pgsplit::next_recommended_pg_num(1024), 2048, "next after 1024 is 2048");
    
    // 从非2的幂次方开始
    TEST_EQUAL(pgsplit::next_recommended_pg_num(0), 2, "next after 0 is 2");
    TEST_EQUAL(pgsplit::next_recommended_pg_num(3), 4, "next after 3 is 4");
    TEST_EQUAL(pgsplit::next_recommended_pg_num(50), 64, "next after 50 is 64");
    TEST_EQUAL(pgsplit::next_recommended_pg_num(100), 128, "next after 100 is 128");
    TEST_EQUAL(pgsplit::next_recommended_pg_num(500), 512, "next after 500 is 512");
    TEST_EQUAL(pgsplit::next_recommended_pg_num(1000), 1024, "next after 1000 is 1024");
}

/**
 * @brief 测试 pg_num_to_bits 函数
 */
void test_pg_num_to_bits() {
    std::cout << "\n=== Testing pg_num_to_bits ===" << std::endl;
    
    TEST_EQUAL(pgsplit::pg_num_to_bits(1), 0, "bits of 1 is 0");
    TEST_EQUAL(pgsplit::pg_num_to_bits(2), 1, "bits of 2 is 1");
    TEST_EQUAL(pgsplit::pg_num_to_bits(4), 2, "bits of 4 is 2");
    TEST_EQUAL(pgsplit::pg_num_to_bits(32), 5, "bits of 32 is 5");
    TEST_EQUAL(pgsplit::pg_num_to_bits(64), 6, "bits of 64 is 6");
    TEST_EQUAL(pgsplit::pg_num_to_bits(128), 7, "bits of 128 is 7");
    TEST_EQUAL(pgsplit::pg_num_to_bits(256), 8, "bits of 256 is 8");
    TEST_EQUAL(pgsplit::pg_num_to_bits(1024), 10, "bits of 1024 is 10");
}

/**
 * @brief 测试 get_split_stats 函数
 */
void test_get_split_stats() {
    std::cout << "\n=== Testing get_split_stats ===" << std::endl;
    
    auto stats = pgsplit::get_split_stats(64, 128);
    TEST_EQUAL(stats.parent_count, 64, "parent_count is 64");
    TEST_EQUAL(stats.child_count, 64, "child_count is 64");
    TEST_EQUAL(stats.split_bits, 1, "split_bits is 1");
    TEST_EQUAL(stats.children_per_parent, 2, "children_per_parent is 2");
    
    auto stats2 = pgsplit::get_split_stats(32, 128);
    TEST_EQUAL(stats2.parent_count, 32, "parent_count is 32");
    TEST_EQUAL(stats2.child_count, 96, "child_count is 96");
    TEST_EQUAL(stats2.split_bits, 2, "split_bits is 2");
    TEST_EQUAL(stats2.children_per_parent, 4, "children_per_parent is 4");
}

/**
 * @brief 测试 is_pg_num_in_range 函数
 */
void test_is_pg_num_in_range() {
    std::cout << "\n=== Testing is_pg_num_in_range ===" << std::endl;
    
    TEST_ASSERT(pgsplit::is_pg_num_in_range(32, 32, 1024) == true, "32 in [32,1024]");
    TEST_ASSERT(pgsplit::is_pg_num_in_range(64, 32, 1024) == true, "64 in [32,1024]");
    TEST_ASSERT(pgsplit::is_pg_num_in_range(512, 32, 1024) == true, "512 in [32,1024]");
    TEST_ASSERT(pgsplit::is_pg_num_in_range(1024, 32, 1024) == true, "1024 in [32,1024]");
    
    TEST_ASSERT(pgsplit::is_pg_num_in_range(16, 32, 1024) == false, "16 not in [32,1024]");
    TEST_ASSERT(pgsplit::is_pg_num_in_range(2048, 32, 1024) == false, "2048 not in [32,1024]");
}

// ==================== 异常测试 ====================

/**
 * @brief 测试异常抛出
 */
void test_exceptions() {
    std::cout << "\n=== Testing exceptions ===" << std::endl;
    
    // 测试 get_parent_pg 异常
    bool caught = false;
    try {
        pgsplit::get_parent_pg(100, 0);
    } catch (const pgsplit_exception& e) {
        caught = true;
        std::cout << "  Caught expected exception: " << e.what() << std::endl;
    }
    TEST_ASSERT(caught, "get_parent_pg throws on old_pg_num=0");
    
    // 测试 get_child_index 异常
    caught = false;
    try {
        pgsplit::get_child_index(100, 0);
    } catch (const pgsplit_exception& e) {
        caught = true;
        std::cout << "  Caught expected exception: " << e.what() << std::endl;
    }
    TEST_ASSERT(caught, "get_child_index throws on old_pg_num=0");
    
    // 测试 calc_child_pg_id 异常
    caught = false;
    try {
        pgsplit::calc_child_pg_id(100, 1, 0);
    } catch (const pgsplit_exception& e) {
        caught = true;
        std::cout << "  Caught expected exception: " << e.what() << std::endl;
    }
    TEST_ASSERT(caught, "calc_child_pg_id throws on old_pg_num=0");
    
    // 测试 calc_child_pgs 异常
    caught = false;
    try {
        unsigned buf[2];
        pgsplit::calc_child_pgs(100, 4, 32, buf, 2);  // 需要4个元素但缓冲区只有2个
    } catch (const pgsplit_exception& e) {
        caught = true;
        std::cout << "  Caught expected exception: " << e.what() << std::endl;
    }
    TEST_ASSERT(caught, "calc_child_pgs throws on buffer too small");
    
    // 测试 pg_num_to_bits 异常
    caught = false;
    try {
        pgsplit::pg_num_to_bits(0);
    } catch (const pgsplit_exception& e) {
        caught = true;
        std::cout << "  Caught expected exception: " << e.what() << std::endl;
    }
    TEST_ASSERT(caught, "pg_num_to_bits throws on pg_num=0");
}

// ==================== 性能基准测试 ====================

/**
 * @brief 性能基准测试 - 验证 < 10ns/op
 */
void benchmark_pgsplit() {
    std::cout << "\n=== PG Split Performance Benchmark ===" << std::endl;
    
    const int num_operations = 1000000;
    const unsigned old_pg_num = 64;
    const unsigned new_pg_num = 128;
    
    // 预热
    for (int i = 0; i < 1000; i++) {
        volatile bool r1 = pgsplit::is_power_of_two(64);
        volatile unsigned r2 = pgsplit::calc_split_bits(old_pg_num, new_pg_num);
        volatile bool r3 = pgsplit::is_child_pg(i % new_pg_num, old_pg_num, new_pg_num);
        volatile unsigned r4 = pgsplit::get_parent_pg(i % new_pg_num, old_pg_num);
        volatile bool r5 = pgsplit::should_split(i % old_pg_num, old_pg_num, new_pg_num);
    }
    
    // 测试 is_power_of_two
    {
        auto start = std::chrono::high_resolution_clock::now();
        for (int i = 0; i < num_operations; i++) {
            volatile bool result = pgsplit::is_power_of_two(64);
        }
        auto end = std::chrono::high_resolution_clock::now();
        auto duration = std::chrono::duration_cast<std::chrono::nanoseconds>(end - start);
        double ns_per_op = static_cast<double>(duration.count()) / num_operations;
        std::cout << "  is_power_of_two: " << std::fixed << std::setprecision(2) 
                  << ns_per_op << " ns/op" << std::endl;
        TEST_ASSERT(ns_per_op < 10.0, "is_power_of_two < 10ns/op");
    }
    
    // 测试 is_valid_pg_num
    {
        auto start = std::chrono::high_resolution_clock::now();
        for (int i = 0; i < num_operations; i++) {
            volatile bool result = pgsplit::is_valid_pg_num(64);
        }
        auto end = std::chrono::high_resolution_clock::now();
        auto duration = std::chrono::duration_cast<std::chrono::nanoseconds>(end - start);
        double ns_per_op = static_cast<double>(duration.count()) / num_operations;
        std::cout << "  is_valid_pg_num: " << std::fixed << std::setprecision(2) 
                  << ns_per_op << " ns/op" << std::endl;
        TEST_ASSERT(ns_per_op < 10.0, "is_valid_pg_num < 10ns/op");
    }
    
    // 测试 calc_split_bits
    {
        auto start = std::chrono::high_resolution_clock::now();
        for (int i = 0; i < num_operations; i++) {
            volatile unsigned result = pgsplit::calc_split_bits(old_pg_num, new_pg_num);
        }
        auto end = std::chrono::high_resolution_clock::now();
        auto duration = std::chrono::duration_cast<std::chrono::nanoseconds>(end - start);
        double ns_per_op = static_cast<double>(duration.count()) / num_operations;
        std::cout << "  calc_split_bits: " << std::fixed << std::setprecision(2) 
                  << ns_per_op << " ns/op" << std::endl;
        TEST_ASSERT(ns_per_op < 10.0, "calc_split_bits < 10ns/op");
    }
    
    // 测试 is_child_pg
    {
        auto start = std::chrono::high_resolution_clock::now();
        for (int i = 0; i < num_operations; i++) {
            volatile bool result = pgsplit::is_child_pg(i % new_pg_num, old_pg_num, new_pg_num);
        }
        auto end = std::chrono::high_resolution_clock::now();
        auto duration = std::chrono::duration_cast<std::chrono::nanoseconds>(end - start);
        double ns_per_op = static_cast<double>(duration.count()) / num_operations;
        std::cout << "  is_child_pg: " << std::fixed << std::setprecision(2) 
                  << ns_per_op << " ns/op" << std::endl;
        TEST_ASSERT(ns_per_op < 10.0, "is_child_pg < 10ns/op");
    }
    
    // 测试 get_parent_pg
    {
        auto start = std::chrono::high_resolution_clock::now();
        for (int i = 0; i < num_operations; i++) {
            volatile unsigned result = pgsplit::get_parent_pg(i % new_pg_num, old_pg_num);
        }
        auto end = std::chrono::high_resolution_clock::now();
        auto duration = std::chrono::duration_cast<std::chrono::nanoseconds>(end - start);
        double ns_per_op = static_cast<double>(duration.count()) / num_operations;
        std::cout << "  get_parent_pg: " << std::fixed << std::setprecision(2) 
                  << ns_per_op << " ns/op" << std::endl;
        TEST_ASSERT(ns_per_op < 10.0, "get_parent_pg < 10ns/op");
    }
    
    // 测试 should_split
    {
        auto start = std::chrono::high_resolution_clock::now();
        for (int i = 0; i < num_operations; i++) {
            volatile bool result = pgsplit::should_split(i % old_pg_num, old_pg_num, new_pg_num);
        }
        auto end = std::chrono::high_resolution_clock::now();
        auto duration = std::chrono::duration_cast<std::chrono::nanoseconds>(end - start);
        double ns_per_op = static_cast<double>(duration.count()) / num_operations;
        std::cout << "  should_split: " << std::fixed << std::setprecision(2) 
                  << ns_per_op << " ns/op" << std::endl;
        TEST_ASSERT(ns_per_op < 10.0, "should_split < 10ns/op");
    }
    
    // 综合测试: 模拟对象映射流程
    {
        auto start = std::chrono::high_resolution_clock::now();
        for (int i = 0; i < num_operations; i++) {
            unsigned pg_id = i % new_pg_num;
            // 1. 判断是否是子PG
            if (pgsplit::is_child_pg(pg_id, old_pg_num, new_pg_num)) {
                // 2. 计算父PG
                volatile unsigned parent = pgsplit::get_parent_pg(pg_id, old_pg_num);
            }
            // 3. 判断是否需要分裂
            volatile bool should = pgsplit::should_split(pg_id, old_pg_num, new_pg_num);
        }
        auto end = std::chrono::high_resolution_clock::now();
        auto duration = std::chrono::duration_cast<std::chrono::nanoseconds>(end - start);
        double ns_per_op = static_cast<double>(duration.count()) / num_operations;
        std::cout << "  Full mapping flow: " << std::fixed << std::setprecision(2) 
                  << ns_per_op << " ns/op" << std::endl;
        TEST_ASSERT(ns_per_op < 30.0, "Full flow < 30ns/op");
    }
}

// ==================== 哈希分布均匀性测试 ====================

/**
 * @brief Chi-square 统计检验
 * 
 * @param observed 观测频率
 * @param expected 期望频率
 * @param num_categories 类别数量
 * @return chi-square 统计量
 */
double chi_square_test(const std::vector<int>& observed, double expected) {
    double chi_sq = 0.0;
    for (int count : observed) {
        double diff = count - expected;
        chi_sq += (diff * diff) / expected;
    }
    return chi_sq;
}

/**
 * @brief 简单的哈希函数 (用于测试分布)
 */
uint64_t simple_hash(uint64_t object_id, uint64_t pool_id, int replica) {
    // CRPHash: Crush Replicated Placement Hash
    uint64_t h = (object_id * 0x8e6e1a3c9b4d2f1aULL) ^ 
                 (pool_id * 0x1a3c9b4d2f1a8e6eULL) ^
                 (replica * 0x9b4d2f1a8e6e1a3cULL);
    h ^= h >> 33;
    h *= 0xff51afd7ed558ccdULL;
    h ^= h >> 33;
    h *= 0xc4ceb9fe1a85ec53ULL;
    h ^= h >> 33;
    return h;
}

/**
 * @brief 模拟对象到PG的映射
 */
unsigned map_object_to_pg(uint64_t object_id, unsigned pg_num) {
    uint64_t hash = simple_hash(object_id, 1, 0);  // 简化的pool_id=1
    return static_cast<unsigned>(hash % pg_num);
}

/**
 * @brief 测试哈希分布均匀性
 */
void test_hash_distribution() {
    std::cout << "\n=== Testing Hash Distribution Uniformity ===" << std::endl;
    
    // 测试不同的pg_num值
    std::vector<unsigned> pg_nums = {32, 64, 128, 256, 512, 1024};
    const int num_objects = 100000;
    
    // 95%置信度的临界值 (自由度 = k-1)
    // 对于不同的k值，近似的临界值
    auto chi_square_critical = [](int df) -> double {
        // 简化版本，使用常见值
        if (df <= 1) return 3.841;
        if (df <= 5) return 11.07;
        if (df <= 10) return 18.31;
        if (df <= 20) return 31.41;
        if (df <= 50) return 67.50;
        if (df <= 100) return 124.34;
        return df * 1.5;  // 近似
    };
    
    std::cout << "  Testing " << num_objects << " objects mapped to PGs" << std::endl;
    
    for (unsigned pg_num : pg_nums) {
        std::vector<int> pg_counts(pg_num, 0);
        
        // 统计每个PG的分布
        for (int i = 0; i < num_objects; i++) {
            unsigned pg_id = map_object_to_pg(i, pg_num);
            pg_counts[pg_id]++;
        }
        
        double expected = static_cast<double>(num_objects) / pg_num;
        
        // 计算 chi-square 统计量
        double chi_sq = chi_square_test(pg_counts, expected);
        int df = pg_num - 1;
        double critical = chi_square_critical(df);
        
        // 打印最大/最小偏差
        int max_count = 0, min_count = num_objects;
        for (int count : pg_counts) {
            if (count > max_count) max_count = count;
            if (count < min_count) min_count = count;
        }
        double max_deviation = (max_count - expected) / expected * 100;
        double min_deviation = (expected - min_count) / expected * 100;
        
        std::cout << "  pg_num=" << std::setw(4) << pg_num 
                  << ": chi-square=" << std::fixed << std::setprecision(2) << chi_sq
                  << " (critical=" << std::fixed << std::setprecision(2) << critical << ")"
                  << ", max_dev=" << std::fixed << std::setprecision(1) << max_deviation << "%"
                  << ", min_dev=" << std::fixed << std::setprecision(1) << min_deviation << "%";
        
        // 判断是否通过检验
        if (chi_sq < critical) {
            std::cout << " [PASS - uniform]" << std::endl;
            g_tests_passed++;
        } else {
            std::cout << " [FAIL - non-uniform]" << std::endl;
            g_tests_failed++;
        }
    }
}

/**
 * @brief 测试PG分裂后映射关系保持正确性
 */
void test_split_mapping_correctness() {
    std::cout << "\n=== Testing PG Split Mapping Correctness ===" << std::endl;
    
    const unsigned old_pg_num = 64;
    const unsigned new_pg_num = 128;
    const int num_objects = 10000;
    
    // 统计
    int correct_mappings = 0;
    int objects_in_child_pgs = 0;
    
    for (int i = 0; i < num_objects; i++) {
        // 1. 使用旧pg_num计算原始PG
        unsigned old_pg = map_object_to_pg(i, old_pg_num);
        
        // 2. 使用新pg_num计算新PG
        unsigned new_pg = map_object_to_pg(i, new_pg_num);
        
        // 3. 验证新PG映射回旧pg_num后是否等于原始PG
        unsigned mapped_back = new_pg % old_pg_num;
        
        if (mapped_back == old_pg) {
            correct_mappings++;
        }
        
        // 4. 检查新PG是否是子PG范围
        if (pgsplit::is_child_pg(new_pg, old_pg_num, new_pg_num)) {
            objects_in_child_pgs++;
        }
    }
    
    double correctness = static_cast<double>(correct_mappings) / num_objects * 100;
    double child_ratio = static_cast<double>(objects_in_child_pgs) / num_objects * 100;
    
    std::cout << "  Mapping correctness: " << std::fixed << std::setprecision(2) 
              << correctness << "%" << std::endl;
    std::cout << "  Objects in child PGs: " << std::fixed << std::setprecision(2) 
              << child_ratio << "%" << std::endl;
    
    TEST_ASSERT(correctness > 99.0, "Mapping correctness > 99%");
    // 期望大约一半的对象在子PG中 (因为新增了一半的PG)
    TEST_ASSERT(child_ratio > 40.0 && child_ratio < 60.0, 
                "Objects evenly distributed (40-60% in child PGs)");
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

/**
 * @brief 主函数
 */
int main() {
    std::cout << std::string(60, '=') << std::endl;
    std::cout << "PG Split Algorithm Unit Tests" << std::endl;
    std::cout << std::string(60, '=') << std::endl;
    
    // 基础工具函数测试
    test_is_power_of_two();
    test_is_valid_pg_num();
    
    // 核心API测试
    test_calc_split_bits();
    test_is_child_pg();
    test_get_parent_pg();
    test_should_split();
    test_is_parent_pg();
    test_get_child_index();
    test_calc_child_pg_id();
    test_calc_child_pgs();
    
    // 参数验证API测试
    test_is_valid_split();
    test_next_recommended_pg_num();
    test_pg_num_to_bits();
    test_get_split_stats();
    test_is_pg_num_in_range();
    
    // 异常测试
    test_exceptions();
    
    // 性能基准测试
    benchmark_pgsplit();
    
    // 哈希分布均匀性测试
    test_hash_distribution();
    
    // PG分裂映射正确性测试
    test_split_mapping_correctness();
    
    // 打印总结
    print_summary();
    
    return 0;
}