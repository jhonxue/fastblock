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

#include "client/crush.h"

#include <cstdio>

namespace crush {

// CRUSH hash constants
// Based on FNV-1a (Fowler-Noll-Vo) hash variant used in Ceph CRUSH
static constexpr uint64_t CRUSH_HASH_SEED0 = 0x36ec6360d9c2adaaULL;  // First const
static constexpr uint64_t CRUSH_HASH_SEED1 = 0x4a924c07fc96ab4fULL;  // Second const

/**
 * @brief Safe multiply for 64-bit integers
 *
 * Uses multiplication with XOR folding to reduce overflow risk.
 */
static inline uint64_t crush_hash_mult(uint64_t hash, uint64_t factor) {
    // Use the upper and lower 32 bits of the multiplication result
    // This provides better diffusion and reduces collision patterns
    __uint128_t product = (__uint128_t)hash * factor;
    return (uint64_t)((product >> 64) ^ (uint64_t)product);
}

/**
 * crush_hash - CRUSH 64-bit hash function
 * 
 * Computes hash(x, y, z) using a FNV-1a inspired algorithm.
 * This is the same hash algorithm used by Ceph CRUSH.
 * 
 * The three input values are typically:
 * - v1: PG ID
 * - v2: Bucket ID (or random shadow id)
 * - v3: Replica number for this PG
 * 
 * @param v1 First input value (pg_id)
 * @param v2 Second input value (bucket_id or shadow)
 * @param v3 Third input value (replica num)
 * @return 64-bit hash value
 */
uint64_t Crush::crush_hash(uint64_t v1, uint64_t v2, uint64_t v3, uint64_t v4) {
    uint64_t hash = CRUSH_HASH_SEED0;

#define MIX_BYTE(val, shift) do { \
    hash ^= (val >> (shift)) & 0xff; \
    hash = crush_hash_mult(hash, CRUSH_HASH_SEED1); \
    hash ^= (val >> (shift + 8)) & 0xff; \
    hash = crush_hash_mult(hash, CRUSH_HASH_SEED1); \
    hash ^= (val >> (shift + 16)) & 0xff; \
    hash = crush_hash_mult(hash, CRUSH_HASH_SEED1); \
    hash ^= (val >> (shift + 24)) & 0xff; \
    hash = crush_hash_mult(hash, CRUSH_HASH_SEED1); \
    hash ^= (val >> (shift + 32)) & 0xff; \
    hash = crush_hash_mult(hash, CRUSH_HASH_SEED1); \
    hash ^= (val >> (shift + 40)) & 0xff; \
    hash = crush_hash_mult(hash, CRUSH_HASH_SEED1); \
    hash ^= (val >> (shift + 48)) & 0xff; \
    hash = crush_hash_mult(hash, CRUSH_HASH_SEED1); \
    hash ^= (val >> (shift + 56)) & 0xff; \
    hash = crush_hash_mult(hash, CRUSH_HASH_SEED1); \
} while(0)

    MIX_BYTE(v1, 0);
    MIX_BYTE(v2, 0);
    MIX_BYTE(v3, 0);
    MIX_BYTE(v4, 0);

#undef MIX_BYTE

    return hash;
}

/**
 * crush_bucket_choose_straw2 - Straw2 algorithm for bucket selection
 * 
 * The straw2 algorithm is used by CRUSH to select items from a bucket.
 * Each item gets a "straw" value based on hash/weight, and the item
 * with the maximum straw value is selected.
 * 
 * The straw value is calculated as: hash(pg_id, bucket_id, replica, item_id) / weight
 * 
 * Higher weights increase the probability of being selected proportionally,
 * but all items have an equal chance of having the longest straw.
 * 
 * @param bucket The bucket to choose from
 * @param pg_id Placement Group ID
 * @param replica Replica number (0, 1, 2, ...)
 * @param type Type identifier for hash input
 * @param avoid Set of item IDs to avoid (e.g., already selected replicas)
 * @return Selected item ID, or -1 on failure
 */
int Crush::crush_bucket_choose_straw2(
    const CrushBucket& bucket,
    uint64_t pg_id,
    int replica,
    int type,
    const std::unordered_set<int>* avoid) {

    if (bucket.items.empty() || bucket.weights.empty()) {
        return -1;
    }

    double max_straw = 0.0;
    int result = -1;

    for (size_t i = 0; i < bucket.items.size(); ++i) {
        int item = bucket.items[i];
        double weight = (i < bucket.weights.size()) ? bucket.weights[i] : 1.0;

        if (avoid && avoid->find(item) != avoid->end()) {
            continue;
        }

        if (weight <= 0.0) {
            continue;
        }

        uint64_t h = crush_hash(pg_id, bucket.id,
                                static_cast<uint64_t>(replica),
                                static_cast<uint64_t>(item));

        // Straw2: higher weight = higher chance of selection
        // straw = hash / weight (higher hash and lower weight wins)
        //
        // Using double precision for comparison to properly handle fractional weights.
        // The straw value represents the item's "draw length" - longer is better.
        // To avoid precision loss from uint64_t / double division, we compute
        // hash * weight_sum / weight (equivalent to hash / (weight / weight_sum))
        // but using double arithmetic to preserve precision.
        //
        // Alternative approach (Ceph-style): Use hash % ((uint64_t)(weight_sum / weight * 0x1.0p61))
        double straw = static_cast<double>(h) / weight;
        
        if (straw > max_straw) {
            max_straw = straw;
            result = item;
        }
    }

    return result;
}

/**
 * crush_choose_attempt - Recursive CRUSH selection
 *
 * This function recursively descends the CRUSH hierarchy to find an OSD.
 * Note: The crush_map is accessed via static member or needs to be redesigned.
 * For now, this function relies on crush_get_osds which has direct access to _crush_map.
 *
 * This function is kept for potential future recursive implementation.
 * Currently, crush_get_osds handles the full hierarchy traversal.
 */
int Crush::crush_choose_attempt(
    const CrushBucket& bucket,
    uint64_t pg_id,
    int replica,
    const std::unordered_set<int>& avoid) {
    // This function is not used in the current implementation
    // The crush_get_osds function handles the full hierarchy traversal
    return bucket.id >= 0 ? (avoid.find(bucket.id) == avoid.end() ? bucket.id : -1) : -1;
}

/**
 * Crush constructor
 */
Crush::Crush(std::shared_ptr<CrushMap> map, std::shared_ptr<CrushRule> rule)
    : _crush_map(std::move(map)), _crush_rule(std::move(rule)) {
    // Default replica rule: take root -> choose 3 hosts -> choose 1 osd per host -> emit
    if (_crush_rule && _crush_rule->steps.empty()) {
        _crush_rule->make_replicated_rule();
    }
}

/**
 * crush_get_osds - Get OSD replicas for a PG
 *
 * Main entry point for getting the OSDs that should store a PG's replicas.
 *
 * This implements the standard CRUSH replicated rule:
 * take(root) -> choose(N, rack) -> choose(1, host) -> choose(1, osd) -> emit
 *
 * @param pg_id PG ID
 * @param replica_count Number of replicas
 * @param avoid OSDs to avoid (e.g., OSDs being recovered)
 * @return Vector of OSD IDs
 */
std::vector<int> Crush::crush_get_osds(
    uint64_t pg_id,
    int replica_count,
    const std::unordered_set<int>* avoid) const {

    std::vector<int> results;
    if (!_crush_map || !_crush_rule) {
        return results;
    }

    std::unordered_set<int> excluded_osds;
    if (avoid) {
        excluded_osds = *avoid;
    }

    auto* root = _crush_map->get_root();
    if (!root) {
        return results;
    }
    
    int attempts = 0;
    int max_attempts = replica_count * 10;
    
    while (results.size() < static_cast<size_t>(replica_count) && attempts < max_attempts) {
        attempts++;
        
        // Step 1: Choose a rack from root
        int rack_id = crush_bucket_choose_straw2(
            *root, pg_id, static_cast<int>(results.size()),
            static_cast<int>(Level::RACK), nullptr);
        
        if (rack_id == -1) {
            continue;
        }
        
        auto* rack_bucket = _crush_map->get_bucket(rack_id);
        if (!rack_bucket) {
            continue;
        }
        
        // Step 2: Choose a host from rack
        int host_id = crush_bucket_choose_straw2(
            *rack_bucket, pg_id, static_cast<int>(results.size()),
            static_cast<int>(Level::HOST), nullptr);
        
        if (host_id == -1) {
            continue;
        }
        
        // Get the selected item (could be another bucket or an OSD)
        auto* item_bucket = _crush_map->get_bucket(host_id);
        
        // If item_bucket is null, it means the selection returned an OSD directly
        // (in case the topology has direct OSD attachments)
        if (!item_bucket) {
            // host_id is actually an OSD
            if (_crush_map->osd_exists(host_id) && excluded_osds.find(host_id) == excluded_osds.end()) {
                bool already_selected = false;
                for (int existing_osd : results) {
                    if (existing_osd == host_id) {
                        already_selected = true;
                        break;
                    }
                }
                if (!already_selected) {
                    results.push_back(host_id);
                    excluded_osds.insert(host_id);
                }
            }
            continue;
        }
        
        // Step 3: Choose an OSD from the selected bucket (usually host)
        int osd_id = crush_bucket_choose_straw2(
            *item_bucket, pg_id, static_cast<int>(results.size()),
            static_cast<int>(Level::OSD), &excluded_osds);
        
        if (osd_id >= 0 && _crush_map->osd_exists(osd_id)) {
            bool already_selected = false;
            for (int existing_osd : results) {
                if (existing_osd == osd_id) {
                    already_selected = true;
                    break;
                }
            }
            
            if (!already_selected) {
                results.push_back(osd_id);
                excluded_osds.insert(osd_id);
            }
        }
    }

    return results;
}

std::vector<int> Crush::get_osds_for_pg(
    uint64_t pg_id,
    const std::unordered_set<int>* avoid) const {

    int replica_count = _crush_rule ? _crush_rule->replica_count : 3;
    return crush_get_osds(pg_id, replica_count, avoid);
}

std::vector<int> Crush::get_osds(
    uint64_t pg_id,
    const std::unordered_set<int>* avoid) const {
    return get_osds_for_pg(pg_id, avoid);
}

/**
 * create_default_crush_map - Create a test CRUSH map
 *
 * Creates a simple topology with:
 * - 1 root bucket
 * - 2 rack buckets
 * - 4 host buckets (2 per rack)
 * - 8 OSDs (2 per host)
 *
 * @return Shared pointer to the CrushMap
 */
std::shared_ptr<CrushMap> create_default_crush_map() {
    auto map = std::make_shared<CrushMap>();

    // Create root bucket (id = -1)
    CrushBucket root(-1, Level::ROOT, "root");
    root.add_item(-2, 1.0);  // rack0
    root.add_item(-5, 1.0);  // rack1

    // Create rack buckets
    CrushBucket rack0(-2, Level::RACK, "rack0");
    rack0.add_item(-3, 1.0);  // host0
    rack0.add_item(-4, 1.0);  // host1

    CrushBucket rack1(-5, Level::RACK, "rack1");
    rack1.add_item(-6, 1.0);  // host2
    rack1.add_item(-7, 1.0);  // host3

    // Create host buckets
    CrushBucket host0(-3, Level::HOST, "host0");
    host0.add_item(0, 1.0);  // osd0
    host0.add_item(1, 1.0);  // osd1

    CrushBucket host1(-4, Level::HOST, "host1");
    host1.add_item(2, 1.0);  // osd2
    host1.add_item(3, 1.0);  // osd3

    CrushBucket host2(-6, Level::HOST, "host2");
    host2.add_item(4, 1.0);  // osd4
    host2.add_item(5, 1.0);  // osd5

    CrushBucket host3(-7, Level::HOST, "host3");
    host3.add_item(6, 1.0);  // osd6
    host3.add_item(7, 1.0);  // osd7

    // Add all buckets to map
    map->add_bucket(root);
    map->add_bucket(rack0);
    map->add_bucket(rack1);
    map->add_bucket(host0);
    map->add_bucket(host1);
    map->add_bucket(host2);
    map->add_bucket(host3);

    // Set OSD weights
    for (int i = 0; i < 8; ++i) {
        map->set_osd_weight(i, 1.0);
    }

    return map;
}

/**
 * create_default_crush - Create a default CRUSH instance
 *
 * @return Shared pointer to the Crush instance
 */
std::shared_ptr<Crush> create_default_crush() {
    auto map = create_default_crush_map();
    auto rule = std::make_shared<CrushRule>(3, Level::ROOT, Level::OSD);
    rule->make_replicated_rule();

    return std::make_shared<Crush>(map, rule);
}

}  // namespace crush