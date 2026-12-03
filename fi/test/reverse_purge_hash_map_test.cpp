/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#include <catch2/catch.hpp>
#include <vector>

#include <reverse_purge_hash_map.hpp>

namespace datasketches {

namespace {

// std::hash differs between standard libraries; this matches Java's slots for small Long keys.
struct identity_hash {
  size_t operator()(int64_t v) const { return static_cast<size_t>(v); }
};

} /* namespace */

TEST_CASE("reverse purge hash map: empty", "[frequent_items_sketch]") {
  reverse_purge_hash_map<int> map(3, 3, std::equal_to<int>(), std::allocator<int>());
  REQUIRE(map.get_num_active() == 0);
  REQUIRE(map.get_lg_cur_size() == 3);  // static_cast<uint8_t>(3)
}

TEST_CASE("reverse purge hash map: one item", "[frequent_items_sketch]") {
  reverse_purge_hash_map<int> map(3, 3, std::equal_to<int>(), std::allocator<int>());
  map.adjust_or_insert(1, 1);
  REQUIRE(map.get_num_active() == 1);
  REQUIRE(map.get(1) == 1);
}

TEST_CASE("reverse purge hash map: iterator", "[frequent_items_sketch]") {
  reverse_purge_hash_map<int> map(3, 4, std::equal_to<int>(), std::allocator<int>());
  for (int i = 0; i < 11; i++) map.adjust_or_insert(i, 1); // this should fit with no purge
  uint64_t sum = 0;
  for (auto it: map) sum += it.second;
  REQUIRE(sum == 11);
}

TEST_CASE("reverse purge hash map: iterator starts at slot 0 when slot 0 is empty", "[frequent_items_sketch]") {
  // keys 1, 2, 3, 4 land in slots 4, 7, 6, 5, so slot 0 is empty
  reverse_purge_hash_map<int64_t, uint64_t, identity_hash> map(3, 3, std::equal_to<int64_t>(), std::allocator<int64_t>());
  for (int64_t key = 1; key <= 4; key++) map.adjust_or_insert(key, 1);
  std::vector<int64_t> keys;
  for (auto it: map) keys.push_back(it.first);
  REQUIRE(keys == std::vector<int64_t>({4, 2, 1, 3})); // same order as datasketches-java
}

TEST_CASE("reverse purge hash map: iterator walks by stride from slot 0 when slot 0 is occupied", "[frequent_items_sketch]") {
  // key 30 lands in slot 0; keys 1, 2, 3 land in slots 4, 7, 6
  reverse_purge_hash_map<int64_t, uint64_t, identity_hash> map(3, 3, std::equal_to<int64_t>(), std::allocator<int64_t>());
  for (int64_t key: {30, 1, 2, 3}) map.adjust_or_insert(key, 1);
  std::vector<int64_t> keys;
  for (auto it: map) keys.push_back(it.first);
  REQUIRE(keys == std::vector<int64_t>({30, 2, 1, 3})); // same order as datasketches-java
}

TEST_CASE("reverse purge hash map: begin equals end when the map is empty", "[frequent_items_sketch]") {
  reverse_purge_hash_map<int64_t, uint64_t, identity_hash> map(3, 3, std::equal_to<int64_t>(), std::allocator<int64_t>());
  REQUIRE(map.begin() == map.end());
}

} /* namespace datasketches */
