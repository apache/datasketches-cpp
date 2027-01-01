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
#include <algorithm>
#include <cstring>
#include <string>
#include <sstream>
#include <fstream>
#include <stdexcept>
#include <utility>
#include <vector>

#include "frequent_items_sketch.hpp"
#include <undersized_serde.hpp>

namespace datasketches {

TEST_CASE("frequent items: invalid k", "[frequent_items_sketch]") {
  REQUIRE_THROWS_AS(frequent_items_sketch<int>(2), std::invalid_argument);
}

TEST_CASE("frequent items: empty", "[frequent_items_sketch]") {
  frequent_items_sketch<int> sketch(3);
  REQUIRE(sketch.is_empty());
  REQUIRE(sketch.get_num_active_items() == 0);
  REQUIRE(sketch.get_total_weight() == 0);
}

TEST_CASE("frequent items: one item", "[frequent_items_sketch]") {
  frequent_items_sketch<std::string> sketch(3);
  sketch.update("a");
  REQUIRE_FALSE(sketch.is_empty());
  REQUIRE(sketch.get_num_active_items() == 1);
  REQUIRE(sketch.get_total_weight() == 1);
  REQUIRE(sketch.get_estimate("a") == 1);
  REQUIRE(sketch.get_lower_bound("a") == 1);
  REQUIRE(sketch.get_upper_bound("a") == 1);
}

TEST_CASE("frequent items: several items, no resize, no purge", "[frequent_items_sketch]") {
  frequent_items_sketch<std::string> sketch(3);
  sketch.update("a");
  sketch.update("b");
  sketch.update("c");
  sketch.update("d");
  sketch.update("b");
  sketch.update("c");
  sketch.update("b");
  REQUIRE_FALSE(sketch.is_empty());
  REQUIRE(sketch.get_total_weight() == 7);
  REQUIRE(sketch.get_num_active_items() == 4);
  REQUIRE(sketch.get_estimate("a") == 1);
  REQUIRE(sketch.get_estimate("b") == 3);
  REQUIRE(sketch.get_estimate("c") == 2);
  REQUIRE(sketch.get_estimate("d") == 1);
  REQUIRE(sketch.get_maximum_error() == 0);
}

TEST_CASE("frequent items: several items, with resize, no purge", "[frequent_items_sketch]") {
  frequent_items_sketch<std::string> sketch(4);
  sketch.update("a");
  sketch.update("b");
  sketch.update("c");
  sketch.update("d");
  sketch.update("b");
  sketch.update("c");
  sketch.update("b");
  sketch.update("e");
  sketch.update("f");
  sketch.update("g");
  sketch.update("h");
  sketch.update("i");
  sketch.update("j");
  sketch.update("k");
  sketch.update("l");
  REQUIRE_FALSE(sketch.is_empty());
  REQUIRE(sketch.get_total_weight() == 15);
  REQUIRE(sketch.get_num_active_items() == 12);
  REQUIRE(sketch.get_estimate("a") == 1);
  REQUIRE(sketch.get_estimate("b") == 3);
  REQUIRE(sketch.get_estimate("c") == 2);
  REQUIRE(sketch.get_estimate("d") == 1);
  REQUIRE(sketch.get_maximum_error() == 0);
}

TEST_CASE("frequent items: estimation mode", "[frequent_items_sketch]") {
  frequent_items_sketch<int> sketch(3);
  sketch.update(1, 10);
  sketch.update(2);
  sketch.update(3);
  sketch.update(4);
  sketch.update(5);
  sketch.update(6);
  sketch.update(7, 15);
  sketch.update(8);
  sketch.update(9);
  sketch.update(10);
  sketch.update(11);
  sketch.update(12);
  REQUIRE(sketch.get_maximum_error() > 0); // estimation mode

  REQUIRE_FALSE(sketch.is_empty());
  REQUIRE(sketch.get_total_weight() == 35);
  
  auto items = sketch.get_frequent_items(frequent_items_error_type::NO_FALSE_POSITIVES);
  REQUIRE(items.size() == 2); // only 2 items (1 and 7) should have counts more than 1
  REQUIRE(items[0].get_item() == 7);
  REQUIRE(items[0].get_estimate() == 15);
  REQUIRE(items[1].get_item() == 1);
  REQUIRE(items[1].get_estimate() == 10);

  items = sketch.get_frequent_items(frequent_items_error_type::NO_FALSE_NEGATIVES);
  REQUIRE(2 <= items.size()); // at least 2 items
  REQUIRE(12 >= items.size()); // but not more than 12 items
}

TEST_CASE("frequent items: threshold below the maximum error is raised to it", "[frequent_items_sketch]") {
  struct identity_hash {
    size_t operator()(int64_t v) const { return static_cast<size_t>(v); }
  };
  frequent_items_sketch<int64_t, uint64_t, identity_hash> sketch(3);
  for (int64_t i = 1; i <= 8; ++i) sketch.update(i);
  REQUIRE(sketch.get_maximum_error() == 1); // capacity is 6, so the 7th distinct item purges every count of 1

  // threshold 0 is raised to 1, so item 8 (lower bound 1) is not returned
  auto items = sketch.get_frequent_items(frequent_items_error_type::NO_FALSE_POSITIVES, 0);
  REQUIRE(items.empty());
  REQUIRE(sketch.get_frequent_items(frequent_items_error_type::NO_FALSE_POSITIVES).empty());

  items = sketch.get_frequent_items(frequent_items_error_type::NO_FALSE_NEGATIVES, 0);
  REQUIRE(items.size() == 1);
  REQUIRE(items[0].get_item() == 8);

  // thresholds at or above the maximum error are used as given
  sketch.update(8); // item 8 now has lower bound 2
  REQUIRE(sketch.get_frequent_items(frequent_items_error_type::NO_FALSE_POSITIVES, 1).size() == 1);
  REQUIRE(sketch.get_frequent_items(frequent_items_error_type::NO_FALSE_POSITIVES, 2).empty());
  REQUIRE(sketch.get_frequent_items(frequent_items_error_type::NO_FALSE_NEGATIVES, 2).size() == 1);
  REQUIRE(sketch.get_frequent_items(frequent_items_error_type::NO_FALSE_NEGATIVES, 3).empty());

  // any threshold below the maximum error is raised, not only 0
  frequent_items_sketch<int64_t, uint64_t, identity_hash> sketch2(3);
  for (int64_t i = 1; i <= 8; ++i) sketch2.update(i, 2);
  REQUIRE(sketch2.get_maximum_error() == 2);
  REQUIRE(sketch2.get_frequent_items(frequent_items_error_type::NO_FALSE_POSITIVES, 1).empty());
}

TEST_CASE("frequent items: purge clearing all counters is not empty", "[frequent_items_sketch]") {
  // lg_k=8 -> capacity 192; the 193rd distinct item triggers a purge whose
  // median (1) wipes every counter. The sketch still holds observations:
  // offset=1, total_weight=193. It must not be considered empty, and must
  // survive serialization and merge without losing weight or error.
  frequent_items_sketch<uint64_t> sketch(8);
  for (uint64_t i = 0; i < 193; ++i) sketch.update(i);

  REQUIRE(sketch.get_num_active_items() == 0); // purge wiped all counters
  REQUIRE_FALSE(sketch.is_empty());
  REQUIRE(sketch.get_total_weight() == 193);
  REQUIRE(sketch.get_maximum_error() == 1);

  auto bytes = sketch.serialize();
  auto sketch2 = frequent_items_sketch<uint64_t>::deserialize(bytes.data(), bytes.size());
  REQUIRE_FALSE(sketch2.is_empty());
  REQUIRE(sketch2.get_total_weight() == 193);
  REQUIRE(sketch2.get_maximum_error() == 1);

  frequent_items_sketch<uint64_t> sketch3(8);
  sketch3.update(999999);
  sketch3.merge(sketch);
  REQUIRE(sketch3.get_total_weight() == 194);
  REQUIRE(sketch3.get_maximum_error() == 1);
}

TEST_CASE("frequent items: purge clearing all counters serialized form", "[frequent_items_sketch]") {
  frequent_items_sketch<uint64_t> sketch(8);
  for (uint64_t i = 0; i < 193; ++i) sketch.update(i);
  REQUIRE(sketch.get_num_active_items() == 0);

  // full preamble with no items
  auto bytes = sketch.serialize();
  REQUIRE(bytes.size() == 32);
  REQUIRE(bytes[0] == 4); // preamble longs
  REQUIRE(bytes[5] == 0); // flags

  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  sketch.serialize(s);
  auto sketch2 = frequent_items_sketch<uint64_t>::deserialize(s);
  REQUIRE_FALSE(sketch2.is_empty());
  REQUIRE(sketch2.get_num_active_items() == 0);
  REQUIRE(sketch2.get_total_weight() == 193);
  REQUIRE(sketch2.get_maximum_error() == 1);
}

namespace {
// Same as Java's Long.hashCode for values in [0, 2^31), so slots match Java.
struct identity_hash {
  size_t operator()(int64_t v) const { return static_cast<size_t>(v); }
};
}

TEST_CASE("frequent items: purge median samples at most the capacity, as java", "[frequent_items_sketch]") {
  // Java takes the median of 6 counters (the capacity).
  frequent_items_sketch<int64_t, int64_t, identity_hash> sketch(3);
  sketch.update(1, 10);
  sketch.update(2, 1);
  sketch.update(3, 20);
  sketch.update(4, 30);
  sketch.update(5, 40);
  sketch.update(6, 50);
  sketch.update(7, 60);
  REQUIRE(sketch.get_maximum_error() == 40);
  REQUIRE(sketch.get_num_active_items() == 2);
  auto items = sketch.get_frequent_items(frequent_items_error_type::NO_FALSE_NEGATIVES, 0);
  REQUIRE(items.size() == 2);
  REQUIRE(items[0].get_item() == 7);
  REQUIRE(items[0].get_estimate() == 60);
  REQUIRE(items[1].get_item() == 6);
  REQUIRE(items[1].get_estimate() == 50);
}

TEST_CASE("frequent items: purge median over exactly the capacity counts, as java", "[frequent_items_sketch]") {
  // Item 3 is large, so a sample of 5 or 7 counts gives a different offset than 6.
  frequent_items_sketch<int64_t, int64_t, identity_hash> sketch(3);
  sketch.update(1, 10);
  sketch.update(2, 1);
  sketch.update(3, 100);
  sketch.update(4, 30);
  sketch.update(5, 40);
  sketch.update(6, 50);
  sketch.update(7, 60);
  REQUIRE(sketch.get_maximum_error() == 50);
  REQUIRE(sketch.get_num_active_items() == 2);
  REQUIRE(sketch.get_estimate(3) == 100);
  REQUIRE(sketch.get_estimate(7) == 60);
}

TEST_CASE("frequent items: purge at 2048 slots samples 1024 counts", "[frequent_items_sketch]") {
  // Many distinct weights, so the median depends on the sample size. Values from datasketches-java 028462110.
  frequent_items_sketch<int64_t, int64_t, identity_hash> sketch(11);
  for (int64_t i = 1; i <= 1537; ++i) {
    sketch.update(i, static_cast<int64_t>((fmix64(i) >> 20) % 1000) + 1);
  }
  REQUIRE(sketch.get_maximum_error() == 517);
  REQUIRE(sketch.get_num_active_items() == 758);
  REQUIRE(sketch.get_total_weight() == 784431);
}

namespace {
using tie_sketch = frequent_items_sketch<int64_t, uint64_t, identity_hash>;

std::vector<int64_t> items_of(const tie_sketch::vector_row& rows) {
  std::vector<int64_t> items;
  for (const auto& row: rows) items.push_back(row.get_item());
  return items;
}

std::vector<int64_t> to_string_items(const tie_sketch& sketch) {
  std::istringstream is(sketch.to_string(true));
  std::string line;
  while (std::getline(is, line) && line != "   item, estimate, lower bound, upper bound") {}
  std::vector<int64_t> items;
  while (std::getline(is, line) && line != "### End items") items.push_back(std::stoll(line));
  return items;
}

// (item, weight) updates or (item, estimate) rows
using item_values = std::vector<std::pair<int64_t, uint64_t>>;

item_values rows_of(const tie_sketch::vector_row& rows) {
  item_values values;
  for (const auto& row: rows) values.emplace_back(row.get_item(), row.get_estimate());
  return values;
}

void append(item_values& rows, uint64_t estimate, std::initializer_list<int64_t> items) {
  for (int64_t item: items) rows.emplace_back(item, estimate);
}

void update_all(tie_sketch& sketch, const item_values& updates) {
  for (const auto& u: updates) sketch.update(u.first, u.second);
}

// The rows of a map with the same updates as the sketch, in map order, filtered by err_type at the
// maximum error, sorted by std::stable_sort
std::vector<int64_t> expected_items(uint8_t lg_max_map_size, const item_values& updates,
    frequent_items_error_type err_type) {
  reverse_purge_hash_map<int64_t, uint64_t, identity_hash> map(tie_sketch::LG_MIN_MAP_SIZE, lg_max_map_size,
      std::equal_to<int64_t>(), std::allocator<int64_t>());
  uint64_t offset = 0;
  for (const auto& u: updates) offset += map.adjust_or_insert(u.first, u.second);
  tie_sketch::vector_row rows;
  for (auto it: map) {
    if (err_type == frequent_items_error_type::NO_FALSE_NEGATIVES || it.second > offset) {
      rows.push_back(tie_sketch::row(&it.first, it.second, offset));
    }
  }
  std::stable_sort(rows.begin(), rows.end(), [](tie_sketch::row a, tie_sketch::row b) {
    return a.get_estimate() > b.get_estimate();
  });
  return items_of(rows);
}
}

TEST_CASE("frequent items: rows with equal estimates are in the java order", "[frequent_items_sketch]") {
  tie_sketch sketch(6);
  for (int64_t i = 1; i <= 40; ++i) sketch.update(i, 1 + i % 3);
  // datasketches-java dc2a6b4a, FrequentItemsSketch.getFrequentItems
  const std::vector<int64_t> expected {
    2, 5, 14, 35, 17, 29, 23, 11, 8, 26, 20, 38, 32, // estimate 3
    16, 34, 4, 25, 37, 28, 40, 10, 31, 7, 13, 1, 22, 19, // estimate 2
    3, 15, 30, 6, 33, 21, 36, 9, 39, 18, 12, 24, 27 // estimate 1
  };
  REQUIRE(items_of(sketch.get_frequent_items(frequent_items_error_type::NO_FALSE_NEGATIVES, 0)) == expected);
  REQUIRE(items_of(sketch.get_frequent_items(frequent_items_error_type::NO_FALSE_NEGATIVES)) == expected);
  REQUIRE(to_string_items(sketch) == expected);

  // after purges, from the same Java version: 40 heavy items with 3 tied weights, and light items
  // that NO_FALSE_POSITIVES drops
  tie_sketch purged(7);
  for (int64_t i = 1; i <= 40; ++i) purged.update(i, 100 + i % 3);
  for (int64_t i = 41; i <= 240; ++i) purged.update(i, 1);
  REQUIRE(purged.get_maximum_error() == 3);
  item_values expected_rows;
  append(expected_rows, 102, {38, 14, 29, 26, 35, 20, 23, 8, 2, 17, 32, 5, 11});
  append(expected_rows, 101, {31, 28, 25, 1, 19, 22, 4, 13, 40, 7, 37, 16, 10, 34});
  append(expected_rows, 100, {39, 18, 9, 6, 12, 33, 15, 21, 30, 3, 27, 36, 24});
  REQUIRE(rows_of(purged.get_frequent_items(frequent_items_error_type::NO_FALSE_POSITIVES)) == expected_rows);
  append(expected_rows, 4, {231, 233, 229, 226, 236, 217, 214, 216, 235, 212, 215, 230, 213, 218, 240, 238, 225,
      234, 219, 227, 239, 222, 228, 223, 224, 232, 221, 237, 220});
  REQUIRE(rows_of(purged.get_frequent_items(frequent_items_error_type::NO_FALSE_NEGATIVES)) == expected_rows);
}

TEST_CASE("frequent items: the stable sort gives the std::stable_sort order", "[frequent_items_sketch]") {
  for (int64_t n: {0, 1, 2, 32, 33, 64, 65, 100, 1000, 3072}) {
    // all weights equal, three weights, distinct weights
    for (int64_t m: {int64_t(1), int64_t(3), n + 1}) {
      item_values updates;
      for (int64_t i = 1; i <= n; ++i) updates.emplace_back(i, 1 + i % m);
      tie_sketch sketch(12);
      update_all(sketch, updates);
      REQUIRE(sketch.get_maximum_error() == 0);
      REQUIRE(items_of(sketch.get_frequent_items(frequent_items_error_type::NO_FALSE_NEGATIVES, 0)) ==
          expected_items(12, updates, frequent_items_error_type::NO_FALSE_NEGATIVES));
    }
  }
  // purges keep 40 heavy items with 3 tied weights, and NO_FALSE_POSITIVES drops the light ones
  item_values updates;
  for (int64_t i = 1; i <= 40; ++i) updates.emplace_back(i, 100 + i % 3);
  for (int64_t i = 41; i <= 240; ++i) updates.emplace_back(i, 1);
  tie_sketch sketch(7);
  update_all(sketch, updates);
  REQUIRE(sketch.get_maximum_error() > 0);
  const auto items = items_of(sketch.get_frequent_items(frequent_items_error_type::NO_FALSE_POSITIVES));
  REQUIRE(items.size() == 40);
  REQUIRE(items == expected_items(7, updates, frequent_items_error_type::NO_FALSE_POSITIVES));
}

TEST_CASE("frequent items: reset", "[frequent_items_sketch]") {
  frequent_items_sketch<uint64_t> sketch(8);
  for (uint64_t i = 0; i < 1000; ++i) sketch.update(i % 300, i % 7 + 1);
  REQUIRE_FALSE(sketch.is_empty());
  REQUIRE(sketch.get_maximum_error() > 0);
  const double epsilon = sketch.get_epsilon();

  sketch.reset();
  REQUIRE(sketch.is_empty());
  REQUIRE(sketch.get_num_active_items() == 0);
  REQUIRE(sketch.get_total_weight() == 0);
  REQUIRE(sketch.get_maximum_error() == 0);
  REQUIRE(sketch.get_epsilon() == epsilon); // max map size retained
  REQUIRE(sketch.get_serialized_size_bytes() == 8);

  // same behavior as a newly constructed sketch
  frequent_items_sketch<uint64_t> fresh(8);
  for (uint64_t i = 0; i < 193; ++i) {
    sketch.update(i);
    fresh.update(i);
  }
  REQUIRE(sketch.serialize() == fresh.serialize());
}

TEST_CASE("frequent items: empty image with either legacy empty flag", "[frequent_items_sketch]") {
  frequent_items_sketch<uint64_t> sketch(8);
  auto bytes = sketch.serialize();
  REQUIRE(bytes.size() == 8);
  REQUIRE(bytes[5] == 5); // both empty bits written
  for (uint8_t flags: {1, 4, 5}) {
    bytes[5] = flags;
    auto sketch2 = frequent_items_sketch<uint64_t>::deserialize(bytes.data(), bytes.size());
    REQUIRE(sketch2.is_empty());
  }
}

TEST_CASE("frequent items: corrupt preamble", "[frequent_items_sketch]") {
  frequent_items_sketch<uint64_t> empty_sketch(8);
  frequent_items_sketch<uint64_t> sketch(8);
  sketch.update(1);

  SECTION("invalid preamble longs") {
    auto bytes = sketch.serialize();
    bytes[0] = 2;
    REQUIRE_THROWS_AS(frequent_items_sketch<uint64_t>::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
  }
  SECTION("empty preamble longs, not empty flag") {
    auto bytes = empty_sketch.serialize();
    bytes[5] = 0;
    REQUIRE_THROWS_AS(frequent_items_sketch<uint64_t>::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
  }
  SECTION("full preamble longs, empty flag") {
    auto bytes = sketch.serialize();
    bytes[5] = 5;
    REQUIRE_THROWS_AS(frequent_items_sketch<uint64_t>::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
  }
  SECTION("full preamble longs, zero total weight, bytes") {
    auto bytes = sketch.serialize();
    for (size_t i = 16; i < 24; ++i) bytes[i] = 0;
    REQUIRE_THROWS_AS(frequent_items_sketch<uint64_t>::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
  }
  SECTION("full preamble longs, zero total weight, stream") {
    auto bytes = sketch.serialize();
    for (size_t i = 16; i < 24; ++i) bytes[i] = 0;
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    s.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    REQUIRE_THROWS_AS(frequent_items_sketch<uint64_t>::deserialize(s), std::invalid_argument);
  }
}

TEST_CASE("frequent items: merge exact mode", "[frequent_items_sketch]") {
  frequent_items_sketch<int> sketch1(3);
  sketch1.update(1);
  sketch1.update(2);
  sketch1.update(3);
  sketch1.update(4);

  frequent_items_sketch<int> sketch2(3);
  sketch1.update(2);
  sketch1.update(3);
  sketch1.update(2);

  sketch1.merge(sketch2);
  REQUIRE_FALSE(sketch1.is_empty());
  REQUIRE(sketch1.get_total_weight() == 7);
  REQUIRE(sketch1.get_num_active_items() == 4);
  REQUIRE(sketch1.get_estimate(1) == 1);
  REQUIRE(sketch1.get_estimate(2) == 3);
  REQUIRE(sketch1.get_estimate(3) == 2);
  REQUIRE(sketch1.get_estimate(4) == 1);
  REQUIRE(sketch1.get_maximum_error() == 0);
}

TEST_CASE("frequent items: merge estimation mode", "[frequent_items_sketch]") {
  frequent_items_sketch<int> sketch1(4);
  sketch1.update(1, 9); // to make sure it survives the purge
  sketch1.update(2);
  sketch1.update(3);
  sketch1.update(4);
  sketch1.update(5);
  sketch1.update(6);
  sketch1.update(7);
  sketch1.update(8);
  sketch1.update(9);
  sketch1.update(10);
  sketch1.update(11);
  sketch1.update(12);
  sketch1.update(13);
  sketch1.update(14);
  REQUIRE(sketch1.get_maximum_error() > 0); // estimation mode

  frequent_items_sketch<int> sketch2(4);
  sketch2.update(8);
  sketch2.update(9);
  sketch2.update(10);
  sketch2.update(11);
  sketch2.update(12);
  sketch2.update(13);
  sketch2.update(14);
  sketch2.update(15);
  sketch2.update(16);
  sketch2.update(17);
  sketch2.update(18);
  sketch2.update(19);
  sketch2.update(20);
  sketch2.update(21, 11); // to make sure it survives the purge
  REQUIRE(sketch2.get_maximum_error() > 0); // estimation mode

  sketch1.merge(sketch2);
  REQUIRE_FALSE(sketch1.is_empty());
  REQUIRE(sketch1.get_total_weight() == 46);
  REQUIRE(2 <= sketch1.get_num_active_items());

  auto items = sketch1.get_frequent_items(frequent_items_error_type::NO_FALSE_POSITIVES, 2);
  REQUIRE(items.size() == 2); // only 2 items (1 and 21) should be above threshold
  REQUIRE(items[0].get_item() == 21);
  REQUIRE(11 <= items[0].get_estimate()); // always overestimated
  REQUIRE(items[1].get_item() == 1);
  REQUIRE(9 <= items[1].get_estimate()); // always overestimated
}

TEST_CASE("frequent items: merge with purge and empty slot 0 in other sketch matches java", "[frequent_items_sketch]") {
  // merge walks sketch2 with begin(); slot 0 of sketch2 is empty
  frequent_items_sketch<int64_t, uint64_t, identity_hash> sketch1(3);
  sketch1.update(40, 6);
  sketch1.update(15, 3);
  sketch1.update(28, 6);
  sketch1.update(33, 7);

  frequent_items_sketch<int64_t, uint64_t, identity_hash> sketch2(3);
  sketch2.update(26, 9);
  sketch2.update(13, 6);
  sketch2.update(34, 7);
  sketch2.update(24, 6);

  sketch1.merge(sketch2);
  // expected values from datasketches-java 028462110, FrequentItemsSketch.merge
  REQUIRE(sketch1.get_maximum_error() == 6);
  REQUIRE(sketch1.get_total_weight() == 50);
  REQUIRE(sketch1.get_num_active_items() == 3);
  REQUIRE(sketch1.get_estimate(26) == 15);
  REQUIRE(sketch1.get_estimate(33) == 7);
  REQUIRE(sketch1.get_estimate(34) == 7);
  REQUIRE(sketch1.get_estimate(13) == 0);
}

TEST_CASE("frequent items: serialize deserialize keeps items when slot 0 is empty", "[frequent_items_sketch]") {
  // slot 0 is empty, so the serialize walk does not start on an item
  frequent_items_sketch<int64_t, uint64_t, identity_hash> sketch1(3);
  sketch1.update(1, 1);
  sketch1.update(2, 2);
  sketch1.update(3, 3);
  sketch1.update(4, 4);

  auto bytes = sketch1.serialize();
  auto sketch2 = frequent_items_sketch<int64_t, uint64_t, identity_hash>::deserialize(bytes.data(), bytes.size());
  REQUIRE(sketch2.get_total_weight() == 10);
  REQUIRE(sketch2.get_num_active_items() == 4);
  REQUIRE(sketch2.get_estimate(1) == 1);
  REQUIRE(sketch2.get_estimate(2) == 2);
  REQUIRE(sketch2.get_estimate(3) == 3);
  REQUIRE(sketch2.get_estimate(4) == 4);
}

TEST_CASE("frequent items: deserialize long64 stream", "[frequent_items_sketch]") {
  frequent_items_sketch<long long> sketch1(3);
  sketch1.update(1, 1);
  sketch1.update(2, 2);
  sketch1.update(3, 3);
  sketch1.update(4, 4);
  sketch1.update(5, 5);

  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  sketch1.serialize(s);
  auto sketch2 = frequent_items_sketch<long long>::deserialize(s);
  REQUIRE_FALSE(sketch2.is_empty());
  REQUIRE(sketch2.get_total_weight() == 15);
  REQUIRE(sketch2.get_num_active_items() == 5);
  REQUIRE(sketch2.get_estimate(1) == 1);
  REQUIRE(sketch2.get_estimate(2) == 2);
  REQUIRE(sketch2.get_estimate(3) == 3);
  REQUIRE(sketch2.get_estimate(4) == 4);
  REQUIRE(sketch2.get_estimate(5) == 5);
}

TEST_CASE("frequent items: serialize deserialiation long64 bytes", "[frequent_items_sketch]") {
  frequent_items_sketch<long long> sketch1(3);
  sketch1.update(1, 1);
  sketch1.update(2, 2);
  sketch1.update(3, 3);
  sketch1.update(4, 4);
  sketch1.update(5, 5);

  auto bytes = sketch1.serialize();
  auto sketch2 = frequent_items_sketch<long long>::deserialize(bytes.data(), bytes.size());
  REQUIRE_FALSE(sketch2.is_empty());
  REQUIRE(sketch2.get_total_weight() == 15);
  REQUIRE(sketch2.get_num_active_items() == 5);
  REQUIRE(sketch2.get_estimate(1) == 1);
  REQUIRE(sketch2.get_estimate(2) == 2);
  REQUIRE(sketch2.get_estimate(3) == 3);
  REQUIRE(sketch2.get_estimate(4) == 4);
  REQUIRE(sketch2.get_estimate(5) == 5);
}

TEST_CASE("frequent items: serialize deserialize string stream", "[frequent_items_sketch]") {
  frequent_items_sketch<std::string> sketch1(3);
  sketch1.update("aaaaaaaaaaaaaaaa", 1);
  sketch1.update("bbbbbbbbbbbbbbbb", 2);
  sketch1.update("cccccccccccccccc", 3);
  sketch1.update("dddddddddddddddd", 4);
  sketch1.update("eeeeeeeeeeeeeeee", 5);

  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  sketch1.serialize(s);
  auto sketch2 = frequent_items_sketch<std::string>::deserialize(s);
  REQUIRE_FALSE(sketch2.is_empty());
  REQUIRE(sketch2.get_total_weight() == 15);
  REQUIRE(sketch2.get_num_active_items() == 5);
  REQUIRE(sketch2.get_estimate("aaaaaaaaaaaaaaaa") == 1);
  REQUIRE(sketch2.get_estimate("bbbbbbbbbbbbbbbb") == 2);
  REQUIRE(sketch2.get_estimate("cccccccccccccccc") == 3);
  REQUIRE(sketch2.get_estimate("dddddddddddddddd") == 4);
  REQUIRE(sketch2.get_estimate("eeeeeeeeeeeeeeee") == 5);
}

TEST_CASE("frequent items: serialize deserialize string bytes", "[frequent_items_sketch]") {
  frequent_items_sketch<std::string> sketch1(3);
  sketch1.update("aaaaaaaaaaaaaaaa", 1);
  sketch1.update("bbbbbbbbbbbbbbbb", 2);
  sketch1.update("cccccccccccccccc", 3);
  sketch1.update("dddddddddddddddd", 4);
  sketch1.update("eeeeeeeeeeeeeeee", 5);

  auto bytes = sketch1.serialize();
  auto sketch2 = frequent_items_sketch<std::string>::deserialize(bytes.data(), bytes.size());
  REQUIRE_FALSE(sketch2.is_empty());
  REQUIRE(sketch2.get_total_weight() == 15);
  REQUIRE(sketch2.get_num_active_items() == 5);
  REQUIRE(sketch2.get_estimate("aaaaaaaaaaaaaaaa") == 1);
  REQUIRE(sketch2.get_estimate("bbbbbbbbbbbbbbbb") == 2);
  REQUIRE(sketch2.get_estimate("cccccccccccccccc") == 3);
  REQUIRE(sketch2.get_estimate("dddddddddddddddd") == 4);
  REQUIRE(sketch2.get_estimate("eeeeeeeeeeeeeeee") == 5);
}

TEST_CASE("frequent items: serialize deserialize string, utf-8 stream", "[frequent_items_sketch]") {
  frequent_items_sketch<std::string> sketch1(3);
  sketch1.update("абвгд", 1);
  sketch1.update("еёжзи", 2);
  sketch1.update("йклмн", 3);
  sketch1.update("опрст", 4);
  sketch1.update("уфхцч", 5);

  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  sketch1.serialize(s);
  auto sketch2 = frequent_items_sketch<std::string>::deserialize(s);
  REQUIRE_FALSE(sketch2.is_empty());
  REQUIRE(sketch2.get_total_weight() == 15);
  REQUIRE(sketch2.get_num_active_items() == 5);
  REQUIRE(sketch2.get_estimate("абвгд") == 1);
  REQUIRE(sketch2.get_estimate("еёжзи") == 2);
  REQUIRE(sketch2.get_estimate("йклмн") == 3);
  REQUIRE(sketch2.get_estimate("опрст") == 4);
  REQUIRE(sketch2.get_estimate("уфхцч") == 5);
}

TEST_CASE("frequent items: int64 deserialize single item buffer overrun", "[frequent_items_sketch]") {
  frequent_items_sketch<int64_t> sketch(3);
  sketch.update(1);
  auto bytes = sketch.serialize();
  REQUIRE_THROWS_AS(frequent_items_sketch<int64_t>::deserialize(bytes.data(), bytes.size() - 1), std::out_of_range);
}

TEST_CASE("frequent items: string deserialize single item buffer overrun", "[frequent_items_sketch]") {
  frequent_items_sketch<std::string> sketch(3);
  sketch.update("a");
  auto bytes = sketch.serialize();
  REQUIRE_THROWS_AS(frequent_items_sketch<std::string>::deserialize(bytes.data(), bytes.size() - 1), std::out_of_range);
}

TEST_CASE("frequent items sketch: serialize with a header", "[frequent_items_sketch]") {
  // with a header, the bytes after it round-trip, and the serde is given the true end of the buffer:
  // one that writes more than it reported must be stopped by its capacity check
  for (int n: {1, 3, 1000}) {
    CAPTURE(n);
    frequent_items_sketch<std::string> sketch(3);
    for (int i = 0; i < n; ++i) sketch.update(std::to_string(i));
    const unsigned header_size = 16;
    const auto bytes = sketch.serialize(header_size);
    const auto copy = frequent_items_sketch<std::string>::deserialize(bytes.data() + header_size, bytes.size() - header_size);
    REQUIRE(copy.get_total_weight() == sketch.get_total_weight());
    REQUIRE_THROWS_AS(sketch.serialize(header_size, undersized_string_serde()), std::out_of_range);
  }
}

TEST_CASE("frequent items: deserialize validates map sizes and weights", "[frequent_items_sketch]") {
  using sketch_type = frequent_items_sketch<uint64_t>;
  const bool stream = GENERATE(false, true);
  CAPTURE(stream);
  sketch_type sketch(8);
  for (uint64_t i = 1; i <= 7; ++i) sketch.update(i, i);
  auto bytes = sketch.serialize();
  const size_t lg_max_size_offset = 3;
  const size_t lg_cur_size_offset = 4;
  const size_t total_weight_offset = 16;
  const size_t first_weight_offset = 32;
  auto deserialize = [&bytes, stream]() {
    if (!stream) return sketch_type::deserialize(bytes.data(), bytes.size());
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    s.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    return sketch_type::deserialize(s);
  };
  auto set_weight = [&bytes](size_t offset, uint64_t weight) {
    std::memcpy(bytes.data() + offset, &weight, sizeof(weight));
  };

  SECTION("accepts a valid image") {
    REQUIRE(deserialize().get_total_weight() == 28);
  }
  SECTION("rejects a maximum map size beyond 2^30") {
    bytes[lg_max_size_offset] = 31;
    REQUIRE_THROWS_AS(deserialize(), std::invalid_argument);
  }
  SECTION("rejects more items than the current map can hold") {
    bytes[lg_cur_size_offset] = 3; // holds at most 6 items
    REQUIRE_THROWS_AS(deserialize(), std::invalid_argument);
  }
  SECTION("rejects an item with zero weight") {
    set_weight(first_weight_offset, 0);
    REQUIRE_THROWS_AS(deserialize(), std::invalid_argument);
  }
  SECTION("rejects item weights that exceed the total weight") {
    set_weight(total_weight_offset, 27);
    REQUIRE_THROWS_AS(deserialize(), std::invalid_argument);
  }
}

TEST_CASE("frequent items: map capacity", "[frequent_items_sketch]") {
  frequent_items_sketch<int> sketch(6);
  REQUIRE(sketch.get_current_map_capacity() == 6); // 8 * 0.75
  REQUIRE(sketch.get_maximum_map_capacity() == 48); // 64 * 0.75
  for (int i = 0; i < 6; ++i) sketch.update(i);
  REQUIRE(sketch.get_current_map_capacity() == 6);
  sketch.update(6);
  REQUIRE(sketch.get_current_map_capacity() == 12);
  for (int i = 7; i < 48; ++i) sketch.update(i);
  REQUIRE(sketch.get_num_active_items() == sketch.get_maximum_map_capacity());
  REQUIRE(sketch.get_current_map_capacity() == 48);
  REQUIRE(sketch.get_maximum_error() == 0);
  sketch.update(48); // this is one too many
  REQUIRE(sketch.get_current_map_capacity() == 48);
  REQUIRE(sketch.get_num_active_items() <= 48);
  REQUIRE(sketch.get_maximum_error() > 0);
}

TEST_CASE("frequent items: bytes and stream deserialization agree after a purge", "[frequent_items_sketch]") {
  // the map is rebuilt at the size the items need, as in the Java implementation
  frequent_items_sketch<uint64_t> sketch(6);
  for (uint64_t i = 0; i < 200; ++i) sketch.update(i);
  for (int i = 0; i < 50; ++i) sketch.update(7, 100);
  const auto bytes = sketch.serialize();
  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  sketch.serialize(s);
  const auto from_bytes = frequent_items_sketch<uint64_t>::deserialize(bytes.data(), bytes.size());
  const auto from_stream = frequent_items_sketch<uint64_t>::deserialize(s);
  REQUIRE(from_bytes.serialize() == from_stream.serialize());
  REQUIRE(from_bytes.get_estimate(7) == sketch.get_estimate(7));
  REQUIRE(from_bytes.get_maximum_error() == sketch.get_maximum_error());
}

} /* namespace datasketches */
