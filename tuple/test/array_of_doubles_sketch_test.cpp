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

#include <iostream>
#include <fstream>
#include <sstream>
#include <array>
#include <cstring>

#include <catch2/catch.hpp>

#include "array_of_doubles_sketch.hpp"

namespace datasketches {

#ifdef TEST_BINARY_INPUT_PATH
const std::string inputPath = TEST_BINARY_INPUT_PATH;
#else
const std::string inputPath = "test/";
#endif

TEST_CASE("aod sketch: reset", "[tuple_sketch]") {
  auto update_sketch = update_array_of_doubles_sketch::builder().build();
  std::vector<double> a = {1};
  update_sketch.update(1, a);
  REQUIRE(!update_sketch.is_empty());
  REQUIRE(update_sketch.get_num_retained() == 1);
  update_sketch.reset();
  REQUIRE(update_sketch.is_empty());
  REQUIRE(update_sketch.get_num_retained() == 0);
}

TEST_CASE("aod sketch: stream serialize deserialize - estimation mode", "[tuple_sketch]") {
  auto update_sketch = update_array_of_doubles_sketch::builder(2).build();
  std::vector<double> a = {1, 2};
  for (int i = 0; i < 8192; ++i) update_sketch.update(i, a);
  auto compact_sketch = update_sketch.compact();

  std::stringstream ss;
  ss.exceptions(std::ios::failbit | std::ios::badbit);
  compact_sketch.serialize(ss);
  auto deserialized_sketch = compact_array_of_doubles_sketch::deserialize(ss);
  REQUIRE(compact_sketch.get_num_retained() == deserialized_sketch.get_num_retained());
  REQUIRE(compact_sketch.get_theta() == Approx(deserialized_sketch.get_theta()).margin(1e-10));
  REQUIRE(compact_sketch.get_estimate() == Approx(deserialized_sketch.get_estimate()).margin(1e-10));
  REQUIRE(compact_sketch.get_lower_bound(1) == Approx(deserialized_sketch.get_lower_bound(1)).margin(1e-10));
  REQUIRE(compact_sketch.get_upper_bound(1) == Approx(deserialized_sketch.get_upper_bound(1)).margin(1e-10));
  REQUIRE(compact_sketch.get_lower_bound(2) == Approx(deserialized_sketch.get_lower_bound(2)).margin(1e-10));
  REQUIRE(compact_sketch.get_upper_bound(2) == Approx(deserialized_sketch.get_upper_bound(2)).margin(1e-10));
  REQUIRE(compact_sketch.get_lower_bound(3) == Approx(deserialized_sketch.get_lower_bound(3)).margin(1e-10));
  REQUIRE(compact_sketch.get_upper_bound(3) == Approx(deserialized_sketch.get_upper_bound(3)).margin(1e-10));
  // sketches must be ordered and the iteration sequence must match exactly
  auto it = deserialized_sketch.begin();
  for (const auto& entry: compact_sketch) {
    REQUIRE(entry.first == (*it).first);
    REQUIRE(entry.second.size() == 2);
    REQUIRE(entry.second[0] == (*it).second[0]);
    REQUIRE(entry.second[1] == (*it).second[1]);
    ++it;
  }
}

TEST_CASE("aod sketch: bytes to stream serialize deserialize - estimation mode", "[tuple_sketch]") {
  auto update_sketch = update_array_of_doubles_sketch::builder(2).build();
  std::vector<double> a = {1, 2};
  for (int i = 0; i < 8192; ++i) update_sketch.update(i, a);
  auto compact_sketch = update_sketch.compact();

  auto bytes = compact_sketch.serialize();
  std::stringstream ss;
  ss.exceptions(std::ios::failbit | std::ios::badbit);
  ss.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
  auto deserialized_sketch = compact_array_of_doubles_sketch::deserialize(ss);
  REQUIRE(compact_sketch.get_num_retained() == deserialized_sketch.get_num_retained());
  REQUIRE(compact_sketch.get_theta() == Approx(deserialized_sketch.get_theta()).margin(1e-10));
  REQUIRE(compact_sketch.get_estimate() == Approx(deserialized_sketch.get_estimate()).margin(1e-10));
  REQUIRE(compact_sketch.get_lower_bound(1) == Approx(deserialized_sketch.get_lower_bound(1)).margin(1e-10));
  REQUIRE(compact_sketch.get_upper_bound(1) == Approx(deserialized_sketch.get_upper_bound(1)).margin(1e-10));
  REQUIRE(compact_sketch.get_lower_bound(2) == Approx(deserialized_sketch.get_lower_bound(2)).margin(1e-10));
  REQUIRE(compact_sketch.get_upper_bound(2) == Approx(deserialized_sketch.get_upper_bound(2)).margin(1e-10));
  REQUIRE(compact_sketch.get_lower_bound(3) == Approx(deserialized_sketch.get_lower_bound(3)).margin(1e-10));
  REQUIRE(compact_sketch.get_upper_bound(3) == Approx(deserialized_sketch.get_upper_bound(3)).margin(1e-10));
  // sketches must be ordered and the iteration sequence must match exactly
  auto it = deserialized_sketch.begin();
  for (const auto& entry: compact_sketch) {
    REQUIRE(entry.first == (*it).first);
    REQUIRE(entry.second.size() == 2);
    REQUIRE(entry.second[0] == (*it).second[0]);
    REQUIRE(entry.second[1] == (*it).second[1]);
    ++it;
  }
}

TEST_CASE("aod sketch: bytes serialize deserialize - estimation mode", "[tuple_sketch]") {
  auto update_sketch = update_array_of_doubles_sketch::builder(2).build();
  std::vector<double> a = {1, 2};
  for (int i = 0; i < 8192; ++i) update_sketch.update(i, a);
  auto compact_sketch = update_sketch.compact();

  auto bytes = compact_sketch.serialize();
  auto deserialized_sketch = compact_array_of_doubles_sketch::deserialize(bytes.data(), bytes.size());
  REQUIRE(compact_sketch.get_num_retained() == deserialized_sketch.get_num_retained());
  REQUIRE(compact_sketch.get_theta() == Approx(deserialized_sketch.get_theta()).margin(1e-10));
  REQUIRE(compact_sketch.get_estimate() == Approx(deserialized_sketch.get_estimate()).margin(1e-10));
  REQUIRE(compact_sketch.get_lower_bound(1) == Approx(deserialized_sketch.get_lower_bound(1)).margin(1e-10));
  REQUIRE(compact_sketch.get_upper_bound(1) == Approx(deserialized_sketch.get_upper_bound(1)).margin(1e-10));
  REQUIRE(compact_sketch.get_lower_bound(2) == Approx(deserialized_sketch.get_lower_bound(2)).margin(1e-10));
  REQUIRE(compact_sketch.get_upper_bound(2) == Approx(deserialized_sketch.get_upper_bound(2)).margin(1e-10));
  REQUIRE(compact_sketch.get_lower_bound(3) == Approx(deserialized_sketch.get_lower_bound(3)).margin(1e-10));
  REQUIRE(compact_sketch.get_upper_bound(3) == Approx(deserialized_sketch.get_upper_bound(3)).margin(1e-10));
  // sketches must be ordered and the iteration sequence must match exactly
  auto it = deserialized_sketch.begin();
  for (const auto& entry: compact_sketch) {
    REQUIRE(entry.first == (*it).first);
    REQUIRE(entry.second.size() == 2);
    REQUIRE(entry.second[0] == (*it).second[0]);
    REQUIRE(entry.second[1] == (*it).second[1]);
    ++it;
  }
}

TEST_CASE("aod sketch: stream and bytes readers decode the same way", "[tuple_sketch]") {
  for (const int n: {0, 1, 100, 10000}) {
    CAPTURE(n);
    auto update_sketch = update_array_of_doubles_sketch::builder(2).build();
    std::vector<double> values = {1, 2};
    for (int i = 0; i < n; ++i) update_sketch.update(i, values);
    const auto image = update_sketch.compact().serialize();
    const auto from_bytes = compact_array_of_doubles_sketch::deserialize(image.data(), image.size());
    // the stream holds the image followed by 3 more bytes: the stream reader must leave exactly those
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    s.write(reinterpret_cast<const char*>(image.data()), image.size());
    s.write("end", 3);
    const auto from_stream = compact_array_of_doubles_sketch::deserialize(s);
    char rest[4] = {0};
    s.read(rest, 4);
    REQUIRE(s.gcount() == 3);
    REQUIRE(std::string(rest) == "end");
    REQUIRE(from_stream.is_empty() == from_bytes.is_empty());
    REQUIRE(from_stream.is_ordered() == from_bytes.is_ordered());
    REQUIRE(from_stream.get_seed_hash() == from_bytes.get_seed_hash());
    REQUIRE(from_stream.get_theta64() == from_bytes.get_theta64());
    REQUIRE(from_stream.get_num_values() == from_bytes.get_num_values());
    REQUIRE(from_stream.get_num_retained() == from_bytes.get_num_retained());
    auto it = from_bytes.begin();
    for (const auto& entry: from_stream) {
      REQUIRE(entry.first == it->first);
      REQUIRE(entry.second == it->second);
      ++it;
    }
  }
}

TEST_CASE("aod sketch: deserialize checks the seed of a non-empty sketch with no entries", "[tuple_sketch]") {
  // with p < 1 an update makes the sketch non-empty even if its key is not retained
  auto update_sketch = update_array_of_doubles_sketch::builder().set_p(0.001f).build();
  std::vector<double> values = {1};
  update_sketch.update(1, values);
  REQUIRE_FALSE(update_sketch.is_empty());
  REQUIRE(update_sketch.get_num_retained() == 0);
  const auto image = update_sketch.compact().serialize();

  const auto sketch = compact_array_of_doubles_sketch::deserialize(image.data(), image.size());
  REQUIRE_FALSE(sketch.is_empty());
  REQUIRE(sketch.get_num_retained() == 0);
  REQUIRE_THROWS_AS(compact_array_of_doubles_sketch::deserialize(image.data(), image.size(), 123), std::invalid_argument);
  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  s.write(reinterpret_cast<const char*>(image.data()), image.size());
  REQUIRE_THROWS_AS(compact_array_of_doubles_sketch::deserialize(s, 123), std::invalid_argument);
}

TEST_CASE("aod union: half overlap", "[tuple_sketch]") {
  std::vector<double> a = {1};

  auto update_sketch1 = update_array_of_doubles_sketch::builder().build();
  for (int i = 0; i < 1000; ++i) update_sketch1.update(i, a);

  auto update_sketch2 = update_array_of_doubles_sketch::builder().build();
  for (int i = 500; i < 1500; ++i) update_sketch2.update(i, a);

  auto u = array_of_doubles_union::builder().build();
  u.update(update_sketch1);
  u.update(update_sketch2);
  auto result = u.get_result();
  REQUIRE(result.get_estimate() == Approx(1500).margin(0.01));

  u.reset();
  result = u.get_result();
  REQUIRE(result.is_empty());
  REQUIRE(result.get_num_retained() == 0);
}

TEST_CASE("aod intersection: half overlap", "[tuple_sketch]") {
  std::vector<double> a = {1};

  auto update_sketch1 = update_array_of_doubles_sketch::builder().build();
  for (int i = 0; i < 1000; ++i) update_sketch1.update(i, a);

  auto update_sketch2 = update_array_of_doubles_sketch::builder().build();
  for (int i = 500; i < 1500; ++i) update_sketch2.update(i, a);

  // there is no default policy for intersection
  // let's combine values the same way as in union for testing
  array_of_doubles_intersection<default_array_of_doubles_union_policy> intersection;
  intersection.update(update_sketch1);
  intersection.update(update_sketch2);
  auto result = intersection.get_result();
  REQUIRE(result.get_estimate() == Approx(500).margin(0.01));
}

TEST_CASE("aod union: number of values", "[tuple_sketch]") {
  auto sketch1 = update_array_of_doubles_sketch::builder(1).build();
  sketch1.update(1, std::vector<double>{1});
  auto sketch3 = update_array_of_doubles_sketch::builder(3).build();
  sketch3.update(1, std::vector<double>{1, 2, 3});
  sketch3.update(2, std::vector<double>{4, 5, 6});

  // matching number of values: entries for the same key are summed
  auto u = array_of_doubles_union::builder(3).build();
  u.update(sketch3);
  u.update(sketch3.compact());
  auto result = u.get_result();
  REQUIRE(result.get_num_values() == 3);
  REQUIRE(result.get_num_retained() == 2);
  for (const auto& entry: result) {
    REQUIRE(entry.second.size() == 3);
  }

  // mismatch is rejected whether or not keys overlap, and for update and compact sketches
  REQUIRE_THROWS_AS(u.update(sketch1), std::invalid_argument);
  REQUIRE_THROWS_AS(u.update(sketch1.compact()), std::invalid_argument);
  auto u1 = array_of_doubles_union::builder(1).build();
  REQUIRE_THROWS_AS(u1.update(sketch3), std::invalid_argument);
  auto empty3 = update_array_of_doubles_sketch::builder(3).build();
  REQUIRE_THROWS_AS(u1.update(empty3), std::invalid_argument);

  // a rejected update leaves the union usable
  u1.update(sketch1);
  REQUIRE(u1.get_result().get_num_retained() == 1);
}

TEST_CASE("aod intersection: number of values", "[tuple_sketch]") {
  auto sketch1 = update_array_of_doubles_sketch::builder(1).build();
  sketch1.update(1, std::vector<double>{1});
  auto sketch3 = update_array_of_doubles_sketch::builder(3).build();
  sketch3.update(1, std::vector<double>{1, 2, 3});

  array_of_doubles_intersection<default_array_of_doubles_union_policy> intersection(DEFAULT_SEED, 3);
  REQUIRE_THROWS_AS(intersection.update(sketch1), std::invalid_argument);
  intersection.update(sketch3);
  REQUIRE_THROWS_AS(intersection.update(sketch1.compact()), std::invalid_argument);
  intersection.update(sketch3.compact());
  auto result = intersection.get_result();
  REQUIRE(result.get_num_values() == 3);
  REQUIRE(result.get_num_retained() == 1);
}

TEST_CASE("aod a-not-b: half overlap", "[tuple_sketch]") {
  double a[1] = {1};

  auto update_sketch1 = update_array_of_doubles_sketch::builder().build();
  for (int i = 0; i < 1000; ++i) update_sketch1.update(i, a);

  auto update_sketch2 = update_array_of_doubles_sketch::builder().build();
  for (int i = 500; i < 1500; ++i) update_sketch2.update(i, a);

  array_of_doubles_a_not_b a_not_b;
  auto result = a_not_b.compute(update_sketch1, update_sketch2);
  REQUIRE(result.get_estimate() == Approx(500).margin(0.01));
}

TEST_CASE("aod sketch: deserialize checks the keys", "[tuple_sketch]") {
  // flags at byte 4, theta at byte 8, number of entries at byte 16, keys from byte 24, then the values
  const size_t flags_offset = 4;
  const size_t theta_offset = 8;
  const size_t keys_offset = 24;
  const uint8_t is_empty_flag = 1 << 2;
  using vector_bytes = compact_array_of_doubles_sketch::vector_bytes;
  auto get_u64 = [](const vector_bytes& bytes, size_t offset) {
    uint64_t value;
    std::memcpy(&value, bytes.data() + offset, sizeof(value));
    return value;
  };
  auto put_u64 = [](vector_bytes& bytes, size_t offset, uint64_t value) {
    std::memcpy(bytes.data() + offset, &value, sizeof(value));
  };
  auto check_rejected = [](const vector_bytes& bytes) {
    REQUIRE_THROWS_AS(compact_array_of_doubles_sketch::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    s.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    REQUIRE_THROWS_AS(compact_array_of_doubles_sketch::deserialize(s), std::invalid_argument);
  };

  auto update_sketch = update_array_of_doubles_sketch::builder(2).set_lg_k(5).build();
  std::vector<double> values = {1, 2};
  for (int i = 0; i < 1000; ++i) update_sketch.update(i, values);
  REQUIRE(update_sketch.is_estimation_mode());
  const auto ordered = update_sketch.compact(true).serialize();
  const auto unordered = update_sketch.compact(false).serialize();
  uint32_t num_entries;
  std::memcpy(&num_entries, ordered.data() + 16, sizeof(num_entries));
  REQUIRE(num_entries > 2);
  const uint64_t theta = get_u64(ordered, theta_offset);
  REQUIRE(compact_array_of_doubles_sketch::deserialize(ordered.data(), ordered.size()).get_num_retained() == num_entries);

  SECTION("empty flag with entries") {
    auto bytes = ordered;
    bytes[flags_offset] |= is_empty_flag;
    check_rejected(bytes);
  }

  SECTION("key of zero") {
    for (const auto* image: {&ordered, &unordered}) {
      auto bytes = *image;
      put_u64(bytes, keys_offset, 0);
      check_rejected(bytes);
    }
  }

  SECTION("key equal to theta") {
    for (const auto* image: {&ordered, &unordered}) {
      auto bytes = *image;
      put_u64(bytes, keys_offset + (num_entries - 1) * sizeof(uint64_t), theta);
      check_rejected(bytes);
    }
  }

  SECTION("theta above its maximum") {
    auto bytes = ordered;
    put_u64(bytes, theta_offset, theta_constants::MAX_THETA + 1);
    check_rejected(bytes);
  }

  SECTION("ordered keys out of order") {
    auto bytes = ordered;
    const uint64_t first = get_u64(bytes, keys_offset);
    put_u64(bytes, keys_offset, get_u64(bytes, keys_offset + sizeof(uint64_t)));
    put_u64(bytes, keys_offset + sizeof(uint64_t), first);
    check_rejected(bytes);
  }

  SECTION("duplicate keys in an ordered image") {
    auto bytes = ordered;
    put_u64(bytes, keys_offset + sizeof(uint64_t), get_u64(bytes, keys_offset));
    check_rejected(bytes);
  }
}

TEST_CASE("aod sketch: deserialize checks theta of a sketch with no entries", "[tuple_sketch]") {
  auto update_sketch = update_array_of_doubles_sketch::builder().set_p(0.001f).build();
  const auto empty = update_sketch.compact().serialize();
  std::vector<double> values = {1};
  update_sketch.update(1, values);
  REQUIRE_FALSE(update_sketch.is_empty());
  REQUIRE(update_sketch.get_num_retained() == 0);
  const auto no_entries = update_sketch.compact().serialize();

  for (const auto* image: {&empty, &no_entries}) {
    CAPTURE(image == &empty);
    REQUIRE(image->size() == 16);
    auto bytes = *image;
    auto put_theta = [&bytes](uint64_t theta) { std::memcpy(bytes.data() + 8, &theta, sizeof(theta)); };
    auto from_stream = [&bytes]() {
      std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
      s.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
      return compact_array_of_doubles_sketch::deserialize(s);
    };

    for (const uint64_t theta: {static_cast<uint64_t>(0), theta_constants::MAX_THETA + 1}) {
      CAPTURE(theta);
      put_theta(theta);
      CHECK_THROWS_AS(compact_array_of_doubles_sketch::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
      CHECK_THROWS_AS(from_stream(), std::invalid_argument);
    }

    put_theta(1);
    REQUIRE(compact_array_of_doubles_sketch::deserialize(bytes.data(), bytes.size()).get_theta64() == 1);
    REQUIRE(from_stream().get_theta64() == 1);
  }
}

TEST_CASE("aod sketch: tiny sampling probability gives a valid theta", "[tuple_sketch]") {
  auto update_sketch = update_array_of_doubles_sketch::builder().set_p(1e-30f).build();
  update_sketch.update(1, std::vector<double>{1});
  const auto bytes = update_sketch.compact().serialize();
  const auto sketch = compact_array_of_doubles_sketch::deserialize(bytes.data(), bytes.size());
  REQUIRE_FALSE(sketch.is_empty());
  REQUIRE(sketch.get_theta64() == 1);
  REQUIRE(sketch.get_estimate() == 0);
}

} /* namespace datasketches */
