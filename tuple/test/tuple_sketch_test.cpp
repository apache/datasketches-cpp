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
#include <sstream>
#include <cstring>
#include <limits>
#include <string>
#include <tuple>
#include <stdexcept>

namespace datasketches {

using three_doubles = std::tuple<double, double, double>;

// this is needed for a test below, but should be defined here
// (inline: no test calls it today, only the commented-out to_string calls)
inline std::ostream& operator<<(std::ostream& os, const three_doubles& tuple) {
  os << std::get<0>(tuple) << ", " << std::get<1>(tuple) << ", " << std::get<2>(tuple);
  return os;
}

}

#include <catch2/catch.hpp>
#include <tuple_sketch.hpp>
#include <undersized_serde.hpp>

namespace datasketches {

TEST_CASE("tuple sketch float: builder", "[tuple_sketch]") {
  auto builder = update_tuple_sketch<float>::builder();
  builder.set_lg_k(10).set_p(0.5f).set_resize_factor(theta_constants::resize_factor::X2).set_seed(123);
  auto sketch = builder.build();
  REQUIRE(sketch.get_lg_k() == 10);
  REQUIRE(sketch.get_theta() == 1.0); // empty sketch should have theta 1.0
  REQUIRE(sketch.get_rf() == theta_constants::resize_factor::X2);
  REQUIRE(sketch.get_seed_hash() == compute_seed_hash(123));
  sketch.update(1, 0);
  REQUIRE(sketch.get_theta() == 0.5); // theta = p
}

TEST_CASE("tuple builder: sampling probability outside (0, 1]", "[tuple_sketch]") {
  for (const float p: {0.0f, 1.5f, std::numeric_limits<float>::quiet_NaN()}) {
    CAPTURE(p);
    REQUIRE_THROWS_AS(update_tuple_sketch<float>::builder().set_p(p), std::invalid_argument);
  }
}

TEST_CASE("tuple sketch float: update with other arithmetic types", "[tuple_sketch]") {
  auto sketch = update_tuple_sketch<float>::builder().build();
  sketch.update(1, 1);     // int
  sketch.update(1, 2.5);   // double
  sketch.update(1, 4.0f);  // the update type itself
  REQUIRE(sketch.get_num_retained() == 1);
  REQUIRE((*sketch.begin()).second == 7.5f);

  // the value is converted to the update type before it is added
  auto int_updates = update_tuple_sketch<double, int>::builder().build();
  int_updates.update(1, 1.75);
  int_updates.update(1, 1.75);
  REQUIRE((*int_updates.begin()).second == 2.0);
}

TEST_CASE("tuple sketch: min lg_k", "[tuple_sketch]") {
  // Tuple sketches reuse theta's builder and hash table, so the same nominal floor
  // (MIN_LG_K = 4, matching Java's ThetaUtil.MIN_LG_NOM_LONGS) and cache floor (MIN_LG_ARR = 5)
  // apply. lg_k = 4 (nominal 16) is the smallest allowed nominal size; below it must throw.
  REQUIRE(theta_constants::MIN_LG_K == 4);
  REQUIRE_THROWS_AS(update_tuple_sketch<float>::builder().set_lg_k(theta_constants::MIN_LG_K - 1),
      std::invalid_argument);
  auto min_sketch = update_tuple_sketch<float>::builder().set_lg_k(theta_constants::MIN_LG_K).build();
  REQUIRE(min_sketch.get_lg_k() == theta_constants::MIN_LG_K);

  // update well past the nominal size to force estimation mode and exercise the rebuild path,
  // tracking the peak number of retained entries seen between rebuilds.
  const int n = 10000;
  uint32_t max_retained = 0;
  for (int i = 0; i < n; ++i) {
    min_sketch.update(i, 1.0f);
    if (min_sketch.get_num_retained() > max_retained) max_retained = min_sketch.get_num_retained();
  }
  REQUIRE(min_sketch.is_estimation_mode());
  REQUIRE(min_sketch.get_theta() < 1.0);

  // The internal hash table is floored at MIN_LG_ARR (5, i.e. 32 slots), one lg above the
  // nominal size. This is exactly what MIN_LG_ARR guarantees: between rebuilds the sketch holds
  // more than the nominal 2^MIN_LG_K (16) entries, but never more than the 2^MIN_LG_ARR (32)
  // slots of the table. Were the table sized to the nominal 16, it could not retain more than 16.
  REQUIRE(max_retained > (1 << theta_constants::MIN_LG_K));
  REQUIRE(max_retained <= (1 << theta_constants::MIN_LG_ARR));

  // the true count is bracketed by the 2-standard-deviation confidence bounds
  REQUIRE(min_sketch.get_lower_bound(2) <= n);
  REQUIRE(min_sketch.get_upper_bound(2) >= n);

  // trimming reduces the sketch to exactly the nominal number of entries (2^4 = 16)
  min_sketch.trim();
  REQUIRE(min_sketch.get_num_retained() == (1 << theta_constants::MIN_LG_K));

  // a compacted min-size sketch round trips through serialization
  auto bytes = min_sketch.compact().serialize();
  auto deserialized = compact_tuple_sketch<float>::deserialize(bytes.data(), bytes.size());
  REQUIRE(deserialized.get_num_retained() == min_sketch.get_num_retained());
  REQUIRE(deserialized.get_estimate() == min_sketch.get_estimate());
}

TEST_CASE("tuple sketch float: empty", "[tuple_sketch]") {
  auto update_sketch = update_tuple_sketch<float>::builder().build();
  std::cout << "sizeof(update_tuple_sketch<float>)=" << sizeof(update_sketch) << std::endl;
  REQUIRE(update_sketch.is_empty());
  REQUIRE(!update_sketch.is_estimation_mode());
  REQUIRE(update_sketch.get_estimate() == 0);
  REQUIRE(update_sketch.get_lower_bound(1) == 0);
  REQUIRE(update_sketch.get_lower_bound(1, 1) == 0);
  REQUIRE(update_sketch.get_lower_bound(1, update_sketch.get_num_retained()) == 0);
  REQUIRE(update_sketch.get_lower_bound(1, update_sketch.get_num_retained()+1) == 0);
  REQUIRE(update_sketch.get_upper_bound(1) == 0);
  REQUIRE(update_sketch.get_upper_bound(1, 1) == 0);
  REQUIRE(update_sketch.get_upper_bound(1, update_sketch.get_num_retained()) == 0);
  REQUIRE(update_sketch.get_upper_bound(1, update_sketch.get_num_retained()+1) == 0);
  REQUIRE(update_sketch.get_theta() == 1);
  REQUIRE(update_sketch.get_num_retained() == 0);
  REQUIRE(update_sketch.is_ordered());

  auto compact_sketch = update_sketch.compact();
  std::cout << "sizeof(compact_tuple_sketch<float>)=" << sizeof(compact_sketch) << std::endl;
  REQUIRE(compact_sketch.is_empty());
  REQUIRE(!compact_sketch.is_estimation_mode());
  REQUIRE(compact_sketch.get_estimate() == 0);
  REQUIRE(compact_sketch.get_lower_bound(1) == 0);
  REQUIRE(compact_sketch.get_lower_bound(1, 1) == 0);
  REQUIRE(compact_sketch.get_lower_bound(1, update_sketch.get_num_retained()) == 0);
  REQUIRE(compact_sketch.get_upper_bound(1) == 0);
  REQUIRE(compact_sketch.get_upper_bound(1, 1) == 0);
  REQUIRE(compact_sketch.get_upper_bound(1, update_sketch.get_num_retained()) == 0);
  REQUIRE(compact_sketch.get_theta() == 1);
  REQUIRE(compact_sketch.get_num_retained() == 0);
  REQUIRE(compact_sketch.is_ordered());

  // empty is forced to be ordered
  REQUIRE(update_sketch.compact(false).is_ordered());
}

TEST_CASE("tuple sketch: deserialize checks empty images strictly", "[tuple_sketch]") {
  using sketch_type = compact_tuple_sketch<float>;
  using vector_bytes = sketch_type::vector_bytes;
  const size_t serial_version_byte = 1;
  const size_t type_byte = 3;
  const size_t unused_byte = 4;
  const size_t flags_byte = 5;
  const size_t seed_hash_offset = 6;
  const vector_bytes empty = update_tuple_sketch<float>::builder().build().compact().serialize();
  REQUIRE(empty.size() == 8);
  REQUIRE(empty[flags_byte] == 0x1e);

  auto deserialize_both = [](const vector_bytes& bytes) {
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    s.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    REQUIRE(sketch_type::deserialize(s).is_empty());
    REQUIRE(sketch_type::deserialize(bytes.data(), bytes.size()).is_empty());
  };
  auto check_rejected = [](const vector_bytes& bytes) {
    REQUIRE_THROWS_AS(sketch_type::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    s.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    REQUIRE_THROWS_AS(sketch_type::deserialize(s), std::invalid_argument);
  };

  SECTION("accepted") {
    deserialize_both(empty);
    // without the ordered flag, as older Java versions wrote
    auto bytes = empty;
    bytes[flags_byte] = 0x0e;
    deserialize_both(bytes);
    // any seed hash
    bytes = empty;
    bytes[seed_hash_offset] = 0xcc;
    bytes[seed_hash_offset + 1] = 0x93;
    deserialize_both(bytes);
    // serial version 1 images are not checked
    bytes = empty;
    bytes[serial_version_byte] = 1;
    bytes[unused_byte] = 1;
    deserialize_both(bytes);
  }

  SECTION("rejected") {
    auto bytes = empty;
    bytes[0] = 2; // preamble longs
    check_rejected(bytes);
    bytes = empty;
    bytes[type_byte] = 5; // legacy sketch type
    check_rejected(bytes);
    bytes = empty;
    bytes[unused_byte] = 1;
    check_rejected(bytes);
    // read-only or compact flag missing, big-endian or a reserved flag set
    for (uint8_t flags: {0x1c, 0x16, 0x1f, 0x3e, 0x5e, 0x9e}) {
      CAPTURE(static_cast<int>(flags));
      bytes = empty;
      bytes[flags_byte] = flags;
      check_rejected(bytes);
    }
  }
}

TEST_CASE("tuple sketch: single item", "[tuple_sketch]") {
  auto update_sketch = update_tuple_sketch<float>::builder().build();
  update_sketch.update(1, 1.0f);
  REQUIRE_FALSE(update_sketch.is_empty());
  REQUIRE_FALSE(update_sketch.is_estimation_mode());
  REQUIRE(update_sketch.get_theta() == 1.0);
  REQUIRE(update_sketch.get_estimate() == 1.0);
  REQUIRE(update_sketch.get_lower_bound(1) == 1.0);
  REQUIRE(update_sketch.get_upper_bound(1) == 1.0);
  REQUIRE(update_sketch.is_ordered()); // one item is ordered

  auto compact_sketch = update_sketch.compact();
  REQUIRE_FALSE(compact_sketch.is_empty());
  REQUIRE_FALSE(compact_sketch.is_estimation_mode());
  REQUIRE(compact_sketch.get_theta() == 1.0);
  REQUIRE(compact_sketch.get_estimate() == 1.0);
  REQUIRE(compact_sketch.get_lower_bound(1) == 1.0);
  REQUIRE(compact_sketch.get_upper_bound(1) == 1.0);
  REQUIRE(compact_sketch.is_ordered());

  // single item is forced to be ordered
  REQUIRE(update_sketch.compact(false).is_ordered());
}

TEST_CASE("tuple sketch: stream and bytes readers decode the same way", "[tuple_sketch]") {
  for (const int n: {0, 1, 100, 10000}) {
    CAPTURE(n);
    auto update_sketch = update_tuple_sketch<float>::builder().build();
    for (int i = 0; i < n; ++i) update_sketch.update(i, 1.0f);
    const auto image = update_sketch.compact().serialize();
    const auto from_bytes = compact_tuple_sketch<float>::deserialize(image.data(), image.size());
    // the stream holds the image followed by 3 more bytes: the stream reader must leave exactly those
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    s.write(reinterpret_cast<const char*>(image.data()), image.size());
    s.write("end", 3);
    const auto from_stream = compact_tuple_sketch<float>::deserialize(s);
    char rest[4] = {0};
    s.read(rest, 4);
    REQUIRE(s.gcount() == 3);
    REQUIRE(std::string(rest) == "end");
    REQUIRE(from_stream.is_empty() == from_bytes.is_empty());
    REQUIRE(from_stream.is_ordered() == from_bytes.is_ordered());
    REQUIRE(from_stream.get_seed_hash() == from_bytes.get_seed_hash());
    REQUIRE(from_stream.get_theta64() == from_bytes.get_theta64());
    REQUIRE(from_stream.get_num_retained() == from_bytes.get_num_retained());
    auto it = from_bytes.begin();
    for (const auto& entry: from_stream) {
      REQUIRE(entry.first == it->first);
      REQUIRE(entry.second == it->second);
      ++it;
    }
  }
}

TEST_CASE("tuple sketch float: exact mode", "[tuple_sketch]") {
  auto update_sketch = update_tuple_sketch<float>::builder().build();
  update_sketch.update(1, 1.0f);
  update_sketch.update(2, 2.0f);
  update_sketch.update(1, 1.0f);
//  std::cout << update_sketch.to_string(true);
  REQUIRE_FALSE(update_sketch.is_empty());
  REQUIRE_FALSE(update_sketch.is_estimation_mode());
  REQUIRE(update_sketch.get_estimate() == 2);
  REQUIRE(update_sketch.get_lower_bound(1) == 2);
  REQUIRE(update_sketch.get_lower_bound(1, 1) == 1);
  REQUIRE(update_sketch.get_lower_bound(1, update_sketch.get_num_retained()) == 2);
  REQUIRE(update_sketch.get_upper_bound(1) == 2);
  REQUIRE(update_sketch.get_upper_bound(1, 1) == 1);
  REQUIRE(update_sketch.get_upper_bound(1, update_sketch.get_num_retained()) == 2);
  REQUIRE(update_sketch.get_theta() == 1);
  REQUIRE(update_sketch.get_num_retained() == 2);
  REQUIRE_FALSE(update_sketch.is_ordered());
  int count = 0;
  for (const auto& entry: update_sketch) {
    REQUIRE(entry.second == 2);
    ++count;
  }
  REQUIRE(count == 2);

  auto compact_sketch = update_sketch.compact();
//  std::cout << compact_sketch.to_string(true);
  REQUIRE_FALSE(compact_sketch.is_empty());
  REQUIRE_FALSE(compact_sketch.is_estimation_mode());
  REQUIRE(compact_sketch.get_estimate() == 2);
  REQUIRE(compact_sketch.get_lower_bound(1) == 2);
  REQUIRE(compact_sketch.get_lower_bound(1, 1) == 1);
  REQUIRE(compact_sketch.get_lower_bound(1, compact_sketch.get_num_retained()) == 2);
  REQUIRE(compact_sketch.get_upper_bound(1) == 2);
  REQUIRE(compact_sketch.get_upper_bound(1, 1) == 1);
  REQUIRE(compact_sketch.get_upper_bound(1, compact_sketch.get_num_retained()) == 2);
  REQUIRE(compact_sketch.get_theta() == 1);
  REQUIRE(compact_sketch.get_num_retained() == 2);
  REQUIRE(compact_sketch.is_ordered());
  count = 0;
  for (const auto& entry: compact_sketch) {
    REQUIRE(entry.second == 2);
    ++count;
  }
  REQUIRE(count == 2);

  { // stream
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    compact_sketch.serialize(s);
    auto deserialized_sketch = compact_tuple_sketch<float>::deserialize(s);
    REQUIRE(!deserialized_sketch.is_empty());
    REQUIRE(!deserialized_sketch.is_estimation_mode());
    REQUIRE(deserialized_sketch.get_estimate() == 2);
    REQUIRE(deserialized_sketch.get_lower_bound(1) == 2);
    REQUIRE(deserialized_sketch.get_lower_bound(1, 1) == 1);
    REQUIRE(deserialized_sketch.get_lower_bound(1, deserialized_sketch.get_num_retained()) == 2);
    REQUIRE(deserialized_sketch.get_upper_bound(1) == 2);
    REQUIRE(deserialized_sketch.get_upper_bound(1, 1) == 1);
    REQUIRE(deserialized_sketch.get_upper_bound(1, deserialized_sketch.get_num_retained()) == 2);
    REQUIRE(deserialized_sketch.get_theta() == 1);
    REQUIRE(deserialized_sketch.get_num_retained() == 2);
    REQUIRE(deserialized_sketch.is_ordered());
//    std::cout << "deserialized sketch:" << std::endl;
//    std::cout << deserialized_sketch.to_string(true);
  }
  { // bytes
    auto bytes = compact_sketch.serialize();
    auto deserialized_sketch = compact_tuple_sketch<float>::deserialize(bytes.data(), bytes.size());
    REQUIRE(!deserialized_sketch.is_empty());
    REQUIRE(!deserialized_sketch.is_estimation_mode());
    REQUIRE(deserialized_sketch.get_estimate() == 2);
    REQUIRE(deserialized_sketch.get_lower_bound(1) == 2);
    REQUIRE(deserialized_sketch.get_lower_bound(1, 1) == 1);
    REQUIRE(deserialized_sketch.get_lower_bound(1, deserialized_sketch.get_num_retained()) == 2);
    REQUIRE(deserialized_sketch.get_upper_bound(1) == 2);
    REQUIRE(deserialized_sketch.get_upper_bound(1, 1) == 1);
    REQUIRE(deserialized_sketch.get_upper_bound(1, deserialized_sketch.get_num_retained()) == 2);
    REQUIRE(deserialized_sketch.get_theta() == 1);
    REQUIRE(deserialized_sketch.get_num_retained() == 2);
    REQUIRE(deserialized_sketch.is_ordered());
//    std::cout << deserialized_sketch.to_string(true);
  }
  // mixed
  {
    auto bytes = compact_sketch.serialize();
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    s.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    auto deserialized_sketch = compact_tuple_sketch<float>::deserialize(s);
    auto it = deserialized_sketch.begin();
    for (const auto& entry: compact_sketch) {
      REQUIRE(entry.first == (*it).first);
      REQUIRE(entry.second == (*it).second);
      ++it;
    }
  }

  update_sketch.reset();
  REQUIRE(update_sketch.is_empty());
  REQUIRE_FALSE(update_sketch.is_estimation_mode());
  REQUIRE(update_sketch.get_estimate() == 0);
  REQUIRE(update_sketch.get_lower_bound(1) == 0);
  REQUIRE(update_sketch.get_upper_bound(1) == 0);
  REQUIRE(update_sketch.get_theta() == 1);
  REQUIRE(update_sketch.get_num_retained() == 0);
  REQUIRE(update_sketch.is_ordered());
}

namespace {

template<typename T>
class max_value_policy {
public:
  max_value_policy(const T& initial_value): initial_value(initial_value) {}
  T create() const { return initial_value; }
  void update(T& summary, const T& update) const { summary = std::max(summary, update); }
private:
  T initial_value;
};

} // namespace

using max_float_update_tuple_sketch = update_tuple_sketch<float, float, max_value_policy<float>>;

TEST_CASE("tuple sketch: float, custom policy", "[tuple_sketch]") {
  auto update_sketch = max_float_update_tuple_sketch::builder(max_value_policy<float>(5)).build();
  update_sketch.update(1, 1.0f);
  update_sketch.update(1, 2.0f);
  update_sketch.update(2, 10.0f);
  update_sketch.update(3, 3.0f);
  update_sketch.update(3, 7.0f);
//  std::cout << update_sketch.to_string(true);
  int count = 0;
  float sum = 0;
  for (const auto& entry: update_sketch) {
    sum += entry.second;
    ++count;
  }
  REQUIRE(count == 3);
  REQUIRE(sum == 22); // 5 + 10 + 7
}

namespace {

struct three_doubles_update_policy {
  std::tuple<double, double, double> create() const {
    return std::tuple<double, double, double>(0, 0, 0);
  }
  void update(std::tuple<double, double, double>& summary, const std::tuple<double, double, double>& update) const {
    std::get<0>(summary) += std::get<0>(update);
    std::get<1>(summary) += std::get<1>(update);
    std::get<2>(summary) += std::get<2>(update);
  }
};

} // namespace

TEST_CASE("tuple sketch: tuple of doubles", "[tuple_sketch]") {
  using three_doubles_update_tuple_sketch = update_tuple_sketch<three_doubles, three_doubles, three_doubles_update_policy>;
  auto update_sketch = three_doubles_update_tuple_sketch::builder().build();
  update_sketch.update(1, three_doubles(1, 2, 3));
//  std::cout << update_sketch.to_string(true);
  const auto& entry = *update_sketch.begin();
  REQUIRE(std::get<0>(entry.second) == 1.0);
  REQUIRE(std::get<1>(entry.second) == 2.0);
  REQUIRE(std::get<2>(entry.second) == 3.0);

  auto compact_sketch = update_sketch.compact();
//  std::cout << compact_sketch.to_string(true);
  REQUIRE(compact_sketch.get_num_retained() == 1);
}

TEST_CASE("tuple sketch: float, update with different types of keys", "[tuple_sketch]") {
  auto sketch = update_tuple_sketch<float>::builder().build();

  sketch.update(static_cast<uint64_t>(1), 1.0f);
  REQUIRE(sketch.get_num_retained() == 1);

  sketch.update(static_cast<int64_t>(1), 1.0f);
  REQUIRE(sketch.get_num_retained() == 1);

  sketch.update(static_cast<uint32_t>(1), 1.0f);
  REQUIRE(sketch.get_num_retained() == 1);

  sketch.update(static_cast<int32_t>(1), 1.0f);
  REQUIRE(sketch.get_num_retained() == 1);

  sketch.update(static_cast<uint16_t>(1), 1.0f);
  REQUIRE(sketch.get_num_retained() == 1);

  sketch.update(static_cast<int16_t>(1), 1.0f);
  REQUIRE(sketch.get_num_retained() == 1);

  sketch.update(static_cast<uint8_t>(1), 1.0f);
  REQUIRE(sketch.get_num_retained() == 1);

  sketch.update(static_cast<int8_t>(1), 1.0f);
  REQUIRE(sketch.get_num_retained() == 1);

  sketch.update(1.0, 1.0f);
  REQUIRE(sketch.get_num_retained() == 2);

  sketch.update(static_cast<float>(1), 1.0f);
  REQUIRE(sketch.get_num_retained() == 2);

  sketch.update("a", 1.0f);
  REQUIRE(sketch.get_num_retained() == 3);
}

TEST_CASE("filter", "[tuple_sketch]") {
  auto usk = update_tuple_sketch<int>::builder().build();

  { // empty update sketch
    auto sk = usk.filter([](int){return true;});
    REQUIRE(sk.is_empty());
    REQUIRE(sk.is_ordered());
    REQUIRE(sk.get_num_retained() == 0);
  }

  { // empty compact sketch
    auto sk = usk.compact().filter([](int){return true;});
    REQUIRE(sk.is_empty());
    REQUIRE(sk.is_ordered());
    REQUIRE(sk.get_num_retained() == 0);
  }

  usk.update(1, 1);
  usk.update(1, 1);
  usk.update(2, 1);
  usk.update(2, 1);
  usk.update(3, 1);

  { // exact mode update sketch
    auto sk = usk.filter([](int v){return v > 1;});
    REQUIRE_FALSE(sk.is_empty());
    REQUIRE_FALSE(sk.is_ordered());
    REQUIRE_FALSE(sk.is_estimation_mode());
    REQUIRE(sk.get_num_retained() == 2);
  }

  { // exact mode compact sketch
    auto sk = usk.compact().filter([](int v){return v > 1;});
    REQUIRE_FALSE(sk.is_empty());
    REQUIRE(sk.is_ordered());
    REQUIRE_FALSE(sk.is_estimation_mode());
    REQUIRE(sk.get_num_retained() == 2);
  }

  // only keys 1 and 2 had values of 2, which will become 3 after this update
  // some entries are discarded in estimation mode, but these happen to survive
  // the process is deterministic, so the test will always work
  for (int i = 0; i < 10000; ++i) usk.update(i, 1);

  { // estimation mode update sketch
    auto sk = usk.filter([](int v){return v > 2;});
    REQUIRE_FALSE(sk.is_empty());
    REQUIRE_FALSE(sk.is_ordered());
    REQUIRE(sk.is_estimation_mode());
    REQUIRE(sk.get_num_retained() == 2);
  }

  { // estimation mode compact sketch
    auto sk = usk.compact().filter([](int v){return v > 2;});
    REQUIRE_FALSE(sk.is_empty());
    REQUIRE(sk.is_ordered());
    REQUIRE(sk.is_estimation_mode());
    REQUIRE(sk.get_num_retained() == 2);
  }
}

TEST_CASE("tuple sketch: deserialize bounds-checks each entry key", "[tuple_sketch]") {
  // A compact sketch serialized with a narrower summary (float, 4 bytes) and then
  // deserialized as a wider summary (double, 8 bytes). The per-entry stride the reader
  // assumes (8-byte key + 8-byte summary) is larger than the entries actually occupy
  // (8-byte key + 4-byte summary), so the read cursor advances past the end of the buffer.
  // num_entries is read from the preamble and is unaffected, so the entry loop still runs
  // the full count and the per-entry key read walks off the end. This must throw rather
  // than read out of bounds (a heap-buffer-overflow under AddressSanitizer).
  auto update_sketch = update_tuple_sketch<float>::builder().build();
  for (int i = 0; i < 100; ++i) update_sketch.update(i, 1.0f);
  auto bytes = update_sketch.compact().serialize();
  REQUIRE_THROWS_AS(compact_tuple_sketch<double>::deserialize(bytes.data(), bytes.size()),
                    std::out_of_range);
}

TEST_CASE("tuple sketch: deserialize checks the keys", "[tuple_sketch]") {
  // estimation mode image: 3 preamble longs, theta at byte 16, then each entry is an 8-byte key and a 4-byte float
  const size_t theta_offset = 16;
  const size_t entries_offset = 24;
  const size_t stride = sizeof(uint64_t) + sizeof(float);
  using vector_bytes = compact_tuple_sketch<float>::vector_bytes;
  auto get_u64 = [](const vector_bytes& bytes, size_t offset) {
    uint64_t value;
    std::memcpy(&value, bytes.data() + offset, sizeof(value));
    return value;
  };
  auto put_u64 = [](vector_bytes& bytes, size_t offset, uint64_t value) {
    std::memcpy(bytes.data() + offset, &value, sizeof(value));
  };
  auto check_rejected = [](const vector_bytes& bytes) {
    REQUIRE_THROWS_AS(compact_tuple_sketch<float>::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    s.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    REQUIRE_THROWS_AS(compact_tuple_sketch<float>::deserialize(s), std::invalid_argument);
  };

  auto update_sketch = update_tuple_sketch<float>::builder().set_lg_k(5).build();
  for (int i = 0; i < 1000; ++i) update_sketch.update(i, 1.0f);
  REQUIRE(update_sketch.is_estimation_mode());
  const auto ordered = update_sketch.compact(true).serialize();
  const auto unordered = update_sketch.compact(false).serialize();
  REQUIRE(ordered[0] == 3);
  const size_t num_entries = (ordered.size() - entries_offset) / stride;
  REQUIRE(num_entries > 2);
  const uint64_t theta = get_u64(ordered, theta_offset);
  REQUIRE(compact_tuple_sketch<float>::deserialize(ordered.data(), ordered.size()).get_num_retained() == num_entries);
  REQUIRE(compact_tuple_sketch<float>::deserialize(unordered.data(), unordered.size()).get_num_retained() == num_entries);

  SECTION("key of zero") {
    for (const auto* image: {&ordered, &unordered}) {
      auto bytes = *image;
      put_u64(bytes, entries_offset, 0);
      check_rejected(bytes);
    }
  }

  SECTION("key equal to theta") {
    for (const auto* image: {&ordered, &unordered}) {
      auto bytes = *image;
      put_u64(bytes, entries_offset + (num_entries - 1) * stride, theta);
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
    const uint64_t first = get_u64(bytes, entries_offset);
    put_u64(bytes, entries_offset, get_u64(bytes, entries_offset + stride));
    put_u64(bytes, entries_offset + stride, first);
    check_rejected(bytes);
  }

  SECTION("duplicate keys in an ordered image") {
    auto bytes = ordered;
    put_u64(bytes, entries_offset + stride, get_u64(bytes, entries_offset));
    check_rejected(bytes);
  }

  SECTION("an unordered image is not checked for duplicates, but sorting and re-reading it is") {
    auto bytes = unordered;
    put_u64(bytes, entries_offset + stride, get_u64(bytes, entries_offset));
    auto sketch = compact_tuple_sketch<float>::deserialize(bytes.data(), bytes.size());
    REQUIRE(sketch.get_num_retained() == num_entries);
    compact_tuple_sketch<float> sorted(sketch, true);
    check_rejected(sorted.serialize());
  }
}

TEST_CASE("tuple sketch: serialize with a header", "[tuple_sketch]") {
  // with a header, the bytes after it round-trip, and the serde is given the true end of the buffer:
  // one that writes more than it reported must be stopped by its capacity check
  for (int n: {1, 3, 1000}) {
    CAPTURE(n);
    auto update_sketch = update_tuple_sketch<std::string>::builder().build();
    for (int i = 0; i < n; ++i) update_sketch.update(i, std::to_string(i));
    const auto sketch = update_sketch.compact();
    const unsigned header_size = 16;
    const auto bytes = sketch.serialize(header_size);
    const auto copy = compact_tuple_sketch<std::string>::deserialize(bytes.data() + header_size, bytes.size() - header_size);
    REQUIRE(copy.get_num_retained() == sketch.get_num_retained());
    REQUIRE_THROWS_AS(sketch.serialize(header_size, undersized_string_serde()), std::out_of_range);
  }
}


TEST_CASE("tuple sketch: preamble length is checked on deserialize", "[tuple_sketch]") {
  auto update_sketch = update_tuple_sketch<double>::builder().build();
  update_sketch.update(1, 1.0);
  update_sketch.update(2, 1.0);
  const auto valid = update_sketch.compact().serialize();
  REQUIRE(valid[0] == 2);

  auto check = [](const std::vector<uint8_t>& bytes) {
    REQUIRE_THROWS(compact_tuple_sketch<double>::deserialize(bytes.data(), bytes.size()));
    std::stringstream ss;
    ss.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    REQUIRE_THROWS(compact_tuple_sketch<double>::deserialize(ss));
  };

  SECTION("0 preamble longs, header only") {
    std::vector<uint8_t> bytes(valid.begin(), valid.begin() + 8);
    bytes[0] = 0;
    check(bytes);
  }

  SECTION("3 preamble longs, two longs given") {
    std::vector<uint8_t> bytes(valid.begin(), valid.begin() + 16);
    bytes[0] = 3;
    check(bytes);
  }

  SECTION("4 preamble longs") {
    auto bytes = valid;
    bytes[0] = 4;
    check(bytes);
  }
}

TEST_CASE("tuple sketch: deserialize checks theta of a sketch with no entries", "[tuple_sketch]") {
  // with p < 1 an update makes the sketch non-empty even if its key is not retained
  auto update_sketch = update_tuple_sketch<float>::builder().set_p(0.001f).build();
  update_sketch.update(1, 1.0f);
  REQUIRE_FALSE(update_sketch.is_empty());
  REQUIRE(update_sketch.get_num_retained() == 0);
  auto bytes = update_sketch.compact().serialize();
  REQUIRE(bytes.size() == 24); // 3 preamble longs, theta at byte 16
  auto put_theta = [&bytes](uint64_t theta) { std::memcpy(bytes.data() + 16, &theta, sizeof(theta)); };
  auto from_stream = [&bytes]() {
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    s.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    return compact_tuple_sketch<float>::deserialize(s);
  };

  for (const uint64_t theta: {static_cast<uint64_t>(0), theta_constants::MAX_THETA + 1}) {
    CAPTURE(theta);
    put_theta(theta);
    CHECK_THROWS_AS(compact_tuple_sketch<float>::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
    CHECK_THROWS_AS(from_stream(), std::invalid_argument);
  }

  put_theta(1);
  REQUIRE(compact_tuple_sketch<float>::deserialize(bytes.data(), bytes.size()).get_theta64() == 1);
  REQUIRE(from_stream().get_theta64() == 1);
}

TEST_CASE("tuple sketch: tiny sampling probability gives a valid theta", "[tuple_sketch]") {
  auto update_sketch = update_tuple_sketch<float>::builder().set_p(1e-30f).build();
  update_sketch.update(1, 1.0f);
  const auto bytes = update_sketch.compact().serialize();
  const auto sketch = compact_tuple_sketch<float>::deserialize(bytes.data(), bytes.size());
  REQUIRE_FALSE(sketch.is_empty());
  REQUIRE(sketch.get_theta64() == 1);
  REQUIRE(sketch.get_estimate() == 0);
}

} /* namespace datasketches */
