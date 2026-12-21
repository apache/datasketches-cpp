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

#include <ebpps_sketch.hpp>
#include <test_type.hpp>
#include <test_allocator.hpp>
#include "stream_count_check.hpp"

#include <catch2/catch.hpp>

#include <cstring>
#include <limits>
#include <sstream>
#include <string>
#include <vector>

// An allocator outside the datasketches namespace, as an application's would be: argument-dependent
// lookup finds no swap() in its namespace.
namespace ebpps_test_alloc {

template<typename T>
struct plain_allocator {
  using value_type = T;
  plain_allocator() = default;
  template<typename U>
  plain_allocator(const plain_allocator<U>&) {}
  T* allocate(std::size_t n) { return static_cast<T*>(::operator new(n * sizeof(T))); }
  void deallocate(T* p, std::size_t) { ::operator delete(p); }
};
template<typename T, typename U>
bool operator==(const plain_allocator<T>&, const plain_allocator<U>&) { return true; }
template<typename T, typename U>
bool operator!=(const plain_allocator<T>&, const plain_allocator<U>&) { return false; }

} // namespace ebpps_test_alloc

namespace datasketches {

using ebpps_test_sketch = ebpps_sketch<test_type, test_allocator<test_type>>;
using alloc = test_allocator<test_type>;

TEST_CASE("ebpps allocation test", "[ebpps_sketch][test_type]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  {
    ebpps_test_sketch sk1(10, 0);
    for (int i = 0; i < 100; ++i)
      sk1.update(i);
    auto bytes1 = sk1.serialize(0, test_type_serde());
    auto sk2 = ebpps_test_sketch::deserialize(bytes1.data(), bytes1.size(), test_type_serde(), 0);

    std::stringstream ss;
    sk1.serialize(ss, test_type_serde());
    auto sk3 = ebpps_test_sketch::deserialize(ss, test_type_serde(), alloc(0));

    sk1.merge(sk2); // same size into sk1
    sk3.merge(sk1); // larger into sk3

    auto bytes2 = sk1.serialize(0, test_type_serde());
    auto sk4 = ebpps_test_sketch::deserialize(bytes2.data(), bytes2.size(), test_type_serde(), 0);
  }
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}

TEST_CASE( "ebpps merge", "[ebpps_sketch][test_type]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  {
    uint32_t n = 20;
    uint32_t k = 5;
    ebpps_test_sketch sk1(k, 0);
    ebpps_test_sketch sk2(k, 0);

    // move updates
    for (int i = 0; i < (int) n; ++i) {
      sk1.update(i);
      sk2.update(-i);
      sk1.update(n + i); // sk1 heavier than sk2
    }
    REQUIRE(sk1.get_n() == 2 * n);
    REQUIRE(sk2.get_n() == n);

    // move merge -- lighter into heavier
    sk1.merge(std::move(sk2));
    REQUIRE(sk1.get_n() == 3 * n);

    // move constructor
    ebpps_test_sketch sk3(std::move(sk1));
    REQUIRE(sk3.get_n() == 3 * n);

    // move assignment
    ebpps_test_sketch sk4(k, 0);
    sk4 = std::move(sk2);
    REQUIRE(sk4.get_n() == n);

    // move merge -- heavier into lighter
    sk4.merge(sk3);
    REQUIRE(sk4.get_n() == 4 * n);
  }
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}

TEST_CASE("ebpps merge heavier sketch by const reference with an application allocator", "[ebpps_sketch]") {
  using sketch = ebpps_sketch<int, ebpps_test_alloc::plain_allocator<int>>;
  sketch light(5);
  sketch heavy(5);
  for (int i = 0; i < 10; ++i) light.update(i);
  for (int i = 0; i < 100; ++i) heavy.update(i, 2.0);
  const sketch& heavy_ref = heavy;
  light.merge(heavy_ref);
  REQUIRE(light.get_n() == 110);
  REQUIRE(light.get_cumulative_weight() == Approx(210.0));
  REQUIRE(heavy.get_n() == 100);
}

TEST_CASE("ebpps: to_string and items_to_string with an application allocator", "[ebpps_sketch]") {
  using sketch = ebpps_sketch<int, ebpps_test_alloc::plain_allocator<int>>;
  sketch sk(5);
  for (int i = 0; i < 10; ++i) sk.update(i);
  REQUIRE(sk.to_string().find("### EBPPS Sketch SUMMARY:") != std::string::npos);
  REQUIRE(sk.items_to_string().find("   partial: ") != std::string::npos);
}


TEST_CASE("ebpps: stream reader allocates as the data arrives", "[ebpps_sketch][test_type]") {
  ebpps_test_sketch sketch(10, 0);
  for (int i = 0; i < 100; ++i) sketch.update(i, 1.0 + i);
  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  sketch.serialize(s, test_type_serde());
  check_stream_counts(s.str(), [](std::istream& is) { ebpps_test_sketch::deserialize(is, test_type_serde(), alloc(0)); });
  // k = 2^30 and C = 2^25 with no items in the stream
  std::string image = s.str().substr(0, 48);
  const uint32_t k = 1 << 30;
  const double c = static_cast<double>(1 << 25);
  std::memcpy(&image[4], &k, sizeof(k));
  std::memcpy(&image[40], &c, sizeof(c));
  test_allocator_limit limit(64LL << 20);
  std::istringstream is(image, std::ios::in | std::ios::binary);
  REQUIRE_THROWS(ebpps_test_sketch::deserialize(is, test_type_serde(), alloc(0)));
  REQUIRE(test_allocator_rejected == 0);
}

namespace {

std::vector<uint8_t> ebpps_test_image(uint32_t k, int num_items) {
  ebpps_test_sketch sketch(k, 0);
  for (int i = 0; i < num_items; ++i) sketch.update(i, 1.0 + i);
  const auto bytes = sketch.serialize(0, test_type_serde());
  return std::vector<uint8_t>(bytes.begin(), bytes.end());
}

ebpps_test_sketch deserialize_ebpps(const std::vector<uint8_t>& bytes, bool stream) {
  if (!stream) return ebpps_test_sketch::deserialize(bytes.data(), bytes.size(), test_type_serde(), alloc(0));
  std::istringstream is(std::string(reinterpret_cast<const char*>(bytes.data()), bytes.size()), std::ios::binary);
  return ebpps_test_sketch::deserialize(is, test_type_serde(), alloc(0));
}

template<typename V>
void write_at(std::vector<uint8_t>& bytes, size_t offset, V value) {
  std::memcpy(&bytes[offset], &value, sizeof(value));
}

// writes value at offset and checks that the image is rejected
template<typename V>
void check_rejected(const std::vector<uint8_t>& image, size_t offset, V value, bool stream) {
  CAPTURE(offset, value);
  auto bytes = image;
  write_at(bytes, offset, value);
  REQUIRE_THROWS_AS(deserialize_ebpps(bytes, stream), std::invalid_argument);
}

// offsets in a non-empty image
const size_t K_OFFSET = 4;
const size_t N_OFFSET = 8;
const size_t CUMULATIVE_WT_OFFSET = 16;
const size_t WT_MAX_OFFSET = 24;
const size_t RHO_OFFSET = 32;
const size_t C_OFFSET = 40;

} // namespace

TEST_CASE("ebpps: bytes reader allocates no more than the image holds", "[ebpps_sketch][test_type]") {
  check_byte_counts(ebpps_test_image(10, 100), [](const uint8_t* data, size_t size) {
    ebpps_test_sketch::deserialize(data, size, test_type_serde(), alloc(0));
  });
  // k = 2^30 and C = 2^25 with the original items only
  auto bytes = ebpps_test_image(10, 100);
  write_at(bytes, K_OFFSET, uint32_t(1) << 30);
  write_at(bytes, C_OFFSET, static_cast<double>(1 << 25));
  test_allocator_limit limit(64LL << 20);
  REQUIRE_THROWS_AS(deserialize_ebpps(bytes, false), std::out_of_range);
  REQUIRE(test_allocator_rejected == 0);
}

TEST_CASE("ebpps: a new or empty sketch does not reserve all of a large k", "[ebpps_sketch][test_type]") {
  test_allocator_limit limit(64LL << 20);
  const uint32_t k = 1 << 30;
  ebpps_test_sketch sketch(k, 0);
  REQUIRE(test_allocator_rejected == 0);
  const auto bytes = sketch.serialize(0, test_type_serde());
  const std::vector<uint8_t> image(bytes.begin(), bytes.end());
  const bool stream = GENERATE(false, true);
  CAPTURE(stream);
  const auto copy = deserialize_ebpps(image, stream);
  REQUIRE(copy.is_empty());
  REQUIRE(copy.get_k() == k);
  REQUIRE(test_allocator_rejected == 0);
}

TEST_CASE("ebpps: deserialize checks the header and C", "[ebpps_sketch][test_type]") {
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const double inf = std::numeric_limits<double>::infinity();
  const auto image = ebpps_test_image(10, 100);
  for (bool stream: {false, true}) {
    CAPTURE(stream);
    REQUIRE_NOTHROW(deserialize_ebpps(image, stream));
    check_rejected(image, N_OFFSET, uint64_t(0), stream); // n = 0 in a non-empty image
    for (double value: {nan, -1.0, inf}) {
      check_rejected(image, CUMULATIVE_WT_OFFSET, value, stream);
      check_rejected(image, WT_MAX_OFFSET, value, stream);
    }
    for (double value: {nan, -0.5, 1.5, inf, -inf}) check_rejected(image, RHO_OFFSET, value, stream);
    for (double value: {nan, -1.0, inf, 1e300}) check_rejected(image, C_OFFSET, value, stream);
    // the sample holds about 10 items, more than C < k + 1 allows with k = 5
    check_rejected(image, K_OFFSET, uint32_t(5), stream);
  }
}

} // namespace datasketches
