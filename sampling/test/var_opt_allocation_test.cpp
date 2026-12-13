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

#include <var_opt_sketch.hpp>
#include <var_opt_union.hpp>
#include <test_type.hpp>
#include <test_allocator.hpp>
#include "stream_count_check.hpp"

#include <catch2/catch.hpp>

#include <sstream>

namespace datasketches {

using var_opt_test_sketch = var_opt_sketch<test_type, test_allocator<test_type>>;
using var_opt_test_union = var_opt_union<test_type, test_allocator<test_type>>;
using alloc = test_allocator<test_type>;

TEST_CASE("varopt allocation test", "[var_opt_sketch]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  {
    var_opt_test_sketch sk1(10, var_opt_test_sketch::DEFAULT_RESIZE_FACTOR, 0);
    for (int i = 0; i < 100; ++i) sk1.update(i);
    auto bytes1 = sk1.serialize(0, test_type_serde());
    auto sk2 = var_opt_test_sketch::deserialize(bytes1.data(), bytes1.size(), test_type_serde(), 0);

    std::stringstream ss;
    sk1.serialize(ss, test_type_serde());
    auto sk3 = var_opt_test_sketch::deserialize(ss, test_type_serde(), alloc(0));

    var_opt_test_union u1(10, 0);
    u1.update(sk1);
    u1.update(sk2);
    u1.update(sk3);

    auto bytes2 = u1.serialize(0, test_type_serde());
    auto u2 = var_opt_test_union::deserialize(bytes2.data(), bytes2.size(), test_type_serde(), 0);
  }
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}

TEST_CASE( "varopt union: move", "[var_opt_union][test_type]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  {
    uint32_t n = 20;
    uint32_t k = 5;
    var_opt_test_union u(k, 0);
    var_opt_test_sketch sk1(k, var_opt_test_sketch::DEFAULT_RESIZE_FACTOR, 0);
    var_opt_test_sketch sk2(k, var_opt_test_sketch::DEFAULT_RESIZE_FACTOR, 0);

    // move updates
    for (int i = 0; i < (int) n; ++i) {
      sk1.update(i);
      sk2.update(-i);
    }
    REQUIRE(sk1.get_n() == n);
    REQUIRE(sk2.get_n() == n);

    // move unions
    u.update(std::move(sk2));
    u.update(std::move(sk1));
    REQUIRE(u.get_result().get_n() == 2 * n);

    // move constructor
    var_opt_test_union u2(std::move(u));
    REQUIRE(u2.get_result().get_n() == 2 * n);

    // move assignment
    var_opt_test_union u3(k, 0);
    u3 = std::move(u2);
    REQUIRE(u3.get_result().get_n() == 2 * n);
  }
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}


TEST_CASE("varopt: stream reader allocates as the data arrives", "[var_opt_sketch]") {
  for (int n: {5, 100}) { // warmup and full
    CAPTURE(n);
    var_opt_test_sketch sketch(10, var_opt_test_sketch::DEFAULT_RESIZE_FACTOR, 0);
    for (int i = 0; i < n; ++i) sketch.update(i, 1.0 + i);
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    sketch.serialize(s, test_type_serde());
    check_stream_counts(s.str(), [](std::istream& is) { var_opt_test_sketch::deserialize(is, test_type_serde(), alloc(0)); });
    var_opt_test_union u(10, 0);
    u.update(sketch);
    std::stringstream su(std::ios::in | std::ios::out | std::ios::binary);
    u.serialize(su, test_type_serde());
    check_stream_counts(su.str(), [](std::istream& is) { var_opt_test_union::deserialize(is, test_type_serde(), alloc(0)); });
  }
  // a consistent warmup header with h = n = 2^24 and no weights or items in the stream
  var_opt_test_sketch sketch(10, var_opt_test_sketch::DEFAULT_RESIZE_FACTOR, 0);
  for (int i = 0; i < 5; ++i) sketch.update(i, 1.0 + i);
  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  sketch.serialize(s, test_type_serde());
  std::string image = s.str().substr(0, 24);
  const uint32_t k = 1 << 30;
  const uint64_t n = 1 << 24;
  const uint32_t h = 1 << 24;
  std::memcpy(&image[4], &k, sizeof(k));
  std::memcpy(&image[8], &n, sizeof(n));
  std::memcpy(&image[16], &h, sizeof(h));
  test_allocator_limit limit(64LL << 20);
  std::istringstream is(image, std::ios::in | std::ios::binary);
  REQUIRE_THROWS(var_opt_test_sketch::deserialize(is, test_type_serde(), alloc(0)));
  REQUIRE(test_allocator_rejected == 0);
}

TEST_CASE("varopt: bytes reader allocates no more than the image holds", "[var_opt_sketch]") {
  for (int n: {5, 100}) { // warmup and full
    CAPTURE(n);
    var_opt_test_sketch sketch(10, var_opt_test_sketch::DEFAULT_RESIZE_FACTOR, 0);
    for (int i = 0; i < n; ++i) sketch.update(i, 1.0 + i);
    const auto sketch_bytes = sketch.serialize(0, test_type_serde());
    check_byte_counts(std::vector<uint8_t>(sketch_bytes.begin(), sketch_bytes.end()), [](const uint8_t* data, size_t size) {
      var_opt_test_sketch::deserialize(data, size, test_type_serde(), alloc(0));
    });
    var_opt_test_union u(10, 0);
    u.update(sketch);
    const auto union_bytes = u.serialize(0, test_type_serde());
    check_byte_counts(std::vector<uint8_t>(union_bytes.begin(), union_bytes.end()), [](const uint8_t* data, size_t size) {
      var_opt_test_union::deserialize(data, size, test_type_serde(), alloc(0));
    });
  }
  // a consistent full-mode header with h + r = k = 2^28 + h, and the original items only
  var_opt_test_sketch sketch(10, var_opt_test_sketch::DEFAULT_RESIZE_FACTOR, 0);
  for (int i = 0; i < 100; ++i) sketch.update(i, 1.0 + i);
  auto bytes = sketch.serialize(0, test_type_serde());
  uint32_t h;
  std::memcpy(&h, &bytes[16], sizeof(h));
  const uint32_t r = 1 << 28;
  const uint32_t k = h + r;
  const uint64_t n = uint64_t(1) << 40; // full mode needs n > k
  std::memcpy(&bytes[4], &k, sizeof(k));
  std::memcpy(&bytes[8], &n, sizeof(n));
  std::memcpy(&bytes[20], &r, sizeof(r));
  test_allocator_limit limit(64LL << 20);
  REQUIRE_THROWS_AS(var_opt_test_sketch::deserialize(bytes.data(), bytes.size(), test_type_serde(), alloc(0)),
      std::out_of_range);
  REQUIRE(test_allocator_rejected == 0);
}

TEST_CASE("varopt union: the marks of a gadget that fails to deserialize are freed with their size",
    "[var_opt_union]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  {
    // a union of 5 items with k = 10 holds a gadget in warmup mode, with marks
    var_opt_test_sketch sketch(10, var_opt_test_sketch::DEFAULT_RESIZE_FACTOR, 0);
    for (int i = 0; i < 5; ++i) sketch.update(i, 1.0 + i);
    var_opt_test_union u(10, 0);
    u.update(sketch);
    auto bytes = u.serialize(0, test_type_serde());
    // cut the last item short: the marks are allocated before the items fail to read
    bytes.resize(bytes.size() - 1);
    REQUIRE_THROWS(var_opt_test_union::deserialize(bytes.data(), bytes.size(), test_type_serde(), alloc(0)));
  }
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}

}
