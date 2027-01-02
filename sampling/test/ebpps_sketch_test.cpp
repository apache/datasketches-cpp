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
#include <postfix_increment_check.hpp>

#include <catch2/catch.hpp>

#include <algorithm>
#include <cstring>
#include <vector>
#include <string>
#include <sstream>
#include <fstream>
#include <cmath>
#include <random>
#include <stdexcept>
#include <limits>

namespace datasketches {

static constexpr double EPS = 1e-13;

static ebpps_sketch<int> create_unweighted_sketch(uint32_t k, uint64_t n) {
  ebpps_sketch<int> sk(k);
  for (uint64_t i = 0; i < n; ++i) {
    sk.update(static_cast<int>(i), 1.0);
  }
  return sk;
}

template<typename T, typename A>
static void check_if_equal(ebpps_sketch<T, A>& sk1, ebpps_sketch<T, A>& sk2) {
  REQUIRE(sk1.get_k() == sk2.get_k());
  REQUIRE(sk1.get_n() == sk2.get_n());
  REQUIRE(sk1.get_c() == sk2.get_c());
  REQUIRE(sk1.get_cumulative_weight() == sk2.get_cumulative_weight());

  auto it1 = sk1.begin();
  auto it2 = sk2.begin();
  size_t count = 0;

  while ((it1 != sk1.end()) && (it2 != sk2.end())) {
    REQUIRE(*it1 == *it2);
    ++it1;
    ++it2;
    ++count;
  }

  REQUIRE(((count == std::floor(sk1.get_c())) || (count == std::ceil(sk1.get_c()))));

  // if c != floor(c) one sketch may not have reached the end,
  // but that's not testable from the external API
}

TEST_CASE("ebpps sketch: invalid k", "[ebpps_sketch]") {
  REQUIRE_THROWS_AS(ebpps_sketch<int>(0), std::invalid_argument);
  REQUIRE_THROWS_AS(ebpps_sketch<int>(ebpps_constants::MAX_K + 1), std::invalid_argument);
}

TEST_CASE("ebpps sketch: invalid weights", "[ebpps_sketch]") {
  uint32_t k = 100;
  ebpps_sketch<int> sk = create_unweighted_sketch(k, 3);
  REQUIRE(sk.get_n() == 3);
  REQUIRE(sk.get_cumulative_weight() == 3.0);
  sk.update(-1, 0.0); // no-op
  REQUIRE(sk.get_n() == 3);
  REQUIRE(sk.get_cumulative_weight() == 3.0);

  REQUIRE_THROWS_AS(sk.update(-2, -1.0), std::invalid_argument);

  ebpps_sketch<float> sk2(k);
  REQUIRE_THROWS_AS(sk2.update(-2, std::numeric_limits<float>::infinity()), std::invalid_argument);
  REQUIRE_THROWS_AS(sk2.update(-2, nanf("")), std::invalid_argument);
}

TEST_CASE("ebpps sketch: insert items", "[ebpps_sketch]") {
  size_t n = 0;
  uint32_t k = 5;
  ebpps_sketch<int> sk = create_unweighted_sketch(k, n);
  REQUIRE(sk.get_allocator() == std::allocator<int>());
  REQUIRE(sk.get_k() == k);
  REQUIRE(sk.get_n() == 0);
  REQUIRE(sk.get_c() == 0.0);
  REQUIRE(sk.get_cumulative_weight() == 0.0);
  REQUIRE(sk.is_empty());

  n = k;
  sk = create_unweighted_sketch(k, n);
  REQUIRE_FALSE(sk.is_empty());
  REQUIRE(sk.get_n() == n);
  REQUIRE(sk.get_cumulative_weight() == static_cast<double>(n));
  for (int val : sk.get_result())
    REQUIRE(val < static_cast<int>(n));

  n = k * 10;
  sk = create_unweighted_sketch(k, n);
  REQUIRE_FALSE(sk.is_empty());
  REQUIRE(sk.get_n() == n);
  REQUIRE(sk.get_cumulative_weight() == static_cast<double>(n));
  
  auto result = sk.get_result();
  REQUIRE(result.size() == sk.get_k()); // uniform weights so should be exactly k
  for (int val : sk.get_result())
    REQUIRE(val < static_cast<int>(n));
}

TEST_CASE("ebpps sketch: serialize/deserialize string", "[ebpps_sketch]") {
  // since C <= k we don't have the usual sketch notion of exact vs estimation
  // mode at any time. The only real serializaiton cases are empty and non-empty
  // with and without a partial item
  uint32_t k = 10;
  ebpps_sketch<std::string> sk(k);

  // empty  
  auto bytes = sk.serialize();
  REQUIRE(bytes.size() == sk.get_serialized_size_bytes());
  REQUIRE_THROWS_AS(ebpps_sketch<std::string>::deserialize(bytes.data(), bytes.size()-1), std::out_of_range);
  auto sk_bytes = ebpps_sketch<std::string>::deserialize(bytes.data(), bytes.size());
  check_if_equal(sk, sk_bytes);

  std::stringstream ss(std::ios::in | std::ios::out | std::ios::binary);
  sk.serialize(ss);
  auto sk_stream = ebpps_sketch<std::string>::deserialize(ss);
  check_if_equal(sk, sk_stream);
  check_if_equal(sk_bytes, sk_stream); // should be redundant

  for (uint32_t i = 0; i < k; ++i)
    sk.update(std::to_string(i));

  // non-empty, no partial item
  bytes = sk.serialize();
  REQUIRE(bytes.size() == sk.get_serialized_size_bytes());
  REQUIRE_THROWS_AS(ebpps_sketch<std::string>::deserialize(bytes.data(), bytes.size()-1), std::out_of_range);
  sk_bytes = ebpps_sketch<std::string>::deserialize(bytes.data(), bytes.size());
  check_if_equal(sk, sk_bytes);

  ss.str("");
  sk.serialize(ss);
  sk_stream = ebpps_sketch<std::string>::deserialize(ss);
  check_if_equal(sk, sk_stream);
  check_if_equal(sk_bytes, sk_stream); // should be redundant

  // non-empty with partial item
  sk.update(std::to_string(2 * k), 2.5);
  REQUIRE(sk.get_cumulative_weight() == Approx(k + 2.5).margin(EPS));
  bytes = sk.serialize();
  REQUIRE(bytes.size() == sk.get_serialized_size_bytes());
  REQUIRE_THROWS_AS(ebpps_sketch<std::string>::deserialize(bytes.data(), bytes.size()-1), std::out_of_range);
  sk_bytes = ebpps_sketch<std::string>::deserialize(bytes.data(), bytes.size());
  check_if_equal(sk, sk_bytes);

  ss.str("");
  sk.serialize(ss);
  sk_stream = ebpps_sketch<std::string>::deserialize(ss);
  check_if_equal(sk, sk_stream);
  check_if_equal(sk_bytes, sk_stream); // should be redundant
}

TEST_CASE("ebpps sketch: serialize/deserialize ints", "[ebpps_sketch]") {
  uint32_t k = 10;
  ebpps_sketch<uint32_t> sk(k);

  for (uint32_t i = 0; i < k; ++i)
    sk.update(i);
  sk.update(2 * k, 3.5);
  REQUIRE(sk.get_cumulative_weight() == Approx(k + 3.5).margin(EPS));

  auto bytes = sk.serialize();
  REQUIRE(bytes.size() == sk.get_serialized_size_bytes());
  REQUIRE_THROWS_AS(ebpps_sketch<uint32_t>::deserialize(bytes.data(), bytes.size()-1), std::out_of_range);
  auto sk_bytes = ebpps_sketch<uint32_t>::deserialize(bytes.data(), bytes.size());
  check_if_equal(sk, sk_bytes);

  std::stringstream ss(std::ios::in | std::ios::out | std::ios::binary);
  sk.serialize(ss);
  auto sk_stream = ebpps_sketch<uint32_t>::deserialize(ss);
  check_if_equal(sk, sk_stream);
  check_if_equal(sk_bytes, sk_stream); // should be redundant

  sk.reset();
  REQUIRE(sk.get_k() == k);
  REQUIRE(sk.get_n() == 0);
  REQUIRE(sk.get_c() == 0.0);
  REQUIRE(sk.get_cumulative_weight() == 0.0);
  REQUIRE(sk.is_empty());
}

TEST_CASE("ebpps sketch: merge large into small", "[ebpps_sketch]") {
  uint32_t k = 100;

  // lvalue merge  
  ebpps_sketch<int> sk1(k / 2);
  sk1.update(-1, k / 10.0); // one heavy item, but less than sk2 weight  
  ebpps_sketch<int> sk2 = create_unweighted_sketch(k, k);

  sk1.merge(sk2);
  REQUIRE(sk1.get_k() == k / 2);
  REQUIRE(sk1.get_n() == k + 1);
  REQUIRE(sk1.get_c() < k);
  REQUIRE(sk1.get_cumulative_weight() == Approx(1.1 * k).margin(EPS));
  
  // rvalue merge
  sk1 = create_unweighted_sketch(k / 2, 0);
  sk1.update(-1, k / 4.0);
  sk1.update(-2, k / 8.0);
  // sk2 should have been unchanged
  REQUIRE(sk2.get_n() == k);
  REQUIRE(sk2.get_c() == Approx(k).margin(EPS));

  sk1.merge(std::move(sk2));
  REQUIRE(sk1.get_k() == k / 2);
  REQUIRE(sk1.get_n() == k + 2);
  REQUIRE(sk1.get_c() < k);
  // cumulative weight is now (1.5 + 0.2) k
  REQUIRE(sk1.get_cumulative_weight() == Approx(1.375 * k).margin(EPS));
}

TEST_CASE("ebpps sketch: merge small into large", "[ebpps_sketch]") {
  uint32_t k = 100;

  // lvalue merge  
  ebpps_sketch<int> sk1 = create_unweighted_sketch(k, k);
  ebpps_sketch<int> sk2(k / 2);
  sk2.update(-1, k / 10.0); // one heavy item, but less than sk1 weight

  sk1.merge(sk2);
  REQUIRE(sk1.get_k() == k / 2);
  REQUIRE(sk1.get_n() == k + 1);
  REQUIRE(sk1.get_c() < k);
  REQUIRE(sk1.get_cumulative_weight() == Approx(1.1 * k).margin(EPS));
  
  // rvalue merge
  sk1 = create_unweighted_sketch(k, 3 * k / 2);
  // sk2 should have been unchanged
  REQUIRE(sk2.get_n() == 1);
  REQUIRE(sk2.get_c() == 1.0);
  sk2.update(-2, k / 10.0);

  sk1.merge(std::move(sk2));
  REQUIRE(sk1.get_k() == k / 2);
  REQUIRE(sk1.get_n() == (3 * k / 2) + 2);
  REQUIRE(sk1.get_c() < k);
  // cumulative weight is now (1.5 + 0.2) k
  REQUIRE(sk1.get_cumulative_weight() == Approx(1.7 * k).margin(EPS));
}

TEST_CASE("ebpps sketch: merge into an empty sketch with a smaller k", "[ebpps_sketch]") {
  const uint32_t small_k = 3;
  const bool weighted = GENERATE(false, true);
  const bool rvalue = GENERATE(false, true);

  ebpps_sketch<int> sk(10);
  for (int i = 0; i < 100; ++i) sk.update(i, weighted ? 1.0 + i % 4 : 1.0);
  const double total_wt = sk.get_cumulative_weight();

  ebpps_sketch<int> target(small_k);
  if (rvalue) {
    target.merge(ebpps_sketch<int>(sk));
  } else {
    target.merge(sk);
    // the lvalue argument is unchanged
    REQUIRE(sk.get_k() == 10);
    REQUIRE(sk.get_c() == Approx(10).margin(EPS));
  }

  REQUIRE(target.get_k() == small_k);
  REQUIRE(target.get_n() == 100);
  REQUIRE(target.get_cumulative_weight() == total_wt);
  REQUIRE(target.get_c() == Approx(small_k).margin(EPS));
  REQUIRE(target.get_result().size() <= small_k);

  auto bytes = target.serialize();
  REQUIRE(bytes.size() == target.get_serialized_size_bytes());
  auto from_bytes = ebpps_sketch<int>::deserialize(bytes.data(), bytes.size());
  REQUIRE(from_bytes.serialize() == bytes);

  std::stringstream ss(std::ios::in | std::ios::out | std::ios::binary);
  target.serialize(ss);
  auto from_stream = ebpps_sketch<int>::deserialize(ss);
  REQUIRE(from_stream.serialize() == bytes);

  // further updates work on the merged sketch and on the deserialized one
  for (int i = 100; i < 120; ++i) {
    target.update(i, 2.0);
    from_bytes.update(i, 2.0);
    REQUIRE(target.get_c() == Approx(small_k).margin(EPS));
    REQUIRE(from_bytes.get_c() == Approx(small_k).margin(EPS));
  }
  REQUIRE(target.get_n() == 120);
  REQUIRE(target.get_cumulative_weight() == Approx(total_wt + 40.0).margin(EPS));
}

TEST_CASE("ebpps sketch: merge into an empty sketch keeps a sample that fits", "[ebpps_sketch]") {
  // not full: one heavy item limits C to 14 / 10, which is below the smaller k
  ebpps_sketch<int> sk(10);
  sk.update(0, 10.0);
  for (int i = 1; i < 5; ++i) sk.update(i, 1.0);
  const auto items = sk.items_to_string();

  ebpps_sketch<int> smaller(3);
  smaller.merge(sk);
  REQUIRE(smaller.get_k() == 3);
  REQUIRE(smaller.get_c() == sk.get_c());
  REQUIRE(smaller.items_to_string() == items);

  // full, with equal and larger k
  const ebpps_sketch<int> full = create_unweighted_sketch(10, 100);
  for (uint32_t k : {10u, 20u}) {
    ebpps_sketch<int> target(k);
    target.merge(full);
    REQUIRE(target.get_k() == 10);
    REQUIRE(target.serialize() == full.serialize());
  }
}

TEST_CASE("ebpps sketch: merge keeps the max weight", "[ebpps_sketch]") {
  const uint32_t k = 10;
  const uint64_t n = 1000;
  const double heavy_wt = 500.0;

  // reference: a single sketch fed every item, where the heavy item limits rho to 1 / heavy_wt
  ebpps_sketch<int> ref = create_unweighted_sketch(k, n);
  ref.update(-1, heavy_wt);
  ref.update(static_cast<int>(n), 1.0);
  REQUIRE(ref.get_c() == Approx((n + 1 + heavy_wt) / heavy_wt).margin(EPS));

  ebpps_sketch<int> heavy(k);
  heavy.update(-1, heavy_wt);

  // heavy item in the sketch being merged in, lvalue and rvalue
  ebpps_sketch<int> sk1 = create_unweighted_sketch(k, n);
  sk1.merge(heavy);
  sk1.update(static_cast<int>(n), 1.0);
  REQUIRE(sk1.get_c() == Approx(ref.get_c()).margin(EPS));

  ebpps_sketch<int> sk2 = create_unweighted_sketch(k, n);
  sk2.merge(ebpps_sketch<int>(heavy));
  sk2.update(static_cast<int>(n), 1.0);
  REQUIRE(sk2.get_c() == Approx(ref.get_c()).margin(EPS));

  // heavy item in the target sketch, which has the smaller cumulative weight, lvalue and rvalue
  ebpps_sketch<int> light = create_unweighted_sketch(k, n);
  ebpps_sketch<int> sk3(heavy);
  sk3.merge(light);
  sk3.update(static_cast<int>(n), 1.0);
  REQUIRE(sk3.get_c() == Approx(ref.get_c()).margin(EPS));

  ebpps_sketch<int> sk4(heavy);
  sk4.merge(std::move(light));
  sk4.update(static_cast<int>(n), 1.0);
  REQUIRE(sk4.get_c() == Approx(ref.get_c()).margin(EPS));
}

TEST_CASE("ebpps sketch: merge where rounding puts theta above 1", "[ebpps_sketch]") {
  // In exact arithmetic each merged item's theta is 1.0 here; in doubles it rounds to 1.0000000000000002.
  ebpps_sketch<std::string> a(5);
  ebpps_sketch<std::string> b(5);
  for (int i = 0; i < 3; ++i) {
    a.update("a" + std::to_string(i), 0.1);
    b.update("b" + std::to_string(i), 0.1);
  }
  a.merge(b);
  REQUIRE(a.get_n() == 6);
  REQUIRE(a.get_cumulative_weight() == Approx(0.6).margin(EPS));
  REQUIRE(a.get_c() == Approx(5.0).margin(EPS));
}

TEST_CASE("ebpps sketch: random merges do not throw", "[ebpps_sketch]") {
  std::mt19937_64 rand(1);
  std::uniform_int_distribution<uint32_t> k_dist(1, 50);
  std::uniform_int_distribution<int> n_dist(1, 200);
  std::uniform_real_distribution<double> unit_dist(0.0, 1.0);
  for (int t = 0; t < 2000; ++t) {
    const uint32_t k = k_dist(rand);
    ebpps_sketch<int> a(k);
    ebpps_sketch<int> b(k);
    const int n_a = n_dist(rand);
    const int n_b = n_dist(rand);
    double total_wt = 0.0;
    for (int i = 0; i < n_a; ++i) {
      const double wt = 0.001 + (unit_dist(rand) * 1000);
      a.update(i, wt);
      total_wt += wt;
    }
    for (int i = 0; i < n_b; ++i) {
      const double wt = 0.001 + (unit_dist(rand) * 1000);
      b.update(-i - 1, wt);
      total_wt += wt;
    }
    a.merge(b);
    REQUIRE(a.get_n() == static_cast<uint64_t>(n_a + n_b));
    REQUIRE(a.get_cumulative_weight() == Approx(total_wt).margin(total_wt * EPS));
    // C is a sum of many scaled terms, so allow a relative rounding error
    REQUIRE(a.get_c() <= k * (1 + 1e-12));
  }
}

TEST_CASE("ebpps sketch: update with weights near the top of the double range", "[ebpps_sketch]") {
  // 1 / weight loses precision for these weights, so rho * weight can round to just above 1.0
  for (double wt : {5.5e307, 1.1e308, 1.7e308}) {
    ebpps_sketch<int> sk(10);
    sk.update(1, wt);
    REQUIRE(sk.get_n() == 1);
    REQUIRE(sk.get_c() == 1.0);
    REQUIRE(sk.get_result().size() == 1);
  }

  // a heavier second item downsamples the first one to half an item
  ebpps_sketch<int> sk(10);
  sk.update(1, 5.5e307);
  sk.update(2, 1.1e308);
  REQUIRE(sk.get_n() == 2);
  REQUIRE(sk.get_c() == Approx(1.5).margin(EPS));
  // the heavier item is always kept
  auto result = sk.get_result();
  REQUIRE(std::find(result.begin(), result.end(), 2) != result.end());
}

TEST_CASE("ebpps sketch: update rejects a cumulative weight that is not finite", "[ebpps_sketch]") {
  const double wt = 1e307;
  ebpps_sketch<int> sk(10);
  for (int i = 0; i < 17; ++i) sk.update(i, wt);
  REQUIRE(std::isfinite(sk.get_cumulative_weight()));
  const auto before = sk.serialize();

  // the 18th item would make the cumulative weight infinite
  REQUIRE_THROWS_AS(sk.update(17, wt), std::invalid_argument);
  REQUIRE(sk.serialize() == before);
  REQUIRE(sk.get_n() == 17);
  REQUIRE(sk.get_c() == Approx(10).margin(EPS));
  REQUIRE(sk.get_result().size() == 10);

  // the sketch is still usable
  sk.update(17, 1.0);
  REQUIRE(sk.get_n() == 18);
  REQUIRE(sk.get_result().size() == 10);
}

TEST_CASE("ebpps sketch: merge rejects a cumulative weight that is not finite", "[ebpps_sketch]") {
  const double wt = 1e307;
  ebpps_sketch<int> light(10);
  ebpps_sketch<int> heavy(10);
  for (int i = 0; i < 9; ++i) light.update(i, wt);
  for (int i = 0; i < 12; ++i) heavy.update(100 + i, wt);
  const auto light_bytes = light.serialize();
  const auto heavy_bytes = heavy.serialize();

  // both directions, since merge swaps the sketches when the other one is heavier
  REQUIRE_THROWS_AS(light.merge(heavy), std::invalid_argument);
  REQUIRE(light.serialize() == light_bytes);
  REQUIRE_THROWS_AS(heavy.merge(light), std::invalid_argument);
  REQUIRE(heavy.serialize() == heavy_bytes);

  ebpps_sketch<int> heavy_copy(heavy);
  REQUIRE_THROWS_AS(light.merge(std::move(heavy_copy)), std::invalid_argument);
  REQUIRE(light.serialize() == light_bytes);
  REQUIRE(heavy_copy.serialize() == heavy_bytes);

  ebpps_sketch<int> light_copy(light);
  REQUIRE_THROWS_AS(heavy.merge(std::move(light_copy)), std::invalid_argument);
  REQUIRE(heavy.serialize() == heavy_bytes);
  REQUIRE(light_copy.serialize() == light_bytes);

  // sketches with different k: k is unchanged too
  ebpps_sketch<int> small_k(5);
  for (int i = 0; i < 9; ++i) small_k.update(300 + i, wt);
  const auto small_k_bytes = small_k.serialize();
  REQUIRE_THROWS_AS(heavy.merge(small_k), std::invalid_argument);
  REQUIRE(heavy.get_k() == 10);
  REQUIRE(heavy.serialize() == heavy_bytes);
  REQUIRE_THROWS_AS(small_k.merge(heavy), std::invalid_argument);
  REQUIRE(small_k.get_k() == 5);
  REQUIRE(small_k.serialize() == small_k_bytes);

  // a merge that stays finite still works
  ebpps_sketch<int> small(10);
  for (int i = 0; i < 5; ++i) small.update(200 + i, wt);
  light.merge(small);
  REQUIRE(light.get_n() == 14);
  REQUIRE(light.get_cumulative_weight() == Approx(14 * wt).epsilon(EPS));
}

TEST_CASE("ebpps sketch: merge with a cumulative weight near the largest double", "[ebpps_sketch]") {
  // the final total is finite, but without a cap the running total inside the merge
  // can round past it to infinity, which would empty the sample
  const double max = std::numeric_limits<double>::max();
  ebpps_sketch<int> sk1(2);
  ebpps_sketch<int> sk2(2);
  sk1.update(1, max / 10 * 9);
  for (int i = 0; i < 3; ++i) sk2.update(2 + i, max / 10 / 3);
  const double total = sk1.get_cumulative_weight() + sk2.get_cumulative_weight();
  REQUIRE(std::isfinite(total));
  sk1.merge(sk2);
  REQUIRE(sk1.get_n() == 4);
  REQUIRE(sk1.get_cumulative_weight() == total);
  // the heavy item limits C to total / max weight, and is always kept
  REQUIRE(sk1.get_c() == Approx(total / (max / 10 * 9)).margin(EPS));
  const auto result = sk1.get_result();
  REQUIRE(std::find(result.begin(), result.end(), 1) != result.end());
}

TEST_CASE("ebpps sketch: serialize with header", "[ebpps_sketch]") {
  auto sk = create_unweighted_sketch(10, 25);
  const size_t body_size = sk.get_serialized_size_bytes();
  for (unsigned header_size : {0u, 1u, 8u, 13u}) {
    auto bytes = sk.serialize(header_size);
    REQUIRE(bytes.size() == header_size + body_size);
    auto sk2 = ebpps_sketch<int>::deserialize(bytes.data() + header_size, bytes.size() - header_size);
    check_if_equal(sk, sk2);
  }
}

TEST_CASE("ebpps sketch: a sample with only a partial item round trips", "[ebpps_sketch]") {
  // a sketch with C = 0.5 holds no full items, only a partial one
  ebpps_sketch<int> sk(1);
  sk.update(1, 1.0);
  auto bytes = sk.serialize();
  const uint8_t has_partial_item = 8;
  const double c = 0.5;
  bytes[3] |= has_partial_item;
  std::memcpy(&bytes[40], &c, sizeof(c));
  const auto sk2 = ebpps_sketch<int>::deserialize(bytes.data(), bytes.size());
  REQUIRE(sk2.get_c() == c);
  const auto bytes2 = sk2.serialize();
  REQUIRE(bytes2.size() == bytes.size());
  REQUIRE(std::equal(bytes.begin(), bytes.end(), bytes2.begin()));
  std::stringstream ss(std::ios::in | std::ios::out | std::ios::binary);
  sk2.serialize(ss);
  const auto sk3 = ebpps_sketch<int>::deserialize(ss);
  REQUIRE(sk3.get_c() == c);
}

TEST_CASE("ebpps sketch: postfix increment of an iterator", "[ebpps_sketch]") {
  const int n = GENERATE(1, 10, 1000);
  ebpps_sketch<std::string> sk(10);
  for (int i = 0; i < n; ++i) {
    sk.update("a string that is too long to be stored inline " + std::to_string(i), 1.0 + i % 3);
  }
  // each call of begin() decides at random if it includes the partial item
  const auto begin = sk.begin();
  size_t num = 0;
  for (auto it = begin; it != sk.end(); ++it) ++num;
  check_postfix_increment(begin, sk.end(), num);
}

}
