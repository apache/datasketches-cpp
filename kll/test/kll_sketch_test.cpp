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
#include <string>
#include <algorithm>
#include <cmath>
#include <limits>
#include <cstring>
#include <sstream>
#include <stdexcept>
#include <vector>

#include <kll_sketch.hpp>
#include <postfix_increment_check.hpp>
#include <test_allocator.hpp>
#include <undersized_serde.hpp>
#include "test_data_io.hpp"

namespace datasketches {

static const double RANK_EPS_FOR_K_200 = 0.0133;
static const double NUMERIC_NOISE_TOLERANCE = 1E-6;

// typical usage would be just kll_sketch<float> or kll_sketch<std::string>, but here we use test_allocator
using kll_float_sketch = kll_sketch<float, std::less<float>, test_allocator<float>>;
// let std::string use the default allocator for simplicity, otherwise we need to define "less" and "serde"
using kll_string_sketch = kll_sketch<std::string, std::less<std::string>, test_allocator<std::string>>;

TEST_CASE("kll sketch", "[kll_sketch]") {

  // setup
  test_allocator_total_bytes = 0;

  SECTION("k limits") {
    kll_float_sketch sketch1(kll_constants::MIN_K, std::less<float>(), 0); // this should work
    kll_float_sketch sketch2(kll_constants::MAX_K, std::less<float>(), 0); // this should work
    REQUIRE_THROWS_AS(new kll_float_sketch(kll_constants::MIN_K - 1, std::less<float>(), 0), std::invalid_argument);
    // MAX_K + 1 makes no sense because k is uint16_t
    //std::cout << "sizeof(kll_sketch<float>)=" << sizeof(kll_sketch<float>) << "\n";
    //std::cout << "sizeof(kll_sketch<double>)=" << sizeof(kll_sketch<double>) << "\n";
  }

  SECTION("empty") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    REQUIRE(sketch.is_empty());
    REQUIRE_FALSE(sketch.is_estimation_mode());
    REQUIRE(sketch.get_n() == 0);
    REQUIRE(sketch.get_num_retained() == 0);
    REQUIRE_THROWS_AS(sketch.get_min_item(), std::runtime_error);
    REQUIRE_THROWS_AS(sketch.get_max_item(), std::runtime_error);
    REQUIRE_THROWS_AS(sketch.get_rank(0), std::runtime_error);
    REQUIRE_THROWS_AS(sketch.get_quantile(0.5), std::runtime_error);
    const float split_points[1] {0};
    REQUIRE_THROWS_AS(sketch.get_PMF(split_points, 1), std::runtime_error);
    REQUIRE_THROWS_AS(sketch.get_CDF(split_points, 1), std::runtime_error);

    for (auto pair: sketch) {
      unused(pair); // to suppress "unused" warning
      FAIL("should be no iterations over an empty sketch");
    }
    const auto empty_bytes = test_allocator_total_bytes;
    REQUIRE(sketch.get_sorted_view().size() == 0);
    REQUIRE(test_allocator_total_bytes == empty_bytes);
  }

  SECTION("get bad quantile") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    sketch.update(0); // has to be non-empty to reach the check
    REQUIRE_THROWS_AS(sketch.get_quantile(-1), std::invalid_argument);
    REQUIRE_THROWS_AS(sketch.get_quantile(1.5), std::invalid_argument);
    REQUIRE_THROWS_AS(sketch.get_quantile(std::numeric_limits<double>::quiet_NaN()), std::invalid_argument);
    REQUIRE_THROWS_AS(sketch.get_sorted_view().get_quantile(std::numeric_limits<double>::quiet_NaN()), std::invalid_argument);
  }

  SECTION("one item") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    sketch.update(1.0f);
    REQUIRE_FALSE(sketch.is_empty());
    REQUIRE_FALSE(sketch.is_estimation_mode());
    REQUIRE(sketch.get_n() == 1);
    REQUIRE(sketch.get_num_retained() == 1);
    REQUIRE(sketch.get_rank(1.0f, false) == 0.0);
    REQUIRE(sketch.get_rank(1.0f) == 1.0);
    REQUIRE(sketch.get_rank(2.0f, false) == 1.0);
    REQUIRE(sketch.get_rank(std::numeric_limits<float>::infinity()) == 1.0);
    REQUIRE(sketch.get_min_item() == 1.0);
    REQUIRE(sketch.get_max_item() == 1.0);
    REQUIRE(sketch.get_quantile(0.5) == 1.0);

    int count = 0;
    for (auto pair: sketch) {
      REQUIRE(pair.second == 1);
      ++count;
    }
    REQUIRE(count == 1);

    // iterator dereferencing
    auto it = sketch.begin();
    REQUIRE(it->first == 1.0f);
    REQUIRE((*it).first == 1.0f);
  }

  SECTION("NaN") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    sketch.update(std::numeric_limits<float>::quiet_NaN());
    REQUIRE(sketch.is_empty());
    REQUIRE(sketch.get_sorted_view().size() == 0);

    sketch.update(0);
    sketch.update(std::numeric_limits<float>::quiet_NaN());
    REQUIRE(sketch.get_n() == 1);
  }

  SECTION("many items, exact mode") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    const uint32_t n = 200;
    for (uint32_t i = 1; i <= n; i++) {
      sketch.update(static_cast<float>(i));
      REQUIRE(sketch.get_n() == i);
    }
    REQUIRE_FALSE(sketch.is_empty());
    REQUIRE_FALSE(sketch.is_estimation_mode());
    REQUIRE(sketch.get_num_retained() == n);
    REQUIRE(sketch.get_min_item() == 1);
    REQUIRE(sketch.get_quantile(0) == 1);
    REQUIRE(sketch.get_max_item() == n);
    REQUIRE(sketch.get_quantile(1) == n);

    for (uint32_t i = 1; i <= n; i++) {
      const double true_rank_inclusive = static_cast<double>(i) / n;
      REQUIRE(sketch.get_rank(static_cast<float>(i)) == true_rank_inclusive);
      const double true_rank_exclusive = static_cast<double>(i - 1) / n;
      REQUIRE(sketch.get_rank(static_cast<float>(i), false) == true_rank_exclusive);
    }
  }

  SECTION("10 items") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    sketch.update(1.0f);
    sketch.update(2.0f);
    sketch.update(3.0f);
    sketch.update(4.0f);
    sketch.update(5.0f);
    sketch.update(6.0f);
    sketch.update(7.0f);
    sketch.update(8.0f);
    sketch.update(9.0f);
    sketch.update(10.0f);
    REQUIRE(sketch.get_quantile(0) == 1.0);
    REQUIRE(sketch.get_quantile(0.5) == 5.0);
    REQUIRE(sketch.get_quantile(0.99) == 10.0);
    REQUIRE(sketch.get_quantile(1) == 10.0);
  }

  SECTION("100 items") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    for (int i = 0; i < 100; ++i) sketch.update(static_cast<float>(i));
    REQUIRE(sketch.get_quantile(0) == 0);
    REQUIRE(sketch.get_quantile(0.01) == 0);
    REQUIRE(sketch.get_quantile(0.5) == 49);
    REQUIRE(sketch.get_quantile(0.99) == 98.0);
    REQUIRE(sketch.get_quantile(1) == 99.0);
  }

  SECTION("many items, estimation mode") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    const int n = 1000000;
    for (int i = 0; i < n; i++) {
      sketch.update(static_cast<float>(i));
      REQUIRE(sketch.get_n() == static_cast<uint64_t>(i + 1));
    }
    REQUIRE_FALSE(sketch.is_empty());
    REQUIRE(sketch.is_estimation_mode());
    REQUIRE(sketch.get_min_item() == 0.0); // min value is exact
    REQUIRE(sketch.get_max_item() == n - 1); // max value is exact

    // test rank
    for (int i = 0; i < n; i++) {
      const double trueRank = (double) i / n;
      REQUIRE(sketch.get_rank(static_cast<float>(i), false) == Approx(trueRank).margin(RANK_EPS_FOR_K_200));
    }

    //std::cout << sketch.to_string();

    uint32_t count = 0;
    uint64_t total_weight = 0;
    for (auto pair: sketch) {
      ++count;
      total_weight += pair.second;
    }
    REQUIRE(count == sketch.get_num_retained());
    REQUIRE(total_weight == sketch.get_n());
  }

  SECTION("estimation mode, exact min and max at ranks 0 and 1") {
    const int n = 1000;
    int num_min_dropped = 0;
    int num_max_dropped = 0;
    for (int t = 0; t < 1000; ++t) {
      kll_float_sketch sketch(8, std::less<float>(), 0);
      // min and max go in first, so compaction often drops them
      sketch.update(0.0f);
      sketch.update(static_cast<float>(n - 1));
      for (int i = 1; i < n - 1; ++i) sketch.update(static_cast<float>(i));
      bool min_retained = false;
      bool max_retained = false;
      for (auto pair: sketch) {
        if (pair.first == 0) min_retained = true;
        if (pair.first == n - 1) max_retained = true;
      }
      REQUIRE(sketch.get_quantile(0) == 0);
      REQUIRE(sketch.get_quantile(0, false) == 0);
      REQUIRE(sketch.get_quantile(1) == n - 1);
      REQUIRE(sketch.get_quantile(1, false) == n - 1);
      if (!min_retained) {
        ++num_min_dropped;
        REQUIRE(sketch.get_rank(0.0f) == 1.0 / n);
      }
      if (!max_retained) {
        ++num_max_dropped;
        REQUIRE(sketch.get_rank(static_cast<float>(n - 1), false) == (n - 1.0) / n);
      }
    }
    REQUIRE(num_min_dropped > 0);
    REQUIRE(num_max_dropped > 0);
  }

  SECTION("estimation mode, exact min and max at ranks 0 and 1, strings") {
    int num_dropped = 0;
    for (int t = 0; t < 1000; ++t) {
      kll_string_sketch sketch(8, std::less<std::string>(), 0);
      sketch.update(std::string("a"));
      sketch.update(std::string("z"));
      for (int i = 0; i < 1000; ++i) sketch.update("m" + std::to_string(i));
      bool min_retained = false;
      bool max_retained = false;
      for (auto pair: sketch) {
        if (pair.first == "a") min_retained = true;
        if (pair.first == "z") max_retained = true;
      }
      if (!min_retained || !max_retained) ++num_dropped;
      REQUIRE(sketch.get_quantile(0) == "a");
      REQUIRE(sketch.get_quantile(0, false) == "a");
      REQUIRE(sketch.get_quantile(1) == "z");
      REQUIRE(sketch.get_quantile(1, false) == "z");
    }
    REQUIRE(num_dropped > 0);
  }

  SECTION("estimation mode, exact min and max at ranks 0 and 1 after deserialize and merge") {
    const int n = 1000;
    int num_dropped = 0;
    for (int t = 0; t < 1000; ++t) {
      kll_float_sketch sketch1(8, std::less<float>(), 0);
      kll_float_sketch sketch2(8, std::less<float>(), 0);
      // sketch1 gets the min first and sketch2 gets the max first, so compaction often drops them
      sketch1.update(0.0f);
      for (int i = 1; i < n; ++i) sketch1.update(static_cast<float>(i));
      sketch2.update(static_cast<float>(2 * n - 1));
      for (int i = n; i < 2 * n - 1; ++i) sketch2.update(static_cast<float>(i));

      auto bytes = sketch1.serialize();
      auto sketch = kll_float_sketch::deserialize(bytes.data(), bytes.size(), serde<float>(), std::less<float>(), 0);
      REQUIRE(sketch.get_quantile(0) == 0);
      REQUIRE(sketch.get_quantile(0, false) == 0);
      REQUIRE(sketch.get_quantile(1) == n - 1);
      REQUIRE(sketch.get_quantile(1, false) == n - 1);

      sketch.merge(sketch2);
      bool min_retained = false;
      bool max_retained = false;
      for (auto pair: sketch) {
        if (pair.first == 0) min_retained = true;
        if (pair.first == 2 * n - 1) max_retained = true;
      }
      if (!min_retained || !max_retained) ++num_dropped;
      REQUIRE(sketch.get_quantile(0) == 0);
      REQUIRE(sketch.get_quantile(0, false) == 0);
      REQUIRE(sketch.get_quantile(1) == 2 * n - 1);
      REQUIRE(sketch.get_quantile(1, false) == 2 * n - 1);
    }
    REQUIRE(num_dropped > 0);
  }

  SECTION("consistency between get_rank and get_PMF/CDF") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    const int n = 200;
    float values[n];
    for (int i = 0; i < n; i++) {
      sketch.update(static_cast<float>(i));
      values[i] = static_cast<float>(i);
    }
    { // inclusive=false
      const auto ranks(sketch.get_CDF(values, n, false));
      const auto pmf(sketch.get_PMF(values, n, false));

      double subtotal_pmf = 0;
      for (int i = 0; i < n; i++) {
        if (sketch.get_rank(values[i], false) != ranks[i]) {
          FAIL("checking rank vs CDF for value " + std::to_string(i));
        }
        subtotal_pmf += pmf[i];
        if (std::abs(ranks[i] - subtotal_pmf) > NUMERIC_NOISE_TOLERANCE) {
          FAIL("CDF vs PMF for value " + std::to_string(i));
        }
      }
    }
    {  // inclusive=true (default)
      const auto ranks(sketch.get_CDF(values, n));
      const auto pmf(sketch.get_PMF(values, n));

      double subtotal_pmf = 0;
      for (int i = 0; i < n; i++) {
        if (sketch.get_rank(values[i]) != ranks[i]) {
          FAIL("checking rank vs CDF for value " + std::to_string(i));
        }
        subtotal_pmf += pmf[i];
        if (std::abs(ranks[i] - subtotal_pmf) > NUMERIC_NOISE_TOLERANCE) {
          FAIL("CDF vs PMF for value " + std::to_string(i));
        }
      }
    }
  }

  SECTION("stream serialize deserialize empty") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    const long long empty_bytes = test_allocator_total_bytes;
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    sketch.serialize(s);
    REQUIRE(static_cast<size_t>(s.tellp()) == sketch.get_serialized_size_bytes());
    const long long bytes_before = test_allocator_total_bytes;
    auto sketch2 = kll_float_sketch::deserialize(s, serde<float>(), std::less<float>(), 0);
    REQUIRE(test_allocator_total_bytes - bytes_before == empty_bytes); // no item storage, like a new sketch
    REQUIRE(static_cast<size_t>(s.tellp()) == sketch2.get_serialized_size_bytes());
    REQUIRE(s.tellg() == s.tellp());
    REQUIRE(sketch2.is_empty() == sketch.is_empty());
    REQUIRE(sketch2.is_estimation_mode() == sketch.is_estimation_mode());
    REQUIRE(sketch2.get_n() == sketch.get_n());
    REQUIRE(sketch2.get_num_retained() == sketch.get_num_retained());
    REQUIRE_THROWS_AS(sketch2.get_min_item(), std::runtime_error);
    REQUIRE_THROWS_AS(sketch2.get_max_item(), std::runtime_error);
    REQUIRE(sketch2.get_normalized_rank_error(false) == sketch.get_normalized_rank_error(false));
    REQUIRE(sketch2.get_normalized_rank_error(true) == sketch.get_normalized_rank_error(true));
  }

  SECTION("bytes serialize deserialize empty") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    const long long empty_bytes = test_allocator_total_bytes;
    auto bytes = sketch.serialize();
    const long long bytes_before = test_allocator_total_bytes;
    auto sketch2 = kll_float_sketch::deserialize(bytes.data(), bytes.size(), serde<float>(), std::less<float>(), 0);
    REQUIRE(test_allocator_total_bytes - bytes_before == empty_bytes); // no item storage, like a new sketch
    REQUIRE(bytes.size() == sketch.get_serialized_size_bytes());
    REQUIRE(sketch2.is_empty() == sketch.is_empty());
    REQUIRE(sketch2.is_estimation_mode() == sketch.is_estimation_mode());
    REQUIRE(sketch2.get_n() == sketch.get_n());
    REQUIRE(sketch2.get_num_retained() == sketch.get_num_retained());
    REQUIRE_THROWS_AS(sketch2.get_min_item(), std::runtime_error);
    REQUIRE_THROWS_AS(sketch2.get_max_item(), std::runtime_error);
    REQUIRE(sketch2.get_normalized_rank_error(false) == sketch.get_normalized_rank_error(false));
    REQUIRE(sketch2.get_normalized_rank_error(true) == sketch.get_normalized_rank_error(true));
  }

  SECTION("stream serialize deserialize one item") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    sketch.update(1.0f);
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    sketch.serialize(s);
    REQUIRE(static_cast<size_t>(s.tellp()) == sketch.get_serialized_size_bytes());
    auto sketch2 = kll_float_sketch::deserialize(s, serde<float>(), std::less<float>(), 0);
    REQUIRE(static_cast<size_t>(s.tellp()) == sketch2.get_serialized_size_bytes());
    REQUIRE(s.tellg() == s.tellp());
    REQUIRE_FALSE(sketch2.is_empty());
    REQUIRE_FALSE(sketch2.is_estimation_mode());
    REQUIRE(sketch2.get_n() == 1);
    REQUIRE(sketch2.get_num_retained() == 1);
    REQUIRE(sketch2.get_min_item() == 1.0);
    REQUIRE(sketch2.get_max_item() == 1.0);
    REQUIRE(sketch2.get_quantile(0.5) == 1.0);
    REQUIRE(sketch2.get_rank(1, false) == 0.0);
    REQUIRE(sketch2.get_rank(2, false) == 1.0);
  }

  SECTION("bytes serialize deserialize one item") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    sketch.update(1.0f);
    auto bytes = sketch.serialize();
    REQUIRE(bytes.size() == sketch.get_serialized_size_bytes());
    auto sketch2 = kll_float_sketch::deserialize(bytes.data(), bytes.size(), serde<float>(), std::less<float>(), 0);
    REQUIRE(bytes.size() == sketch2.get_serialized_size_bytes());
    REQUIRE_FALSE(sketch2.is_empty());
    REQUIRE_FALSE(sketch2.is_estimation_mode());
    REQUIRE(sketch2.get_n() == 1);
    REQUIRE(sketch2.get_num_retained() == 1);
    REQUIRE(sketch2.get_min_item() == 1.0);
    REQUIRE(sketch2.get_max_item() == 1.0);
    REQUIRE(sketch2.get_quantile(0.5) == 1.0);
    REQUIRE(sketch2.get_rank(1, false) == 0.0);
    REQUIRE(sketch2.get_rank(2, false) == 1.0);
  }

  SECTION("deserialize one item v1") {
    auto is = open_test_resource("kll_sketch_float_one_item_v1.sk");
    auto sketch = kll_float_sketch::deserialize(is, serde<float>(), std::less<float>(), 0);
    REQUIRE_FALSE(sketch.is_empty());
    REQUIRE_FALSE(sketch.is_estimation_mode());
    REQUIRE(sketch.get_n() == 1);
    REQUIRE(sketch.get_num_retained() == 1);
    REQUIRE(sketch.get_min_item() == 1.0);
    REQUIRE(sketch.get_max_item() == 1.0);
  }

  SECTION("stream serialize deserialize three items") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    sketch.update(1.0f);
    sketch.update(2.0f);
    sketch.update(3.0f);
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    sketch.serialize(s);
    REQUIRE(static_cast<size_t>(s.tellp()) == sketch.get_serialized_size_bytes());
    auto sketch2 = kll_float_sketch::deserialize(s, serde<float>(), std::less<float>(), 0);
    REQUIRE(static_cast<size_t>(s.tellp()) == sketch2.get_serialized_size_bytes());
    REQUIRE(s.tellg() == s.tellp());
    REQUIRE_FALSE(sketch2.is_empty());
    REQUIRE_FALSE(sketch2.is_estimation_mode());
    REQUIRE(sketch2.get_n() == 3);
    REQUIRE(sketch2.get_num_retained() == 3);
    REQUIRE(sketch2.get_min_item() == 1.0);
    REQUIRE(sketch2.get_max_item() == 3.0);
  }

  SECTION("bytes serialize deserialize three items") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    sketch.update(1.0f);
    sketch.update(2.0f);
    sketch.update(3.0f);
    auto bytes = sketch.serialize();
    REQUIRE(bytes.size() == sketch.get_serialized_size_bytes());
    auto sketch2 = kll_float_sketch::deserialize(bytes.data(), bytes.size(), serde<float>(), std::less<float>(), 0);
    REQUIRE(bytes.size() == sketch2.get_serialized_size_bytes());
    REQUIRE_FALSE(sketch2.is_empty());
    REQUIRE_FALSE(sketch2.is_estimation_mode());
    REQUIRE(sketch2.get_n() == 3);
    REQUIRE(sketch2.get_num_retained() == 3);
    REQUIRE(sketch2.get_min_item() == 1.0);
    REQUIRE(sketch2.get_max_item() == 3.0);
  }

  SECTION("stream serialize deserialize many floats") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    const int n = 1000;
    for (int i = 0; i < n; i++) sketch.update(static_cast<float>(i));
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    sketch.serialize(s);
    REQUIRE(static_cast<size_t>(s.tellp()) == sketch.get_serialized_size_bytes());
    auto sketch2 = kll_float_sketch::deserialize(s, serde<float>(), std::less<float>(), 0);
    REQUIRE(static_cast<size_t>(s.tellp()) == sketch2.get_serialized_size_bytes());
    REQUIRE(s.tellg() == s.tellp());
    REQUIRE(sketch2.is_empty() == sketch.is_empty());
    REQUIRE(sketch2.is_estimation_mode() == sketch.is_estimation_mode());
    REQUIRE(sketch2.get_n() == sketch.get_n());
    REQUIRE(sketch2.get_num_retained() == sketch.get_num_retained());
    REQUIRE(sketch2.get_min_item() == sketch.get_min_item());
    REQUIRE(sketch2.get_max_item() == sketch.get_max_item());
    REQUIRE(sketch2.get_normalized_rank_error(false) == sketch.get_normalized_rank_error(false));
    REQUIRE(sketch2.get_normalized_rank_error(true) == sketch.get_normalized_rank_error(true));
    REQUIRE(sketch2.get_quantile(0.5) == sketch.get_quantile(0.5));
    REQUIRE(sketch2.get_rank(0) == sketch.get_rank(0));
    REQUIRE(sketch2.get_rank(static_cast<float>(n)) == sketch.get_rank(static_cast<float>(n)));
  }

  SECTION("bytes serialize deserialize many floats") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    const int n = 1000;
    for (int i = 0; i < n; i++) sketch.update(static_cast<float>(i));
    auto bytes = sketch.serialize();
    REQUIRE(bytes.size() == sketch.get_serialized_size_bytes());
    auto sketch2 = kll_float_sketch::deserialize(bytes.data(), bytes.size(), serde<float>(), std::less<float>(), 0);
    REQUIRE(bytes.size() == sketch2.get_serialized_size_bytes());
    REQUIRE(sketch2.is_empty() == sketch.is_empty());
    REQUIRE(sketch2.is_estimation_mode() == sketch.is_estimation_mode());
    REQUIRE(sketch2.get_n() == sketch.get_n());
    REQUIRE(sketch2.get_num_retained() == sketch.get_num_retained());
    REQUIRE(sketch2.get_min_item() == sketch.get_min_item());
    REQUIRE(sketch2.get_max_item() == sketch.get_max_item());
    REQUIRE(sketch2.get_normalized_rank_error(false) == sketch.get_normalized_rank_error(false));
    REQUIRE(sketch2.get_normalized_rank_error(true) == sketch.get_normalized_rank_error(true));
    REQUIRE(sketch2.get_quantile(0.5) == sketch.get_quantile(0.5));
    REQUIRE(sketch2.get_rank(0) == sketch.get_rank(0));
    REQUIRE(sketch2.get_rank(static_cast<float>(n)) == sketch.get_rank(static_cast<float>(n)));
    REQUIRE_THROWS_AS(kll_float_sketch::deserialize(bytes.data(), 7, serde<float>(), std::less<float>(), 0), std::out_of_range);
    REQUIRE_THROWS_AS(kll_float_sketch::deserialize(bytes.data(), 15, serde<float>(), std::less<float>(), 0), std::out_of_range);
    REQUIRE_THROWS_AS(kll_float_sketch::deserialize(bytes.data(), bytes.size() - 1, serde<float>(), std::less<float>(), 0), std::out_of_range);
  }

  SECTION("bytes serialize deserialize many ints") {
    kll_sketch<int> sketch;
    const int n = 1000;
    for (int i = 0; i < n; i++) sketch.update(i);
    auto bytes = sketch.serialize();
    REQUIRE(bytes.size() == sketch.get_serialized_size_bytes());
    auto sketch2 = kll_sketch<int>::deserialize(bytes.data(), bytes.size());
    REQUIRE(bytes.size() == sketch2.get_serialized_size_bytes());
    REQUIRE(sketch2.is_empty() == sketch.is_empty());
    REQUIRE(sketch2.is_estimation_mode() == sketch.is_estimation_mode());
    REQUIRE(sketch2.get_n() == sketch.get_n());
    REQUIRE(sketch2.get_num_retained() == sketch.get_num_retained());
    REQUIRE(sketch2.get_min_item() == sketch.get_min_item());
    REQUIRE(sketch2.get_max_item() == sketch.get_max_item());
    REQUIRE(sketch2.get_normalized_rank_error(false) == sketch.get_normalized_rank_error(false));
    REQUIRE(sketch2.get_normalized_rank_error(true) == sketch.get_normalized_rank_error(true));
    REQUIRE(sketch2.get_quantile(0.5) == sketch.get_quantile(0.5));
    REQUIRE(sketch2.get_rank(0) == sketch.get_rank(0));
    REQUIRE(sketch2.get_rank(n) == sketch.get_rank(n));
    REQUIRE_THROWS_AS(kll_sketch<int>::deserialize(bytes.data(), 7), std::out_of_range);
    REQUIRE_THROWS_AS(kll_sketch<int>::deserialize(bytes.data(), 15), std::out_of_range);
    REQUIRE_THROWS_AS(kll_sketch<int>::deserialize(bytes.data(), bytes.size() - 1), std::out_of_range);
  }

  SECTION("floor of log2 of fraction") {
    REQUIRE(kll_helper::floor_of_log2_of_fraction(0, 1) == 0);
    REQUIRE(kll_helper::floor_of_log2_of_fraction(1, 2) == 0);
    REQUIRE(kll_helper::floor_of_log2_of_fraction(2, 2) == 0);
    REQUIRE(kll_helper::floor_of_log2_of_fraction(3, 2) == 0);
    REQUIRE(kll_helper::floor_of_log2_of_fraction(4, 2) == 1);
    REQUIRE(kll_helper::floor_of_log2_of_fraction(5, 2) == 1);
    REQUIRE(kll_helper::floor_of_log2_of_fraction(6, 2) == 1);
    REQUIRE(kll_helper::floor_of_log2_of_fraction(7, 2) == 1);
    REQUIRE(kll_helper::floor_of_log2_of_fraction(8, 2) == 2);
    REQUIRE(kll_helper::floor_of_log2_of_fraction(1ULL << 63, 1) == 63);
    REQUIRE(kll_helper::floor_of_log2_of_fraction(std::numeric_limits<uint64_t>::max(), 1) == 63);
    REQUIRE(kll_helper::floor_of_log2_of_fraction(std::numeric_limits<uint64_t>::max(), 3) == 62);
  }

  SECTION("out of order split points, float") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    sketch.update(0); // has too be non-empty to reach the check
    float split_points[2] = {1, 0};
    REQUIRE_THROWS_AS(sketch.get_CDF(split_points, 2), std::invalid_argument);
  }

  SECTION("out of order split points, int") {
    kll_sketch<int> sketch;
    sketch.update(0); // has too be non-empty to reach the check
    int split_points[2] = {1, 0};
    REQUIRE_THROWS_AS(sketch.get_CDF(split_points, 2), std::invalid_argument);
  }

  SECTION("NaN split point") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    sketch.update(0); // has too be non-empty to reach the check
    float split_points[1] = {std::numeric_limits<float>::quiet_NaN()};
    REQUIRE_THROWS_AS(sketch.get_CDF(split_points, 1), std::invalid_argument);
  }

  SECTION("merge") {
    kll_float_sketch sketch1(200, std::less<float>(), 0);
    kll_float_sketch sketch2(200, std::less<float>(), 0);
    const int n = 10000;
    for (int i = 0; i < n; i++) {
      sketch1.update(static_cast<float>(i));
      sketch2.update(static_cast<float>((2 * n) - i - 1));
    }

    REQUIRE(sketch1.get_min_item() == 0.0f);
    REQUIRE(sketch1.get_max_item() == n - 1);
    REQUIRE(sketch2.get_min_item() == n);
    REQUIRE(sketch2.get_max_item() == 2.0f * n - 1);

    sketch1.merge(sketch2);

    REQUIRE_FALSE(sketch1.is_empty());
    REQUIRE(sketch1.get_n() == 2 * n);
    REQUIRE(sketch1.get_min_item() == 0.0f);
    REQUIRE(sketch1.get_max_item() == 2.0f * n - 1);
    REQUIRE(sketch1.get_quantile(0.5) == Approx(n).margin(n * RANK_EPS_FOR_K_200));
  }

  SECTION("merge lower k") {
    kll_float_sketch sketch1(256, std::less<float>(), 0);
    kll_float_sketch sketch2(128, std::less<float>(), 0);
    const int n = 10000;
    for (int i = 0; i < n; i++) {
      sketch1.update(static_cast<float>(i));
      sketch2.update(static_cast<float>((2 * n) - i - 1));
    }

    REQUIRE(sketch1.get_min_item() == 0.0f);
    REQUIRE(sketch1.get_max_item() == n - 1);
    REQUIRE(sketch2.get_min_item() == n);
    REQUIRE(sketch2.get_max_item() == 2.0f * n - 1);

    REQUIRE(sketch1.get_k() == 256);
    REQUIRE(sketch2.get_k() == 128);

    REQUIRE(sketch1.get_normalized_rank_error(false) < sketch2.get_normalized_rank_error(false));
    REQUIRE(sketch1.get_normalized_rank_error(true) < sketch2.get_normalized_rank_error(true));

    sketch1.merge(sketch2);

    // sketch1 must get "contaminated" by the lower K in sketch2
    REQUIRE(sketch2.get_normalized_rank_error(false) == sketch1.get_normalized_rank_error(false));
    REQUIRE(sketch2.get_normalized_rank_error(true) == sketch1.get_normalized_rank_error(true));

    REQUIRE_FALSE(sketch1.is_empty());
    REQUIRE(sketch1.get_n() == 2 * n);
    REQUIRE(sketch1.get_min_item() == 0.0f);
    REQUIRE(sketch1.get_max_item() == 2.0f * n - 1);
    REQUIRE(sketch1.get_quantile(0.5) == Approx(n).margin(n * RANK_EPS_FOR_K_200));
  }

  SECTION("merge exact mode, lower k") {
    kll_float_sketch sketch1(256, std::less<float>(), 0);
    kll_float_sketch sketch2(128, std::less<float>(), 0);
    const int n = 10000;
    for (int i = 0; i < n; i++) {
      sketch1.update(static_cast<float>(i));
    }

    // rank error should not be affected by a merge with an empty sketch with lower k
    const double rank_error_before_merge = sketch1.get_normalized_rank_error(true);
    sketch1.merge(sketch2);
    REQUIRE(sketch1.get_normalized_rank_error(true) == rank_error_before_merge);

    REQUIRE_FALSE(sketch1.is_empty());
    REQUIRE(sketch1.get_n() == n);
    REQUIRE(sketch1.get_min_item() == 0.0f);
    REQUIRE(sketch1.get_max_item() == n - 1);
    REQUIRE(sketch1.get_quantile(0.5) == Approx(n / 2).margin(n / 2 * RANK_EPS_FOR_K_200));

    sketch2.update(0);
    sketch1.merge(sketch2);
    // rank error should not be affected by a merge with a sketch in exact mode with lower k
    REQUIRE(sketch1.get_normalized_rank_error(true) == rank_error_before_merge);
  }

  SECTION("merge min value from other") {
    kll_float_sketch sketch1(200, std::less<float>(), 0);
    kll_float_sketch sketch2(200, std::less<float>(), 0);
    sketch1.update(1.0f);
    sketch2.update(2.0f);
    sketch2.merge(sketch1);
    REQUIRE(sketch2.get_min_item() == 1.0f);
    REQUIRE(sketch2.get_max_item() == 2.0f);
  }

  SECTION("merge min and max values from other") {
    kll_float_sketch sketch1(200, std::less<float>(), 0);
    for (int i = 0; i < 1000000; i++) sketch1.update(static_cast<float>(i));
    kll_float_sketch sketch2(200, std::less<float>(), 0);
    sketch2.merge(sketch1);
    REQUIRE(sketch2.get_min_item() == 0.0f);
    REQUIRE(sketch2.get_max_item() == 999999.0f);
  }

  SECTION("merge into itself") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    REQUIRE_THROWS_WITH(sketch.merge(sketch), "A sketch cannot merge with itself.");
    for (int i = 0; i < 150; i++) sketch.update(static_cast<float>(i));
    const auto bytes = sketch.serialize();
    REQUIRE_THROWS_WITH(sketch.merge(sketch), "A sketch cannot merge with itself.");
    REQUIRE_THROWS_WITH(sketch.merge(static_cast<const kll_float_sketch&>(sketch)), "A sketch cannot merge with itself.");
    REQUIRE(sketch.serialize() == bytes);
  }

  SECTION("sketch of ints") {
    kll_sketch<int> sketch;
    REQUIRE_THROWS_AS(sketch.get_quantile(0), std::runtime_error);
    REQUIRE_THROWS_AS(sketch.get_min_item(), std::runtime_error);
    REQUIRE_THROWS_AS(sketch.get_max_item(), std::runtime_error);

    const int n = 1000;
    for (int i = 0; i < n; i++) sketch.update(i);

    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    sketch.serialize(s);
    REQUIRE(static_cast<size_t>(s.tellp()) == sketch.get_serialized_size_bytes());
    auto sketch2 = kll_sketch<int>::deserialize(s);
    REQUIRE(static_cast<size_t>(s.tellp()) == sketch2.get_serialized_size_bytes());
    REQUIRE(s.tellg() == s.tellp());
    REQUIRE(sketch2.is_empty() == sketch.is_empty());
    REQUIRE(sketch2.is_estimation_mode() == sketch.is_estimation_mode());
    REQUIRE(sketch2.get_n() == sketch.get_n());
    REQUIRE(sketch2.get_num_retained() == sketch.get_num_retained());
    REQUIRE(sketch2.get_min_item() == sketch.get_min_item());
    REQUIRE(sketch2.get_max_item() == sketch.get_max_item());
    REQUIRE(sketch2.get_normalized_rank_error(false) == sketch.get_normalized_rank_error(false));
    REQUIRE(sketch2.get_normalized_rank_error(true) == sketch.get_normalized_rank_error(true));
    REQUIRE(sketch2.get_quantile(0.5) == sketch.get_quantile(0.5));
    REQUIRE(sketch2.get_rank(0) == sketch.get_rank(0));
    REQUIRE(sketch2.get_rank(n) == sketch.get_rank(n));
  }

  SECTION("sketch of strings stream") {
    kll_string_sketch sketch1(200, std::less<std::string>(), 0);
    REQUIRE_THROWS_AS(sketch1.get_quantile(0), std::runtime_error);
    REQUIRE_THROWS_AS(sketch1.get_min_item(), std::runtime_error);
    REQUIRE_THROWS_AS(sketch1.get_max_item(), std::runtime_error);
    REQUIRE(sketch1.get_serialized_size_bytes() == 8);

    const int n = 1000;
    for (int i = 0; i < n; i++) sketch1.update(std::to_string(i));

    REQUIRE(sketch1.get_min_item() == std::string("0"));
    REQUIRE(sketch1.get_max_item() == std::string("999"));

    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    sketch1.serialize(s);
    REQUIRE(static_cast<size_t>(s.tellp()) == sketch1.get_serialized_size_bytes());
    auto sketch2 = kll_string_sketch::deserialize(s, serde<std::string>(), std::less<std::string>(), 0);
    REQUIRE(static_cast<size_t>(s.tellp()) == sketch2.get_serialized_size_bytes());
    REQUIRE(s.tellg() == s.tellp());
    REQUIRE(sketch2.is_empty() == sketch1.is_empty());
    REQUIRE(sketch2.is_estimation_mode() == sketch1.is_estimation_mode());
    REQUIRE(sketch2.get_n() == sketch1.get_n());
    REQUIRE(sketch2.get_num_retained() == sketch1.get_num_retained());
    REQUIRE(sketch2.get_min_item() == sketch1.get_min_item());
    REQUIRE(sketch2.get_max_item() == sketch1.get_max_item());
    REQUIRE(sketch2.get_normalized_rank_error(false) == sketch1.get_normalized_rank_error(false));
    REQUIRE(sketch2.get_normalized_rank_error(true) == sketch1.get_normalized_rank_error(true));
    REQUIRE(sketch2.get_quantile(0.5) == sketch1.get_quantile(0.5));
    REQUIRE(sketch2.get_rank(std::to_string(0)) == sketch1.get_rank(std::to_string(0)));
    REQUIRE(sketch2.get_rank(std::to_string(n)) == sketch1.get_rank(std::to_string(n)));

    // to take a look using hexdump
    //std::ofstream os("kll-string.sk");
    //sketch1.serialize(os);

    // debug print
    //sketch1.to_stream(std::cout);
  }

  SECTION("sketch of strings bytes") {
    kll_string_sketch sketch1(200, std::less<std::string>(), 0);
    REQUIRE_THROWS_AS(sketch1.get_quantile(0), std::runtime_error);
    REQUIRE_THROWS_AS(sketch1.get_min_item(), std::runtime_error);
    REQUIRE_THROWS_AS(sketch1.get_max_item(), std::runtime_error);
    REQUIRE(sketch1.get_serialized_size_bytes() == 8);

    const int n = 1000;
    for (int i = 0; i < n; i++) sketch1.update(std::to_string(i));

    REQUIRE(sketch1.get_min_item() == std::string("0"));
    REQUIRE(sketch1.get_max_item() == std::string("999"));

    auto bytes = sketch1.serialize();
    REQUIRE(bytes.size() == sketch1.get_serialized_size_bytes());
    auto sketch2 = kll_string_sketch::deserialize(bytes.data(), bytes.size(), serde<std::string>(),
        std::less<std::string>(), 0);
    REQUIRE(bytes.size() == sketch2.get_serialized_size_bytes());
    REQUIRE(sketch2.is_empty() == sketch1.is_empty());
    REQUIRE(sketch2.is_estimation_mode() == sketch1.is_estimation_mode());
    REQUIRE(sketch2.get_n() == sketch1.get_n());
    REQUIRE(sketch2.get_num_retained() == sketch1.get_num_retained());
    REQUIRE(sketch2.get_min_item() == sketch1.get_min_item());
    REQUIRE(sketch2.get_max_item() == sketch1.get_max_item());
    REQUIRE(sketch2.get_normalized_rank_error(false) == sketch1.get_normalized_rank_error(false));
    REQUIRE(sketch2.get_normalized_rank_error(true) == sketch1.get_normalized_rank_error(true));
    REQUIRE(sketch2.get_quantile(0.5) == sketch1.get_quantile(0.5));
    REQUIRE(sketch2.get_rank(std::to_string(0)) == sketch1.get_rank(std::to_string(0)));
    REQUIRE(sketch2.get_rank(std::to_string(n)) == sketch1.get_rank(std::to_string(n)));
  }


  SECTION("sketch of strings, single item, bytes") {
    kll_string_sketch sketch1(200, std::less<std::string>(), 0);
    sketch1.update("a");
    auto bytes = sketch1.serialize();
    REQUIRE(bytes.size() == sketch1.get_serialized_size_bytes());
    auto sketch2 = kll_string_sketch::deserialize(bytes.data(), bytes.size(), serde<std::string>(),
        std::less<std::string>(), 0);
    REQUIRE(bytes.size() == sketch2.get_serialized_size_bytes());
  }

  SECTION("copy") {
    kll_sketch<int> sketch1;
    const int n(1000);
    for (int i = 0; i < n; i++) sketch1.update(i);

    // copy constructor
    kll_sketch<int> sketch2(sketch1);
    for (int i = 0; i < n; i++) {
      REQUIRE(sketch2.get_rank(i) == sketch1.get_rank(i));
    }

    // copy assignment
    kll_sketch<int> sketch3;
    sketch3 = sketch1;
    for (int i = 0; i < n; i++) {
      REQUIRE(sketch3.get_rank(i) == sketch1.get_rank(i));
    }
  }

  SECTION("move") {
    kll_sketch<int> sketch1;
    const int n(100);
    for (int i = 0; i < n; i++) sketch1.update(i);

    // move constructor
    kll_sketch<int> sketch2(std::move(sketch1));
    for (int i = 0; i < n; i++) {
      REQUIRE(sketch2.get_rank(i, false) == (double) i / n);
    }

    // move assignment
    kll_sketch<int> sketch3;
    sketch3 = std::move(sketch2);
    for (int i = 0; i < n; i++) {
      REQUIRE(sketch3.get_rank(i, false) == (double) i / n);
    }
  }

  SECTION("max serialized size arithmetic type") {
    REQUIRE(kll_sketch<float>::get_max_serialized_size_bytes(200, 10) == 1968);
    REQUIRE(kll_sketch<float>::get_max_serialized_size_bytes(200, 100) == 2316);
    REQUIRE(kll_sketch<float>::get_max_serialized_size_bytes(200, 1000) == 2440);
    REQUIRE(kll_sketch<float>::get_max_serialized_size_bytes(200, 1000000) == 2800);
    REQUIRE(kll_sketch<float>::get_max_serialized_size_bytes(200, 1000000000) == 3160);
  }

  SECTION("max serialized size non-arithmetic type") {
    REQUIRE(kll_sketch<std::string>::get_max_serialized_size_bytes(200, 10, 4) == 1968);
    REQUIRE(kll_sketch<std::string>::get_max_serialized_size_bytes(200, 100, 4) == 2316);
    REQUIRE(kll_sketch<std::string>::get_max_serialized_size_bytes(200, 1000, 4) == 2440);
    REQUIRE(kll_sketch<std::string>::get_max_serialized_size_bytes(200, 1000000, 4) == 2800);
    REQUIRE(kll_sketch<std::string>::get_max_serialized_size_bytes(200, 1000000000, 4) == 3160);
  }

  SECTION("issue #236") {
    kll_sketch<int8_t> kll;
    kll.update(1);
    kll.update(2);
    kll.update(3);
    auto blob = kll.serialize();
    auto kll2 = kll_sketch<int8_t>::deserialize(blob.data(), blob.size());
  }

  SECTION("sorted view") {
    kll_sketch<int> kll;
    kll.update(2);
    kll.update(3);
    kll.update(1);

    {
      auto view = kll.get_sorted_view();
      REQUIRE(view.size() == 3);
      auto it = view.begin();
      REQUIRE(it->first == 1); // operator->
      REQUIRE((*it).first == 1); // operator*
      REQUIRE(it->second == 1);
      REQUIRE(it.get_weight() == 1);
      ++it;
      REQUIRE(it->first == 2);
      REQUIRE(it->second == 2);
      REQUIRE(it.get_weight() == 1);
      ++it;
      REQUIRE(it->first == 3);
      REQUIRE(it->second == 3);
      REQUIRE(it.get_weight() == 1);
      ++it;
      REQUIRE(it == view.end());
    }
  }

  SECTION("type conversion: empty") {
    kll_sketch<double> kll_double;
    kll_sketch<float> kll_float(kll_double);
    REQUIRE(kll_float.is_empty());
    REQUIRE(kll_float.get_k() == kll_double.get_k());
    REQUIRE(kll_float.get_n() == 0);
    REQUIRE(kll_float.get_num_retained() == 0);
  }

  SECTION("type conversion: over k") {
    kll_sketch<double> kll_double;
    for (int i = 0; i < 1000; ++i) kll_double.update(static_cast<double>(i));
    kll_sketch<float> kll_float(kll_double);
    REQUIRE(!kll_float.is_empty());
    REQUIRE(kll_float.get_k() == kll_double.get_k());
    REQUIRE(kll_float.get_n() == kll_double.get_n());
    REQUIRE(kll_float.get_num_retained() == kll_double.get_num_retained());

    auto sv_float = kll_float.get_sorted_view();
    auto sv_double = kll_double.get_sorted_view();
    auto sv_float_it = sv_float.begin();
    auto sv_double_it = sv_double.begin();
    while (sv_float_it != sv_float.end()) {
      REQUIRE(sv_double_it != sv_double.end());
      auto float_pair = *sv_float_it;
      auto double_pair = *sv_double_it;
      REQUIRE(float_pair.first == Approx(double_pair.first).margin(0.01));
      REQUIRE(float_pair.second == double_pair.second);
      ++sv_float_it;
      ++sv_double_it;
    }
    REQUIRE(sv_double_it == sv_double.end());
  }

  class A {
    int val;
  public:
    A(int val): val(val) {}
    int get_val() const { return val; }
  };

  struct less_A {
    bool operator()(const A& a1, const A& a2) const { return a1.get_val() < a2.get_val(); }
  };

  class B {
    int val;
  public:
    explicit B(const A& a): val(a.get_val()) {}
    int get_val() const { return val; }
  };

  struct less_B {
    bool operator()(const B& b1, const B& b2) const { return b1.get_val() < b2.get_val(); }
  };

  SECTION("type conversion: custom types") {
    kll_sketch<A, less_A> sa;
    sa.update(1);
    sa.update(2);
    sa.update(3);

    kll_sketch<B, less_B> sb(sa);
    REQUIRE(sb.get_n() == 3);
  }

  SECTION("weighted update: zero weight") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    REQUIRE_THROWS_AS(sketch.update(1.0f, 0), std::invalid_argument);
    REQUIRE(sketch.is_empty());
  }

  SECTION("weighted update: NaN") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    sketch.update(std::numeric_limits<float>::quiet_NaN(), 1000);
    REQUIRE(sketch.is_empty());
  }

  SECTION("weighted update: same as repeated updates in exact mode") {
    kll_float_sketch weighted(200, std::less<float>(), 0);
    kll_float_sketch repeated(200, std::less<float>(), 0);
    for (int i = 1; i <= 15; ++i) {
      weighted.update(static_cast<float>(i), i);
      for (int j = 0; j < i; ++j) repeated.update(static_cast<float>(i));
    }
    REQUIRE(weighted.get_n() == repeated.get_n());
    REQUIRE(weighted.get_num_retained() == repeated.get_num_retained());
    REQUIRE_FALSE(weighted.is_estimation_mode());
    for (int i = 0; i <= 16; ++i) {
      REQUIRE(weighted.get_rank(static_cast<float>(i)) == repeated.get_rank(static_cast<float>(i)));
      REQUIRE(weighted.get_rank(static_cast<float>(i), false) == repeated.get_rank(static_cast<float>(i), false));
    }
  }

  SECTION("weighted update: one item with large weight") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    const uint64_t weight = (1ULL << 40) + 12345;
    sketch.update(7.0f, weight);
    REQUIRE(sketch.get_n() == weight);
    REQUIRE(sketch.get_num_retained() == 7); // number of bits set in the weight
    REQUIRE(sketch.get_min_item() == 7.0f);
    REQUIRE(sketch.get_max_item() == 7.0f);
    REQUIRE(sketch.get_rank(7.0f) == 1);
    REQUIRE(sketch.get_rank(7.0f, false) == 0);
    REQUIRE(sketch.get_quantile(0.5) == 7.0f);

    uint64_t total_weight = 0;
    for (auto pair: sketch) total_weight += pair.second;
    REQUIRE(total_weight == weight);
  }

  SECTION("weighted update: maximum weight") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    sketch.update(1.0f);
    sketch.update(2.0f, kll_constants::MAX_WEIGHT);
    REQUIRE(sketch.get_n() == kll_constants::MAX_WEIGHT + 1);
    REQUIRE(sketch.get_min_item() == 1.0f);
    REQUIRE(sketch.get_max_item() == 2.0f);
    REQUIRE(sketch.get_quantile(0.5) == 2.0f);

    uint64_t total_weight = 0;
    for (auto pair: sketch) total_weight += pair.second;
    REQUIRE(total_weight == sketch.get_n());

    auto bytes = sketch.serialize();
    auto sketch2 = kll_float_sketch::deserialize(bytes.data(), bytes.size(), serde<float>(), std::less<float>(), 0);
    REQUIRE(sketch2.get_n() == sketch.get_n());
    REQUIRE(sketch2.get_num_retained() == sketch.get_num_retained());
  }

  SECTION("weighted update: weight above the maximum throws") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    sketch.update(1.0f, 5);
    const auto bytes = sketch.serialize();
    REQUIRE_THROWS_AS(sketch.update(2.0f, kll_constants::MAX_WEIGHT + 1), std::invalid_argument);
    REQUIRE_THROWS_AS(sketch.update(2.0f, std::numeric_limits<uint64_t>::max()), std::invalid_argument);
    REQUIRE(sketch.serialize() == bytes);
  }

  SECTION("weighted update: weight 1 is a plain update") {
    kll_float_sketch weighted(8, std::less<float>(), 0);
    kll_float_sketch plain(8, std::less<float>(), 0);
    random_utils::random_bit.seed(7);
    for (int i = 0; i < 1000; ++i) weighted.update(static_cast<float>(i), 1);
    random_utils::random_bit.seed(7);
    for (int i = 0; i < 1000; ++i) plain.update(static_cast<float>(i));
    REQUIRE(weighted.serialize() == plain.serialize());
  }

  SECTION("weighted update: first update of a new sketch, both paths") {
    // small weight: copies into level zero of the storage that this update allocates
    kll_float_sketch small(200, std::less<float>(), 0);
    small.update(3.0f, 10);
    REQUIRE(small.get_n() == 10);
    REQUIRE(small.get_num_retained() == 10);
    REQUIRE(small.get_min_item() == 3.0f);
    // large weight: merges an exact sketch of the item
    kll_float_sketch large(200, std::less<float>(), 0);
    large.update(3.0f, 1000);
    REQUIRE(large.get_n() == 1000);
    REQUIRE(large.get_max_item() == 3.0f);
    uint64_t total_weight = 0;
    for (auto pair: large) total_weight += pair.second;
    REQUIRE(total_weight == 1000);
  }

  SECTION("weighted update: large weights into a full sketch") {
    kll_float_sketch sketch(200, std::less<float>(), 0);
    for (int i = 0; i < 1000; ++i) sketch.update(static_cast<float>(i));
    sketch.update(-1.0f, 1000);
    sketch.update(2000.0f, 3000);
    REQUIRE(sketch.get_n() == 5000);
    REQUIRE(sketch.get_min_item() == -1.0f);
    REQUIRE(sketch.get_max_item() == 2000.0f);
    REQUIRE(sketch.get_rank(-1.0f) == Approx(0.2).margin(RANK_EPS_FOR_K_200));
    REQUIRE(sketch.get_rank(2000.0f, false) == Approx(0.4).margin(RANK_EPS_FOR_K_200));
  }

  SECTION("weighted update: estimation mode") {
    random_utils::random_bit.seed(11); // deterministic when this section runs alone
    kll_float_sketch sketch(200, std::less<float>(), 0);
    const int n = 10000;
    std::vector<uint64_t> weights(n);
    uint64_t total = 0;
    for (int i = 0; i < n; ++i) {
      weights[i] = static_cast<uint64_t>(i % 13) * 1000 + 1;
      total += weights[i];
      sketch.update(static_cast<float>(i), weights[i]);
    }
    REQUIRE(sketch.get_n() == total);
    REQUIRE(sketch.is_estimation_mode());
    REQUIRE(sketch.get_min_item() == 0);
    REQUIRE(sketch.get_max_item() == n - 1);

    uint64_t weight_below = 0;
    for (int i = 0; i < n; ++i) {
      const double true_rank = static_cast<double>(weight_below) / total;
      REQUIRE(sketch.get_rank(static_cast<float>(i), false) == Approx(true_rank).margin(RANK_EPS_FOR_K_200));
      weight_below += weights[i];
    }

    auto bytes = sketch.serialize();
    auto sketch2 = kll_float_sketch::deserialize(bytes.data(), bytes.size(), serde<float>(), std::less<float>(), 0);
    REQUIRE(sketch2.get_n() == sketch.get_n());
    REQUIRE(sketch2.get_num_retained() == sketch.get_num_retained());
    REQUIRE(sketch2.get_quantile(0.5) == sketch.get_quantile(0.5));
  }

  SECTION("weighted update: n is capped at 2^63 - 1") {
    kll_float_sketch sketch(8, std::less<float>(), 0);
    for (int i = 0; i < 4; ++i) sketch.update(static_cast<float>(i), kll_constants::MAX_WEIGHT);
    const uint64_t n = sketch.get_n();
    REQUIRE(n == 4 * kll_constants::MAX_WEIGHT);
    const uint32_t num_retained = sketch.get_num_retained();
    REQUIRE_THROWS_AS(sketch.update(10.0f, kll_constants::MAX_WEIGHT), std::overflow_error);
    REQUIRE(sketch.get_n() == n);
    REQUIRE(sketch.get_num_retained() == num_retained);
    REQUIRE(sketch.get_max_item() == 3);
    sketch.update(10.0f, kll_constants::MAX_N - n);
    REQUIRE(sketch.get_n() == kll_constants::MAX_N);
    REQUIRE(sketch.get_max_item() == 10);
    REQUIRE_THROWS_AS(sketch.update(11.0f), std::overflow_error);
    REQUIRE_THROWS_AS(sketch.update(11.0f, 2), std::overflow_error);
    REQUIRE(sketch.get_n() == kll_constants::MAX_N);
    REQUIRE(sketch.get_max_item() == 10);
  }

  SECTION("merge: n is capped at 2^63 - 1") {
    kll_float_sketch sketch(8, std::less<float>(), 0);
    for (int i = 0; i < 4; ++i) sketch.update(static_cast<float>(i), kll_constants::MAX_WEIGHT);
    const uint64_t n = sketch.get_n();
    kll_float_sketch too_big(8, std::less<float>(), 0);
    too_big.update(10.0f, kll_constants::MAX_WEIGHT);
    REQUIRE_THROWS_AS(sketch.merge(too_big), std::overflow_error);
    REQUIRE(sketch.get_n() == n);
    REQUIRE(sketch.get_max_item() == 3);
    kll_float_sketch fits(8, std::less<float>(), 0);
    fits.update(10.0f, kll_constants::MAX_N - n);
    sketch.merge(fits);
    REQUIRE(sketch.get_n() == kll_constants::MAX_N);
    REQUIRE(sketch.get_max_item() == 10);
  }

  SECTION("weighted update: strings") {
    kll_string_sketch sketch(200, std::less<std::string>(), 0);
    sketch.update(std::string("b"), 3);
    const std::string a("a");
    sketch.update(a, 1000);
    sketch.update(std::string("c"), 1ULL << 20);
    REQUIRE(sketch.get_n() == 3 + 1000 + (1ULL << 20));
    REQUIRE(sketch.get_min_item() == "a");
    REQUIRE(sketch.get_max_item() == "c");
    REQUIRE(sketch.get_rank("a") == Approx(1000.0 / sketch.get_n()).margin(RANK_EPS_FOR_K_200));
  }

  // cleanup
  REQUIRE(test_allocator_total_bytes == 0);
}


TEST_CASE("kll sketch: iterator weights when level zero is empty", "[kll_sketch]") {
  // merges can leave level zero empty; the iterator must still give each item the weight of its level
  bool found_empty_level_zero = false;
  for (int trial = 0; trial < 50; ++trial) {
    kll_float_sketch target(8, std::less<float>(), 0);
    for (int j = 0; j < 1 + trial % 5; ++j) {
      kll_float_sketch sketch(8, std::less<float>(), 0);
      for (int i = 0; i < 10 + (trial * 37 + j * 11) % 300; ++i) sketch.update(static_cast<float>(i));
      target.merge(sketch);
    }
    uint64_t total_weight = 0;
    for (const auto pair: target) total_weight += pair.second;
    REQUIRE(total_weight == target.get_n());
    if (target.to_string(true, false).find("   0: 8, 0\n") != std::string::npos) found_empty_level_zero = true;
  }
  REQUIRE(found_empty_level_zero);
}

TEST_CASE("kll sketch: deserialize rejects inconsistent levels", "[kll_sketch]") {
  using vector_bytes = kll_sketch<int>::vector_bytes;
  const size_t k_offset = 4;
  const size_t n_offset = 8;
  const size_t num_levels_offset = 18;
  const size_t levels_offset = 20;
  auto put_u32 = [](vector_bytes& bytes, size_t offset, uint32_t value) {
    std::memcpy(bytes.data() + offset, &value, sizeof(value));
  };
  auto get_u32 = [](const vector_bytes& bytes, size_t offset) {
    uint32_t value;
    std::memcpy(&value, bytes.data() + offset, sizeof(value));
    return value;
  };
  auto check_rejected = [](const vector_bytes& bytes) {
    REQUIRE_THROWS_AS(kll_sketch<int>::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    s.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    REQUIRE_THROWS_AS(kll_sketch<int>::deserialize(s), std::invalid_argument);
  };

  kll_sketch<int> one_level(8);
  for (int i = 0; i < 3; ++i) one_level.update(i);
  kll_sketch<int> three_levels(8);
  for (int i = 0; i < 40; ++i) three_levels.update(i);
  REQUIRE(three_levels.serialize()[num_levels_offset] == 3);

  SECTION("first level beyond capacity") {
    auto bytes = one_level.serialize();
    put_u32(bytes, levels_offset, 1009);
    check_rejected(bytes);
  }

  SECTION("level beyond capacity") {
    auto bytes = three_levels.serialize();
    put_u32(bytes, levels_offset + sizeof(uint32_t), 100000);
    check_rejected(bytes);
  }

  SECTION("decreasing levels") {
    auto bytes = three_levels.serialize();
    REQUIRE(get_u32(bytes, levels_offset) > 0);
    put_u32(bytes, levels_offset + sizeof(uint32_t), 0);
    check_rejected(bytes);
  }

  SECTION("no retained items") {
    auto bytes = one_level.serialize();
    const uint32_t capacity = get_u32(bytes, levels_offset) + one_level.get_num_retained();
    put_u32(bytes, levels_offset, capacity);
    bytes.resize(bytes.size() - one_level.get_num_retained() * sizeof(int)); // no items after min and max
    check_rejected(bytes);
  }

  SECTION("n above 2^63 - 1") {
    auto bytes = three_levels.serialize();
    const uint64_t n = kll_constants::MAX_N + 1;
    std::memcpy(bytes.data() + n_offset, &n, sizeof(n));
    check_rejected(bytes);
  }

  SECTION("n of zero") {
    auto bytes = three_levels.serialize();
    const uint64_t n = 0;
    std::memcpy(bytes.data() + n_offset, &n, sizeof(n));
    check_rejected(bytes);
  }

  SECTION("n below the number of retained items") {
    auto bytes = three_levels.serialize();
    const uint64_t n = three_levels.get_num_retained() - 1;
    std::memcpy(bytes.data() + n_offset, &n, sizeof(n));
    check_rejected(bytes);
  }

  SECTION("one level with n above the number of retained items") {
    // nothing has been compacted with one level, so every item has a weight of 1
    auto bytes = one_level.serialize();
    REQUIRE(bytes[num_levels_offset] == 1);
    const uint64_t n = one_level.get_num_retained() + 1;
    std::memcpy(bytes.data() + n_offset, &n, sizeof(n));
    check_rejected(bytes);
  }

  SECTION("n above or below the total weight") {
    // n is exactly the sum of the weights, 2^level, of the retained items
    for (const int64_t delta : {1, -1}) {
      auto bytes = three_levels.serialize();
      const uint64_t n = three_levels.get_n() + delta;
      std::memcpy(bytes.data() + n_offset, &n, sizeof(n));
      check_rejected(bytes);
    }
  }

  // 61 levels, the most a sketch can have: one item on each of levels 0 to 59 and
  // top_items on level 60, so the total weight is 2^60 - 1 + top_items * 2^60
  auto weighty_image = [&](uint32_t top_items) {
    const uint8_t num_levels = 61;
    const uint32_t num_items = num_levels - 1 + top_items;
    auto bytes = three_levels.serialize();
    bytes.resize(levels_offset);
    const uint64_t n = kll_constants::MAX_N;
    std::memcpy(bytes.data() + n_offset, &n, sizeof(n));
    bytes[num_levels_offset] = num_levels;
    const uint32_t capacity = kll_helper::compute_total_capacity(8, 8, num_levels);
    for (uint8_t lvl = 0; lvl < num_levels; ++lvl) {
      bytes.resize(bytes.size() + sizeof(uint32_t));
      put_u32(bytes, bytes.size() - sizeof(uint32_t), capacity - num_items + lvl);
    }
    for (uint32_t i = 0; i < num_items + 2; ++i) { // min, max and the items
      const int item = static_cast<int>(i < 2 ? i * (num_items - 1) : i - 2);
      bytes.resize(bytes.size() + sizeof(int));
      std::memcpy(bytes.data() + bytes.size() - sizeof(int), &item, sizeof(int));
    }
    return bytes;
  };

  SECTION("n of 2^63 - 1 is accepted") {
    const auto bytes = weighty_image(7);
    REQUIRE(kll_sketch<int>::deserialize(bytes.data(), bytes.size()).get_n() == kll_constants::MAX_N);
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    s.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    REQUIRE(kll_sketch<int>::deserialize(s).get_n() == kll_constants::MAX_N);
  }

  SECTION("weights summing past 2^64") {
    check_rejected(weighty_image(8)); // 2^63 + 2^60 - 1, above n
    check_rejected(weighty_image(23)); // 2^64 + 2^63 - 1, which wraps to n in 64 bits
  }

  SECTION("zero levels") {
    auto bytes = three_levels.serialize();
    bytes[num_levels_offset] = 0;
    check_rejected(bytes);
  }

  SECTION("k below minimum") {
    auto bytes = three_levels.serialize();
    const uint16_t k = 4;
    std::memcpy(bytes.data() + k_offset, &k, sizeof(k));
    check_rejected(bytes);
  }

  SECTION("levels beyond the input") {
    auto bytes = three_levels.serialize();
    bytes[num_levels_offset] = 40;
    bytes.resize(levels_offset);
    REQUIRE_THROWS_AS(kll_sketch<int>::deserialize(bytes.data(), bytes.size()), std::out_of_range);
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    s.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    REQUIRE_THROWS_AS(kll_sketch<int>::deserialize(s), std::runtime_error);
  }
}

// A deserialized sketch has a buffer of the full size.
template<typename Sketch>
static Sketch with_full_buffer(const Sketch& sketch) {
  auto bytes = sketch.serialize();
  return Sketch::deserialize(bytes.data(), bytes.size(), serde<typename Sketch::value_type>(),
      sketch.get_comparator(), sketch.get_allocator());
}

// Applies fn to both sketches with the same random bits, so that they compact the same way.
template<typename Sketch, typename Fn>
static void apply_to_both(Sketch& growing, Sketch& full, const Fn& fn) {
  const auto random_bit = random_utils::random_bit;
  fn(growing);
  random_utils::random_bit = random_bit;
  fn(full);
}

template<typename Sketch>
static std::vector<std::pair<typename Sketch::value_type, uint64_t>> items_and_weights(const Sketch& sketch) {
  std::vector<std::pair<typename Sketch::value_type, uint64_t>> result;
  for (const auto pair: sketch) { result.emplace_back(pair.first, pair.second); }
  return result;
}

// Requires the same retained items and weights, the same query results and the same bytes.
template<typename Sketch>
static void require_identical(const Sketch& growing, const Sketch& full) {
  REQUIRE(growing.get_n() == full.get_n());
  REQUIRE(growing.get_num_retained() == full.get_num_retained());
  REQUIRE(growing.is_estimation_mode() == full.is_estimation_mode());
  REQUIRE(growing.get_normalized_rank_error(false) == full.get_normalized_rank_error(false));
  REQUIRE(growing.get_normalized_rank_error(true) == full.get_normalized_rank_error(true));
  REQUIRE(items_and_weights(growing) == items_and_weights(full));
  if (!growing.is_empty()) {
    REQUIRE(growing.get_min_item() == full.get_min_item());
    REQUIRE(growing.get_max_item() == full.get_max_item());
    std::vector<typename Sketch::value_type> split_points;
    for (int i = 0; i <= 100; ++i) {
      const double rank = i / 100.0;
      for (const bool inclusive: {false, true}) {
        const auto quantile = growing.get_quantile(rank, inclusive);
        REQUIRE(quantile == full.get_quantile(rank, inclusive));
        REQUIRE(growing.get_rank(quantile, inclusive) == full.get_rank(quantile, inclusive));
      }
      split_points.push_back(growing.get_quantile(rank));
    }
    split_points.erase(std::unique(split_points.begin(), split_points.end()), split_points.end());
    for (const bool inclusive: {false, true}) {
      REQUIRE(growing.get_PMF(split_points.data(), split_points.size(), inclusive)
          == full.get_PMF(split_points.data(), split_points.size(), inclusive));
      REQUIRE(growing.get_CDF(split_points.data(), split_points.size(), inclusive)
          == full.get_CDF(split_points.data(), split_points.size(), inclusive));
    }
  }
  REQUIRE(growing.serialize() == full.serialize());
  std::stringstream growing_stream, full_stream;
  growing.serialize(growing_stream);
  full.serialize(full_stream);
  REQUIRE(growing_stream.str() == full_stream.str());
  REQUIRE(growing.to_string(true, false) == full.to_string(true, false));
}

// Sizes of the items buffer as it grows by 8x up to k.
static std::vector<uint32_t> buffer_sizes(uint16_t k) {
  std::vector<uint32_t> sizes = {std::min(k, kll_constants::DEFAULT_K)};
  while (sizes.back() < k) {
    sizes.push_back(std::min<uint32_t>(sizes.back() * 8, k));
  }
  return sizes;
}

// Updates a sketch and a copy of it with a full buffer the same way, and requires the same results.
template<typename Sketch>
static void require_same_as_full_buffer(Sketch& growing, uint32_t num_items) {
  auto full = with_full_buffer(growing);
  random_utils::random_bit.seed(4);
  for (uint32_t i = 0; i < num_items; ++i) {
    const auto item = static_cast<typename Sketch::value_type>(i % 7777);
    apply_to_both(growing, full, [&item](Sketch& sketch) { sketch.update(item); });
    if (i == 1000 || i == 20000) { require_identical(growing, full); }
  }
  require_identical(growing, full);
}

TEST_CASE("kll sketch: lazy growth of the items buffer", "[kll_sketch]") {
  test_allocator_total_bytes = 0;
  const long long levels_bytes = 2 * sizeof(uint32_t);

  SECTION("k below DEFAULT_K allocates k items") {
    const uint16_t k = kll_constants::DEFAULT_K / 2;
    kll_float_sketch sketch(k, std::less<float>(), 0);
    sketch.update(0);
    REQUIRE(test_allocator_total_bytes == static_cast<long long>(levels_bytes + k * sizeof(float)));
    for (int i = 1; i < k; ++i) { sketch.update(static_cast<float>(i)); }
    REQUIRE(test_allocator_total_bytes == static_cast<long long>(levels_bytes + k * sizeof(float)));
  }

  SECTION("buffer grows by 8x up to k") {
    REQUIRE(buffer_sizes(kll_constants::MAX_K) == std::vector<uint32_t>{200, 1600, 12800, 65535});
    kll_float_sketch sketch(kll_constants::MAX_K, std::less<float>(), 0);
    // nothing is allocated for items before the first update
    REQUIRE(test_allocator_total_bytes == levels_bytes);
    uint32_t n = 0;
    for (const uint32_t size: buffer_sizes(kll_constants::MAX_K)) {
      while (n < size) {
        sketch.update(static_cast<float>(n++));
        // the buffer grows when an item does not fit
        REQUIRE(test_allocator_total_bytes == static_cast<long long>(levels_bytes + size * sizeof(float)));
      }
    }
    REQUIRE_FALSE(sketch.is_estimation_mode());
    sketch.update(0);
    REQUIRE(sketch.is_estimation_mode());
  }

  SECTION("merge grows the buffer like updates") {
    kll_float_sketch other(kll_constants::MAX_K, std::less<float>(), 0);
    for (int i = 0; i < 1000; ++i) { other.update(static_cast<float>(i)); }
    const long long other_bytes = test_allocator_total_bytes;
    kll_float_sketch sketch(kll_constants::MAX_K, std::less<float>(), 0);
    sketch.merge(other);
    REQUIRE(test_allocator_total_bytes - other_bytes == static_cast<long long>(levels_bytes + 1600 * sizeof(float)));
    REQUIRE(sketch.get_n() == 1000);
  }

  SECTION("same as a full buffer through compactions") {
    // the buffer grows 1, 2 and 3 times before it reaches these k
    const uint16_t ks[] = {201, 5000, 20000};
    for (const uint16_t k: ks) {
      random_utils::random_bit.seed(k);
      kll_float_sketch growing(k, std::less<float>(), 0);
      growing.update(0);
      const long long growing_bytes = test_allocator_total_bytes;
      kll_float_sketch full = with_full_buffer(growing);
      REQUIRE(test_allocator_total_bytes - growing_bytes == static_cast<long long>(levels_bytes + k * sizeof(float)));
      const auto sizes = buffer_sizes(k);
      for (uint32_t n = 2; n <= 10u * k; ++n) {
        const float item = static_cast<float>((n * 7919) % 10007) / 3;
        apply_to_both(growing, full, [item](kll_float_sketch& sketch) { sketch.update(item); });
        const bool at_growth = std::find(sizes.begin(), sizes.end(), n) != sizes.end()
            || std::find(sizes.begin(), sizes.end(), n - 1) != sizes.end();
        if (at_growth || n % 997 == 0 || n % k <= 1) { require_identical(growing, full); }
      }
      REQUIRE(growing.is_estimation_mode());
      require_identical(growing, full);
    }
  }

  SECTION("same as a full buffer when merging") {
    random_utils::random_bit.seed(3);
    // exact mode sketches first, so that merging grows the buffer before compactions start
    const std::vector<std::pair<uint16_t, uint32_t>> k_and_n = {
        {30000, 1000}, {30000, 3000}, {20000, 15000}, {2000, 10000}, {8, 100}, {20000, 60000}};
    std::vector<kll_float_sketch> others;
    for (const auto& shape: k_and_n) {
      others.emplace_back(shape.first, std::less<float>(), 0);
      for (uint32_t i = 0; i < shape.second; ++i) { others.back().update(static_cast<float>((i * 31) % 4999)); }
    }
    for (const bool reversed: {false, true}) {
      kll_float_sketch growing(20000, std::less<float>(), 0);
      growing.update(0);
      kll_float_sketch full = with_full_buffer(growing);
      for (size_t i = 0; i < others.size(); ++i) {
        const auto& other = others[reversed ? others.size() - 1 - i : i];
        apply_to_both(growing, full, [&other](kll_float_sketch& sketch) { sketch.merge(other); });
        require_identical(growing, full);
      }
      for (int i = 0; i < 50000; ++i) {
        apply_to_both(growing, full, [i](kll_float_sketch& sketch) { sketch.update(static_cast<float>(i)); });
      }
      require_identical(growing, full);
    }
  }

  SECTION("copies, moves and converted sketches keep growing the same") {
    kll_float_sketch sketch(kll_constants::MAX_K, std::less<float>(), 0);
    for (int i = 0; i < 500; ++i) { sketch.update(static_cast<float>(i)); }
    kll_float_sketch copied(sketch);
    kll_float_sketch assigned(8, std::less<float>(), 0);
    assigned = sketch;
    kll_float_sketch to_move(sketch);
    kll_float_sketch moved(std::move(to_move));
    kll_float_sketch move_assigned(8, std::less<float>(), 0);
    kll_float_sketch to_move_assign(sketch);
    move_assigned = std::move(to_move_assign);
    for (auto* growing: {&sketch, &copied, &assigned, &moved, &move_assigned}) {
      require_same_as_full_buffer(*growing, 200000);
    }
    kll_float_sketch source(kll_constants::MAX_K, std::less<float>(), 0);
    for (int i = 0; i < 500; ++i) { source.update(static_cast<float>(i)); }
    kll_sketch<double, std::less<double>, test_allocator<double>> converted(source, std::less<double>(), 0);
    require_same_as_full_buffer(converted, 200000);
  }

  SECTION("same as a full buffer with strings") {
    random_utils::random_bit.seed(5);
    kll_string_sketch growing(5000, std::less<std::string>(), 0);
    growing.update("0");
    kll_string_sketch full = with_full_buffer(growing);
    for (int i = 1; i < 30000; ++i) {
      const std::string item = std::to_string((i * 7919) % 10007);
      apply_to_both(growing, full, [&item](kll_string_sketch& sketch) { sketch.update(item); });
      if (i == 199 || i == 200 || i == 1599 || i == 1600 || i == 4999 || i == 10000) { require_identical(growing, full); }
    }
    require_identical(growing, full);
  }

  SECTION("reserve() allocates k items, so the buffer does not grow") {
    kll_float_sketch sketch(kll_constants::MAX_K, std::less<float>(), 0);
    sketch.reserve();
    const long long full_bytes = levels_bytes + kll_constants::MAX_K * sizeof(float);
    REQUIRE(test_allocator_total_bytes == full_bytes);
    sketch.reserve();
    REQUIRE(test_allocator_total_bytes == full_bytes);
    for (uint32_t i = 0; i < kll_constants::MAX_K; ++i) {
      sketch.update(static_cast<float>(i));
      REQUIRE(test_allocator_total_bytes == full_bytes);
    }
    REQUIRE_FALSE(sketch.is_estimation_mode());
  }

  SECTION("reserve() after updates grows the buffer to k items") {
    kll_float_sketch sketch(kll_constants::MAX_K, std::less<float>(), 0);
    for (int i = 0; i < 10; ++i) sketch.update(static_cast<float>(i));
    REQUIRE(test_allocator_total_bytes == static_cast<long long>(levels_bytes + kll_constants::DEFAULT_K * sizeof(float)));
    sketch.reserve();
    const long long bytes = test_allocator_total_bytes;
    REQUIRE(bytes == static_cast<long long>(levels_bytes + kll_constants::MAX_K * sizeof(float)));
    REQUIRE(sketch.get_n() == 10);
    REQUIRE(sketch.get_min_item() == 0);
    REQUIRE(sketch.get_max_item() == 9);
    for (const auto pair: sketch) REQUIRE(pair.second == 1);
    for (int i = 10; i < kll_constants::MAX_K; ++i) sketch.update(static_cast<float>(i));
    REQUIRE(test_allocator_total_bytes == bytes); // no growth before the first compaction
    sketch.reserve(); // the buffer is already at k items
    REQUIRE(test_allocator_total_bytes == bytes);
    REQUIRE_FALSE(sketch.is_estimation_mode());
    REQUIRE(sketch.get_rank(100) == Approx(101.0 / kll_constants::MAX_K)); // inclusive
  }

  SECTION("same as a full buffer after reserve()") {
    random_utils::random_bit.seed(6);
    kll_float_sketch reserved(5000, std::less<float>(), 0);
    reserved.reserve();
    reserved.update(0);
    kll_float_sketch full = with_full_buffer(reserved);
    kll_float_sketch growing(5000, std::less<float>(), 0);
    growing.update(0);
    for (int i = 1; i < 30000; ++i) {
      const float item = static_cast<float>((i * 7919) % 10007);
      const auto random_bit = random_utils::random_bit;
      reserved.update(item);
      random_utils::random_bit = random_bit;
      full.update(item);
      random_utils::random_bit = random_bit;
      growing.update(item);
    }
    // compare the raw items first: queries sort level zero in place
    REQUIRE(items_and_weights(growing) == items_and_weights(reserved));
    require_identical(reserved, full);
  }

  // cleanup
  REQUIRE(test_allocator_total_bytes == 0);
}

// The sorted view of a string sketch points into the items buffer, which reserve() can replace
TEST_CASE("kll sketch: reserve() after a query", "[kll_sketch]") {
  kll_sketch<std::string> sketch(5000); // the buffer starts at 200 items
  for (int i = 0; i < 100; ++i) sketch.update(std::string(64, 'x') + std::to_string(1000 + i));
  const std::string item = std::string(64, 'x') + "1050";
  const double rank = sketch.get_rank(item); // caches the sorted view
  const std::string median = sketch.get_quantile(0.5);
  sketch.reserve(); // grows the buffer
  REQUIRE(sketch.get_rank(item) == rank);
  REQUIRE(sketch.get_quantile(0.5) == median);
}

// Compaction: level 0 is full, so update(item) compacts it, which can free the item it reads
TEST_CASE("kll sketch: update with aliased item during compaction", "[kll_sketch]") {
  const uint16_t k = 200;
  kll_sketch<std::string> sketch(k);

  for (int i = 0; i < kll_constants::DEFAULT_K; ++i) {
    sketch.update(std::string(64, 'x') + std::to_string(i));
  }

  REQUIRE(sketch.get_n() == kll_constants::DEFAULT_K);

  const std::string& item = sketch.begin()->first;
  const std::string expected = item;

  // Triggers compaction
  sketch.update(item);

  REQUIRE(sketch.get_n() == kll_constants::DEFAULT_K + 1);

  // the compaction emptied level 0, so the first item is the one just added
  REQUIRE(sketch.begin()->first == expected);
  REQUIRE(sketch.begin()->second == 1);
}

// Regrowth: if the buffer starts below k items, update(item) grows it, which can free the item
TEST_CASE("kll sketch: update with aliased item during buffer growth", "[kll_sketch]") {
  const uint16_t k = 5000;
  kll_sketch<std::string> sketch(k);

  for (int i = 0; i < kll_constants::DEFAULT_K; ++i) {
    sketch.update(std::string(64, 'x') + std::to_string(i));
  }

  REQUIRE(sketch.get_n() == kll_constants::DEFAULT_K);

  const std::string& item = sketch.begin()->first;
  const std::string expected = item;

  sketch.update(item);

  REQUIRE(sketch.get_n() == kll_constants::DEFAULT_K + 1);

  uint32_t count = 0;
  for (const auto& entry : sketch) {
    if (entry.first == expected) {
      ++count;
    }
  }
  REQUIRE(count == 2);
}

namespace {

// a comparator that can't be default-constructed: the sketch must use its own comparator everywhere
struct ordered_by {
  bool descending;
  explicit ordered_by(bool d): descending(d) {}
  bool operator()(int a, int b) const { return descending ? b < a : a < b; }
};

} // namespace

TEST_CASE("kll sketch: compaction and merge use the sketch's comparator", "[kll_sketch]") {
  kll_sketch<int, ordered_by> sketch(8, ordered_by(true));
  kll_sketch<int, ordered_by> other(8, ordered_by(true));
  for (int i = 0; i < 1000; ++i) {
    sketch.update(i);
    other.update(i + 1000);
  }
  sketch.merge(other);
  REQUIRE(sketch.get_n() == 2000);
  REQUIRE(sketch.get_min_item() == 1999); // first in descending order
  REQUIRE(sketch.get_max_item() == 0);
  // the converting constructor checks that every level above zero is sorted by the comparator
  const kll_sketch<int, ordered_by> copy(sketch, ordered_by(true));
  REQUIRE(copy.get_n() == 2000);
  REQUIRE(sketch.get_rank(1000) == Approx(0.5).margin(RANK_EPS_FOR_K_200 * 10));
}

TEST_CASE("kll sketch: reset", "[kll_sketch]") {
  test_allocator_total_bytes = 0;
  {
    kll_float_sketch expected(64, std::less<float>(), 0);
    kll_float_sketch sketch(64, std::less<float>(), 0);
    sketch.reset(); // no effect on an empty sketch
    REQUIRE(sketch.is_empty());
    // merging with a sketch of a smaller k affects the rank error
    kll_float_sketch smaller(32, std::less<float>(), 0);
    for (int i = 0; i < 10000; ++i) smaller.update(static_cast<float>(i));
    sketch.merge(smaller);
    REQUIRE(sketch.get_normalized_rank_error(false) > expected.get_normalized_rank_error(false));
    for (int i = 0; i < 10000; ++i) sketch.update(static_cast<float>(i));
    REQUIRE(sketch.is_estimation_mode());
    REQUIRE(sketch.get_quantile(1) == 9999); // this caches the sorted view
    sketch.reset();
    REQUIRE(sketch.is_empty());
    REQUIRE(sketch.get_n() == 0);
    REQUIRE(sketch.get_num_retained() == 0);
    REQUIRE_FALSE(sketch.is_estimation_mode());
    REQUIRE(sketch.get_k() == 64);
    REQUIRE(sketch.get_normalized_rank_error(false) == expected.get_normalized_rank_error(false));
    REQUIRE_THROWS_AS(sketch.get_min_item(), std::runtime_error);
    REQUIRE_THROWS_AS(sketch.get_quantile(0.5), std::runtime_error);
    for (int i = 0; i < 50; ++i) {
      sketch.update(static_cast<float>(i));
      expected.update(static_cast<float>(i));
    }
    REQUIRE(sketch.get_max_item() == 49);
    REQUIRE(sketch.serialize() == expected.serialize());
    REQUIRE(sketch.get_quantile(1) == 49); // this sorts the items

    kll_string_sketch strings(64, std::less<std::string>(), 0);
    for (int i = 0; i < 1000; ++i) strings.update("a string that needs its own storage " + std::to_string(i));
    strings.reset();
    REQUIRE(strings.is_empty());
    strings.update("a");
    REQUIRE(strings.get_quantile(0.5) == "a");
  }
  REQUIRE(test_allocator_total_bytes == 0);
}

TEST_CASE("kll sketch: rank and quantile bounds", "[kll_sketch]") {
  kll_float_sketch sketch(64, std::less<float>(), 0);
  const double eps = sketch.get_normalized_rank_error(false);
  REQUIRE(sketch.get_rank_lower_bound(0.5) == 0.5 - eps);
  REQUIRE(sketch.get_rank_upper_bound(0.5) == 0.5 + eps);
  REQUIRE(sketch.get_rank_lower_bound(eps / 2) == 0);
  REQUIRE(sketch.get_rank_upper_bound(eps / 2) == eps / 2 + eps);
  REQUIRE(sketch.get_rank_lower_bound(1) == 1 - eps);
  REQUIRE(sketch.get_rank_upper_bound(1) == 1);
  REQUIRE_THROWS_AS(sketch.get_quantile_lower_bound(0.5), std::runtime_error); // empty
  REQUIRE_THROWS_AS(sketch.get_quantile_upper_bound(0.5), std::runtime_error);

  const int n = 10000;
  for (int i = 1; i <= n; ++i) sketch.update(static_cast<float>(i));
  for (int i = 0; i <= 100; ++i) {
    const double rank = i / 100.0;
    REQUIRE(sketch.get_quantile_lower_bound(rank) == sketch.get_quantile(sketch.get_rank_lower_bound(rank)));
    REQUIRE(sketch.get_quantile_upper_bound(rank) == sketch.get_quantile(sketch.get_rank_upper_bound(rank)));
    REQUIRE(sketch.get_quantile_lower_bound(rank) <= sketch.get_quantile(rank));
    REQUIRE(sketch.get_quantile(rank) <= sketch.get_quantile_upper_bound(rank));
  }
  REQUIRE(sketch.get_quantile_lower_bound(0.5) < sketch.get_quantile_upper_bound(0.5));

  for (const double rank: {-0.001, 1.001, std::numeric_limits<double>::quiet_NaN()}) {
    REQUIRE_THROWS_AS(sketch.get_rank_lower_bound(rank), std::invalid_argument);
    REQUIRE_THROWS_AS(sketch.get_rank_upper_bound(rank), std::invalid_argument);
    REQUIRE_THROWS_AS(sketch.get_quantile_lower_bound(rank), std::invalid_argument);
    REQUIRE_THROWS_AS(sketch.get_quantile_upper_bound(rank), std::invalid_argument);
  }
}

TEST_CASE("kll sketch: k from normalized rank error", "[kll_sketch]") {
  using sketch_type = kll_sketch<float>;
  for (const bool pmf: {false, true}) {
    uint32_t num_failures = 0;
    for (uint32_t k = kll_constants::MIN_K; k <= kll_constants::MAX_K; ++k) {
      const double epsilon = sketch_type::get_normalized_rank_error(static_cast<uint16_t>(k), pmf);
      if (sketch_type::get_k_from_epsilon(epsilon, pmf) != k) ++num_failures;
      // a little smaller error needs a larger k
      const uint32_t next_k = std::min<uint32_t>(k + 1, kll_constants::MAX_K);
      if (sketch_type::get_k_from_epsilon(epsilon * 0.999999, pmf) != next_k) ++num_failures;
    }
    REQUIRE(num_failures == 0);
    // smaller than the error of the largest k
    REQUIRE(sketch_type::get_k_from_epsilon(1e-9, pmf) == kll_constants::MAX_K);
    REQUIRE(sketch_type::get_k_from_epsilon(std::numeric_limits<double>::denorm_min(), pmf) == kll_constants::MAX_K);
    REQUIRE(sketch_type::get_k_from_epsilon(1, pmf) == kll_constants::MIN_K);
    for (const double epsilon: {0.0, -0.01, 1.001, std::numeric_limits<double>::infinity(),
        std::numeric_limits<double>::quiet_NaN()}) {
      REQUIRE_THROWS_AS(sketch_type::get_k_from_epsilon(epsilon, pmf), std::invalid_argument);
    }
  }
}

TEST_CASE("kll sketch: serialize with a header", "[kll_sketch]") {
  // with a header, the bytes after it round-trip, and the serde is given the true end of the buffer:
  // one that writes more than it reported must be stopped by its capacity check
  for (int n: {1, 3, 1000}) {
    CAPTURE(n);
    kll_sketch<std::string> sketch(200);
    for (int i = 0; i < n; ++i) sketch.update(std::to_string(i));
    const unsigned header_size = 16;
    const auto bytes = sketch.serialize(header_size);
    const auto copy = kll_sketch<std::string>::deserialize(bytes.data() + header_size, bytes.size() - header_size);
    REQUIRE(copy.get_n() == sketch.get_n());
    REQUIRE_THROWS_AS(sketch.serialize(header_size, undersized_string_serde()), std::out_of_range);
  }
}

TEST_CASE("kll sketch: postfix increment of an iterator", "[kll_sketch]") {
  const int n = GENERATE(1, 10, 1000); // exact and estimation mode
  kll_sketch<float> sketch(8);
  kll_sketch<std::string> string_sketch(8);
  for (int i = 0; i < n; ++i) {
    sketch.update(static_cast<float>(i));
    string_sketch.update("a string that is too long to be stored inline " + std::to_string(i));
  }
  check_postfix_increment(sketch.begin(), sketch.end(), sketch.get_num_retained());
  check_postfix_increment(string_sketch.begin(), string_sketch.end(), string_sketch.get_num_retained());
}

} /* namespace datasketches */
