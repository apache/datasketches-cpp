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
#include <stdexcept>
#include <cmath>
#include <limits>
#include <sstream>
#include <fstream>

#include <quantiles_sketch.hpp>
#include <test_allocator.hpp>
#include <common_defs.hpp>
#include <undersized_serde.hpp>
#include <postfix_increment_check.hpp>

namespace datasketches {

static const double RANK_EPS_FOR_K_128 = 0.01725;
static const double NUMERIC_NOISE_TOLERANCE = 1E-6;

// typical usage would be just quantiles_sketch<float> or quantiles_sketch<std::string>, but here we use test_allocator
using quantiles_float_sketch = quantiles_sketch<float, std::less<float>, test_allocator<float>>;
using quantiles_string_sketch = quantiles_sketch<std::string, std::less<std::string>, test_allocator<std::string>>;

TEST_CASE("quantiles sketch", "[quantiles_sketch]") {

  // setup
  test_allocator_total_bytes = 0;

  SECTION("k limits") {
    //std::cout << "sizeof(quantiles_sketch<float>)=" << sizeof(quantiles_sketch<float>) << '\n';
    quantiles_float_sketch sketch1(quantiles_constants::MIN_K, std::less<float>(), 0); // this should work
    quantiles_float_sketch sketch2(quantiles_constants::MAX_K, std::less<float>(), 0); // this should work
    REQUIRE_THROWS_AS(new quantiles_float_sketch(quantiles_constants::MIN_K - 1, std::less<float>(), 0), std::invalid_argument);
    REQUIRE_THROWS_AS(new quantiles_float_sketch(40, std::less<float>(), 0), std::invalid_argument); // not power of 2
    // MAX_K + 1 makes no sense because k is uint16_t
  }

  SECTION("empty") {
    quantiles_float_sketch sketch(128, std::less<float>(), 0);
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
      unused(pair);
      FAIL("should be no iterations over an empty sketch");
    }
}

  SECTION("get bad quantile") {
    quantiles_float_sketch sketch(64, std::less<float>(), 0);
    sketch.update(0.0f); // has to be non-empty to reach the check
    REQUIRE_THROWS_AS(sketch.get_quantile(-1), std::invalid_argument);
    REQUIRE_THROWS_AS(sketch.get_quantile(1.5), std::invalid_argument);
    REQUIRE_THROWS_AS(sketch.get_quantile(std::numeric_limits<double>::quiet_NaN()), std::invalid_argument);
    REQUIRE_THROWS_AS(sketch.get_sorted_view().get_quantile(std::numeric_limits<double>::quiet_NaN()), std::invalid_argument);
  }

  SECTION("one item") {
    quantiles_float_sketch sketch(128, std::less<float>(), 0);
    sketch.update(1.0f);
    REQUIRE_FALSE(sketch.is_empty());
    REQUIRE_FALSE(sketch.is_estimation_mode());
    REQUIRE(sketch.get_n() == 1);
    REQUIRE(sketch.get_num_retained() == 1);
    REQUIRE(sketch.get_rank(0) == 0);
    REQUIRE(sketch.get_rank(1.0f) == 1);
    REQUIRE(sketch.get_rank(1.0f, false) == 0);
    REQUIRE(sketch.get_rank(2.0f, false) == 1);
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
    quantiles_float_sketch sketch(256, std::less<float>(), 0);
    sketch.update(std::numeric_limits<float>::quiet_NaN());
    REQUIRE(sketch.is_empty());

    sketch.update(0.0f);
    sketch.update(std::numeric_limits<float>::quiet_NaN());
    REQUIRE(sketch.get_n() == 1);
  }


  SECTION("sampling mode") {
    const uint16_t k = 8;
    const uint32_t n = 16 * (2 * k) + 1;
    quantiles_float_sketch sk(k, std::less<float>(), 0);
    for (uint32_t i = 0; i < n; ++i) {
      sk.update(static_cast<float>(i));
    }
  }

  SECTION("many items, exact mode") {
    const uint32_t n = 100;
    quantiles_float_sketch sketch(128, std::less<float>(), 0);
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

    int count = 0;
    for (auto pair: sketch) {
      REQUIRE(pair.second == 1);
      ++count;
    }
    REQUIRE(count == n);

    for (uint32_t i = 1; i <= n; i++) {
      const double true_rank_inclusive = static_cast<double>(i) / n;
      REQUIRE(sketch.get_rank(static_cast<float>(i)) == true_rank_inclusive);
      const double true_rank_exclusive = static_cast<double>(i - 1) / n;
      REQUIRE(sketch.get_rank(static_cast<float>(i), false) == true_rank_exclusive);
    }
  }

  SECTION("10 items") {
    quantiles_float_sketch sketch(128, std::less<float>(), 0);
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
    REQUIRE(sketch.get_quantile(0) == 1);
    REQUIRE(sketch.get_quantile(0.5) == 5);
    REQUIRE(sketch.get_quantile(0.99) == 10);
    REQUIRE(sketch.get_quantile(1) == 10);
  }

  SECTION("100 items, exact mode") {
    quantiles_float_sketch sketch(128, std::less<float>(), 0);
    for (int i = 1; i <= 100; ++i) sketch.update(static_cast<float>(i));
    REQUIRE(sketch.get_quantile(0) == 1);
    REQUIRE(sketch.get_quantile(0.01) == 1);
    REQUIRE(sketch.get_quantile(0.5) == 50);
    REQUIRE(sketch.get_quantile(0.99) == 99);
    REQUIRE(sketch.get_quantile(1) == 100);
  }

  SECTION("many items, estimation mode") {
    quantiles_float_sketch sketch(128, std::less<float>(), 0);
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
      const double trueRank = static_cast<float>(i + 1) / n;
      const double sketchRank = sketch.get_rank(static_cast<float>(i));
      REQUIRE(sketchRank == Approx(trueRank).margin(RANK_EPS_FOR_K_128));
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

  SECTION("consistency between get_rank and get_PMF/CDF") {
    quantiles_float_sketch sketch(64, std::less<float>(), 0);
    const int n = 1000;
    float values[n];
    for (int i = 0; i < n; i++) {
      sketch.update(static_cast<float>(i));
      values[i] = static_cast<float>(i);
    }

    const auto ranks(sketch.get_CDF(values, n));
    const auto pmf(sketch.get_PMF(values, n));

    double subtotal_pmf(0);
    for (int i = 0; i < n; i++) {
      if (sketch.get_rank(values[i]) != ranks[i]) {
        std::cerr << "checking rank vs CDF for value " << i << std::endl;
        REQUIRE(sketch.get_rank(values[i]) == ranks[i]);
      }
      subtotal_pmf += pmf[i];
      if (std::abs(ranks[i] - subtotal_pmf) > NUMERIC_NOISE_TOLERANCE) {
        std::cerr << "CDF vs PMF for value " << i << std::endl;
        REQUIRE(ranks[i] == Approx(subtotal_pmf).margin(NUMERIC_NOISE_TOLERANCE));
      }
    }
  }

  SECTION("inclusive true vs false") {
    quantiles_sketch<int> sketch(32);
    const int n = 100;
    for (int i = 1; i <= n; i++) {
      sketch.update(i);
    }

    // get_rank()
    // using knowledge of internal structure
    // value still in the base buffer to avoid randomness
    REQUIRE(sketch.get_rank(80, false) == 0.79);
    REQUIRE(sketch.get_rank(80, true) == 0.80);

    // value pushed into higher level
    REQUIRE(sketch.get_rank(50, false) == Approx(0.49).margin(0.01));
    REQUIRE(sketch.get_rank(50, true) == 0.50);

    // get_quantile()
    // value still in base buffer
    REQUIRE(sketch.get_quantile(0.70, false) == 71);
    REQUIRE(sketch.get_quantile(0.70, true) == 70);

    // value pushed into higher levell
    int quantile = sketch.get_quantile(0.30, false);
    if (quantile != 31 && quantile != 32) { FAIL(); }

    quantile = sketch.get_quantile(0.30, true);
    if (quantile != 29 && quantile != 30) { FAIL(); }
  }

  SECTION("stream serialize deserialize empty") {
    quantiles_float_sketch sketch(128, std::less<float>(), 0);
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    sketch.serialize(s);
    REQUIRE(static_cast<size_t>(s.tellp()) == sketch.get_serialized_size_bytes());
    auto sketch2 = quantiles_float_sketch::deserialize(s, serde<float>(), std::less<float>(), 0);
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
    quantiles_float_sketch sketch(256, std::less<float>(), 0);
    auto bytes = sketch.serialize();
    auto sketch2 = quantiles_float_sketch::deserialize(bytes.data(), bytes.size(), serde<float>(),
        std::less<float>(), 0);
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
    quantiles_float_sketch sketch(32, std::less<float>(), 0);
    sketch.update(1.0f);
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    sketch.serialize(s);
    REQUIRE(static_cast<size_t>(s.tellp()) == sketch.get_serialized_size_bytes());
    auto sketch2 = quantiles_float_sketch::deserialize(s, serde<float>(), std::less<float>(), 0);
    REQUIRE(static_cast<size_t>(s.tellp()) == sketch2.get_serialized_size_bytes());
    REQUIRE(s.tellg() == s.tellp());
    REQUIRE_FALSE(sketch2.is_empty());
    REQUIRE_FALSE(sketch2.is_estimation_mode());
    REQUIRE(sketch2.get_n() == 1);
    REQUIRE(sketch2.get_num_retained() == 1);
    REQUIRE(sketch2.get_min_item() == 1);
    REQUIRE(sketch2.get_max_item() == 1);
    REQUIRE(sketch2.get_quantile(0.5) == 1);
    REQUIRE(sketch2.get_rank(0) == 0);
    REQUIRE(sketch2.get_rank(1) == 1);
    REQUIRE(sketch2.get_rank(2) == 1);
  }

  SECTION("bytes serialize deserialize one item") {
    quantiles_float_sketch sketch(64, std::less<float>(), 0);
    sketch.update(1.0f);
    auto bytes = sketch.serialize();
    REQUIRE(bytes.size() == sketch.get_serialized_size_bytes());
    auto sketch2 = quantiles_float_sketch::deserialize(bytes.data(), bytes.size(), serde<float>(),
        std::less<float>(), 0);
    REQUIRE(bytes.size() == sketch2.get_serialized_size_bytes());
    REQUIRE_FALSE(sketch2.is_empty());
    REQUIRE_FALSE(sketch2.is_estimation_mode());
    REQUIRE(sketch2.get_n() == 1);
    REQUIRE(sketch2.get_num_retained() == 1);
    REQUIRE(sketch2.get_min_item() == 1);
    REQUIRE(sketch2.get_max_item() == 1);
    REQUIRE(sketch2.get_quantile(0.5) == 1);
    REQUIRE(sketch2.get_rank(0) == 0);
    REQUIRE(sketch2.get_rank(1) == 1);
    REQUIRE(sketch2.get_rank(2) == 1);
  }

  SECTION("stream serialize deserialize three items") {
    quantiles_float_sketch sketch(128, std::less<float>(), 0);
    sketch.update(1.0f);
    sketch.update(2.0f);
    sketch.update(3.0f);
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    sketch.serialize(s);
    REQUIRE(static_cast<size_t>(s.tellp()) == sketch.get_serialized_size_bytes());
    auto sketch2 = quantiles_float_sketch::deserialize(s, serde<float>(), std::less<float>(), 0);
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
    quantiles_float_sketch sketch(128, std::less<float>(), 0);
    sketch.update(1.0f);
    sketch.update(2.0f);
    sketch.update(3.0f);
    auto bytes = sketch.serialize();
    REQUIRE(bytes.size() == sketch.get_serialized_size_bytes());
    auto sketch2 = quantiles_float_sketch::deserialize(bytes.data(), bytes.size(), serde<float>(),
        std::less<float>(), 0);
    REQUIRE(bytes.size() == sketch2.get_serialized_size_bytes());
    REQUIRE_FALSE(sketch2.is_empty());
    REQUIRE_FALSE(sketch2.is_estimation_mode());
    REQUIRE(sketch2.get_n() == 3);
    REQUIRE(sketch2.get_num_retained() == 3);
    REQUIRE(sketch2.get_min_item() == 1.0);
    REQUIRE(sketch2.get_max_item() == 3.0);
  }

  SECTION("stream serialize deserialize many floats") {
    quantiles_float_sketch sketch(128, std::less<float>(), 0);
    const int n = 1000;
    for (int i = 0; i < n; i++) sketch.update(static_cast<float>(i));
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    sketch.serialize(s);
    REQUIRE(static_cast<size_t>(s.tellp()) == sketch.get_serialized_size_bytes());
    auto sketch2 = quantiles_float_sketch::deserialize(s, serde<float>(), std::less<float>(), 0);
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
    quantiles_float_sketch sketch(128, std::less<float>(), 0);
    const int n = 1000;
    for (int i = 0; i < n; i++) sketch.update(static_cast<float>(i));
    auto bytes = sketch.serialize();
    REQUIRE(bytes.size() == sketch.get_serialized_size_bytes());
    auto sketch2 = quantiles_float_sketch::deserialize(bytes.data(), bytes.size(), serde<float>(),
        std::less<float>(), 0);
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
    REQUIRE_THROWS_AS(quantiles_float_sketch::deserialize(bytes.data(), 7, serde<float>(), std::less<float>(), 0),
        std::out_of_range);
    REQUIRE_THROWS_AS(quantiles_float_sketch::deserialize(bytes.data(), 15, serde<float>(), std::less<float>(), 0),
        std::out_of_range);
    REQUIRE_THROWS_AS(quantiles_float_sketch::deserialize(bytes.data(), bytes.size() - 1, serde<float>(),
        std::less<float>(), 0), std::out_of_range);
  }

  SECTION("bytes serialize deserialize many ints") {
    quantiles_sketch<int> sketch;
    const int n = 1000;
    for (int i = 0; i < n; i++) sketch.update(i);
    auto bytes = sketch.serialize();
    REQUIRE(bytes.size() == sketch.get_serialized_size_bytes());
    auto sketch2 = quantiles_sketch<int>::deserialize(bytes.data(), bytes.size());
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
    REQUIRE_THROWS_AS(quantiles_sketch<int>::deserialize(bytes.data(), 7), std::out_of_range);
    REQUIRE_THROWS_AS(quantiles_sketch<int>::deserialize(bytes.data(), 15), std::out_of_range);
    REQUIRE_THROWS_AS(quantiles_sketch<int>::deserialize(bytes.data(), bytes.size() - 1), std::out_of_range);
  }

  SECTION("out of order split points, float") {
    quantiles_float_sketch sketch(256, std::less<float>(), 0);
    sketch.update(0.0f); // has too be non-empty to reach the check
    float split_points[2] = {1, 0};
    REQUIRE_THROWS_AS(sketch.get_CDF(split_points, 2), std::invalid_argument);
  }

  SECTION("out of order split points, int") {
    quantiles_sketch<int> sketch;
    sketch.update(0); // has too be non-empty to reach the check
    int split_points[2] = {1, 0};
    REQUIRE_THROWS_AS(sketch.get_CDF(split_points, 2), std::invalid_argument);
  }

  SECTION("NaN split point") {
    quantiles_float_sketch sketch(512, std::less<float>(), 0);
    sketch.update(0.0f); // has too be non-empty to reach the check
    float split_points[1] = {std::numeric_limits<float>::quiet_NaN()};
    REQUIRE_THROWS_AS(sketch.get_CDF(split_points, 1), std::invalid_argument);
  }

  SECTION("merge") {
    quantiles_float_sketch sketch1(128, std::less<float>(), 0);
    quantiles_float_sketch sketch2(128, std::less<float>(), 0);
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
    REQUIRE(sketch1.get_quantile(0.5) == Approx(n).margin(n * RANK_EPS_FOR_K_128));
  }

  SECTION("merge from const") {
    quantiles_float_sketch sketch1(128, std::less<float>(), 0);
    quantiles_float_sketch sketch2(128, std::less<float>(), 0);
    const int n = 10000;
    for (int i = 0; i < n; i++) {
      sketch1.update(static_cast<float>(i));
      sketch2.update(static_cast<float>((2 * n) - i - 1));
    }

    REQUIRE(sketch1.get_min_item() == 0.0f);
    REQUIRE(sketch1.get_max_item() == n - 1);
    REQUIRE(sketch2.get_min_item() == n);
    REQUIRE(sketch2.get_max_item() == 2.0f * n - 1);

    sketch1.merge(const_cast<const quantiles_float_sketch&>(sketch2));

    REQUIRE_FALSE(sketch1.is_empty());
    REQUIRE(sketch1.get_n() == 2 * n);
    REQUIRE(sketch1.get_min_item() == 0.0f);
    REQUIRE(sketch1.get_max_item() == 2.0f * n - 1);
    REQUIRE(sketch1.get_quantile(0.5) == Approx(n).margin(n * RANK_EPS_FOR_K_128));
  }

  SECTION("merge lower k") {
    quantiles_float_sketch sketch1(256, std::less<float>(), 0);
    quantiles_float_sketch sketch2(128, std::less<float>(), 0);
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
    REQUIRE(sketch1.get_quantile(0.5) == Approx(n).margin(n * RANK_EPS_FOR_K_128));
  }

  SECTION("merge exact mode, lower k") {
    quantiles_float_sketch sketch1(256, std::less<float>(), 0);
    quantiles_float_sketch sketch2(128, std::less<float>(), 0);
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
    REQUIRE(sketch1.get_quantile(0.5) == Approx(n / 2).margin(n / 2 * RANK_EPS_FOR_K_128));

    sketch2.update(static_cast<float>(0));
    sketch1.merge(sketch2);
    // rank error should not be affected by a merge with a sketch in exact mode with lower k
    REQUIRE(sketch1.get_normalized_rank_error(true) == rank_error_before_merge);
  }

  SECTION("merge min value from other") {
    quantiles_float_sketch sketch1(128, std::less<float>(), 0);
    quantiles_float_sketch sketch2(128, std::less<float>(), 0);
    sketch1.update(1.0f);
    sketch2.update(2.0f);
    sketch2.merge(sketch1);
    REQUIRE(sketch2.get_min_item() == 1.0f);
    REQUIRE(sketch2.get_max_item() == 2.0f);
  }

  SECTION("merge min and max values from other") {
    quantiles_float_sketch sketch1(128, std::less<float>(), 0);
    for (int i = 0; i < 1000000; i++) sketch1.update(static_cast<float>(i));
    quantiles_float_sketch sketch2(128, std::less<float>(), 0);
    sketch2.merge(sketch1);
    REQUIRE(sketch2.get_min_item() == 0.0f);
    REQUIRE(sketch2.get_max_item() == 999999.0f);
  }

  SECTION("merge: two empty") {
    quantiles_float_sketch sk1(128, std::less<float>(), 0);
    quantiles_float_sketch sk2(64, std::less<float>(), 0);
    sk1.merge(sk2);
    REQUIRE(sk1.get_n() == 0);
    REQUIRE(sk1.get_k() == 128);

    sk2.merge(const_cast<const quantiles_float_sketch&>(sk1));
    REQUIRE(sk2.get_n() == 0);
    REQUIRE(sk2.get_k() == 64);
  }

  SECTION("merge: exact as input") {
    const uint16_t k = 128;
    quantiles_float_sketch sketch1(2 * k, std::less<float>(), 0);
    quantiles_float_sketch sketch2(k, std::less<float>(), 0);

    for (int i = 0; i < k / 2; i++) {
      sketch1.update(static_cast<float>(i));
      sketch2.update(static_cast<float>(i));
    }

    for (int i = 0; i < 100 * k; i++) {
      sketch1.update(static_cast<float>(i));
    }

    sketch1.merge(sketch2);
    REQUIRE(sketch1.get_n() == 101 * k);
    REQUIRE(sketch1.get_k() == 2 * k); // no reason to have shrunk
    REQUIRE(sketch1.get_min_item() == 0.0f);
    REQUIRE(sketch1.get_max_item() == static_cast<float>(100 * k - 1));
  }

  SECTION("merge: src estimation, tgt exact, tgt.k > src.k") {
    const uint16_t k = 128;
    quantiles_float_sketch sketch1(2 * k, std::less<float>(), 0);
    quantiles_float_sketch sketch2(k, std::less<float>(), 0);

    for (int i = 0; i < k / 2; i++) {
      sketch1.update(static_cast<float>(i));
      sketch2.update(static_cast<float>(i));
    }

    for (int i = 0; i < 100 * k; i++) {
      sketch2.update(static_cast<float>(i));
    }

    sketch1.merge(sketch2);
    REQUIRE(sketch1.get_n() == 101 * k);
    REQUIRE(sketch1.get_k() == k); // no reason to have shrunk
    REQUIRE(sketch1.get_min_item() == 0.0f);
    REQUIRE(sketch1.get_max_item() == static_cast<float>(100 * k - 1));
  }

  SECTION("merge: both estimation, tgt.k < src.k") {
    const uint16_t k = 128;
    quantiles_float_sketch sketch1(k, std::less<float>(), 0);
    quantiles_float_sketch sketch2(2 * k, std::less<float>(), 0);

    for (int i = 0; i < 100 * k; i++) {
      sketch1.update(static_cast<float>(i));
      sketch2.update(static_cast<float>(-i));
    }

    sketch1.merge(sketch2);
    REQUIRE(sketch1.get_n() == 200 * k);
    REQUIRE(sketch1.get_k() == k); // no reason to have shrunk
    REQUIRE(sketch1.get_min_item() == static_cast<float>(-100 * k + 1));
    REQUIRE(sketch1.get_max_item() == static_cast<float>(100 * k - 1));
    REQUIRE(sketch1.get_quantile(0.5) == Approx(0.0).margin(100 * k * RANK_EPS_FOR_K_128));
  }

  SECTION("merge: src estimation, tgt exact, equal k") {
    const uint16_t k = 128;
    quantiles_float_sketch sketch1(k, std::less<float>(), 0);
    quantiles_float_sketch sketch2(k, std::less<float>(), 0);

    for (int i = 0; i < k / 2; i++) {
      sketch1.update(static_cast<float>(i));
      sketch2.update(static_cast<float>(k - i - 1));
    }

    for (int i = k; i < 100 * k; i++) {
      sketch2.update(static_cast<float>(i));
    }

    sketch1.merge(sketch2);
    REQUIRE(sketch1.get_n() == 100 * k);
    REQUIRE(sketch1.get_k() == k);
    REQUIRE(sketch1.get_min_item() == 0.0f);
    REQUIRE(sketch1.get_max_item() == static_cast<float>(100 * k - 1));
    float n = 100 * k - 1;
    REQUIRE(sketch1.get_quantile(0.5) == Approx(n / 2).margin(n / 2 * RANK_EPS_FOR_K_128));
  }

  SECTION("merge: both estimation, no base buffer, same k") {
    const uint16_t k = 128;
    quantiles_float_sketch sketch1(k, std::less<float>(), 0);
    quantiles_float_sketch sketch2(k, std::less<float>(), 0);

    uint64_t n = 2 * k;
    for (uint64_t i = 0; i < n; i++) {
      sketch1.update(static_cast<float>(i));
      sketch2.update(static_cast<float>(2 * n - i - 1));
    }

    sketch1.merge(sketch2);
    REQUIRE(sketch1.get_n() == 2 * n);
    REQUIRE(sketch1.get_k() == k);
    REQUIRE(sketch1.get_min_item() == 0.0f);
    REQUIRE(sketch1.get_max_item() == static_cast<float>(2 * n - 1));
    REQUIRE(sketch1.get_quantile(0.5) == Approx(n).margin(n * RANK_EPS_FOR_K_128));
  }

  SECTION("merge: both estimation, no base buffer, tgt.k < src.k") {
    const uint16_t k = 128;
    quantiles_float_sketch sketch1(k, std::less<float>(), 0);
    quantiles_float_sketch sketch2(2 * k, std::less<float>(), 0);

    uint64_t n = 4 * k;
    for (uint64_t i = 0; i < n; i++) {
      sketch1.update(static_cast<float>(i));
      sketch2.update(static_cast<float>(2 * n - i - 1));
    }

    sketch1.merge(sketch2);
    REQUIRE(sketch1.get_n() == 2 * n);
    REQUIRE(sketch1.get_k() == k);
    REQUIRE(sketch1.get_min_item() == 0.0f);
    REQUIRE(sketch1.get_max_item() == static_cast<float>(2 * n - 1));
    REQUIRE(sketch1.get_quantile(0.5) == Approx(n).margin(n * RANK_EPS_FOR_K_128));
  }

  SECTION("sketch of ints") {
    quantiles_sketch<int> sketch;
    REQUIRE_THROWS_AS(sketch.get_quantile(0), std::runtime_error);
    REQUIRE_THROWS_AS(sketch.get_min_item(), std::runtime_error);
    REQUIRE_THROWS_AS(sketch.get_max_item(), std::runtime_error);

    const int n = 10000;
    for (int i = 0; i < n; i++) sketch.update(i);

    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    sketch.serialize(s);
    REQUIRE(static_cast<size_t>(s.tellp()) == sketch.get_serialized_size_bytes());
    auto sketch2 = quantiles_sketch<int>::deserialize(s);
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
    quantiles_string_sketch sketch1(128, std::less<std::string>(), 0);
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
    auto sketch2 = quantiles_string_sketch::deserialize(s, serde<std::string>(),
        std::less<std::string>(), 0);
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
    //std::ofstream os("quantiles-string.sk");
    //sketch1.serialize(os);
  }

  SECTION("sketch of strings bytes") {
    quantiles_string_sketch sketch1(128, std::less<std::string>(), 0);
    REQUIRE_THROWS_AS(sketch1.get_quantile(0), std::runtime_error);
    REQUIRE_THROWS_AS(sketch1.get_min_item(), std::runtime_error);
    REQUIRE_THROWS_AS(sketch1.get_max_item(), std::runtime_error);
    REQUIRE(sketch1.get_serialized_size_bytes() == 8);

    const int n = 10000;
    for (int i = 0; i < n; i++) sketch1.update(std::to_string(i));

    REQUIRE(sketch1.get_min_item() == std::string("0"));
    REQUIRE(sketch1.get_max_item() == std::string("9999"));

    auto bytes = sketch1.serialize();
    REQUIRE(bytes.size() == sketch1.get_serialized_size_bytes());
    auto sketch2 = quantiles_string_sketch::deserialize(bytes.data(), bytes.size(), serde<std::string>(),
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
    quantiles_string_sketch sketch1(64, std::less<std::string>(), 0);
    sketch1.update("a");
    auto bytes = sketch1.serialize();
    REQUIRE(bytes.size() == sketch1.get_serialized_size_bytes());
    auto sketch2 = quantiles_string_sketch::deserialize(bytes.data(), bytes.size(),
        serde<std::string>(), std::less<std::string>(), 0);
    REQUIRE(bytes.size() == sketch2.get_serialized_size_bytes());
  }

  SECTION("copy") {
    quantiles_sketch<int> sketch1;
    const int n(1000);
    for (int i = 0; i < n; i++) sketch1.update(i);

    // copy constructor
    quantiles_sketch<int> sketch2(sketch1);
    for (int i = 0; i < n; i++) {
      REQUIRE(sketch2.get_rank(i) == sketch1.get_rank(i));
    }

    // copy assignment
    quantiles_sketch<int> sketch3;
    sketch3 = sketch1;
    for (int i = 0; i < n; i++) {
      REQUIRE(sketch3.get_rank(i) == sketch1.get_rank(i));
    }
  }

  SECTION("move") {
    quantiles_sketch<int> sketch1;
    const int n = 100;
    for (int i = 0; i < n; i++) sketch1.update(i);

    // move constructor
    quantiles_sketch<int> sketch2(std::move(sketch1));
    for (int i = 0; i < n; i++) {
      REQUIRE(sketch2.get_rank(i) == static_cast<double>(i + 1) / n);
    }

    // move assignment
    quantiles_sketch<int> sketch3;
    sketch3 = std::move(sketch2);
    for (int i = 0; i < n; i++) {
      REQUIRE(sketch3.get_rank(i) == static_cast<double>(i + 1) / n);
    }
  }

  SECTION("Type converting copy constructor") {
    const uint16_t k = 8;
    const int n = 403;
    quantiles_sketch<double> sk_double(k);

    quantiles_sketch<float> sk_float(k);
    REQUIRE(sk_float.is_empty());

    for (int i = 0; i < n; ++i) sk_double.update(i + .01);

    quantiles_sketch<int> sk_int(sk_double);
    REQUIRE(sk_double.get_n() == sk_int.get_n());
    REQUIRE(sk_double.get_k() == sk_int.get_k());
    REQUIRE(sk_double.get_num_retained() == sk_int.get_num_retained());

    auto sv_double = sk_double.get_sorted_view();
    std::vector<std::pair<double, uint64_t>> vec_double(sv_double.begin(), sv_double.end());

    auto sv_int = sk_int.get_sorted_view();
    std::vector<std::pair<int, uint64_t>> vec_int(sv_int.begin(), sv_int.end());

    REQUIRE(vec_double.size() == vec_int.size());

    for (size_t i = 0; i < vec_int.size(); ++i) {
      // known truncation with conversion so approximate result
      REQUIRE(vec_double[i].first == Approx(vec_int[i].first).margin(0.1));
      // exact equality for weights
      REQUIRE(vec_double[i].second == vec_int[i].second);
    }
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
    quantiles_sketch<A, less_A> sa;
    sa.update(1);
    sa.update(2);
    sa.update(3);

    quantiles_sketch<B, less_B> sb(sa);
    REQUIRE(sb.get_n() == 3);
  }

  SECTION("comparator and allocator") {
    quantiles_sketch<int> sketch;
    REQUIRE(sketch.get_comparator()(1, 2));
    REQUIRE(sketch.get_allocator() == std::allocator<int>());
  }

  // cleanup
  if (test_allocator_total_bytes != 0) {
    REQUIRE(test_allocator_total_bytes == 0);
  }
}


TEST_CASE("quantiles sketch: serialize with a header", "[quantiles_sketch]") {
  // with a header, the bytes after it round-trip, and the serde is given the true end of the buffer:
  // one that writes more than it reported must be stopped by its capacity check
  for (int n: {1, 3, 1000}) {
    CAPTURE(n);
    quantiles_sketch<std::string> sketch(128);
    for (int i = 0; i < n; ++i) sketch.update(std::to_string(i));
    const unsigned header_size = 16;
    const auto bytes = sketch.serialize(header_size);
    const auto copy = quantiles_sketch<std::string>::deserialize(bytes.data() + header_size, bytes.size() - header_size);
    REQUIRE(copy.get_n() == sketch.get_n());
    REQUIRE_THROWS_AS(sketch.serialize(header_size, undersized_string_serde()), std::out_of_range);
  }
}

TEST_CASE("quantiles sketch: deserialize serial version 1 truncated after min and max", "[quantiles_sketch]") {
  quantiles_sketch<double> sketch(16); // version 1 is only for doubles
  for (int i = 0; i < 1000; ++i) sketch.update(i);
  auto bytes = sketch.serialize();
  // serial version 1 has an unused 8-byte field after min and max
  bytes[0] = 5; // preamble longs
  bytes[1] = 1; // serial version
  bytes[3] &= ~(1 << 3); // not compact
  bytes.resize(8 + sizeof(uint64_t) + 2 * sizeof(double)); // preamble, n, min and max
  REQUIRE_THROWS_AS(quantiles_sketch<double>::deserialize(bytes.data(), bytes.size()), std::out_of_range);
}

TEST_CASE("quantiles sketch: merge into itself", "[quantiles_sketch]") {
  // exact and estimation mode, with a partly filled base buffer
  for (int n: {5, 100, 1000}) {
    CAPTURE(n);
    quantiles_sketch<int> sketch(8);
    for (int i = 0; i < n; ++i) sketch.update((i * 7919) % 10007);
    quantiles_sketch<int> expected(sketch);
    const quantiles_sketch<int> copy(sketch);
    random_utils::rand.seed(1); random_utils::random_bit.seed(1);
    expected.merge(copy);
    const auto expected_bytes = expected.serialize();

    quantiles_sketch<int> lvalue(sketch);
    random_utils::rand.seed(1); random_utils::random_bit.seed(1);
    lvalue.merge(lvalue);
    REQUIRE(lvalue.get_n() == static_cast<uint64_t>(2 * n));
    REQUIRE(lvalue.serialize() == expected_bytes);

    quantiles_sketch<int> rvalue(sketch);
    random_utils::rand.seed(1); random_utils::random_bit.seed(1);
    rvalue.merge(std::move(rvalue));
    REQUIRE(rvalue.serialize() == expected_bytes);
  }
}

// a compact image of a sketch of doubles with the given k and n: n % 2k items in the base buffer,
// and 2k sorted items for each set bit of n / 2k, all consistent with n
static std::vector<uint8_t> quantiles_image_with_n(uint16_t k, uint64_t n) {
  quantiles_sketch<double> source(k);
  for (int i = 0; i < 1000; ++i) source.update(i);
  const auto source_bytes = source.serialize();
  std::vector<uint8_t> bytes(source_bytes.begin(), source_bytes.begin() + 8); // preamble: version, family, flags, k
  auto put = [&bytes](const void* p, size_t size) {
    bytes.insert(bytes.end(), static_cast<const uint8_t*>(p), static_cast<const uint8_t*>(p) + size);
  };
  put(&n, sizeof(n));
  const double min_item = 0;
  const double max_item = 2 * k;
  put(&min_item, sizeof(min_item));
  put(&max_item, sizeof(max_item));
  for (uint64_t i = 0; i < n % (2 * k); ++i) {
    const double item = static_cast<double>(i);
    put(&item, sizeof(item));
  }
  for (uint64_t bits = n / (2 * k); bits != 0; bits >>= 1) {
    if ((bits & 1) == 0) continue;
    for (uint16_t i = 0; i < 2 * k; ++i) {
      const double item = static_cast<double>(i);
      put(&item, sizeof(item));
    }
  }
  return bytes;
}

TEST_CASE("quantiles sketch: reset", "[quantiles_sketch]") {
  test_allocator_total_bytes = 0;
  {
    quantiles_float_sketch expected(64, std::less<float>(), 0);
    quantiles_float_sketch sketch(64, std::less<float>(), 0);
    sketch.reset(); // no effect on an empty sketch
    REQUIRE(sketch.is_empty());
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

    quantiles_string_sketch strings(64, std::less<std::string>(), 0);
    for (int i = 0; i < 1000; ++i) strings.update("a string that needs its own storage " + std::to_string(i));
    strings.reset();
    REQUIRE(strings.is_empty());
    strings.update("a");
    REQUIRE(strings.get_quantile(0.5) == "a");
  }
  REQUIRE(test_allocator_total_bytes == 0);
}

TEST_CASE("quantiles sketch: rank and quantile bounds", "[quantiles_sketch]") {
  quantiles_float_sketch sketch(64, std::less<float>(), 0);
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

TEST_CASE("quantiles sketch: k from normalized rank error", "[quantiles_sketch]") {
  using sketch_type = quantiles_sketch<float>;
  for (const bool pmf: {false, true}) {
    for (uint32_t k = quantiles_constants::MIN_K; k <= quantiles_constants::MAX_K; k *= 2) {
      const double epsilon = sketch_type::get_normalized_rank_error(static_cast<uint16_t>(k), pmf);
      REQUIRE(sketch_type::get_k_from_epsilon(epsilon, pmf) == k);
      // a little smaller error needs a larger k, which must be a power of 2
      const uint32_t next_k = std::min<uint32_t>(k * 2, quantiles_constants::MAX_K);
      REQUIRE(sketch_type::get_k_from_epsilon(epsilon * 0.99999, pmf) == next_k);
      REQUIRE_NOTHROW(sketch_type(sketch_type::get_k_from_epsilon(epsilon * 0.9, pmf)));
    }
    // smaller than the error of the largest k
    REQUIRE(sketch_type::get_k_from_epsilon(1e-9, pmf) == quantiles_constants::MAX_K);
    REQUIRE(sketch_type::get_k_from_epsilon(std::numeric_limits<double>::denorm_min(), pmf) == quantiles_constants::MAX_K);
    REQUIRE(sketch_type::get_k_from_epsilon(1, pmf) == quantiles_constants::MIN_K);
    for (const double epsilon: {0.0, -0.01, 1.001, std::numeric_limits<double>::infinity(),
        std::numeric_limits<double>::quiet_NaN()}) {
      REQUIRE_THROWS_AS(sketch_type::get_k_from_epsilon(epsilon, pmf), std::invalid_argument);
    }
  }
}

TEST_CASE("quantiles sketch: n is capped at 2^63 - 1", "[quantiles_sketch]") {
  auto deserialize_both = [](const std::vector<uint8_t>& bytes) {
    auto from_bytes = quantiles_sketch<double>::deserialize(bytes.data(), bytes.size());
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    s.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    auto from_stream = quantiles_sketch<double>::deserialize(s);
    REQUIRE(from_stream.get_n() == from_bytes.get_n());
    return from_bytes;
  };
  auto check_rejected = [](const std::vector<uint8_t>& bytes) {
    REQUIRE_THROWS_AS(quantiles_sketch<double>::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    s.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    REQUIRE_THROWS_AS(quantiles_sketch<double>::deserialize(s), std::invalid_argument);
  };

  SECTION("deserialize accepts n up to 2^63 - 1") {
    for (uint16_t k: {2, 128}) {
      CAPTURE(k);
      const auto sketch = deserialize_both(quantiles_image_with_n(k, quantiles_constants::MAX_N));
      REQUIRE(sketch.get_n() == quantiles_constants::MAX_N);
      REQUIRE(deserialize_both(quantiles_image_with_n(k, 1)).get_n() == 1);
    }
  }

  SECTION("deserialize rejects n of 0, and above 2^63 - 1") {
    for (uint16_t k: {2, 128}) {
      CAPTURE(k);
      check_rejected(quantiles_image_with_n(k, 0));
      check_rejected(quantiles_image_with_n(k, quantiles_constants::MAX_N + 1));
      check_rejected(quantiles_image_with_n(k, std::numeric_limits<uint64_t>::max()));
    }
    // n wraps to 0 in a merge with a sketch of 256 items
    check_rejected(quantiles_image_with_n(128, std::numeric_limits<uint64_t>::max() - 255));
  }

  SECTION("update and merge throw before n passes 2^63 - 1, and leave the sketch unchanged") {
    const auto image = quantiles_image_with_n(2, quantiles_constants::MAX_N);
    auto full = quantiles_sketch<double>::deserialize(image.data(), image.size());
    const auto full_bytes = full.serialize();
    REQUIRE_THROWS_AS(full.update(1.0), std::overflow_error);
    REQUIRE(full.serialize() == full_bytes);
    REQUIRE_THROWS_AS(full.merge(full), std::overflow_error);
    REQUIRE(full.serialize() == full_bytes);

    for (uint16_t k: {2, 4, 128}) { // standard merge, downsampling merge, and a target with a larger k
      CAPTURE(k);
      for (int target_n: {1, 5, 1000}) { // exact and estimation mode
        CAPTURE(target_n);
        quantiles_sketch<double> target(k);
        for (int i = 0; i < target_n; ++i) target.update(i);
        const auto target_bytes = target.serialize();
        REQUIRE_THROWS_AS(target.merge(full), std::overflow_error);
        REQUIRE(target.serialize() == target_bytes);
        REQUIRE_THROWS_AS(full.merge(target), std::overflow_error);
        REQUIRE(full.serialize() == full_bytes);
      }
    }

    // merging into an empty sketch reaches 2^63 - 1 exactly
    quantiles_sketch<double> empty(2);
    empty.merge(full);
    REQUIRE(empty.get_n() == quantiles_constants::MAX_N);
  }
}

// Ascending streams make compaction drop the min, descending ones the max.
template<typename Sketch>
static void check_exact_min_max(const Sketch& sketch, int n, int& num_min_dropped, int& num_max_dropped) {
  bool min_retained = false;
  bool max_retained = false;
  for (auto pair: sketch) {
    if (pair.first == 0) min_retained = true;
    if (pair.first == n - 1) max_retained = true;
  }
  if (!min_retained) ++num_min_dropped;
  if (!max_retained) ++num_max_dropped;
  const float max = static_cast<float>(n - 1);
  for (const bool inclusive: {false, true}) {
    REQUIRE(sketch.get_quantile(0, inclusive) == 0);
    REQUIRE(sketch.get_quantile(1, inclusive) == max);
  }
  REQUIRE(sketch.get_rank(0, false) == 0);
  REQUIRE(sketch.get_rank(max, true) == 1);
  // the min and max get a weight of 1 each if they are not retained
  if (!min_retained) REQUIRE(sketch.get_rank(0, true) == 1.0 / n);
  if (!max_retained) REQUIRE(sketch.get_rank(max, false) == (n - 1.0) / n);
  // the total weight does not change, and get_rank() agrees with the sorted view and get_CDF()
  const auto view = sketch.get_sorted_view();
  // the view adds the min and max only if they are not retained
  REQUIRE(view.size() == sketch.get_num_retained() + (min_retained ? 0 : 1) + (max_retained ? 0 : 1));
  uint64_t weight = 0;
  for (auto it = view.begin(); it != view.end(); ++it) weight += it.get_weight();
  REQUIRE(weight == static_cast<uint64_t>(n));
  for (int i = 0; i < n; i += n / 10) {
    const float value = static_cast<float>(i);
    REQUIRE(sketch.get_rank(value) == view.get_rank(value));
    REQUIRE(sketch.get_rank(value) == sketch.get_CDF(&value, 1)[0]);
  }
}

TEST_CASE("quantiles sketch: exact min and max at ranks 0 and 1", "[quantiles_sketch]") {
  const int n = 5000;
  int num_min_dropped = 0;
  int num_max_dropped = 0;
  for (const bool ascending: {false, true}) {
    CAPTURE(ascending);
    quantiles_float_sketch sketch(32, std::less<float>(), 0);
    for (int i = 0; i < n; ++i) sketch.update(static_cast<float>(ascending ? i : n - 1 - i));
    check_exact_min_max(sketch, n, num_min_dropped, num_max_dropped);

    const auto bytes = sketch.serialize();
    auto image = quantiles_float_sketch::deserialize(bytes.data(), bytes.size(), serde<float>(), std::less<float>(), 0);
    check_exact_min_max(image, n, num_min_dropped, num_max_dropped);

    // merge the other half of a stream of 2n values
    quantiles_float_sketch other(32, std::less<float>(), 0);
    for (int i = 0; i < n; ++i) other.update(static_cast<float>(ascending ? n + i : 2 * n - 1 - i));
    image.merge(other);
    check_exact_min_max(image, 2 * n, num_min_dropped, num_max_dropped);
  }
  REQUIRE(num_min_dropped > 0);
  REQUIRE(num_max_dropped > 0);
}

TEST_CASE("quantiles sketch: exact min and max at ranks 0 and 1, strings", "[quantiles_sketch]") {
  int num_dropped = 0;
  for (int t = 0; t < 100; ++t) {
    quantiles_string_sketch sketch(16, std::less<std::string>(), 0);
    // the min and max go in first, so compaction often drops them
    sketch.update("a");
    sketch.update("z");
    for (int i = 0; i < 1000; ++i) sketch.update("m" + std::to_string(i));
    int num_found = 0;
    for (auto pair: sketch) if (pair.first == "a" || pair.first == "z") ++num_found;
    if (num_found < 2) ++num_dropped;
    for (const bool inclusive: {false, true}) {
      REQUIRE(sketch.get_quantile(0, inclusive) == "a");
      REQUIRE(sketch.get_quantile(1, inclusive) == "z");
    }
  }
  REQUIRE(num_dropped > 0);
}

TEST_CASE("quantiles sketch: sorted view of an empty sketch is empty", "[quantiles_sketch]") {
  const quantiles_float_sketch sketch(32, std::less<float>(), 0);
  REQUIRE(sketch.get_sorted_view().size() == 0);
}

TEST_CASE("quantiles sketch: an iterator is not affected by queries or changes of the sketch", "[quantiles_sketch]") {
  const int n = GENERATE(10, 32, 1000); // exact mode, an empty base buffer, estimation mode
  const int action = GENERATE(0, 1, 2, 3, 4);
  CAPTURE(n, action);
  std::unique_ptr<quantiles_sketch<std::string>> sketch(new quantiles_sketch<std::string>(16));
  // in descending order, so that sorting the base buffer moves its items
  for (int i = n; i > 0; --i) sketch->update("a string that is too long to be stored inline " + std::to_string(i));
  std::vector<std::pair<std::string, uint64_t>> expected;
  for (const auto pair: *sketch) expected.emplace_back(pair.first, pair.second);
  REQUIRE(expected.size() == sketch->get_num_retained());

  std::vector<std::pair<std::string, uint64_t>> actual;
  const auto end = sketch->end();
  for (auto it = sketch->begin(); it != end; ++it) {
    if (actual.size() == 2) {
      if (action == 0) sketch->get_rank("b");
      if (action == 1) sketch->get_sorted_view();
      if (action == 2) sketch->serialize();
      if (action == 3) for (int i = 0; i < 100; ++i) sketch->update("b");
      if (action == 4) sketch.reset();
    }
    actual.emplace_back((*it).first, it->second);
  }
  REQUIRE(actual == expected);
}

TEST_CASE("quantiles sketch: postfix increment of an iterator", "[quantiles_sketch]") {
  const int n = GENERATE(1, 10, 1000); // exact and estimation mode
  quantiles_sketch<float> sketch(16);
  quantiles_sketch<std::string> string_sketch(16);
  for (int i = 0; i < n; ++i) {
    sketch.update(static_cast<float>(i));
    string_sketch.update("a string that is too long to be stored inline " + std::to_string(i));
  }
  check_postfix_increment(sketch.begin(), sketch.end(), sketch.get_num_retained());
  check_postfix_increment(string_sketch.begin(), string_sketch.end(), string_sketch.get_num_retained());
}

} /* namespace datasketches */
