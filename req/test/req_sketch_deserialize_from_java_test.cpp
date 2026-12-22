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
#include <req_sketch.hpp>
#include "test_data_io.hpp"

namespace datasketches {

TEST_CASE("req float", "[serde_compat]") {
  const unsigned n_arr[] = {0, 1, 10, 100, 1000, 10000, 100000, 1000000};
  for (const unsigned n: n_arr) {
    auto is = open_snapshot(snapshot_lang::java, "req_float_n" + std::to_string(n));
    const auto sketch = req_sketch<float>::deserialize(is);
    REQUIRE(sketch.is_HRA());
    REQUIRE(sketch.is_empty() == (n == 0));
    REQUIRE(sketch.is_estimation_mode() == (n > 10));
    REQUIRE(sketch.get_n() == n);
    if (n > 0) {
      REQUIRE(sketch.get_min_item() == 1.0f);
      REQUIRE(sketch.get_max_item() == static_cast<float>(n));
      uint64_t weight = 0;
      for (const auto pair: sketch) {
        REQUIRE(pair.first >= sketch.get_min_item());
        REQUIRE(pair.first <= sketch.get_max_item());
        weight += pair.second;
      }
      REQUIRE(weight == sketch.get_n());
    }
  }
}

TEST_CASE("req float negative", "[serde_compat]") {
  const unsigned n_arr[] = {1, 10};
  for (const unsigned n: n_arr) {
    auto is = open_snapshot(snapshot_lang::java, "req_float_negative_n" + std::to_string(n));
    const auto sketch = req_sketch<float>::deserialize(is);
    REQUIRE(sketch.is_HRA());
    REQUIRE_FALSE(sketch.is_empty());
    REQUIRE_FALSE(sketch.is_estimation_mode());
    REQUIRE(sketch.get_n() == n);
    REQUIRE(sketch.get_min_item() == -static_cast<float>(n));
    REQUIRE(sketch.get_max_item() == -1.0f);
    uint64_t weight = 0;
    for (const auto pair: sketch) {
      REQUIRE(pair.first >= sketch.get_min_item());
      REQUIRE(pair.first <= sketch.get_max_item());
      weight += pair.second;
    }
    REQUIRE(weight == sketch.get_n());
  }
}

TEST_CASE("req float mixed", "[serde_compat]") {
  const unsigned n_arr[] = {1, 10};
  for (const unsigned n: n_arr) {
    auto is = open_snapshot(snapshot_lang::java, "req_float_mixed_n" + std::to_string(n));
    const auto sketch = req_sketch<float>::deserialize(is);
    REQUIRE(sketch.is_HRA());
    REQUIRE_FALSE(sketch.is_empty());
    REQUIRE_FALSE(sketch.is_estimation_mode());
    REQUIRE(sketch.get_n() == 2 * n + 1);
    REQUIRE(sketch.get_min_item() == -static_cast<float>(n));
    REQUIRE(sketch.get_max_item() == static_cast<float>(n));
    uint64_t weight = 0;
    for (const auto pair: sketch) {
      REQUIRE(pair.first >= sketch.get_min_item());
      REQUIRE(pair.first <= sketch.get_max_item());
      weight += pair.second;
    }
    REQUIRE(weight == sketch.get_n());
  }
}

} /* namespace datasketches */
