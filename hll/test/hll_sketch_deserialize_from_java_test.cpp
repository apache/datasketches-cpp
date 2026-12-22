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
#include <hll.hpp>
#include "test_data_io.hpp"

namespace datasketches {

TEST_CASE("hll4 sketch", "[serde_compat]") {
  const unsigned n_arr[] = {0, 10, 100, 1000, 10000, 100000, 1000000};
  for (const unsigned n: n_arr) {
    auto is = open_snapshot(snapshot_lang::java, "hll4_n" + std::to_string(n));
    const auto sketch = hll_sketch::deserialize(is);
    REQUIRE(sketch.get_lg_config_k() == 12);
    REQUIRE(sketch.is_empty() == (n == 0));
    REQUIRE(sketch.get_estimate() == Approx(n).margin(n * 0.02));
  }
}

TEST_CASE("hll6 sketch", "[serde_compat]") {
  const unsigned n_arr[] = {0, 10, 100, 1000, 10000, 100000, 1000000};
  for (const unsigned n: n_arr) {
    auto is = open_snapshot(snapshot_lang::java, "hll6_n" + std::to_string(n));
    const auto sketch = hll_sketch::deserialize(is);
    REQUIRE(sketch.get_lg_config_k() == 12);
    REQUIRE(sketch.is_empty() == (n == 0));
    REQUIRE(sketch.get_estimate() == Approx(n).margin(n * 0.02));
  }
}

TEST_CASE("hll8 sketch", "[serde_compat]") {
  const unsigned n_arr[] = {0, 10, 100, 1000, 10000, 100000, 1000000};
  for (const unsigned n: n_arr) {
    auto is = open_snapshot(snapshot_lang::java, "hll8_n" + std::to_string(n));
    const auto sketch = hll_sketch::deserialize(is);
    REQUIRE(sketch.get_lg_config_k() == 12);
    REQUIRE(sketch.is_empty() == (n == 0));
    REQUIRE(sketch.get_estimate() == Approx(n).margin(n * 0.02));
  }
}

} /* namespace datasketches */
