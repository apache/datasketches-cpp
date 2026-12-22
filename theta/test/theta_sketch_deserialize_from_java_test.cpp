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
#include <theta_sketch.hpp>
#include <vector>
#include "test_data_io.hpp"

namespace datasketches {

static std::vector<uint8_t> read_java_bytes(const std::string& name) {
  return read_snapshot_bytes(snapshot_lang::java, name);
}

static compact_theta_sketch deserialize_java_stream(const std::string& name) {
  auto is = open_snapshot(snapshot_lang::java, name);
  return compact_theta_sketch::deserialize(is);
}

template<typename Vector>
static std::vector<uint8_t> to_std_vector(const Vector& bytes) {
  return std::vector<uint8_t>(bytes.begin(), bytes.end());
}

TEST_CASE("theta sketch", "[serde_compat]") {
  const unsigned n_arr[] = {0, 1, 10, 100, 1000, 10000, 100000, 1000000};
  for (const unsigned n: n_arr) {
    const auto file_name = "theta_n" + std::to_string(n);
    const auto bytes = read_java_bytes(file_name);
    const auto sketch = compact_theta_sketch::deserialize(bytes.data(), bytes.size());
    const auto stream_sketch = deserialize_java_stream(file_name);
    REQUIRE(sketch.is_empty() == (n == 0));
    REQUIRE(sketch.is_estimation_mode() == (n > 1000));
    REQUIRE(sketch.get_estimate() == Approx(n).margin(n * 0.03));
    for (const auto hash: sketch) {
      REQUIRE(hash < sketch.get_theta64());
    }
    REQUIRE(sketch.is_ordered());
    REQUIRE(std::is_sorted(sketch.begin(), sketch.end()));
    REQUIRE(to_std_vector(sketch.serialize()) == bytes);
    REQUIRE(to_std_vector(stream_sketch.serialize()) == bytes);
  }
}

TEST_CASE("theta sketch compressed", "[serde_compat]") {
  const unsigned n_arr[] = {10, 100, 1000, 10000, 100000, 1000000};
  for (const unsigned n: n_arr) {
    const auto file_name = "theta_compressed_n" + std::to_string(n);
    const auto bytes = read_java_bytes(file_name);
    const auto sketch = compact_theta_sketch::deserialize(bytes.data(), bytes.size());
    const auto stream_sketch = deserialize_java_stream(file_name);
    REQUIRE(sketch.is_estimation_mode() == (n > 1000));
    REQUIRE(sketch.get_estimate() == Approx(n).margin(n * 0.03));
    for (const auto hash: sketch) {
      REQUIRE(hash < sketch.get_theta64());
    }
    REQUIRE(sketch.is_ordered());
    REQUIRE(std::is_sorted(sketch.begin(), sketch.end()));
    REQUIRE(to_std_vector(sketch.serialize_compressed()) == bytes);
    REQUIRE(to_std_vector(stream_sketch.serialize_compressed()) == bytes);
  }
}

TEST_CASE("theta sketch non-empty no entries", "[serde_compat]") {
  const std::string file_name = "theta_non_empty_no_entries";
  const auto bytes = read_java_bytes(file_name);
  const auto sketch = compact_theta_sketch::deserialize(bytes.data(), bytes.size());
  const auto stream_sketch = deserialize_java_stream(file_name);
  REQUIRE_FALSE(sketch.is_empty());
  REQUIRE(sketch.get_num_retained() == 0);
  REQUIRE(to_std_vector(sketch.serialize()) == bytes);
  REQUIRE(to_std_vector(stream_sketch.serialize()) == bytes);
}

} /* namespace datasketches */
