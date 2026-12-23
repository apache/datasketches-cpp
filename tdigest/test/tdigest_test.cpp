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
#include <algorithm>
#include <cmath>
#include <limits>
#include <cstdint>
#include <cstring>
#include <initializer_list>
#include <iostream>
#include <fstream>
#include <sstream>
#include <utility>

#include "tdigest.hpp"

namespace datasketches {

namespace {
constexpr size_t header_size = 8;
constexpr size_t counts_size = 8;
constexpr size_t min_offset = header_size + counts_size;
constexpr size_t max_offset = min_offset + sizeof(double);
constexpr size_t first_centroid_mean_offset = min_offset + sizeof(double) * 2;
constexpr size_t first_centroid_weight_offset = first_centroid_mean_offset + sizeof(double);
constexpr size_t first_buffered_value_offset = first_centroid_mean_offset;
constexpr size_t single_value_offset = header_size;

template <typename T>
void write_bytes(std::vector<uint8_t>& bytes, size_t offset, T value) {
  std::memcpy(bytes.data() + offset, &value, sizeof(T));
}

template <typename T>
void write_bytes(std::string& data, size_t offset, T value) {
  std::memcpy(&data[offset], &value, sizeof(T));
}
} // namespace

TEST_CASE("empty", "[tdigest]") {
  tdigest_double td(10);
//  std::cout << td.to_string();
  REQUIRE(td.is_empty());
  REQUIRE(td.get_k() == 10);
  REQUIRE(td.get_total_weight() == 0);
  REQUIRE_THROWS_AS(td.get_min_value(), std::runtime_error);
  REQUIRE_THROWS_AS(td.get_max_value(), std::runtime_error);
  REQUIRE_THROWS_AS(td.get_rank(0), std::runtime_error);
  REQUIRE_THROWS_AS(td.get_quantile(0.5), std::runtime_error);
  const double split_points[1] {0};
  REQUIRE_THROWS_AS(td.get_PMF(split_points, 1), std::runtime_error);
  REQUIRE_THROWS_AS(td.get_CDF(split_points, 1), std::runtime_error);
}

TEST_CASE("one value", "[tdigest]") {
  tdigest_double td(100);
  td.update(1);
  REQUIRE(td.get_k() == 100);
  REQUIRE(td.get_total_weight() == 1);
  REQUIRE(td.get_min_value() == 1);
  REQUIRE(td.get_max_value() == 1);
  REQUIRE(td.get_rank(0.99) == 0);
  REQUIRE(td.get_rank(1) == 0.5);
  REQUIRE(td.get_rank(1.01) == 1);
  REQUIRE(td.get_quantile(0) == 1);
  REQUIRE(td.get_quantile(0.5) == 1);
  REQUIRE(td.get_quantile(1) == 1);
}

TEST_CASE("many values", "[tdigest]") {
  const size_t n = 10000;
  tdigest_double td;
  for (size_t i = 0; i < n; ++i) td.update(i);
  REQUIRE_FALSE(td.is_empty());
  REQUIRE(td.get_total_weight() == n);
  REQUIRE(td.get_min_value() == 0);
  REQUIRE(td.get_max_value() == n - 1);
  REQUIRE(td.get_rank(0) == Approx(0).margin(0.0001));
  REQUIRE(td.get_rank(n / 4) == Approx(0.25).margin(0.0001));
  REQUIRE(td.get_rank(n / 2) == Approx(0.5).margin(0.0001));
  REQUIRE(td.get_rank(n * 3 / 4) == Approx(0.75).margin(0.0001));
  REQUIRE(td.get_rank(n) == 1);
  REQUIRE(td.get_quantile(0) == 0);
  REQUIRE(td.get_quantile(0.5) == Approx(n / 2).epsilon(0.03));
  REQUIRE(td.get_quantile(0.9) == Approx(n * 0.9).epsilon(0.01));
  REQUIRE(td.get_quantile(0.95) == Approx(n * 0.95).epsilon(0.01));
  REQUIRE(td.get_quantile(1) == n - 1);
  const double split_points[1] {n / 2};
  const auto pmf = td.get_PMF(split_points, 1);
  REQUIRE(pmf.size() == 2);
  REQUIRE(pmf[0] == Approx(0.5).margin(0.0001));
  REQUIRE(pmf[1] == Approx(0.5).margin(0.0001));
  const auto cdf = td.get_CDF(split_points, 1);
  REQUIRE(cdf.size() == 2);
  REQUIRE(cdf[0] == Approx(0.5).margin(0.0001));
  REQUIRE(cdf[1] == 1);
}

TEST_CASE("rank - two values", "[tdigest]") {
  tdigest_double td(100);
  td.update(1);
  td.update(2);
//  td.compress();
//  std::cout << td.to_string(true);
  REQUIRE(td.get_rank(0.99) == 0);
  REQUIRE(td.get_rank(1) == 0.25);
  REQUIRE(td.get_rank(1.25) == 0.375);
  REQUIRE(td.get_rank(1.5) == 0.5);
  REQUIRE(td.get_rank(1.75) == 0.625);
  REQUIRE(td.get_rank(2) == 0.75);
  REQUIRE(td.get_rank(2.01) == 1);
}

TEST_CASE("rank - repeated value", "[tdigest]") {
  tdigest_double td(100);
  td.update(1);
  td.update(1);
  td.update(1);
  td.update(1);
//  td.compress();
//  std::cout << td.to_string(true);
  REQUIRE(td.get_rank(0.99) == 0);
  REQUIRE(td.get_rank(1) == 0.5);
  REQUIRE(td.get_rank(1.01) == 1);
}

TEST_CASE("rank - repeated block", "[tdigest]") {
  tdigest_double td(100);
  td.update(1);
  td.update(2);
  td.update(2);
  td.update(3);
//  td.compress();
//  std::cout << td.to_string(true);
  REQUIRE(td.get_rank(0.99) == 0);
  REQUIRE(td.get_rank(1) == 0.125);
  REQUIRE(td.get_rank(2) == 0.5);
  REQUIRE(td.get_rank(3) == 0.875);
  REQUIRE(td.get_rank(3.01) == 1);
}

TEST_CASE("merge small", "[tdigest]") {
  tdigest_double td1(10);
  td1.update(1);
  td1.update(2);
  tdigest_double td2(10);
  td2.update(2);
  td2.update(3);
  td1.merge(td2);
  REQUIRE(td1.get_min_value() == 1);
  REQUIRE(td1.get_max_value() == 3);
  REQUIRE(td1.get_total_weight() == 4);
  REQUIRE(td1.get_rank(0.99) == 0);
  REQUIRE(td1.get_rank(1) == 0.125);
  REQUIRE(td1.get_rank(2) == 0.5);
  REQUIRE(td1.get_rank(3) == 0.875);
  REQUIRE(td1.get_rank(3.01) == 1);
}

TEST_CASE("merge preserves deserialized min max with weighted tails", "[tdigest]") {
  tdigest_double source(100);
  source.update(0);
  source.update(50);
  source.update(90);
  auto bytes = source.serialize();
  write_bytes(bytes, min_offset, -1.0);
  write_bytes(bytes, max_offset, 100.0);
  auto other = tdigest_double::deserialize(bytes.data(), bytes.size());
  REQUIRE(other.get_min_value() == -1.0);
  REQUIRE(other.get_max_value() == 100.0);

  tdigest_double empty(100);
  empty.merge(other);
  REQUIRE(empty.get_min_value() == -1.0);
  REQUIRE(empty.get_max_value() == 100.0);

  tdigest_double left(100);
  left.update(10);
  left.update(20);
  left.merge(other);
  REQUIRE(left.get_min_value() == -1.0);
  REQUIRE(left.get_max_value() == 100.0);
}

TEST_CASE("merge large", "[tdigest]") {
  const size_t n = 10000;
  tdigest_double td1;
  tdigest_double td2;
  for (size_t i = 0; i < n / 2; ++i) {
    td1.update(i);
    td2.update(n / 2 + i);
  }
//  std::cout << td1.to_string();
//  std::cout << td2.to_string();
  td1.merge(td2);
//  td1.compress();
//  std::cout << td1.to_string(true);
  REQUIRE(td1.get_total_weight() == n);
  REQUIRE(td1.get_min_value() == 0);
  REQUIRE(td1.get_max_value() == n - 1);
  REQUIRE(td1.get_rank(0) == Approx(0).margin(0.0001));
  REQUIRE(td1.get_rank(n / 4) == Approx(0.25).margin(0.0001));
  REQUIRE(td1.get_rank(n / 2) == Approx(0.5).margin(0.0001));
  REQUIRE(td1.get_rank(n * 3 / 4) == Approx(0.75).margin(0.0001));
  REQUIRE(td1.get_rank(n) == 1);
}

TEST_CASE("serialize deserialize stream empty", "[tdigest]") {
  tdigest<double> td(100);
  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  td.serialize(s);
  auto deserialized_td = tdigest<double>::deserialize(s);
  REQUIRE(td.get_k() == deserialized_td.get_k());
  REQUIRE(td.get_total_weight() == deserialized_td.get_total_weight());
  REQUIRE(td.is_empty() == deserialized_td.is_empty());
}

TEST_CASE("serialize deserialize stream single value", "[tdigest]") {
  tdigest<double> td;
  td.update(123);
  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  td.serialize(s);
  auto deserialized_td = tdigest<double>::deserialize(s);
  REQUIRE(deserialized_td.get_k() == 200);
  REQUIRE(deserialized_td.get_total_weight() == 1);
  REQUIRE_FALSE(deserialized_td.is_empty());
  REQUIRE(deserialized_td.get_min_value() == 123);
  REQUIRE(deserialized_td.get_max_value() == 123);
}

TEST_CASE("serialize deserialize stream single value buffered", "[tdigest]") {
  tdigest<double> td;
  td.update(123);
  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  td.serialize(s, true);
  auto deserialized_td = tdigest<double>::deserialize(s);
  REQUIRE(deserialized_td.get_k() == 200);
  REQUIRE(deserialized_td.get_total_weight() == 1);
  REQUIRE_FALSE(deserialized_td.is_empty());
  REQUIRE(deserialized_td.get_min_value() == 123);
  REQUIRE(deserialized_td.get_max_value() == 123);
}

TEST_CASE("serialize deserialize stream many values", "[tdigest]") {
  tdigest<double> td(100);
  for (int i = 0; i < 1000; ++i) td.update(i);
  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  td.serialize(s);
  auto deserialized_td = tdigest<double>::deserialize(s);
  REQUIRE(td.get_k() == deserialized_td.get_k());
  REQUIRE(td.get_total_weight() == deserialized_td.get_total_weight());
  REQUIRE(td.is_empty() == deserialized_td.is_empty());
  REQUIRE(td.get_min_value() == deserialized_td.get_min_value());
  REQUIRE(td.get_max_value() == deserialized_td.get_max_value());
  REQUIRE(td.get_rank(500) == deserialized_td.get_rank(500));
  REQUIRE(td.get_quantile(0.5) == deserialized_td.get_quantile(0.5));
}

TEST_CASE("serialize deserialize stream many values with buffer", "[tdigest]") {
  tdigest<double> td(100);
  for (int i = 0; i < 10000; ++i) td.update(i);
  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  td.serialize(s, true);
  auto deserialized_td = tdigest<double>::deserialize(s);
  REQUIRE(td.get_k() == deserialized_td.get_k());
  REQUIRE(td.get_total_weight() == deserialized_td.get_total_weight());
  REQUIRE(td.is_empty() == deserialized_td.is_empty());
  REQUIRE(td.get_min_value() == deserialized_td.get_min_value());
  REQUIRE(td.get_max_value() == deserialized_td.get_max_value());
  REQUIRE(td.get_rank(500) == deserialized_td.get_rank(500));
  REQUIRE(td.get_quantile(0.5) == deserialized_td.get_quantile(0.5));
}

TEST_CASE("serialize deserialize bytes empty", "[tdigest]") {
  tdigest<double> td(100);
  auto bytes = td.serialize();
  auto deserialized_td = tdigest<double>::deserialize(bytes.data(), bytes.size());
  REQUIRE(td.get_k() == deserialized_td.get_k());
  REQUIRE(td.get_total_weight() == deserialized_td.get_total_weight());
  REQUIRE(td.is_empty() == deserialized_td.is_empty());
}

TEST_CASE("serialize deserialize bytes single value", "[tdigest]") {
  tdigest<double> td(200);
  td.update(123);
  auto bytes = td.serialize();
  auto deserialized_td = tdigest<double>::deserialize(bytes.data(), bytes.size());
  REQUIRE(deserialized_td.get_k() == 200);
  REQUIRE(deserialized_td.get_total_weight() == 1);
  REQUIRE_FALSE(deserialized_td.is_empty());
  REQUIRE(deserialized_td.get_min_value() == 123);
  REQUIRE(deserialized_td.get_max_value() == 123);
}

TEST_CASE("serialize deserialize bytes single value buffered", "[tdigest]") {
  tdigest<double> td(200);
  td.update(123);
  auto bytes = td.serialize(0, true);
  auto deserialized_td = tdigest<double>::deserialize(bytes.data(), bytes.size());
  REQUIRE(deserialized_td.get_k() == 200);
  REQUIRE(deserialized_td.get_total_weight() == 1);
  REQUIRE_FALSE(deserialized_td.is_empty());
  REQUIRE(deserialized_td.get_min_value() == 123);
  REQUIRE(deserialized_td.get_max_value() == 123);
}

TEST_CASE("serialize deserialize bytes many values", "[tdigest]") {
  tdigest<double> td(100);
  for (int i = 0; i < 1000; ++i) td.update(i);
  auto bytes = td.serialize();
  auto deserialized_td = tdigest<double>::deserialize(bytes.data(), bytes.size());
  REQUIRE(td.get_k() == deserialized_td.get_k());
  REQUIRE(td.get_total_weight() == deserialized_td.get_total_weight());
  REQUIRE(td.is_empty() == deserialized_td.is_empty());
  REQUIRE(td.get_min_value() == deserialized_td.get_min_value());
  REQUIRE(td.get_max_value() == deserialized_td.get_max_value());
  REQUIRE(td.get_rank(500) == deserialized_td.get_rank(500));
  REQUIRE(td.get_quantile(0.5) == deserialized_td.get_quantile(0.5));
}

TEST_CASE("serialize deserialize bytes many values with buffer", "[tdigest]") {
  tdigest<double> td(100);
  for (int i = 0; i < 10000; ++i) td.update(i);
  auto bytes = td.serialize();
  auto deserialized_td = tdigest<double>::deserialize(bytes.data(), bytes.size());
  REQUIRE(td.get_k() == deserialized_td.get_k());
  REQUIRE(td.get_total_weight() == deserialized_td.get_total_weight());
  REQUIRE(td.is_empty() == deserialized_td.is_empty());
  REQUIRE(td.get_min_value() == deserialized_td.get_min_value());
  REQUIRE(td.get_max_value() == deserialized_td.get_max_value());
  REQUIRE(td.get_rank(500) == deserialized_td.get_rank(500));
  REQUIRE(td.get_quantile(0.5) == deserialized_td.get_quantile(0.5));
}

TEST_CASE("serialize bytes with header", "[tdigest]") {
  static const unsigned header_size_bytes = 7; // static: the lambda uses it without a capture on every compiler
  auto check = [](const tdigest<double>& td, bool with_buffer) {
    auto bytes = td.serialize(header_size_bytes, with_buffer);
    auto bytes_no_header = td.serialize(0, with_buffer);
    REQUIRE(bytes.size() == header_size_bytes + bytes_no_header.size());
    REQUIRE(bytes.size() == header_size_bytes + td.get_serialized_size_bytes(with_buffer));
    REQUIRE(std::equal(bytes_no_header.begin(), bytes_no_header.end(), bytes.begin() + header_size_bytes));
    auto deserialized_td = tdigest<double>::deserialize(bytes.data() + header_size_bytes, bytes.size() - header_size_bytes);
    REQUIRE(td.get_total_weight() == deserialized_td.get_total_weight());
  };
  tdigest<double> td(100);
  check(td, false);
  td.update(123);
  check(td, false);
  check(td, true);
  for (int i = 0; i < 10000; ++i) td.update(i);
  check(td, true);
  check(td, false);
}

TEST_CASE("serialize deserialize steam and bytes equivalence empty", "[tdigest]") {
  tdigest<double> td(100);
  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  td.serialize(s);
  auto bytes = td.serialize();

  REQUIRE(bytes.size() == static_cast<size_t>(s.tellp()));
  for (size_t i = 0; i < bytes.size(); ++i) {
    REQUIRE(((char*)bytes.data())[i] == (char)s.get());
  }

  s.seekg(0); // rewind
  auto deserialized_td1 = tdigest<double>::deserialize(s);
  auto deserialized_td2 = tdigest<double>::deserialize(bytes.data(), bytes.size());
  REQUIRE(bytes.size() == static_cast<size_t>(s.tellg()));

  REQUIRE(deserialized_td1.is_empty());
  REQUIRE(deserialized_td2.is_empty());
  REQUIRE(deserialized_td1.get_k() == 100);
  REQUIRE(deserialized_td2.get_k() == 100);
  REQUIRE(deserialized_td1.get_total_weight() == 0);
  REQUIRE(deserialized_td2.get_total_weight() == 0);
}

TEST_CASE("serialize deserialize steam and bytes equivalence", "[tdigest]") {
  tdigest<double> td(100);
  const int n = 1000;
  for (int i = 0; i < n; ++i) td.update(i);
  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  td.serialize(s);
  auto bytes = td.serialize();

  REQUIRE(bytes.size() == static_cast<size_t>(s.tellp()));
  for (size_t i = 0; i < bytes.size(); ++i) {
    REQUIRE(((char*)bytes.data())[i] == (char)s.get());
  }

  s.seekg(0); // rewind
  auto deserialized_td1 = tdigest<double>::deserialize(s);
  auto deserialized_td2 = tdigest<double>::deserialize(bytes.data(), bytes.size());
  REQUIRE(bytes.size() == static_cast<size_t>(s.tellg()));

  REQUIRE_FALSE(deserialized_td1.is_empty());
  REQUIRE(deserialized_td1.get_k() == 100);
  REQUIRE(deserialized_td1.get_total_weight() == n);
  REQUIRE(deserialized_td1.get_min_value() == 0);
  REQUIRE(deserialized_td1.get_max_value() == n - 1);

  REQUIRE_FALSE(deserialized_td2.is_empty());
  REQUIRE(deserialized_td2.get_k() == 100);
  REQUIRE(deserialized_td2.get_total_weight() == n);
  REQUIRE(deserialized_td2.get_min_value() == 0);
  REQUIRE(deserialized_td2.get_max_value() == n - 1);

  REQUIRE(deserialized_td1.get_rank(n / 2) == deserialized_td2.get_rank(n / 2));
  REQUIRE(deserialized_td1.get_quantile(0.5) == deserialized_td2.get_quantile(0.5));
}

TEST_CASE("serialize deserialize steam and bytes equivalence with buffer", "[tdigest]") {
  tdigest<double> td(100);
  const int n = 10000;
  for (int i = 0; i < n; ++i) td.update(i);
  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  td.serialize(s, true);
  auto bytes = td.serialize(0, true);

  REQUIRE(bytes.size() == static_cast<size_t>(s.tellp()));
  for (size_t i = 0; i < bytes.size(); ++i) {
    REQUIRE(((char*)bytes.data())[i] == (char)s.get());
  }

  s.seekg(0); // rewind
  auto deserialized_td1 = tdigest<double>::deserialize(s);
  auto deserialized_td2 = tdigest<double>::deserialize(bytes.data(), bytes.size());
  REQUIRE(bytes.size() == static_cast<size_t>(s.tellg()));

  REQUIRE_FALSE(deserialized_td1.is_empty());
  REQUIRE(deserialized_td1.get_k() == 100);
  REQUIRE(deserialized_td1.get_total_weight() == n);
  REQUIRE(deserialized_td1.get_min_value() == 0);
  REQUIRE(deserialized_td1.get_max_value() == n - 1);

  REQUIRE_FALSE(deserialized_td2.is_empty());
  REQUIRE(deserialized_td2.get_k() == 100);
  REQUIRE(deserialized_td2.get_total_weight() == n);
  REQUIRE(deserialized_td2.get_min_value() == 0);
  REQUIRE(deserialized_td2.get_max_value() == n - 1);

  REQUIRE(deserialized_td1.get_rank(n / 2) == deserialized_td2.get_rank(n / 2));
  REQUIRE(deserialized_td1.get_quantile(0.5) == deserialized_td2.get_quantile(0.5));
}

TEST_CASE("deserialize from reference implementation stream double", "[tdigest]") {
  std::ifstream is;
  is.exceptions(std::ios::failbit | std::ios::badbit);
  is.open(std::string(TEST_BINARY_INPUT_PATH) + "tdigest_ref_k100_n10000_double.sk", std::ios::binary);
  const auto td = tdigest<double>::deserialize(is);
  const size_t n = 10000;
  REQUIRE(td.get_total_weight() == n);
  REQUIRE(td.get_min_value() == 0);
  REQUIRE(td.get_max_value() == n - 1);
  REQUIRE(td.get_rank(0) == Approx(0).margin(0.0001));
  REQUIRE(td.get_rank(n / 4) == Approx(0.25).margin(0.0001));
  REQUIRE(td.get_rank(n / 2) == Approx(0.5).margin(0.0001));
  REQUIRE(td.get_rank(n * 3 / 4) == Approx(0.75).margin(0.0001));
  REQUIRE(td.get_rank(n) == 1);
}

TEST_CASE("deserialize from reference implementation stream float", "[tdigest]") {
  std::ifstream is;
  is.exceptions(std::ios::failbit | std::ios::badbit);
  is.open(std::string(TEST_BINARY_INPUT_PATH) + "tdigest_ref_k100_n10000_float.sk", std::ios::binary);
  const auto td = tdigest<float>::deserialize(is);
  const size_t n = 10000;
  REQUIRE(td.get_total_weight() == n);
  REQUIRE(td.get_min_value() == 0);
  REQUIRE(td.get_max_value() == n - 1);
  REQUIRE(td.get_rank(0) == Approx(0).margin(0.0001));
  REQUIRE(td.get_rank(n / 4) == Approx(0.25).margin(0.0001));
  REQUIRE(td.get_rank(n / 2) == Approx(0.5).margin(0.0001));
  REQUIRE(td.get_rank(n * 3 / 4) == Approx(0.75).margin(0.0001));
  REQUIRE(td.get_rank(n) == 1);
}

TEST_CASE("deserialize from reference implementation bytes double", "[tdigest]") {
  std::ifstream is;
  is.exceptions(std::ios::failbit | std::ios::badbit);
  is.open(std::string(TEST_BINARY_INPUT_PATH) + "tdigest_ref_k100_n10000_double.sk", std::ios::binary);
  std::vector<char> bytes((std::istreambuf_iterator<char>(is)), (std::istreambuf_iterator<char>()));
  const auto td = tdigest<double>::deserialize(bytes.data(), bytes.size());
  const size_t n = 10000;
  REQUIRE(td.get_total_weight() == n);
  REQUIRE(td.get_min_value() == 0);
  REQUIRE(td.get_max_value() == n - 1);
  REQUIRE(td.get_rank(0) == Approx(0).margin(0.0001));
  REQUIRE(td.get_rank(n / 4) == Approx(0.25).margin(0.0001));
  REQUIRE(td.get_rank(n / 2) == Approx(0.5).margin(0.0001));
  REQUIRE(td.get_rank(n * 3 / 4) == Approx(0.75).margin(0.0001));
  REQUIRE(td.get_rank(n) == 1);
}

TEST_CASE("deserialize from reference implementation bytes float", "[tdigest]") {
  std::ifstream is;
  is.exceptions(std::ios::failbit | std::ios::badbit);
  is.open(std::string(TEST_BINARY_INPUT_PATH) + "tdigest_ref_k100_n10000_float.sk", std::ios::binary);
  std::vector<char> bytes((std::istreambuf_iterator<char>(is)), (std::istreambuf_iterator<char>()));
  const auto td = tdigest<double>::deserialize(bytes.data(), bytes.size());
  const size_t n = 10000;
  REQUIRE(td.get_total_weight() == n);
  REQUIRE(td.get_min_value() == 0);
  REQUIRE(td.get_max_value() == n - 1);
  REQUIRE(td.get_rank(0) == Approx(0).margin(0.0001));
  REQUIRE(td.get_rank(n / 4) == Approx(0.25).margin(0.0001));
  REQUIRE(td.get_rank(n / 2) == Approx(0.5).margin(0.0001));
  REQUIRE(td.get_rank(n * 3 / 4) == Approx(0.75).margin(0.0001));
  REQUIRE(td.get_rank(n) == 1);
}

TEST_CASE("iterate centroids", "[tdigest]") {
  tdigest_double td(100);
  for (int i = 0; i < 10; i++) {
    td.update(i);
  }

  auto centroid_count = 0;
  uint64_t total_weight = 0;
  for (const auto &centroid: td) {
    centroid_count++;
    total_weight += centroid.second;
  }
  // Ensure that centroids are retrieved for a case where there is buffered values
  REQUIRE(centroid_count == 10);
  REQUIRE(td.get_total_weight() == total_weight);
}

TEST_CASE("update rejects positive infinity", "[tdigest]") {
  tdigest_double td(100);
  td.update(1.0);
  td.update(2.0);
  td.update(std::numeric_limits<double>::infinity());
  REQUIRE(td.get_total_weight() == 2);
  REQUIRE(td.get_max_value() == 2.0);
}

TEST_CASE("update rejects negative infinity", "[tdigest]") {
  tdigest_double td(100);
  td.update(1.0);
  td.update(2.0);
  td.update(-std::numeric_limits<double>::infinity());
  REQUIRE(td.get_total_weight() == 2);
  REQUIRE(td.get_min_value() == 1.0);
}

TEST_CASE("deserialize bytes rejects NaN single value", "[tdigest]") {
  tdigest_double td(100);
  td.update(1.0);
  auto bytes = td.serialize();
  write_bytes(bytes, single_value_offset, std::numeric_limits<double>::quiet_NaN());
  REQUIRE_THROWS_AS(tdigest_double::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
}

TEST_CASE("deserialize stream rejects infinity min", "[tdigest]") {
  tdigest_double td(100);
  td.update(1.0);
  td.update(2.0);
  td.update(3.0);
  auto bytes = td.serialize();
  std::string data(reinterpret_cast<const char*>(bytes.data()), bytes.size());
  write_bytes(data, min_offset, std::numeric_limits<double>::infinity());
  std::istringstream is(data, std::ios::binary);
  REQUIRE_THROWS_AS(tdigest_double::deserialize(is), std::invalid_argument);
}

TEST_CASE("deserialize bytes rejects NaN centroid mean", "[tdigest]") {
  tdigest_double td(100);
  for (int i = 0; i < 10; ++i) td.update(i);
  auto bytes = td.serialize();
  write_bytes(bytes, first_centroid_mean_offset, std::numeric_limits<double>::quiet_NaN());
  REQUIRE_THROWS_AS(tdigest_double::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
}

TEST_CASE("deserialize bytes rejects NaN buffered value", "[tdigest]") {
  tdigest_double td(100);
  td.update(1.0);
  td.update(2.0);
  auto bytes = td.serialize(0, true);
  write_bytes(bytes, first_buffered_value_offset, std::numeric_limits<double>::quiet_NaN());
  REQUIRE_THROWS_AS(tdigest_double::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
}

TEST_CASE("deserialize bytes rejects infinity single value", "[tdigest]") {
  tdigest_double td(100);
  td.update(1.0);
  auto bytes = td.serialize();
  write_bytes(bytes, single_value_offset, std::numeric_limits<double>::infinity());
  REQUIRE_THROWS_AS(tdigest_double::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
}

TEST_CASE("deserialize bytes rejects NaN max", "[tdigest]") {
  tdigest_double td(100);
  td.update(1.0);
  td.update(2.0);
  auto bytes = td.serialize();
  write_bytes(bytes, max_offset, std::numeric_limits<double>::quiet_NaN());
  REQUIRE_THROWS_AS(tdigest_double::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
}

TEST_CASE("deserialize bytes rejects infinity max", "[tdigest]") {
  tdigest_double td(100);
  td.update(1.0);
  td.update(2.0);
  auto bytes = td.serialize();
  write_bytes(bytes, max_offset, std::numeric_limits<double>::infinity());
  REQUIRE_THROWS_AS(tdigest_double::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
}

TEST_CASE("deserialize bytes rejects infinity buffered value", "[tdigest]") {
  tdigest_double td(100);
  td.update(1.0);
  td.update(2.0);
  auto bytes = td.serialize(0, true);
  write_bytes(bytes, first_buffered_value_offset, std::numeric_limits<double>::infinity());
  REQUIRE_THROWS_AS(tdigest_double::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
}

TEST_CASE("deserialize bytes rejects zero centroid weight", "[tdigest]") {
  tdigest_double td(100);
  for (int i = 0; i < 10; ++i) td.update(i);
  auto bytes = td.serialize();
  write_bytes(bytes, first_centroid_weight_offset, static_cast<uint64_t>(0));
  REQUIRE_THROWS_AS(tdigest_double::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
}

TEST_CASE("deserialize stream rejects zero centroid weight", "[tdigest]") {
  tdigest_double td(100);
  for (int i = 0; i < 10; ++i) td.update(i);
  auto bytes = td.serialize();
  std::string data(reinterpret_cast<const char*>(bytes.data()), bytes.size());
  write_bytes(data, first_centroid_weight_offset, static_cast<uint64_t>(0));
  std::istringstream is(data, std::ios::binary);
  REQUIRE_THROWS_AS(tdigest_double::deserialize(is), std::invalid_argument);
}

TEST_CASE("quantiles are monotonic and stay within min and max", "[tdigest]") {
  tdigest_double td(100);
  for (int i = 0; i < 10000; ++i) td.update(i);
  double previous = td.get_min_value();
  for (int i = 0; i <= 1000; ++i) {
    const double quantile = td.get_quantile(i / 1000.0);
    REQUIRE(quantile >= previous);
    REQUIRE(quantile >= td.get_min_value());
    REQUIRE(quantile <= td.get_max_value());
    previous = quantile;
  }
}

TEST_CASE("rank below the first centroid stays normalized", "[tdigest]") {
  // The format allows a first centroid heavier than 1. The left tail of get_rank()
  // must be divided by the total weight, the same way the right tail is.
  tdigest_double source(200);
  for (int i = 0; i < 1000; ++i) source.update(i);
  auto bytes = source.serialize();
  double first_mean = 0;
  std::memcpy(&first_mean, bytes.data() + first_centroid_mean_offset, sizeof(double));
  REQUIRE(first_mean == 0);
  write_bytes(bytes, min_offset, -1.0);
  write_bytes(bytes, first_centroid_weight_offset, static_cast<uint64_t>(100));
  const auto td = tdigest_double::deserialize(bytes.data(), bytes.size());
  const double total_weight = static_cast<double>(td.get_total_weight());
  REQUIRE(td.get_rank(-1) == 0.5 / total_weight);
  REQUIRE(td.get_rank(-0.5) == (1.0 + ((100.0 / 2.0 - 1.0) * 0.5)) / total_weight);
  double previous = 0;
  for (int i = 0; i <= 100; ++i) {
    const double rank = td.get_rank(-1.0 + (i / 100.0));
    REQUIRE(rank >= 0);
    REQUIRE(rank <= 1);
    REQUIRE(rank >= previous);
    previous = rank;
  }
}

TEST_CASE("quantile above the last centroid does not exceed max", "[tdigest]") {
  tdigest_double source(200);
  for (int i = 0; i < 1000; ++i) source.update(i);
  auto bytes = source.serialize();
  uint32_t num_centroids = 0;
  std::memcpy(&num_centroids, bytes.data() + header_size, sizeof(uint32_t));
  REQUIRE(num_centroids > 1);
  const size_t last_weight_offset = first_centroid_weight_offset + (num_centroids - 1) * 16;
  write_bytes(bytes, last_weight_offset, static_cast<uint64_t>(100));
  const auto td = tdigest_double::deserialize(bytes.data(), bytes.size());
  double previous = td.get_min_value();
  for (int i = 0; i <= 1000; ++i) {
    const double quantile = td.get_quantile(i / 1000.0);
    REQUIRE(quantile >= previous);
    REQUIRE(quantile <= td.get_max_value());
    previous = quantile;
  }
}

namespace {

tdigest_double sketch_from_centroids(double min, double max,
    std::initializer_list<std::pair<double, uint64_t>> centroids) {
  const auto num_centroids = static_cast<uint32_t>(centroids.size());
  std::vector<uint8_t> bytes(first_centroid_mean_offset + static_cast<size_t>(num_centroids) * 16, 0);
  bytes[0] = 2; // preamble longs
  bytes[1] = 1; // serial version
  bytes[2] = 20; // sketch type
  write_bytes(bytes, 3, static_cast<uint16_t>(100));
  write_bytes(bytes, header_size, num_centroids);
  write_bytes(bytes, header_size + sizeof(uint32_t), static_cast<uint32_t>(0));
  write_bytes(bytes, min_offset, min);
  write_bytes(bytes, max_offset, max);
  size_t offset = first_centroid_mean_offset;
  for (const auto& centroid : centroids) {
    write_bytes(bytes, offset, centroid.first);
    write_bytes(bytes, offset + sizeof(double), centroid.second);
    offset += 16;
  }
  return tdigest_double::deserialize(bytes.data(), bytes.size());
}

} // namespace

TEST_CASE("quantile with a last centroid of weight 2 returns max", "[tdigest]") {
  // weight == total - 1 and last weight == 2 is 0/0 unless that case returns max.
  const auto td = sketch_from_centroids(0, 20, {{0, 10}, {10, 2}});
  const double quantile = td.get_quantile(11.0 / 12.0);
  REQUIRE_FALSE(std::isnan(quantile));
  REQUIRE(quantile == 20);
}

TEST_CASE("quantile right tail approaches max from below", "[tdigest]") {
  const auto td = sketch_from_centroids(0, 40, {{10, 100}, {20, 100}, {30, 100}});
  REQUIRE(td.get_quantile(0.9) == Approx(34.081632653061224).epsilon(1e-12));
}

TEST_CASE("quantile interpolation weights the nearer centroid more", "[tdigest]") {
  const auto td = sketch_from_centroids(0, 40, {{10, 100}, {20, 100}, {30, 100}});
  // Target weight 80 sits between 10 and 20, closer to 10.
  // weighted_average(10, 70, 20, 30) == 13; the swapped weights would return 17.
  REQUIRE(td.get_quantile(80.0 / 300.0) == 13);
}

TEST_CASE("get_quantile rejects a rank outside [0, 1]", "[tdigest]") {
  tdigest_double td(100);
  td.update(1);
  td.update(2);
  REQUIRE_THROWS_AS(td.get_quantile(-0.5), std::invalid_argument);
  REQUIRE_THROWS_AS(td.get_quantile(1.5), std::invalid_argument);
  REQUIRE_THROWS_AS(td.get_quantile(std::numeric_limits<double>::quiet_NaN()), std::invalid_argument);
  REQUIRE(td.get_quantile(0) == 1);
  REQUIRE(td.get_quantile(1) == 2);
}

namespace {

template<typename TD = tdigest_double>
TD deserialize_image(const std::vector<uint8_t>& bytes, bool stream) {
  if (!stream) return TD::deserialize(bytes.data(), bytes.size());
  std::istringstream is(std::string(reinterpret_cast<const char*>(bytes.data()), bytes.size()), std::ios::binary);
  return TD::deserialize(is);
}

template<typename T>
void append_big_endian(std::vector<uint8_t>& bytes, T value) {
  uint8_t raw[sizeof(T)];
  std::memcpy(raw, &value, sizeof(T));
  for (size_t i = sizeof(T); i > 0; --i) bytes.push_back(raw[i - 1]);
}

// an image in the reference implementation's verbose (double) format
std::vector<uint8_t> reference_image(double k, double weight) {
  std::vector<uint8_t> bytes = {0, 0, 0, 1};
  append_big_endian(bytes, 1.0); // min
  append_big_endian(bytes, 3.0); // max
  append_big_endian(bytes, k);
  append_big_endian(bytes, static_cast<uint32_t>(3));
  for (double mean: {1.0, 2.0, 3.0}) {
    append_big_endian(bytes, weight);
    append_big_endian(bytes, mean);
  }
  return bytes;
}

} // namespace

TEST_CASE("deserialize checks values against min and max", "[tdigest]") {
  const bool stream = GENERATE(false, true);
  CAPTURE(stream);
  tdigest_double td(100);
  for (int i = 0; i < 10; ++i) td.update(i);

  SECTION("rejects min above max") {
    auto bytes = td.serialize();
    write_bytes(bytes, min_offset, 10.0);
    REQUIRE_THROWS_AS(deserialize_image(bytes, stream), std::invalid_argument);
  }
  SECTION("rejects a centroid mean outside min and max") {
    auto bytes = td.serialize();
    write_bytes(bytes, first_centroid_mean_offset, 1e300);
    REQUIRE_THROWS_AS(deserialize_image(bytes, stream), std::invalid_argument);
  }
  SECTION("rejects a buffered value outside min and max") {
    tdigest_double buffered(100);
    buffered.update(1.0);
    buffered.update(2.0);
    auto bytes = buffered.serialize(0, true);
    write_bytes(bytes, first_buffered_value_offset, -1e300);
    REQUIRE_THROWS_AS(deserialize_image(bytes, stream), std::invalid_argument);
  }
  SECTION("rejects centroid weights whose total wraps") {
    auto bytes = td.serialize();
    write_bytes(bytes, first_centroid_weight_offset, std::numeric_limits<uint64_t>::max());
    REQUIRE_THROWS_AS(deserialize_image(bytes, stream), std::invalid_argument);
  }
}

TEST_CASE("deserialize reference implementation format checks k and weights", "[tdigest]") {
  const bool stream = GENERATE(false, true);
  CAPTURE(stream);
  SECTION("accepts a valid image") {
    const auto td = deserialize_image(reference_image(100, 1), stream);
    REQUIRE(td.get_k() == 100);
    REQUIRE(td.get_total_weight() == 3);
  }
  SECTION("rejects an invalid k") {
    const double k = GENERATE(std::numeric_limits<double>::quiet_NaN(), -100.0, 5.0, 32768.0, 1e6);
    CAPTURE(k);
    REQUIRE_THROWS_AS(deserialize_image(reference_image(k, 1), stream), std::invalid_argument);
  }
  SECTION("rejects an invalid centroid weight") {
    const double weight = GENERATE(0.5, -1.0, 1e20);
    CAPTURE(weight);
    REQUIRE_THROWS_AS(deserialize_image(reference_image(100, weight), stream), std::invalid_argument);
  }
  SECTION("float: a centroid weight must fit 32 bits") {
    const auto td = deserialize_image<tdigest_float>(reference_image(100, 4294967295.0), stream);
    REQUIRE(td.get_total_weight() == 3 * 4294967295ULL);
    REQUIRE_THROWS_AS(deserialize_image<tdigest_float>(reference_image(100, 4294967296.0), stream), std::invalid_argument);
  }
}

TEST_CASE("deserialize reference implementation format checks that values fit the value type", "[tdigest]") {
  const bool stream = GENERATE(false, true);
  CAPTURE(stream);
  std::vector<uint8_t> big;
  append_big_endian(big, 1e300); // fits double, not float
  const size_t ref_max_offset = 12; // in the reference format
  const size_t last_mean_offset = 72;
  auto bytes = reference_image(100, 1);
  std::copy(big.begin(), big.end(), bytes.begin() + ref_max_offset);
  SECTION("max") {}
  SECTION("max and a centroid mean") {
    std::copy(big.begin(), big.end(), bytes.begin() + last_mean_offset);
  }
  REQUIRE(deserialize_image(bytes, stream).get_max_value() == 1e300);
  REQUIRE_THROWS_AS(deserialize_image<tdigest_float>(bytes, stream), std::invalid_argument);
}

TEST_CASE("float: merge keeps a total weight above 32 bits", "[tdigest]") {
  const auto other = deserialize_image<tdigest_float>(reference_image(100, 4294967295.0), false);
  tdigest_float td(100);
  td.update(2.0f);
  td.merge(other);
  REQUIRE(td.get_total_weight() == other.get_total_weight() + 1);
}

TEST_CASE("rank of a value shared by several centroids is the middle of their total weight", "[tdigest]") {
  // the four values stay in separate centroids, then the image gets the weights
  const auto rank_of_5 = [](uint64_t w1, uint64_t w2) {
    tdigest_double td(100);
    for (const double value: {0.0, 5.0, 5.0, 10.0}) td.update(value);
    auto bytes = td.serialize();
    write_bytes(bytes, first_centroid_weight_offset + 16, w1);
    write_bytes(bytes, first_centroid_weight_offset + 32, w2);
    const auto image = tdigest_double::deserialize(bytes.data(), bytes.size());
    REQUIRE(image.get_total_weight() == w1 + w2 + 2);
    const double rank = image.get_rank(5);
    // ranks do not decrease around the shared value
    REQUIRE(image.get_rank(std::nextafter(5.0, 0.0)) <= rank);
    REQUIRE(image.get_rank(std::nextafter(5.0, 10.0)) >= rank);
    return rank;
  };
  REQUIRE(rank_of_5(1000, 1) == Approx(0.5).margin(1e-9));
  REQUIRE(rank_of_5(1, 1000) == Approx(0.5).margin(1e-9));
  REQUIRE(rank_of_5(7, 7) == Approx(0.5).margin(1e-9));
}

TEST_CASE("float: quantile between centroids whose weights add up to more than 32 bits", "[tdigest]") {
  tdigest_float td(100);
  for (int i = 1; i <= 4; ++i) td.update(static_cast<float>(i));
  auto bytes = td.serialize();
  const size_t first_weight_offset = header_size + counts_size + 3 * sizeof(float);
  const size_t centroid_size = sizeof(float) + sizeof(uint32_t);
  REQUIRE(bytes.size() == first_weight_offset - sizeof(float) + 4 * centroid_size);
  for (size_t i = 1; i < 3; ++i) write_bytes(bytes, first_weight_offset + i * centroid_size, static_cast<uint32_t>(3000000000U));
  const auto image = tdigest_float::deserialize(bytes.data(), bytes.size());
  REQUIRE(image.get_total_weight() == 6000000002ULL);
  // the middle of the stream is halfway between the two heavy centroids
  REQUIRE(image.get_quantile(0.5) == Approx(2.5).margin(1e-6));
  REQUIRE(image.get_quantile(0.4) == Approx(2.3).margin(1e-6));
  REQUIRE(image.get_quantile(0.6) == Approx(2.7).margin(1e-6));
}

TEST_CASE("float: centroid weights stay within 32 bits when the total weight is very large", "[tdigest]") {
  const uint16_t k = GENERATE(as<uint16_t>(), 100, 200);
  CAPTURE(k);
  tdigest_float td(k);
  const int n = 1 << 14;
  // values from 0 to 1 in a scattered order (the multiplier is odd, so each appears once)
  for (int i = 0; i < n; ++i) td.update(static_cast<float>((i * 5167) % n) / n);
  for (int lg_n = 15; lg_n <= 40; ++lg_n) {
    const tdigest_float copy(td);
    td.merge(copy);
    CAPTURE(lg_n);
    REQUIRE(td.get_total_weight() == 1ULL << lg_n);
    uint64_t sum = 0;
    for (const auto& c: td) sum += c.second;
    REQUIRE(sum == td.get_total_weight());
    for (const double rank: {0.01, 0.1, 0.25, 0.5, 0.75, 0.9, 0.99}) {
      CAPTURE(rank);
      REQUIRE(td.get_quantile(rank) == Approx(rank).margin(0.1));
      REQUIRE(td.get_rank(static_cast<float>(rank)) == Approx(rank).margin(0.1));
    }
  }
  const auto bytes = td.serialize();
  const auto image = tdigest_float::deserialize(bytes.data(), bytes.size());
  REQUIRE(image.get_total_weight() == td.get_total_weight());
  REQUIRE(image.get_quantile(0.5) == td.get_quantile(0.5));
}

TEST_CASE("values near the limits of double keep finite quantiles and ranks", "[tdigest]") {
  const double big = GENERATE(std::numeric_limits<double>::max() / 2, std::numeric_limits<double>::max());
  CAPTURE(big);
  tdigest_double td(100);
  for (int i = 0; i < 1000; ++i) td.update(i % 2 == 0 ? big : -big);
  auto check = [&td, big]() {
    for (double rank: {0.0, 0.01, 0.25, 0.5, 0.75, 0.99, 1.0}) {
      CAPTURE(rank);
      REQUIRE(std::isfinite(td.get_quantile(rank)));
    }
    for (double value: {-big, -big / 3, -1.0, 0.0, 1.0, big / 3, big}) {
      CAPTURE(value);
      const double rank = td.get_rank(value);
      REQUIRE(rank >= 0);
      REQUIRE(rank <= 1);
    }
  };
  check();
  tdigest_double other(100);
  for (int i = 0; i < 1000; ++i) other.update(big);
  td.merge(other);
  check();
}

TEST_CASE("quantile tails stay finite for an image spanning the range of double", "[tdigest]") {
  const bool left = GENERATE(true, false);
  CAPTURE(left);
  const double max = std::numeric_limits<double>::max();
  tdigest_double td(100);
  for (int i = 1; i <= 3; ++i) td.update(i);
  auto bytes = td.serialize();
  REQUIRE(bytes.size() == first_centroid_mean_offset + 3 * 16);
  write_bytes(bytes, min_offset, -max);
  write_bytes(bytes, max_offset, max);
  // the tail centroid holds values of one sign, and the extreme of the other sign
  const double means[3] = {
    left ? max / 3 : -0.9 * max,
    left ? max / 2 : -max / 2,
    left ? 0.9 * max : -max / 3
  };
  const uint64_t weights[3] = {3, 4, 3};
  for (size_t i = 0; i < 3; ++i) {
    write_bytes(bytes, first_centroid_mean_offset + i * 16, means[i]);
    write_bytes(bytes, first_centroid_weight_offset + i * 16, weights[i]);
  }
  const auto image = tdigest_double::deserialize(bytes.data(), bytes.size());
  for (double rank: {0.0, 0.05, 0.1, 0.5, 0.9, 0.95, 1.0}) {
    CAPTURE(rank);
    REQUIRE(std::isfinite(image.get_quantile(rank)));
  }
}

TEST_CASE("k is limited to the range the Java implementation supports", "[tdigest]") {
  REQUIRE(tdigest_double(tdigest_double::MIN_K).get_k() == 10);
  REQUIRE(tdigest_double(tdigest_double::MAX_K).get_k() == 32767);
  REQUIRE_THROWS_AS(tdigest_double(9), std::invalid_argument);
  REQUIRE_THROWS_AS(tdigest_double(32768), std::invalid_argument);
  REQUIRE_THROWS_AS(tdigest_double(65535), std::invalid_argument);

  const bool stream = GENERATE(false, true);
  CAPTURE(stream);
  tdigest_double td(100);
  td.update(1.0);
  td.update(2.0);
  auto bytes = td.serialize();
  const size_t k_offset = 3;
  write_bytes(bytes, k_offset, static_cast<uint16_t>(32768));
  REQUIRE_THROWS_AS(deserialize_image(bytes, stream), std::invalid_argument);
  write_bytes(bytes, k_offset, static_cast<uint16_t>(32767));
  REQUIRE(deserialize_image(bytes, stream).get_k() == 32767);
}

} /* namespace datasketches */
