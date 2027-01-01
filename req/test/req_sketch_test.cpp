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
#include <undersized_serde.hpp>
#include <postfix_increment_check.hpp>

#include <fstream>
#include <sstream>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <string>
#include <vector>

namespace datasketches {

TEST_CASE("req sketch: empty", "[req_sketch]") {
  //std::cout << "sizeof(req_float_sketch)=" << sizeof(req_sketch<float>) << "\n";
  req_sketch<float> sketch(12);
  REQUIRE(sketch.get_k() == 12);
  REQUIRE(sketch.is_HRA());
  REQUIRE(sketch.is_empty());
  REQUIRE_FALSE(sketch.is_estimation_mode());
  REQUIRE(sketch.get_n() == 0);
  REQUIRE(sketch.get_num_retained() == 0);
  REQUIRE(sketch.get_RSE(sketch.get_k(), 0.5, true, 0) == 0);
  REQUIRE_THROWS_AS(sketch.get_min_item(), std::runtime_error);
  REQUIRE_THROWS_AS(sketch.get_max_item(), std::runtime_error);
  REQUIRE_THROWS_AS(sketch.get_rank(0), std::runtime_error);
  REQUIRE_THROWS_AS(sketch.get_quantile(0), std::runtime_error);

  const float split_points[1] {0};
  REQUIRE_THROWS_AS(sketch.get_CDF(split_points, 1), std::runtime_error);
  REQUIRE_THROWS_AS(sketch.get_PMF(split_points, 1), std::runtime_error);
}

TEST_CASE("req sketch: k above 255", "[req_sketch]") {
  // k used to be truncated to 8 bits: 256 became 4 and 500 became 244
  REQUIRE(req_sketch<float>(256).get_k() == 256);
  REQUIRE(req_sketch<float>(500).get_k() == 500);
  REQUIRE(req_sketch<float>(1024).get_k() == 1024);
  REQUIRE(req_sketch<float>(1001).get_k() == 1000); // rounds down if odd

  req_sketch<float> sketch(1024);
  const size_t n = 100000;
  for (size_t i = 0; i < n; i++) sketch.update(static_cast<float>(i));
  REQUIRE(sketch.is_estimation_mode());
  auto bytes = sketch.serialize();
  auto sketch2 = req_sketch<float>::deserialize(bytes.data(), bytes.size());
  REQUIRE(sketch2.get_k() == 1024);
  REQUIRE(sketch2.get_n() == n);
  REQUIRE(sketch2.get_num_retained() == sketch.get_num_retained());
}

TEST_CASE("req sketch: k bounds", "[req_sketch]") {
  for (bool hra: {true, false}) {
    REQUIRE(req_sketch<float>(0, hra).get_k() == 4);
    REQUIRE(req_sketch<float>(3, hra).get_k() == 4);
    REQUIRE(req_sketch<float>(4, hra).get_k() == 4);
    REQUIRE(req_sketch<float>(5, hra).get_k() == 4);
    REQUIRE(req_sketch<float>(1023, hra).get_k() == 1022);
    REQUIRE(req_sketch<float>(1024, hra).get_k() == 1024);
    // Reject the original k, even if rounding down would put it in range.
    REQUIRE_THROWS_AS(req_sketch<float>(1025, hra), std::invalid_argument);
    REQUIRE_THROWS_AS(req_sketch<float>(1026, hra), std::invalid_argument);
    REQUIRE_THROWS_AS(req_sketch<float>(std::numeric_limits<uint16_t>::max(), hra), std::invalid_argument);
  }
}

TEST_CASE("req sketch: single value, lra", "[req_sketch]") {
  req_sketch<float> sketch(12, false);
  sketch.update(1.0f);
  REQUIRE_FALSE(sketch.is_HRA());
  REQUIRE_FALSE(sketch.is_empty());
  REQUIRE_FALSE(sketch.is_estimation_mode());
  REQUIRE(sketch.get_n() == 1);
  REQUIRE(sketch.get_num_retained() == 1);
  REQUIRE(sketch.get_RSE(sketch.get_k(), 0.5, false, sketch.get_n()) == 0);
  REQUIRE(sketch.get_rank(1.0f, false) == 0);
  REQUIRE(sketch.get_rank(1.0f) == 1);
  REQUIRE(sketch.get_rank(1.1f, false) == 1);
  REQUIRE(sketch.get_rank(std::numeric_limits<float>::infinity()) == 1);
  REQUIRE(sketch.get_quantile(0, false) == 1);
  REQUIRE(sketch.get_quantile(0.5, false) == 1);
  REQUIRE(sketch.get_quantile(1, false) == 1);

  unsigned count = 0;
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

TEST_CASE("req sketch: repeated values", "[req_sketch]") {
  req_sketch<float> sketch(12);
  sketch.update(1.0f);
  sketch.update(1.0f);
  sketch.update(1.0f);
  sketch.update(2.0f);
  sketch.update(2.0f);
  sketch.update(2.0f);
  REQUIRE_FALSE(sketch.is_empty());
  REQUIRE_FALSE(sketch.is_estimation_mode());
  REQUIRE(sketch.get_n() == 6);
  REQUIRE(sketch.get_num_retained() == 6);
  REQUIRE(sketch.get_rank(1.0f, false) == 0);
  REQUIRE(sketch.get_rank(1.0f) == 0.5);
  REQUIRE(sketch.get_rank(2.0f, false) == 0.5);
  REQUIRE(sketch.get_rank(2.0f) == 1);
}

TEST_CASE("req sketch: exact mode", "[req_sketch]") {
  req_sketch<float> sketch(12);
  for (size_t i = 1; i <= 10; ++i) sketch.update(static_cast<float>(i));
  REQUIRE_FALSE(sketch.is_empty());
  REQUIRE_FALSE(sketch.is_estimation_mode());
  REQUIRE(sketch.get_n() == 10);
  REQUIRE(sketch.get_num_retained() == 10);

  // exclusive
  REQUIRE(sketch.get_rank(1.0f, false) == 0);
  REQUIRE(sketch.get_rank(2.0f, false) == 0.1);
  REQUIRE(sketch.get_rank(6.0f, false) == 0.5);
  REQUIRE(sketch.get_rank(9.0f, false) == 0.8);
  REQUIRE(sketch.get_rank(10.0f, false) == 0.9);

  // inclusive
  REQUIRE(sketch.get_rank(1.0f) == 0.1);
  REQUIRE(sketch.get_rank(2.0f) == 0.2);
  REQUIRE(sketch.get_rank(5.0f) == 0.5);
  REQUIRE(sketch.get_rank(9.0f) == 0.9);
  REQUIRE(sketch.get_rank(10.0f) == 1);

  // exclusive
  REQUIRE(sketch.get_quantile(0, false) == 1);
  REQUIRE(sketch.get_quantile(0.1, false) == 2);
  REQUIRE(sketch.get_quantile(0.5, false) == 6);
  REQUIRE(sketch.get_quantile(0.9, false) == 10);
  REQUIRE(sketch.get_quantile(1, false) == 10);

  // inclusive
  REQUIRE(sketch.get_quantile(0) == 1);
  REQUIRE(sketch.get_quantile(0.1) == 1);
  REQUIRE(sketch.get_quantile(0.5) == 5);
  REQUIRE(sketch.get_quantile(0.9) == 9);
  REQUIRE(sketch.get_quantile(1) == 10);

  const float splits[3] {2, 6, 9};
  auto cdf = sketch.get_CDF(splits, 3, false);
  REQUIRE(cdf[0] == 0.1);
  REQUIRE(cdf[1] == 0.5);
  REQUIRE(cdf[2] == 0.8);
  REQUIRE(cdf[3] == 1);
  auto pmf = sketch.get_PMF(splits, 3, false);
  REQUIRE(pmf[0] == Approx(0.1).margin(1e-8));
  REQUIRE(pmf[1] == Approx(0.4).margin(1e-8));
  REQUIRE(pmf[2] == Approx(0.3).margin(1e-8));
  REQUIRE(pmf[3] == Approx(0.2).margin(1e-8));

  REQUIRE(sketch.get_rank_lower_bound(0.5, 1) == 0.5);
  REQUIRE(sketch.get_rank_upper_bound(0.5, 1) == 0.5);
}

TEST_CASE("req sketch: estimation mode", "[req_sketch]") {
  req_sketch<float> sketch(12);
  const size_t n = 100000;
  for (size_t i = 0; i < n; ++i) sketch.update(static_cast<float>(i));
  REQUIRE_FALSE(sketch.is_empty());
  REQUIRE(sketch.is_estimation_mode());
  REQUIRE(sketch.get_n() == n);
//  std::cout << sketch.to_string(true);
  REQUIRE(sketch.get_num_retained() < n);
  REQUIRE(sketch.get_rank(0, false) == 0);
  REQUIRE(sketch.get_rank(static_cast<float>(n), false) == 1);
  REQUIRE(sketch.get_rank(n / 2.0f, false) == Approx(0.5).margin(0.01));
  REQUIRE(sketch.get_rank(n - 1.0f, false) == Approx(1).margin(0.01));
  REQUIRE(sketch.get_min_item() == 0);
  REQUIRE(sketch.get_max_item() == n - 1);
  REQUIRE(sketch.get_rank_lower_bound(0.5, 1) < 0.5);
  REQUIRE(sketch.get_rank_upper_bound(0.5, 1) > 0.5);

  unsigned count = 0;
  for (auto pair: sketch) {
    REQUIRE(pair.second >= 1);
    ++count;
  }
  REQUIRE(count == sketch.get_num_retained());
}

TEST_CASE("req sketch: stream serialize-deserialize empty", "[req_sketch]") {
  req_sketch<float> sketch(12);

  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  sketch.serialize(s);
  auto sketch2 = req_sketch<float>::deserialize(s);
  REQUIRE(s.tellg() == s.tellp());
  REQUIRE(sketch2.is_empty() == sketch.is_empty());
  REQUIRE(sketch2.is_estimation_mode() == sketch.is_estimation_mode());
  REQUIRE(sketch2.get_num_retained() == sketch.get_num_retained());
  REQUIRE(sketch2.get_n() == sketch.get_n());
  REQUIRE_THROWS_AS(sketch2.get_min_item(), std::runtime_error);
  REQUIRE_THROWS_AS(sketch2.get_max_item(), std::runtime_error);
}

TEST_CASE("req sketch: byte serialize-deserialize empty", "[req_sketch]") {
  req_sketch<float> sketch(12);

  auto bytes = sketch.serialize();
  REQUIRE(bytes.size() == sketch.get_serialized_size_bytes());
  auto sketch2 = req_sketch<float>::deserialize(bytes.data(), bytes.size());
  REQUIRE(bytes.size() == sketch2.get_serialized_size_bytes());
  REQUIRE(sketch2.is_empty() == sketch.is_empty());
  REQUIRE(sketch2.is_estimation_mode() == sketch.is_estimation_mode());
  REQUIRE(sketch2.get_num_retained() == sketch.get_num_retained());
  REQUIRE(sketch2.get_n() == sketch.get_n());
  REQUIRE_THROWS_AS(sketch2.get_min_item(), std::runtime_error);
  REQUIRE_THROWS_AS(sketch2.get_max_item(), std::runtime_error);
}

TEST_CASE("req sketch: stream serialize-deserialize single item", "[req_sketch]") {
  req_sketch<float> sketch(12);
  sketch.update(1.0f);

  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  sketch.serialize(s);
  auto sketch2 = req_sketch<float>::deserialize(s);
  REQUIRE(s.tellg() == s.tellp());
  REQUIRE(sketch2.is_empty() == sketch.is_empty());
  REQUIRE(sketch2.is_estimation_mode() == sketch.is_estimation_mode());
  REQUIRE(sketch2.get_num_retained() == sketch.get_num_retained());
  REQUIRE(sketch2.get_n() == sketch.get_n());
  REQUIRE(sketch2.get_min_item() == sketch.get_min_item());
  REQUIRE(sketch2.get_max_item() == sketch.get_max_item());
}

TEST_CASE("req sketch: byte serialize-deserialize single item", "[req_sketch]") {
  req_sketch<float> sketch(12);
  sketch.update(1.0f);

  auto bytes = sketch.serialize();
  REQUIRE(bytes.size() == sketch.get_serialized_size_bytes());
  auto sketch2 = req_sketch<float>::deserialize(bytes.data(), bytes.size());
  //std::cout << sketch2.to_string(true);
  REQUIRE(bytes.size() == sketch2.get_serialized_size_bytes());
  REQUIRE(sketch2.is_empty() == sketch.is_empty());
  REQUIRE(sketch2.is_estimation_mode() == sketch.is_estimation_mode());
  REQUIRE(sketch2.get_num_retained() == sketch.get_num_retained());
  REQUIRE(sketch2.get_n() == sketch.get_n());
  REQUIRE(sketch2.get_min_item() == sketch.get_min_item());
  REQUIRE(sketch2.get_max_item() == sketch.get_max_item());
}

TEST_CASE("req sketch: stream serialize-deserialize exact mode", "[req_sketch]") {
  req_sketch<float> sketch(12);
  const size_t n = 50;
  for (size_t i = 0; i < n; ++i) sketch.update(static_cast<float>(i));
  REQUIRE_FALSE(sketch.is_estimation_mode());

  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  sketch.serialize(s);
  auto sketch2 = req_sketch<float>::deserialize(s);
  REQUIRE(s.tellg() == s.tellp());
  REQUIRE(sketch2.is_empty() == sketch.is_empty());
  REQUIRE(sketch2.is_estimation_mode() == sketch.is_estimation_mode());
  REQUIRE(sketch2.get_num_retained() == sketch.get_num_retained());
  REQUIRE(sketch2.get_n() == sketch.get_n());
  REQUIRE(sketch2.get_min_item() == sketch.get_min_item());
  REQUIRE(sketch2.get_max_item() == sketch.get_max_item());
}

TEST_CASE("req sketch: byte serialize-deserialize exact mode", "[req_sketch]") {
  req_sketch<float> sketch(12);
  const size_t n = 50;
  for (size_t i = 0; i < n; ++i) sketch.update(static_cast<float>(i));
  REQUIRE_FALSE(sketch.is_estimation_mode());

  auto bytes = sketch.serialize();
  REQUIRE(bytes.size() == sketch.get_serialized_size_bytes());
  auto sketch2 = req_sketch<float>::deserialize(bytes.data(), bytes.size());
  //std::cout << sketch2.to_string(true);
  REQUIRE(bytes.size() == sketch2.get_serialized_size_bytes());
  REQUIRE(sketch2.is_empty() == sketch.is_empty());
  REQUIRE(sketch2.is_estimation_mode() == sketch.is_estimation_mode());
  REQUIRE(sketch2.get_num_retained() == sketch.get_num_retained());
  REQUIRE(sketch2.get_n() == sketch.get_n());
  REQUIRE(sketch2.get_min_item() == sketch.get_min_item());
  REQUIRE(sketch2.get_max_item() == sketch.get_max_item());
}

TEST_CASE("req sketch: stream serialize-deserialize estimation mode", "[req_sketch]") {
  req_sketch<float> sketch(12);
  const size_t n = 100000;
  for (size_t i = 0; i < n; ++i) sketch.update(static_cast<float>(i));
  REQUIRE(sketch.is_estimation_mode());

  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  sketch.serialize(s);
  auto sketch2 = req_sketch<float>::deserialize(s);
  REQUIRE(s.tellg() == s.tellp());
  REQUIRE(sketch2.is_empty() == sketch.is_empty());
  REQUIRE(sketch2.is_estimation_mode() == sketch.is_estimation_mode());
  REQUIRE(sketch2.get_num_retained() == sketch.get_num_retained());
  REQUIRE(sketch2.get_n() == sketch.get_n());
  REQUIRE(sketch2.get_min_item() == sketch.get_min_item());
  REQUIRE(sketch2.get_max_item() == sketch.get_max_item());
}

TEST_CASE("req sketch: byte serialize-deserialize estimation mode", "[req_sketch]") {
  req_sketch<float> sketch(12);
  const size_t n = 100000;
  for (size_t i = 0; i < n; ++i) sketch.update(static_cast<float>(i));
  REQUIRE(sketch.is_estimation_mode());

  auto bytes = sketch.serialize();
  REQUIRE(bytes.size() == sketch.get_serialized_size_bytes());
  auto sketch2 = req_sketch<float>::deserialize(bytes.data(), bytes.size());
  REQUIRE(bytes.size() == sketch2.get_serialized_size_bytes());
  REQUIRE(sketch2.is_empty() == sketch.is_empty());
  REQUIRE(sketch2.is_estimation_mode() == sketch.is_estimation_mode());
  REQUIRE(sketch2.get_num_retained() == sketch.get_num_retained());
  REQUIRE(sketch2.get_n() == sketch.get_n());
  REQUIRE(sketch2.get_min_item() == sketch.get_min_item());
  REQUIRE(sketch2.get_max_item() == sketch.get_max_item());
}

TEST_CASE("req sketch: stream serialize-deserialize negative values", "[req_sketch]") {
  req_sketch<float> sketch(12);
  const size_t n = 50;
  for (size_t i = 1; i <= n; ++i) sketch.update(-static_cast<float>(i));

  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  sketch.serialize(s);
  auto sketch2 = req_sketch<float>::deserialize(s);
  REQUIRE(s.tellg() == s.tellp());
  REQUIRE(sketch2.is_empty() == sketch.is_empty());
  REQUIRE(sketch2.is_estimation_mode() == sketch.is_estimation_mode());
  REQUIRE(sketch2.get_num_retained() == sketch.get_num_retained());
  REQUIRE(sketch2.get_n() == sketch.get_n());
  REQUIRE(sketch2.get_min_item() == -static_cast<float>(n));
  REQUIRE(sketch2.get_max_item() == -1.0f);
}

TEST_CASE("req sketch: byte serialize-deserialize negative values", "[req_sketch]") {
  req_sketch<float> sketch(12);
  const size_t n = 50;
  for (size_t i = 1; i <= n; ++i) sketch.update(-static_cast<float>(i));

  auto bytes = sketch.serialize();
  REQUIRE(bytes.size() == sketch.get_serialized_size_bytes());
  auto sketch2 = req_sketch<float>::deserialize(bytes.data(), bytes.size());
  REQUIRE(bytes.size() == sketch2.get_serialized_size_bytes());
  REQUIRE(sketch2.is_empty() == sketch.is_empty());
  REQUIRE(sketch2.is_estimation_mode() == sketch.is_estimation_mode());
  REQUIRE(sketch2.get_num_retained() == sketch.get_num_retained());
  REQUIRE(sketch2.get_n() == sketch.get_n());
  REQUIRE(sketch2.get_min_item() == -static_cast<float>(n));
  REQUIRE(sketch2.get_max_item() == -1.0f);
}

TEST_CASE("req sketch: stream serialize-deserialize mixed values", "[req_sketch]") {
  req_sketch<float> sketch(12);
  const int half = 25;
  for (int i = -half; i < half; ++i) sketch.update(static_cast<float>(i));

  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  sketch.serialize(s);
  auto sketch2 = req_sketch<float>::deserialize(s);
  REQUIRE(s.tellg() == s.tellp());
  REQUIRE(sketch2.is_empty() == sketch.is_empty());
  REQUIRE(sketch2.is_estimation_mode() == sketch.is_estimation_mode());
  REQUIRE(sketch2.get_num_retained() == sketch.get_num_retained());
  REQUIRE(sketch2.get_n() == sketch.get_n());
  REQUIRE(sketch2.get_min_item() == static_cast<float>(-half));
  REQUIRE(sketch2.get_max_item() == static_cast<float>(half - 1));
}

TEST_CASE("req sketch: byte serialize-deserialize mixed values", "[req_sketch]") {
  req_sketch<float> sketch(12);
  const int half = 25;
  for (int i = -half; i < half; ++i) sketch.update(static_cast<float>(i));

  auto bytes = sketch.serialize();
  REQUIRE(bytes.size() == sketch.get_serialized_size_bytes());
  auto sketch2 = req_sketch<float>::deserialize(bytes.data(), bytes.size());
  REQUIRE(bytes.size() == sketch2.get_serialized_size_bytes());
  REQUIRE(sketch2.is_empty() == sketch.is_empty());
  REQUIRE(sketch2.is_estimation_mode() == sketch.is_estimation_mode());
  REQUIRE(sketch2.get_num_retained() == sketch.get_num_retained());
  REQUIRE(sketch2.get_n() == sketch.get_n());
  REQUIRE(sketch2.get_min_item() == static_cast<float>(-half));
  REQUIRE(sketch2.get_max_item() == static_cast<float>(half - 1));
}

TEST_CASE("req sketch: serialize deserialize stream and bytes equivalence", "[req_sketch]") {
  req_sketch<float> sketch(12);
  const size_t n = 100000;
  for (size_t i = 0; i < n; ++i) sketch.update(static_cast<float>(i));
  REQUIRE(sketch.is_estimation_mode());

  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  sketch.serialize(s);
  auto bytes = sketch.serialize();
  REQUIRE(bytes.size() == static_cast<size_t>(s.tellp()));
  for (size_t i = 0; i < bytes.size(); ++i) {
    REQUIRE(((char*)bytes.data())[i] == (char)s.get());
  }

  s.seekg(0); // rewind
  auto sketch1 = req_sketch<float>::deserialize(s);
  auto sketch2 = req_sketch<float>::deserialize(bytes.data(), bytes.size());
  REQUIRE(bytes.size() == static_cast<size_t>(s.tellg()));
  REQUIRE(sketch2.is_empty() == sketch1.is_empty());
  REQUIRE(sketch2.is_estimation_mode() == sketch.is_estimation_mode());
  REQUIRE(sketch2.get_num_retained() == sketch.get_num_retained());
  REQUIRE(sketch2.get_n() == sketch.get_n());
  REQUIRE(sketch2.get_min_item() == sketch.get_min_item());
  REQUIRE(sketch2.get_max_item() == sketch.get_max_item());
}

TEST_CASE("req sketch: serialized size of raw items", "[req_sketch]") {
  // up to 4 items are written without a compactor header, to bytes as to a stream
  for (int n = 1; n <= 6; ++n) {
    CAPTURE(n);
    req_sketch<float> floats(12);
    req_sketch<std::string> strings(12);
    for (int i = 0; i < n; ++i) {
      floats.update(static_cast<float>(i));
      strings.update(std::to_string(i));
    }
    std::stringstream floats_stream(std::ios::in | std::ios::out | std::ios::binary);
    floats.serialize(floats_stream);
    REQUIRE(floats.serialize().size() == floats_stream.str().size());
    REQUIRE(floats.get_serialized_size_bytes() == floats_stream.str().size());
    std::stringstream strings_stream(std::ios::in | std::ios::out | std::ios::binary);
    strings.serialize(strings_stream);
    REQUIRE(strings.serialize().size() == strings_stream.str().size());
    REQUIRE(strings.get_serialized_size_bytes() == strings_stream.str().size());
  }
}

TEST_CASE("req sketch: serialize with a header", "[req_sketch]") {
  // with a header, the bytes after it round-trip, and the serde is given the true end of the buffer:
  // one that writes more than it reported must be stopped by its capacity check
  for (int n: {1, 3, 1000}) {
    CAPTURE(n);
    req_sketch<std::string> sketch(12);
    for (int i = 0; i < n; ++i) sketch.update(std::to_string(i));
    const unsigned header_size = 16;
    const auto bytes = sketch.serialize(header_size);
    const auto copy = req_sketch<std::string>::deserialize(bytes.data() + header_size, bytes.size() - header_size);
    REQUIRE(copy.get_n() == sketch.get_n());
    REQUIRE_THROWS_AS(sketch.serialize(header_size, undersized_string_serde()), std::out_of_range);
  }
}

TEST_CASE("req sketch: merge into empty", "[req_sketch]") {
  req_sketch<float> sketch1(40);

  req_sketch<float> sketch2(40);
  for (size_t i = 0; i < 1000; ++i) sketch2.update(static_cast<float>(i));

  sketch1.merge(sketch2);
  REQUIRE(sketch1.get_min_item() == 0);
  REQUIRE(sketch1.get_max_item() == 999);
  REQUIRE(sketch1.get_quantile(0.25) == Approx(250).epsilon(0.01));
  REQUIRE(sketch1.get_quantile(0.5) == Approx(500).epsilon(0.01));
  REQUIRE(sketch1.get_quantile(0.75) == Approx(750).epsilon(0.01));
  REQUIRE(sketch1.get_rank(500.0f) == Approx(0.5).margin(0.01));
}

TEST_CASE("req sketch: merge", "[req_sketch]") {
  req_sketch<float> sketch1(100);
  for (size_t i = 0; i < 1000; ++i) sketch1.update(static_cast<float>(i));

  req_sketch<float> sketch2(100);
  for (size_t i = 1000; i < 2000; ++i) sketch2.update(static_cast<float>(i));

  sketch1.merge(sketch2);
  REQUIRE(sketch1.get_min_item() == 0);
  REQUIRE(sketch1.get_max_item() == 1999);
  REQUIRE(sketch1.get_quantile(0.25) == Approx(500).epsilon(0.01));
  REQUIRE(sketch1.get_quantile(0.5) == Approx(1000).epsilon(0.01));
  REQUIRE(sketch1.get_quantile(0.75) == Approx(1500).epsilon(0.01));
  REQUIRE(sketch1.get_rank(1000.0f) == Approx(0.5).margin(0.01));
}

TEST_CASE("req sketch: merge multiple", "[req_sketch]") {
  req_sketch<float> sketch1(12);
  for (size_t i = 0; i < 40; ++i) sketch1.update(static_cast<float>(i));

  req_sketch<float> sketch2(12);
  for (size_t i = 40; i < 80; ++i) sketch2.update(static_cast<float>(i));

  req_sketch<float> sketch3(12);
  for (size_t i = 80; i < 120; ++i) sketch3.update(static_cast<float>(i));

  req_sketch<float> sketch(12);
  sketch.merge(sketch1);
  sketch.merge(sketch2);
  sketch.merge(sketch3);
  REQUIRE(sketch.get_min_item() == 0);
  REQUIRE(sketch.get_max_item() == 119);
  REQUIRE(sketch.get_quantile(0.5) == Approx(60).epsilon(0.02));
  REQUIRE(sketch.get_rank(60.0f) == Approx(0.5).margin(0.01));
}

TEST_CASE("req sketch: merge incompatible HRA and LRA", "[req_sketch]") {
  req_sketch<float> sketch1(12);
  sketch1.update(1.0f);

  req_sketch<float> sketch2(12, false);
  sketch2.update(1.0f);

  REQUIRE_THROWS_AS(sketch1.merge(sketch2), std::invalid_argument);
}

TEST_CASE("req sketch: type conversion - empty", "[req_sketch]") {
  req_sketch<double> req_double(12);
  req_sketch<float> req_float(req_double);
  REQUIRE(req_float.is_empty());
  REQUIRE(req_float.get_k() == req_double.get_k());
  REQUIRE(req_float.get_n() == 0);
  REQUIRE(req_float.get_num_retained() == 0);
}

TEST_CASE("req sketch: type conversion - several levels", "[req_sketch]") {
  req_sketch<double> req_double(12);
  for (int i = 0; i < 1000; ++i) req_double.update(static_cast<double>(i));
  req_sketch<float> req_float(req_double);
  REQUIRE(!req_float.is_empty());
  REQUIRE(req_float.get_k() == req_double.get_k());
  REQUIRE(req_float.get_n() == req_double.get_n());
  REQUIRE(req_float.get_num_retained() == req_double.get_num_retained());

  auto sv_float = req_float.get_sorted_view();
  auto sv_double = req_double.get_sorted_view();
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

namespace {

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

} // namespace

TEST_CASE("req sketch: type conversion - custom types") {
  req_sketch<A, less_A> sa(4);
  sa.update(1);
  sa.update(2);
  sa.update(3);

  req_sketch<B, less_B> sb(sa);
  REQUIRE(sb.get_n() == 3);
}

TEST_CASE("get_rank equivalence") {
  req_sketch<int> sketch(12);
  const int n = 1000;
  for (int i = 0; i < n; ++i) sketch.update(i);
  REQUIRE(sketch.get_n() == n);
  auto view = sketch.get_sorted_view();
  for (int i = 0; i < n; ++i) {
    REQUIRE(sketch.get_rank(i) == view.get_rank(i));
  }
}

//TEST_CASE("for manual comparison with Java") {
//  req_sketch<float> sketch(12, false);
//  for (size_t i = 0; i < 100000; ++i) sketch.update(i);
//  sketch.merge(sketch);
//  std::ofstream os;
//  os.exceptions(std::ios::failbit | std::ios::badbit);
//  os.open("req_float_lra_12_100000_merged.sk", std::ios::binary);
//  sketch.get_quantile(0.5); // force sorting level 0
//  sketch.serialize(os);
//}

template<typename Bytes, typename V>
static void put_value(Bytes& bytes, size_t offset, V value) {
  std::memcpy(bytes.data() + offset, &value, sizeof(value));
}

TEST_CASE("req sketch: deserialize rejects inconsistent compactors", "[req_sketch]") {
  using vector_bytes = req_sketch<float>::vector_bytes;
  // preamble: k at 4, number of levels at 6, number of raw items at 7
  // compactor: state(8), section size(4), lg_weight(1), number of sections(1), padding(2), number of items(4), items
  const size_t k_offset = 4;
  const size_t num_levels_offset = 6;
  const size_t num_raw_items_offset = 7;
  const size_t estimation_compactor = 24; // after the preamble, n, min and max
  const size_t exact_compactor = 8; // after the preamble
  const size_t section_size = 8;
  const size_t lg_weight = 12;
  const size_t num_sections = 13;
  const size_t num_items = 16;
  const size_t items = 20;
  auto check_rejected = [](const vector_bytes& bytes) {
    REQUIRE_THROWS_AS(req_sketch<float>::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    s.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    REQUIRE_THROWS_AS(req_sketch<float>::deserialize(s), std::invalid_argument);
  };

  req_sketch<float> raw(12);
  for (int i = 0; i < 3; ++i) raw.update(static_cast<float>(i));
  req_sketch<float> exact(12);
  for (int i = 0; i < 50; ++i) exact.update(static_cast<float>(i));
  req_sketch<float> estimation(12);
  for (int i = 0; i < 1000; ++i) estimation.update(static_cast<float>(i));
  REQUIRE(estimation.serialize()[num_levels_offset] > 2);

  SECTION("valid images") {
    // sketches deep enough for the sections to have grown, in both rank accuracy modes
    for (bool hra: {true, false}) {
      req_sketch<float> sketch(12, hra);
      for (int i = 0; i < 1000000; ++i) sketch.update(static_cast<float>(i));
      auto bytes = sketch.serialize();
      REQUIRE(req_sketch<float>::deserialize(bytes.data(), bytes.size()).get_n() == sketch.get_n());
      std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
      sketch.serialize(s);
      REQUIRE(req_sketch<float>::deserialize(s).get_n() == sketch.get_n());
    }
  }

  SECTION("valid images with the smallest section size") {
    // the raw section size can have shrunk to 3, which the section size rounds up to 4
    // older versions wrote such images, so set the header they would have
    req_sketch<float> sketch(6);
    for (int i = 0; i < 100000; ++i) sketch.update(static_cast<float>(i));
    auto bytes = sketch.serialize();
    put_value(bytes, estimation_compactor + section_size, 3.0f);
    put_value(bytes, estimation_compactor + num_sections, static_cast<uint8_t>(12));
    REQUIRE(req_sketch<float>::deserialize(bytes.data(), bytes.size()).get_n() == sketch.get_n());
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    s.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    REQUIRE(req_sketch<float>::deserialize(s).get_n() == sketch.get_n());

    // the same for k = 12
    bytes = estimation.serialize();
    put_value(bytes, estimation_compactor + section_size, 3.0f);
    put_value(bytes, estimation_compactor + num_sections, static_cast<uint8_t>(48));
    REQUIRE(req_sketch<float>::deserialize(bytes.data(), bytes.size()).get_n() == estimation.get_n());
  }

  SECTION("invalid k") {
    for (uint16_t k: {2, 13, 2000}) {
      auto bytes = estimation.serialize();
      put_value(bytes, k_offset, k);
      check_rejected(bytes);
    }
  }

  SECTION("section size out of range") {
    for (float size: {0.0f, 2.0f, 14.0f, 1e12f, std::numeric_limits<float>::quiet_NaN()}) {
      auto bytes = estimation.serialize();
      put_value(bytes, estimation_compactor + section_size, size);
      check_rejected(bytes);
    }
  }

  SECTION("number of sections out of range") {
    for (uint8_t sections: {0, 65}) {
      auto bytes = estimation.serialize();
      put_value(bytes, estimation_compactor + num_sections, sections);
      check_rejected(bytes);
    }
    // in range, but too many for this section size and k
    auto bytes = estimation.serialize();
    put_value(bytes, estimation_compactor + section_size, 3.0f);
    put_value(bytes, estimation_compactor + num_sections, static_cast<uint8_t>(64));
    check_rejected(bytes);
  }

  SECTION("wrong lg_weight") {
    for (uint8_t weight: {1, 70}) {
      auto bytes = estimation.serialize();
      put_value(bytes, estimation_compactor + lg_weight, weight);
      check_rejected(bytes);
    }
    auto bytes = exact.serialize();
    put_value(bytes, exact_compactor + lg_weight, static_cast<uint8_t>(1));
    check_rejected(bytes);
    // the second compactor repeats the first one's lg_weight
    bytes = estimation.serialize();
    uint32_t count;
    std::memcpy(&count, bytes.data() + estimation_compactor + num_items, sizeof(count));
    const size_t second_compactor = estimation_compactor + items + count * sizeof(float);
    REQUIRE(bytes[second_compactor + lg_weight] == 1);
    put_value(bytes, second_compactor + lg_weight, static_cast<uint8_t>(0));
    check_rejected(bytes);
  }

  SECTION("no levels") {
    auto bytes = exact.serialize();
    bytes[num_levels_offset] = 0;
    check_rejected(bytes);
    bytes = raw.serialize();
    bytes[num_levels_offset] = 0;
    check_rejected(bytes);
  }

  SECTION("too many levels") {
    auto with_levels = [&](uint8_t levels) -> vector_bytes {
      auto bytes = estimation.serialize();
      std::vector<uint8_t> header(bytes.begin() + estimation_compactor, bytes.begin() + estimation_compactor + items);
      put_value(header, num_items, static_cast<uint32_t>(0));
      for (uint8_t h = bytes[num_levels_offset]; h < levels; ++h) {
        put_value(header, lg_weight, h);
        bytes.insert(bytes.end(), header.begin(), header.end());
      }
      bytes[num_levels_offset] = levels;
      return bytes;
    };
    const auto bytes = with_levels(64);
    REQUIRE(req_sketch<float>::deserialize(bytes.data(), bytes.size()).get_n() == estimation.get_n());
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    s.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    REQUIRE(req_sketch<float>::deserialize(s).get_n() == estimation.get_n());
    check_rejected(with_levels(65));
  }

  SECTION("no items") {
    auto bytes = exact.serialize();
    put_value(bytes, exact_compactor + num_items, static_cast<uint32_t>(0));
    check_rejected(bytes);
    bytes = raw.serialize();
    bytes[num_raw_items_offset] = 0;
    check_rejected(bytes);
  }

  SECTION("n is not the total weight") {
    const size_t n_offset = 8; // after the preamble, in estimation mode
    for (const int64_t delta: {-1, 1}) {
      CAPTURE(delta);
      auto bytes = estimation.serialize();
      put_value(bytes, n_offset, static_cast<uint64_t>(static_cast<int64_t>(estimation.get_n()) + delta));
      check_rejected(bytes);
    }
  }

  SECTION("more than one level with n at most MIN_K") {
    // serialize() writes a sketch with n <= MIN_K as raw items taken from level 0, so a sketch with
    // more than one level must have n > MIN_K. Build two-level images from the first two compactor
    // headers of a real sketch, with the given item counts on levels 0 and 1, so n is their total weight
    const auto source = estimation.serialize();
    auto two_levels = [&](uint32_t level_0_items, uint32_t level_1_items) {
      vector_bytes bytes(source.begin(), source.begin() + estimation_compactor);
      bytes[num_levels_offset] = 2;
      const size_t n_offset = 8; // after the preamble, in estimation mode
      put_value(bytes, n_offset, static_cast<uint64_t>(level_0_items) + 2 * level_1_items);
      size_t source_offset = estimation_compactor;
      float item = 1;
      for (uint8_t level = 0; level < 2; ++level) {
        vector_bytes header(source.begin() + source_offset, source.begin() + source_offset + items);
        uint32_t count;
        std::memcpy(&count, &header[num_items], sizeof(count));
        source_offset += items + count * sizeof(float);
        const uint32_t level_items = level == 0 ? level_0_items : level_1_items;
        put_value(header, lg_weight, level);
        put_value(header, num_items, level_items);
        bytes.insert(bytes.end(), header.begin(), header.end());
        for (uint32_t i = 0; i < level_items; ++i, ++item) {
          const auto* p = reinterpret_cast<const uint8_t*>(&item);
          bytes.insert(bytes.end(), p, p + sizeof(item));
        }
      }
      return bytes;
    };
    check_rejected(two_levels(1, 1)); // n = 3
    check_rejected(two_levels(2, 1)); // n = 4 = MIN_K
    check_rejected(two_levels(0, 2)); // n = 4, all of it above level 0

    // n = 5 is above MIN_K: accepted, and written back as compactors
    const auto bytes = two_levels(3, 1);
    auto sketch = req_sketch<float>::deserialize(bytes.data(), bytes.size());
    REQUIRE(sketch.get_n() == 5);
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    s.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    REQUIRE(req_sketch<float>::deserialize(s).get_n() == 5);
    const auto round_trip = sketch.serialize();
    REQUIRE(round_trip.size() == sketch.get_serialized_size_bytes());
    REQUIRE(req_sketch<float>::deserialize(round_trip.data(), round_trip.size()).get_n() == 5);
  }

  SECTION("empty compactors above level 63") {
    // append empty compactors up to level 65, so the weight check reaches levels whose weight can't be shifted
    auto bytes = estimation.serialize();
    const uint8_t levels = bytes[num_levels_offset];
    vector_bytes header(bytes.begin() + estimation_compactor, bytes.begin() + estimation_compactor + items);
    put_value(header, num_items, static_cast<uint32_t>(0));
    for (uint8_t level = levels; level < 66; ++level) {
      put_value(header, lg_weight, level);
      bytes.insert(bytes.end(), header.begin(), header.end());
    }
    bytes[num_levels_offset] = 66;
    const size_t n_offset = 8; // after the preamble, in estimation mode
    put_value(bytes, n_offset, estimation.get_n() + 1);
    check_rejected(bytes);
  }

  SECTION("compactor header beyond the input") {
    auto bytes = estimation.serialize();
    bytes.resize(estimation_compactor + 10);
    REQUIRE_THROWS_AS(req_sketch<float>::deserialize(bytes.data(), bytes.size()), std::out_of_range);
  }
}

using req_compactor_float = req_compactor<float, std::less<float>, std::allocator<float>>;

static req_compactor_float make_compactor_with_state(uint16_t k, uint64_t state, float section_size_raw,
    uint8_t num_sections) {
  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  const uint8_t lg_weight = 0;
  const uint16_t padding = 0;
  const uint32_t num_items = 0;
  s.write(reinterpret_cast<const char*>(&state), sizeof(state));
  s.write(reinterpret_cast<const char*>(&section_size_raw), sizeof(section_size_raw));
  s.write(reinterpret_cast<const char*>(&lg_weight), sizeof(lg_weight));
  s.write(reinterpret_cast<const char*>(&num_sections), sizeof(num_sections));
  s.write(reinterpret_cast<const char*>(&padding), sizeof(padding));
  s.write(reinterpret_cast<const char*>(&num_items), sizeof(num_items));
  return req_compactor_float::deserialize(s, serde<float>(), std::less<float>(), std::allocator<float>(), true, true,
      k, 0);
}

static req_compactor_float make_compactor_with_state(uint16_t k, uint64_t state) {
  return make_compactor_with_state(k, state, k, req_constants::INIT_NUM_SECTIONS); // the section size is not used by merge
}

TEST_CASE("req compactor: section growth stops at minimum section size", "[req_compactor]") {
  const uint16_t ks[] = {6, 12, 14};
  const uint32_t expected_nom_capacities[] = {48, 192, 192};
  for (size_t i = 0; i < 3; ++i) {
    req_compactor_float c(true, 0, ks[i], std::less<float>(), std::allocator<float>());
    for (uint8_t lg_state: {2, 5, 11, 23}) c.merge(make_compactor_with_state(ks[i], 1ULL << lg_state));
    INFO("k=" << ks[i]);
    CHECK(c.get_nom_capacity() == expected_nom_capacities[i]);
  }
}

TEST_CASE("req compactor: the number of sections stops at 48", "[req_compactor]") {
  // 48 sections of 256 is where k = 1024 gets after four doublings; with a state of 2^47 or more,
  // another doubling would give 96 sections, which deserialize rejects, and 1 << 95 after that
  req_compactor_float c = make_compactor_with_state(1024, 1ULL << 47, 256, 48);
  REQUIRE(c.get_nom_capacity() == 2 * 48 * 256);
  c.merge(make_compactor_with_state(1024, 0));
  REQUIRE(c.get_nom_capacity() == 2 * 48 * 256);
}

TEST_CASE("req sketch: merge into itself", "[req_sketch]") {
  for (bool hra: {true, false}) {
    for (int n: {2, 50, 1000}) {
      CAPTURE(hra, n);
      req_sketch<int> sketch(12, hra);
      for (int i = 0; i < n; ++i) sketch.update((i * 7919) % 10007); // level zero is not sorted
      req_sketch<int> expected(sketch);
      const req_sketch<int> copy(sketch);
      random_utils::rand.seed(1); random_utils::random_bit.seed(1);
      expected.merge(copy);
      const auto expected_bytes = expected.serialize();

      req_sketch<int> lvalue(sketch);
      random_utils::rand.seed(1); random_utils::random_bit.seed(1);
      lvalue.merge(lvalue);
      REQUIRE(lvalue.serialize() == expected_bytes);

      req_sketch<int> rvalue(sketch);
      random_utils::rand.seed(1); random_utils::random_bit.seed(1);
      rvalue.merge(std::move(rvalue));
      REQUIRE(rvalue.serialize() == expected_bytes);
    }
  }
  // level zero, unsorted before the merge, must be sorted after it
  req_sketch<int> sketch(12, true);
  sketch.update(5);
  sketch.update(1);
  sketch.merge(sketch);
  std::vector<int> items;
  for (const auto pair: sketch) items.push_back(pair.first);
  REQUIRE(items == std::vector<int>({1, 1, 5, 5}));
}

TEST_CASE("req sketch: update with an item of the sketch after deserialize", "[req_sketch]") {
  // after deserialize, level zero is full, so the update must not grow it before copying the item
  for (bool hra: {true, false}) {
    for (int n: {50, 1000}) {
      CAPTURE(hra, n);
      req_sketch<std::string> sketch(12, hra);
      for (int i = 0; i < n; ++i) sketch.update(std::string(64, 'a') + std::to_string(i));
      const auto bytes = sketch.serialize();
      auto copy = req_sketch<std::string>::deserialize(bytes.data(), bytes.size());
      const std::string expected = (*copy.begin()).first;
      auto count_expected = [&copy, &expected]() {
        int count = 0;
        for (const auto pair: copy) if (pair.first == expected) ++count;
        return count;
      };
      const int count_before = count_expected();
      copy.update((*copy.begin()).first);
      REQUIRE(copy.get_n() == static_cast<uint64_t>(n + 1));
      // the item added is a copy of the item, not of what growing left in its place
      REQUIRE(count_expected() == count_before + 1);
    }
  }
}

TEST_CASE("req sketch: n is capped at 2^63 - 1", "[req_sketch]") {
  const size_t n_offset = 8; // after the preamble, in estimation mode
  req_sketch<float> sketch(12);
  for (int i = 0; i < 1000; ++i) sketch.update(static_cast<float>(i));
  // an empty level zero and one item in each of levels 1 to 62: the total weight is 2^63 - 2
  const size_t num_levels_offset = 6;
  const size_t compactor_offset = 8 + 8 + 2 * sizeof(float); // after the preamble, n, min and max
  const size_t lg_weight_offset = 12; // in the compactor header
  const size_t num_items_offset = 16;
  const size_t header_size = 20;
  auto bytes = sketch.serialize();
  bytes.resize(compactor_offset + header_size);
  req_sketch<float>::vector_bytes compactor(bytes.begin() + compactor_offset, bytes.end());
  put_value(bytes, compactor_offset + num_items_offset, static_cast<uint32_t>(0));
  put_value(compactor, num_items_offset, static_cast<uint32_t>(1));
  compactor.resize(header_size + sizeof(float));
  put_value(compactor, header_size, 500.0f);
  for (uint8_t level = 1; level < 63; ++level) {
    put_value(compactor, lg_weight_offset, level);
    bytes.insert(bytes.end(), compactor.begin(), compactor.end());
  }
  bytes[num_levels_offset] = 63;
  put_value(bytes, n_offset, req_constants::MAX_N - 1);
  auto big = req_sketch<float>::deserialize(bytes.data(), bytes.size());
  REQUIRE(big.get_n() == req_constants::MAX_N - 1);

  SECTION("deserialize") {
    // level zero adds one to n for each item
    for (uint32_t num_items: {1, 2, 3}) {
      CAPTURE(num_items);
      const uint64_t n = req_constants::MAX_N - 1 + num_items;
      auto image = bytes;
      put_value(image, n_offset, n);
      put_value(image, compactor_offset + num_items_offset, num_items);
      req_sketch<float>::vector_bytes level_zero(num_items * sizeof(float));
      for (uint32_t i = 0; i < num_items; ++i) put_value(level_zero, i * sizeof(float), 500.0f);
      image.insert(image.begin() + compactor_offset + header_size, level_zero.begin(), level_zero.end());
      std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
      s.write(reinterpret_cast<const char*>(image.data()), image.size());
      if (n <= req_constants::MAX_N) {
        REQUIRE(req_sketch<float>::deserialize(image.data(), image.size()).get_n() == n);
        REQUIRE(req_sketch<float>::deserialize(s).get_n() == n);
      } else {
        REQUIRE_THROWS_AS(req_sketch<float>::deserialize(image.data(), image.size()), std::invalid_argument);
        REQUIRE_THROWS_AS(req_sketch<float>::deserialize(s), std::invalid_argument);
      }
    }
  }

  SECTION("update") {
    big.update(1.0f);
    REQUIRE(big.get_n() == req_constants::MAX_N);
    const auto before = big.serialize();
    REQUIRE_THROWS_AS(big.update(2.0f), std::overflow_error);
    REQUIRE(big.serialize() == before);
  }

  SECTION("merge") {
    const auto before = big.serialize();
    REQUIRE_THROWS_AS(big.merge(sketch), std::overflow_error);
    REQUIRE(big.serialize() == before);
    REQUIRE_THROWS_AS(sketch.merge(big), std::overflow_error);
    REQUIRE(sketch.get_n() == 1000);
  }
}

namespace {

// a comparator that can't be default-constructed: the sketch must use its own comparator everywhere
struct ordered_by {
  bool descending;
  explicit ordered_by(bool d): descending(d) {}
  bool operator()(int a, int b) const { return descending ? b < a : a < b; }
};

} // namespace

TEST_CASE("req sketch: compaction and merge use the sketch's comparator", "[req_sketch]") {
  req_sketch<int, ordered_by> sketch(12, true, ordered_by(true));
  req_sketch<int, ordered_by> other(12, true, ordered_by(true));
  for (int i = 0; i < 1000; ++i) {
    sketch.update(i);
    other.update(i + 1000);
  }
  sketch.merge(other);
  REQUIRE(sketch.get_n() == 2000);
  REQUIRE(sketch.is_estimation_mode());
  REQUIRE(sketch.get_min_item() == 1999); // first in descending order
  REQUIRE(sketch.get_max_item() == 0);
  // the converting constructor checks that the sorted levels are sorted by the comparator
  const req_sketch<int, ordered_by> copy(sketch, ordered_by(true));
  REQUIRE(copy.get_n() == 2000);
  REQUIRE(sketch.get_rank(1000) == Approx(0.5).margin(0.05));
  // split points are checked with the sketch's comparator: descending here
  const int split_points[] = {1500, 500};
  const auto cdf = sketch.get_CDF(split_points, 2);
  REQUIRE(cdf.size() == 3);
  REQUIRE(cdf[0] == Approx(0.25).margin(0.05));
  REQUIRE(cdf[1] == Approx(0.75).margin(0.05));
  const auto pmf = sketch.get_PMF(split_points, 2);
  REQUIRE(pmf[1] == Approx(0.5).margin(0.05));
  const int ascending[] = {500, 1500};
  REQUIRE_THROWS_AS(sketch.get_CDF(ascending, 2), std::invalid_argument);
}

TEST_CASE("req sketch: reset", "[req_sketch]") {
  for (const bool hra: {false, true}) {
    req_sketch<std::string> strings(12, hra);
    for (int i = 0; i < 1000; ++i) strings.update("a string that needs its own storage " + std::to_string(i));
    strings.reset();
    REQUIRE(strings.is_empty());

    req_sketch<float> expected(20, hra);
    req_sketch<float> sketch(20, hra);
    sketch.reset(); // no effect on an empty sketch
    REQUIRE(sketch.is_empty());
    for (int i = 0; i < 10000; ++i) sketch.update(static_cast<float>(i));
    REQUIRE(sketch.is_estimation_mode());
    REQUIRE(sketch.get_quantile(1) == 9999); // this caches the sorted view
    sketch.reset();
    REQUIRE(sketch.is_empty());
    REQUIRE(sketch.is_HRA() == hra);
    REQUIRE(sketch.get_k() == 20);
    REQUIRE(sketch.get_n() == 0);
    REQUIRE(sketch.get_num_retained() == 0);
    REQUIRE_FALSE(sketch.is_estimation_mode());
    REQUIRE_THROWS_AS(sketch.get_min_item(), std::runtime_error);
    REQUIRE_THROWS_AS(sketch.get_quantile(0.5), std::runtime_error);
    for (int i = 0; i < 50; ++i) {
      sketch.update(static_cast<float>(i));
      expected.update(static_cast<float>(i));
    }
    REQUIRE(sketch.serialize() == expected.serialize());
    REQUIRE(sketch.get_quantile(1) == 49); // this sorts the items
  }
}

TEST_CASE("req sketch: quantile bounds", "[req_sketch]") {
  const int n = 100000;
  for (const bool hra: {false, true}) {
    req_sketch<float> sketch(12, hra);
    REQUIRE_THROWS_AS(sketch.get_quantile_lower_bound(0.5, 2), std::runtime_error); // empty
    REQUIRE_THROWS_AS(sketch.get_quantile_upper_bound(0.5, 2), std::runtime_error);
    for (int i = 1; i <= n; ++i) sketch.update(static_cast<float>(i));
    for (uint8_t num_std_dev = 1; num_std_dev <= 3; ++num_std_dev) {
      for (int i = 0; i <= 100; ++i) {
        const double rank = i / 100.0;
        const double lb = std::max(0.0, sketch.get_rank_lower_bound(rank, num_std_dev));
        const double ub = std::min(1.0, sketch.get_rank_upper_bound(rank, num_std_dev));
        REQUIRE(sketch.get_quantile_lower_bound(rank, num_std_dev) == sketch.get_quantile(lb));
        REQUIRE(sketch.get_quantile_upper_bound(rank, num_std_dev) == sketch.get_quantile(ub));
        REQUIRE(sketch.get_quantile_lower_bound(rank, num_std_dev) <= sketch.get_quantile(rank));
        REQUIRE(sketch.get_quantile(rank) <= sketch.get_quantile_upper_bound(rank, num_std_dev));
      }
      REQUIRE(sketch.get_quantile_lower_bound(0.5, num_std_dev) < sketch.get_quantile_upper_bound(0.5, num_std_dev));
    }
    for (const double rank: {-0.001, 1.001, std::numeric_limits<double>::quiet_NaN()}) {
      REQUIRE_THROWS_AS(sketch.get_quantile_lower_bound(rank, 2), std::invalid_argument);
      REQUIRE_THROWS_AS(sketch.get_quantile_upper_bound(rank, 2), std::invalid_argument);
    }
  }
}

TEST_CASE("req sketch: get_quantile rejects a rank outside [0, 1]", "[req_sketch]") {
  req_sketch<float> sketch(12);
  sketch.update(1.0f); // has to be non-empty to reach the check
  REQUIRE_THROWS_AS(sketch.get_quantile(-0.5), std::invalid_argument);
  REQUIRE_THROWS_AS(sketch.get_quantile(1.5), std::invalid_argument);
  REQUIRE_THROWS_AS(sketch.get_quantile(std::numeric_limits<double>::quiet_NaN()), std::invalid_argument);
  REQUIRE(sketch.get_quantile(0) == 1.0f);
  REQUIRE(sketch.get_quantile(1) == 1.0f);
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

TEST_CASE("req sketch: exact min and max at ranks 0 and 1", "[req_sketch]") {
  const bool hra = GENERATE(false, true);
  CAPTURE(hra);
  const int n = 5000;
  int num_min_dropped = 0;
  int num_max_dropped = 0;
  for (const bool ascending: {false, true}) {
    CAPTURE(ascending);
    req_sketch<float> sketch(4, hra);
    for (int i = 0; i < n; ++i) sketch.update(static_cast<float>(ascending ? i : n - 1 - i));
    check_exact_min_max(sketch, n, num_min_dropped, num_max_dropped);

    const auto bytes = sketch.serialize();
    auto image = req_sketch<float>::deserialize(bytes.data(), bytes.size());
    check_exact_min_max(image, n, num_min_dropped, num_max_dropped);

    // merge the other half of a stream of 2n values
    req_sketch<float> other(4, hra);
    for (int i = 0; i < n; ++i) other.update(static_cast<float>(ascending ? n + i : 2 * n - 1 - i));
    image.merge(other);
    check_exact_min_max(image, 2 * n, num_min_dropped, num_max_dropped);
  }
  // high rank accuracy keeps the max, and low rank accuracy the min
  REQUIRE((hra ? num_min_dropped : num_max_dropped) > 0);
}

TEST_CASE("req sketch: exact min and max at ranks 0 and 1, strings", "[req_sketch]") {
  const bool hra = GENERATE(false, true);
  CAPTURE(hra);
  int num_dropped = 0;
  for (int t = 0; t < 100; ++t) {
    req_sketch<std::string> sketch(4, hra);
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

TEST_CASE("req sketch: sorted view of an empty sketch is empty", "[req_sketch]") {
  REQUIRE(req_sketch<float>(12).get_sorted_view().size() == 0);
}

TEST_CASE("req sketch: postfix increment of an iterator", "[req_sketch]") {
  const int n = GENERATE(1, 10, 1000); // exact and estimation mode
  req_sketch<float> sketch(4);
  req_sketch<std::string> string_sketch(4);
  for (int i = 0; i < n; ++i) {
    sketch.update(static_cast<float>(i));
    string_sketch.update("a string that is too long to be stored inline " + std::to_string(i));
  }
  check_postfix_increment(sketch.begin(), sketch.end(), sketch.get_num_retained());
  check_postfix_increment(string_sketch.begin(), string_sketch.end(), string_sketch.get_num_retained());
}

} /* namespace datasketches */
