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
#include <cmath>
#include <sstream>
#include <fstream>

#include <quantiles_sketch.hpp>
#include <serde.hpp>
#include <test_allocator.hpp>

namespace datasketches {

#ifdef TEST_BINARY_INPUT_PATH
static std::string testBinaryInputPath = TEST_BINARY_INPUT_PATH;
#else
static std::string testBinaryInputPath = "test/";
#endif

// these tests are for compatibility with old versions of Java's
// Quantiles sketch, which is only for doubles.
// 
// typical usage would be just quantiles_sketch<double>, but here we use test_allocator
using quantiles_double_sketch = quantiles_sketch<double, std::less<double>, test_allocator<double>>;

static void quantiles_decode_and_check(uint16_t k, uint64_t n, const std::string& version,
                                       double expected_median) {
  const double median_rank = 0.5;

  std::ostringstream filestr;
  filestr << "Qk" << k << "_n" << n << "_v" << version << ".sk";
  // as stream
  std::ifstream is;
  is.exceptions(std::ios::failbit | std::ios::badbit);
  std::string filename = testBinaryInputPath + filestr.str();

  is.open(filename, std::ios::binary);
  auto sketch_stream = quantiles_double_sketch::deserialize(is, serde<double>(), std::less<double>(), 0);
  is.close();
  REQUIRE(sketch_stream.get_quantile(median_rank) == expected_median);

  // as bytes
  std::ifstream infile(filename, std::ios::binary);
  std::vector<char> bytes(
    (std::istreambuf_iterator<char>(infile)),
    (std::istreambuf_iterator<char>()));
  infile.close();
  auto sketch_bytes = quantiles_double_sketch::deserialize(bytes.data(), bytes.size(), serde<double>(),
      std::less<double>(), 0);
  REQUIRE(sketch_bytes.get_quantile(median_rank) == expected_median);
}

TEST_CASE("quantiles compatibility", "[quantiles_compatibility]") {

  // setup
  test_allocator_total_bytes = 0;

  SECTION("Qk128_n50_v0.3.0.sk") {
    // file: Qk128_n50_v0.3.0.sk
    // median: 25
    quantiles_decode_and_check(128, 50, "0.3.0", 25);
  }

  SECTION("Qk128_n1000_v0.3.0.sk") {
    // file: Qk128_n1000_v0.3.0.sk
    // median: ~500
    quantiles_decode_and_check(128, 1000, "0.3.0", 497);
  }

  SECTION("Qk128_n50_v0.6.0.sk") {
    // file: Qk128_n50_v0.6.0.sk
    // median: 25
    quantiles_decode_and_check(128, 50, "0.6.0", 25);
  }

  SECTION("Qk128_n1000_v0.6.0.sk") {
    // file: Qk128_n1000_v0.6.0.sk
    // median: ~500
    quantiles_decode_and_check(128, 1000, "0.6.0", 497);
  }

  SECTION("Qk128_n50_v0.8.0.sk") {
    // file: Qk128_n50_v0.8.0.sk
    // median: 25
    quantiles_decode_and_check(128, 50, "0.8.0", 25);
  }

  SECTION("Qk128_n1000_v0.8.0.sk") {
    // file: Qk128_n1000_v0.8.0.sk
    // median: ~500
    quantiles_decode_and_check(128, 1000, "0.8.0", 497);
  }

  SECTION("Qk128_n50_v0.8.3.sk") {
    // file: Qk128_n50_v0.8.3.sk
    // median: 25
    quantiles_decode_and_check(128, 50, "0.8.3", 25);
  }

  SECTION("Qk128_n1000_v0.8.3.sk") {
    // file: Qk128_n1000_v0.8.3.sk
    // median: ~500
    quantiles_decode_and_check(128, 1000, "0.8.3", 497);
  }

  // cleanup
  if (test_allocator_total_bytes != 0) {
    REQUIRE(test_allocator_total_bytes == 0);
  }

}

TEST_CASE("quantiles Java non-compact padding", "[quantiles_compatibility]") {
  using sketch = quantiles_sketch<double>;
  sketch source(8);
  auto image = [&](unsigned n) {
    for (unsigned i = 0; i < n; ++i) source.update(42.0);
    auto bytes = source.serialize();
    bytes[3] &= ~8; // clear the compact flag
    return bytes;
  };

  SECTION("an empty level still occupies k slots") {
    auto bytes = image(32); // bit pattern 10: only level 1 has retained items
    // After the header, n, min and max, insert the base buffer and level 0.
    bytes.insert(bytes.begin() + 32, (16 + 8) * sizeof(double), 0);
    std::istringstream is(std::string(bytes.begin(), bytes.end()));
    CHECK(sketch::deserialize(is).get_quantile(0.5) == 42);
    CHECK(is.peek() == std::char_traits<char>::eof());
    CHECK(sketch::deserialize(bytes.data(), bytes.size()).get_quantile(0.5) == 42);
  }

  SECTION("exact mode consumes the entire base buffer and no more") {
    const unsigned n = GENERATE(1u, 5u, 9u);
    const unsigned capacity = n == 1 ? 4 : n == 5 ? 8 : 16;
    auto bytes = image(n);
    bytes.resize(32 + capacity * sizeof(double));
    std::istringstream is(std::string(bytes.begin(), bytes.end()) + "!");
    CHECK(sketch::deserialize(is).get_n() == n);
    CHECK(is.peek() == '!');
    bytes.pop_back();
    std::istringstream truncated(std::string(bytes.begin(), bytes.end()));
    CHECK_THROWS_AS(sketch::deserialize(truncated), std::runtime_error);
    CHECK_THROWS_AS(sketch::deserialize(bytes.data(), bytes.size()), std::out_of_range);
  }

  SECTION("the Java updatable layout is only for doubles") {
    auto bytes = image(4);
    std::istringstream is(std::string(bytes.begin(), bytes.end()));
    CHECK_THROWS_AS(quantiles_sketch<int64_t>::deserialize(is), std::invalid_argument);
    CHECK_THROWS_AS(quantiles_sketch<int64_t>::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
  }

  SECTION("serial version 1 is never compact, so it is only for doubles too") {
    auto bytes = image(4);
    bytes[0] = 5; // preamble longs
    bytes[1] = 1; // serial version
    bytes.insert(bytes.begin() + 32, sizeof(uint64_t), 0); // the buffer size, not used
    const std::string str(bytes.begin(), bytes.end());
    std::istringstream is(str);
    CHECK(sketch::deserialize(is).get_n() == 4);
    CHECK(sketch::deserialize(bytes.data(), bytes.size()).get_n() == 4);
    std::istringstream is2(str);
    CHECK_THROWS_AS(quantiles_sketch<int64_t>::deserialize(is2), std::invalid_argument);
    CHECK_THROWS_AS(quantiles_sketch<int64_t>::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
  }

  SECTION("serial version 2 is always compact, so it is not only for doubles") {
    auto bytes = image(4);
    bytes[1] = 2; // serial version
    std::istringstream is(std::string(bytes.begin(), bytes.end()));
    CHECK(quantiles_sketch<int64_t>::deserialize(is).get_n() == 4);
    CHECK(quantiles_sketch<int64_t>::deserialize(bytes.data(), bytes.size()).get_n() == 4);
  }
}

} /* namespace datasketches */
