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

#include <istream>
#include <fstream>
#include <sstream>
#include <vector>
#include <stdexcept>
#include <algorithm>
#include <cstring>
#include <limits>

#include <catch2/catch.hpp>
#include <theta_sketch.hpp>
#include "stream_count_check.hpp"

namespace datasketches {

#ifdef TEST_BINARY_INPUT_PATH
const std::string inputPath = TEST_BINARY_INPUT_PATH;
#else
const std::string inputPath = "test/";
#endif

TEST_CASE("theta sketch: empty", "[theta_sketch]") {
  update_theta_sketch update_sketch = update_theta_sketch::builder().build();
  REQUIRE(update_sketch.is_empty());
  REQUIRE_FALSE(update_sketch.is_estimation_mode());
  REQUIRE(update_sketch.get_theta() == 1.0);
  REQUIRE(update_sketch.get_estimate() == 0.0);
  REQUIRE(update_sketch.get_lower_bound(1) == 0.0);
  REQUIRE(update_sketch.get_upper_bound(1) == 0.0);
  REQUIRE(update_sketch.is_ordered());

  compact_theta_sketch compact_sketch = update_sketch.compact();
  REQUIRE(compact_sketch.is_empty());
  REQUIRE_FALSE(compact_sketch.is_estimation_mode());
  REQUIRE(compact_sketch.get_theta() == 1.0);
  REQUIRE(compact_sketch.get_estimate() == 0.0);
  REQUIRE(compact_sketch.get_lower_bound(1) == 0.0);
  REQUIRE(compact_sketch.get_upper_bound(1) == 0.0);
  REQUIRE(compact_sketch.is_ordered());

  // empty is forced to be ordered
  REQUIRE(update_sketch.compact(false).is_ordered());
}

TEST_CASE("theta sketch: min lg_k", "[theta_sketch]") {
  // lg_k = 4 (nominal 16) is the smallest allowed nominal size, matching Java's
  // ThetaUtil.MIN_LG_NOM_LONGS. Anything below it must throw.
  REQUIRE(theta_constants::MIN_LG_K == 4);
  REQUIRE_THROWS_AS(update_theta_sketch::builder().set_lg_k(theta_constants::MIN_LG_K - 1),
      std::invalid_argument);
  update_theta_sketch min_sketch = update_theta_sketch::builder().set_lg_k(theta_constants::MIN_LG_K).build();
  REQUIRE(min_sketch.get_lg_k() == theta_constants::MIN_LG_K);

  // update well past the nominal size to force estimation mode and exercise the rebuild path,
  // tracking the peak number of retained entries seen between rebuilds.
  const int n = 10000;
  uint32_t max_retained = 0;
  for (int i = 0; i < n; ++i) {
    min_sketch.update(i);
    max_retained = std::max(max_retained, min_sketch.get_num_retained());
  }
  REQUIRE(min_sketch.is_estimation_mode());
  REQUIRE(min_sketch.get_theta() < 1.0);

  // The internal hash table is floored at MIN_LG_ARR (5, i.e. 32 slots), one lg above the
  // nominal size. This is exactly what MIN_LG_ARR guarantees: between rebuilds the sketch holds
  // more than the nominal 2^MIN_LG_K (16) entries, but never more than the 2^MIN_LG_ARR (32)
  // slots of the table. Were the table sized to the nominal 16, it could not retain more than 16.
  REQUIRE(max_retained > (1 << theta_constants::MIN_LG_K));
  REQUIRE(max_retained <= (1 << theta_constants::MIN_LG_ARR));

  // the true count is bracketed by the 2-standard-deviation confidence bounds
  REQUIRE(min_sketch.get_lower_bound(2) <= n);
  REQUIRE(min_sketch.get_upper_bound(2) >= n);

  // trimming reduces the sketch to exactly the nominal number of entries (2^4 = 16)
  min_sketch.trim();
  REQUIRE(min_sketch.get_num_retained() == (1 << theta_constants::MIN_LG_K));

  // a compacted min-size sketch round trips through serialization
  auto bytes = min_sketch.compact().serialize();
  compact_theta_sketch deserialized = compact_theta_sketch::deserialize(bytes.data(), bytes.size());
  REQUIRE(deserialized.get_num_retained() == min_sketch.get_num_retained());
  REQUIRE(deserialized.get_estimate() == min_sketch.get_estimate());
}

TEST_CASE("theta sketch: non empty no retained keys", "[theta_sketch]") {
  update_theta_sketch update_sketch = update_theta_sketch::builder().set_p(0.001f).build();
  update_sketch.update(1);
  //std::cerr << update_sketch.to_string();
  REQUIRE(update_sketch.get_num_retained() == 0);
  REQUIRE_FALSE(update_sketch.is_empty());
  REQUIRE(update_sketch.is_estimation_mode());
  REQUIRE(update_sketch.get_estimate() == 0.0);
  REQUIRE(update_sketch.get_lower_bound(1) == 0.0);
  REQUIRE(update_sketch.get_upper_bound(1) > 0);

  compact_theta_sketch compact_sketch = update_sketch.compact();
  REQUIRE(compact_sketch.get_num_retained() == 0);
  REQUIRE_FALSE(compact_sketch.is_empty());
  REQUIRE(compact_sketch.is_estimation_mode());
  REQUIRE(compact_sketch.get_estimate() == 0.0);
  REQUIRE(compact_sketch.get_lower_bound(1) == 0.0);
  REQUIRE(compact_sketch.get_upper_bound(1) > 0);

  update_sketch.reset();
  REQUIRE(update_sketch.is_empty());
  REQUIRE_FALSE(update_sketch.is_estimation_mode());
  REQUIRE(update_sketch.get_theta() == 1.0);
  REQUIRE(update_sketch.get_estimate() == 0.0);
  REQUIRE(update_sketch.get_lower_bound(1) == 0.0);
  REQUIRE(update_sketch.get_upper_bound(1) == 0.0);
}

TEST_CASE("theta sketch: single item", "[theta_sketch]") {
  update_theta_sketch update_sketch = update_theta_sketch::builder().build();
  update_sketch.update(1);
  REQUIRE_FALSE(update_sketch.is_empty());
  REQUIRE_FALSE(update_sketch.is_estimation_mode());
  REQUIRE(update_sketch.get_theta() == 1.0);
  REQUIRE(update_sketch.get_estimate() == 1.0);
  REQUIRE(update_sketch.get_lower_bound(1) == 1.0);
  REQUIRE(update_sketch.get_upper_bound(1) == 1.0);
  REQUIRE(update_sketch.is_ordered()); // one item is ordered

  compact_theta_sketch compact_sketch = update_sketch.compact();
  REQUIRE_FALSE(compact_sketch.is_empty());
  REQUIRE_FALSE(compact_sketch.is_estimation_mode());
  REQUIRE(compact_sketch.get_theta() == 1.0);
  REQUIRE(compact_sketch.get_estimate() == 1.0);
  REQUIRE(compact_sketch.get_lower_bound(1) == 1.0);
  REQUIRE(compact_sketch.get_upper_bound(1) == 1.0);
  REQUIRE(compact_sketch.is_ordered());

  // single item is forced to be ordered
  REQUIRE(update_sketch.compact(false).is_ordered());
}

// Java writes exactly these images (EmptyCompactSketch.EMPTY_COMPACT_SKETCH_ARR and SingleItemSketch),
// and the cross-language tests compare the two languages byte for byte.
// An empty sketch carries no hashes, so its seed hash bytes are zero; a single item keeps its seed hash.
static std::vector<uint8_t> serialized_bytes(const compact_theta_sketch& sketch) {
  auto bytes = sketch.serialize();
  return std::vector<uint8_t>(bytes.begin(), bytes.end());
}

static std::vector<uint8_t> serialized_stream(const compact_theta_sketch& sketch) {
  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  sketch.serialize(s);
  const std::string str = s.str();
  return std::vector<uint8_t>(str.begin(), str.end());
}

static std::vector<uint8_t> serialized_compressed(const compact_theta_sketch& sketch) {
  auto bytes = sketch.serialize_compressed();
  return std::vector<uint8_t>(bytes.begin(), bytes.end());
}

TEST_CASE("theta sketch: empty serialized image", "[theta_sketch]") {
  const uint64_t seed = 12345; // not the default, to prove the seed hash is not written
  auto sketch = update_theta_sketch::builder().set_seed(seed).build().compact();
  const std::vector<uint8_t> expected = {1, 3, 3, 0, 0, 0x1E, 0, 0};
  REQUIRE(serialized_bytes(sketch) == expected);
  REQUIRE(serialized_stream(sketch) == expected);
  REQUIRE(serialized_compressed(sketch) == expected); // no compressed form of an empty sketch
}

TEST_CASE("theta sketch: single item serialized image", "[theta_sketch]") {
  const uint64_t seed = 12345;
  const uint16_t seed_hash = compute_seed_hash(seed);
  update_theta_sketch update_sketch = update_theta_sketch::builder().set_seed(seed).build();
  update_sketch.update(1);
  auto sketch = update_sketch.compact();
  const uint64_t hash = *sketch.begin();

  // flags: single item | ordered | compact | read-only, then seed hash and the one hash, little-endian
  std::vector<uint8_t> expected = {1, 3, 3, 0, 0, 0x3A,
      static_cast<uint8_t>(seed_hash), static_cast<uint8_t>(seed_hash >> 8)};
  for (unsigned i = 0; i < 8; ++i) expected.push_back(static_cast<uint8_t>(hash >> (i * 8)));
  REQUIRE(serialized_bytes(sketch) == expected);
  REQUIRE(serialized_stream(sketch) == expected);
  REQUIRE(serialized_compressed(sketch) == expected); // no compressed form of a single item

  // the single item flag is informational: the reader does not depend on it
  auto deserialized = compact_theta_sketch::deserialize(expected.data(), expected.size(), seed);
  REQUIRE(deserialized.get_num_retained() == 1);
  REQUIRE(*deserialized.begin() == hash);
  expected[5] = 0x1A; // as written before this flag existed
  deserialized = compact_theta_sketch::deserialize(expected.data(), expected.size(), seed);
  REQUIRE(deserialized.get_num_retained() == 1);
  REQUIRE(*deserialized.begin() == hash);
}

TEST_CASE("theta sketch: one entry in estimation mode is not a single item", "[theta_sketch]") {
  update_theta_sketch update_sketch = update_theta_sketch::builder().set_p(0.5f).build();
  for (uint64_t i = 0; update_sketch.get_num_retained() < 1; ++i) update_sketch.update(i);
  auto sketch = update_sketch.compact();
  REQUIRE(sketch.get_num_retained() == 1);
  REQUIRE(sketch.is_estimation_mode());
  const auto bytes = serialized_bytes(sketch);
  REQUIRE(bytes[0] == 3); // theta is present, so this is the 3-long preamble
  REQUIRE(bytes[5] == 0x1A); // ordered | compact | read-only, no single item flag
}

TEST_CASE("theta sketch: compact with trim, all four cases", "[theta_sketch]") {
  update_theta_sketch update_sketch = update_theta_sketch::builder().build();
  for (int i = 0; i < 8000; i++) update_sketch.update(i);
  const uint32_t k = 1 << theta_constants::DEFAULT_LG_K;
  // an update sketch retains more than k between rebuilds, so trimming has work to do
  REQUIRE(update_sketch.get_num_retained() > k);
  const uint32_t retained_before = update_sketch.get_num_retained();
  const uint64_t theta_before = update_sketch.get_theta64();

  // the trimmed result is what trim() + compact() would produce
  update_theta_sketch trimmed = update_sketch;
  trimmed.trim();
  compact_theta_sketch expected = trimmed.compact(true);
  const std::vector<uint64_t> expected_entries(expected.begin(), expected.end());

  // case 1: ordered, not trimmed (the default) keeps every retained entry
  compact_theta_sketch c1 = update_sketch.compact(true, false);
  REQUIRE(c1.is_ordered());
  REQUIRE(c1.get_num_retained() == retained_before);
  REQUIRE(c1.get_theta64() == theta_before);
  REQUIRE(std::is_sorted(c1.begin(), c1.end()));

  // case 2: unordered, not trimmed
  compact_theta_sketch c2 = update_sketch.compact(false, false);
  REQUIRE_FALSE(c2.is_ordered());
  REQUIRE(c2.get_num_retained() == retained_before);
  REQUIRE(c2.get_theta64() == theta_before);

  // case 3: ordered and trimmed
  compact_theta_sketch c3 = update_sketch.compact(true, true);
  REQUIRE(c3.is_ordered());
  REQUIRE(c3.get_num_retained() == k);
  REQUIRE(c3.get_theta64() < theta_before); // new theta is the k-th smallest hash
  REQUIRE(c3.get_theta64() == expected.get_theta64());
  REQUIRE(std::is_sorted(c3.begin(), c3.end()));
  REQUIRE(std::vector<uint64_t>(c3.begin(), c3.end()) == expected_entries);
  // every retained hash is strictly below the new theta
  for (auto h: c3) REQUIRE(h < c3.get_theta64());

  // case 4: unordered and trimmed: same set and theta, no sort
  compact_theta_sketch c4 = update_sketch.compact(false, true);
  REQUIRE_FALSE(c4.is_ordered());
  REQUIRE(c4.get_num_retained() == k);
  REQUIRE(c4.get_theta64() == expected.get_theta64());
  std::vector<uint64_t> c4_entries(c4.begin(), c4.end());
  std::sort(c4_entries.begin(), c4_entries.end());
  REQUIRE(c4_entries == expected_entries);

  // the source sketch must be untouched by any of the four
  REQUIRE(update_sketch.get_num_retained() == retained_before);
  REQUIRE(update_sketch.get_theta64() == theta_before);
}

TEST_CASE("theta sketch: compact with trim widens the bounds in estimation mode", "[theta_sketch]") {
  // trimming is lossy even when the source is already estimating: it discards
  // retained entries, and the relative error scales with 1 / sqrt(retained)
  const uint32_t k = 1 << theta_constants::DEFAULT_LG_K;
  update_theta_sketch sketch = update_theta_sketch::builder().build();
  for (int i = 0; i < 40000; i++) sketch.update(i);
  REQUIRE(sketch.is_estimation_mode());
  REQUIRE(sketch.get_num_retained() > k);

  compact_theta_sketch plain = sketch.compact(true, false);
  compact_theta_sketch trimmed = sketch.compact(true, true);
  REQUIRE(trimmed.get_num_retained() == k);
  REQUIRE(plain.get_num_retained() > trimmed.get_num_retained());

  // fewer retained entries -> strictly wider confidence interval
  const double plain_width = plain.get_upper_bound(2) - plain.get_lower_bound(2);
  const double trimmed_width = trimmed.get_upper_bound(2) - trimmed.get_lower_bound(2);
  REQUIRE(trimmed_width > plain_width);
}

TEST_CASE("theta sketch: compact with trim converts exact mode to estimation", "[theta_sketch]") {
  // an update sketch can retain far more than k entries while still in exact mode:
  // nothing has been evicted yet, so theta is still 1.0 and the count is exact
  const uint32_t k = 1 << theta_constants::DEFAULT_LG_K;
  update_theta_sketch sketch = update_theta_sketch::builder().build();
  const int n = 5000;
  for (int i = 0; i < n; i++) sketch.update(i);
  REQUIRE(sketch.get_num_retained() > k);
  REQUIRE_FALSE(sketch.is_estimation_mode());
  REQUIRE(sketch.get_theta() == 1.0);

  // not trimming keeps every entry and the exact count
  compact_theta_sketch exact = sketch.compact(true, false);
  REQUIRE_FALSE(exact.is_estimation_mode());
  REQUIRE(exact.get_num_retained() == static_cast<uint32_t>(n));
  REQUIRE(exact.get_estimate() == Approx(n));

  // trimming is lossy: it discards real data, lowers theta below 1.0 and the
  // result is an estimate carrying error where the source held an exact count
  compact_theta_sketch trimmed = sketch.compact(true, true);
  REQUIRE(trimmed.is_estimation_mode());
  REQUIRE(trimmed.get_num_retained() == k);
  REQUIRE(trimmed.get_theta() < 1.0);
  REQUIRE(trimmed.get_estimate() != Approx(n));
  // the estimate is still sound: n must lie inside the 3-sigma bounds
  REQUIRE(trimmed.get_lower_bound(3) <= n);
  REQUIRE(trimmed.get_upper_bound(3) >= n);
}

TEST_CASE("theta sketch: compact with trim, empty and below k", "[theta_sketch]") {
  // empty: trimming changes nothing
  update_theta_sketch empty_sketch = update_theta_sketch::builder().build();
  compact_theta_sketch empty_result = empty_sketch.compact(true, true);
  REQUIRE(empty_result.is_empty());
  REQUIRE(empty_result.get_num_retained() == 0);
  REQUIRE(empty_result.is_ordered());

  // below k: nothing to trim, theta and entries are preserved
  update_theta_sketch small = update_theta_sketch::builder().build();
  for (int i = 0; i < 100; i++) small.update(i);
  REQUIRE_FALSE(small.is_estimation_mode());

  compact_theta_sketch small_result = small.compact(true, true);
  REQUIRE_FALSE(small_result.is_estimation_mode());
  REQUIRE(small_result.get_num_retained() == 100);
  REQUIRE(small_result.get_theta64() == small.get_theta64());
  REQUIRE(small_result.get_estimate() == Approx(100.0));
  REQUIRE(std::is_sorted(small_result.begin(), small_result.end()));
  REQUIRE_FALSE(small.compact(false, true).is_ordered());
}

TEST_CASE("theta sketch: resize exact", "[theta_sketch]") {
  update_theta_sketch update_sketch = update_theta_sketch::builder().build();
  for (int i = 0; i < 2000; i++) update_sketch.update(i);
  REQUIRE_FALSE(update_sketch.is_empty());
  REQUIRE_FALSE(update_sketch.is_estimation_mode());
  REQUIRE(update_sketch.get_theta() == 1.0);
  REQUIRE(update_sketch.get_estimate() == 2000.0);
  REQUIRE(update_sketch.get_lower_bound(1) == 2000.0);
  REQUIRE(update_sketch.get_upper_bound(1) == 2000.0);
  REQUIRE_FALSE(update_sketch.is_ordered());

  compact_theta_sketch compact_sketch = update_sketch.compact();
  REQUIRE_FALSE(compact_sketch.is_empty());
  REQUIRE_FALSE(compact_sketch.is_estimation_mode());
  REQUIRE(compact_sketch.get_theta() == 1.0);
  REQUIRE(compact_sketch.get_estimate() == 2000.0);
  REQUIRE(compact_sketch.get_lower_bound(1) == 2000.0);
  REQUIRE(compact_sketch.get_upper_bound(1) == 2000.0);
  REQUIRE(compact_sketch.is_ordered());

  update_sketch.reset();
  REQUIRE(update_sketch.is_empty());
  REQUIRE_FALSE(update_sketch.is_estimation_mode());
  REQUIRE(update_sketch.get_theta() == 1.0);
  REQUIRE(update_sketch.get_estimate() == 0.0);
  REQUIRE(update_sketch.get_lower_bound(1) == 0.0);
  REQUIRE(update_sketch.get_upper_bound(1) == 0.0);
  REQUIRE(update_sketch.is_ordered());

}

TEST_CASE("theta sketch: estimation", "[theta_sketch]") {
  update_theta_sketch update_sketch = update_theta_sketch::builder().set_resize_factor(update_theta_sketch::resize_factor::X1).build();
  const int n = 8000;
  for (int i = 0; i < n; i++) update_sketch.update(i);
  //std::cerr << update_sketch.to_string();
  REQUIRE_FALSE(update_sketch.is_empty());
  REQUIRE(update_sketch.is_estimation_mode());
  REQUIRE(update_sketch.get_theta() < 1.0);
  REQUIRE(update_sketch.get_estimate() == Approx((double) n).margin(n * 0.01));
  REQUIRE(update_sketch.get_lower_bound(1) < n);
  REQUIRE(update_sketch.get_upper_bound(1) > n);

  const uint32_t k = 1 << theta_constants::DEFAULT_LG_K;
  REQUIRE(update_sketch.get_num_retained() >= k);
  update_sketch.trim();
  REQUIRE(update_sketch.get_num_retained() == k);

  compact_theta_sketch compact_sketch = update_sketch.compact();
  REQUIRE_FALSE(compact_sketch.is_empty());
  REQUIRE(compact_sketch.is_ordered());
  REQUIRE(compact_sketch.is_estimation_mode());
  REQUIRE(compact_sketch.get_theta() < 1.0);
  REQUIRE(compact_sketch.get_estimate() == Approx((double) n).margin(n * 0.01));
  REQUIRE(compact_sketch.get_lower_bound(1) < n);
  REQUIRE(compact_sketch.get_upper_bound(1) > n);
}

TEST_CASE("theta sketch: deserialize compact v1 empty from java", "[theta_sketch]") {
  std::ifstream is;
  is.exceptions(std::ios::failbit | std::ios::badbit);
  is.open(inputPath + "theta_compact_empty_from_java_v1.sk", std::ios::binary);
  auto sketch = compact_theta_sketch::deserialize(is);
  REQUIRE(sketch.is_empty());
  REQUIRE_FALSE(sketch.is_estimation_mode());
  REQUIRE(sketch.get_num_retained() == 0);
  REQUIRE(sketch.get_theta() == 1.0);
  REQUIRE(sketch.get_estimate() == 0.0);
  REQUIRE(sketch.get_lower_bound(1) == 0.0);
  REQUIRE(sketch.get_upper_bound(1) == 0.0);
}

TEST_CASE("theta sketch: deserialize compact v2 empty from java", "[theta_sketch]") {
  std::ifstream is;
  is.exceptions(std::ios::failbit | std::ios::badbit);
  is.open(inputPath + "theta_compact_empty_from_java_v2.sk", std::ios::binary);
  auto sketch = compact_theta_sketch::deserialize(is);
  REQUIRE(sketch.is_empty());
  REQUIRE_FALSE(sketch.is_estimation_mode());
  REQUIRE(sketch.get_num_retained() == 0);
  REQUIRE(sketch.get_theta() == 1.0);
  REQUIRE(sketch.get_estimate() == 0.0);
  REQUIRE(sketch.get_lower_bound(1) == 0.0);
  REQUIRE(sketch.get_upper_bound(1) == 0.0);
}

TEST_CASE("theta sketch: deserialize compact v1 estimation from java", "[theta_sketch]") {
  std::ifstream is;
  is.exceptions(std::ios::failbit | std::ios::badbit);
  is.open(inputPath + "theta_compact_estimation_from_java_v1.sk", std::ios::binary);
  auto sketch = compact_theta_sketch::deserialize(is);
  REQUIRE_FALSE(sketch.is_empty());
  REQUIRE(sketch.is_estimation_mode());
  REQUIRE(sketch.is_ordered());
  REQUIRE(sketch.get_num_retained() == 4342);
  REQUIRE(sketch.get_theta() == Approx(0.531700444213199).margin(1e-10));
  REQUIRE(sketch.get_estimate() == Approx(8166.25234614053).margin(1e-10));
  REQUIRE(sketch.get_lower_bound(2) == Approx(7996.956955317471).margin(1e-10));
  REQUIRE(sketch.get_upper_bound(2) == Approx(8339.090301078124).margin(1e-10));

  // the same construction process in Java must have produced exactly the same sketch
  update_theta_sketch update_sketch = update_theta_sketch::builder().build();
  const int n = 8192;
  for (int i = 0; i < n; i++) update_sketch.update(i);
  REQUIRE(sketch.get_num_retained() == update_sketch.get_num_retained());
  REQUIRE(sketch.get_theta() == Approx(update_sketch.get_theta()).margin(1e-10));
  REQUIRE(sketch.get_estimate() == Approx(update_sketch.get_estimate()).margin(1e-10));
  REQUIRE(sketch.get_lower_bound(1) == Approx(update_sketch.get_lower_bound(1)).margin(1e-10));
  REQUIRE(sketch.get_upper_bound(1) == Approx(update_sketch.get_upper_bound(1)).margin(1e-10));
  REQUIRE(sketch.get_lower_bound(2) == Approx(update_sketch.get_lower_bound(2)).margin(1e-10));
  REQUIRE(sketch.get_upper_bound(2) == Approx(update_sketch.get_upper_bound(2)).margin(1e-10));
  REQUIRE(sketch.get_lower_bound(3) == Approx(update_sketch.get_lower_bound(3)).margin(1e-10));
  REQUIRE(sketch.get_upper_bound(3) == Approx(update_sketch.get_upper_bound(3)).margin(1e-10));
  compact_theta_sketch compact_sketch = update_sketch.compact();
  // the sketches are ordered, so the iteration sequence must match exactly
  auto iter = sketch.begin();
  for (const auto& key: compact_sketch) {
    REQUIRE(*iter == key);
    ++iter;
  }
}

TEST_CASE("theta sketch: deserialize compact v2 estimation from java", "[theta_sketch]") {
  std::ifstream is;
  is.exceptions(std::ios::failbit | std::ios::badbit);
  is.open(inputPath + "theta_compact_estimation_from_java_v2.sk", std::ios::binary);
  auto sketch = compact_theta_sketch::deserialize(is);
  REQUIRE_FALSE(sketch.is_empty());
  REQUIRE(sketch.is_estimation_mode());
  REQUIRE(sketch.is_ordered());
  REQUIRE(sketch.get_num_retained() == 4342);
  REQUIRE(sketch.get_theta() == Approx(0.531700444213199).margin(1e-10));
  REQUIRE(sketch.get_estimate() == Approx(8166.25234614053).margin(1e-10));
  REQUIRE(sketch.get_lower_bound(2) == Approx(7996.956955317471).margin(1e-10));
  REQUIRE(sketch.get_upper_bound(2) == Approx(8339.090301078124).margin(1e-10));

  // the same construction process in Java must have produced exactly the same sketch
  update_theta_sketch update_sketch = update_theta_sketch::builder().build();
  const int n = 8192;
  for (int i = 0; i < n; i++) update_sketch.update(i);
  REQUIRE(sketch.get_num_retained() == update_sketch.get_num_retained());
  REQUIRE(sketch.get_theta() == Approx(update_sketch.get_theta()).margin(1e-10));
  REQUIRE(sketch.get_estimate() == Approx(update_sketch.get_estimate()).margin(1e-10));
  REQUIRE(sketch.get_lower_bound(1) == Approx(update_sketch.get_lower_bound(1)).margin(1e-10));
  REQUIRE(sketch.get_upper_bound(1) == Approx(update_sketch.get_upper_bound(1)).margin(1e-10));
  REQUIRE(sketch.get_lower_bound(2) == Approx(update_sketch.get_lower_bound(2)).margin(1e-10));
  REQUIRE(sketch.get_upper_bound(2) == Approx(update_sketch.get_upper_bound(2)).margin(1e-10));
  REQUIRE(sketch.get_lower_bound(3) == Approx(update_sketch.get_lower_bound(3)).margin(1e-10));
  REQUIRE(sketch.get_upper_bound(3) == Approx(update_sketch.get_upper_bound(3)).margin(1e-10));
  compact_theta_sketch compact_sketch = update_sketch.compact();
  // the sketches are ordered, so the iteration sequence must match exactly
  auto iter = sketch.begin();
  for (const auto& key: compact_sketch) {
    REQUIRE(*iter == key);
    ++iter;
  }
}

namespace {

// Reads the image through both readers. The stream holds the image followed by 3 more bytes:
// the stream reader must leave exactly those, and both readers must give the same sketch.
void check_stream_reader_matches_bytes_reader(const std::vector<uint8_t>& image) {
  const auto from_bytes = compact_theta_sketch::deserialize(image.data(), image.size());
  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  s.write(reinterpret_cast<const char*>(image.data()), image.size());
  s.write("end", 3);
  const auto from_stream = compact_theta_sketch::deserialize(s);
  char rest[4] = {0};
  s.read(rest, 4);
  REQUIRE(s.gcount() == 3);
  REQUIRE(std::string(rest) == "end");
  REQUIRE(from_stream.is_empty() == from_bytes.is_empty());
  REQUIRE(from_stream.is_ordered() == from_bytes.is_ordered());
  REQUIRE(from_stream.get_seed_hash() == from_bytes.get_seed_hash());
  REQUIRE(from_stream.get_theta64() == from_bytes.get_theta64());
  REQUIRE(from_stream.get_num_retained() == from_bytes.get_num_retained());
  REQUIRE(std::equal(from_stream.begin(), from_stream.end(), from_bytes.begin()));
}

std::vector<uint8_t> read_image_file(const std::string& name) {
  std::ifstream is(inputPath + name, std::ios::binary);
  return std::vector<uint8_t>((std::istreambuf_iterator<char>(is)), std::istreambuf_iterator<char>());
}

} // namespace

TEST_CASE("theta sketch: stream and bytes readers decode every serial version the same way", "[theta_sketch]") {
  for (const int n: {0, 1, 100, 10000}) {
    CAPTURE(n);
    auto update_sketch = update_theta_sketch::builder().build();
    for (int i = 0; i < n; ++i) update_sketch.update(i);
    const auto compact_sketch = update_sketch.compact();
    check_stream_reader_matches_bytes_reader(compact_sketch.serialize()); // serial version 3
    check_stream_reader_matches_bytes_reader(compact_sketch.serialize_compressed()); // 4, or 3 if it can't be
  }
  for (const char* name: {"theta_compact_empty_from_java_v1.sk", "theta_compact_empty_from_java_v2.sk",
      "theta_compact_estimation_from_java_v1.sk", "theta_compact_estimation_from_java_v2.sk"}) {
    CAPTURE(name);
    check_stream_reader_matches_bytes_reader(read_image_file(name));
  }

  // legacy empty form: 3 preamble longs, written by Java before 1.0.0 for sketches with p < 1
  const uint16_t seed_hash = compute_seed_hash(DEFAULT_SEED);
  std::vector<uint8_t> legacy_empty = {3, 3, 3, 0, 0, 0x0e,
      static_cast<uint8_t>(seed_hash & 0xff), static_cast<uint8_t>(seed_hash >> 8)};
  legacy_empty.resize(24, 0);
  check_stream_reader_matches_bytes_reader(legacy_empty);
}

TEST_CASE("theta sketch: single-item image without the ordered flag reads as ordered", "[theta_sketch]") {
  auto update_sketch = update_theta_sketch::builder().build();
  update_sketch.update(1);
  auto image = update_sketch.compact().serialize();
  REQUIRE(image[0] == 1); // single-item form
  image[5] &= ~(1 << 4); // clear the ordered flag
  // one entry is ordered: both readers say so, whatever the flag says
  REQUIRE(compact_theta_sketch::deserialize(image.data(), image.size()).is_ordered());
  check_stream_reader_matches_bytes_reader(image);
}

TEST_CASE("theta sketch: serialize deserialize stream and bytes equivalence", "[theta_sketch]") {
  update_theta_sketch update_sketch = update_theta_sketch::builder().build();
  const int n = 8192;
  for (int i = 0; i < n; i++) update_sketch.update(i);

  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  auto compact_sketch = update_sketch.compact();
  compact_sketch.serialize(s);
  auto bytes = compact_sketch.serialize();
  REQUIRE(bytes.size() == static_cast<size_t>(s.tellp()));
  REQUIRE(bytes.size() == compact_sketch.get_serialized_size_bytes());
  for (size_t i = 0; i < bytes.size(); ++i) {
    REQUIRE(((char*)bytes.data())[i] == (char)s.get());
  }

  s.seekg(0); // rewind
  compact_theta_sketch deserialized_sketch1 = compact_theta_sketch::deserialize(s);
  compact_theta_sketch deserialized_sketch2 = compact_theta_sketch::deserialize(bytes.data(), bytes.size());
  REQUIRE(bytes.size() == static_cast<size_t>(s.tellg()));
  REQUIRE(deserialized_sketch2.is_empty() == deserialized_sketch1.is_empty());
  REQUIRE(deserialized_sketch2.is_ordered() == deserialized_sketch1.is_ordered());
  REQUIRE(deserialized_sketch2.get_num_retained() == deserialized_sketch1.get_num_retained());
  REQUIRE(deserialized_sketch2.get_theta() == deserialized_sketch1.get_theta());
  REQUIRE(deserialized_sketch2.get_estimate() == deserialized_sketch1.get_estimate());
  REQUIRE(deserialized_sketch2.get_lower_bound(1) == deserialized_sketch1.get_lower_bound(1));
  REQUIRE(deserialized_sketch2.get_upper_bound(1) == deserialized_sketch1.get_upper_bound(1));
  // the sketches are ordered, so the iteration sequence must match exactly
  auto iter = deserialized_sketch1.begin();
  for (auto key: deserialized_sketch2) {
    REQUIRE(*iter == key);
    ++iter;
  }
}

TEST_CASE("theta sketch: deserialize empty buffer overrun", "[theta_sketch]") {
  update_theta_sketch update_sketch = update_theta_sketch::builder().build();
  auto bytes = update_sketch.compact().serialize();
  REQUIRE(bytes.size() == 8);
  REQUIRE_THROWS_AS(compact_theta_sketch::deserialize(bytes.data(), bytes.size() - 1), std::out_of_range);
}

TEST_CASE("theta sketch: deserialize single item buffer overrun", "[theta_sketch]") {
  update_theta_sketch update_sketch = update_theta_sketch::builder().build();
  update_sketch.update(1);
  auto bytes = update_sketch.compact().serialize();
  REQUIRE_THROWS_AS(compact_theta_sketch::deserialize(bytes.data(), 7), std::out_of_range);
  REQUIRE_THROWS_AS(compact_theta_sketch::deserialize(bytes.data(), bytes.size() - 1), std::out_of_range);
}

TEST_CASE("theta sketch: deserialize exact mode buffer overrun", "[theta_sketch]") {
  update_theta_sketch update_sketch = update_theta_sketch::builder().build();
  for (int i = 0; i < 1000; ++i) update_sketch.update(i);
  auto bytes = update_sketch.compact().serialize();
  REQUIRE_THROWS_AS(compact_theta_sketch::deserialize(bytes.data(), 7), std::out_of_range);
  REQUIRE_THROWS_AS(compact_theta_sketch::deserialize(bytes.data(), 8), std::out_of_range);
  REQUIRE_THROWS_AS(compact_theta_sketch::deserialize(bytes.data(), 16), std::out_of_range);
  REQUIRE_THROWS_AS(compact_theta_sketch::deserialize(bytes.data(), bytes.size() - 1), std::out_of_range);
}

TEST_CASE("theta sketch: deserialize estimation mode buffer overrun", "[theta_sketch]") {
  update_theta_sketch update_sketch = update_theta_sketch::builder().build();
  for (int i = 0; i < 10000; ++i) update_sketch.update(i);
  auto bytes = update_sketch.compact().serialize();
  REQUIRE_THROWS_AS(compact_theta_sketch::deserialize(bytes.data(), 7), std::out_of_range);
  REQUIRE_THROWS_AS(compact_theta_sketch::deserialize(bytes.data(), 8), std::out_of_range);
  REQUIRE_THROWS_AS(compact_theta_sketch::deserialize(bytes.data(), 16), std::out_of_range);
  REQUIRE_THROWS_AS(compact_theta_sketch::deserialize(bytes.data(), 24), std::out_of_range);
  REQUIRE_THROWS_AS(compact_theta_sketch::deserialize(bytes.data(), bytes.size() - 1), std::out_of_range);
}

// The header fields of serial versions 1 to 3 that follow the first 8 bytes must not be read
// before the size of the buffer is checked. Each buffer below holds exactly the preamble bytes,
// so that reading beyond them would be an out-of-bounds read, and is followed by the bytes
// that would make the sketch look empty if they were read.
TEST_CASE("theta sketch: deserialize truncated preamble", "[theta_sketch]") {
  const uint16_t seed_hash = compute_seed_hash(DEFAULT_SEED);
  const uint8_t seed_hash_lo = seed_hash & 0xff;
  const uint8_t seed_hash_hi = seed_hash >> 8;
  const uint8_t max_theta[8] = {0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f};

  // serial version 1: three preamble longs, num_entries = 0 and theta = max would be empty
  std::vector<uint8_t> v1 = {3, 1, 3, 0, 0, 0x1a, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0};
  v1.insert(v1.end(), max_theta, max_theta + 8);
  for (size_t size: {8, 16}) {
    const std::vector<uint8_t> bytes(v1.begin(), v1.begin() + size);
    REQUIRE_THROWS_AS(compact_theta_sketch::deserialize(bytes.data(), bytes.size()), std::out_of_range);
    REQUIRE_THROWS_AS(wrapped_compact_theta_sketch::wrap(bytes.data(), bytes.size()), std::out_of_range);
  }

  // serial version 2: two preamble longs, num_entries = 0 would be empty
  std::vector<uint8_t> v2_exact = {2, 2, 3, 0, 0, 0x1a, seed_hash_lo, seed_hash_hi, 0, 0, 0, 0, 0, 0, 0, 0};
  {
    const std::vector<uint8_t> bytes(v2_exact.begin(), v2_exact.begin() + 8);
    REQUIRE_THROWS_AS(compact_theta_sketch::deserialize(bytes.data(), bytes.size()), std::out_of_range);
    REQUIRE_THROWS_AS(wrapped_compact_theta_sketch::wrap(bytes.data(), bytes.size()), std::out_of_range);
  }
  REQUIRE(compact_theta_sketch::deserialize(v2_exact.data(), v2_exact.size()).is_empty());

  // serial version 2: three preamble longs, num_entries = 0 and theta = max would be empty
  std::vector<uint8_t> v2_estimation = {3, 2, 3, 0, 0, 0x1a, seed_hash_lo, seed_hash_hi, 0, 0, 0, 0, 0, 0, 0, 0};
  v2_estimation.insert(v2_estimation.end(), max_theta, max_theta + 8);
  for (size_t size: {8, 16}) {
    const std::vector<uint8_t> bytes(v2_estimation.begin(), v2_estimation.begin() + size);
    REQUIRE_THROWS_AS(compact_theta_sketch::deserialize(bytes.data(), bytes.size()), std::out_of_range);
    REQUIRE_THROWS_AS(wrapped_compact_theta_sketch::wrap(bytes.data(), bytes.size()), std::out_of_range);
  }
  REQUIRE(compact_theta_sketch::deserialize(v2_estimation.data(), v2_estimation.size()).is_empty());

  // serial version 3: two preamble longs, not empty
  const std::vector<uint8_t> v3 = {2, 3, 3, 0, 0, 0x1a, seed_hash_lo, seed_hash_hi};
  REQUIRE_THROWS_AS(compact_theta_sketch::deserialize(v3.data(), v3.size()), std::out_of_range);
  REQUIRE_THROWS_AS(wrapped_compact_theta_sketch::wrap(v3.data(), v3.size()), std::out_of_range);
}

TEST_CASE("theta sketch: conversion constructor and wrapped compact", "[theta_sketch]") {
  update_theta_sketch update_sketch = update_theta_sketch::builder().build();
  const int n = 8192;
  for (int i = 0; i < n; i++) update_sketch.update(i);

  // unordered
  auto unordered_compact1 = update_sketch.compact(false);
  compact_theta_sketch unordered_compact2(update_sketch, false);
  auto it = unordered_compact1.begin();
  for (auto entry: unordered_compact2) {
    REQUIRE(*it == entry);
    ++it;
  }

  // ordered
  auto ordered_compact1 = update_sketch.compact();
  compact_theta_sketch ordered_compact2(update_sketch, true);
  it = ordered_compact1.begin();
  for (auto entry: ordered_compact2) {
    REQUIRE(*it == entry);
    ++it;
  }

  // wrapped compact
  auto bytes = ordered_compact1.serialize();
  auto ordered_compact3 = wrapped_compact_theta_sketch::wrap(bytes.data(), bytes.size());
  it = ordered_compact1.begin();
  for (auto entry: ordered_compact3) {
    REQUIRE(*it == entry);
    ++it;
  }
  REQUIRE(ordered_compact3.get_estimate() == ordered_compact1.get_estimate());
  REQUIRE(ordered_compact3.get_lower_bound(1) == ordered_compact1.get_lower_bound(1));
  REQUIRE(ordered_compact3.get_upper_bound(1) == ordered_compact1.get_upper_bound(1));
  REQUIRE(ordered_compact3.is_estimation_mode() == ordered_compact1.is_estimation_mode());
  REQUIRE(ordered_compact3.get_theta() == ordered_compact1.get_theta());


  // seed mismatch
  REQUIRE_THROWS_AS(wrapped_compact_theta_sketch::wrap(bytes.data(), bytes.size(), 0), std::invalid_argument);
}

TEST_CASE("theta sketch: wrap compact v1 empty from java", "[theta_sketch]") {
  std::ifstream is;
  is.exceptions(std::ios::failbit | std::ios::badbit);
  is.open(inputPath + "theta_compact_empty_from_java_v1.sk", std::ios::binary | std::ios::ate);

  std::vector<uint8_t> buf;
  if(is) {
      auto size = is.tellg();
      buf.reserve(size);
      buf.assign(size, 0);
      is.seekg(0, std::ios_base::beg);
      is.read((char*)(buf.data()), buf.size());
  }

  auto sketch = wrapped_compact_theta_sketch::wrap(buf.data(), buf.size());
  REQUIRE(sketch.is_empty());
  REQUIRE_FALSE(sketch.is_estimation_mode());
  REQUIRE(sketch.get_num_retained() == 0);
  REQUIRE(sketch.get_theta() == 1.0);
  REQUIRE(sketch.get_estimate() == 0.0);
  REQUIRE(sketch.get_lower_bound(1) == 0.0);
  REQUIRE(sketch.get_upper_bound(1) == 0.0);
}

TEST_CASE("theta sketch: wrap compact v2 empty from java", "[theta_sketch]") {
  std::ifstream is;
  is.exceptions(std::ios::failbit | std::ios::badbit);
  is.open(inputPath + "theta_compact_empty_from_java_v2.sk", std::ios::binary | std::ios::ate);

  std::vector<uint8_t> buf;
  if(is) {
      auto size = is.tellg();
      buf.reserve(size);
      buf.assign(size, 0);
      is.seekg(0, std::ios_base::beg);
      is.read((char*)(buf.data()), buf.size());
  }

  auto sketch = wrapped_compact_theta_sketch::wrap(buf.data(), buf.size());
  REQUIRE(sketch.is_empty());
  REQUIRE_FALSE(sketch.is_estimation_mode());
  REQUIRE(sketch.get_num_retained() == 0);
  REQUIRE(sketch.get_theta() == 1.0);
  REQUIRE(sketch.get_estimate() == 0.0);
  REQUIRE(sketch.get_lower_bound(1) == 0.0);
  REQUIRE(sketch.get_upper_bound(1) == 0.0);
}

TEST_CASE("theta sketch: wrap compact v1 estimation from java", "[theta_sketch]") {
  std::ifstream is;
  is.exceptions(std::ios::failbit | std::ios::badbit);
  is.open(inputPath + "theta_compact_estimation_from_java_v1.sk", std::ios::binary | std::ios::ate);
  std::vector<uint8_t> buf;
  if(is) {
      auto size = is.tellg();
      buf.reserve(size);
      buf.assign(size, 0);
      is.seekg(0, std::ios_base::beg);
      is.read((char*)(buf.data()), buf.size());
  }

  auto sketch = wrapped_compact_theta_sketch::wrap(buf.data(), buf.size());
  REQUIRE_FALSE(sketch.is_empty());
  REQUIRE(sketch.is_estimation_mode());
//  REQUIRE(sketch.is_ordered());       // v1 may not be ordered
  REQUIRE(sketch.get_num_retained() == 4342);
  REQUIRE(sketch.get_theta() == Approx(0.531700444213199).margin(1e-10));
  REQUIRE(sketch.get_estimate() == Approx(8166.25234614053).margin(1e-10));
  REQUIRE(sketch.get_lower_bound(2) == Approx(7996.956955317471).margin(1e-10));
  REQUIRE(sketch.get_upper_bound(2) == Approx(8339.090301078124).margin(1e-10));

  // the same construction process in Java must have produced exactly the same sketch
  update_theta_sketch update_sketch = update_theta_sketch::builder().build();
  const int n = 8192;
  for (int i = 0; i < n; i++) update_sketch.update(i);
  REQUIRE(sketch.get_num_retained() == update_sketch.get_num_retained());
  REQUIRE(sketch.get_theta() == Approx(update_sketch.get_theta()).margin(1e-10));
  REQUIRE(sketch.get_estimate() == Approx(update_sketch.get_estimate()).margin(1e-10));
  REQUIRE(sketch.get_lower_bound(1) == Approx(update_sketch.get_lower_bound(1)).margin(1e-10));
  REQUIRE(sketch.get_upper_bound(1) == Approx(update_sketch.get_upper_bound(1)).margin(1e-10));
  REQUIRE(sketch.get_lower_bound(2) == Approx(update_sketch.get_lower_bound(2)).margin(1e-10));
  REQUIRE(sketch.get_upper_bound(2) == Approx(update_sketch.get_upper_bound(2)).margin(1e-10));
  REQUIRE(sketch.get_lower_bound(3) == Approx(update_sketch.get_lower_bound(3)).margin(1e-10));
  REQUIRE(sketch.get_upper_bound(3) == Approx(update_sketch.get_upper_bound(3)).margin(1e-10));
  compact_theta_sketch compact_sketch = update_sketch.compact();
  // the sketches are ordered, so the iteration sequence must match exactly
  auto iter = sketch.begin();
  for (const auto key: compact_sketch) {
    REQUIRE(*iter == key);
    ++iter;
  }
}

TEST_CASE("theta sketch: wrap compact v2 estimation from java", "[theta_sketch]") {
  std::ifstream is;
  is.exceptions(std::ios::failbit | std::ios::badbit);
  is.open(inputPath + "theta_compact_estimation_from_java_v2.sk", std::ios::binary | std::ios::ate);
  std::vector<uint8_t> buf;
  if(is) {
      auto size = is.tellg();
      buf.reserve(size);
      buf.assign(size, 0);
      is.seekg(0, std::ios_base::beg);
      is.read((char*)(buf.data()), buf.size());
  }

  auto sketch = wrapped_compact_theta_sketch::wrap(buf.data(), buf.size());
  REQUIRE_FALSE(sketch.is_empty());
  REQUIRE(sketch.is_estimation_mode());
//  REQUIRE(sketch.is_ordered());       // v1 may not be ordered
  REQUIRE(sketch.get_num_retained() == 4342);
  REQUIRE(sketch.get_theta() == Approx(0.531700444213199).margin(1e-10));
  REQUIRE(sketch.get_estimate() == Approx(8166.25234614053).margin(1e-10));
  REQUIRE(sketch.get_lower_bound(2) == Approx(7996.956955317471).margin(1e-10));
  REQUIRE(sketch.get_upper_bound(2) == Approx(8339.090301078124).margin(1e-10));

  // the same construction process in Java must have produced exactly the same sketch
  update_theta_sketch update_sketch = update_theta_sketch::builder().build();
  const int n = 8192;
  for (int i = 0; i < n; i++) update_sketch.update(i);
  REQUIRE(sketch.get_num_retained() == update_sketch.get_num_retained());
  REQUIRE(sketch.get_theta() == Approx(update_sketch.get_theta()).margin(1e-10));
  REQUIRE(sketch.get_estimate() == Approx(update_sketch.get_estimate()).margin(1e-10));
  REQUIRE(sketch.get_lower_bound(1) == Approx(update_sketch.get_lower_bound(1)).margin(1e-10));
  REQUIRE(sketch.get_upper_bound(1) == Approx(update_sketch.get_upper_bound(1)).margin(1e-10));
  REQUIRE(sketch.get_lower_bound(2) == Approx(update_sketch.get_lower_bound(2)).margin(1e-10));
  REQUIRE(sketch.get_upper_bound(2) == Approx(update_sketch.get_upper_bound(2)).margin(1e-10));
  REQUIRE(sketch.get_lower_bound(3) == Approx(update_sketch.get_lower_bound(3)).margin(1e-10));
  REQUIRE(sketch.get_upper_bound(3) == Approx(update_sketch.get_upper_bound(3)).margin(1e-10));
  compact_theta_sketch compact_sketch = update_sketch.compact();
  // the sketches are ordered, so the iteration sequence must match exactly
  auto iter = sketch.begin();
  for (const auto key: compact_sketch) {
    REQUIRE(*iter == key);
    ++iter;
  }
}

TEST_CASE("theta sketch: serialize deserialize small compressed", "[theta_sketch]") {
  auto update_sketch = update_theta_sketch::builder().build();
  for (int i = 0; i < 10; i++) update_sketch.update(i);
  auto compact_sketch = update_sketch.compact();

  auto bytes = compact_sketch.serialize_compressed();
  REQUIRE(bytes.size() == compact_sketch.get_serialized_size_bytes(true));
  { // deserialize bytes
    auto deserialized_sketch = compact_theta_sketch::deserialize(bytes.data(), bytes.size());
    REQUIRE(deserialized_sketch.get_num_retained() == compact_sketch.get_num_retained());
    REQUIRE(deserialized_sketch.get_theta() == compact_sketch.get_theta());
    auto iter = deserialized_sketch.begin();
    for (const auto key: compact_sketch) {
      REQUIRE(*iter == key);
      ++iter;
    }
  }
  { // wrap bytes
    auto wrapped_sketch = wrapped_compact_theta_sketch::wrap(bytes.data(), bytes.size());
    REQUIRE(wrapped_sketch.get_num_retained() == compact_sketch.get_num_retained());
    REQUIRE(wrapped_sketch.get_theta() == compact_sketch.get_theta());
    auto iter = wrapped_sketch.begin();
    for (const auto key: compact_sketch) {
      REQUIRE(*iter == key);
      ++iter;
    }
  }

  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  compact_sketch.serialize_compressed(s);
  REQUIRE(static_cast<size_t>(s.tellp()) == compact_sketch.get_serialized_size_bytes(true));
  auto deserialized_sketch = compact_theta_sketch::deserialize(s);
  REQUIRE(deserialized_sketch.get_num_retained() == compact_sketch.get_num_retained());
  REQUIRE(deserialized_sketch.get_theta() == compact_sketch.get_theta());
  auto iter = deserialized_sketch.begin();
  for (const auto key: compact_sketch) {
    REQUIRE(*iter == key);
    ++iter;
  }
}

TEST_CASE("theta sketch: serialize deserialize compressed", "[theta_sketch]") {
  auto update_sketch = update_theta_sketch::builder().build();
  for (int i = 0; i < 10000; i++) update_sketch.update(i);
  auto compact_sketch = update_sketch.compact();

  auto bytes = compact_sketch.serialize_compressed();
  REQUIRE(bytes.size() == compact_sketch.get_serialized_size_bytes(true));
  { // deserialize bytes
    auto deserialized_sketch = compact_theta_sketch::deserialize(bytes.data(), bytes.size());
    REQUIRE(deserialized_sketch.get_num_retained() == compact_sketch.get_num_retained());
    REQUIRE(deserialized_sketch.get_theta() == compact_sketch.get_theta());
    auto iter = deserialized_sketch.begin();
    for (const auto key: compact_sketch) {
      REQUIRE(*iter == key);
      ++iter;
    }
  }
  { // wrap bytes
    auto wrapped_sketch = wrapped_compact_theta_sketch::wrap(bytes.data(), bytes.size());
    REQUIRE(wrapped_sketch.get_num_retained() == compact_sketch.get_num_retained());
    REQUIRE(wrapped_sketch.get_theta() == compact_sketch.get_theta());
    auto iter = wrapped_sketch.begin();
    for (const auto key: compact_sketch) {
      REQUIRE(*iter == key);
      ++iter;
    }
  }

  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  compact_sketch.serialize_compressed(s);
  REQUIRE(static_cast<size_t>(s.tellp()) == compact_sketch.get_serialized_size_bytes(true));
  auto deserialized_sketch = compact_theta_sketch::deserialize(s);
  REQUIRE(deserialized_sketch.get_num_retained() == compact_sketch.get_num_retained());
  REQUIRE(deserialized_sketch.get_theta() == compact_sketch.get_theta());
  auto iter = deserialized_sketch.begin();
  for (const auto key: compact_sketch) {
    REQUIRE(*iter == key);
    ++iter;
  }
}

// The sketch reaches capacity for the first time at 2 * K * 15/16,
// but at that point it is still in exact mode, so the serialized size is not the maximum
// (theta in not serialized in the exact mode).
// So we need to catch the second time, but some updates will be ignored in the estimation mode,
// so we update more than enough times keeping track of the maximum.
// Potentially the exact number of updates to reach the peak can be figured out given this particular sequence,
// but not assuming that might be even better (say, in case we change the load factor or hash function
// or just out of principle not to rely on implementation details too much).
TEST_CASE("max serialized size", "[theta_sketch]") {
  const uint8_t lg_k = 10;
  auto sketch = update_theta_sketch::builder().set_lg_k(lg_k).build();
  int value = 0;

  // this will go over the first peak, which is not the highest
  for (int i = 0; i < (1 << lg_k) * 2; ++i) sketch.update(value++);

  // this will to over the second peak keeping track of the max size
  size_t max_size_bytes = 0;
  for (int i = 0; i < (1 << lg_k) * 2; ++i) {
    sketch.update(value++);
    auto bytes = sketch.compact().serialize();
    max_size_bytes = std::max(max_size_bytes, bytes.size());
  }
  REQUIRE(max_size_bytes == compact_theta_sketch::get_max_serialized_size_bytes(lg_k));
}

TEST_CASE("theta sketch: deserialize v4 corrupt header", "[theta_sketch]") {
  update_theta_sketch update_sketch = update_theta_sketch::builder().build();
  for (int i = 0; i < 100; ++i) update_sketch.update(i);
  const auto bytes = update_sketch.compact().serialize_compressed();
  REQUIRE(bytes[1] == 4);
  for (uint8_t entry_bits: {0, 64, 255}) {
    auto corrupt = bytes;
    corrupt[3] = entry_bits;
    REQUIRE_THROWS_AS(compact_theta_sketch::deserialize(corrupt.data(), corrupt.size()), std::invalid_argument);
    std::stringstream s;
    s.write(reinterpret_cast<const char*>(corrupt.data()), corrupt.size());
    REQUIRE_THROWS_AS(compact_theta_sketch::deserialize(s), std::invalid_argument);
  }
  for (uint8_t num_entries_bytes: {0, 5, 255}) {
    auto corrupt = bytes;
    corrupt[4] = num_entries_bytes;
    REQUIRE_THROWS_AS(compact_theta_sketch::deserialize(corrupt.data(), corrupt.size()), std::invalid_argument);
    std::stringstream s;
    s.write(reinterpret_cast<const char*>(corrupt.data()), corrupt.size());
    REQUIRE_THROWS_AS(compact_theta_sketch::deserialize(s), std::invalid_argument);
  }
}

TEST_CASE("theta sketch: deserialize v4 entry bits overflow", "[theta_sketch]") {
  update_theta_sketch update_sketch = update_theta_sketch::builder().build();
  for (int i = 0; i < 100; ++i) update_sketch.update(i);
  auto bytes = update_sketch.compact().serialize_compressed();
  REQUIRE(bytes[0] == 1); // exact mode, num_entries follows the first preamble long
  // 8 bits * 2^29 entries = 2^32 bits wraps to 0 in 32-bit arithmetic
  bytes.resize(12);
  bytes[3] = 8;
  bytes[4] = 4;
  const uint32_t num_entries = 1U << 29;
  std::memcpy(bytes.data() + 8, &num_entries, sizeof(num_entries));
  REQUIRE_THROWS_AS(compact_theta_sketch::deserialize(bytes.data(), bytes.size()), std::out_of_range);
}

// Empty images: same rules as Java EmptyCompactSketch

static void check_empty_accepted(const std::vector<uint8_t>& bytes) {
  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  s.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
  REQUIRE(compact_theta_sketch::deserialize(s).is_empty());
  REQUIRE(s.tellg() == static_cast<std::streampos>(bytes.size())); // whole image consumed
  REQUIRE(compact_theta_sketch::deserialize(bytes.data(), bytes.size()).is_empty());
  REQUIRE(wrapped_compact_theta_sketch::wrap(bytes.data(), bytes.size()).is_empty());
}

static void check_empty_rejected(const std::vector<uint8_t>& bytes) {
  std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
  s.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
  REQUIRE_THROWS(compact_theta_sketch::deserialize(s));
  REQUIRE_THROWS(compact_theta_sketch::deserialize(bytes.data(), bytes.size()));
  REQUIRE_THROWS(wrapped_compact_theta_sketch::wrap(bytes.data(), bytes.size()));
}

// sketches-core 0.9.0, p = 0.5: full 24-byte form, count, p = 1.0f, theta = 0.5
static std::vector<uint8_t> legacy_empty_p05(uint8_t flags, uint8_t count) {
  return {3, 3, 3, 0, 0, flags, 0xCC, 0x93,
          count, 0, 0, 0, 0, 0, 0x80, 0x3F,
          0, 0, 0, 0, 0, 0, 0, 0x40};
}

TEST_CASE("theta sketch: own empty image passes the empty check", "[theta_sketch]") {
  // that the tests lie within the mask is checked at compile time in compact_theta_sketch_parser
  auto bytes = update_theta_sketch::builder().build().compact().serialize();
  check_empty_accepted(std::vector<uint8_t>(bytes.begin(), bytes.end()));
}

TEST_CASE("theta sketch: deserialize historical empty images", "[theta_sketch]") {
  check_empty_accepted({1, 3, 3, 0, 0, 0x1E, 0, 0});       // Java and current C++
  check_empty_accepted({1, 3, 3, 0, 0, 0x1E, 0xCC, 0x93}); // C++ 1.0.0 to 5.2.0, ordered
  check_empty_accepted({1, 3, 3, 0, 0, 0x0E, 0xCC, 0x93}); // C++ before 3.3.0, unordered
  check_empty_accepted(legacy_empty_p05(0x1E, 0));         // Java before 1.0.0, ordered
  check_empty_accepted(legacy_empty_p05(0x0E, 0));         // Java before 1.0.0, unordered
}

TEST_CASE("theta sketch: deserialize mangled empty images", "[theta_sketch]") {
  check_empty_rejected({1, 3, 3, 1, 0, 0x1E, 0, 0}); // byte 3 not zero
  check_empty_rejected({1, 3, 3, 0, 1, 0x1E, 0, 0}); // byte 4 not zero
  check_empty_rejected({1, 3, 3, 0, 0, 0x1F, 0, 0}); // reserved bit 0 set
  check_empty_rejected({1, 3, 3, 0, 0, 0x5E, 0, 0}); // reserved bit 6 set
  check_empty_rejected({1, 3, 3, 0, 0, 0x9E, 0, 0}); // reserved bit 7 set
  check_empty_rejected({1, 3, 3, 0, 0, 0x3E, 0, 0}); // single-item set
  check_empty_rejected({1, 3, 3, 0, 0, 0x1C, 0, 0}); // read-only not set
  check_empty_rejected({1, 3, 3, 0, 0, 0x16, 0, 0}); // compact not set
  check_empty_rejected({2, 3, 3, 0, 0, 0x1E, 0, 0}); // preamble longs 2
  check_empty_rejected(legacy_empty_p05(0x1E, 1));   // preamble longs 3, count not 0
  check_empty_rejected({3, 3, 3, 0, 0, 0x1E, 0, 0}); // preamble longs 3, too short
  auto wrong_seed = legacy_empty_p05(0x1E, 0);
  wrong_seed[6] = 0; wrong_seed[7] = 0;
  check_empty_rejected(wrong_seed);                  // preamble longs 3, seed hash mismatch
}


TEST_CASE("theta sketch: stream reader allocates as the data arrives", "[theta_sketch]") {
  using compact_test_sketch = compact_theta_sketch_alloc<test_allocator<uint64_t>>;
  auto update_sketch = update_theta_sketch::builder().build();
  for (int i = 0; i < 10000; ++i) update_sketch.update(i);
  const auto compact = update_sketch.compact();
  const auto deserialize = [](std::istream& is) { compact_test_sketch::deserialize(is, DEFAULT_SEED, test_allocator<uint64_t>(0)); };
  std::stringstream v3(std::ios::in | std::ios::out | std::ios::binary);
  compact.serialize(v3);
  check_stream_counts(v3.str(), deserialize);
  std::stringstream v4(std::ios::in | std::ios::out | std::ios::binary);
  compact.serialize_compressed(v4);
  check_stream_counts(v4.str(), deserialize);
  for (const char* name: {"theta_compact_estimation_from_java_v1.sk", "theta_compact_estimation_from_java_v2.sk"}) {
    CAPTURE(name);
    std::ifstream is(inputPath + name, std::ios::binary);
    REQUIRE(is.good());
    std::stringstream image;
    image << is.rdbuf();
    check_stream_counts(image.str(), deserialize);
  }
}

TEST_CASE("theta sketch: deserialize checks the entries", "[theta_sketch]") {
  // estimation mode image, version 3: 3 preamble longs, theta at byte 16, entries from byte 24
  const size_t theta_offset = 16;
  const size_t entries_offset = 24;
  auto get_u64 = [](const std::vector<uint8_t>& bytes, size_t offset) {
    uint64_t value;
    std::memcpy(&value, bytes.data() + offset, sizeof(value));
    return value;
  };
  auto put_u64 = [](std::vector<uint8_t>& bytes, size_t offset, uint64_t value) {
    std::memcpy(bytes.data() + offset, &value, sizeof(value));
  };
  auto from_stream = [](const std::vector<uint8_t>& bytes) {
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    s.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    return compact_theta_sketch::deserialize(s);
  };
  auto check_rejected = [&from_stream](const std::vector<uint8_t>& bytes) {
    REQUIRE_THROWS_AS(compact_theta_sketch::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
    REQUIRE_THROWS_AS(from_stream(bytes), std::invalid_argument);
  };

  auto update_sketch = update_theta_sketch::builder().set_lg_k(5).build();
  for (int i = 0; i < 1000; ++i) update_sketch.update(i);
  REQUIRE(update_sketch.is_estimation_mode());
  const auto ordered = update_sketch.compact(true).serialize();
  const auto unordered = update_sketch.compact(false).serialize();
  REQUIRE(ordered[0] == 3);
  const size_t num_entries = (ordered.size() - entries_offset) / sizeof(uint64_t);
  REQUIRE(num_entries > 2);
  const uint64_t theta = get_u64(ordered, theta_offset);
  const size_t last_offset = entries_offset + (num_entries - 1) * sizeof(uint64_t);

  // valid images are accepted by both readers
  REQUIRE(compact_theta_sketch::deserialize(ordered.data(), ordered.size()).get_num_retained() == num_entries);
  REQUIRE(from_stream(unordered).get_num_retained() == num_entries);

  SECTION("entry of zero") {
    for (const auto* image: {&ordered, &unordered}) {
      auto bytes = *image;
      put_u64(bytes, entries_offset, 0);
      check_rejected(bytes);
    }
  }

  SECTION("entry equal to theta") {
    for (const auto* image: {&ordered, &unordered}) {
      auto bytes = *image;
      put_u64(bytes, last_offset, theta);
      check_rejected(bytes);
    }
  }

  SECTION("theta above its maximum") {
    auto bytes = ordered;
    put_u64(bytes, theta_offset, theta_constants::MAX_THETA + 1);
    check_rejected(bytes);
  }

  SECTION("ordered entries out of order") {
    auto bytes = ordered;
    const uint64_t first = get_u64(bytes, entries_offset);
    put_u64(bytes, entries_offset, get_u64(bytes, entries_offset + sizeof(uint64_t)));
    put_u64(bytes, entries_offset + sizeof(uint64_t), first);
    check_rejected(bytes);
  }

  SECTION("compressed image with an entry at or above theta") {
    const auto compressed = update_sketch.compact(true).serialize_compressed();
    REQUIRE(compressed[1] == 4);
    // version 4 estimation mode: theta at byte 8; lower it to the first entry
    auto bytes = compressed;
    put_u64(bytes, 8, get_u64(ordered, entries_offset));
    check_rejected(bytes);
  }

  SECTION("both readers take a compressed image as ordered and not empty, whatever its flags") {
    // version 4 is written only for ordered sketches with entries, and the bytes reader ignores its flags
    const auto compressed = update_sketch.compact(true).serialize_compressed();
    REQUIRE(compressed[1] == 4);
    const size_t flags_offset = 5;
    // the writer sets the flags correctly, but older readers never required them, so neither do these
    REQUIRE(compressed[flags_offset] == ((1 << 1) | (1 << 3) | (1 << 4))); // READ_ONLY, COMPACT, ORDERED
    std::stringstream written(std::ios::in | std::ios::out | std::ios::binary);
    update_sketch.compact(true).serialize_compressed(written);
    REQUIRE(written.str()[flags_offset] == compressed[flags_offset]);
    auto unordered_flag = compressed;
    unordered_flag[flags_offset] &= ~(1 << 4); // IS_ORDERED
    auto empty_flag = compressed;
    empty_flag[flags_offset] |= 1 << 2; // IS_EMPTY
    for (const auto* image: {&unordered_flag, &empty_flag}) {
      const auto from_bytes = compact_theta_sketch::deserialize(image->data(), image->size());
      const auto streamed = from_stream(*image);
      REQUIRE(from_bytes.is_ordered());
      REQUIRE(streamed.is_ordered());
      REQUIRE_FALSE(from_bytes.is_empty());
      REQUIRE_FALSE(streamed.is_empty());
      REQUIRE(streamed.get_num_retained() == num_entries);
      REQUIRE_THROWS_AS(compact_theta_sketch::deserialize(image->data(), image->size(), DEFAULT_SEED + 1), std::invalid_argument);
      std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
      s.write(reinterpret_cast<const char*>(image->data()), image->size());
      REQUIRE_THROWS_AS(compact_theta_sketch::deserialize(s, DEFAULT_SEED + 1), std::invalid_argument);
    }
  }

  SECTION("duplicate entries in an ordered image") {
    auto bytes = ordered;
    put_u64(bytes, entries_offset + sizeof(uint64_t), get_u64(bytes, entries_offset));
    check_rejected(bytes);
  }

  SECTION("an unordered image is not checked for duplicates, but sorting and re-reading it is") {
    auto bytes = unordered;
    put_u64(bytes, entries_offset + sizeof(uint64_t), get_u64(bytes, entries_offset));
    auto sketch = compact_theta_sketch::deserialize(bytes.data(), bytes.size());
    REQUIRE(sketch.get_num_retained() == num_entries);
    compact_theta_sketch sorted(sketch, true);
    check_rejected(sorted.serialize());
    const auto compressed = sorted.serialize_compressed();
    REQUIRE(compressed[1] == 4);
    check_rejected(compressed);
    auto unordered_flag = compressed;
    unordered_flag[5] &= ~(1 << 4); // IS_ORDERED: still checked as ordered
    check_rejected(unordered_flag);
  }
}

TEST_CASE("theta sketch: theta is checked when an image is read or wrapped", "[theta_sketch]") {
  struct test_image {
    std::string name;
    std::vector<uint8_t> bytes;
    size_t theta_offset;
    size_t count_offset;
    size_t count_size;
  };
  auto put_theta = [](test_image& image, uint64_t theta) {
    std::memcpy(image.bytes.data() + image.theta_offset, &theta, sizeof(theta));
  };
  auto from_stream = [](const std::vector<uint8_t>& bytes) {
    std::stringstream s(std::ios::in | std::ios::out | std::ios::binary);
    s.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    return compact_theta_sketch::deserialize(s);
  };

  auto update_sketch = update_theta_sketch::builder().set_lg_k(5).build();
  for (int i = 0; i < 1000; ++i) update_sketch.update(i);
  REQUIRE(update_sketch.is_estimation_mode());
  const auto compact_sketch = update_sketch.compact();
  const auto v4 = compact_sketch.serialize_compressed();
  REQUIRE(v4[1] == 4);
  std::vector<test_image> images = {
    {"v1", read_image_file("theta_compact_estimation_from_java_v1.sk"), 16, 8, 4},
    {"v2", read_image_file("theta_compact_estimation_from_java_v2.sk"), 16, 8, 4},
    {"v3", compact_sketch.serialize(), 16, 8, 4},
    {"v4", v4, 8, 16, v4[4]}
  };

  for (auto& image: images) {
    // the same image with no entries: not empty, since theta is below its maximum
    auto no_entries = image;
    std::fill_n(no_entries.bytes.begin() + image.count_offset, image.count_size, static_cast<uint8_t>(0));

    for (auto* tested: {&image, &no_entries}) {
      CAPTURE(image.name, tested == &no_entries);
      for (const uint64_t theta: {static_cast<uint64_t>(0), theta_constants::MAX_THETA + 1, ~static_cast<uint64_t>(0)}) {
        CAPTURE(theta);
        put_theta(*tested, theta);
        const auto& bytes = tested->bytes;
        CHECK_THROWS_AS(compact_theta_sketch::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
        CHECK_THROWS_AS(from_stream(bytes), std::invalid_argument);
        CHECK_THROWS_AS(wrapped_compact_theta_sketch::wrap(bytes.data(), bytes.size()), std::invalid_argument);
      }
    }

    CAPTURE(image.name);
    put_theta(no_entries, 1);
    put_theta(image, theta_constants::MAX_THETA);
    for (const auto* tested: {&image, &no_entries}) {
      const auto& bytes = tested->bytes;
      const uint64_t theta = tested == &image ? theta_constants::MAX_THETA : 1;
      REQUIRE(compact_theta_sketch::deserialize(bytes.data(), bytes.size()).get_theta64() == theta);
      REQUIRE(from_stream(bytes).get_theta64() == theta);
      REQUIRE(wrapped_compact_theta_sketch::wrap(bytes.data(), bytes.size()).get_theta64() == theta);
    }
  }
}

TEST_CASE("theta sketch: tiny sampling probability gives a valid theta", "[theta_sketch]") {
  // p * MAX_THETA is below 1
  for (const float p: {1e-19f, 1e-30f, std::numeric_limits<float>::min()}) {
    CAPTURE(p);
    auto update_sketch = update_theta_sketch::builder().set_p(p).build();
    for (int i = 0; i < 2; ++i) { // as built, then after reset
      CAPTURE(i);
      update_sketch.update(1);
      REQUIRE_FALSE(update_sketch.is_empty());
      REQUIRE(update_sketch.get_num_retained() == 0);
      REQUIRE(update_sketch.get_theta64() == 1);
      REQUIRE(update_sketch.get_estimate() == 0);
      const auto bytes = update_sketch.compact().serialize();
      const auto sketch = compact_theta_sketch::deserialize(bytes.data(), bytes.size());
      REQUIRE_FALSE(sketch.is_empty());
      REQUIRE(sketch.get_theta64() == 1);
      update_sketch.reset();
    }
  }
}

} /* namespace datasketches */
