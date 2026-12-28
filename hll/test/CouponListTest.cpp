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
#include <cstring>
#include <ostream>
#include <sstream>
#include <cmath>
#include <string>
#include <exception>
#include <stdexcept>
#include <vector>

#include "hll.hpp"
#include "CouponList.hpp"
#include "HllUtil.hpp"

namespace datasketches {

namespace {

void println_string(std::string str) {
  unused(str);
  //std::cout << str << std::endl;
}

} // namespace

TEST_CASE("coupon list: check iterator", "[coupon_list]") {
  uint8_t lgConfigK = 8;
  CouponList<std::allocator<uint8_t>> cl(lgConfigK, HLL_4, LIST, std::allocator<uint8_t>());
  for (uint8_t i = 1; i <= 7; ++i) { cl.couponUpdate(HllUtil<>::pair(i, i)); } // not hashes but distinct values
  const int mask = (1 << lgConfigK) - 1;
  int idx = 0;
  auto itr = cl.begin(false);
  while (itr != cl.end()) {
    int key = HllUtil<>::getLow26(*itr);
    int val = HllUtil<>::getValue(*itr);
    int slot = HllUtil<>::getLow26(*itr) & mask;
    std::ostringstream oss;
    oss << "Idx: " << idx << ", Key: " << key << ", Val: " << val
        << ", Slot: " << slot;
    println_string(oss.str());
    REQUIRE(val == idx + 1);
    ++itr;
    ++idx;
  }
}

TEST_CASE("coupon list: check duplicates and misc", "[coupon_list]") {
  uint8_t lgConfigK = 8;
  hll_sketch sk(lgConfigK);

  for (int i = 1; i <= 7; ++i) {
    sk.update(i);
    sk.update(i);
  }
  REQUIRE(sk.get_composite_estimate() == Approx(7.0).epsilon(0.1));

  sk.update(8);
  sk.update(8);
  REQUIRE(sk.get_composite_estimate() == Approx(8.0).epsilon(0.1));

  for (int i = 9; i <= 25; ++i) {
    sk.update(i);
    sk.update(i);
  }
  REQUIRE(sk.get_composite_estimate() == Approx(25.0).epsilon(0.1));

  double relErr = sk.get_rel_err(true, true, 4, 1);
  REQUIRE(relErr < 0.0);
}

static void serializeDeserialize(uint8_t lgK) {
  hll_sketch sk1(lgK);

  int u = (lgK < 8) ? 7 : (((1 << (lgK - 3))/ 4) * 3);
  for (int i = 0; i < u; ++i) {
    sk1.update(i);
  }
  double est1 = sk1.get_estimate();
  REQUIRE(est1 == Approx(u).margin(u * 1e-4));

  std::stringstream ss(std::ios::in | std::ios::out | std::ios::binary);
  sk1.serialize_compact(ss);
  hll_sketch sk2 = hll_sketch::deserialize(ss);
  double est2 = sk2.get_estimate();
  REQUIRE(est1 == est2);

  ss.str(std::string());
  ss.clear();

  sk1.serialize_updatable(ss);
  sk2 = hll_sketch::deserialize(ss);
  est2 = sk2.get_estimate();
  REQUIRE(est1 == est2);
}

TEST_CASE("coupon list: check serialize deserialize", "[coupon_list]") {
  serializeDeserialize(7);
  serializeDeserialize(21);
}

TEST_CASE("coupon list: check corrupt bytearray data", "[coupon_list]") {
  uint8_t lgK = 6;
  hll_sketch sk1(lgK);
  sk1.update(1);
  sk1.update(2);
  auto sketchBytes = sk1.serialize_compact();
  uint8_t* bytes = sketchBytes.data();
  const size_t size = sketchBytes.size();

  bytes[hll_constants::PREAMBLE_INTS_BYTE] = 0;
  REQUIRE_THROWS_AS(hll_sketch::deserialize(bytes, size), std::invalid_argument);
  REQUIRE_THROWS_AS(CouponList<std::allocator<uint8_t>>::newList(bytes, size, std::allocator<uint8_t>()), std::invalid_argument);

  bytes[hll_constants::PREAMBLE_INTS_BYTE] = hll_constants::LIST_PREINTS;

  bytes[hll_constants::SER_VER_BYTE] = 0;
  REQUIRE_THROWS_AS(hll_sketch::deserialize(bytes, size), std::invalid_argument);
  bytes[hll_constants::SER_VER_BYTE] = hll_constants::SER_VER;

  bytes[hll_constants::FAMILY_BYTE] = 0;
  REQUIRE_THROWS_AS(hll_sketch::deserialize(bytes, size), std::invalid_argument);
  bytes[hll_constants::FAMILY_BYTE] = hll_constants::FAMILY_ID;

  uint8_t tmp = bytes[hll_constants::MODE_BYTE];
  bytes[hll_constants::MODE_BYTE] = 0x01; // HLL_4, SET
  REQUIRE_THROWS_AS(hll_sketch::deserialize(bytes, size), std::invalid_argument);
  bytes[hll_constants::MODE_BYTE] = tmp;

  REQUIRE_THROWS_AS(hll_sketch::deserialize(bytes, size - 1), std::out_of_range);

  REQUIRE_THROWS_AS(hll_sketch::deserialize(bytes, 3), std::out_of_range);
}

TEST_CASE("coupon list: check corrupt stream data", "[coupon_list]") {
  uint8_t lgK = 6;
  hll_sketch sk1(lgK);
  sk1.update(1);
  sk1.update(2);
  std::stringstream ss;
  sk1.serialize_compact(ss);

  ss.seekp(hll_constants::PREAMBLE_INTS_BYTE);
  ss.put(0);
  ss.seekg(0);
  REQUIRE_THROWS_AS(hll_sketch::deserialize(ss), std::invalid_argument);
  REQUIRE_THROWS_AS(CouponList<std::allocator<uint8_t>>::newList(ss, std::allocator<uint8_t>()), std::invalid_argument);
  ss.seekp(hll_constants::PREAMBLE_INTS_BYTE);
  ss.put(hll_constants::LIST_PREINTS);

  ss.seekp(hll_constants::SER_VER_BYTE);
  ss.put(0);
  ss.seekg(0);
  REQUIRE_THROWS_AS(hll_sketch::deserialize(ss), std::invalid_argument);
  ss.seekp(hll_constants::SER_VER_BYTE);
  ss.put(hll_constants::SER_VER);

  ss.seekp(hll_constants::FAMILY_BYTE);
  ss.put(0);
  ss.seekg(0);
  REQUIRE_THROWS_AS(hll_sketch::deserialize(ss), std::invalid_argument);
  ss.seekp(hll_constants::FAMILY_BYTE);
  ss.put(hll_constants::FAMILY_ID);

  ss.seekp(hll_constants::MODE_BYTE);
  ss.put(0x22); // HLL_8, HLL
  ss.seekg(0);
  REQUIRE_THROWS_AS(hll_sketch::deserialize(ss), std::invalid_argument);
}

TEST_CASE("coupon list: rejects malformed coupon count in bytes", "[coupon_list]") {
  // Reject declared LIST counts at or beyond the fixed LIST capacity.
  uint8_t lgK = 8;
  hll_sketch sk1(lgK);
  sk1.update(1);
  sk1.update(2);
  const auto validBytes = sk1.serialize_compact();

  const uint8_t listCapacity = static_cast<uint8_t>(1u << hll_constants::LG_INIT_LIST_SIZE);
  const uint8_t malformedCount = listCapacity;
  auto sketchBytes = validBytes;
  // Keep the input long enough to validate the declared LIST count.
  const size_t requiredLen = hll_constants::LIST_INT_ARR_START
                             + malformedCount * sizeof(uint32_t);
  if (sketchBytes.size() < requiredLen) {
    sketchBytes.resize(requiredLen, 0);
  }
  sketchBytes[hll_constants::LIST_COUNT_BYTE] = malformedCount;

  REQUIRE_THROWS_AS(
      hll_sketch::deserialize(sketchBytes.data(), sketchBytes.size()),
      std::invalid_argument);
  REQUIRE_THROWS_AS(
      CouponList<std::allocator<uint8_t>>::newList(
          sketchBytes.data(), sketchBytes.size(), std::allocator<uint8_t>()),
      std::invalid_argument);
}

TEST_CASE("coupon list: rejects malformed coupon count in stream", "[coupon_list]") {
  uint8_t lgK = 8;
  hll_sketch sk1(lgK);
  sk1.update(1);
  sk1.update(2);

  const uint8_t listCapacity = static_cast<uint8_t>(1u << hll_constants::LG_INIT_LIST_SIZE);
  const uint8_t malformedCount = listCapacity;
  std::stringstream ss(std::ios::in | std::ios::out | std::ios::binary);
  sk1.serialize_compact(ss);

  const size_t requiredLen = hll_constants::LIST_INT_ARR_START
                             + malformedCount * sizeof(uint32_t);
  // Keep the stream long enough to validate the declared LIST count.
  ss.seekp(0, std::ios::end);
  const auto endPos = static_cast<size_t>(ss.tellp());
  if (endPos < requiredLen) {
    std::vector<char> pad(requiredLen - endPos, 0);
    ss.write(pad.data(), pad.size());
  }

  ss.seekp(hll_constants::LIST_COUNT_BYTE);
  ss.put(static_cast<char>(malformedCount));

  ss.clear();
  ss.seekg(0);
  REQUIRE_THROWS_AS(hll_sketch::deserialize(ss), std::invalid_argument);

  ss.clear();
  ss.seekg(0);
  REQUIRE_THROWS_AS(
      CouponList<std::allocator<uint8_t>>::newList(ss, std::allocator<uint8_t>()),
      std::invalid_argument);
}

TEST_CASE("coupon list: validates coupons", "[coupon_list]") {
  const bool compact = GENERATE(false, true);
  const bool stream = GENERATE(false, true);
  CAPTURE(compact, stream);
  hll_sketch sketch(8);
  for (int i = 0; i < 3; ++i) sketch.update(i);
  auto image = compact ? sketch.serialize_compact() : sketch.serialize_updatable();
  auto get_coupon = [&image](size_t i) {
    uint32_t coupon;
    std::memcpy(&coupon, image.data() + hll_constants::LIST_INT_ARR_START + i * sizeof(coupon), sizeof(coupon));
    return coupon;
  };
  auto set_coupon = [&image](size_t i, uint32_t coupon) {
    std::memcpy(image.data() + hll_constants::LIST_INT_ARR_START + i * sizeof(coupon), &coupon, sizeof(coupon));
  };
  auto deserialize = [&image, stream]() {
    if (!stream) return hll_sketch::deserialize(image.data(), image.size());
    std::istringstream input(std::string(image.begin(), image.end()));
    return hll_sketch::deserialize(input);
  };

  SECTION("accepts a valid image") {
    REQUIRE(deserialize().get_estimate() == Approx(3).margin(0.1));
  }
  SECTION("rejects an empty flag with a non-zero count") {
    image[hll_constants::FLAGS_BYTE] |= hll_constants::EMPTY_FLAG_MASK;
    REQUIRE_THROWS_AS(deserialize(), std::invalid_argument);
  }
  SECTION("rejects a duplicate coupon") {
    set_coupon(2, get_coupon(0));
    REQUIRE_THROWS_AS(deserialize(), std::invalid_argument);
  }
  SECTION("rejects a coupon with no value") {
    set_coupon(1, HllUtil<>::getLow26(get_coupon(1)));
    REQUIRE_THROWS_AS(deserialize(), std::invalid_argument);
  }
  SECTION("rejects an empty slot among the counted coupons") {
    set_coupon(1, hll_constants::EMPTY);
    REQUIRE_THROWS_AS(deserialize(), std::invalid_argument);
  }
}

TEST_CASE("coupon list: count must match the occupied slots", "[coupon_list]") {
  const bool stream = GENERATE(false, true);
  const int occupied = GENERATE(range(0, 9));
  const int count = GENERATE(range(0, 8));
  CAPTURE(stream, occupied, count);
  auto image = hll_sketch(11).serialize_updatable();
  image[hll_constants::FLAGS_BYTE] &= static_cast<uint8_t>(~hll_constants::EMPTY_FLAG_MASK);
  image[hll_constants::LIST_COUNT_BYTE] = static_cast<uint8_t>(count);
  for (int i = 0; i < occupied; ++i) {
    const uint32_t coupon = HllUtil<>::pair(i + 1, 5);
    std::memcpy(image.data() + hll_constants::LIST_INT_ARR_START + i * sizeof(coupon), &coupon, sizeof(coupon));
  }
  auto deserialize = [&image, stream]() {
    if (!stream) return hll_sketch::deserialize(image.data(), image.size());
    std::istringstream input(std::string(image.begin(), image.end()));
    return hll_sketch::deserialize(input);
  };
  if (occupied == count) {
    const auto bytes = deserialize().serialize_compact();
    REQUIRE(bytes.size() == hll_constants::LIST_INT_ARR_START + count * sizeof(uint32_t));
  } else {
    REQUIRE_THROWS_AS(deserialize(), std::invalid_argument);
  }
}

// Java writes such an image for a sketch that wraps a compact image
TEST_CASE("coupon list: reads an updatable image with empty slots between coupons", "[coupon_list]") {
  const bool stream = GENERATE(false, true);
  const int n = GENERATE(range(1, 8));
  CAPTURE(stream, n);
  hll_sketch expected(11);
  for (int i = 0; i < n; ++i) expected.update(i);
  const auto packed = expected.serialize_updatable();

  auto image = packed; // coupons in the last slots, in the same order
  const size_t num_bytes = n * sizeof(uint32_t);
  std::fill(image.begin() + hll_constants::LIST_INT_ARR_START, image.end(), static_cast<uint8_t>(0));
  std::memcpy(image.data() + image.size() - num_bytes, packed.data() + hll_constants::LIST_INT_ARR_START, num_bytes);

  std::istringstream input(std::string(image.begin(), image.end()));
  auto sketch = stream ? hll_sketch::deserialize(input) : hll_sketch::deserialize(image.data(), image.size());
  REQUIRE(sketch.serialize_updatable() == packed);

  // the coupons are known to the sketch, so updating with the same values changes nothing
  for (int i = 0; i < n; ++i) sketch.update(i);
  REQUIRE(sketch.serialize_updatable() == packed);

  hll_union u(11);
  u.update(sketch);
  REQUIRE(u.get_estimate() == Approx(n).margin(0.1));
}

} /* namespace datasketches */
