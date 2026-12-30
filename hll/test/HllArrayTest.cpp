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

#include "hll.hpp"
#include "HllUtil.hpp"

#include <cmath>
#include <cstring>
#include <exception>
#include <limits>
#include <sstream>
#include <stdexcept>
#include <catch2/catch.hpp>

namespace datasketches {

static double get_double(const hll_sketch::vector_bytes& image, size_t offset) {
  double value;
  std::memcpy(&value, image.data() + offset, sizeof(value));
  return value;
}

static void set_double(hll_sketch::vector_bytes& image, size_t offset, double value) {
  std::memcpy(image.data() + offset, &value, sizeof(value));
}

static void testComposite(uint8_t lgK, const target_hll_type tgtHllType, const int n) {
  hll_union u(lgK);
  hll_sketch sk(lgK, tgtHllType);
  for (int i = 0; i < n; ++i) {
    u.update(i);
    sk.update(i);
  }
  u.update(sk); // merge
  hll_sketch res = u.get_result(target_hll_type::HLL_8);
  double est = res.get_composite_estimate();
  REQUIRE(sk.get_composite_estimate() == est);
}

TEST_CASE("hll array: check composite estimate", "[hll_array]") {
  testComposite(4, target_hll_type::HLL_8, 10000);
  testComposite(5, target_hll_type::HLL_8, 10000);
  testComposite(6, target_hll_type::HLL_8, 10000);
  testComposite(13, target_hll_type::HLL_8, 10000);
}

static void serializeDeserialize(uint8_t lgK, target_hll_type tgtHllType, const int n) {
  hll_sketch sk1(lgK, tgtHllType);

  for (int i = 0; i < n; ++i) {
    sk1.update(i);
  }
  //REQUIRE(sk1.getCurrentMode() == CurMode::HLL);

  double est1 = sk1.get_estimate();
  REQUIRE(est1 == Approx(n).margin(n * 0.03));

  // serialize as compact and updatable, deserialize, compare estimates are exact
  std::stringstream ss(std::ios::in | std::ios::out | std::ios::binary);
  sk1.serialize_compact(ss);
  hll_sketch sk2 = hll_sketch::deserialize(ss);
  REQUIRE(sk1.get_estimate() == sk2.get_estimate());

  ss.clear();
  sk1.serialize_updatable(ss);
  sk2 = hll_sketch::deserialize(ss);
  REQUIRE(sk1.get_estimate() == sk2.get_estimate());

  sk1.reset();
  REQUIRE(sk1.get_estimate() == 0.0);
}

TEST_CASE("hll array: check serialize deserialize", "[hll_array]") {
  uint8_t lgK = 4;
  int n = 8;
  serializeDeserialize(lgK, HLL_4, n);
  serializeDeserialize(lgK, HLL_6, n);
  serializeDeserialize(lgK, HLL_8, n);

  lgK = 15;
  n = (((1 << (lgK - 3))*3)/4) + 100;
  serializeDeserialize(lgK, HLL_4, n);
  serializeDeserialize(lgK, HLL_6, n);
  serializeDeserialize(lgK, HLL_8, n);

  lgK = 21;
  n = (((1 << (lgK - 3))*3)/4) + 1000;
  serializeDeserialize(lgK, HLL_4, n);
  serializeDeserialize(lgK, HLL_6, n);
  serializeDeserialize(lgK, HLL_8, n);
}

TEST_CASE("hll array: check is compact", "[hll_array]") {
  hll_sketch sk(4);
  for (int i = 0; i < 8; ++i) {
    sk.update(i);
  }
  REQUIRE_FALSE(sk.is_compact());
}

TEST_CASE("hll array: check corrupt bytearray", "[hll_array]") {
  uint8_t lgK = 8;
  hll_sketch sk1(lgK, HLL_8);
  for (int i = 0; i < 50; ++i) {
    sk1.update(i);
  }
  auto sketchBytes = sk1.serialize_compact();
  uint8_t* bytes = sketchBytes.data();
  const size_t size = sketchBytes.size();

  bytes[hll_constants::PREAMBLE_INTS_BYTE] = 0;
  REQUIRE_THROWS_AS(hll_sketch::deserialize(bytes, size), std::invalid_argument);
  REQUIRE_THROWS_AS(HllArray<std::allocator<uint8_t>>::newHll(bytes, size, std::allocator<uint8_t>()), std::invalid_argument);
  bytes[hll_constants::PREAMBLE_INTS_BYTE] = hll_constants::HLL_PREINTS;

  bytes[hll_constants::SER_VER_BYTE] = 0;
  REQUIRE_THROWS_AS(hll_sketch::deserialize(bytes, size), std::invalid_argument);
  bytes[hll_constants::SER_VER_BYTE] = hll_constants::SER_VER;

  bytes[hll_constants::FAMILY_BYTE] = 0;
  REQUIRE_THROWS_AS(hll_sketch::deserialize(bytes, size), std::invalid_argument);
  bytes[hll_constants::FAMILY_BYTE] = hll_constants::FAMILY_ID;

  uint8_t tmp = bytes[hll_constants::MODE_BYTE];
  bytes[hll_constants::MODE_BYTE] = 0x10; // HLL_6, LIST
  REQUIRE_THROWS_AS(hll_sketch::deserialize(bytes, size), std::invalid_argument);
  bytes[hll_constants::MODE_BYTE] = tmp;

  tmp = bytes[hll_constants::LG_ARR_BYTE];
  bytes[hll_constants::LG_ARR_BYTE] = 0;
  hll_sketch::deserialize(bytes, size);
  // should work fine despite the corruption
  bytes[hll_constants::LG_ARR_BYTE] = tmp;

  REQUIRE_THROWS_AS(hll_sketch::deserialize(bytes, size - 1), std::out_of_range);
  REQUIRE_THROWS_AS(hll_sketch::deserialize(bytes, 3), std::out_of_range);
}

TEST_CASE("hll array: rejects an HLL_8 register above 63", "[hll_array]") {
  hll_sketch sk(10, HLL_8);
  for (int i = 0; i < 10000; ++i) sk.update(i);
  REQUIRE(sk.get_estimate() > 0);
  for (bool compact: {true, false}) {
    CAPTURE(compact);
    auto bytes = compact ? sk.serialize_compact() : sk.serialize_updatable();
    REQUIRE(hll_sketch::deserialize(bytes.data(), bytes.size()).get_estimate() == sk.get_estimate());
    // the registers are at the end of an HLL_8 image
    const int last_value = bytes.back();
    REQUIRE(last_value < 32);
    for (uint8_t value: {64, 200, 255}) {
      CAPTURE(value);
      bytes.back() = value;
      REQUIRE_THROWS_AS(hll_sketch::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
      std::stringstream ss(std::ios::in | std::ios::out | std::ios::binary);
      ss.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
      REQUIRE_THROWS_AS(hll_sketch::deserialize(ss), std::invalid_argument);
    }
    // 63 is the largest valid value
    bytes.back() = 63;
    set_double(bytes, hll_constants::KXQ0_DOUBLE,
        get_double(bytes, hll_constants::KXQ0_DOUBLE) - std::ldexp(1.0, -last_value));
    set_double(bytes, hll_constants::KXQ1_DOUBLE, std::ldexp(1.0, -63));
    REQUIRE_NOTHROW(hll_sketch::deserialize(bytes.data(), bytes.size()));
  }
}

TEST_CASE("hll array: check corrupt stream", "[hll_array]") {
  uint8_t lgK = 6;
  hll_sketch sk1(lgK);
  for (int i = 0; i < 50; ++i) {
    sk1.update(i);
  }
  std::stringstream ss;
  sk1.serialize_compact(ss);

  ss.seekp(hll_constants::PREAMBLE_INTS_BYTE);
  ss.put(0);
  ss.seekg(0);
  REQUIRE_THROWS_AS(hll_sketch::deserialize(ss), std::invalid_argument);
  REQUIRE_THROWS_AS(HllArray<std::allocator<uint8_t>>::newHll(ss, std::allocator<uint8_t>()), std::invalid_argument);
  ss.seekp(hll_constants::PREAMBLE_INTS_BYTE);
  ss.put(hll_constants::HLL_PREINTS);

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

  ss.seekg(hll_constants::MODE_BYTE);
  auto tmp = ss.get();
  ss.seekp(hll_constants::MODE_BYTE);
  ss.put(0x11); // HLL_6, SET
  ss.seekg(0);
  REQUIRE_THROWS_AS(hll_sketch::deserialize(ss), std::invalid_argument);
  ss.seekp(hll_constants::MODE_BYTE);
  ss.put((char)tmp);

  ss.seekg(hll_constants::LG_ARR_BYTE);
  tmp = ss.get();
  ss.seekp(hll_constants::LG_ARR_BYTE);
  ss.put(0);
  ss.seekg(0);
  hll_sketch::deserialize(ss);
  // should work fine despite the corruption
  ss.seekp(hll_constants::LG_ARR_BYTE);
  ss.put((char)tmp);
}


TEST_CASE("hll array: aux count is checked against the target type", "[hll_array]") {
  for (const target_hll_type type : {HLL_6, HLL_8}) {
    hll_sketch sk(8, type);
    for (int i = 0; i < 1000; ++i) sk.update(i);
    auto bytes = sk.serialize_compact();
    const uint32_t aux_count = 1;
    std::memcpy(bytes.data() + hll_constants::AUX_COUNT_INT, &aux_count, sizeof(aux_count));
    // one compact aux entry after the registers: slot 1, value 20
    const uint32_t aux_entry = (20u << 26) | 1u;
    const uint8_t* entry_bytes = reinterpret_cast<const uint8_t*>(&aux_entry);
    bytes.insert(bytes.end(), entry_bytes, entry_bytes + sizeof(aux_entry));

    REQUIRE_THROWS_AS(hll_sketch::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
    std::stringstream ss;
    ss.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    REQUIRE_THROWS_AS(hll_sketch::deserialize(ss), std::invalid_argument);
  }
}

// finds an item that lands in the given slot of a sketch with lg_k = 4
// with a register value in [minimum, maximum]
static uint64_t item_for_slot(uint32_t slot, uint8_t minimum, uint8_t maximum) {
  for (uint64_t item = 0;; ++item) {
    HashState hash;
    HllUtil<>::hash(&item, sizeof(item), DEFAULT_SEED, hash);
    const uint32_t coupon = HllUtil<>::coupon(hash);
    if ((HllUtil<>::getLow26(coupon) & 15) == slot && HllUtil<>::getValue(coupon) >= minimum
        && HllUtil<>::getValue(coupon) <= maximum) return item;
  }
}

static hll_sketch deserialize_image(const hll_sketch::vector_bytes& image, bool stream) {
  if (!stream) return hll_sketch::deserialize(image.data(), image.size());
  std::stringstream ss;
  ss.write(reinterpret_cast<const char*>(image.data()), static_cast<std::streamsize>(image.size()));
  return hll_sketch::deserialize(ss);
}

static void set_hll4_slot(hll_sketch::vector_bytes& image, uint32_t slot, uint8_t value) {
  auto& byte = image[hll_constants::HLL_BYTE_ARR_START + slot / 2];
  byte = static_cast<uint8_t>((slot & 1) ? (byte & 15) | (value << 4) : (byte & 240) | value);
}

TEST_CASE("hll array: HLL_4 aux entries are checked against the registers", "[hll_array]") {
  const bool compact = GENERATE(false, true);
  const bool stream = GENERATE(false, true);
  CAPTURE(compact, stream);
  // every slot gets a small value, and slot 0 a value that needs an aux entry
  hll_sketch sketch(4, HLL_4);
  sketch.update(item_for_slot(0, 18, 63));
  for (uint32_t slot = 1; slot < 16; ++slot) sketch.update(item_for_slot(slot, 1, 1));
  auto image = compact ? sketch.serialize_compact() : sketch.serialize_updatable();
  uint32_t aux_count;
  std::memcpy(&aux_count, image.data() + hll_constants::AUX_COUNT_INT, sizeof(aux_count));
  REQUIRE(aux_count == 1);
  const size_t aux_start = hll_constants::HLL_BYTE_ARR_START + 8;
  size_t aux_offset = 0;
  for (size_t offset = aux_start; offset < image.size(); offset += sizeof(uint32_t)) {
    uint32_t pair;
    std::memcpy(&pair, image.data() + offset, sizeof(pair));
    if (pair != hll_constants::EMPTY) { aux_offset = offset; break; }
  }
  REQUIRE(aux_offset != 0);
  auto set_aux_pair = [&image, aux_offset](uint32_t slot, uint8_t value) {
    const uint32_t pair = HllUtil<>::pair(slot, value);
    std::memcpy(image.data() + aux_offset, &pair, sizeof(pair));
  };

  SECTION("accepts a valid image") {
    REQUIRE(deserialize_image(image, stream).get_estimate() == Approx(sketch.get_estimate()));
  }
  SECTION("rejects a register token without an aux entry") {
    set_hll4_slot(image, 1, hll_constants::AUX_TOKEN);
    REQUIRE_THROWS_AS(deserialize_image(image, stream), std::invalid_argument);
  }
  SECTION("rejects an aux entry for a slot without a token") {
    set_aux_pair(1, 18);
    REQUIRE_THROWS_AS(deserialize_image(image, stream), std::invalid_argument);
  }
  SECTION("rejects an aux value that fits in the register") {
    set_aux_pair(0, 14);
    REQUIRE_THROWS_AS(deserialize_image(image, stream), std::invalid_argument);
  }
  SECTION("rejects an aux slot outside configured range") {
    set_aux_pair(16, 18);
    REQUIRE_THROWS_AS(deserialize_image(image, stream), std::invalid_argument);
  }

  SECTION("accepts an aux entry at the last configured slot") {
    set_hll4_slot(image, 0, 0);
    set_hll4_slot(image, 15, hll_constants::AUX_TOKEN);
    uint32_t pair; // the same value, so that KxQ stays valid
    std::memcpy(&pair, image.data() + aux_offset, sizeof(pair));
    set_aux_pair(15, HllUtil<>::getValue(pair));

    REQUIRE_NOTHROW(deserialize_image(image, stream));
  }
  SECTION("rejects an aux table that is too large") {
    if (!compact) {
      image[hll_constants::LG_ARR_BYTE] = 6; // at most lg_k + 1
      image.resize(aux_start + (1 << 6) * sizeof(uint32_t), 0);
      REQUIRE_THROWS_AS(deserialize_image(image, stream), std::invalid_argument);
    }
  }
}

// Java 9.0.0 and 9.1.0 can write HLL_4 images with an aux count that is too high,
// or with an aux entry that is not needed anymore
TEST_CASE("hll array: unneeded HLL_4 aux entries are ignored", "[hll_array]") {
  const bool compact = GENERATE(false, true);
  const bool stream = GENERATE(false, true);
  const bool has_token = GENERATE(false, true);
  CAPTURE(compact, stream, has_token);
  hll_sketch sketch(4, HLL_4);
  if (has_token) sketch.update(item_for_slot(0, 18, 63));
  for (uint32_t slot = 0; slot < 16; ++slot) sketch.update(item_for_slot(slot, 1, 1));
  const auto valid = compact ? sketch.serialize_compact() : sketch.serialize_updatable();
  const size_t aux_start = hll_constants::HLL_BYTE_ARR_START + 8;
  const uint32_t aux_count = has_token ? 1 : 0;
  REQUIRE(valid.size() == aux_start + sizeof(uint32_t) * (compact ? aux_count : 4));
  auto set_aux_count = [](hll_sketch::vector_bytes& image, uint32_t count) {
    std::memcpy(image.data() + hll_constants::AUX_COUNT_INT, &count, sizeof(count));
  };
  auto check = [&](const hll_sketch::vector_bytes& image) {
    auto result = deserialize_image(image, stream);
    REQUIRE(result.serialize_updatable() == sketch.serialize_updatable());
    REQUIRE(result.serialize_compact() == sketch.serialize_compact());
    auto expected = sketch;
    for (int i = 0; i < 1000; ++i) { result.update(i); expected.update(i); }
    REQUIRE(result.serialize_updatable() == expected.serialize_updatable());
  };
  check(valid);

  SECTION("the count is too high") {
    auto image = valid;
    set_aux_count(image, aux_count + 2);
    if (compact && has_token) image.resize(image.size() + 2 * sizeof(uint32_t), 0);
    check(image);
  }
  SECTION("an entry for a slot without a token") {
    auto image = valid;
    set_aux_count(image, aux_count + 1);
    const uint32_t pair = HllUtil<>::pair(5, 15);
    if (compact) {
      if (!has_token) return; // then a compact image has no entries
      image.resize(image.size() + sizeof(pair));
      std::memcpy(image.data() + image.size() - sizeof(pair), &pair, sizeof(pair));
    } else {
      size_t offset = aux_start;
      uint32_t old_pair;
      while (std::memcpy(&old_pair, image.data() + offset, sizeof(old_pair)), old_pair != 0) offset += sizeof(old_pair);
      std::memcpy(image.data() + offset, &pair, sizeof(pair));
    }
    check(image);
  }
  SECTION("still rejected: the count is too low, or above the number of registers") {
    auto image = valid;
    if (has_token) {
      set_aux_count(image, 0);
      REQUIRE_THROWS_AS(deserialize_image(image, stream), std::invalid_argument);
    }
    for (const uint32_t count: {17u, 0x80000001u, 0xffffffffu}) {
      set_aux_count(image, count);
      REQUIRE_THROWS_AS(deserialize_image(image, stream), std::invalid_argument);
    }
  }
  SECTION("still rejected: two entries for one slot") {
    if (!has_token) return;
    auto image = hll_sketch::deserialize(valid.data(), valid.size()).serialize_compact();
    set_aux_count(image, 2);
    const hll_sketch::vector_bytes entry(image.end() - sizeof(uint32_t), image.end());
    image.insert(image.end(), entry.begin(), entry.end());
    REQUIRE_THROWS_AS(deserialize_image(image, stream), std::invalid_argument);
  }
  SECTION("still rejected: a second token without an entry") {
    if (!has_token) return;
    auto image = valid;
    set_aux_count(image, 2);
    if (compact) image.resize(image.size() + sizeof(uint32_t), 0);
    set_hll4_slot(image, 3, hll_constants::AUX_TOKEN);
    REQUIRE_THROWS_AS(deserialize_image(image, stream), std::invalid_argument);
  }
}

TEST_CASE("hll array: lg_k is checked", "[hll_array]") {
  const bool stream = GENERATE(false, true);
  const uint8_t lg_k = GENERATE(uint8_t(0), uint8_t(3), uint8_t(22), uint8_t(255));
  CAPTURE(stream, lg_k);
  hll_sketch sketch(8, HLL_8);
  for (int i = 0; i < 1000; ++i) sketch.update(i);
  auto image = sketch.serialize_compact();
  image[hll_constants::LG_K_BYTE] = lg_k;
  REQUIRE_THROWS_AS(deserialize_image(image, stream), std::invalid_argument);
}

TEST_CASE("hll array: accepts numAtCurMin equal to configK", "[hll_array]") {
  for (const target_hll_type type : {HLL_4, HLL_6, HLL_8}) {
    hll_sketch sketch(8, type, true);

    auto image = sketch.serialize_compact();

    uint32_t numAtCurMin = 0;
    std::memcpy(
        &numAtCurMin,
        image.data() + hll_constants::CUR_MIN_COUNT_INT,
        sizeof(numAtCurMin)
    );

    REQUIRE(numAtCurMin == 256);

    for (const bool stream : {false, true}) {
      CAPTURE(type, stream);

      REQUIRE_NOTHROW(deserialize_image(image, stream));
    }
  }
}

TEST_CASE("hll array: rejects numAtCurMin greater than configK", "[hll_array]") {
  for (const target_hll_type type : {HLL_4, HLL_6, HLL_8}) {
    hll_sketch sketch(8, type, true);

    auto image = sketch.serialize_compact();

    const uint32_t invalidNumAtCurMin = 257;

    std::memcpy(
        image.data() + hll_constants::CUR_MIN_COUNT_INT,
        &invalidNumAtCurMin,
        sizeof(invalidNumAtCurMin)
    );

    for (const bool stream : {false, true}) {
      CAPTURE(type, stream);

      REQUIRE_THROWS_AS(
          deserialize_image(image, stream),
          std::invalid_argument
      );
    }
  }
}

static hll_sketch::vector_bytes hll_image(target_hll_type type, int n, bool compact) {
  hll_sketch sketch(8, type);
  for (int i = 0; i < n; ++i) sketch.update(i);
  return compact ? sketch.serialize_compact() : sketch.serialize_updatable();
}

static uint32_t get_num_at_cur_min(const hll_sketch::vector_bytes& image) {
  uint32_t num;
  std::memcpy(&num, image.data() + hll_constants::CUR_MIN_COUNT_INT, sizeof(num));
  return num;
}

static void set_num_at_cur_min(hll_sketch::vector_bytes& image, uint32_t num) {
  std::memcpy(image.data() + hll_constants::CUR_MIN_COUNT_INT, &num, sizeof(num));
}

TEST_CASE("hll array: numAtCurMin is checked against the registers", "[hll_array]") {
  const target_hll_type type = GENERATE(HLL_4, HLL_6, HLL_8);
  const int n = GENERATE(100, 10000); // with and without zero registers
  const bool compact = GENERATE(false, true);
  const bool stream = GENERATE(false, true);
  CAPTURE(type, n, compact, stream);
  const auto valid = hll_image(type, n, compact);
  REQUIRE(deserialize_image(valid, stream).serialize_updatable() == hll_image(type, n, false));

  const uint32_t num = get_num_at_cur_min(valid);
  REQUIRE((num == 0) == (n == 10000 && type != HLL_4));
  for (const uint32_t bad : {0u, num - 1, num + 1, 256u}) {
    if (bad == num) continue;
    CAPTURE(bad);
    auto image = valid;
    set_num_at_cur_min(image, bad);
    REQUIRE_THROWS_AS(deserialize_image(image, stream), std::invalid_argument);
  }
}

// sets a register that is zero in the image
static void set_register(hll_sketch::vector_bytes& image, target_hll_type type, uint32_t slot, uint8_t value) {
  uint8_t* data = image.data() + hll_constants::HLL_BYTE_ARR_START;
  if (type == HLL_4) {
    set_hll4_slot(image, slot, value);
  } else if (type == HLL_6) {
    const uint32_t bits = static_cast<uint32_t>(value) << (slot * 6 % 8);
    data[slot * 6 / 8] |= static_cast<uint8_t>(bits & 0xff);
    data[slot * 6 / 8 + 1] |= static_cast<uint8_t>(bits >> 8);
  } else {
    data[slot] = value;
  }
}

TEST_CASE("hll array: every register position is counted", "[hll_array]") {
  // one register at a time is the only zero one, and each bit of the others is used.
  // 31 is the last value in KxQ0, and 63 the largest value.
  for (const target_hll_type type : {HLL_4, HLL_6, HLL_8}) {
    const auto empty = hll_sketch(4, type, true).serialize_updatable();
    for (uint32_t zero_slot = 0; zero_slot < 16; ++zero_slot) {
      for (const int value: {1, 2, 4, 8, 16, 31, 32, 63}) {
        if (type == HLL_4 && value > 8) break;
        CAPTURE(type, zero_slot, value);
        auto image = empty;
        for (uint32_t slot = 0; slot < 16; ++slot) {
          if (slot != zero_slot) set_register(image, type, slot, static_cast<uint8_t>(value));
        }
        // 15 of 16 registers have this value.
        const double kxq0 = 1 + (value < 32 ? std::ldexp(15.0, -value) : 0);
        const double kxq1 = value < 32 ? 0 : std::ldexp(15.0, -value);
        set_double(image, hll_constants::KXQ0_DOUBLE, kxq0);
        set_double(image, hll_constants::KXQ1_DOUBLE, kxq1);
        set_double(image, hll_constants::HIP_ACCUM_DOUBLE, 15);
        set_num_at_cur_min(image, 1);
        const auto bytes = hll_sketch::deserialize(image.data(), image.size()).serialize_updatable();
        REQUIRE(get_double(bytes, hll_constants::KXQ0_DOUBLE) == kxq0);
        REQUIRE(get_double(bytes, hll_constants::KXQ1_DOUBLE) == kxq1);
        set_num_at_cur_min(image, 2);
        REQUIRE_THROWS_AS(hll_sketch::deserialize(image.data(), image.size()), std::invalid_argument);
      }
    }
  }
}

TEST_CASE("hll array: HLL_4 must have a register at curMin", "[hll_array]") {
  const bool stream = GENERATE(false, true);
  auto image = hll_image(HLL_4, 100, true);
  uint32_t aux_count;
  std::memcpy(&aux_count, image.data() + hll_constants::AUX_COUNT_INT, sizeof(aux_count));
  REQUIRE(aux_count == 0);
  for (uint32_t slot = 0; slot < 256; ++slot) set_hll4_slot(image, slot, 1);
  set_num_at_cur_min(image, 0);
  REQUIRE_THROWS_AS(deserialize_image(image, stream), std::invalid_argument);
}

TEST_CASE("hll array: HLL_6 and HLL_8 images with curMin above 0", "[hll_array]") {
  const target_hll_type type = GENERATE(HLL_6, HLL_8);
  const bool stream = GENERATE(false, true);
  CAPTURE(type, stream);
  SECTION("accepted without zero registers, as written by earlier versions") {
    auto image = hll_image(type, 10000, true);
    const auto expected = deserialize_image(image, stream);
    image[hll_constants::HLL_CUR_MIN_BYTE] = 1;
    set_num_at_cur_min(image, 7); // out of date
    const auto sketch = deserialize_image(image, stream);
    REQUIRE(sketch.get_estimate() == expected.get_estimate());
    REQUIRE(sketch.get_composite_estimate() == expected.get_composite_estimate());
    REQUIRE(sketch.get_lower_bound(1) == expected.get_lower_bound(1));
  }
  SECTION("rejected with zero registers") {
    auto image = hll_image(type, 100, true);
    image[hll_constants::HLL_CUR_MIN_BYTE] = 1;
    REQUIRE_THROWS_AS(deserialize_image(image, stream), std::invalid_argument);
  }
}

TEST_CASE("hll array: an HLL_8 image with the rebuild flag is recomputed", "[hll_array]") {
  const target_hll_type type = GENERATE(HLL_4, HLL_6, HLL_8);
  const int n = GENERATE(100, 10000);
  const bool stream = GENERATE(false, true);
  CAPTURE(type, n, stream);
  const auto valid = hll_image(type, n, false);
  auto image = valid;
  image[hll_constants::FLAGS_BYTE] |= hll_constants::REBUILD_FLAG_MASK;
  set_num_at_cur_min(image, 5);
  const double kxq0 = 256; // as in an empty sketch
  std::memcpy(image.data() + hll_constants::KXQ0_DOUBLE, &kxq0, sizeof(kxq0));
  if (type == HLL_8) {
    REQUIRE(deserialize_image(image, stream).serialize_updatable() == valid);
  } else { // never written with this flag by a union
    REQUIRE_THROWS_AS(deserialize_image(image, stream), std::invalid_argument);
  }
}

TEST_CASE("hll array: KxQ is checked against the registers", "[hll_array]") {
  const target_hll_type type = GENERATE(HLL_4, HLL_6, HLL_8);
  const int n = GENERATE(100, 10000, 1000000); // with curMin above 0 in HLL_4, and with exceptions
  const bool compact = GENERATE(false, true);
  const bool stream = GENERATE(false, true);
  CAPTURE(type, n, compact, stream);
  const auto valid = hll_image(type, n, compact);
  const double kxq0 = get_double(valid, hll_constants::KXQ0_DOUBLE);
  const double kxq1 = get_double(valid, hll_constants::KXQ1_DOUBLE);
  REQUIRE(deserialize_image(valid, stream).serialize_updatable() == hll_image(type, n, false));

  SECTION("a wrong sum is rejected") {
    for (const double bad : {0.0, -kxq0, kxq0 - 1e-5, kxq0 + 1e-5, 256.0, 1e300,
        std::numeric_limits<double>::infinity(), std::numeric_limits<double>::quiet_NaN()}) {
      CAPTURE(bad);
      auto image = valid;
      set_double(image, hll_constants::KXQ0_DOUBLE, bad);
      REQUIRE_THROWS_AS(deserialize_image(image, stream), std::invalid_argument);
      image = valid;
      set_double(image, hll_constants::KXQ1_DOUBLE, bad == 0 ? 1.0 : bad);
      REQUIRE_THROWS_AS(deserialize_image(image, stream), std::invalid_argument);
    }
  }
  SECTION("a whole number moved from KxQ1 to KxQ0 is corrected") { // as written by earlier versions
    auto image = valid;
    set_double(image, hll_constants::KXQ0_DOUBLE, kxq0 + 3);
    set_double(image, hll_constants::KXQ1_DOUBLE, kxq1 - 3);
    REQUIRE(deserialize_image(image, stream).serialize_updatable() == hll_image(type, n, false));
  }
}

TEST_CASE("hll array: the HIP estimate is checked roughly", "[hll_array]") {
  const target_hll_type type = GENERATE(HLL_4, HLL_6, HLL_8);
  const int n = GENERATE(100, 10000);
  const bool stream = GENERATE(false, true);
  CAPTURE(type, n, stream);
  const auto valid = hll_image(type, n, true);
  const double kxq = get_double(valid, hll_constants::KXQ0_DOUBLE) + get_double(valid, hll_constants::KXQ1_DOUBLE);
  const double num_non_zeros = valid[hll_constants::HLL_CUR_MIN_BYTE] == 0 ? 256.0 - get_num_at_cur_min(valid) : 256.0;
  const double max_hip = 64.0 * (1 << hll_constants::MAX_LOG_K) * 256 / kxq;

  for (const double good : {num_non_zeros, max_hip}) {
    CAPTURE(good);
    auto image = valid;
    set_double(image, hll_constants::HIP_ACCUM_DOUBLE, good);
    REQUIRE(deserialize_image(image, stream).get_estimate() == good);
  }
  for (const double bad : {0.0, -1.0, num_non_zeros - 1, max_hip * 1.001, 1e300,
      std::numeric_limits<double>::infinity(), std::numeric_limits<double>::quiet_NaN()}) {
    CAPTURE(bad);
    auto image = valid;
    set_double(image, hll_constants::HIP_ACCUM_DOUBLE, bad);
    REQUIRE_THROWS_AS(deserialize_image(image, stream), std::invalid_argument);
    // the value is not used in an out-of-order sketch, and earlier Java versions can leave one there
    image[hll_constants::FLAGS_BYTE] |= hll_constants::OUT_OF_ORDER_FLAG_MASK;
    const auto sketch = deserialize_image(image, stream);
    REQUIRE(sketch.get_estimate() == sketch.get_composite_estimate());
  }
}

TEST_CASE("hll array: the KxQ tolerance depends on the registers above 31", "[hll_array]") {
  const bool stream = GENERATE(false, true);
  const uint8_t value = GENERATE(31, 32);
  const uint32_t num_registers = GENERATE(1, 3);
  CAPTURE(stream, value, num_registers);
  auto image = hll_sketch(8, HLL_8, true).serialize_updatable();
  for (uint32_t slot = 0; slot < num_registers; ++slot) image[hll_constants::HLL_BYTE_ARR_START + slot] = value;
  set_num_at_cur_min(image, 256 - num_registers);
  const double high = num_registers * std::ldexp(1.0, -value);
  const double kxq0 = 256.0 - num_registers + (value < 32 ? high : 0);
  const double kxq1 = value < 32 ? 0 : high;
  set_double(image, hll_constants::KXQ0_DOUBLE, kxq0);
  set_double(image, hll_constants::HIP_ACCUM_DOUBLE, num_registers);

  const double tolerance = value < 32 ? 0 : num_registers * std::ldexp(1.0, -30);
  for (const double sign : {-1.0, 1.0}) {
    CAPTURE(sign);
    set_double(image, hll_constants::KXQ1_DOUBLE, kxq1 + sign * tolerance);
    const auto result = deserialize_image(image, stream).serialize_updatable();
    REQUIRE(get_double(result, hll_constants::KXQ0_DOUBLE) == kxq0);
    REQUIRE(get_double(result, hll_constants::KXQ1_DOUBLE) == kxq1);
    set_double(image, hll_constants::KXQ1_DOUBLE, kxq1 + sign * (tolerance + std::ldexp(1.0, -40)));
    REQUIRE_THROWS_AS(deserialize_image(image, stream), std::invalid_argument);
  }
}

TEST_CASE("hll array: a union with a smaller lg_k keeps the HIP estimate", "[hll_array]") {
  // All the non-zero registers of the source are combined into 15 of the 16 registers of the result.
  const target_hll_type type = GENERATE(HLL_4, HLL_6, HLL_8);
  const bool compact = GENERATE(false, true);
  const bool stream = GENERATE(false, true);
  CAPTURE(type, compact, stream);
  const uint32_t k = 1 << 17;
  auto image = hll_sketch(17, HLL_8, true).serialize_updatable();
  double kxq = k;
  double hip = 0;
  uint32_t num_zeros = k;
  for (uint32_t slot = 0; slot < k; ++slot) {
    if ((slot & 15) == 0) continue;
    image[hll_constants::HLL_BYTE_ARR_START + slot] = 1;
    hip += k / kxq;
    kxq -= 0.5;
    --num_zeros;
  }
  set_num_at_cur_min(image, num_zeros);
  set_double(image, hll_constants::KXQ0_DOUBLE, kxq);
  set_double(image, hll_constants::HIP_ACCUM_DOUBLE, hip);

  hll_union u(4);
  u.update(deserialize_image(image, stream));
  const auto result = u.get_result(type);
  REQUIRE(result.get_lg_config_k() == 4);
  REQUIRE(result.get_estimate() == hip);
  const auto bytes = compact ? result.serialize_compact() : result.serialize_updatable();
  REQUIRE(deserialize_image(bytes, stream).get_estimate() == hip);
}

TEST_CASE("hll array: the HIP estimate is checked in an image with the rebuild flag", "[hll_array]") {
  const bool stream = GENERATE(false, true);
  auto image = hll_image(HLL_8, 1000, true);
  image[hll_constants::FLAGS_BYTE] |= hll_constants::REBUILD_FLAG_MASK;
  REQUIRE_NOTHROW(deserialize_image(image, stream));
  set_double(image, hll_constants::HIP_ACCUM_DOUBLE, 1e300);
  REQUIRE_THROWS_AS(deserialize_image(image, stream), std::invalid_argument);
}

TEST_CASE("hll array: HLL_4 register values above 63 are rejected", "[hll_array]") {
  const bool stream = GENERATE(false, true);
  const int cur_min = GENERATE(49, 50, 63, 64, 255);
  CAPTURE(stream, cur_min);
  auto image = hll_sketch(4, HLL_4, true).serialize_compact();
  for (uint32_t slot = 1; slot < 16; ++slot) set_hll4_slot(image, slot, 14);
  set_num_at_cur_min(image, 1);
  image[hll_constants::HLL_CUR_MIN_BYTE] = static_cast<uint8_t>(cur_min);
  set_double(image, hll_constants::KXQ0_DOUBLE, 0);
  set_double(image, hll_constants::KXQ1_DOUBLE, std::ldexp(1.0, -cur_min) + std::ldexp(15.0, -cur_min - 14));
  set_double(image, hll_constants::HIP_ACCUM_DOUBLE, 16);
  if (cur_min == 49) {
    REQUIRE_NOTHROW(deserialize_image(image, stream));
  } else {
    REQUIRE_THROWS_AS(deserialize_image(image, stream), std::invalid_argument);
  }
}

TEST_CASE("hll array: HLL_4 with an exception in most registers", "[hll_array]") {
  // the aux table grows when it is more than 75% full, so it can have 2^(lg_k + 1) slots
  hll_sketch sketch(4, HLL_4);
  // register 15 stays at 0, so the others are exceptions
  for (uint32_t slot = 0; slot < 15; ++slot) {
    sketch.update(item_for_slot(slot, 18, 63));
    for (const bool compact: {true, false}) {
      CAPTURE(slot, compact);
      const auto bytes = compact ? sketch.serialize_compact() : sketch.serialize_updatable();
      const auto from_bytes = hll_sketch::deserialize(bytes.data(), bytes.size());
      REQUIRE(from_bytes.get_estimate() == sketch.get_estimate());
      REQUIRE(from_bytes.serialize_compact() == sketch.serialize_compact());
      std::istringstream is(std::string(bytes.begin(), bytes.end()));
      const auto from_stream = hll_sketch::deserialize(is);
      REQUIRE(from_stream.get_estimate() == sketch.get_estimate());
      REQUIRE(from_stream.serialize_compact() == sketch.serialize_compact());
    }
  }
  REQUIRE(sketch.serialize_updatable()[hll_constants::LG_ARR_BYTE] == 5);
}

} /* namespace datasketches */
