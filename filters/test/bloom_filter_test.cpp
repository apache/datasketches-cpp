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

#include <cstring>
#include <limits>

#include "bloom_filter.hpp"

namespace datasketches {

TEST_CASE("bloom_filter: invalid constructor args", "[bloom_filter]") {
  REQUIRE_THROWS_AS(bloom_filter::builder::create_by_size(0, 4), std::invalid_argument);
  REQUIRE_THROWS_AS(bloom_filter::builder::create_by_size(1ULL << 60, 4), std::invalid_argument);
  REQUIRE_THROWS_AS(bloom_filter::builder::create_by_size(65535, 0), std::invalid_argument);
}

TEST_CASE("bloom_filter: invalid target false positive probability", "[bloom_filter]") {
  const std::string message = "target false positive probability must be a valid probability strictly greater than 0.0";
  uint8_t bytes[64];
  for (const double fpp: {0.0, 1.1, std::numeric_limits<double>::quiet_NaN()}) {
    CAPTURE(fpp);
    REQUIRE_THROWS_WITH(bloom_filter::builder::suggest_num_hashes(fpp), message);
    REQUIRE_THROWS_WITH(bloom_filter::builder::suggest_num_filter_bits(100, fpp), message);
    REQUIRE_THROWS_WITH(bloom_filter::builder::create_by_accuracy(100, fpp), message);
    REQUIRE_THROWS_WITH(bloom_filter::builder::initialize_by_accuracy(bytes, sizeof(bytes), 100, fpp), message);
  }
}

TEST_CASE("bloom_filter: standard constructors", "[bloom_filter]") {
  uint64_t num_items = 4000;
  double fpp = 0.01;

  uint64_t num_bits = bloom_filter::builder::suggest_num_filter_bits(num_items, fpp);
  uint16_t num_hashes = bloom_filter::builder::suggest_num_hashes(num_items, num_bits);
  uint64_t seed = 89023;

  auto bf = bloom_filter::builder::create_by_size(num_bits, num_hashes, seed);
  uint64_t adjusted_num_bits = (num_bits + 63) & ~0x3F; // round up to the nearest multiple of 64
  REQUIRE(bf.get_capacity() == adjusted_num_bits);
  REQUIRE(bf.get_num_hashes() == num_hashes);
  REQUIRE(bf.get_seed() == seed);
  REQUIRE(bf.is_empty());

  // should match above
  bf = bloom_filter::builder::create_by_accuracy(num_items, fpp, seed);
  REQUIRE(bf.get_capacity() == adjusted_num_bits);
  REQUIRE(bf.get_num_hashes() == num_hashes);
  REQUIRE(bf.get_seed() == seed);
  REQUIRE(bf.is_empty());

  // same for initializing memory in-place
  size_t serialized_size_bytes = bloom_filter::get_serialized_size_bytes(num_bits);
  uint8_t* bytes = new uint8_t[serialized_size_bytes];

  bf = bloom_filter::builder::initialize_by_size(bytes, serialized_size_bytes, num_bits, num_hashes, seed);
  REQUIRE(bf.get_capacity() == adjusted_num_bits);
  REQUIRE(bf.get_num_hashes() == num_hashes);
  REQUIRE(bf.get_seed() == seed);
  REQUIRE(bf.is_empty());

  bf = bloom_filter::builder::initialize_by_accuracy(bytes, serialized_size_bytes, num_items, fpp, seed);
  REQUIRE(bf.get_capacity() == adjusted_num_bits);
  REQUIRE(bf.get_num_hashes() == num_hashes);
  REQUIRE(bf.get_seed() == seed);
  REQUIRE(bf.is_empty());

  delete [] bytes;
}

TEST_CASE("bloom_filter: basic operations", "[bloom_filter]") {
  uint64_t num_items = 5000;
  double fpp = 0.01;
  uint64_t seed = 4897301548054ULL;

  auto bf = bloom_filter::builder::create_by_accuracy(num_items, fpp, seed);
  REQUIRE(bf.is_empty());
  REQUIRE(bf.get_bits_used() == 0);

  for (uint64_t i = 0; i < num_items; ++i) {
    bf.query_and_update(i);
  }

  REQUIRE(!bf.is_empty());
  // filter is about 50% full at target capacity
  // since seed is fixed we expect an exact value every time
  // but leaving the approximate test in since that's more the "expectation"
  REQUIRE(bf.get_bits_used() == 24793); // exact value is not important but should be consistent
  REQUIRE(bf.get_bits_used() == Approx(0.5 * bf.get_capacity()).epsilon(0.05)); // just over 3.3% in practice

  uint32_t num_found = 0;
  for (uint64_t i = num_items; i < bf.get_capacity(); ++i) {
    if (bf.query(i)) {
      ++num_found;
    }
  }
  // fpp is average with significant variance -- even at 12% it would fail occasionally
  REQUIRE(num_found == 423);
  //REQUIRE(num_found == Approx((bf.get_capacity() - num_items) * fpp).epsilon(0.12));
  auto bytes = bf.serialize();

  // initialize in memory and run the same tests
  // also checking against the results from the first part
  uint8_t* bf_memory = new uint8_t[bytes.size()];
  auto bf2 = bloom_filter::builder::initialize_by_accuracy(bf_memory, bytes.size(), num_items, fpp, bf.get_seed());
  REQUIRE(bf2.is_empty());
  REQUIRE(bf2.get_bits_used() == 0);

  for (uint64_t i = 0; i < num_items; ++i) {
    bf2.query_and_update(i);
  }

  REQUIRE(!bf2.is_empty());
  REQUIRE(bf2.get_bits_used() == bf.get_bits_used()); // should exactly match above

  uint32_t num_found2 = 0;
  for (uint64_t i = num_items; i < bf2.get_capacity(); ++i) {
    if (bf2.query(i)) {
      ++num_found2;
    }
  }
  REQUIRE(num_found == num_found2); // should exactly match above
  auto bytes2 = bf2.serialize();

  REQUIRE(bytes.size() == bytes2.size());
  for (size_t i = 0; i < bytes.size(); ++i) {
    REQUIRE(bytes[i] == bytes2[i]);
  }

  // check that raw memory also matches serialized sketch
  const uint8_t* bf_bytes = bf2.get_wrapped_memory();
  REQUIRE(bf_bytes == bf_memory);
  for (size_t i = 0; i < bytes.size(); ++i) {
    REQUIRE(bf_bytes[i] == bytes[i]);
  }

  // ensure the filters reset properly
  bf.reset();
  REQUIRE(bf.is_empty());
  REQUIRE(bf.get_bits_used() == 0);

  bf2.reset();
  REQUIRE(bf2.is_empty());
  REQUIRE(bf2.get_bits_used() == 0);

  delete [] bf_memory;
}

TEST_CASE("bloom_filter: inversion", "[bloom_filter]") {
  uint64_t num_bits = 8192;
  uint16_t num_hashes = 3;

  auto bf = bloom_filter::builder::create_by_size(num_bits, num_hashes);

  uint64_t n = 500;
  for (uint64_t i = 0; i < n; ++i) {
    bf.update(i);
  }
  uint64_t num_bits_set = bf.get_bits_used();
  bf.invert();
  REQUIRE(bf.get_bits_used() == num_bits - num_bits_set);

  // original items should be mostly not-present
  uint32_t num_found = 0;
  for (uint64_t i = 0; i < n; ++i) {
    if (bf.query(i)) {
      ++num_found;
    }
  }
  REQUIRE(num_found < n / 10);

  // many other items should be "present"
  num_found = 0;
  for (uint64_t i = n; i < num_bits; ++i) {
    if (bf.query(i)) {
      ++num_found;
    }
  }
  REQUIRE(num_found > n);
}

TEST_CASE("bloom_filter: incompatible set operations", "[bloom_filter]") {
  uint64_t num_bits = 32768;
  uint16_t num_hashes = 4;

  auto bf1 = bloom_filter::builder::create_by_size(num_bits, num_hashes);

  // mismatched num bits
  auto bf2 = bloom_filter::builder::create_by_size(2 * num_bits, num_hashes);
  REQUIRE_THROWS_AS(bf1.union_with(bf2), std::invalid_argument);

  // mismatched num hashes
  auto bf3 = bloom_filter::builder::create_by_size(num_bits, 2 * num_hashes);
  REQUIRE_THROWS_AS(bf1.intersect(bf2), std::invalid_argument);

  // mismatched seed
  auto bf4 = bloom_filter::builder::create_by_size(num_bits, num_hashes, bf1.get_seed() + 1);
  REQUIRE_THROWS_AS(bf1.union_with(bf4), std::invalid_argument);
}

TEST_CASE("bloom_filter: basic union", "[bloom_filter]") {
  const uint64_t num_bits = 12288;
  const uint16_t num_hashes = 4;

  auto bf1 = bloom_filter::builder::create_by_size(num_bits, num_hashes);
  auto bf2 = bloom_filter::builder::create_by_size(num_bits, num_hashes, bf1.get_seed());

  const uint64_t n = 1000;
  const uint32_t max_item = 3 * n / 2 - 1;
  for (uint64_t i = 0; i < n; ++i) {
    bf1.query_and_update(i);
    bf2.update(n / 2 + i);
  }

  bf1.union_with(bf2);
  for (uint64_t i = 0; i < max_item; ++i) {
    REQUIRE(bf1.query(i));
  }

  uint32_t num_found = 0;
  for (uint64_t i = max_item; i < num_bits; ++i) {
    if (bf1.query(i)) {
      ++num_found;
    }
  }
  REQUIRE(num_found < num_bits / 10); // not being super strict
}

TEST_CASE("bloom_filter: basic intersection", "[bloom_filter]") {
  const uint64_t num_bits = 8192;
  const uint16_t num_hahes = 5;

  auto bf1 = bloom_filter::builder::create_by_size(num_bits, num_hahes);
  auto bf2 = bloom_filter::builder::create_by_size(num_bits, num_hahes, bf1.get_seed());

  const uint64_t n = 1024;
  const uint32_t max_item = 3 * n / 2 - 1;
  for (uint64_t i = 0; i < n; ++i) {
    bf1.update(i);
    bf2.update(n / 2 + i);
  }

  bf1.intersect(bf2);
  // overlap bit should all be set
  for (uint64_t i = n / 2; i < n; ++i) {
    REQUIRE(bf1.query(i));
  }

  uint32_t num_found = 0;
  for (uint64_t i = 0; i < n / 2; ++i) {
    if (bf1.query(i)) {
      ++num_found;
    }
  }
  for (uint64_t i = max_item; i < num_bits; ++i) {
    if (bf1.query(i)) {
      ++num_found;
    }
  }

  REQUIRE(num_found < num_bits / 10); // not being super strict
}

TEST_CASE("bloom_filter: empty serialization", "[bloom_filter]") {
  const uint64_t num_bits = 32769;
  const uint16_t num_hashes = 7;

  auto bf = bloom_filter::builder::create_by_size(num_bits, num_hashes);
  auto bytes = bf.serialize();
  REQUIRE(bytes.size() == bf.get_serialized_size_bytes());

  auto bf_bytes = bloom_filter::deserialize(bytes.data(), bytes.size());
  REQUIRE(bf.get_capacity() == bf_bytes.get_capacity());
  REQUIRE(bf.get_seed() == bf_bytes.get_seed());
  REQUIRE(bf.get_num_hashes() == bf_bytes.get_num_hashes());
  REQUIRE(bf_bytes.is_empty());

  std::stringstream ss(std::ios::in | std::ios::out | std::ios::binary);
  bf.serialize(ss);
  auto bf_stream = bloom_filter::deserialize(ss);
  REQUIRE(bf.get_capacity() == bf_stream.get_capacity());
  REQUIRE(bf.get_seed() == bf_stream.get_seed());
  REQUIRE(bf.get_num_hashes() == bf_stream.get_num_hashes());
  REQUIRE(bf_stream.is_empty());

  // read-only wrap should work
  auto bf_wrap = bloom_filter::wrap(bytes.data(), bytes.size());
  REQUIRE(bf.get_capacity() == bf_wrap.get_capacity());
  REQUIRE(bf.get_seed() == bf_wrap.get_seed());
  REQUIRE(bf.get_num_hashes() == bf_wrap.get_num_hashes());
  REQUIRE(bf_wrap.is_empty());

  // writable wrap should not
  REQUIRE_THROWS_AS(bloom_filter::writable_wrap(bytes.data(), bytes.size()), std::invalid_argument);
}

TEST_CASE("bloom_filter: a read-only wrap of an empty image is read-only", "[bloom_filter]") {
  const auto bytes = bloom_filter::builder::create_by_size(1024, 3, 1234).serialize();

  auto read_only = bloom_filter::wrap(bytes.data(), bytes.size());
  REQUIRE(read_only.is_read_only());
  REQUIRE_THROWS_AS(read_only.update(static_cast<uint64_t>(1)), std::logic_error);
  REQUIRE_THROWS_AS(read_only.query_and_update(static_cast<uint64_t>(1)), std::logic_error);
  REQUIRE_THROWS_AS(read_only.reset(), std::logic_error);
  REQUIRE(read_only.is_empty());
}

TEST_CASE("bloom_filter: non-empty serialization", "[bloom_filter]") {
  const uint64_t num_bits = 32768;
  const uint16_t num_hashes = 5;

  auto bf = bloom_filter::builder::create_by_size(num_bits, num_hashes);
  const uint64_t n = 1000;
  for (uint64_t i = 0; i < n; ++i) {
    bf.update(0.5 + i); // testing floats
  }

  // test more items without updating, assuming some false positives
  // so we can check that we get the same number of false positives
  // with the same query items
  uint64_t fp_count = 0;
  for (uint64_t i = n; i < num_bits; ++i) {
    fp_count += bf.query(0.5 + i) ? 1 : 0;
  }

  auto bytes = bf.serialize();
  REQUIRE(bytes.size() == bf.get_serialized_size_bytes());

  auto bf_bytes = bloom_filter::deserialize(bytes.data(), bytes.size());
  REQUIRE(bf.get_capacity() == bf_bytes.get_capacity());
  REQUIRE(bf.get_seed() == bf_bytes.get_seed());
  REQUIRE(bf.get_num_hashes() == bf_bytes.get_num_hashes());
  REQUIRE(!bf_bytes.is_empty());
  REQUIRE(bf.is_memory_owned());
  uint64_t fp_count_bytes = 0;
  for (uint64_t i = 0; i < num_bits; ++i) {
    bool val = bf_bytes.query(0.5 + i);
    if (i < n)
      REQUIRE(val);
    else if (val)
      ++fp_count_bytes;
  }
  REQUIRE(fp_count_bytes == fp_count);

  std::stringstream ss(std::ios::in | std::ios::out | std::ios::binary);
  bf.serialize(ss);
  auto bf_stream = bloom_filter::deserialize(ss);
  REQUIRE(bf.get_capacity() == bf_stream.get_capacity());
  REQUIRE(bf.get_seed() == bf_stream.get_seed());
  REQUIRE(bf.get_num_hashes() == bf_stream.get_num_hashes());
  REQUIRE(!bf_stream.is_empty());
  REQUIRE(bf_stream.is_memory_owned());
  uint64_t fp_count_stream = 0;
  for (uint64_t i = 0; i < num_bits; ++i) {
    bool val = bf_stream.query(0.5 + i);
    if (i < n)
      REQUIRE(val);
    else if (val)
      ++fp_count_stream;
  }
  REQUIRE(fp_count_stream == fp_count);

  // read-only wrap
  auto bf_wrap = bloom_filter::wrap(bytes.data(), bytes.size());
  REQUIRE(bf.get_capacity() == bf_wrap.get_capacity());
  REQUIRE(bf.get_seed() == bf_wrap.get_seed());
  REQUIRE(bf.get_num_hashes() == bf_wrap.get_num_hashes());
  REQUIRE(!bf_wrap.is_empty());
  REQUIRE(!bf_wrap.is_memory_owned());
  uint64_t fp_count_wrap = 0;
  for (uint64_t i = 0; i < num_bits; ++i) {
    bool val = bf_wrap.query(0.5 + i);
    if (i < n)
      REQUIRE(val);
    else if (val)
      ++fp_count_wrap;
  }
  REQUIRE(fp_count_wrap == fp_count);
  REQUIRE_THROWS_AS(bf_wrap.update(-1.0), std::logic_error);
  REQUIRE_THROWS_AS(bf_wrap.query_and_update(-2.0), std::logic_error);
  REQUIRE_THROWS_AS(bf_wrap.reset(), std::logic_error);

  // writable wrap
  auto bf_writable = bloom_filter::writable_wrap(bytes.data(), bytes.size());
  REQUIRE(bf.get_capacity() == bf_writable.get_capacity());
  REQUIRE(bf.get_seed() == bf_writable.get_seed());
  REQUIRE(bf.get_num_hashes() == bf_writable.get_num_hashes());
  REQUIRE(!bf_writable.is_empty());
  REQUIRE(!bf_writable.is_memory_owned());
  uint64_t fp_count_writable = 0;
  for (uint64_t i = 0; i < num_bits; ++i) {
    bool val = bf_writable.query(0.5 + i);
    if (i < n)
      REQUIRE(val);
    else if (val)
      ++fp_count_writable;
  }
  REQUIRE(fp_count_writable == fp_count);

  REQUIRE(!bf_writable.query(-1.0));
  bf_writable.update(-1.0);
  REQUIRE(bf_writable.query(-1.0));

  // not good memory management to do this, but because we wrapped the same bytes as both
  // read-only and writable, that update should have changed the read-only version, too
  REQUIRE(bf_wrap.query(-1.0));
}

TEST_CASE("bloom_filter: inconsistent num bits set is rejected", "[bloom_filter]") {
  const size_t num_bits_set_offset = 24;

  auto bf = bloom_filter::builder::create_by_accuracy(100, 0.01);
  bf.update("apple");
  bf.update("banana");
  const uint64_t actual_bits_set = bf.get_bits_used();
  REQUIRE(actual_bits_set > 1);

  const uint64_t invalid_counts[] = {0, actual_bits_set - 1, actual_bits_set + 1};
  for (const uint64_t serialized_count: invalid_counts) {
    auto bytes = bf.serialize();
    std::memcpy(bytes.data() + num_bits_set_offset, &serialized_count, sizeof(serialized_count));

    REQUIRE_THROWS_AS(bloom_filter::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
    REQUIRE_THROWS_AS(bloom_filter::wrap(bytes.data(), bytes.size()), std::invalid_argument);
    REQUIRE_THROWS_AS(bloom_filter::writable_wrap(bytes.data(), bytes.size()), std::invalid_argument);

    const std::string serialized(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    std::istringstream is(serialized, std::ios::in | std::ios::binary);
    REQUIRE_THROWS_AS(bloom_filter::deserialize(is), std::invalid_argument);
  }
}

TEST_CASE("bloom_filter: truncated empty stream is rejected", "[bloom_filter]") {
  auto bf = bloom_filter::builder::create_by_size(32769, 7);
  std::stringstream ss(std::ios::in | std::ios::out | std::ios::binary);
  bf.serialize(ss);
  const std::string serialized = ss.str();
  REQUIRE(serialized.size() == bf.get_serialized_size_bytes());

  for (size_t len = 4; len < serialized.size(); ++len) {
    std::istringstream is(serialized.substr(0, len), std::ios::in | std::ios::binary);
    REQUIRE_THROWS_AS(bloom_filter::deserialize(is), std::runtime_error);
  }
}

TEST_CASE("bloom_filter: image with zero bit array length is rejected", "[bloom_filter]") {
  const size_t num_longs_offset = 16;
  const size_t num_bits_set_offset = 24;

  auto bf = bloom_filter::builder::create_by_size(64, 3);
  bf.update("apple");
  auto bytes = bf.serialize();
  // a non-empty image whose bit array has 0 longs, with a count of bits set consistent with that
  const uint32_t num_longs = 0;
  const uint64_t num_bits_set = 0;
  std::memcpy(bytes.data() + num_longs_offset, &num_longs, sizeof(num_longs));
  std::memcpy(bytes.data() + num_bits_set_offset, &num_bits_set, sizeof(num_bits_set));

  REQUIRE_THROWS_AS(bloom_filter::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
  REQUIRE_THROWS_AS(bloom_filter::wrap(bytes.data(), bytes.size()), std::invalid_argument);
  REQUIRE_THROWS_AS(bloom_filter::writable_wrap(bytes.data(), bytes.size()), std::invalid_argument);

  const std::string serialized(reinterpret_cast<const char*>(bytes.data()), bytes.size());
  std::istringstream is(serialized, std::ios::in | std::ios::binary);
  REQUIRE_THROWS_AS(bloom_filter::deserialize(is), std::invalid_argument);

  // an empty image with 0 longs is rejected too
  auto empty_bytes = bloom_filter::builder::create_by_size(64, 3).serialize();
  std::memcpy(empty_bytes.data() + num_longs_offset, &num_longs, sizeof(num_longs));
  REQUIRE_THROWS_AS(bloom_filter::deserialize(empty_bytes.data(), empty_bytes.size()), std::invalid_argument);
  REQUIRE_THROWS_AS(bloom_filter::wrap(empty_bytes.data(), empty_bytes.size()), std::invalid_argument);
  const std::string empty_serialized(reinterpret_cast<const char*>(empty_bytes.data()), empty_bytes.size());
  std::istringstream empty_is(empty_serialized, std::ios::in | std::ios::binary);
  REQUIRE_THROWS_AS(bloom_filter::deserialize(empty_is), std::invalid_argument);
}

TEST_CASE("bloom_filter: non-empty image header is checked", "[bloom_filter]") {
  const size_t prelongs_offset = 0;
  const size_t num_hashes_offset = 4;

  auto bf = bloom_filter::builder::create_by_size(64, 3);
  bf.update("apple");
  const auto good = bf.serialize();

  auto check_rejected = [](std::vector<uint8_t> bytes) {
    REQUIRE_THROWS_AS(bloom_filter::deserialize(bytes.data(), bytes.size()), std::invalid_argument);
    REQUIRE_THROWS_AS(bloom_filter::wrap(bytes.data(), bytes.size()), std::invalid_argument);
    REQUIRE_THROWS_AS(bloom_filter::writable_wrap(bytes.data(), bytes.size()), std::invalid_argument);
    const std::string serialized(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    std::istringstream is(serialized, std::ios::in | std::ios::binary);
    REQUIRE_THROWS_AS(bloom_filter::deserialize(is), std::invalid_argument);
  };

  SECTION("empty preamble length") {
    // only the empty preamble's 24 bytes: the number of bits set would be read past the end
    std::vector<uint8_t> bytes(good.begin(), good.begin() + 24);
    bytes[prelongs_offset] = 3;
    check_rejected(bytes);
    // with the whole image, the preamble length still has to match
    bytes.assign(good.begin(), good.end());
    bytes[prelongs_offset] = 3;
    check_rejected(bytes);
  }

  SECTION("no hash functions") {
    std::vector<uint8_t> bytes(good.begin(), good.end());
    const uint16_t num_hashes = 0;
    std::memcpy(bytes.data() + num_hashes_offset, &num_hashes, sizeof(num_hashes));
    check_rejected(bytes);
  }
}

TEST_CASE("bloom_filter: capacity is rounded up to a multiple of 64 bits", "[bloom_filter]") {
  // so the bit array of a filter is never shorter than 8 bytes
  REQUIRE(bloom_filter::builder::create_by_size(1, 3).get_capacity() == 64);
  REQUIRE(bloom_filter::builder::create_by_size(63, 3).get_capacity() == 64);
  REQUIRE(bloom_filter::builder::create_by_size(64, 3).get_capacity() == 64);
  REQUIRE(bloom_filter::builder::create_by_size(65, 3).get_capacity() == 128);
}

TEST_CASE("bloom_filter: query_and_update after update leaves the count to be recounted", "[bloom_filter]") {
  auto bf = bloom_filter::builder::create_by_size(1024, 3, 1234);
  for (uint64_t i = 0; i < 10; ++i) {
    bf.update(i);
  }
  REQUIRE(bf.query_and_update(uint64_t(5))); // already present
  REQUIRE_FALSE(bf.is_empty());
  REQUIRE(bf.query(uint64_t(5)));

  bf.query_and_update(uint64_t(999));
  auto bytes = bf.serialize();
  auto copy = bloom_filter::deserialize(bytes.data(), bytes.size());
  REQUIRE(copy.get_bits_used() == bf.get_bits_used());
}

TEST_CASE("bloom_filter: an update through a writable wrap keeps the image valid", "[bloom_filter]") {
  auto bf = bloom_filter::builder::create_by_size(1024, 3, 1234);
  for (uint64_t i = 0; i < 10; ++i) {
    bf.update(i);
  }
  bf.get_bits_used(); // Now the image holds a count, not the dirty marker

  auto bytes = bf.serialize();
  auto writable = bloom_filter::writable_wrap(bytes.data(), bytes.size());
  writable.update(uint64_t(999));
  REQUIRE_NOTHROW(bloom_filter::wrap(bytes.data(), bytes.size()));

  writable.query_and_update(uint64_t(1000));
  REQUIRE_NOTHROW(bloom_filter::wrap(bytes.data(), bytes.size()));

  auto reader = bloom_filter::wrap(bytes.data(), bytes.size());
  REQUIRE(reader.query(uint64_t(999)));
  REQUIRE(reader.query(uint64_t(1000)));
  REQUIRE(reader.get_bits_used() == writable.get_bits_used());
}

TEST_CASE("bloom_filter: fill percentage", "[bloom_filter]") {
  auto bf = bloom_filter::builder::create_by_size(1024, 3, 123);
  REQUIRE(bf.get_fill_percentage() == 0);
  for (uint64_t i = 0; i < 100; ++i) bf.update(i);
  REQUIRE(bf.get_fill_percentage() == static_cast<double>(bf.get_bits_used()) / 1024);
  REQUIRE(bf.get_fill_percentage() > 0);
  REQUIRE(bf.get_fill_percentage() < 1);
  bf.reset();
  bf.invert();
  REQUIRE(bf.get_fill_percentage() == 1);
}

TEST_CASE("bloom_filter: difference", "[bloom_filter]") {
  const uint64_t num_bits = 8192;
  const uint16_t num_hashes = 5;
  const uint64_t seed = 123;
  auto bf = bloom_filter::builder::create_by_size(num_bits, num_hashes, seed);
  auto other = bloom_filter::builder::create_by_size(num_bits, num_hashes, seed);
  const auto unused = bloom_filter::builder::create_by_size(num_bits, num_hashes, seed);

  bf.difference(unused); // neither has allocated bits
  REQUIRE(bf.is_empty());

  for (uint64_t i = 0; i < 200; ++i) bf.update(i);
  for (uint64_t i = 150; i < 300; ++i) other.update(i);
  const auto bf_bytes = bf.serialize();
  const auto other_bytes = other.serialize();

  SECTION("both used") {
    auto both = bloom_filter::deserialize(bf_bytes.data(), bf_bytes.size());
    both.intersect(other);
    const uint64_t expected_bits_used = bf.get_bits_used() - both.get_bits_used();
    bf.difference(other);
    REQUIRE(bf.get_bits_used() == expected_bits_used);
    REQUIRE(other.serialize() == other_bytes);
    for (uint64_t i = 150; i < 300; ++i) REQUIRE_FALSE(bf.query(i)); // seen by other: never found
    uint64_t num_found = 0;
    for (uint64_t i = 0; i < 150; ++i) if (bf.query(i)) ++num_found;
    // about 9% of the bits are used in other, so about 0.91^5 = 63% of the items are kept
    REQUIRE(num_found > 60);
    REQUIRE(num_found < 150);
  }

  SECTION("other not used") {
    bf.difference(unused);
    REQUIRE(bf.serialize() == bf_bytes);
  }

  SECTION("this not used") {
    auto target = bloom_filter::builder::create_by_size(num_bits, num_hashes, seed);
    target.difference(other);
    REQUIRE(target.is_empty());
    REQUIRE(target.get_bits_used() == 0);
  }

  SECTION("itself") {
    bf.difference(bf);
    REQUIRE(bf.get_bits_used() == 0);
    REQUIRE(bf.is_empty());
  }

  SECTION("wrapped") {
    std::vector<uint8_t> bytes(bf_bytes.begin(), bf_bytes.end());
    auto writable = bloom_filter::writable_wrap(bytes.data(), bytes.size());
    writable.difference(other);
    bf.difference(other);
    REQUIRE(writable.get_bits_used() == bf.get_bits_used());
    auto from_memory = bloom_filter::deserialize(bytes.data(), bytes.size());
    REQUIRE(from_memory.get_bits_used() == bf.get_bits_used());
    for (uint64_t i = 0; i < 300; ++i) REQUIRE(from_memory.query(i) == bf.query(i));
  }

  SECTION("read only") {
    const auto original = bf_bytes;
    auto read_only = bloom_filter::wrap(bf_bytes.data(), bf_bytes.size());
    REQUIRE_THROWS_AS(bloom_filter(read_only).difference(other), std::logic_error);
    REQUIRE_THROWS_AS(bloom_filter(read_only).difference(unused), std::logic_error);
    // it can still be the other operand
    other.difference(read_only);
    for (uint64_t i = 0; i < 200; ++i) REQUIRE_FALSE(other.query(i));
    REQUIRE(bf_bytes == original);
  }

  SECTION("incompatible") {
    REQUIRE_THROWS_AS(bf.difference(bloom_filter::builder::create_by_size(num_bits, num_hashes, seed + 1)), std::invalid_argument);
    REQUIRE_THROWS_AS(bf.difference(bloom_filter::builder::create_by_size(num_bits, num_hashes + 1, seed)), std::invalid_argument);
    REQUIRE_THROWS_AS(bf.difference(bloom_filter::builder::create_by_size(num_bits + 64, num_hashes, seed)), std::invalid_argument);
    REQUIRE(bf.serialize() == bf_bytes);
  }
}

TEST_CASE("bloom_filter: set operations reject a read-only filter", "[bloom_filter]") {
  auto bf = bloom_filter::builder::create_by_size(1024, 3, 1234);
  auto other = bloom_filter::builder::create_by_size(1024, 3, 1234);
  const auto empty = bloom_filter::builder::create_by_size(1024, 3, 1234);
  for (uint64_t i = 0; i < 10; ++i) {
    bf.update(i);
    other.update(i + 5);
  }
  const auto bytes = bf.serialize();
  const auto original = bytes;

  auto read_only = bloom_filter::wrap(bytes.data(), bytes.size());
  REQUIRE(read_only.is_read_only());
  REQUIRE_THROWS_AS(read_only.union_with(other), std::logic_error);
  REQUIRE_THROWS_AS(read_only.union_with(empty), std::logic_error);
  REQUIRE_THROWS_AS(read_only.intersect(other), std::logic_error);
  REQUIRE_THROWS_AS(read_only.intersect(empty), std::logic_error);
  REQUIRE_THROWS_AS(read_only.invert(), std::logic_error);
  REQUIRE(bytes == original);

  // a read-only filter can still be the other operand
  REQUIRE_NOTHROW(other.union_with(read_only));
  for (uint64_t i = 0; i < 15; ++i) {
    REQUIRE(other.query(i));
  }
  REQUIRE_NOTHROW(other.intersect(read_only));
  REQUIRE(other.get_bits_used() == bf.get_bits_used());
  REQUIRE(bytes == original);
}

} // namespace datasketches
