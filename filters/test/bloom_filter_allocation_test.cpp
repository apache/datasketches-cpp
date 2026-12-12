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

#include <cstring>
#include <new>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

#include <catch2/catch.hpp>

#include "bloom_filter.hpp"
#include "test_type.hpp"
#include "test_allocator.hpp"
#include "stream_count_check.hpp"

namespace datasketches {

using bloom_filter_test_alloc = bloom_filter_alloc<test_allocator<test_type>>;
using alloc = test_allocator<test_type>;

TEST_CASE("bloom filter allocation test", "[bloom_filter][test_type]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  {
    int64_t num_items = 10000;
    double fpp = 0.01;
    uint64_t seed = bloom_filter_test_alloc::builder::generate_random_seed();
    auto bf1 = bloom_filter_test_alloc::builder::create_by_accuracy(num_items,
                                                                   fpp,
                                                                   seed,
                                                                   alloc(0));
    for (int i = 0; i < num_items; ++i) {
      if (num_items % 1 == 0) {
        bf1.update(std::to_string(i));
      } else {
        bf1.update(i);
      }
    }
    auto bytes1 = bf1.serialize(0);
    auto bf2 = bloom_filter_test_alloc::deserialize(bytes1.data(), bytes1.size(), 0);

    std::stringstream ss;
    bf1.serialize(ss);
    auto bf3 = bloom_filter_test_alloc::deserialize(ss, alloc(0));

    bf3.reset();
    for (int i = 0; i < num_items; ++i) {
      bf1.update(-1.0 * i);
    }

    bf3.union_with(bf1);

    auto bytes2 = bf3.serialize(0);
    auto bf4 = bloom_filter_test_alloc::deserialize(bytes2.data(), bytes2.size(), 0);

    auto bf5 = bloom_filter_test_alloc::wrap(bytes2.data(), bytes2.size(), 0);
    auto bf6 = bloom_filter_test_alloc::writable_wrap(bytes2.data(), bytes2.size(), 0);
  }
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}

TEST_CASE("bloom filter: truncated stream frees bit array", "[bloom_filter][test_type]") {
  test_allocator_total_bytes = 0;
  test_allocator_net_allocations = 0;
  {
    auto bf = bloom_filter_test_alloc::builder::create_by_accuracy(1000, 0.01, 12345, alloc(0));
    for (int i = 0; i < 100; ++i) bf.update(i);

    std::stringstream ss(std::ios::in | std::ios::out | std::ios::binary);
    bf.serialize(ss);
    std::string serialized = ss.str();
    serialized.resize(serialized.size() - 8);

    // bf is dirty, so num_bits_set validation is skipped and only the stream check catches truncation
    std::istringstream is(serialized, std::ios::in | std::ios::binary);
    REQUIRE_THROWS_AS(bloom_filter_test_alloc::deserialize(is, alloc(0)), std::runtime_error);

    std::istringstream is_throwing(serialized, std::ios::in | std::ios::binary);
    is_throwing.exceptions(std::ios::failbit | std::ios::badbit);
    REQUIRE_THROWS_AS(bloom_filter_test_alloc::deserialize(is_throwing, alloc(0)), std::ios_base::failure);
  }
  REQUIRE(test_allocator_total_bytes == 0);
  REQUIRE(test_allocator_net_allocations == 0);
}

namespace {

// The size in bytes that throwing_allocator was last asked for.
std::size_t last_requested_bytes = 0;

// Standard-conforming allocator that always fails: allocate() throws std::bad_alloc.
// It records the requested size first, so that tests can check it without allocating it.
template<typename T>
struct throwing_allocator {
  using value_type = T;
  throwing_allocator() = default;
  template<typename U> throwing_allocator(const throwing_allocator<U>&) {}
  T* allocate(std::size_t n) {
    last_requested_bytes = n * sizeof(T);
    throw std::bad_alloc();
  }
  void deallocate(T*, std::size_t) {}
  bool operator==(const throwing_allocator&) const { return true; }
  bool operator!=(const throwing_allocator&) const { return false; }
};

// A bloom filter whose allocator always throws std::bad_alloc.
using throwing_filter = bloom_filter_alloc<throwing_allocator<uint8_t>>;

// A serialized non-empty filter cut down to its 32-byte header, whose header says that its
// bit array has num_longs longs. Its count of bits set is 0, consistent with having no bits.
std::vector<uint8_t> header_only_image(uint32_t num_longs) {
  const size_t num_longs_offset = 16; // offsets in the serialized image, see serialize()
  const size_t num_bits_set_offset = 24;
  const size_t header_bytes = 32;
  const uint64_t num_bits_set = 0;

  auto bf = bloom_filter::builder::create_by_size(64, 3, 1234);
  bf.update(1);
  auto image = bf.serialize();
  image.resize(header_bytes);
  std::memcpy(image.data() + num_longs_offset, &num_longs, sizeof(num_longs));
  std::memcpy(image.data() + num_bits_set_offset, &num_bits_set, sizeof(num_bits_set));
  return image;
}

// the most bits a filter may have, as bloom_filter_alloc::MAX_FILTER_SIZE_BITS
const uint64_t max_filter_size_bits = (uint64_t(INT32_MAX) - 32) * sizeof(uint64_t);

} // namespace

TEST_CASE("bloom filter: allocation failure propagates std::bad_alloc", "[bloom_filter]") {
  const throwing_allocator<uint8_t> allocator;
  const uint64_t num_bits = 1024;
  const uint16_t num_hashes = 3;
  const uint64_t seed = 1234;

  REQUIRE_THROWS_AS(throwing_filter::builder::create_by_size(num_bits, num_hashes, seed, allocator),
                    std::bad_alloc);

  auto bf = bloom_filter::builder::create_by_size(num_bits, num_hashes, seed);
  bf.update(1);
  auto bytes = bf.serialize();
  REQUIRE_THROWS_AS(throwing_filter::deserialize(bytes.data(), bytes.size(), allocator),
                    std::bad_alloc);
  std::stringstream ss;
  bf.serialize(ss);
  REQUIRE_THROWS_AS(throwing_filter::deserialize(ss, allocator), std::bad_alloc);
}

TEST_CASE("bloom filter: the size of the bit array is computed in 64 bits", "[bloom_filter]") {
  // The header of an image says how many 64-bit longs its bit array has. 2^29 longs is 2^32 bytes.
  // Computed in 32 bits, that size would be 0, and deserialize() would call allocate(0).
  const uint32_t num_longs = uint32_t(1) << 29;

  // Precondition: computed in 32 bits, the size of this bit array really overflows to 0.
  const uint32_t num_bytes_in_32_bits = num_longs << 3;
  REQUIRE(num_bytes_in_32_bits == 0);

  // 2^29 longs is 2^35 bits, more than a filter may have, so both readers reject the header
  // before they allocate anything.
  REQUIRE(uint64_t(num_longs) * 64 > max_filter_size_bits);
  const auto image = header_only_image(num_longs);
  const throwing_allocator<uint8_t> allocator;
  last_requested_bytes = 0;
  REQUIRE_THROWS_AS(throwing_filter::deserialize(image.data(), image.size(), allocator), std::invalid_argument);
  const std::string image_string(reinterpret_cast<const char*>(image.data()), image.size());
  std::istringstream image_stream(image_string, std::ios::in | std::ios::binary);
  REQUIRE_THROWS_AS(throwing_filter::deserialize(image_stream, allocator), std::invalid_argument);
  REQUIRE(last_requested_bytes == 0);
}

TEST_CASE("bloom filter: stream reader allocates as the data arrives", "[bloom_filter][test_type]") {
  auto bf = bloom_filter_test_alloc::builder::create_by_accuracy(1000, 0.01, 12345, alloc(0));
  for (int i = 0; i < 100; ++i) bf.update(i);
  std::stringstream ss(std::ios::in | std::ios::out | std::ios::binary);
  bf.serialize(ss);
  check_stream_counts(ss.str(), [](std::istream& is) { bloom_filter_test_alloc::deserialize(is, alloc(0)); });

  // the largest bit array a filter may have, with none of it in the stream
  const uint32_t num_longs = static_cast<uint32_t>(max_filter_size_bits / 64);
  const auto image = header_only_image(num_longs);
  test_allocator_limit limit(64LL << 20);
  std::istringstream is(std::string(reinterpret_cast<const char*>(image.data()), image.size()),
      std::ios::in | std::ios::binary);
  REQUIRE_THROWS_AS(bloom_filter_test_alloc::deserialize(is, alloc(0)), std::runtime_error);
  REQUIRE(test_allocator_rejected == 0);
}

}
