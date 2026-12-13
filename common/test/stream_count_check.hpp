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

#ifndef STREAM_COUNT_CHECK_HPP
#define STREAM_COUNT_CHECK_HPP

#include <catch2/catch.hpp>
#include <algorithm>
#include <cstdint>
#include <cstring>
#include <sstream>
#include <string>
#include <vector>

#include "test_allocator.hpp"

namespace datasketches {

// limits the size of one test_allocator allocation while in scope
class test_allocator_limit {
public:
  explicit test_allocator_limit(long long max_bytes): saved_(test_allocator_max_bytes) {
    test_allocator_max_bytes = max_bytes;
    test_allocator_rejected = 0;
  }
  ~test_allocator_limit() { test_allocator_max_bytes = saved_; }
  test_allocator_limit(const test_allocator_limit&) = delete;
  test_allocator_limit& operator=(const test_allocator_limit&) = delete;
private:
  long long saved_;
};

// A stream cannot say how many bytes remain, so a stream reader must not allocate for a size or count
// before the data it describes has arrived. This writes a large 32-bit value at each offset of a valid
// stream image below prefix, cuts the stream a few bytes later, and deserializes it with the given function,
// which must use test_allocator. Whether or not it throws, it must not try to allocate more than 64 MB at once.
template<typename Deserialize>
void check_stream_counts(const std::string& image, Deserialize deserialize, size_t prefix = 64) {
  test_allocator_limit limit(64LL << 20);
  const uint32_t values[] = {0x7FFFFFFF, 0xFFFFFFFF};
  for (size_t offset = 0; offset + sizeof(uint32_t) <= image.size() && offset < prefix; ++offset) {
    for (uint32_t value: values) {
      std::string bytes = image;
      std::memcpy(&bytes[offset], &value, sizeof(value));
      bytes.resize(std::min(bytes.size(), offset + sizeof(value) + 16));
      std::istringstream is(bytes, std::ios::in | std::ios::binary);
      try {
        deserialize(is);
      } catch (...) {}
      CAPTURE(offset, value);
      REQUIRE(test_allocator_rejected == 0);
    }
  }
}

// A bytes reader knows the size of its input, so it must not allocate more than that input could hold.
// This writes a large 32-bit value at each offset of a valid image below prefix and deserializes the
// whole image with the given function, which must use test_allocator. Whether or not it throws, it must
// not try to allocate more than 64 MB at once.
template<typename Deserialize>
void check_byte_counts(const std::vector<uint8_t>& image, Deserialize deserialize, size_t prefix = 64) {
  test_allocator_limit limit(64LL << 20);
  const uint32_t values[] = {0x7FFFFFFF, 0xFFFFFFFF};
  for (size_t offset = 0; offset + sizeof(uint32_t) <= image.size() && offset < prefix; ++offset) {
    for (uint32_t value: values) {
      std::vector<uint8_t> bytes = image;
      std::memcpy(&bytes[offset], &value, sizeof(value));
      try {
        deserialize(bytes.data(), bytes.size());
      } catch (...) {}
      CAPTURE(offset, value);
      REQUIRE(test_allocator_rejected == 0);
    }
  }
}

} /* namespace datasketches */

#endif
