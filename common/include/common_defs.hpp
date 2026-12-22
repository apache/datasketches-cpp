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

#ifndef _COMMON_DEFS_HPP_
#define _COMMON_DEFS_HPP_

#include <cmath>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <memory>
#include <iostream>
#include <random>
#include <chrono>
#include <thread>
#include <type_traits>
#include <vector>

/// DataSketches namespace
namespace datasketches {

static const uint64_t DEFAULT_SEED = 9001;

enum resize_factor { X1 = 0, X2, X4, X8 };

template<typename A> using string = std::basic_string<char, std::char_traits<char>, typename std::allocator_traits<A>::template rebind_alloc<char>>;

// common random declarations
namespace random_utils {
  static std::random_device rd; // possibly unsafe in MinGW with GCC < 9.2
  static thread_local std::mt19937_64 rand(rd());
  static thread_local std::uniform_real_distribution<> next_double(0.0, 1.0);
  static thread_local std::uniform_int_distribution<uint64_t> next_uint64(0, UINT64_MAX);

  // thread-safe random bit
  static thread_local std::independent_bits_engine<std::mt19937, 1, uint32_t>
    random_bit(static_cast<uint32_t>(std::chrono::system_clock::now().time_since_epoch().count()
      + std::hash<std::thread::id>{}(std::this_thread::get_id())));

  inline void override_seed(uint64_t s) {
    rand.seed(s);
  }
}

// utility function to hide unused compiler warning
// usually has no additional cost
template<typename T> void unused(T&&...) {}

// The argument for constructing a T from a U, where the caller asked for the conversion.
// Between arithmetic types the conversion is explicit, so that a narrowing one (double to float)
// gives no compiler warning. Any other type is passed through: T is constructed directly from it.
template<typename T, typename U, typename std::enable_if<
    std::is_arithmetic<T>::value && std::is_arithmetic<typename std::decay<U>::type>::value, int>::type = 0>
constexpr T convert_arg(U&& value) noexcept {
  return static_cast<T>(value);
}
template<typename T, typename U, typename std::enable_if<
    !(std::is_arithmetic<T>::value && std::is_arithmetic<typename std::decay<U>::type>::value), int>::type = 0>
constexpr U&& convert_arg(U&& value) noexcept {
  return static_cast<U&&>(value);
}

// A normalized rank must be from 0 to 1. NaN fails every comparison, so it needs its own test.
static inline void check_normalized_rank(double rank) {
  if (std::isnan(rank) || rank < 0.0 || rank > 1.0) {
    throw std::invalid_argument("normalized rank must be from 0 to 1, but was " + std::to_string(rank));
  }
}

// common helping functions
// TODO: find a better place for them

constexpr uint8_t log2(uint32_t n) {
  return (n > 1) ? 1 + log2(n >> 1) : 0;
}

constexpr uint8_t lg_size_from_count(uint32_t n, double load_factor) {
  return log2(n) + ((n > static_cast<uint32_t>((1 << (log2(n) + 1)) * load_factor)) ? 2 : 1);
}

// stream helpers to hide casts
template<typename T>
static inline T read(std::istream& is) {
  T value;
  is.read(reinterpret_cast<char*>(&value), sizeof(T));
  return value;
}

template<typename T>
static inline void read(std::istream& is, T* ptr, size_t size_bytes) {
  is.read(reinterpret_cast<char*>(ptr), size_bytes);
}

template<typename T>
static inline void write(std::ostream& os, T value) {
  os.write(reinterpret_cast<const char*>(&value), sizeof(T));
}

template<typename T>
static inline void write(std::ostream& os, const T* ptr, size_t size_bytes) {
  os.write(reinterpret_cast<const char*>(ptr), size_bytes);
}

template<typename T>
T byteswap(T value) {
  char* ptr = static_cast<char*>(static_cast<void*>(&value));
  const int len = sizeof(T);
  for (size_t i = 0; i < len / 2; ++i) {
    std::swap(ptr[i], ptr[len - i - 1]);
  }
  return value;
}

template<typename T>
static inline T read_big_endian(std::istream& is) {
  T value;
  is.read(reinterpret_cast<char*>(&value), sizeof(T));
  return byteswap(value);
}

// A stream cannot say how many bytes remain, so a size or count read from a stream is not trusted
// before the data it describes has arrived. These helpers read that data in chunks and grow the storage
// as it arrives, so that a count the stream does not hold cannot cause a large allocation.

// the number of items of type T read from a stream at a time (about 64 KB)
template<typename T>
constexpr size_t stream_chunk_items() {
  return sizeof(T) >= 65536 ? 1 : 65536 / sizeof(T);
}

// Appends num items of a trivially copyable type T, read from the stream, to a container such as
// std::vector or std::basic_string, growing it as the data arrives. It stops at the first failed read,
// so the caller must check the stream afterwards.
template<typename Container>
void read_in_chunks(std::istream& is, Container& container, size_t num,
    const typename Container::value_type& fill = typename Container::value_type()) {
  using T = typename Container::value_type;
  const size_t max_chunk = stream_chunk_items<T>();
  while (num > 0 && is.good()) {
    const size_t chunk = num < max_chunk ? num : max_chunk;
    const size_t old_size = container.size();
    container.resize(old_size + chunk, fill);
    is.read(reinterpret_cast<char*>(&container[old_size]), chunk * sizeof(T));
    num -= chunk;
  }
}

// Appends num items, deserialized from the stream with the given SerDe, to a std::vector,
// growing it as the data arrives. It stops at the first chunk after which the stream has failed,
// since a SerDe need not throw on a failed read, so the caller must check the stream afterwards.
template<typename T, typename A, typename SerDe>
void deserialize_in_chunks(std::istream& is, const SerDe& sd, std::vector<T, A>& items, size_t num) {
  if (num == 0) return;
  const size_t max_chunk = stream_chunk_items<T>() < num ? stream_chunk_items<T>() : num;
  A alloc(items.get_allocator());
  T* chunk_items = alloc.allocate(max_chunk);
  try {
    while (num > 0 && is.good()) {
      const size_t chunk = num < max_chunk ? num : max_chunk;
      // serde::deserialize constructs the items in allocated storage, or none of them if it throws
      sd.deserialize(is, chunk_items, static_cast<unsigned>(chunk));
      try {
        for (size_t i = 0; i < chunk; ++i) items.push_back(std::move(chunk_items[i]));
      } catch (...) {
        for (size_t i = 0; i < chunk; ++i) chunk_items[i].~T();
        throw;
      }
      for (size_t i = 0; i < chunk; ++i) chunk_items[i].~T();
      num -= chunk;
    }
  } catch (...) {
    alloc.deallocate(chunk_items, max_chunk);
    throw;
  }
  alloc.deallocate(chunk_items, max_chunk);
}

// wrapper for iterators to implement operator-> returning temporary value
template<typename T>
class return_value_holder {
public:
  return_value_holder(T value): value_(value) {}
  const T* operator->() const { return std::addressof(value_); }
private:
  T value_;
};

} // namespace

#endif // _COMMON_DEFS_HPP_
