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

#ifndef COUNT_MIN_IMPL_HPP_
#define COUNT_MIN_IMPL_HPP_

#include <algorithm>
#include <cmath>
#include <iomanip>
#include <random>
#include <sstream>

#include "MurmurHash3.h"
#include "count_min.hpp"
#include "xxhash64.h"
#include "memory_operations.hpp"

namespace datasketches {

template<typename W, typename A>
count_min_sketch<W,A>::count_min_sketch(uint8_t num_hashes, uint32_t num_buckets, uint64_t seed, const A& allocator):
count_min_sketch(num_hashes, num_buckets, seed, SERIAL_VERSION_2, allocator)
{}

template<typename W, typename A>
count_min_sketch<W,A>::count_min_sketch(uint8_t num_hashes, uint32_t num_buckets, uint64_t seed, uint8_t serial_version,
    const A& allocator):
// the table is allocated by the first update or merge with a non-empty sketch: an empty sketch holds none
count_min_sketch(num_hashes, num_buckets, seed, serial_version, 0, std::vector<W, A>(allocator), allocator)
{}

template<typename W, typename A>
count_min_sketch<W,A>::count_min_sketch(uint8_t num_hashes, uint32_t num_buckets, uint64_t seed, uint8_t serial_version,
    W total_weight, std::vector<W, A>&& table, const A& allocator):
_allocator(allocator),
_serial_version(serial_version),
_num_hashes(num_hashes),
_num_buckets(num_buckets),
_sketch_array(std::move(table)),
_seed(seed),
_total_weight(total_weight),
hash_seeds(_allocator) {
  check_parameters(num_hashes, num_buckets, serial_version);

  hash_seeds.reserve(num_hashes);
  if (serial_version == SERIAL_VERSION_1) {
    // legacy row seeds: these depend on the C++ standard library
    std::default_random_engine rng(static_cast<std::default_random_engine::result_type>(_seed));
    std::uniform_int_distribution<uint64_t> extra_hash_seeds(0, std::numeric_limits<uint64_t>::max());
    for (uint64_t i=0; i < num_hashes; ++i) {
      hash_seeds.push_back(extra_hash_seeds(rng) + _seed); // Adds the global seed to all hash functions.
    }
  } else {
    // rowSeed[i] = XXH64(LE64(i), seed = seed), see the Count-Min format specification in datasketches-tck
    for (uint64_t i=0; i < num_hashes; ++i) {
      hash_seeds.push_back(XXHash64::hash(&i, sizeof(i), _seed));
    }
  }
}

template<typename W, typename A>
uint8_t count_min_sketch<W,A>::get_serial_version() const {
  return _serial_version;
}

template<typename W, typename A>
uint8_t count_min_sketch<W,A>::get_num_hashes() const {
  return _num_hashes;
}

template<typename W, typename A>
uint32_t count_min_sketch<W,A>::get_num_buckets() const {
   return _num_buckets;
}

template<typename W, typename A>
uint64_t count_min_sketch<W,A>::get_seed() const {
  return _seed;
}

template<typename W, typename A>
double count_min_sketch<W,A>::get_relative_error() const {
  return exp(1.0) / static_cast<double>(_num_buckets);
}

template<typename W, typename A>
W count_min_sketch<W,A>::get_total_weight() const {
  return _total_weight;
}

template<typename W, typename A>
uint32_t count_min_sketch<W,A>::suggest_num_buckets(double relative_error) {
  /*
   * Function to help users select a number of buckets for a given error.
   * TODO: Change this when we use only power of 2 buckets.
   */
  if (relative_error < 0 || std::isnan(relative_error)) {
    throw std::invalid_argument("Relative error must be at least 0.");
  }
  constexpr uint32_t max_num_buckets = (1 << 30) - 1; // the most that check_parameters accepts, with 1 hash
  if (relative_error == 0.) return max_num_buckets; // no finite number of buckets is enough
  return static_cast<uint32_t>(std::min(ceil(exp(1.0) / relative_error), static_cast<double>(max_num_buckets)));
}

template<typename W, typename A>
uint8_t count_min_sketch<W,A>::suggest_num_hashes(double confidence) {
  /*
   * Function to help users select a number of hashes for a given confidence
   * e.g. confidence = 1 - failure probability
   * failure probability == delta in the literature.
   */
  if (confidence < 0. || confidence > 1.0 || std::isnan(confidence)) {
    throw std::invalid_argument("Confidence must be between 0 and 1.0 (inclusive).");
  }
  if (confidence == 1.0) return MAX_NUM_HASHES; // no finite number of hashes is enough
  return static_cast<uint8_t>(std::max(1.0, std::min(ceil(log(1.0 / (1.0 - confidence))), static_cast<double>(MAX_NUM_HASHES))));
}

template<typename W, typename A>
template<typename F>
void count_min_sketch<W,A>::foreach_hash_location(const void* item, size_t size, F callback) const {
  /*
   * Computes the hash locations for the input item using the original hashing
   * scheme from [1].
   * Generate _num_hashes separate hashes from calls to murmurmhash.
   * This could be optimized by keeping both of the 64bit parts of the hash
   * function, rather than generating a new one for every level.
   *
   *
   * Postscript.
   * Note that a tradeoff can be achieved over the update time and space
   * complexity of the sketch by using a combinatorial hashing scheme from
   * https://github.com/Claudenw/BloomFilter/wiki/Bloom-Filters----An-overview
   * https://www.eecs.harvard.edu/~michaelm/postscripts/tr-02-05.pdf
   */
  uint64_t bucket_index;

  uint64_t hash_seed_index = 0;
  for (const auto &it: hash_seeds) {
    if (_serial_version == SERIAL_VERSION_1) {
      HashState hashes;
      MurmurHash3_x64_128(item, size, it, hashes); // ? BEWARE OVERFLOW.
      bucket_index = hashes.h1 % _num_buckets;
    } else {
      // the shift clears the top bit, so that languages with signed 64-bit integers get the same bucket
      bucket_index = (XXHash64::hash(item, size, it) >> 1) % _num_buckets;
    }
    callback((hash_seed_index * _num_buckets) + bucket_index);
    hash_seed_index += 1;
  }
}

template<typename W, typename A>
W count_min_sketch<W,A>::get_estimate(uint64_t item) const {return get_estimate(&item, sizeof(item));}

template<typename W, typename A>
W count_min_sketch<W,A>::get_estimate(int64_t item) const {return get_estimate(&item, sizeof(item));}

template<typename W, typename A>
W count_min_sketch<W,A>::get_estimate(const std::string& item) const {
  if (item.empty()) { return 0; } // Empty strings are not inserted into the sketch.
  return get_estimate(item.c_str(), item.length());
}

template<typename W, typename A>
W count_min_sketch<W,A>::get_estimate(const void* item, size_t size) const {
  /*
   * Returns the estimated frequency of the item
   */
  if (size == 0) { return 0; } // empty items are not inserted into the sketch
  if (_sketch_array.empty()) { return 0; } // no table yet: every count is 0
  W estimate = std::numeric_limits<W>::max();
  foreach_hash_location(item, size, [this, &estimate](uint64_t h) {
    estimate = std::min(estimate, _sketch_array[h]);
  });
  return estimate;
}

template<typename W, typename A>
void count_min_sketch<W,A>::update(uint64_t item, W weight) {
  update(&item, sizeof(item), weight);
}

template<typename W, typename A>
void count_min_sketch<W,A>::update(int64_t item, W weight) {
  update(&item, sizeof(item), weight);
}

template<typename W, typename A>
void count_min_sketch<W,A>::update(const std::string& item, W weight) {
  if (item.empty()) { return; }
  update(item.c_str(), item.length(), weight);
}

template<typename W, typename A>
void count_min_sketch<W,A>::update(const void* item, size_t size, W weight) {
  /*
   * Gets the item's hash locations and then increments the sketch in those
   * locations by the weight.
   */
  if (size == 0) { return; } // empty items are ignored
  allocate_table();
  _total_weight += absolute_weight(weight, std::is_unsigned<W>());
  foreach_hash_location(item, size, [this, weight](uint64_t h) {
    _sketch_array[h] += weight;
  });
}

template<typename W, typename A>
W count_min_sketch<W,A>::get_upper_bound(uint64_t item) const {return get_upper_bound(&item, sizeof(item));}

template<typename W, typename A>
W count_min_sketch<W,A>::get_upper_bound(int64_t item) const {return get_upper_bound(&item, sizeof(item));}

template<typename W, typename A>
W count_min_sketch<W,A>::get_upper_bound(const std::string& item) const {
  if (item.empty()) { return 0; } // Empty strings are not inserted into the sketch.
  return get_upper_bound(item.c_str(), item.length());
}

template<typename W, typename A>
W count_min_sketch<W,A>::get_upper_bound(const void* item, size_t size) const {
  return get_estimate(item, size);
}

template<typename W, typename A>
W count_min_sketch<W,A>::get_lower_bound(uint64_t item) const {return get_lower_bound(&item, sizeof(item));}

template<typename W, typename A>
W count_min_sketch<W,A>::get_lower_bound(int64_t item) const {return get_lower_bound(&item, sizeof(item));}

template<typename W, typename A>
W count_min_sketch<W,A>::get_lower_bound(const std::string& item) const {
  if (item.empty()) { return 0; } // Empty strings are not inserted into the sketch.
  return get_lower_bound(item.c_str(), item.length());
}

template<typename W, typename A>
W count_min_sketch<W,A>::get_lower_bound(const void* item, size_t size) const {
  const W estimate = get_estimate(item, size);
  const W total_weight = get_total_weight();
  if (is_nonpositive(estimate, std::is_unsigned<W>()) || is_nonpositive(total_weight, std::is_unsigned<W>())) {
    return estimate;
  }
  const W error = static_cast<W>(get_relative_error() * static_cast<double>(total_weight));
  return estimate > error ? static_cast<W>(estimate - error) : static_cast<W>(0);
}

template<typename W, typename A>
void count_min_sketch<W,A>::merge(const count_min_sketch &other_sketch) {
  /*
  * Merges this sketch into other_sketch sketch by elementwise summing of buckets
  */
  if (this == &other_sketch) { throw std::invalid_argument( "Cannot merge a sketch with itself." ); }

  bool acceptable_config =
    (get_num_hashes() == other_sketch.get_num_hashes())   &&
    (get_num_buckets() == other_sketch.get_num_buckets()) &&
    (get_seed() == other_sketch.get_seed());
  if (!acceptable_config) { throw std::invalid_argument( "Incompatible sketch configuration." ); }
  if (get_serial_version() != other_sketch.get_serial_version()) {
    // the two versions hash items into different buckets
    throw std::invalid_argument("Cannot merge sketches with different serial versions: "
                                + std::to_string(get_serial_version()) + " and "
                                + std::to_string(other_sketch.get_serial_version()));
  }

  // a sketch with no table yet adds nothing
  if (other_sketch._sketch_array.empty()) { return; }
  if (_sketch_array.empty()) {
    // copies the counters only: assigning the vector could also replace this sketch's allocator
    _sketch_array.assign(other_sketch._sketch_array.begin(), other_sketch._sketch_array.end());
  } else {
    // Merge step - iterate over the other vector and add the weights to this sketch
    auto it = _sketch_array.begin(); // This is a std::vector iterator.
    auto other_it = other_sketch._sketch_array.begin();
    while (it != _sketch_array.end()) {
      *it += *other_it;
      ++it;
      ++other_it;
    }
  }
  _total_weight += other_sketch.get_total_weight();
}

template<typename W, typename A>
void count_min_sketch<W,A>::allocate_table() {
  if (_sketch_array.empty()) {
    _sketch_array.resize(static_cast<size_t>(_num_hashes) * _num_buckets, 0);
  }
}

// Iterators
template<typename W, typename A>
typename count_min_sketch<W,A>::const_iterator count_min_sketch<W,A>::begin() const {
  return _sketch_array.begin();
}

template<typename W, typename A>
typename count_min_sketch<W,A>::const_iterator count_min_sketch<W,A>::end() const {
return _sketch_array.end();
}

template<typename W, typename A>
void count_min_sketch<W,A>::serialize(std::ostream& os) const {
  serialize_to([&os](const void* data, size_t size) {
    os.write(static_cast<const char*>(data), size);
  });
}

template<typename Sink, typename T>
static inline void write_count_min_value(Sink& sink, size_t& bytes_written, const T& value) {
  sink(&value, sizeof(value));
  bytes_written += sizeof(value);
}

template<typename W, typename A>
template<typename Sink>
size_t count_min_sketch<W,A>::serialize_to(Sink&& sink) const {
  size_t bytes_written = 0;

  // Long 0
  //const uint8_t preamble_longs = is_empty() ? PREAMBLE_LONGS_SHORT : PREAMBLE_LONGS_FULL;
  const uint8_t preamble_longs = PREAMBLE_LONGS_SHORT;
  const uint8_t ser_ver = _serial_version;
  const uint8_t family_id = FAMILY_ID;
  const uint8_t flags_byte = (is_empty() ? 1 << flags::IS_EMPTY : 0);
  const uint32_t unused32 = NULL_32;
  write_count_min_value(sink, bytes_written, preamble_longs);
  write_count_min_value(sink, bytes_written, ser_ver);
  write_count_min_value(sink, bytes_written, family_id);
  write_count_min_value(sink, bytes_written, flags_byte);
  write_count_min_value(sink, bytes_written, unused32);

  // Long 1
  const uint32_t nbuckets = _num_buckets;
  const uint8_t nhashes = _num_hashes;
  const uint16_t seed_hash(compute_seed_hash(_seed));
  const uint8_t unused8 =  NULL_8;
  write_count_min_value(sink, bytes_written, nbuckets);
  write_count_min_value(sink, bytes_written, nhashes);
  write_count_min_value(sink, bytes_written, seed_hash);
  write_count_min_value(sink, bytes_written, unused8);
  if (is_empty()) { return bytes_written; } // sketch is empty, no need to write further bytes.

  // Long 2
  const W t_weight = _total_weight;
  write_count_min_value(sink, bytes_written, t_weight);

  // Long 3 onwards: remaining bytes are consumed by writing the weight and the array values.
  const size_t sketch_array_bytes = sizeof(W) * _sketch_array.size();
  if (sketch_array_bytes > 0) {
    sink(_sketch_array.data(), sketch_array_bytes);
    bytes_written += sketch_array_bytes;
  }

  return bytes_written;
}

template<typename W, typename A>
void count_min_sketch<W,A>::check_parameters(uint8_t num_hashes, uint32_t num_buckets, uint8_t serial_version) {
  // version 1 images written by C++ may have up to 255 rows
  const uint8_t max_num_hashes = serial_version == SERIAL_VERSION_1 ? UINT8_MAX : MAX_NUM_HASHES;
  if (num_hashes < 1 || num_hashes > max_num_hashes) {
    throw std::invalid_argument("The number of hashes must be in [1, " + std::to_string(max_num_hashes) + "], actual "
                                + std::to_string(num_hashes));
  }
  if (num_buckets < 3) {
    throw std::invalid_argument("Using fewer than 3 buckets incurs relative error greater than 1.");
  }

  // This check is to ensure later compatibility with a Java implementation whose maximum size can only
  // be 2^31-1.  We check only against 2^30 for simplicity.
  if (static_cast<uint64_t>(num_buckets) * num_hashes >= 1 << 30) {
    throw std::invalid_argument("These parameters generate a sketch that exceeds 2^30 elements."
                                "Try reducing either the number of buckets or the number of hash functions.");
  }
}

template<typename W, typename A>
auto count_min_sketch<W,A>::deserialize(std::istream& is, uint64_t seed, const A& allocator) -> count_min_sketch {

  // First 8 bytes are 4 bytes of preamble and 4 unused bytes.
  const auto preamble_longs = read<uint8_t>(is);
  const auto serial_version = read<uint8_t>(is);
  const auto family_id = read<uint8_t>(is);
  const auto flags_byte = read<uint8_t>(is);
  read<uint32_t>(is); // 4 unused bytes

  check_header_validity(preamble_longs, serial_version, family_id);

  // Sketch parameters
  const auto nbuckets = read<uint32_t>(is);
  const auto nhashes = read<uint8_t>(is);
  const auto seed_hash = read<uint16_t>(is);
  read<uint8_t>(is); // 1 unused byte

  if (seed_hash != compute_seed_hash(seed)) {
    throw std::invalid_argument("Incompatible seed hashes: " + std::to_string(seed_hash) + ", "
                                + std::to_string(compute_seed_hash(seed)));
  }
  const bool is_empty = (flags_byte & (1 << flags::IS_EMPTY)) > 0;
  // an empty image declares its table and carries none, so it gets a table of zeros
  if (is_empty) return count_min_sketch(nhashes, nbuckets, seed, serial_version, allocator);

  // A non-empty image carries its table. A stream cannot say how many bytes remain, so read the table
  // as it arrives, before allocating the sketch, so that a table the stream does not hold is never allocated.
  check_parameters(nhashes, nbuckets, serial_version);
  const auto weight = read<W>(is);
  std::vector<W, A> table(allocator);
  read_in_chunks(is, table, static_cast<size_t>(nhashes) * nbuckets);
  if (!is.good()) throw std::runtime_error("error reading from std::istream");

  return count_min_sketch(nhashes, nbuckets, seed, serial_version, weight, std::move(table), allocator);
}

template<typename W, typename A>
size_t count_min_sketch<W,A>::get_serialized_size_bytes() const {
  // The header is always 2 longs, whether empty or full
  const size_t preamble_longs = PREAMBLE_LONGS_SHORT;

  // If the sketch is empty, we're done. Otherwise, we need the total weight
  // held by the sketch as well as a data table of size (num_buckets * num_hashes)
  return (preamble_longs * sizeof(uint64_t)) + (is_empty() ? 0 : sizeof(W) * (1 + _num_buckets * _num_hashes));
}

template<typename W, typename A>
auto count_min_sketch<W,A>::serialize(unsigned header_size_bytes) const -> vector_bytes {
  // append rather than write through bytes.data(): the bytes are the same, but gcc 13 (in the
  // configuration CRAN uses for R packages) cannot prove the buffer is non-empty and warns about the raw writes
  vector_bytes bytes(header_size_bytes, 0, _allocator);
  bytes.reserve(header_size_bytes + get_serialized_size_bytes());
  serialize_to([&bytes](const void* data, size_t size) {
    const uint8_t* p = static_cast<const uint8_t*>(data);
    bytes.insert(bytes.end(), p, p + size);
  });

  return bytes;
}

template<typename W, typename A>
auto count_min_sketch<W,A>::deserialize(const void* bytes, size_t size, uint64_t seed, const A& allocator) -> count_min_sketch {
  ensure_minimum_memory(size, PREAMBLE_LONGS_SHORT * sizeof(uint64_t));

  const char* ptr = static_cast<const char*>(bytes);

  // First 8 bytes are 4 bytes of preamble and 4 unused bytes.
  uint8_t preamble_longs;
  ptr += copy_from_mem(ptr, preamble_longs);
  uint8_t serial_version;
  ptr += copy_from_mem(ptr, serial_version);
  uint8_t family_id;
  ptr += copy_from_mem(ptr, family_id);
  uint8_t flags_byte;
  ptr += copy_from_mem(ptr, flags_byte);
  ptr += sizeof(uint32_t);

  check_header_validity(preamble_longs, serial_version, family_id);

  // Second 8 bytes are the sketch parameters with a final, unused byte.
  uint32_t nbuckets;
  uint8_t nhashes;
  uint16_t seed_hash;
  ptr += copy_from_mem(ptr, nbuckets);
  ptr += copy_from_mem(ptr, nhashes);
  ptr += copy_from_mem(ptr, seed_hash);
  ptr += sizeof(uint8_t);

  if (seed_hash != compute_seed_hash(seed)) {
    throw std::invalid_argument("Incompatible seed hashes: " + std::to_string(seed_hash) + ", "
                                + std::to_string(compute_seed_hash(seed)));
  }
  const bool is_empty = (flags_byte & (1 << flags::IS_EMPTY)) > 0;
  // an empty image declares its table and carries none, so it gets a table of zeros
  if (is_empty) return count_min_sketch(nhashes, nbuckets, seed, serial_version, allocator);

  // A non-empty image carries its table: check that the bytes hold it before the sketch allocates it.
  // check_parameters() keeps nbuckets * nhashes below 2^30, so the size cannot wrap.
  check_parameters(nhashes, nbuckets, serial_version);
  ensure_minimum_memory(size, PREAMBLE_LONGS_SHORT * sizeof(uint64_t)
      + sizeof(W) * (1 + static_cast<uint64_t>(nhashes) * nbuckets));
  count_min_sketch c(nhashes, nbuckets, seed, serial_version, allocator);
  c.allocate_table();

  // Long 2 is the weight.
  W weight;
  ptr += copy_from_mem(ptr, weight);
  c._total_weight += weight;

  // All remaining bytes are the sketch table entries.
  for (size_t i = 0; i<c._num_buckets*c._num_hashes; ++i) {
    ptr += copy_from_mem(ptr, c._sketch_array[i]);
  }
  return c;
}

template<typename W, typename A>
bool count_min_sketch<W,A>::is_empty() const {
  return _total_weight == 0;
}

template<typename W, typename A>
string<A> count_min_sketch<W,A>::to_string() const {
  // count the number of used entries in the sketch
  uint64_t num_nonzero = 0;
  for (const auto entry: _sketch_array) {
    if (entry != static_cast<W>(0.0)) { ++num_nonzero; }
  }

  // Using a temporary stream for implementation here does not comply with AllocatorAwareContainer requirements.
  // The stream does not support passing an allocator instance, and alternatives are complicated.
  std::ostringstream os;
  os << "### Count Min sketch summary:" << std::endl;
  os << "   num hashes     : " << static_cast<uint32_t>(_num_hashes) << std::endl;
  os << "   num buckets    : " << _num_buckets << std::endl;
  // the capacity is the declared table, whether or not it has been allocated yet
  const uint64_t capacity = static_cast<uint64_t>(_num_hashes) * _num_buckets;
  os << "   capacity bins  : " << capacity << std::endl;
  os << "   filled bins    : " << num_nonzero << std::endl;
  os << "   pct filled     : " << std::setprecision(3) << (num_nonzero * 100.0) / capacity << "%" << std::endl;
  os << "### End sketch summary" << std::endl;

  return string<A>(os.str().c_str(), _allocator);
}

template<typename W, typename A>
void count_min_sketch<W,A>::check_header_validity(uint8_t preamble_longs, uint8_t serial_version, uint8_t family_id) {
  // each field is checked on its own, so that no combination of wrong values can pass
  if (preamble_longs != PREAMBLE_LONGS_SHORT) {
    throw std::invalid_argument("Possible sketch corruption. Preamble longs mismatch: expected "
                                + std::to_string(PREAMBLE_LONGS_SHORT) + ", actual " + std::to_string(preamble_longs));
  }
  if (serial_version != SERIAL_VERSION_1 && serial_version != SERIAL_VERSION_2) {
    throw std::invalid_argument("Possible sketch corruption. Serial version mismatch: expected "
                                + std::to_string(SERIAL_VERSION_1) + " or " + std::to_string(SERIAL_VERSION_2)
                                + ", actual " + std::to_string(serial_version));
  }
  if (family_id != FAMILY_ID) {
    throw std::invalid_argument("Possible sketch corruption. Family ID mismatch: expected "
                                + std::to_string(FAMILY_ID) + ", actual " + std::to_string(family_id));
  }
}

} /* namespace datasketches */

#endif
