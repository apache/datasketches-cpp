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

#ifndef COUNT_MIN_HPP_
#define COUNT_MIN_HPP_

#include <iterator>
#include <type_traits>
#include <vector>
#include "common_defs.hpp"

namespace datasketches {

/**
 * C++ implementation of the CountMin sketch data structure of Cormode and Muthukrishnan.
 * [1] - http://dimacs.rutgers.edu/~graham/pubs/papers/cm-full.pdf
 * The template type W is the type of the vector that contains the weights of the objects inserted into the sketch,
 * not the type of the input items themselves.
 *
 * New sketches use serialization version 2, as specified in the Count-Min format specification in
 * <a href="https://github.com/apache/datasketches-tck/blob/main/docs/count-min-format.md">datasketches-tck</a>.
 * Version 2 hashes items with XXH64 and derives the row seeds from the seed, so its images give the same
 * results in every language and with every C++ standard library. Other languages read only images with
 * W = int64_t (signed 64-bit counters).
 *
 * Sketches deserialized from version 1 images keep the version 1 hashing, and serialize as version 1.
 * Version 1 row seeds depend on the C++ standard library, so version 1 images are reliable only with the
 * standard library that wrote them. Sketches of different versions can't be merged.
 *
 * Empty items (an empty string, or a size of 0) are ignored: an update does nothing, and every query returns 0.
 * @author Charlie Dickens
 */
template <typename W,
          typename Allocator = std::allocator<W>>
class count_min_sketch{
  static_assert(std::is_arithmetic<W>::value, "Arithmetic type expected");
  static_assert(!std::is_same<W, bool>::value, "Boolean weight type is not supported");
public:
  using allocator_type = Allocator;
  using const_iterator = typename std::vector<W, Allocator>::const_iterator;

  /**
   * Creates an instance of the sketch given parameters _num_hashes, _num_buckets and hash seed, `seed`.
   * The sketch uses serialization version 2.
   * @param num_hashes number of hash functions in the sketch. Equivalently the number of rows in the array.
   * It must be in [1, 127].
   * @param num_buckets number of buckets that hash functions map into. Equivalently the number of columns in the array.
   * It must be at least 3, and num_hashes * num_buckets must be less than 2^30.
   * @param seed for hash function
   * @param allocator to acquire and release memory
   * @throw std::invalid_argument if a parameter is out of range
   *
   * Items are hashed as bytes: the generic methods take a pointer and a size, and there are
   * specific methods for 64-bit integers (8 little-endian bytes) and strings (their bytes, which should be UTF-8).
   */
  count_min_sketch(uint8_t num_hashes, uint32_t num_buckets, uint64_t seed = DEFAULT_SEED, const Allocator& allocator = Allocator());

  /**
   * @return configured _num_hashes of this sketch
   */
  uint8_t get_num_hashes() const;

  /**
   * @return the serialization version: 2 for new sketches, or 1 for a sketch deserialized from a version 1 image
   */
  uint8_t get_serial_version() const;

  /**
   * @return configured _num_buckets of this sketch
   */
  uint32_t get_num_buckets() const;

  /**
   * @return configured seed of this sketch
   */
  uint64_t get_seed()  const;

  /**
   * @return epsilon
   * The maximum permissible error for any frequency estimate query.
   * epsilon = ceil(e / _num_buckets)
   */
   double get_relative_error() const;

  /**
   * @return _total_weight
   * The total weight currently inserted into the stream.
   */
  W get_total_weight() const;

  /**
   * Suggests the number of buckets required to achieve the given relative error
   * @param relative_error the desired accuracy within which estimates should lie.
   * For nonnegative net item frequencies, estimates never underestimate the weights.
   * With the configured confidence, the overestimate is at most `relative_error` times the total weight in the sketch.
   * @return the number of hash buckets at every level of the
   * sketch required in order to obtain the specified relative error, but at most
   * 2^30 - 1 (for example, when relative_error = 0), which is the most that the constructor accepts,
   * with 1 hash function.
   * [1] - Section 3 ``Data Structure'', page 6.
   */
  static uint32_t suggest_num_buckets(double relative_error);

  /**
   * Suggests the number of hash functions required to achieve the given confidence
   * @param confidence the desired confidence with which estimates should be correct.
   * For example, with 95% confidence, frequency estimates satisfy the `relative_error` guarantee.
   * @return the number of hash functions that are required in
   * order to achieve the specified confidence of the sketch, from 1 to 127.
   * confidence = 1 - delta, with delta denoting the sketch failure probability in the literature.
   * [1] - Section 3 ``Data Structure'', page 6.
   */
  static uint8_t suggest_num_hashes(double confidence);

  /**
   * Specific get_estimate function for uint64_t type
   * see generic get_estimate function
   * @param item uint64_t type.
   * @return an estimate of the item's frequency.
   */
  W get_estimate(uint64_t item) const;

  /**
   * Specific get_estimate function for int64_t type
   * see generic get_estimate function
   * @param item int64_t type.
   * @return an estimate of the item's frequency.
   */
  W get_estimate(int64_t item) const;

  /**
   * Specific get_estimate function for std::string type
   * see generic get_estimate function
   * @param item std::string type
   * @return an estimate of the item's frequency.
   */
  W get_estimate(const std::string& item) const;

  /**
   * This is the generic estimate query function for any of the given datatypes.
   * Query the sketch for the estimate of a given item.
   * @param item pointer to the data item to be query from the sketch.
   * @param size size of the item in bytes
   * @return the estimated frequency `f_est`. For nonnegative net item frequencies,
   * `f_true <= f_est <= f_true + relative_error * _total_weight` with probability at least `1 - e^-num_hashes`.
   */
  W get_estimate(const void* item, size_t size) const;

  /**
   * Query the sketch for the upper bound of a given item.
   * @param item to query
   * @param size of the item in bytes
   * @return the estimate itself. For nonnegative net item frequencies, collisions can only raise bucket counters,
   * so the estimate is a deterministic upper bound (`f_true <= f_est`).
   * Streams with negative net item frequencies have no guaranteed upper bound.
   */
  W get_upper_bound(const void* item, size_t size) const;

  /**
   * Query the sketch for the upper bound of a given item.
   * @param item to query
   * @return the estimate itself. For nonnegative net item frequencies, collisions can only raise bucket counters,
   * so the estimate is a deterministic upper bound (`f_true <= f_est`).
   * Streams with negative net item frequencies have no guaranteed upper bound.
   */
  W get_upper_bound(int64_t item) const;

  /**
   * Query the sketch for the upper bound of a given item.
   * @param item to query
   * @return the estimate itself. For nonnegative net item frequencies, collisions can only raise bucket counters,
   * so the estimate is a deterministic upper bound (`f_true <= f_est`).
   * Streams with negative net item frequencies have no guaranteed upper bound.
   */
  W get_upper_bound(uint64_t item) const;

  /**
   * Query the sketch for the upper bound of a given item.
   * @param item to query
   * @return the estimate itself. For nonnegative net item frequencies, collisions can only raise bucket counters,
   * so the estimate is a deterministic upper bound (`f_true <= f_est`).
   * Streams with negative net item frequencies have no guaranteed upper bound.
   */
  W get_upper_bound(const std::string& item) const;

  /**
   * Query the sketch for the lower bound of a given item.
   * @param item to query
   * @param size of the item in bytes
   * @return `max(0, f_est - error)` where `error = static_cast<W>(relative_error * _total_weight)`.
   * For nonnegative net item frequencies, this is a lower bound with probability at least `1 - e^-num_hashes`.
   * Nonpositive estimates are returned unchanged. Streams with negative net item frequencies have no guaranteed confidence bound.
   */
  W get_lower_bound(const void* item, size_t size) const;

  /**
   * Query the sketch for the lower bound of a given item.
   * @param item to query
   * @return `max(0, f_est - error)` where `error = static_cast<W>(relative_error * _total_weight)`.
   * For nonnegative net item frequencies, this is a lower bound with probability at least `1 - e^-num_hashes`.
   * Nonpositive estimates are returned unchanged. Streams with negative net item frequencies have no guaranteed confidence bound.
   */
  W get_lower_bound(int64_t item) const;

  /**
   * Query the sketch for the lower bound of a given item.
   * @param item to query
   * @return `max(0, f_est - error)` where `error = static_cast<W>(relative_error * _total_weight)`.
   * For nonnegative net item frequencies, this is a lower bound with probability at least `1 - e^-num_hashes`.
   * Nonpositive estimates are returned unchanged. Streams with negative net item frequencies have no guaranteed confidence bound.
   */
  W get_lower_bound(uint64_t item) const;

  /**
   * Query the sketch for the lower bound of a given item.
   * @param item to query
   * @return `max(0, f_est - error)` where `error = static_cast<W>(relative_error * _total_weight)`.
   * For nonnegative net item frequencies, this is a lower bound with probability at least `1 - e^-num_hashes`.
   * Nonpositive estimates are returned unchanged. Streams with negative net item frequencies have no guaranteed confidence bound.
   */
  W get_lower_bound(const std::string& item) const;

  /**
   * Update this sketch with given data of any type.
   * This is a "universal" update that covers all cases,
   * but may produce different hashes compared to specialized update methods.
   * @param item pointer to the data item to be inserted into the sketch.
   * @param size of the data in bytes
   * @param weight arithmetic type
   */
  void update(const void* item, size_t size, W weight);

  /**
   * Update this sketch with a given item.
   * @param item to update the sketch with
   * @param weight arithmetic type
   */
  void update(uint64_t item, W weight = 1);

  /**
   * Update this sketch with a given item.
   * @param item to update the sketch with
   * @param weight arithmetic type
   */
  void update(int64_t item, W weight = 1);

  /**
   * Update this sketch with a given string.
   * @param item string to update the sketch with
   * @param weight arithmetic type
   */
  void update(const std::string& item, W weight = 1);

  /**
   * Merges another count_min_sketch into this count_min_sketch.
   * @param other_sketch
   */
  void merge(const count_min_sketch& other_sketch);

  /**
   * Returns true if this sketch is empty.
   * A Count Min Sketch is defined to be empty iff weight == 0
   * This can only ever happen if all items inserted to the sketch have weights that cancel each other out.
   * @return empty flag
   */
  bool is_empty() const;

  /**
   * @brief Returns a string describing the sketch
   * @return A string with a human-readable description of the sketch
   */
  string<Allocator> to_string() const;

  /**
   * Iterator pointing to the first item in the sketch.
   * If the sketch is empty, the returned iterator must not be dereferenced or incremented:
   * an empty sketch may not have allocated its table yet, and then begin() == end().
   * @return iterator pointing to the first item in the sketch
   */
  const_iterator begin() const;

  /**
   * Iterator pointing to the past-the-end item in the sketch.
   * The past-the-end item is the hypothetical item that would follow the last item.
   * It does not point to any item, and must not be dereferenced or incremented.
   * @return iterator pointing to the past-the-end item in the sketch
   */
  const_iterator end() const;

  /*
   * The serialized sketch binary form has the following structure
   * Byte 0:
   * 1 - if and only if the sketch is empty
   * 0 - otherwise
   *
   * Byte 1 (serial version), byte 2 (family id), byte 3 (flags):
   * 00000001 - default for now.
   *
   * Bytes 4 - 7:
   * uint8_t zero corresponding to ``empty''
   *
   * Byte 8:
   * uint_8 for number of hash functions
   *
   * Bytes 9, 13
   * 4 bytes : uint32 for number of buckets.
   *
   * Bytes 14, 15:
   * seed_hash
   *
   * Byte 16:
   * uint8_t zero corresponding to ``empty''
   *
   * All remaining bytes from 17-24 follow the pattern of
   * Bytes 17-24:
   * Sketch array entry
   *

  0   ||    0   |    1   |    2   |    3   |    4   |    5   |    6   |    7   |
      ||is_empty|ser__ver|familyId| flags  |xxxxxxxx|xxxxxxxx|xxxxxxxx|xxxxxxxx|

  1   ||    0   |    1   |    2   |    3   |    4   |    5   |    6   |    7   |
      ||---------- _num_buckets -----------|num_hash|__seed__ __hash__|xxxxxxxx|

  2   ||    0   |    1   |    2   |    3   |    4   |    5   |    6   |    7   |
      ||---------------------------- total  weight ----------------------------|

  3   ||    0   |    1   |    2   |    3   |    4   |    5   |    6   |    7   |
      ||---------------------------- sketch entries ---------------------------|
 ...

   */

  
  /**
   * Computes size needed to serialize the current state of the sketch.
   * @return size in bytes needed to serialize this sketch
   */
  size_t get_serialized_size_bytes() const;

  /**
   * This method serializes the sketch into a given stream in a binary form
   * @param os output stream
   */
  void serialize(std::ostream& os) const;

  /**
   * This method serializes the sketch by passing binary fragments to a callback.
   * The callback must be callable as write_bytes(const void* data, size_t size).
   * The data pointer is valid only until the callback returns.
   * @return size in bytes written to the callback
   */
  template<typename Sink>
  size_t serialize_to(Sink&& sink) const;

  // This is a convenience alias for users
  // The type returned by the following serialize method
  using vector_bytes = std::vector<uint8_t, typename std::allocator_traits<Allocator>::template rebind_alloc<uint8_t>>;

  /**
   * This method serializes the sketch as a vector of bytes.
   * An optional header can be reserved in front of the sketch.
   * It is an uninitialized space of a given size.
   * This header is used in Datasketches PostgreSQL extension.
   * @param header_size_bytes space to reserve in front of the sketch
   */
  vector_bytes serialize(unsigned header_size_bytes = 0) const;

  /**
  * This method deserializes a sketch from a given stream.
  * @param is input stream
  * @param seed the seed for the hash function that was used to create the sketch
  * @param allocator instance of an Allocator
  * @return an instance of a sketch
  */
  static count_min_sketch deserialize(std::istream& is, uint64_t seed=DEFAULT_SEED, const Allocator& allocator = Allocator());

  /**
  * This method deserializes a sketch from a given array of bytes.
  * @param bytes pointer to the array of bytes
  * @param size the size of the array
  * @param seed the seed for the hash function that was used to create the sketch
  * @param allocator instance of an Allocator
  * @return an instance of the sketch
  */
  static count_min_sketch deserialize(const void* bytes, size_t size, uint64_t seed=DEFAULT_SEED, const Allocator& allocator = Allocator());

  /**
   * @return allocator
   */
  allocator_type get_allocator() const;

private:
  // no negation for an unsigned type
  static W absolute_weight(W weight, std::true_type) { return weight; }
  static W absolute_weight(W weight, std::false_type) { return weight >= 0 ? weight : -weight; }

  static bool is_nonpositive(W value, std::true_type) { return value == 0; }
  static bool is_nonpositive(W value, std::false_type) { return value <= 0; }

  Allocator _allocator;
  uint8_t _serial_version; // determines the row seeds and the hashing
  uint8_t _num_hashes;
  uint32_t _num_buckets;
  std::vector<W, Allocator> _sketch_array; // the array stored by the sketch
  uint64_t _seed;
  W _total_weight;
  std::vector<uint64_t, typename std::allocator_traits<Allocator>::template rebind_alloc<uint64_t>> hash_seeds;

  enum flags {IS_EMPTY};
  static const uint8_t PREAMBLE_LONGS_SHORT = 2; // Empty -> need second byte for sketch parameters
  static const uint8_t PREAMBLE_LONGS_FULL = 3; // Not empty -> need (at least) third byte for total weight.
  static const uint8_t SERIAL_VERSION_1 = 1;
  static const uint8_t SERIAL_VERSION_2 = 2;
  static const uint8_t MAX_NUM_HASHES = 127; // stored as a signed byte in Java and Go
  static const uint8_t FAMILY_ID = 18;
  static const uint8_t NULL_8 = 0;
  static const uint32_t NULL_32 = 0;

  // used by deserialize to keep the hashing of a version 1 image
  count_min_sketch(uint8_t num_hashes, uint32_t num_buckets, uint64_t seed, uint8_t serial_version, const Allocator& allocator);

  // used by the stream reader, which reads the table before it constructs the sketch
  count_min_sketch(uint8_t num_hashes, uint32_t num_buckets, uint64_t seed, uint8_t serial_version, W total_weight,
      std::vector<W, Allocator>&& table, const Allocator& allocator);

  /**
   * Throws an error if the header is not valid.
   * @param preamble_longs
   * @param serial_version
   * @param family_id
   */
  static void check_header_validity(uint8_t preamble_longs, uint8_t serial_version, uint8_t family_id);
  static void check_parameters(uint8_t num_hashes, uint32_t num_buckets, uint8_t serial_version);
  // allocates the table of num_hashes * num_buckets zeros if there is none yet
  void allocate_table();

  /*
   * Compute the hash locations for an input item
   * @param item pointer to the data item to be inserted into or queried from the sketch.
   * @param size of the data in bytes
   * @param callback function to invoke for each sketch array location
   */
  template<typename F>
  void foreach_hash_location(const void* item, size_t size, F callback) const;

};

} /* namespace datasketches */

#include "count_min_impl.hpp"

#endif
