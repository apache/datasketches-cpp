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

#ifndef _TDIGEST_IMPL_HPP_
#define _TDIGEST_IMPL_HPP_

#include <algorithm>
#include <cmath>
#include <sstream>
#include <type_traits>

#include "common_defs.hpp"
#include "memory_operations.hpp"

namespace datasketches {

template<typename T>
inline void check_not_nan(T value, const char* name) {
  if (std::isnan(value)) {
    throw std::invalid_argument(std::string(name) + " must not be NaN");
  }
}

template<typename T>
inline void check_not_infinite(T value, const char* name) {
  if (std::isinf(value)) {
    throw std::invalid_argument(std::string(name) + " must not be infinite");
  }
}

template<typename T>
inline void check_non_zero(T value, const char* name) {
  static_assert(std::is_arithmetic<T>::value, "T must be an arithmetic type");
  if (value == 0) {
    throw std::invalid_argument(std::string(name) + " must not be zero");
  }
}

// Images in the reference implementation's formats store k and the centroid
// weights as floating point. Converting an out-of-range value (NaN, a
// negative, a huge one) to an integer is not valid, so check first.
inline uint16_t checked_compat_k(double k) {
  if (!(k >= 10 && k <= 32767)) {
    throw std::invalid_argument("Possible corruption: k must be in [10, 32767]");
  }
  return static_cast<uint16_t>(k);
}

// The centroid weights of an image must sum without wrapping the 64-bit
// total: a wrapped total later yields NaN means when the sketch compresses.
inline void add_weight_checked(uint64_t& total, uint64_t weight) {
  if (weight > std::numeric_limits<uint64_t>::max() - total) {
    throw std::invalid_argument("Possible corruption: total weight exceeds 64 bits");
  }
  total += weight;
}

// A t-digest's min and max bound every centroid mean and buffered value. An
// image that breaks that (min > max, a mean far outside) can produce infinite
// and then NaN means when the sketch compresses, and its serialization is then
// refused on reading.
template<typename T>
inline void check_in_range(T value, T min, T max, const char* name) {
  if (value < min || value > max) {
    throw std::invalid_argument(std::string("Possible corruption: ") + name + " outside [min, max]");
  }
}

// A centroid mean is a weighted average of values in [min, max], so rounding
// may put it a few ulps outside; allow a margin that scales with the values,
// which still rejects means orders of magnitude away.
template<typename T>
inline void check_mean_in_range(double mean, T min, T max) {
  const double lo = static_cast<double>(min), hi = static_cast<double>(max);
  const double margin = (std::fabs(lo) + std::fabs(hi) + (hi - lo)) * 1e-6;
  if (mean < lo - margin || mean > hi + margin) {
    throw std::invalid_argument("Possible corruption: centroid mean outside [min, max]");
  }
}

template<typename T>
inline void check_min_max(T min, T max) {
  if (min > max) {
    throw std::invalid_argument("Possible corruption: min > max");
  }
}

// The weight type is uint64_t for double and uint32_t for float, so the upper
// limit is 2^digits of that type.
template<typename W>
inline W checked_compat_weight(double weight) {
  const double limit = std::ldexp(1.0, std::numeric_limits<W>::digits);
  if (!(weight >= 1 && weight < limit)) {
    throw std::invalid_argument("Possible corruption: centroid weight must be at least 1 and fit "
      + std::to_string(std::numeric_limits<W>::digits) + " bits");
  }
  return static_cast<W>(weight);
}

// The reference implementation's values are doubles. One outside the range of T
// would become infinite.
template<typename T>
inline T checked_compat_value(double value, const char* name) {
  if (!(std::fabs(value) <= static_cast<double>(std::numeric_limits<T>::max()))) {
    throw std::invalid_argument(std::string(name) + " is outside the range of the value type");
  }
  return static_cast<T>(value);
}

// (a - b) / (c - d) for values whose differences may not be finite near the
// limits of the type; halving both differences keeps them finite.
inline double ratio_of_differences(double a, double b, double c, double d) {
  const double num = a - b;
  const double den = c - d;
  if (std::isfinite(num) && std::isfinite(den)) return num / den;
  return (a / 2 - b / 2) / (c / 2 - d / 2);
}

// a + t * (b - a) for t in [0, 1], finite for any finite a and b
inline double interpolate(double a, double b, double t) {
  const double diff = b - a;
  if (std::isfinite(diff)) return a + t * diff;
  return a * (1 - t) + b * t;  // a and b have opposite signs here
}

template<typename T, typename A>
tdigest<T, A>::tdigest(uint16_t k, const A& allocator):
tdigest(false, k, std::numeric_limits<T>::infinity(), -std::numeric_limits<T>::infinity(), vector_centroid(allocator), 0, vector_t(allocator))
{}

template<typename T, typename A>
void tdigest<T, A>::update(T value) {
  if (std::isnan(value)) return;
  if (std::isinf(value)) return;
  if (buffer_.size() == centroids_capacity_ * BUFFER_MULTIPLIER) compress();
  if (buffer_.size() == buffer_.capacity()) {
    buffer_.reserve(std::min(std::max<size_t>(2 * buffer_.size(), 8), centroids_capacity_ * BUFFER_MULTIPLIER));
  }
  buffer_.push_back(value);
  min_ = std::min(min_, value);
  max_ = std::max(max_, value);
}

template<typename T, typename A>
void tdigest<T, A>::merge(const tdigest& other) {
  if (other.is_empty()) return;
  // allocate before changing anything, so that a failure leaves this t-Digest unchanged
  reserve_centroids(buffer_.size() + centroids_.size() + other.buffer_.size() + other.centroids_.size());
  vector_centroid tmp(buffer_.get_allocator());
  tmp.reserve(buffer_.size() + centroids_.size() + other.buffer_.size() + other.centroids_.size());
  // Extreme centroid means are not the true min/max when those centroids have weight > 1.
  min_ = std::min(min_, other.min_);
  max_ = std::max(max_, other.max_);
  for (const T value: buffer_) tmp.push_back(centroid(value, 1));
  for (const T value: other.buffer_) tmp.push_back(centroid(value, 1));
  std::copy(other.centroids_.begin(), other.centroids_.end(), std::back_inserter(tmp));
  merge(tmp, buffer_.size() + other.get_total_weight());
}

template<typename T, typename A>
void tdigest<T, A>::compress() {
  if (buffer_.size() == 0) return;
  reserve_centroids(buffer_.size() + centroids_.size());
  vector_centroid tmp(buffer_.get_allocator());
  tmp.reserve(buffer_.size() + centroids_.size());
  for (const T value: buffer_) tmp.push_back(centroid(value, 1));
  merge(tmp, buffer_.size());
}

template<typename T, typename A>
bool tdigest<T, A>::is_empty() const {
  return centroids_.empty() && buffer_.empty();
}

template<typename T, typename A>
T tdigest<T, A>::get_min_value() const {
  if (is_empty()) throw std::runtime_error("operation is undefined for an empty sketch");
  return min_;
}

template<typename T, typename A>
T tdigest<T, A>::get_max_value() const {
  if (is_empty()) throw std::runtime_error("operation is undefined for an empty sketch");
  return max_;
}

template<typename T, typename A>
uint64_t tdigest<T, A>::get_total_weight() const {
  return centroids_weight_ + buffer_.size();
}

template<typename T, typename A>
A tdigest<T, A>::get_allocator() const {
  return buffer_.get_allocator();
}

template<typename T, typename A>
double tdigest<T, A>::get_rank(T value) const {
  if (is_empty()) throw std::runtime_error("operation is undefined for an empty sketch");
  if (std::isnan(value)) throw std::invalid_argument("operation is undefined for NaN");
  if (value < min_) return 0;
  if (value > max_) return 1;
  // one centroid and value == min_ == max_
  if ((centroids_.size() + buffer_.size()) == 1) return 0.5;

  const_cast<tdigest*>(this)->compress(); // side effect

  // left tail
  const T first_mean = centroids_.front().get_mean();
  if (value < first_mean) {
    if (first_mean - min_ > 0) {
      if (value == min_) return 0.5 / centroids_weight_;
      return (1.0 + ratio_of_differences(value, min_, first_mean, min_) * (centroids_.front().get_weight() / 2.0 - 1.0)) / centroids_weight_;
    }
    return 0; // should never happen
  }

  // right tail
  const T last_mean = centroids_.back().get_mean();
  if (value > last_mean) {
    if (max_ - last_mean > 0) {
      if (value == max_) return 1.0 - 0.5 / centroids_weight_;
      return 1.0 - ((1.0 + ratio_of_differences(max_, value, max_, last_mean) * (centroids_.back().get_weight() / 2.0 - 1.0)) / centroids_weight_);
    }
    return 1; // should never happen
  }

  auto lower = std::lower_bound(centroids_.begin(), centroids_.end(), centroid(value, 1), centroid_cmp());
  if (lower == centroids_.end()) throw std::logic_error("lower == end in get_rank()");
  auto upper = std::upper_bound(lower, centroids_.end(), centroid(value, 1), centroid_cmp());
  if (upper == centroids_.begin()) throw std::logic_error("upper == begin in get_rank()");
  if (value < lower->get_mean()) --lower;
  if (upper == centroids_.end() || !((upper - 1)->get_mean() < value)) --upper;
  double weight_below = 0;
  auto it = centroids_.begin();
  while (it != lower) {
    weight_below += it->get_weight();
    ++it;
  }
  weight_below += lower->get_weight() / 2.0;
  double weight_delta = 0;
  while (it != upper) {
    weight_delta += it->get_weight();
    ++it;
  }
  weight_delta -= lower->get_weight() / 2.0;
  weight_delta += upper->get_weight() / 2.0;
  if (upper->get_mean() - lower->get_mean() > 0) {
    const double lower_mean = lower->get_mean();
    const double upper_mean = upper->get_mean();
    const double scaled = weight_delta * (value - lower_mean);
    const double span = upper_mean - lower_mean;
    const double delta = std::isfinite(scaled) && std::isfinite(span)
        ? scaled / span
        : weight_delta * ratio_of_differences(value, lower_mean, upper_mean, lower_mean);
    return (weight_below + delta) / centroids_weight_;
  }
  // all centroids from lower to upper have the mean equal to the value: take the middle of their total weight
  const double lower_half = lower->get_weight() / 2.0;
  const double equal_weight = weight_delta + lower_half + upper->get_weight() / 2.0;
  return (weight_below - lower_half + equal_weight / 2.0) / centroids_weight_;
}

template<typename T, typename A>
T tdigest<T, A>::get_quantile(double rank) const {
  if (is_empty()) throw std::runtime_error("operation is undefined for an empty sketch");
  check_normalized_rank(rank);
  const_cast<tdigest*>(this)->compress(); // side effect
  if (centroids_.size() == 1) return centroids_.front().get_mean();

  // at least 2 centroids
  const double weight = rank * centroids_weight_;
  if (weight < 1) return min_;
  if (weight > centroids_weight_ - 1.0) return max_;
  const double first_weight = static_cast<double>(centroids_.front().get_weight());
  if (first_weight > 1 && weight < first_weight / 2.0) {
    return static_cast<T>(interpolate(min_, centroids_.front().get_mean(), (weight - 1.0) / (first_weight / 2.0 - 1.0)));
  }
  const double last_weight = static_cast<double>(centroids_.back().get_weight());
  if (last_weight > 1 && centroids_weight_ - weight <= last_weight / 2.0) {
    // A last centroid of weight 2 makes the denominator zero. The only rank that
    // reaches this branch is the one that returns the stored maximum.
    if (last_weight == 2) return max_;
    return static_cast<T>(interpolate(max_, centroids_.back().get_mean(), (centroids_weight_ - weight - 1.0) / (last_weight / 2.0 - 1.0)));
  }

  // interpolate between extremes
  double weight_so_far = first_weight / 2.0;
  for (size_t i = 0; i < centroids_.size() - 1; ++i) {
    // add as double: the sum of two weights may not fit W
    const double dw = (static_cast<double>(centroids_[i].get_weight()) + static_cast<double>(centroids_[i + 1].get_weight())) / 2.0;
    if (weight_so_far + dw > weight) {
      // the target weight is between centroids i and i+1
      double left_weight = 0;
      if (centroids_[i].get_weight() == 1) {
        if (weight - weight_so_far < 0.5) return centroids_[i].get_mean();
        left_weight = 0.5;
      }
      double right_weight = 0;
      if (centroids_[i + 1].get_weight() == 1) {
        if (weight_so_far + dw - weight <= 0.5) return centroids_[i + 1].get_mean();
        right_weight = 0.5;
      }
      const double w1 = weight - weight_so_far - left_weight;
      const double w2 = weight_so_far + dw - weight - right_weight;
      // Weight each centroid by the distance to the other one, so the estimate
      // moves toward the nearer centroid.
      return static_cast<T>(weighted_average(centroids_[i].get_mean(), w2, centroids_[i + 1].get_mean(), w1));
    }
    weight_so_far += dw;
  }
  const double w1 = weight - centroids_weight_ - centroids_.back().get_weight() / 2.0;
  const double w2 = centroids_.back().get_weight() / 2.0 - w1;
  return static_cast<T>(weighted_average(centroids_.back().get_mean(), w1, max_, w2));
}

template<typename T, typename A>
auto tdigest<T, A>::get_PMF(const T* split_points, uint32_t size) const -> vector_double {
  auto buckets = get_CDF(split_points, size);
  for (uint32_t i = size; i > 0; --i) {
    buckets[i] -= buckets[i - 1];
  }
  return buckets;
}

template<typename T, typename A>
auto tdigest<T, A>::get_CDF(const T* split_points, uint32_t size) const -> vector_double {
  check_split_points(split_points, size);
  vector_double ranks(get_allocator());
  ranks.reserve(size + 1);
  for (uint32_t i = 0; i < size; ++i) ranks.push_back(get_rank(split_points[i]));
  ranks.push_back(1);
  return ranks;
}

template<typename T, typename A>
uint16_t tdigest<T, A>::get_k() const {
  return k_;
}

template<typename T, typename A>
string<A> tdigest<T, A>::to_string(bool print_centroids) const {
  // Using a temporary stream for implementation here does not comply with AllocatorAwareContainer requirements.
  // The stream does not support passing an allocator instance, and alternatives are complicated.
  std::ostringstream os;
  os << "### t-Digest summary:" << std::endl;
  os << "   Nominal k          : " << k_ << std::endl;
  os << "   Centroids          : " << centroids_.size() << std::endl;
  os << "   Buffered           : " << buffer_.size() << std::endl;
  os << "   Centroids capacity : " << centroids_capacity_ << std::endl;
  os << "   Buffer capacity    : " << centroids_capacity_ * BUFFER_MULTIPLIER << std::endl;
  os << "   Centroids Weight   : " << centroids_weight_ << std::endl;
  os << "   Total Weight       : " << get_total_weight() << std::endl;
  os << "   Reverse Merge      : " << (reverse_merge_ ? "true" : "false") << std::endl;
  if (!is_empty()) {
    os << "   Min                : " << min_ << std::endl;
    os << "   Max                : " << max_ << std::endl;
  }
  os << "### End t-Digest summary" << std::endl;
  if (print_centroids) {
    if (centroids_.size() > 0) {
      os << "Centroids:" << std::endl;
      int i = 0;
      for (const auto& c: centroids_) {
        os << i++ << ": " << c.get_mean() << ", " << c.get_weight() << std::endl;
      }
    }
    if (buffer_.size() > 0) {
      os << "Buffer:" << std::endl;
      int i = 0;
      for (const T value: buffer_) {
        os << i++ << ": " << value << std::endl;
      }
    }
  }
  return string<A>(os.str().c_str(), buffer_.get_allocator());
}

// assumes that there is enough room in the input buffer to add centroids from this tdigest
template<typename T, typename A>
void tdigest<T, A>::merge(vector_centroid& buffer, uint64_t weight) {
  std::copy(centroids_.begin(), centroids_.end(), std::back_inserter(buffer));
  centroids_.clear();
  std::stable_sort(buffer.begin(), buffer.end(), centroid_cmp());
  if (reverse_merge_) std::reverse(buffer.begin(), buffer.end());
  centroids_weight_ += weight;
  auto it = buffer.begin();
  centroids_.push_back(*it);
  ++it;
  double weight_so_far = 0;
  while (it != buffer.end()) {
    const double proposed_weight = static_cast<double>(static_cast<uint64_t>(centroids_.back().get_weight()) + it->get_weight());
    bool add_this = false;
    // Centroids whose combined weight does not fit W stay separate. For float (32-bit weights) this
    // means more centroids, and so a larger sketch, when the total weight is very large.
    const bool fits = it->get_weight() <= std::numeric_limits<W>::max() - centroids_.back().get_weight();
    if (fits && std::distance(buffer.begin(), it) != 1 && std::distance(buffer.end(), it) != 1) {
      const double q0 = weight_so_far / centroids_weight_;
      const double q2 = (weight_so_far + proposed_weight) / centroids_weight_;
      const double normalizer = scale_function().normalizer(2 * k_, static_cast<double>(centroids_weight_));
      add_this = proposed_weight <= centroids_weight_ * std::min(scale_function().max(q0, normalizer), scale_function().max(q2, normalizer));
    }
    if (add_this) {
      centroids_.back().add(*it);
    } else {
      weight_so_far += centroids_.back().get_weight();
      centroids_.push_back(*it);
    }
    ++it;
  }
  if (reverse_merge_) std::reverse(centroids_.begin(), centroids_.end());
  min_ = std::min(min_, centroids_.front().get_mean());
  max_ = std::max(max_, centroids_.back().get_mean());
  reverse_merge_ = !reverse_merge_;
  buffer_.clear();
}

template<typename T, typename A>
double tdigest<T, A>::weighted_average(double x1, double w1, double x2, double w2) {
  // (x1 * w1 + x2 * w2) / (w1 + w2) is not finite when an x is near the largest
  // double and its weight exceeds 1; take the fractions of the weights first.
  const double total = w1 + w2;
  const double avg = x1 * (w1 / total) + x2 * (w2 / total);
  if (std::isfinite(avg)) return avg;
  return x1 + (x2 - x1) * (w2 / total);  // same signs: the difference is finite
}

template<typename T, typename A>
void tdigest<T, A>::serialize(std::ostream& os, bool with_buffer) const {
  if (!with_buffer) const_cast<tdigest*>(this)->compress(); // side effect
  write(os, get_preamble_longs());
  write(os, SERIAL_VERSION);
  write(os, SKETCH_TYPE);
  write(os, k_);
  const uint8_t flags_byte(
     (is_empty() ? 1 << flags::IS_EMPTY : 0)
   | (is_single_value() ? 1 << flags::IS_SINGLE_VALUE : 0)
   | (reverse_merge_ ? 1 << flags::REVERSE_MERGE : 0)
  );
  write(os, flags_byte);
  write<uint16_t>(os, 0); // unused
  if (is_empty()) return;
  if (is_single_value()) {
    write(os, min_);
    return;
  }
  write(os, static_cast<uint32_t>(centroids_.size()));
  write(os, static_cast<uint32_t>(buffer_.size()));
  write(os, min_);
  write(os, max_);
  if (centroids_.size() > 0) write(os, centroids_.data(), centroids_.size() * sizeof(centroid));
  if (buffer_.size() > 0) write(os, buffer_.data(), buffer_.size() * sizeof(T));
}

template<typename T, typename A>
uint8_t tdigest<T, A>::get_preamble_longs() const {
  return is_empty() || is_single_value() ? PREAMBLE_LONGS_EMPTY_OR_SINGLE : PREAMBLE_LONGS_MULTIPLE;
}

template<typename T, typename A>
size_t tdigest<T, A>::get_serialized_size_bytes(bool with_buffer) const {
  if (!with_buffer) const_cast<tdigest*>(this)->compress(); // side effect
  size_t size_bytes = get_preamble_longs() * sizeof(uint64_t);
  if (is_empty()) return size_bytes;
  if (is_single_value()) return size_bytes + sizeof(T);
  size_bytes += sizeof(T) * 2 // min and max
      + sizeof(centroid) * centroids_.size();
  if (with_buffer) size_bytes += sizeof(T) * buffer_.size(); // count is a part of preamble
  return size_bytes;
}

template<typename T, typename A>
auto tdigest<T, A>::serialize(unsigned header_size_bytes, bool with_buffer) const -> vector_bytes {
  if (!with_buffer) const_cast<tdigest*>(this)->compress(); // side effect
  vector_bytes bytes(header_size_bytes + get_serialized_size_bytes(with_buffer), 0, buffer_.get_allocator());
  uint8_t* ptr = bytes.data() + header_size_bytes;
  *ptr++ = get_preamble_longs();
  *ptr++ = SERIAL_VERSION;
  *ptr++ = SKETCH_TYPE;
  ptr += copy_to_mem(k_, ptr);
  const uint8_t flags_byte(
      (is_empty() ? 1 << flags::IS_EMPTY : 0)
    | (is_single_value() ? 1 << flags::IS_SINGLE_VALUE : 0)
    | (reverse_merge_ ? 1 << flags::REVERSE_MERGE : 0)
  );
  *ptr++ = flags_byte;
  ptr += 2; // unused
  if (is_empty()) return bytes;
  if (is_single_value()) {
    copy_to_mem(min_, ptr);
    return bytes;
  }
  ptr += copy_to_mem(static_cast<uint32_t>(centroids_.size()), ptr);
  ptr += copy_to_mem(static_cast<uint32_t>(buffer_.size()), ptr);
  ptr += copy_to_mem(min_, ptr);
  ptr += copy_to_mem(max_, ptr);
  if (centroids_.size() > 0) ptr += copy_to_mem(centroids_.data(), ptr, centroids_.size() * sizeof(centroid));
  if (buffer_.size() > 0) copy_to_mem(buffer_.data(), ptr, buffer_.size() * sizeof(T));
  return bytes;
}

template<typename T, typename A>
tdigest<T, A> tdigest<T, A>::deserialize(std::istream& is, const A& allocator) {
  const auto preamble_longs = read<uint8_t>(is);
  const auto serial_version = read<uint8_t>(is);
  const auto sketch_type = read<uint8_t>(is);
  if (sketch_type != SKETCH_TYPE) {
    if (preamble_longs == 0 && serial_version == 0 && sketch_type == 0) return deserialize_compat(is, allocator);
    throw std::invalid_argument("sketch type mismatch: expected " + std::to_string(SKETCH_TYPE) + ", actual " + std::to_string(sketch_type));
  }
  if (serial_version != SERIAL_VERSION) {
    throw std::invalid_argument("serial version mismatch: expected " + std::to_string(SERIAL_VERSION) + ", actual " + std::to_string(serial_version));
  }
  const auto k = read<uint16_t>(is);
  const auto flags_byte = read<uint8_t>(is);
  const bool is_empty = flags_byte & (1 << flags::IS_EMPTY);
  const bool is_single_value = flags_byte & (1 << flags::IS_SINGLE_VALUE);
  const uint8_t expected_preamble_longs = is_empty || is_single_value ? PREAMBLE_LONGS_EMPTY_OR_SINGLE : PREAMBLE_LONGS_MULTIPLE;
  if (preamble_longs != expected_preamble_longs) {
    throw std::invalid_argument("preamble longs mismatch: expected " + std::to_string(expected_preamble_longs) + ", actual " + std::to_string(preamble_longs));
  }
  read<uint16_t>(is); // unused

  if (is_empty) return tdigest(k, allocator);

  const bool reverse_merge = flags_byte & (1 << flags::REVERSE_MERGE);
  if (is_single_value) {
    const T value = read<T>(is);
    check_not_nan(value, "single_value");
    check_not_infinite(value, "single_value");
    return tdigest(reverse_merge, k, value, value, vector_centroid(1, centroid(value, 1), allocator), 1, vector_t(allocator));
  }

  const auto num_centroids = read<uint32_t>(is);
  const auto num_buffered = read<uint32_t>(is);

  const T min = read<T>(is);
  const T max = read<T>(is);
  check_not_nan(min, "min");
  check_not_infinite(min, "min");
  check_not_nan(max, "max");
  check_not_infinite(max, "max");
  check_min_max(min, max);
  // the counts are not trusted until the data arrives
  vector_centroid centroids(allocator);
  read_in_chunks(is, centroids, num_centroids, centroid(0, 0));
  vector_t buffer(allocator);
  read_in_chunks(is, buffer, num_buffered);
  if (!is.good()) throw std::runtime_error("error reading from std::istream");
  uint64_t weight = 0;
  for (const auto& c: centroids) {
    check_not_nan(c.get_mean(), "centroid mean");
    check_not_infinite(c.get_mean(), "centroid mean");
    check_mean_in_range(c.get_mean(), min, max);
    check_non_zero(c.get_weight(), "centroid weight");

    add_weight_checked(weight, c.get_weight());
  }
  for (const auto& value: buffer) {
    check_not_nan(value, "buffered_value");
    check_not_infinite(value, "buffered_value");
    check_in_range(value, min, max, "buffered value");
  }
  // Each buffered value adds a weight of 1 to the total, which must not wrap.
  {
    uint64_t total = weight;
    add_weight_checked(total, buffer.size());
  }
  return tdigest(reverse_merge, k, min, max, std::move(centroids), weight, std::move(buffer));
}

template<typename T, typename A>
tdigest<T, A> tdigest<T, A>::deserialize(const void* bytes, size_t size, const A& allocator) {
  ensure_minimum_memory(size, 8);
  const char* ptr = static_cast<const char*>(bytes);
  const char* end_ptr = static_cast<const char*>(bytes) + size;

  const uint8_t preamble_longs = *ptr++;
  const uint8_t serial_version = *ptr++;
  const uint8_t sketch_type = *ptr++;
  if (sketch_type != SKETCH_TYPE) {
    if (preamble_longs == 0 && serial_version == 0 && sketch_type == 0) return deserialize_compat(ptr, end_ptr - ptr, allocator);
    throw std::invalid_argument("sketch type mismatch: expected " + std::to_string(SKETCH_TYPE) + ", actual " + std::to_string(sketch_type));
  }
  if (serial_version != SERIAL_VERSION) {
    throw std::invalid_argument("serial version mismatch: expected " + std::to_string(SERIAL_VERSION) + ", actual " + std::to_string(serial_version));
  }
  uint16_t k;
  ptr += copy_from_mem(ptr, k);
  const uint8_t flags_byte = *ptr++;
  const bool is_empty = flags_byte & (1 << flags::IS_EMPTY);
  const bool is_single_value = flags_byte & (1 << flags::IS_SINGLE_VALUE);
  const uint8_t expected_preamble_longs = is_empty || is_single_value ? PREAMBLE_LONGS_EMPTY_OR_SINGLE : PREAMBLE_LONGS_MULTIPLE;
  if (preamble_longs != expected_preamble_longs) {
    throw std::invalid_argument("preamble longs mismatch: expected " + std::to_string(expected_preamble_longs) + ", actual " + std::to_string(preamble_longs));
  }
  ptr += 2; // unused

  if (is_empty) return tdigest(k, allocator);

  const bool reverse_merge = flags_byte & (1 << flags::REVERSE_MERGE);
  if (is_single_value) {
    ensure_minimum_memory(end_ptr - ptr, sizeof(T));
    T value;
    ptr += copy_from_mem(ptr, value);
    check_not_nan(value, "single_value");
    check_not_infinite(value, "single_value");
    return tdigest(reverse_merge, k, value, value, vector_centroid(1, centroid(value, 1), allocator), 1, vector_t(allocator));
  }

  ensure_minimum_memory(end_ptr - ptr, 8);
  uint32_t num_centroids;
  ptr += copy_from_mem(ptr, num_centroids);
  uint32_t num_buffered;
  ptr += copy_from_mem(ptr, num_buffered);

  ensure_minimum_memory(end_ptr - ptr, sizeof(T) * 2 + sizeof(centroid) * num_centroids + sizeof(T) * num_buffered);
  T min;
  ptr += copy_from_mem(ptr, min);
  T max;
  ptr += copy_from_mem(ptr, max);
  check_not_nan(min, "min");
  check_not_infinite(min, "min");
  check_not_nan(max, "max");
  check_not_infinite(max, "max");
  check_min_max(min, max);
  vector_centroid centroids(num_centroids, centroid(0, 0), allocator);
  if (num_centroids > 0) ptr += copy_from_mem(ptr, centroids.data(), num_centroids * sizeof(centroid));
  vector_t buffer(num_buffered, 0, allocator);
  if (num_buffered > 0) copy_from_mem(ptr, buffer.data(), num_buffered * sizeof(T));
  uint64_t weight = 0;
  for (const auto& c: centroids) {
    check_not_nan(c.get_mean(), "centroid mean");
    check_not_infinite(c.get_mean(), "centroid mean");
    check_mean_in_range(c.get_mean(), min, max);
    check_non_zero(c.get_weight(), "centroid weight");

    add_weight_checked(weight, c.get_weight());
  }
  for (const auto& value: buffer) {
    check_not_nan(value, "buffered_value");
    check_not_infinite(value, "buffered_value");
    check_in_range(value, min, max, "buffered value");
  }
  // Each buffered value adds a weight of 1 to the total, which must not wrap.
  {
    uint64_t total = weight;
    add_weight_checked(total, buffer.size());
  }
  return tdigest(reverse_merge, k, min, max, std::move(centroids), weight, std::move(buffer));
}

// compatibility with the format of the reference implementation
// default byte order of ByteBuffer is used there, which is big endian
template<typename T, typename A>
tdigest<T, A> tdigest<T, A>::deserialize_compat(std::istream& is, const A& allocator) {
  // this method was called because the first three bytes were zeros
  // so read one more byte to see if it looks like the reference implementation format
  const auto type = read<uint8_t>(is);
  if (type != COMPAT_DOUBLE && type != COMPAT_FLOAT) {
    throw std::invalid_argument("unexpected sketch preamble: 0 0 0 " + std::to_string(type));
  }
  if (type == COMPAT_DOUBLE) { // compatibility with asBytes()
    const auto min = read_big_endian<double>(is);
    const auto max = read_big_endian<double>(is);
    check_not_nan(min, "min");
    check_not_infinite(min, "min");
    check_not_nan(max, "max");
    check_not_infinite(max, "max");
    check_min_max(min, max);
    const auto k = checked_compat_k(read_big_endian<double>(is));
    const auto num_centroids = read_big_endian<uint32_t>(is);
    // num_centroids is not trusted until the centroids arrive: grow the centroids as they do
    vector_centroid centroids(allocator);
    uint64_t total_weight = 0;
    for (uint32_t i = 0; i < num_centroids; ++i) {
      const auto weight_double = read_big_endian<double>(is);
      check_not_nan(weight_double, "centroid weight");
      check_not_infinite(weight_double, "centroid weight");
      check_non_zero(weight_double, "centroid weight");

      const auto mean = read_big_endian<double>(is);
      if (!is.good()) throw std::runtime_error("error reading from std::istream");
      check_not_nan(mean, "centroid mean");
      check_not_infinite(mean, "centroid mean");
      check_mean_in_range(mean, min, max);
      const W weight = checked_compat_weight<W>(weight_double);
      centroids.push_back(centroid(checked_compat_value<T>(mean, "centroid mean"), weight));
      add_weight_checked(total_weight, weight);
    }
    return tdigest(false, k, checked_compat_value<T>(min, "min"), checked_compat_value<T>(max, "max"),
        std::move(centroids), total_weight, vector_t(allocator));
  }
  // COMPAT_FLOAT: compatibility with asSmallBytes()
  const auto min = read_big_endian<double>(is); // reference implementation uses doubles for min and max
  const auto max = read_big_endian<double>(is);
  check_not_nan(min, "min");
  check_not_infinite(min, "min");
  check_not_nan(max, "max");
  check_not_infinite(max, "max");
  check_min_max(min, max);
  const auto k = checked_compat_k(read_big_endian<float>(is));
  // reference implementation stores capacities of the array of centroids and the buffer as shorts
  // they can be derived from k in the constructor
  read<uint32_t>(is); // unused
  const auto num_centroids = read_big_endian<uint16_t>(is);
  vector_centroid centroids(num_centroids, centroid(0, 0), allocator);
  uint64_t total_weight = 0;
  for (auto& c: centroids) {
    const auto weight_float = read_big_endian<float>(is);
    check_not_nan(weight_float, "centroid weight");
    check_not_infinite(weight_float, "centroid weight");
    const auto mean = read_big_endian<float>(is);
    check_not_nan(mean, "centroid mean");
    check_not_infinite(mean, "centroid mean");
    check_mean_in_range(mean, min, max);
    const W weight = checked_compat_weight<W>(weight_float);
    c = centroid(mean, weight);
    add_weight_checked(total_weight, weight);
  }
  return tdigest(false, k, checked_compat_value<T>(min, "min"), checked_compat_value<T>(max, "max"),
        std::move(centroids), total_weight, vector_t(allocator));
}

// compatibility with the format of the reference implementation
// default byte order of ByteBuffer is used there, which is big endian
template<typename T, typename A>
tdigest<T, A> tdigest<T, A>::deserialize_compat(const void* bytes, size_t size, const A& allocator) {
  const char* ptr = static_cast<const char*>(bytes);
  // this method was called because the first three bytes were zeros
  // so read one more byte to see if it looks like the reference implementation format
  const auto type = *ptr++;
  if (type != COMPAT_DOUBLE && type != COMPAT_FLOAT) {
    throw std::invalid_argument("unexpected sketch preamble: 0 0 0 " + std::to_string(type));
  }
  const char* end_ptr = static_cast<const char*>(bytes) + size;
  if (type == COMPAT_DOUBLE) { // compatibility with asBytes()
    ensure_minimum_memory(end_ptr - ptr, sizeof(double) * 3 + sizeof(uint32_t));
    double min;
    ptr += copy_from_mem(ptr, min);
    min = byteswap(min);
    double max;
    ptr += copy_from_mem(ptr, max);
    max = byteswap(max);
    check_not_nan(min, "min");
    check_not_infinite(min, "min");
    check_not_nan(max, "max");
    check_not_infinite(max, "max");
    check_min_max(min, max);
    double k_double;
    ptr += copy_from_mem(ptr, k_double);
    const uint16_t k = checked_compat_k(byteswap(k_double));
    uint32_t num_centroids;
    ptr += copy_from_mem(ptr, num_centroids);
    num_centroids = byteswap(num_centroids);
    ensure_minimum_memory(end_ptr - ptr, sizeof(double) * num_centroids * 2);
    vector_centroid centroids(num_centroids, centroid(0, 0), allocator);
    uint64_t total_weight = 0;
    for (auto& c: centroids) {
      double weight;
      ptr += copy_from_mem(ptr, weight);
      weight = byteswap(weight);
      double mean;
      ptr += copy_from_mem(ptr, mean);
      mean = byteswap(mean);
      check_not_nan(weight, "centroid weight");
      check_not_infinite(weight, "centroid weight");
      check_not_nan(mean, "centroid mean");
      check_not_infinite(mean, "centroid mean");
      check_mean_in_range(mean, min, max);
      const W w = checked_compat_weight<W>(weight);
      c = centroid(checked_compat_value<T>(mean, "centroid mean"), w);
      add_weight_checked(total_weight, w);
    }
    return tdigest(false, k, checked_compat_value<T>(min, "min"), checked_compat_value<T>(max, "max"),
        std::move(centroids), total_weight, vector_t(allocator));
  }
  // COMPAT_FLOAT: compatibility with asSmallBytes()
  ensure_minimum_memory(end_ptr - ptr, sizeof(double) * 2 + sizeof(float) + sizeof(uint16_t) * 3);
  double min; // reference implementation uses doubles for min and max
  ptr += copy_from_mem(ptr, min);
  min = byteswap(min);
  double max;
  ptr += copy_from_mem(ptr, max);
  max = byteswap(max);
  check_not_nan(min, "min");
  check_not_infinite(min, "min");
  check_not_nan(max, "max");
  check_not_infinite(max, "max");
  check_min_max(min, max);
  float k_float;
  ptr += copy_from_mem(ptr, k_float);
  const uint16_t k = checked_compat_k(byteswap(k_float));
  // reference implementation stores capacities of the array of centroids and the buffer as shorts
  // they can be derived from k in the constructor
  ptr += sizeof(uint32_t); // unused
  uint16_t num_centroids;
  ptr += copy_from_mem(ptr, num_centroids);
  num_centroids = byteswap(num_centroids);
  ensure_minimum_memory(end_ptr - ptr, sizeof(float) * num_centroids * 2);
  vector_centroid centroids(num_centroids, centroid(0, 0), allocator);
  uint64_t total_weight = 0;
  for (auto& c: centroids) {
    float weight;
    ptr += copy_from_mem(ptr, weight);
    weight = byteswap(weight);
    float mean;
    ptr += copy_from_mem(ptr, mean);
    mean = byteswap(mean);
    check_not_nan(weight, "centroid weight");
    check_not_infinite(weight, "centroid weight");
    check_not_nan(mean, "centroid mean");
    check_not_infinite(mean, "centroid mean");
    check_mean_in_range(mean, min, max);
    const W w = checked_compat_weight<W>(weight);
    c = centroid(mean, w);
    add_weight_checked(total_weight, w);
  }
  return tdigest(false, k, checked_compat_value<T>(min, "min"), checked_compat_value<T>(max, "max"),
        std::move(centroids), total_weight, vector_t(allocator));
}

template<typename T, typename A>
bool tdigest<T, A>::is_single_value() const {
  return get_total_weight() == 1;
}

template<typename T, typename A>
tdigest<T, A>::tdigest(bool reverse_merge, uint16_t k, T min, T max, vector_centroid&& centroids, uint64_t weight, vector_t&& buffer):
reverse_merge_(reverse_merge),
k_(k),
min_(min),
max_(max),
centroids_capacity_(0),
centroids_(std::move(centroids)),
centroids_weight_(weight),
buffer_(std::move(buffer))
{
  if (k < MIN_K || k > MAX_K) {
    throw std::invalid_argument("k must be from " + std::to_string(MIN_K) + " to " + std::to_string(MAX_K) + ": " + std::to_string(k));
  }
  const size_t fudge = k < 30 ? 30 : 10;
  centroids_capacity_ = 2 * k_ + fudge;
  // centroids_ and buffer_ grow as they fill (see update() and reserve_centroids()) instead of being reserved
  // here: many t-digests (e.g. per-group aggregation states) hold few values
}

template<typename T, typename A>
void tdigest<T, A>::reserve() {
  centroids_.reserve(centroids_capacity_);
  buffer_.reserve(centroids_capacity_ * BUFFER_MULTIPLIER);
}

template<typename T, typename A>
void tdigest<T, A>::reserve_centroids(size_t num) {
  num = std::min(num, centroids_capacity_);
  if (centroids_.capacity() < num) {
    centroids_.reserve(std::max(num, std::min(2 * centroids_.capacity(), centroids_capacity_)));
  }
}

template<typename T, typename A>
void tdigest<T, A>::check_split_points(const T* values, uint32_t size) {
  for (uint32_t i = 0; i < size ; i++) {
    if (std::isnan(values[i])) {
      throw std::invalid_argument("Values must not be NaN");
    }
    if ((i < (size - 1)) && !(values[i] < values[i + 1])) {
      throw std::invalid_argument("Values must be unique and monotonically increasing");
    }
  }
}

template <typename T, typename A>
typename tdigest<T, A>::const_iterator tdigest<T, A>::begin() const {
  return tdigest<T, A>::const_iterator(*this, false);
}

template <typename T, typename A>
  typename tdigest<T, A>::const_iterator tdigest<T, A>::end() const {
  return tdigest::const_iterator(*this, true);
}

template<typename T, typename A>
tdigest<T, A>::const_iterator::const_iterator(const tdigest& tdigest_, const bool is_end):
  centroids_(tdigest_.get_allocator())
{
  // Create a copy of the tdigest to generate the centroids after processing the buffered values
  tdigest tmp(tdigest_);
  tmp.compress();
  centroids_.insert(centroids_.end(), tmp.centroids_.begin(), tmp.centroids_.end());

  if (is_end) {
    index_ = static_cast<uint32_t>(centroids_.size());
  } else {
    index_ = 0;
  }
}

template<typename T, typename A>
typename tdigest<T, A>::const_iterator& tdigest<T, A>::const_iterator::operator++() {
  ++index_;
  return *this;
}

template<typename T, typename A>
typename tdigest<T, A>::const_iterator& tdigest<T, A>::const_iterator::operator++(int) {
  const_iterator tmp(*this);
  operator++();
  return tmp;
}

template<typename T, typename A>
bool tdigest<T, A>::const_iterator::operator==(const const_iterator& other) const {
  return index_ == other.index_;
}

template<typename T, typename A>
bool tdigest<T, A>::const_iterator::operator!=(const const_iterator& other) const {
  return !operator==(other);
}

template<typename T, typename A>
auto tdigest<T, A>::const_iterator::operator*() const -> reference {
  return value_type(centroids_[index_].get_mean(), centroids_[index_].get_weight());
}

template<typename T, typename A>
auto tdigest<T, A>::const_iterator::operator->() const -> pointer {
  return **this;
}

} /* namespace datasketches */

#endif // _TDIGEST_IMPL_HPP_
