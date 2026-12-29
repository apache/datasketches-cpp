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

#include <vector>
#include <utility>

#include <iostream>
#include <iterator>
#include <limits>
#include <string>

#include "quantiles_sorted_view.hpp"
#include <postfix_increment_check.hpp>

namespace datasketches {

TEST_CASE("empty", "sorted view") {
  auto view = quantiles_sorted_view<float, std::less<float>, std::allocator<float>>(1, std::less<float>(), std::allocator<float>());
  REQUIRE_THROWS_AS(view.get_rank(0), std::runtime_error);
  REQUIRE_THROWS_AS(view.get_quantile(0), std::runtime_error);
  const float split_points[1] {0};
  REQUIRE_THROWS_AS(view.get_CDF(split_points, 1), std::runtime_error);
  REQUIRE_THROWS_AS(view.get_PMF(split_points, 1), std::runtime_error);
}

TEST_CASE("set 0", "sorted view") {
  auto view = quantiles_sorted_view<float, std::less<float>, std::allocator<float>>(1, std::less<float>(), std::allocator<float>());
    std::vector<float> l0 {10};
    view.add(l0.begin(), l0.end(), 1);
    view.convert_to_cummulative();
    REQUIRE(view.size() == 1);

    auto it = view.begin();
    // using operator->
    REQUIRE(it->first == 10);
    REQUIRE(it->second == 1);
    // using operator*
    REQUIRE((*it).first == 10);
    REQUIRE((*it).second == 1);
    REQUIRE(it.get_weight() == 1);
    REQUIRE(it.get_cumulative_weight() == 1);
    REQUIRE(it.get_cumulative_weight(false) == 0);
    ++it;
    REQUIRE(it == view.end());

    REQUIRE(view.get_rank(5, true) == 0);
    REQUIRE(view.get_rank(10, true) == 1);
    REQUIRE(view.get_rank(15, true) == 1);

    REQUIRE(view.get_rank(5, false) == 0);
    REQUIRE(view.get_rank(10, false) == 0);
    REQUIRE(view.get_rank(15, false) == 1);

    REQUIRE(view.get_quantile(0, true) == 10);
    REQUIRE(view.get_quantile(0.5, true) == 10);
    REQUIRE(view.get_quantile(1, true) == 10);

    REQUIRE(view.get_quantile(0, false) == 10);
    REQUIRE(view.get_quantile(0.5, false) == 10);
    REQUIRE(view.get_quantile(1, false) == 10);
}

TEST_CASE("set 1", "sorted view") {
  auto view = quantiles_sorted_view<float, std::less<float>, std::allocator<float>>(1, std::less<float>(), std::allocator<float>());
    std::vector<float> l0 {10, 10};
    view.add(l0.begin(), l0.end(), 1);
    view.convert_to_cummulative();
    REQUIRE(view.size() == 2);

    auto it = view.begin();
    REQUIRE(it->first == 10);
    REQUIRE(it->second == 1);
    REQUIRE(it.get_weight() == 1);
    REQUIRE(it.get_cumulative_weight() == 1);
    REQUIRE(it.get_cumulative_weight(false) == 0);
    ++it;
    REQUIRE(it->first == 10);
    REQUIRE(it->second == 2);
    REQUIRE(it.get_weight() == 1);
    REQUIRE(it.get_cumulative_weight() == 2);
    REQUIRE(it.get_cumulative_weight(false) == 1);
    ++it;
    REQUIRE(it == view.end());

    REQUIRE(view.get_rank(5, true) == 0);
    REQUIRE(view.get_rank(10, true) == 1);
    REQUIRE(view.get_rank(15, true) == 1);

    REQUIRE(view.get_rank(5, false) == 0);
    REQUIRE(view.get_rank(10, false) == 0);
    REQUIRE(view.get_rank(15, false) == 1);

    REQUIRE(view.get_quantile(0, true) == 10);
    REQUIRE(view.get_quantile(0.25, true) == 10);
    REQUIRE(view.get_quantile(0.5, true) == 10);
    REQUIRE(view.get_quantile(0.75, true) == 10);
    REQUIRE(view.get_quantile(1, true) == 10);

    REQUIRE(view.get_quantile(0, false) == 10);
    REQUIRE(view.get_quantile(0.25, false) == 10);
    REQUIRE(view.get_quantile(0.5, false) == 10);
    REQUIRE(view.get_quantile(0.75, false) == 10);
    REQUIRE(view.get_quantile(1, false) == 10);
}

TEST_CASE("set 2", "sorted view") {
  auto view = quantiles_sorted_view<float, std::less<float>, std::allocator<float>>(1, std::less<float>(), std::allocator<float>());
    std::vector<float> l1 {10, 20, 30, 40};
    view.add(l1.begin(), l1.end(), 2);
    view.convert_to_cummulative();
    REQUIRE(view.size() == 4);

    auto it = view.begin();
    REQUIRE(it->first == 10);
    REQUIRE(it->second == 2);
    REQUIRE(it.get_weight() == 2);
    REQUIRE(it.get_cumulative_weight() == 2);
    REQUIRE(it.get_cumulative_weight(false) == 0);
    ++it;
    REQUIRE(it->first == 20);
    REQUIRE(it->second == 4);
    REQUIRE(it.get_weight() == 2);
    REQUIRE(it.get_cumulative_weight() == 4);
    REQUIRE(it.get_cumulative_weight(false) == 2);
    ++it;
    REQUIRE(it->first == 30);
    REQUIRE(it->second == 6);
    REQUIRE(it.get_weight() == 2);
    REQUIRE(it.get_cumulative_weight() == 6);
    REQUIRE(it.get_cumulative_weight(false) == 4);
    ++it;
    REQUIRE(it->first == 40);
    REQUIRE(it->second == 8);
    REQUIRE(it.get_weight() == 2);
    REQUIRE(it.get_cumulative_weight() == 8);
    REQUIRE(it.get_cumulative_weight(false) == 6);
    ++it;
    REQUIRE(it == view.end());

    REQUIRE(view.get_rank(5, true) == 0);
    REQUIRE(view.get_rank(10, true) == 0.25);
    REQUIRE(view.get_rank(15, true) == 0.25);
    REQUIRE(view.get_rank(20, true) == 0.5);
    REQUIRE(view.get_rank(25, true) == 0.5);
    REQUIRE(view.get_rank(30, true) == 0.75);
    REQUIRE(view.get_rank(35, true) == 0.75);
    REQUIRE(view.get_rank(40, true) == 1);
    REQUIRE(view.get_rank(45, true) == 1);

    REQUIRE(view.get_rank(5, false) == 0);
    REQUIRE(view.get_rank(10, false) == 0);
    REQUIRE(view.get_rank(15, false) == 0.25);
    REQUIRE(view.get_rank(20, false) == 0.25);
    REQUIRE(view.get_rank(25, false) == 0.5);
    REQUIRE(view.get_rank(30, false) == 0.5);
    REQUIRE(view.get_rank(35, false) == 0.75);
    REQUIRE(view.get_rank(40, false) == 0.75);
    REQUIRE(view.get_rank(45, false) == 1);

    REQUIRE(view.get_quantile(0, true) == 10);
    REQUIRE(view.get_quantile(0.0625, true) == 10);
    REQUIRE(view.get_quantile(0.125, true) == 10);
    REQUIRE(view.get_quantile(0.1875, true) == 10);
    REQUIRE(view.get_quantile(0.25, true) == 10);
    REQUIRE(view.get_quantile(0.3125, true) == 20);
    REQUIRE(view.get_quantile(0.375, true) == 20);
    REQUIRE(view.get_quantile(0.4375, true) == 20);
    REQUIRE(view.get_quantile(0.5, true) == 20);
    REQUIRE(view.get_quantile(0.5625, true) == 30);
    REQUIRE(view.get_quantile(0.625, true) == 30);
    REQUIRE(view.get_quantile(0.6875, true) == 30);
    REQUIRE(view.get_quantile(0.75, true) == 30);
    REQUIRE(view.get_quantile(0.8125, true) == 40);
    REQUIRE(view.get_quantile(0.875, true) == 40);
    REQUIRE(view.get_quantile(0.9375, true) == 40);
    REQUIRE(view.get_quantile(1, true) == 40);

    REQUIRE(view.get_quantile(0, false) == 10);
    REQUIRE(view.get_quantile(0.0625, false) == 10);
    REQUIRE(view.get_quantile(0.125, false) == 10);
    REQUIRE(view.get_quantile(0.1875, false) == 10);
    REQUIRE(view.get_quantile(0.25, false) == 20);
    REQUIRE(view.get_quantile(0.3125, false) == 20);
    REQUIRE(view.get_quantile(0.375, false) == 20);
    REQUIRE(view.get_quantile(0.4375, false) == 20);
    REQUIRE(view.get_quantile(0.5, false) == 30);
    REQUIRE(view.get_quantile(0.5625, false) == 30);
    REQUIRE(view.get_quantile(0.625, false) == 30);
    REQUIRE(view.get_quantile(0.6875, false) == 30);
    REQUIRE(view.get_quantile(0.75, false) == 40);
    REQUIRE(view.get_quantile(0.8125, false) == 40);
    REQUIRE(view.get_quantile(0.875, false) == 40);
    REQUIRE(view.get_quantile(0.9375, false) == 40);
    REQUIRE(view.get_quantile(1, false) == 40);
}

TEST_CASE("set 3", "sorted view") {
  auto view = quantiles_sorted_view<float, std::less<float>, std::allocator<float>>(8, std::less<float>(), std::allocator<float>());
    std::vector<float> l1 {10, 20, 20, 30, 30, 30, 40, 50};
    view.add(l1.begin(), l1.end(), 2);
    view.convert_to_cummulative();
    REQUIRE(view.size() == 8);

    auto it = view.begin();
    REQUIRE(it->first == 10);
    REQUIRE(it->second == 2);
    REQUIRE(it.get_weight() == 2);
    ++it;
    REQUIRE(it->first == 20);
    REQUIRE(it->second == 4);
    REQUIRE(it.get_weight() == 2);
    ++it;
    REQUIRE(it->first == 20);
    REQUIRE(it->second == 6);
    REQUIRE(it.get_weight() == 2);
    ++it;
    REQUIRE(it->first == 30);
    REQUIRE(it->second == 8);
    REQUIRE(it.get_weight() == 2);
    ++it;
    REQUIRE(it->first == 30);
    REQUIRE(it->second == 10);
    REQUIRE(it.get_weight() == 2);
    ++it;
    REQUIRE(it->first == 30);
    REQUIRE(it->second == 12);
    REQUIRE(it.get_weight() == 2);
    ++it;
    REQUIRE(it->first == 40);
    REQUIRE(it->second == 14);
    REQUIRE(it.get_weight() == 2);
    ++it;
    REQUIRE(it->first == 50);
    REQUIRE(it->second == 16);
    REQUIRE(it.get_weight() == 2);

    REQUIRE(view.get_rank(5, true) == 0);
    REQUIRE(view.get_rank(10, true) == 0.125);
    REQUIRE(view.get_rank(15, true) == 0.125);
    REQUIRE(view.get_rank(20, true) == 0.375);
    REQUIRE(view.get_rank(25, true) == 0.375);
    REQUIRE(view.get_rank(30, true) == 0.75);
    REQUIRE(view.get_rank(35, true) == 0.75);
    REQUIRE(view.get_rank(40, true) == 0.875);
    REQUIRE(view.get_rank(45, true) == 0.875);
    REQUIRE(view.get_rank(50, true) == 1);
    REQUIRE(view.get_rank(55, true) == 1);

    REQUIRE(view.get_rank(5, false) == 0);
    REQUIRE(view.get_rank(10, false) == 0);
    REQUIRE(view.get_rank(15, false) == 0.125);
    REQUIRE(view.get_rank(20, false) == 0.125);
    REQUIRE(view.get_rank(25, false) == 0.375);
    REQUIRE(view.get_rank(30, false) == 0.375);
    REQUIRE(view.get_rank(35, false) == 0.75);
    REQUIRE(view.get_rank(40, false) == 0.75);
    REQUIRE(view.get_rank(45, false) == 0.875);
    REQUIRE(view.get_rank(50, false) == 0.875);
    REQUIRE(view.get_rank(55, false) == 1);

    REQUIRE(view.get_quantile(0, true) == 10);
    REQUIRE(view.get_quantile(0.03125, true) == 10);
    REQUIRE(view.get_quantile(0.0625, true) == 10);
    REQUIRE(view.get_quantile(0.09375, true) == 10);
    REQUIRE(view.get_quantile(0.125, true) == 10);
    REQUIRE(view.get_quantile(0.15625, true) == 20);
    REQUIRE(view.get_quantile(0.1875, true) == 20);
    REQUIRE(view.get_quantile(0.21875, true) == 20);
    REQUIRE(view.get_quantile(0.25, true) == 20);
    REQUIRE(view.get_quantile(0.28125, true) == 20);
    REQUIRE(view.get_quantile(0.3125, true) == 20);
    REQUIRE(view.get_quantile(0.34375, true) == 20);
    REQUIRE(view.get_quantile(0.375, true) == 20);
    REQUIRE(view.get_quantile(0.40625, true) == 30);
    REQUIRE(view.get_quantile(0.4375, true) == 30);
    REQUIRE(view.get_quantile(0.46875, true) == 30);
    REQUIRE(view.get_quantile(0.5, true) == 30);
    REQUIRE(view.get_quantile(0.53125, true) == 30);
    REQUIRE(view.get_quantile(0.5625, true) == 30);
    REQUIRE(view.get_quantile(0.59375, true) == 30);
    REQUIRE(view.get_quantile(0.625, true) == 30);
    REQUIRE(view.get_quantile(0.65625, true) == 30);
    REQUIRE(view.get_quantile(0.6875, true) == 30);
    REQUIRE(view.get_quantile(0.71875, true) == 30);
    REQUIRE(view.get_quantile(0.75, true) == 30);
    REQUIRE(view.get_quantile(0.78125, true) == 40);
    REQUIRE(view.get_quantile(0.8125, true) == 40);
    REQUIRE(view.get_quantile(0.84375, true) == 40);
    REQUIRE(view.get_quantile(0.875, true) == 40);
    REQUIRE(view.get_quantile(0.90625, true) == 50);
    REQUIRE(view.get_quantile(0.9375, true) == 50);
    REQUIRE(view.get_quantile(0.96875, true) == 50);
    REQUIRE(view.get_quantile(1, true) == 50);

    REQUIRE(view.get_quantile(0, false) == 10);
    REQUIRE(view.get_quantile(0.03125, false) == 10);
    REQUIRE(view.get_quantile(0.0625, false) == 10);
    REQUIRE(view.get_quantile(0.09375, false) == 10);
    REQUIRE(view.get_quantile(0.125, false) == 20);
    REQUIRE(view.get_quantile(0.15625, false) == 20);
    REQUIRE(view.get_quantile(0.1875, false) == 20);
    REQUIRE(view.get_quantile(0.21875, false) == 20);
    REQUIRE(view.get_quantile(0.25, false) == 20);
    REQUIRE(view.get_quantile(0.28125, false) == 20);
    REQUIRE(view.get_quantile(0.3125, false) == 20);
    REQUIRE(view.get_quantile(0.34375, false) == 20);
    REQUIRE(view.get_quantile(0.375, false) == 30);
    REQUIRE(view.get_quantile(0.40625, false) == 30);
    REQUIRE(view.get_quantile(0.4375, false) == 30);
    REQUIRE(view.get_quantile(0.46875, false) == 30);
    REQUIRE(view.get_quantile(0.5, false) == 30);
    REQUIRE(view.get_quantile(0.53125, false) == 30);
    REQUIRE(view.get_quantile(0.5625, false) == 30);
    REQUIRE(view.get_quantile(0.59375, false) == 30);
    REQUIRE(view.get_quantile(0.625, false) == 30);
    REQUIRE(view.get_quantile(0.65625, false) == 30);
    REQUIRE(view.get_quantile(0.6875, false) == 30);
    REQUIRE(view.get_quantile(0.71875, false) == 30);
    REQUIRE(view.get_quantile(0.75, false) == 40);
    REQUIRE(view.get_quantile(0.78125, false) == 40);
    REQUIRE(view.get_quantile(0.8125, false) == 40);
    REQUIRE(view.get_quantile(0.84375, false) == 40);
    REQUIRE(view.get_quantile(0.875, false) == 50);
    REQUIRE(view.get_quantile(0.90625, false) == 50);
    REQUIRE(view.get_quantile(0.9375, false) == 50);
    REQUIRE(view.get_quantile(0.96875, false) == 50);
    REQUIRE(view.get_quantile(1, false) == 50);
}

TEST_CASE("set 4", "sorted view") {
  auto view = quantiles_sorted_view<float, std::less<float>, std::allocator<float>>(8, std::less<float>(), std::allocator<float>());
    std::vector<float> l1 {10, 20, 30, 40};
    view.add(l1.begin(), l1.end(), 2);
    std::vector<float> l0 {10, 20, 30, 40};
    view.add(l0.begin(), l0.end(), 1);
    view.convert_to_cummulative();
    REQUIRE(view.size() == 8);

    auto it = view.begin();
    REQUIRE(it->first == 10);
    REQUIRE(it->second == 2);
    REQUIRE(it.get_weight() == 2);
    ++it;
    REQUIRE(it->first == 10);
    REQUIRE(it->second == 3);
    REQUIRE(it.get_weight() == 1);
    ++it;
    REQUIRE(it->first == 20);
    REQUIRE(it->second == 5);
    REQUIRE(it.get_weight() == 2);
    ++it;
    REQUIRE(it->first == 20);
    REQUIRE(it->second == 6);
    REQUIRE(it.get_weight() == 1);
    ++it;
    REQUIRE(it->first == 30);
    REQUIRE(it->second == 8);
    REQUIRE(it.get_weight() == 2);
    ++it;
    REQUIRE(it->first == 30);
    REQUIRE(it->second == 9);
    REQUIRE(it.get_weight() == 1);
    ++it;
    REQUIRE(it->first == 40);
    REQUIRE(it->second == 11);
    REQUIRE(it.get_weight() == 2);
    ++it;
    REQUIRE(it->first == 40);
    REQUIRE(it->second == 12);
    REQUIRE(it.get_weight() == 1);

    REQUIRE(view.get_rank(5, true) == 0);
    REQUIRE(view.get_rank(10, true) == 0.25);
    REQUIRE(view.get_rank(15, true) == 0.25);
    REQUIRE(view.get_rank(20, true) == 0.5);
    REQUIRE(view.get_rank(25, true) == 0.5);
    REQUIRE(view.get_rank(30, true) == 0.75);
    REQUIRE(view.get_rank(35, true) == 0.75);
    REQUIRE(view.get_rank(40, true) == 1);
    REQUIRE(view.get_rank(45, true) == 1);

    REQUIRE(view.get_rank(5, false) == 0);
    REQUIRE(view.get_rank(10, false) == 0);
    REQUIRE(view.get_rank(15, false) == 0.25);
    REQUIRE(view.get_rank(20, false) == 0.25);
    REQUIRE(view.get_rank(25, false) == 0.5);
    REQUIRE(view.get_rank(30, false) == 0.5);
    REQUIRE(view.get_rank(35, false) == 0.75);
    REQUIRE(view.get_rank(40, false) == 0.75);
    REQUIRE(view.get_rank(45, false) == 1);

    REQUIRE(view.get_quantile(0, true) == 10);
    REQUIRE(view.get_quantile(0.0417, true) == 10);
    REQUIRE(view.get_quantile(0.0833, true) == 10);
    REQUIRE(view.get_quantile(0.125, true) == 10);
    REQUIRE(view.get_quantile(0.1667, true) == 10);
    REQUIRE(view.get_quantile(0.2083, true) == 10);
    REQUIRE(view.get_quantile(0.25, true) == 10);
    REQUIRE(view.get_quantile(0.2917, true) == 20);
    REQUIRE(view.get_quantile(0.3333, true) == 20);
    REQUIRE(view.get_quantile(0.375, true) == 20);
    REQUIRE(view.get_quantile(0.4167, true) == 20);
    REQUIRE(view.get_quantile(0.4583, true) == 20);
    REQUIRE(view.get_quantile(0.5, true) == 20);
    REQUIRE(view.get_quantile(0.5417, true) == 30);
    REQUIRE(view.get_quantile(0.5833, true) == 30);
    REQUIRE(view.get_quantile(0.625, true) == 30);
    REQUIRE(view.get_quantile(0.6667, true) == 30);
    REQUIRE(view.get_quantile(0.7083, true) == 30);
    REQUIRE(view.get_quantile(0.75, true) == 30);
    REQUIRE(view.get_quantile(0.7917, true) == 40);
    REQUIRE(view.get_quantile(0.8333, true) == 40);
    REQUIRE(view.get_quantile(0.875, true) == 40);
    REQUIRE(view.get_quantile(0.9167, true) == 40);
    REQUIRE(view.get_quantile(0.9583, true) == 40);
    REQUIRE(view.get_quantile(1, true) == 40);

    REQUIRE(view.get_quantile(0, false) == 10);
    REQUIRE(view.get_quantile(0.0417, false) == 10);
    REQUIRE(view.get_quantile(0.0833, false) == 10);
    REQUIRE(view.get_quantile(0.125, false) == 10);
    REQUIRE(view.get_quantile(0.1667, false) == 10);
    REQUIRE(view.get_quantile(0.2083, false) == 10);
    REQUIRE(view.get_quantile(0.25, false) == 20);
    REQUIRE(view.get_quantile(0.2917, false) == 20);
    REQUIRE(view.get_quantile(0.3333, false) == 20);
    REQUIRE(view.get_quantile(0.375, false) == 20);
    REQUIRE(view.get_quantile(0.4167, false) == 20);
    REQUIRE(view.get_quantile(0.4583, false) == 20);
    REQUIRE(view.get_quantile(0.5, false) == 30);
    REQUIRE(view.get_quantile(0.5417, false) == 30);
    REQUIRE(view.get_quantile(0.5833, false) == 30);
    REQUIRE(view.get_quantile(0.625, false) == 30);
    REQUIRE(view.get_quantile(0.6667, false) == 30);
    REQUIRE(view.get_quantile(0.7083, false) == 30);
    REQUIRE(view.get_quantile(0.75, false) == 40);
    REQUIRE(view.get_quantile(0.7917, false) == 40);
    REQUIRE(view.get_quantile(0.8333, false) == 40);
    REQUIRE(view.get_quantile(0.875, false) == 40);
    REQUIRE(view.get_quantile(0.9167, false) == 40);
    REQUIRE(view.get_quantile(0.9583, false) == 40);
    REQUIRE(view.get_quantile(1, false) == 40);
}

TEST_CASE("add empty items", "sorted view") {
  auto view = quantiles_sorted_view<float, std::less<float>, std::allocator<float>>(4, std::less<float>(), std::allocator<float>());
  std::vector<float> empty;
  std::vector<float> l0 {1, 3};
  std::vector<float> l2 {2, 5};
  view.add(empty.begin(), empty.end(), 1);
  view.add(l0.begin(), l0.end(), 1);
  view.add(empty.begin(), empty.end(), 2);
  view.add(l2.begin(), l2.end(), 4);
  view.convert_to_cummulative();
  REQUIRE(view.size() == 4);

  const std::vector<std::pair<float, uint64_t>> expected {{1, 1}, {2, 5}, {3, 6}, {5, 10}};
  auto it = view.begin();
  for (const auto& entry: expected) {
    REQUIRE(it->first == entry.first);
    REQUIRE(it->second == entry.second);
    ++it;
  }
  REQUIRE(it == view.end());
}

TEST_CASE("include min and max", "sorted view") {
  auto view = quantiles_sorted_view<float, std::less<float>, std::allocator<float>>(4, std::less<float>(), std::allocator<float>());
  std::vector<float> l1 {2, 4, 6, 7};
  view.add_min(1);
  view.add(l1.begin(), l1.end(), 2);
  view.convert_to_cummulative(8);
  REQUIRE(view.size() == 6);

  const std::vector<std::pair<float, uint64_t>> expected {{1, 1}, {2, 2}, {4, 4}, {6, 6}, {7, 7}, {8, 8}};
  auto it = view.begin();
  for (const auto& entry: expected) {
    REQUIRE(it->first == entry.first);
    REQUIRE(it->second == entry.second);
    ++it;
  }
  REQUIRE(it == view.end());

  REQUIRE(view.get_quantile(0, true) == 1);
  REQUIRE(view.get_quantile(0, false) == 1);
  REQUIRE(view.get_quantile(1, true) == 8);
  REQUIRE(view.get_quantile(1, false) == 8);

  REQUIRE(view.get_rank(1, true) == 0.125);
  REQUIRE(view.get_rank(8, false) == 0.875);
}

TEST_CASE("include min and max already retained", "sorted view") {
  auto view = quantiles_sorted_view<float, std::less<float>, std::allocator<float>>(4, std::less<float>(), std::allocator<float>());
  std::vector<float> l1 {2, 4, 6, 7};
  view.add(l1.begin(), l1.end(), 2);
  view.convert_to_cummulative(7);
  REQUIRE(view.size() == 4);

  const std::vector<std::pair<float, uint64_t>> expected {{2, 2}, {4, 4}, {6, 6}, {7, 8}};
  auto it = view.begin();
  for (const auto& entry: expected) {
    REQUIRE(it->first == entry.first);
    REQUIRE(it->second == entry.second);
    ++it;
  }
  REQUIRE(it == view.end());
}

TEST_CASE("include min and max with one retained item", "sorted view") {
  auto view = quantiles_sorted_view<float, std::less<float>, std::allocator<float>>(1, std::less<float>(), std::allocator<float>());
  std::vector<float> l2 {5};
  view.add_min(1);
  view.add(l2.begin(), l2.end(), 4);
  view.convert_to_cummulative(9);
  REQUIRE(view.size() == 3);

  const std::vector<std::pair<float, uint64_t>> expected {{1, 1}, {5, 3}, {9, 4}};
  auto it = view.begin();
  for (const auto& entry: expected) {
    REQUIRE(it->first == entry.first);
    REQUIRE(it->second == entry.second);
    ++it;
  }
  REQUIRE(it == view.end());

  REQUIRE(view.get_quantile(0) == 1);
  REQUIRE(view.get_quantile(0.5) == 5);
  REQUIRE(view.get_quantile(1) == 9);
}

TEST_CASE("include only max", "sorted view") {
  auto view = quantiles_sorted_view<float, std::less<float>, std::allocator<float>>(3, std::less<float>(), std::allocator<float>());
  std::vector<float> l1 {2, 4};
  std::vector<float> l0 {6};
  view.add(l1.begin(), l1.end(), 2);
  view.add(l0.begin(), l0.end(), 1);
  view.convert_to_cummulative(8);
  REQUIRE(view.size() == 4);

  // 6 gives its only weight to the max
  const std::vector<std::pair<float, uint64_t>> expected {{2, 2}, {4, 4}, {6, 4}, {8, 5}};
  auto it = view.begin();
  for (const auto& entry: expected) {
    REQUIRE(it->first == entry.first);
    REQUIRE(it->second == entry.second);
    ++it;
  }
  REQUIRE(it == view.end());
}

TEST_CASE("include only min", "sorted view") {
  auto view = quantiles_sorted_view<float, std::less<float>, std::allocator<float>>(3, std::less<float>(), std::allocator<float>());
  std::vector<float> l1 {4, 6};
  std::vector<float> l0 {2};
  view.add_min(1);
  view.add(l1.begin(), l1.end(), 2);
  view.add(l0.begin(), l0.end(), 1);
  view.convert_to_cummulative(6);
  REQUIRE(view.size() == 4);

  // 2 gives its only weight to the min
  const std::vector<std::pair<float, uint64_t>> expected {{1, 1}, {2, 1}, {4, 3}, {6, 5}};
  auto it = view.begin();
  for (const auto& entry: expected) {
    REQUIRE(it->first == entry.first);
    REQUIRE(it->second == entry.second);
    ++it;
  }
  REQUIRE(it == view.end());
}

TEST_CASE("random access with an iterator, strings", "sorted view") {
  auto view = quantiles_sorted_view<std::string, std::less<std::string>, std::allocator<std::string>>(3,
      std::less<std::string>(), std::allocator<std::string>());
  const std::vector<std::string> strings {"a", "b", "c"};
  view.add(strings.begin(), strings.end(), 2);
  view.convert_to_cummulative();
  auto it = view.end();
  REQUIRE(it - view.begin() == 3);
  REQUIRE((*--it).first == "c");
  REQUIRE((*it--).first == "c");
  REQUIRE((*it).first == "b");
  REQUIRE((*(it + 1)).first == "c");
  REQUIRE((*(1 + it)).first == "c");
  REQUIRE((*(it - 1)).first == "a");
  REQUIRE(it[1].first == "c");
  REQUIRE((*(it += 1)).first == "c");
  REQUIRE((*(it -= 2)).first == "a");
  REQUIRE((it + 1).get_weight() == 2);
}

template<typename T>
static void check_reverse_iteration(const std::vector<T>& items) {
  auto view = quantiles_sorted_view<T, std::less<T>, std::allocator<T>>(3, std::less<T>(), std::allocator<T>());
  view.add(items.begin(), items.end(), 2);
  view.convert_to_cummulative();
  using iterator = decltype(view.begin());
  static_assert(std::is_same<typename std::iterator_traits<iterator>::reference, decltype(*view.begin())>::value,
      "reference must be what operator* returns");
  std::reverse_iterator<iterator> it(view.end());
  const std::reverse_iterator<iterator> end(view.begin());
  for (size_t i = items.size(); i > 0; --i) {
    REQUIRE(it != end);
    const auto& entry = *it;
    REQUIRE(entry.first == items[i - 1]);
    REQUIRE(entry.second == 2 * i);
    ++it;
  }
  REQUIRE(it == end);
}

template<typename T>
static void check_iterator_requirements(const std::vector<T>& items) {
  auto view = quantiles_sorted_view<T, std::less<T>, std::allocator<T>>(3, std::less<T>(), std::allocator<T>());
  view.add(items.begin(), items.end(), 2);
  view.convert_to_cummulative();
  using iterator = decltype(view.begin());
  static_assert(std::is_default_constructible<iterator>::value, "must be default constructible");
  static_assert(std::is_same<typename iterator::iterator_concept, std::random_access_iterator_tag>::value,
      "must not be the contiguous tag of the base class");
  static_assert(!std::is_reference<decltype(*view.begin())>::value,
      "must return an entry by value, so that it can outlive the view");
#if defined(__cpp_lib_concepts)
  static_assert(std::random_access_iterator<iterator>, "must be a random access iterator");
#endif
  REQUIRE(std::distance(view.begin(), view.end()) == 3);
  REQUIRE((*std::next(view.begin(), 2)).first == items[2]);
  REQUIRE((*std::prev(view.end())).first == items[2]);
  const std::vector<std::pair<T, uint64_t>> copy(view.begin(), view.end());
  REQUIRE(copy == std::vector<std::pair<T, uint64_t>>({{items[0], 2}, {items[1], 4}, {items[2], 6}}));
}

TEST_CASE("iterator requirements", "sorted view") {
  check_iterator_requirements<float>({1, 2, 3});
  check_iterator_requirements<std::string>({"a", "b", "c"});
}

TEST_CASE("reverse iteration", "sorted view") {
  check_reverse_iteration<float>({1, 2, 3});
  check_reverse_iteration<std::string>({"a", "b", "c"});
}

TEST_CASE("get_quantile rejects a rank outside [0, 1]", "sorted view") {
  auto view = quantiles_sorted_view<float, std::less<float>, std::allocator<float>>(1, std::less<float>(), std::allocator<float>());
  std::vector<float> l0 {10, 20};
  view.add(l0.begin(), l0.end(), 1);
  view.convert_to_cummulative();
  for (bool inclusive: {true, false}) {
    REQUIRE_THROWS_AS(view.get_quantile(-0.5, inclusive), std::invalid_argument);
    REQUIRE_THROWS_AS(view.get_quantile(1.5, inclusive), std::invalid_argument);
    REQUIRE_THROWS_AS(view.get_quantile(std::numeric_limits<double>::quiet_NaN(), inclusive), std::invalid_argument);
    REQUIRE(view.get_quantile(0, inclusive) == 10);
    REQUIRE(view.get_quantile(1, inclusive) == 20);
  }
}

TEST_CASE("increment of an iterator", "sorted view") {
  auto view = quantiles_sorted_view<float, std::less<float>, std::allocator<float>>(3, std::less<float>(), std::allocator<float>());
  const std::vector<float> items {1, 2, 3};
  view.add(items.begin(), items.end(), 2);
  view.convert_to_cummulative();
  check_postfix_increment(view.begin(), view.end(), 3);

  auto string_view = quantiles_sorted_view<std::string, std::less<std::string>, std::allocator<std::string>>(3,
      std::less<std::string>(), std::allocator<std::string>());
  const std::vector<std::string> strings {"a", "b", "c"};
  string_view.add(strings.begin(), strings.end(), 2);
  string_view.convert_to_cummulative();
  check_postfix_increment(string_view.begin(), string_view.end(), 3);
  auto it = string_view.begin();
  REQUIRE((*it++).first == "a");
  REQUIRE((*++it).first == "c");
  REQUIRE(it.get_weight() == 2);
}

} /* namespace datasketches */
