/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <array>
#include <chrono>
#include <cstddef>
#include <future>
#include <memory>
#include <set>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

#include <tensorpipe/test/transport/uv/uv_test.h>

using namespace tensorpipe;
using namespace tensorpipe::transport;

namespace {

UVTransportTestHelper helper;
#ifdef __linux__
UVTransportTestHelper multiLoopHelper(4);

template <typename T>
std::pair<std::shared_ptr<std::promise<T>>, std::future<T>> makeCompletion() {
  auto completion = std::make_shared<std::promise<T>>();
  return std::make_pair(completion, completion->get_future());
}
#endif
} // namespace

INSTANTIATE_TEST_CASE_P(Uv, TransportTest, ::testing::Values(&helper));

TEST(UvLoop, RejectsZeroLoops) {
  EXPECT_THROW(uv::createWithNumLoops(0), std::invalid_argument);
}

#ifndef __linux__
TEST(UvLoop, RejectsMultipleLoopsOnUnsupportedPlatforms) {
  EXPECT_THROW(uv::createWithNumLoops(2), std::invalid_argument);
}
#else
INSTANTIATE_TEST_CASE_P(
    UvMultiLoop,
    TransportTest,
    ::testing::Values(&multiLoopHelper));

TEST(UvMultiLoop, KeepsConnectionsOnAssignedLoopsAndJoinsPendingReads) {
  constexpr std::size_t kLoops = 4;
  constexpr std::size_t kConnections = 2 * kLoops;
  constexpr auto kTimeout = std::chrono::seconds(5);

  for (const std::size_t clientLoops : {std::size_t{1}, kLoops}) {
    SCOPED_TRACE(clientLoops);
    std::array<char, kConnections> payloads{};
    auto server = uv::createWithNumLoops(kLoops);
    auto client = uv::createWithNumLoops(clientLoops);
    auto listener = server->listen("127.0.0.1");
    const auto addr = listener->addr();
    std::vector<std::shared_ptr<Connection>> incoming;
    std::vector<std::shared_ptr<Connection>> outgoing;
    for (std::size_t i = 0; i < kConnections; ++i) {
      auto accepted = makeCompletion<std::shared_ptr<Connection>>();
      listener->accept(
          [promise = accepted.first](
              const Error& error, std::shared_ptr<Connection> connection) {
            EXPECT_FALSE(error) << error.what();
            promise->set_value(std::move(connection));
          });
      outgoing.push_back(client->connect(addr));
      ASSERT_EQ(accepted.second.wait_for(kTimeout), std::future_status::ready);
      incoming.push_back(accepted.second.get());
      ASSERT_NE(incoming.back(), nullptr);
      payloads[i] = static_cast<char>(i);
    }

    std::array<std::thread::id, kConnections> readThreads{};
    std::array<std::thread::id, kConnections> writeThreads{};
    for (int round = 0; round < 2; ++round) {
      std::vector<std::future<std::thread::id>> reads;
      std::vector<std::future<std::thread::id>> writes;
      for (std::size_t i = 0; i < kConnections; ++i) {
        auto read = makeCompletion<std::thread::id>();
        auto write = makeCompletion<std::thread::id>();
        incoming[i]->read(
            [promise = read.first, expected = payloads[i]](
                const Error& error, const void* ptr, std::size_t len) {
              EXPECT_FALSE(error) << error.what();
              EXPECT_EQ(len, 1);
              if (!error && len == 1) {
                EXPECT_EQ(*static_cast<const char*>(ptr), expected);
              }
              promise->set_value(std::this_thread::get_id());
            });
        outgoing[i]->write(
            &payloads[i], 1, [promise = write.first](const Error& error) {
              EXPECT_FALSE(error) << error.what();
              promise->set_value(std::this_thread::get_id());
            });
        reads.push_back(std::move(read.second));
        writes.push_back(std::move(write.second));
      }

      for (std::size_t i = 0; i < kConnections; ++i) {
        ASSERT_EQ(reads[i].wait_for(kTimeout), std::future_status::ready);
        ASSERT_EQ(writes[i].wait_for(kTimeout), std::future_status::ready);
        const auto readThread = reads[i].get();
        const auto writeThread = writes[i].get();
        if (round == 0) {
          readThreads[i] = readThread;
          writeThreads[i] = writeThread;
        } else {
          EXPECT_EQ(readThread, readThreads[i]);
          EXPECT_EQ(writeThread, writeThreads[i]);
        }
      }
    }
    EXPECT_EQ(
        std::set<std::thread::id>(readThreads.begin(), readThreads.end())
            .size(),
        kLoops);
    EXPECT_EQ(
        std::set<std::thread::id>(writeThreads.begin(), writeThreads.end())
            .size(),
        clientLoops);
    for (std::size_t i = 0; i < kConnections; ++i) {
      EXPECT_EQ(readThreads[i], readThreads[i % kLoops]);
      EXPECT_EQ(writeThreads[i], writeThreads[i % clientLoops]);
    }

    std::vector<std::future<Error>> pendingReads;
    for (const auto& connection : incoming) {
      auto completion = makeCompletion<Error>();
      connection->read([promise = completion.first](
                           const Error& error, const void*, std::size_t) {
        promise->set_value(error);
      });
      pendingReads.push_back(std::move(completion.second));
    }
    server->join();
    for (auto& pendingRead : pendingReads) {
      ASSERT_EQ(
          pendingRead.wait_for(std::chrono::seconds(0)),
          std::future_status::ready);
      EXPECT_TRUE(pendingRead.get());
    }
  }
}
#endif
