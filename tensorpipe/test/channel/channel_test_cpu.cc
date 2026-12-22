/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <tensorpipe/test/channel/channel_test_cpu.h>

#include <numeric>

#include <tensorpipe/test/channel/channel_test.h>

using namespace tensorpipe;
using namespace tensorpipe::channel;

// Call send and recv with a null pointer and a length of 0.
class NullPointerTest : public ClientServerChannelTestCase {
  void server(std::shared_ptr<Channel> channel) override {
    // Perform send and wait for completion.
    std::future<Error> sendFuture =
        sendWithFuture(channel, CpuBuffer{.ptr = nullptr}, 0);
    Error sendError = sendFuture.get();
    EXPECT_FALSE(sendError) << sendError.what();

    this->peers_->done(PeerGroup::kServer);
    this->peers_->join(PeerGroup::kServer);
  }

  void client(std::shared_ptr<Channel> channel) override {
    // Perform recv and wait for completion.
    std::future<Error> recvFuture =
        recvWithFuture(channel, CpuBuffer{.ptr = nullptr}, 0);
    Error recvError = recvFuture.get();
    EXPECT_FALSE(recvError) << recvError.what();

    this->peers_->done(PeerGroup::kClient);
    this->peers_->join(PeerGroup::kClient);
  }
};

CHANNEL_TEST(CpuChannelTestSuite, NullPointer);

// An on-demand executor may drain completed callbacks before the API returns.
// Gate the payload on recv returning instead of blocking callbacks with a
// mutex.
class RecvDoesNotBlockWaitingForDataTest : public ClientServerChannelTestCase {
  static constexpr auto kDataSize = 256;

 public:
  void server(std::shared_ptr<Channel> channel) override {
    EXPECT_EQ(this->peers_->recv(PeerGroup::kServer), "recv posted");

    // Initialize with sequential values.
    std::vector<uint8_t> data(kDataSize);
    std::iota(data.begin(), data.end(), 0);

    // Perform send and wait for completion.
    auto sendFuture =
        sendWithFuture(channel, CpuBuffer{.ptr = data.data()}, kDataSize);
    Error sendError = sendFuture.get();
    EXPECT_FALSE(sendError) << sendError.what();

    this->peers_->done(PeerGroup::kServer);
    this->peers_->join(PeerGroup::kServer);
  }

  void client(std::shared_ptr<Channel> channel) override {
    // Initialize with zeroes.
    std::vector<uint8_t> data(kDataSize);
    std::fill(data.begin(), data.end(), 0);

    // Perform recv and wait for completion.
    auto recvFuture =
        recvWithFuture(channel, CpuBuffer{.ptr = data.data()}, kDataSize);
    this->peers_->send(PeerGroup::kServer, "recv posted");
    Error recvError = recvFuture.get();
    EXPECT_FALSE(recvError) << recvError.what();

    // Validate contents of vector.
    for (auto i = 0; i < kDataSize; i++) {
      EXPECT_EQ(data[i], i);
    }

    this->peers_->done(PeerGroup::kClient);
    this->peers_->join(PeerGroup::kClient);
  }
};

CHANNEL_TEST(CpuChannelTestSuite, RecvDoesNotBlockWaitingForData);
