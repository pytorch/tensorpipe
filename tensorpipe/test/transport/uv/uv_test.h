/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <tensorpipe/test/transport/transport_test.h>
#include <tensorpipe/transport/uv/factory.h>

class UVTransportTestHelper : public TransportTestHelper {
 public:
  explicit UVTransportTestHelper(std::size_t numLoops = 1)
      : numLoops_(numLoops) {}

 protected:
  std::shared_ptr<tensorpipe::transport::Context> getContextInternal()
      override {
    return numLoops_ == 1
        ? tensorpipe::transport::uv::create()
        : tensorpipe::transport::uv::createWithNumLoops(numLoops_);
  }

 public:
  std::string defaultAddr() override {
    return "127.0.0.1";
  }

 private:
  const std::size_t numLoops_;
};
