/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <atomic>
#include <cstddef>
#include <functional>
#include <memory>
#include <string>
#include <tuple>
#include <vector>

#include <tensorpipe/common/error.h>
#include <tensorpipe/transport/context_impl_boilerplate.h>
#include <tensorpipe/transport/uv/loop.h>
#include <tensorpipe/transport/uv/uv.h>

namespace tensorpipe {
namespace transport {
namespace uv {

class ConnectionImpl;
class ListenerImpl;

class ContextImpl final
    : public ContextImplBoilerplate<ContextImpl, ListenerImpl, ConnectionImpl> {
 public:
  static std::shared_ptr<ContextImpl> create(std::size_t numLoops);

  ContextImpl();

  std::shared_ptr<Connection> connect(std::string addr);
  void setId(std::string id);

  ContextImpl& nextAcceptContext();

  // Implement the DeferredExecutor interface.
  bool inLoop() const override;
  void deferToLoop(std::function<void()> fn) override;

  std::unique_ptr<TCPHandle> createHandle();

 protected:
  // Implement the entry points called by ContextImplBoilerplate.
  void handleErrorImpl() override;
  void joinImpl() override;

 private:
  ContextImpl& contextFor(std::size_t index);

  Loop loop_;
  // Only the primary context owns other contexts and creates listeners.
  std::vector<std::shared_ptr<ContextImpl>> workers_;
  std::atomic<std::size_t> nextConnectLoop_{0};
  std::size_t nextAcceptLoop_{0};
};

} // namespace uv
} // namespace transport
} // namespace tensorpipe
