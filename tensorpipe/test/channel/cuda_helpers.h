/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <algorithm>
#include <cstdlib>
#include <tuple>
#include <vector>

#include <gtest/gtest.h>

#include <tensorpipe/common/cuda.h>
#include <tensorpipe/common/cuda_lib.h>

namespace tensorpipe {

inline ::testing::AssertionResult initializedCudaContexts(
    const std::vector<int>& expectedDeviceIndices) {
  // Preserve the opt-out used by existing test environments.
  char* shouldSkip = std::getenv("TP_SKIP_CHECK_OPEN_CUDA_CTXS");
  if (shouldSkip != nullptr) {
    return ::testing::AssertionSuccess();
  }

  Error error;
  CudaLib cudaLib;
  std::tie(error, cudaLib) = CudaLib::create();
  TP_THROW_ASSERT_IF(error) << error.what();
  int runtimeVersion;
  TP_CUDA_CHECK(cudaRuntimeGetVersion(&runtimeVersion));
  int deviceCount;
  TP_CUDA_DRIVER_CHECK(cudaLib, cudaLib.deviceGetCount(&deviceCount));
  for (int deviceIdx = 0; deviceIdx < deviceCount; deviceIdx++) {
    CUdevice device;
    TP_CUDA_DRIVER_CHECK(cudaLib, cudaLib.deviceGet(&device, deviceIdx));
    unsigned int flags;
    int active;
    TP_CUDA_DRIVER_CHECK(
        cudaLib, cudaLib.devicePrimaryCtxGetState(device, &flags, &active));
    bool actualHasCtx = active != 0;

    bool expectedHasCtx = std::find(
                              expectedDeviceIndices.begin(),
                              expectedDeviceIndices.end(),
                              deviceIdx) != expectedDeviceIndices.end();

    // CUDA 12 eagerly initializes device 0 when a device guard restores it.
    if (runtimeVersion >= 12000 && deviceIdx == 0 &&
        !expectedDeviceIndices.empty()) {
      expectedHasCtx = true;
    }

    if (actualHasCtx && !expectedHasCtx) {
      return ::testing::AssertionFailure()
          << "a CUDA context was initialized on device #" << deviceIdx
          << " but that shouldn't have happened";
    }
    if (!actualHasCtx && expectedHasCtx) {
      return ::testing::AssertionFailure()
          << "a CUDA context should have been initialized on device #"
          << deviceIdx << " but that didn't happen";
    }
  }
  return ::testing::AssertionSuccess();
}

} // namespace tensorpipe
