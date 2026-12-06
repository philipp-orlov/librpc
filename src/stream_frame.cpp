// Copyright (c) 2026 Philipp Orlov
// SPDX-License-Identifier: Apache-2.0

// The frames of the stream transport (stream_socket.hpp), the same on Windows and macOS.
#include "stream_socket.hpp"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <stdexcept>

namespace rpc::detail {

// ---- frames -------------------------------------------------------------------------------------------------------

FrameReader::Result FrameReader::read(const StreamSocket& socket, int timeoutMillis, std::vector<uint8_t>& frame, size_t maxFrame) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMillis);
    for (;;) {
        const size_t available = buffer_.size() - position_;
        if (available >= 4) {
            uint32_t length;
            std::memcpy(&length, buffer_.data() + position_, 4);
            if (length > maxFrame)
                throw std::runtime_error("a frame of " + std::to_string(length) + " bytes exceeds the limit of " + std::to_string(maxFrame));
            if (available >= 4 + static_cast<size_t>(length)) {
                frame.assign(buffer_.begin() + static_cast<std::ptrdiff_t>(position_ + 4),
                             buffer_.begin() + static_cast<std::ptrdiff_t>(position_ + 4 + length));
                position_ += 4 + length;
                if (position_ == buffer_.size()) {
                    buffer_.clear();
                    position_ = 0;
                } else if (position_ > (1u << 20)) {
                    buffer_.erase(buffer_.begin(), buffer_.begin() + static_cast<std::ptrdiff_t>(position_));
                    position_ = 0;
                }
                return Result::Frame;
            }
        }
        const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now()).count();
        if (!socket.waitReadable(static_cast<int>(std::max<long long>(left, 0))))
            return Result::Timeout;
        uint8_t chunk[64 * 1024];
        const long got = socket.receiveSome(chunk, sizeof chunk);
        if (got == 0)
            return Result::Closed;
        buffer_.insert(buffer_.end(), chunk, chunk + got);
    }
}

void sendFrame(const StreamSocket& socket, std::vector<uint8_t>& scratch, const uint8_t* envelope, size_t envelopeSize,
               const uint8_t* body, size_t bodySize) {
    const size_t total = envelopeSize + bodySize;
    if (total > 0xFFFFFFFFull)
        throw std::runtime_error("a frame larger than 4 GiB");
    scratch.resize(4 + total);
    const uint32_t length = static_cast<uint32_t>(total);
    std::memcpy(scratch.data(), &length, 4);
    std::memcpy(scratch.data() + 4, envelope, envelopeSize);
    if (bodySize)
        std::memcpy(scratch.data() + 4 + envelopeSize, body, bodySize);
    socket.sendAll(scratch.data(), scratch.size());
    if (scratch.capacity() > (4u << 20) && total < (1u << 16))
        std::vector<uint8_t>().swap(scratch);  // one huge frame must not pin its memory for ever
}

} // namespace rpc::detail
