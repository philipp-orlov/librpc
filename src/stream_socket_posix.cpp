// Copyright (c) 2026 Philipp Orlov
// SPDX-License-Identifier: Apache-2.0

// The local transport on macOS (stream_socket.hpp): the POSIX calls for what stream_socket.cpp does with Winsock.
#include "stream_socket.hpp"

#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <stdexcept>

namespace rpc::detail {

namespace {

std::string socketError(const std::string& what, int error = errno) { return what + ": " + std::strerror(error); }

sockaddr_un addressOf(const std::string& path) {
    sockaddr_un address{};
    address.sun_family = AF_UNIX;
    if (path.empty() || path.size() >= sizeof address.sun_path)
        throw std::invalid_argument("a socket path is 1 to " + std::to_string(sizeof address.sun_path - 1) + " bytes");
    std::memcpy(address.sun_path, path.data(), path.size());
    return address;
}

// Not inherited by a program the process starts, and no SIGPIPE when the peer has gone (send fails with EPIPE instead).
void prepare(int handle) {
    ::fcntl(handle, F_SETFD, FD_CLOEXEC);
    const int on = 1;
    ::setsockopt(handle, SOL_SOCKET, SO_NOSIGPIPE, &on, sizeof on);
}

int newSocket() {
    const int handle = ::socket(AF_UNIX, SOCK_STREAM, 0);
    if (handle < 0)
        throw std::runtime_error(socketError("socket"));
    prepare(handle);
    return handle;
}

void setBlocking(int handle, bool blocking) {
    const int flags = ::fcntl(handle, F_GETFL, 0);
    ::fcntl(handle, F_SETFL, blocking ? flags & ~O_NONBLOCK : flags | O_NONBLOCK);
}

bool pathExists(const std::string& path) {
    struct stat st {};
    return ::lstat(path.c_str(), &st) == 0;
}

} // namespace

// ---- StreamSocket -------------------------------------------------------------------------------------------------

void StreamSocket::reset() noexcept {
    if (handle_ != sys::kInvalidSocket) {
        ::close(handle_);
        handle_ = sys::kInvalidSocket;
    }
}

StreamSocket StreamSocket::connect(const std::string& path, int timeoutMillis) {
    StreamSocket socket(newSocket());
    const sockaddr_un address = addressOf(path);
    setBlocking(socket.handle_, false);
    int result = ::connect(socket.handle_, reinterpret_cast<const sockaddr*>(&address), sizeof address);
    if (result != 0 && (errno == EINPROGRESS || errno == EAGAIN)) {
        pollfd waiting{socket.handle_, POLLOUT, 0};
        if (::poll(&waiting, 1, timeoutMillis) != 1)
            throw std::runtime_error("cannot connect to " + path + ": timed out");
        int error = 0;
        socklen_t length = sizeof error;
        ::getsockopt(socket.handle_, SOL_SOCKET, SO_ERROR, &error, &length);
        if (error != 0)
            throw std::runtime_error(socketError("cannot connect to " + path, error));
        result = 0;
    }
    if (result != 0)
        throw std::runtime_error(socketError("cannot connect to " + path));
    setBlocking(socket.handle_, true);
    return socket;
}

StreamSocket StreamSocket::listen(const std::string& path, unsigned mode) {
    const sockaddr_un address = addressOf(path);
    if (pathExists(path)) {
        // A file left by a process that died is replaced; a live listener is not.
        bool alive = false;
        try {
            StreamSocket probe = connect(path, 500);
            alive = true;
        } catch (const std::runtime_error&) {
        }
        if (alive)
            throw std::runtime_error("another process is listening on " + path);
        if (!removeSocketFile(path))
            throw std::runtime_error("cannot replace the old socket file " + path);
    }
    StreamSocket listener(newSocket());
    if (::bind(listener.handle_, reinterpret_cast<const sockaddr*>(&address), sizeof address) != 0)
        throw std::runtime_error(socketError("cannot listen on " + path));
    if (::chmod(path.c_str(), static_cast<mode_t>(mode)) != 0 || ::listen(listener.handle_, 64) != 0) {
        const std::string message = socketError("cannot listen on " + path);
        removeSocketFile(path);
        throw std::runtime_error(message);
    }
    setBlocking(listener.handle_, false);
    return listener;
}

StreamSocket StreamSocket::adopt(int handle) {
    if (handle < 0)
        return StreamSocket();
    prepare(handle);
    setBlocking(handle, true);
    return StreamSocket(handle);
}

StreamSocket StreamSocket::accept() const {
    const int handle = ::accept(handle_, nullptr, nullptr);
    if (handle < 0) {
        if (errno != EAGAIN && errno != EWOULDBLOCK && errno != ECONNABORTED && errno != EINTR)
            throw std::runtime_error(socketError("accept"));
        return StreamSocket();
    }
    prepare(handle);
    setBlocking(handle, true);  // a socket from accept has the listener's O_NONBLOCK on macOS
    return StreamSocket(handle);
}

bool StreamSocket::waitReadable(int millis) const {
    pollfd waiting{handle_, POLLIN, 0};
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(millis);
    for (;;) {
        const int ready = ::poll(&waiting, 1, millis);
        if (ready >= 0 || errno != EINTR)
            return ready > 0;
        millis = static_cast<int>(std::max<long long>(
            std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now()).count(), 0));
    }
}

void StreamSocket::sendAll(const void* data, size_t size) const {
    const char* bytes = static_cast<const char*>(data);
    while (size > 0) {
        const ssize_t sent = ::send(handle_, bytes, std::min<size_t>(size, 1u << 20), 0);
        if (sent <= 0) {
            const int error = errno;
            if (sent < 0 && error == EINTR)
                continue;
            // With SO_SNDTIMEO, a send that timed out fails with EAGAIN.
            throw std::runtime_error(socketError(error == EAGAIN ? "the peer is not reading" : "send", error));
        }
        bytes += sent;
        size -= static_cast<size_t>(sent);
    }
}

void StreamSocket::setSendTimeout(int millis) const {
    timeval value{};
    value.tv_sec = millis / 1000;
    value.tv_usec = (millis % 1000) * 1000;
    ::setsockopt(handle_, SOL_SOCKET, SO_SNDTIMEO, &value, sizeof value);
}

long StreamSocket::receiveSome(void* data, size_t size) const {
    for (;;) {
        const ssize_t got = ::recv(handle_, data, std::min<size_t>(size, 1u << 20), 0);
        if (got >= 0)
            return static_cast<long>(got);
        if (errno == EINTR)
            continue;
        if (errno == ECONNRESET || errno == ENOTCONN || errno == EPIPE)
            return 0;  // as good as the end of the stream
        throw std::runtime_error(socketError("recv"));
    }
}

bool StreamSocket::receiveExactly(void* data, size_t size, int timeoutMillis) const {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMillis);
    char* bytes = static_cast<char*>(data);
    while (size > 0) {
        const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now()).count();
        if (left <= 0 || !waitReadable(static_cast<int>(left)))
            return false;
        const long got = receiveSome(bytes, size);
        if (got == 0)
            return false;
        bytes += got;
        size -= static_cast<size_t>(got);
    }
    return true;
}

PeerIdentity StreamSocket::peer() const {
    PeerIdentity identity;
    pid_t pid = 0;
    socklen_t length = sizeof pid;
    if (::getsockopt(handle_, SOL_LOCAL, LOCAL_PEERPID, &pid, &length) == 0 && pid > 0)
        identity.pid = static_cast<uint32_t>(pid);
    uid_t uid = 0;
    gid_t gid = 0;
    if (::getpeereid(handle_, &uid, &gid) == 0) {
        identity.uid = static_cast<int>(uid);
        identity.gid = static_cast<int>(gid);
        identity.owner = uid == ::geteuid();
    }
    return identity;
}

void StreamSocket::shutdown() const {
    if (handle_ != sys::kInvalidSocket)
        ::shutdown(handle_, SHUT_RDWR);
}

bool removeSocketFile(const std::string& path) noexcept { return ::unlink(path.c_str()) == 0 || errno == ENOENT; }

} // namespace rpc::detail
