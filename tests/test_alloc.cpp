// A warm server and client allocate nothing from the heap per call: the messages come from libbufs's pools, the
// frames from libhttp's, the call objects and call slots are recycled. Counted with a replaced operator new, on
// every thread of the process (server and client run here side by side).
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <new>
#include <thread>
#include <unistd.h>

#include "calc_service.hpp"
#include "kitchen_service.hpp"

namespace {
std::atomic<bool> g_counting{false};
std::atomic<long> g_allocations{0};
}  // namespace

void* operator new(size_t size) {
    if (g_counting.load(std::memory_order_relaxed))
        g_allocations.fetch_add(1, std::memory_order_relaxed);
    if (void* p = std::malloc(size ? size : 1))
        return p;
    throw std::bad_alloc();
}
void* operator new[](size_t size) { return operator new(size); }
void operator delete(void* p) noexcept { std::free(p); }
void operator delete[](void* p) noexcept { std::free(p); }
void operator delete(void* p, size_t) noexcept { std::free(p); }
void operator delete[](void* p, size_t) noexcept { std::free(p); }

using namespace sample::calc;
using namespace std::chrono_literals;

namespace {

int g_failures = 0;

template <class Fn>
long allocationsDuring(Fn&& fn) {
    g_allocations = 0;
    g_counting = true;
    fn();
    g_counting = false;
    return g_allocations.load();
}

// `allowed`: a handful over the whole run is the one-off growth of a recycled container to its high-water mark; a per-call
// allocation would show as thousands.
long residentKiB() {
    long pages = 0, resident = 0;
    if (std::FILE* f = std::fopen("/proc/self/statm", "r")) {
        if (std::fscanf(f, "%ld %ld", &pages, &resident) != 2)
            resident = 0;
        std::fclose(f);
    }
    return resident * (sysconf(_SC_PAGESIZE) / 1024);
}

// A sanitizer's allocator holds freed blocks back (ASan's quarantine) and adds memory of its own, so resident memory
// grows there without a leak; the RSS check means something only with the real allocator (as libsql's test_soak.cpp
// has it). The allocation counts below still run.
#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__)
constexpr bool kSanitized = true;
#elif defined(__has_feature)
#if __has_feature(address_sanitizer) || __has_feature(thread_sanitizer)
constexpr bool kSanitized = true;
#else
constexpr bool kSanitized = false;
#endif
#else
constexpr bool kSanitized = false;
#endif

// Memory must not grow with the number of calls either: pools are reused, nothing is retained per call.
template <class Fn>
void flat(const char* what, int calls, Fn&& fn) {
    fn(calls / 4);  // warm up
    const long before = residentKiB();
    fn(calls);
    const long after = residentKiB();
    const bool ok = kSanitized || after - before < 1024;
    std::printf("  %-44s RSS %ld -> %ld KiB over %d calls  %s\n", what, before, after, calls,
                kSanitized ? "not checked (sanitizer)" : ok ? "ok" : "GROWS");
    if (!ok)
        ++g_failures;
}

void report(const char* what, long allocations, int calls, long allowed) {
    const bool ok = allocations <= allowed;
    std::printf("  %-44s %6ld allocations in %d calls  %s\n", what, allocations, calls, ok ? "ok" : "TOO MANY");
    if (!ok)
        ++g_failures;
}

// `flatScale` divides the call counts of the memory-growth runs: over loopback TCP a call takes ~120 us, ten times the
// local socket, and the full counts would take most of the test's time limit. The allocation counts keep `n`.
void measure(const char* label, const std::string& url, int flatScale) {
    std::printf("%s\n", label);
    rpc::Client client = rpc::Client::connect(url);
    CalcClient calc(client);
    const std::string text(2000, 'x');
    const int n = 20000;
    // warm-up: pools, slots, thread-local builders
    for (int i = 0; i < 2000; ++i) {
        calc.Add(i, 1);
        calc.Echo(text);
        calc.Sleep(0);
        for (auto s = calc.Count(1, 20, 1, 0, 300); s.next();) {
        }
    }
    flat("Add", 100000 / flatScale, [&](int n) { for (int i = 0; i < n; ++i) calc.Add(i, 1); });
    flat("Echo 2 KB", 50000 / flatScale, [&](int n) { for (int i = 0; i < n; ++i) calc.Echo(text); });
    flat("Sleep(0) on a worker", 50000 / flatScale, [&](int n) { for (int i = 0; i < n; ++i) calc.Sleep(0); });
    flat("Count x 20 items", 5000 / flatScale, [&](int n) { for (int i = 0; i < n; ++i) for (auto s = calc.Count(1, 20, 1, 0, 300); s.next();) {} });
    report("Add (unary, scalars)", allocationsDuring([&] { for (int i = 0; i < n; ++i) calc.Add(i, 1); }), n, 8);
    report("Echo 2 KB (string in, string out)", allocationsDuring([&] { for (int i = 0; i < n; ++i) calc.Echo(text); }), n, 8);
    report("Sleep(0) (handler on a worker thread)", allocationsDuring([&] { for (int i = 0; i < n; ++i) calc.Sleep(0); }), n, 8);
    auto upload = [&](int n) {
        for (int i = 0; i < n; ++i) {
            auto total = calc.Total();
            for (int k = 0; k < 20; ++k)
                total.write([&](CalcTotalItem::Builder& b) { b.setItem(k); });
            total.finish();
        }
    };
    auto duplex = [&](int n) {
        for (int i = 0; i < n; ++i) {
            auto run = calc.Running();
            for (int k = 0; k < 20; ++k) {
                run.write([&](CalcRunningItem::Builder& b) { b.setItem(k); });
                run.next();
            }
            run.closeSend();
            while (run.next()) {
            }
        }
    };
    upload(500);
    duplex(500);
    flat("Total (client stream of 20)", 3000 / flatScale, upload);
    flat("Running (20 round trips on one call)", 3000 / flatScale, duplex);
    report("Total: client stream of 20 items", allocationsDuring([&] { upload(n / 20); }), n / 20, 8);
    report("Running: bidirectional, 20 round trips", allocationsDuring([&] { duplex(n / 20); }), n / 20, 8);
    report("Count x 20 items of 300 B", allocationsDuring([&] {
               for (int i = 0; i < n / 20; ++i)
                   for (auto s = calc.Count(1, 20, 1, 0, 300); s.next();) {
                   }
           }),
           n / 20, 0);
}

// The blobs service without the per-byte work, which would dominate the timing of an unoptimised build.
class CheapBlobs : public test::BlobsImpl {
public:
    std::string_view Scan(rpc::ServerContext&, rpc::Blob pixels, int32_t) override {
        return pixels.shared && pixels.size ? "ok" : "bad";
    }
    std::string_view Upload(rpc::ServerContext&, rpc::ServerReader<test::Frame>& frames) override {
        bool ok = true;
        while (frames.next())
            ok = ok && frames.blob(test::FrameShared::pixels).shared;
        return ok ? "ok" : "bad";
    }
};

// Bulk bytes by reference: a warm connection allocates nothing per call, with the blob in the shared area.
void measureBlobs(const std::string& url) {
    std::printf("shared blobs (local socket)\n");
    rpc::ClientOptions options;
    options.sharedArenaBytes = 16 << 20;
    rpc::Client client = rpc::Client::connect(url, options);
    test::BlobsClient blobs(client);
    if (client.stats().arenaBytes == 0) {
        std::printf("  no shared area was granted  FAILED\n");
        ++g_failures;
        return;
    }
    const size_t size = 1 << 20;
    const int n = 20000;
    auto unary = [&](int count) {
        for (int i = 0; i < count; ++i) {
            rpc::SharedBuffer buffer = client.allocateShared(size);
            buffer.data()[0] = static_cast<uint8_t>(i);
            blobs.Scan(std::move(buffer), i);
        }
    };
    auto stream = [&](int count) {
        for (int i = 0; i < count; ++i) {
            auto up = blobs.Upload();
            for (int k = 0; k < 20; ++k) {
                rpc::SharedBuffer buffer = client.allocateShared(64 << 10);
                buffer.data()[0] = static_cast<uint8_t>(k);
                up.write([&](test::Frame::Builder& p) { p.setSequence(k); }, rpc::Share{test::FrameShared::pixels, std::move(buffer)});
            }
            up.finish();
        }
    };
    // The rings are shared memory whose pages are touched as the write position first laps them: warm up past one lap.
    unary(12000);
    stream(1500);
    flat("Scan: 1 MiB blob by reference", 5000, unary);
    flat("Upload: 20 items with a 64 KiB blob each", 2000, stream);
    report("Scan: 1 MiB blob by reference", allocationsDuring([&] { unary(n); }), n, 8);
    report("Upload: 20 items with a 64 KiB blob each", allocationsDuring([&] { stream(n / 20); }), n / 20, 8);
    if (client.stats().arenaInUse != 0) {
        std::printf("  blocks left in use: %llu  FAILED\n", static_cast<unsigned long long>(client.stats().arenaInUse));
        ++g_failures;
    }
}

} // namespace

int main(int argc, char** argv) {
    const bool onlyBlobs = argc > 1 && std::string(argv[1]) == "blobs";  // the shared-blob part alone
    const std::string path = "/tmp/librpc-alloc-" + std::to_string(::getpid()) + ".sock";
    http::ServerConfig config;
    config.host = "127.0.0.1";
    config.port = 18950;
    config.ioThreads = 1;
    CalcImpl calc;
    CheapBlobs blobsService;
    rpc::Listener listener(config, rpc::EndpointOptions().workers(2).sharedArena(32 << 20));
    listener.add(calc).add(blobsService).listenLocal(path);
    std::thread server([&] { listener.run(); });
    for (int i = 0; i < 100; ++i) {
        try {
            rpc::Client::connect("unix://" + path);
            break;
        } catch (const rpc::Error&) {
            std::this_thread::sleep_for(50ms);
        }
    }
    if (!onlyBlobs) {
        measure("local socket", "unix://" + path, 1);
        measure("WebSocket", "ws://127.0.0.1:18950/rpc", 10);
    }
#if !defined(__APPLE__)  // macOS has no shared areas (src/stream_socket.hpp)
    measureBlobs("unix://" + path);
#endif
    listener.stop();
    server.join();
    std::printf("%s\n", g_failures ? "FAILED" : "ok");
    return g_failures ? 1 : 0;
}
