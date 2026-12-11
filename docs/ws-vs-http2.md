# WebSocket or HTTP/2 for the network transport

Status: analysis only, no measurements. Sources: librpc `9ec6b8b` (2026-12-05), libhttp `b20d0ee` (2026-12-11), and the
figures in their READMEs and `benchmarks/benchmarks.md`.

## 1. Recommendation

1. Keep the WebSocket transport. Do not replace it with HTTP/2.
2. Do not add HTTP/2 for performance or resource use. It gives no gain in either.
3. Add HTTP/2 next to the WebSocket only for infrastructure reasons (section 6).
4. For WebSocket performance, do the changes in section 7 first.

## 2. The protocol already has what HTTP/2 adds

librpc multiplexes calls on one WebSocket with its own protocol (design.md, section 4). Each HTTP/2 feature has an
equivalent:

| HTTP/2 | librpc on a WebSocket |
| --- | --- |
| Streams (multiplexing) | Call ids; any number of calls on one connection |
| Flow control (`WINDOW_UPDATE`) | `Credit` and a window per connection, in both directions |
| `RST_STREAM` | `Cancel` |
| `GOAWAY` | `Closing` / `Goodbye` |
| Trailers for the status | `End` with `code`, `message`, `detail` |
| `PING` | `Ping` / `Pong` |

On HTTP/2 there are two choices. Run two flow-control layers on top of each other, or rewrite the core to use the
HTTP/2 features in place of its own. Neither choice makes a call faster.

## 3. Performance

### Bytes and work for each call

| | WebSocket | HTTP/2 |
| --- | --- | --- |
| Unary request | 1 frame (header 2-14 bytes, 4-byte mask from the client) | `HEADERS` + `DATA` |
| Unary response | 1 frame | `HEADERS` + `DATA` + trailer `HEADERS` |
| Frame header | 2-14 bytes | 9 bytes |
| Header encoding | none | HPACK encode and decode per call |
| Flow control | `Credit` for streams only | `WINDOW_UPDATE` for each `DATA` frame |

HTTP/2 sends more bytes and does more work for each call.

### Where the WebSocket round trip goes

The `Add` round trip is 64 us over a WebSocket and 1.1 us over a local socket (README, 2-core arm64 VM). The framing
does not cause the difference. The thread hand-offs cause it:

1. The calling thread sends the frame.
2. The server I/O loop gives the call to a worker.
3. The worker posts the response back to the loop.
4. The client reader thread wakes the caller with a condition variable.

HTTP/2 keeps all of these steps. The local socket is fast because it removes the hand-offs (design.md, section 5).

### libhttp figures

| Load (libhttp, 1 thread, 64 connections) | Rate |
| --- | ---: |
| WebSocket echo, 20 B | 200k msg/s |
| h2c, 1 stream at a time on each connection | 190k req/s |
| h2c, 16 streams on each connection | 1.90M req/s |

Without batching, the two protocols are at the same level. The 16-stream h2c rate comes from one write for all the
answers of a connection. A WebSocket can batch in the same way (section 7).

### Head-of-line blocking

Both protocols use one TCP connection, so a lost packet stops all calls on it. HTTP/2 does not change this. Only
HTTP/3 (QUIC) changes it.

## 4. Resource use

| Item | WebSocket | HTTP/2 |
| --- | --- | --- |
| Each connection | Socket and librpc `Session` | Socket, `Session` and an HPACK table each way (4 KiB each by default) |
| Each call | Recycled `ServerCall` | Recycled `ServerCall` and an `H2Stream` (`HttpRequest`, `HttpResponse`, `HttpContext`, route parameters) |
| Calls at one time | `maxInflightPerSession`, 64 | Also `http2MaxConcurrentStreams`, 100 |

HTTP/2 uses more memory for each connection and for each call.

## 5. Gaps in libhttp

1. **No streaming request bodies.** The HTTP/2 server gives a request to its handler only when the body is complete
   (`H2ServerHost::h2Dispatch`). Client-streaming and bidirectional calls are not possible without new work in libhttp.
2. **The client does not fit.** `http::Client` takes the body as one `std::string` and runs async on a loop. The librpc
   client blocks the calling thread.
3. **No HTTP/2 client on Windows.** `ClientOptions::http2`: "SChannel stays on HTTP/1.1". The Windows client cannot use
   h2 over TLS.
4. **No WebSocket over HTTP/2.** The server does not offer RFC 8441. WebSocket routes stay on HTTP/1.1.
5. **Browsers still need the WebSocket.** `fetch` cannot do full-duplex streaming. HTTP/2 cannot replace the WebSocket for
   the TypeScript browser client.

## 6. When HTTP/2 next to the WebSocket is useful

1. **gRPC-style tools.** Envoy, gRPC proxies and gateways expect HTTP/2.
2. **Per-call load balancing.** An L7 load balancer can send each call to a different backend. A WebSocket stays on one
   backend for its whole life.
3. **Networks that block WebSocket upgrades**, or that cut long-lived connections.

These help deployment and scale-out. They do not make one server faster.

## 7. Better changes for WebSocket performance

1. **Batch on the client.** `WebSocketClientLink::send` (`src/client.cpp`) calls `sendBinary` once for each frame.
   Send many frames in one write, as the server's `WebSocketServerLink::flush` does. This is the same batching that
   gives the 16-stream h2c rate.
2. **Remove a receive copy.** `WebSocketClientLink::receive` gets a message from `ws_.receive` and then copies it with
   `copyInbound`. Read directly into the inbound block to remove that copy.
3. **Remove a server hand-off.** On the WebSocket path every handler runs on a worker. An inline option for short
   handlers, as local sockets have, removes one hand-off.

WARNING: An inline handler on the WebSocket path runs on a shared I/O loop. A handler that blocks stops all
connections of that loop.

## 8. Measurements to do

1. Run `bench/bench_rpc` over the WebSocket, before and after the changes in section 7.
2. Run libhttp's `http_bench_hello` over h2c with h2load on the same machine.
3. Compare the round-trip latency, the calls per second, and the resident memory per connection.
