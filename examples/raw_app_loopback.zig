//! Example: raw application stream loopback with the embedder API.
//!
//! Demonstrates the production embedder pattern (used by zig-libp2p):
//!
//!   1. Create a UDP socket.
//!   2. Wrap with `Server.initFromSocket` (in-memory TLS certs, custom ALPN).
//!   3. Wrap with `Client.initInPlace` using the same ALPN.
//!   4. Pump a loop: `resetDriveSendBudgets` → `recvfrom` → `feedPacket`
//!      → `processPendingWork` → `sendRawStreamData`.
//!   5. Server opens a bidi raw stream, sends a payload; Client receives it.
//!   6. Release stream slots when FIN is received.
//!
//! Build:
//!   zig build examples
//!
//! Run:
//!   ./zig-out/bin/raw_app_loopback

const std = @import("std");
const compat = @import("zquic").compat;
const io_mod = @import("zquic").transport.io;

// ── Self-signed P-256 cert/key (generated with openssl) ──────────────────
// Embedded so the example runs without external files.
const test_cert =
    \\-----BEGIN CERTIFICATE-----
    \\MIIBlDCCATugAwIBAgIUVQcs4ukEwzyEPHOkJozYtzcLgc0wCgYIKoZIzj0EAwIw
    \\FTETMBEGA1UEAwwKenF1aWMtdGVzdDAeFw0yNjA2MTYxMzU4MDVaFw0zNjA2MTMx
    \\MzU4MDVaMBUxEzARBgNVBAMMCnpxdWljLXRlc3QwWTATBgcqhkjOPQIBBggqhkjO
    \\PQMBBwNCAASi2BRPaS1eDrI3Nz0SiTm/WyiFXZOvdnotNM7dVpwyxERnoMvjN3rg
    \\orxvtr+Ims0UQAubd1auIxOF2m5rSK+no2kwZzAdBgNVHQ4EFgQUp2j49kW3eDQH
    \\X1Zz5lCWTPqzs28wHwYDVR0jBBgwFoAUp2j49kW3eDQHX1Zz5lCWTPqzs28wDwYD
    \\VR0TAQH/BAUwAwEB/zAUBgNVHREEDTALgglsb2NhbGhvc3QwCgYIKoZIzj0EAwID
    \\RwAwRAIgTiMFC6CRDktT0L8cyOz6HqqwpsjZqXLl5P+VY9M/X44CIBnZN6TjJnHd
    \\DMj4Q3a0LOr2IbQ4MteOsig/Mkp+nUgL
    \\-----END CERTIFICATE-----
;

const test_key =
    \\-----BEGIN EC PRIVATE KEY-----
    \\MHcCAQEEIP92J5gFLRPtrWADUWgpuRcoogwCKh50Cgh6XYTQ5wr7oAoGCCqGSM49
    \\AwEHoUQDQgAEotgUT2ktXg6yNzc9Eok5v1sohV2Tr3Z6LTTO3VacMsREZ6DL4zd6
    \\4KK8b7a/iJrNFEALm3dWriMThdpua0ivpw==
    \\-----END EC PRIVATE KEY-----
;

const MY_ALPN = "raw-app-example";

pub fn main() !void {
    var gpa: std.heap.DebugAllocator(.{}) = .init;
    defer _ = gpa.deinit();
    const allocator = gpa.allocator();

    std.debug.print("zquic raw-app loopback example\n", .{});
    std.debug.print("────────────────────────────────\n\n", .{});

    // ── 1. Bind a UDP socket on a random port (loopback) ─────────────
    const server_sock = try compat.socket(std.posix.AF.INET, std.posix.SOCK.DGRAM, 0);
    errdefer compat.close(server_sock);

    const bind_any = try compat.Address.parseIp4("127.0.0.1", 0);
    try compat.bind(server_sock, &bind_any.any, bind_any.getOsSockLen());

    var sa: std.posix.sockaddr.storage = undefined;
    var sl: std.posix.socklen_t = @sizeOf(@TypeOf(sa));
    if (std.posix.errno(std.posix.system.getsockname(server_sock, @ptrCast(&sa), &sl)) != .SUCCESS) {
        return error.GetSockNameFailed;
    }
    const server_addr = addrFromStorage(&sa);
    std.debug.print("Server bound on 127.0.0.1:{d}\n", .{server_addr.getPort()});

    // ── 2. Initialize the zquic Server with raw app streams ──────────
    const server = try io_mod.Server.initFromSocket(allocator, .{
        .cert_pem = test_cert,
        .key_pem = test_key,
        .raw_application_streams = true,
        .alpn = MY_ALPN,
    }, server_sock, true);
    defer server.deinit();

    // ── 3. Initialize the zquic Client ───────────────────────────────
    var client: io_mod.Client = undefined;
    try io_mod.Client.initInPlace(allocator, .{
        .host = "127.0.0.1",
        .port = server_addr.getPort(),
        .raw_application_streams = true,
        .alpn = MY_ALPN,
        .urls = &.{},
    }, &client);
    defer client.deinit();

    client.conn.peer = server_addr;
    try client.sendClientHello(server_addr);

    // ── 4. Pump the event loop until handshake completes ─────────────
    var drop = RawDrop{};
    var handshake_done = false;
    const hs_deadline = compat.milliTimestamp() + 5_000;

    while (compat.milliTimestamp() < hs_deadline) {
        pumpOnce(server, &client, server_addr, &drop);
        if (client.conn.phase == .connected and connectedConn(server) != null) {
            handshake_done = true;
            break;
        }
    }
    if (!handshake_done) return error.HandshakeTimeout;
    std.debug.print("Handshake complete!\n\n", .{});

    // ── 5. Server opens a bidirectional raw stream and sends data ────
    const conn = connectedConn(server).?;
    const stream_id = try server.openRawAppStream(conn);
    std.debug.print("Server opened stream {d}\n", .{stream_id});

    const payload = "Hello from zquic embedder API!";
    const accepted = server.sendRawStreamData(conn, stream_id, 0, payload, true);
    std.debug.print("Server queued {d}/{d} bytes\n", .{ accepted, payload.len });

    // ── 6. Pump until the client receives the full payload ───────────
    var recv_done = false;
    const recv_deadline = compat.milliTimestamp() + 5_000;

    while (compat.milliTimestamp() < recv_deadline) {
        pumpOnce(server, &client, server_addr, &drop);
        if (client.rawAppRecvBuffer(stream_id)) |got| {
            if (client.rawAppStreamFinReceived(stream_id)) {
                std.debug.print("Client received {d} bytes: \"{s}\"\n", .{ got.len, got });
                recv_done = true;
                break;
            }
        }
    }
    if (!recv_done) return error.RecvTimeout;

    // ── 7. Clean up stream slots ────────────────────────────────────
    _ = client.releaseRawAppStream(stream_id);
    _ = io_mod.releaseRawAppStream(conn, stream_id, allocator);

    std.debug.print("\nExample completed successfully.\n", .{});
}

// ── Event loop helpers ─────────────────────────────────────────────────

const RawDrop = struct {
    remaining: usize = 0,
    min_len: usize = 0,
};

fn addrFromStorage(sa: *const std.posix.sockaddr.storage) compat.Address {
    var a: compat.Address = undefined;
    @memcpy(std.mem.asBytes(&a), std.mem.asBytes(sa)[0..@sizeOf(compat.Address)]);
    return a;
}

fn pumpOnce(server: *io_mod.Server, client: *io_mod.Client, server_addr: compat.Address, drop: *RawDrop) void {
    // Reset per-drive send budgets (required at the start of every drive).
    server.resetDriveSendBudgets();
    client.resetDriveSendBudget();

    var pfds = [_]std.posix.pollfd{
        .{ .fd = server.sock, .events = std.posix.POLL.IN, .revents = 0 },
        .{ .fd = client.sock, .events = std.posix.POLL.IN, .revents = 0 },
    };
    _ = std.posix.poll(&pfds, 10) catch 0;

    var buf: [2048]u8 = undefined;

    while (sockReadable(server.sock)) {
        var sa2: std.posix.sockaddr.storage = undefined;
        var sl2: std.posix.socklen_t = @sizeOf(@TypeOf(sa2));
        const n = compat.recvfrom(server.sock, &buf, 0, @ptrCast(&sa2), &sl2) catch break;
        server.feedPacket(buf[0..n], addrFromStorage(&sa2));
    }
    server.processPendingWork();

    while (sockReadable(client.sock)) {
        const n = compat.recvfrom(client.sock, &buf, 0, null, null) catch break;
        if (drop.remaining > 0 and n >= drop.min_len) {
            drop.remaining -= 1;
            continue;
        }
        client.feedPacket(buf[0..n]);
    }
    client.processPendingWork(server_addr);
    client.flushDeferredAck();
}

fn sockReadable(fd: std.posix.socket_t) bool {
    var fds = [_]std.posix.pollfd{.{ .fd = fd, .events = std.posix.POLL.IN, .revents = 0 }};
    const r = std.posix.poll(&fds, 0) catch return false;
    return r > 0 and (fds[0].revents & std.posix.POLL.IN) != 0;
}

fn connectedConn(server: *io_mod.Server) ?*io_mod.ConnState {
    for (&server.conns) |*slot| {
        if (slot.*) |c| {
            if (c.phase == .connected) return c;
        }
    }
    return null;
}
