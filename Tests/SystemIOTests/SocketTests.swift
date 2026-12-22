import SystemIO
import ConcurrencyPrimitives
import Darwin
import Foundation
import Testing

/// A fresh socket path in a fresh directory, short enough for a socket address.
private func socketPath() -> String {
    let dir = FileManager.default.temporaryDirectory.appending(path: "sio-\(UUID().uuidString.prefix(8))")
    let file = dir.appending(path: "s")
    return file.path(percentEncoded: false)
}

/// Everything `connection` receives until EOF.
private func allLines(_ connection: SocketConnection) -> OneShot<[String]> {
    let got = OneShot<[String]>()
    Task { [lines = connection.lines, got] in
        var seen: [String] = []
        for await l in lines {
            seen.append(l)
        }
        got.fire(seen)
    }
    return got
}

/// A listener at `path` that hands each accepted connection to the returned stream.
private func listen(at path: String) throws(SocketError) -> (SocketListener, AsyncStream<SocketConnection>) {
    let (accepted, cont) = AsyncStream<SocketConnection>.makeStream()
    let listener = try SocketListener(path: path) { [cont] connection in
        cont.yield(connection)
    }
    return (listener, accepted)
}

/// The descriptor of a plain listening socket at `path`, made without `SocketListener`.
private func listeningSocket(at path: String) throws -> Int32 {
    let fd = socket(AF_UNIX, SOCK_STREAM, 0)
    var addr = sockaddr_un()
    addr.sun_family = sa_family_t(AF_UNIX)
    withUnsafeMutableBytes(of: &addr.sun_path) { dst in
        for (i, b) in path.utf8.enumerated() {
            dst[i] = b
        }
    }
    let bound = withUnsafePointer(to: &addr) { pointer in
        pointer.withMemoryRebound(to: sockaddr.self, capacity: 1) { address in
            bind(fd, address, socklen_t(MemoryLayout<sockaddr_un>.size))
        }
    }
    try #require(bound == 0)
    try #require(Darwin.listen(fd, 4) == 0)
    return fd
}

/// A connection handler that drops each connection it's given.
private func dropConnection(_: SocketConnection) {}

private func first(_ accepted: AsyncStream<SocketConnection>) async throws -> SocketConnection? {
    let got = OneShot<SocketConnection>()
    let t = Task { [accepted, got] in
        for await c in accepted {
            got.fire(c)
            return
        }
    }
    defer {
        t.cancel()
    }
    return try await got.wait(timeout: .seconds(5))
}

@Suite struct SocketTests {
    @Test func framesTravelBothWays() async throws {
        let path = socketPath()
        let (listener, accepted) = try listen(at: path)
        defer {
            listener.stop()
        }
        let client = try SocketConnection.connect(to: path)
        let server = try #require(try await first(accepted))
        // The server answers once it has both frames, then closes: the client's lines end.
        let atServer = OneShot<[String]>()
        let serving = Task { [server, atServer] in
            var seen: [String] = []
            for await l in server.lines {
                seen.append(l)
                if seen.count == 2 {
                    server.send(Data("pong".utf8))
                    server.close()
                }
            }
            atServer.fire(seen)
        }
        defer {
            serving.cancel()
        }
        let atClient = allLines(client)
        client.send(Data("ping".utf8))
        client.send(Data("{\"n\":1}".utf8))
        #expect(try await atClient.wait(timeout: .seconds(5)) == ["pong"])
        #expect(try await atServer.wait(timeout: .seconds(5)) == ["ping", "{\"n\":1}"])
    }

    /// `close()` right after `send` must not lose what was queued.
    @Test func framesSentBeforeCloseArrive() async throws {
        let path = socketPath()
        let (listener, accepted) = try listen(at: path)
        defer {
            listener.stop()
        }
        let client = try SocketConnection.connect(to: path)
        let server = try #require(try await first(accepted))
        let atServer = allLines(server)
        let sent = (0..<200).map { n in
            "frame \(n)"
        }
        for s in sent {
            client.send(Data(s.utf8))
        }
        client.close()
        #expect(try await atServer.wait(timeout: .seconds(5)) == sent)
    }

    /// A peer that never reads can't keep a closed connection open: it is cut off after the
    /// limit, so it gets only part of what was queued, then EOF.
    @Test func closingCutsOffAPeerThatDoesNotRead() async throws {
        let path = socketPath()
        let directory = URL(filePath: path).deletingLastPathComponent()
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        let listening = try listeningSocket(at: path)
        defer {
            close(listening)
        }
        let client = try SocketConnection.connect(to: path)
        let peer = accept(listening, nil, nil)
        try #require(peer >= 0)
        defer {
            close(peer)
        }
        let size = 5_000_000
        client.send(Data(count: size))
        client.close()
        try await Task.sleep(for: .seconds(6))
        var received = 0
        var buffer = [UInt8](repeating: 0, count: 65536)
        while true {
            let n = recv(peer, &buffer, buffer.count, MSG_DONTWAIT)
            guard n > 0 else {
                #expect(n == 0)       // EOF, not "nothing yet"
                break
            }
            received += n
        }
        #expect(received < size)
    }

    /// A connection nobody holds any more is closed: the peer sees EOF.
    @Test func droppingAConnectionClosesIt() async throws {
        let path = socketPath()
        let (listener, accepted) = try listen(at: path)
        defer {
            listener.stop()
        }
        var client: SocketConnection? = try SocketConnection.connect(to: path)
        let server = try #require(try await first(accepted))
        let atServer = allLines(server)
        client?.send(Data("last".utf8))
        client = nil
        #expect(try await atServer.wait(timeout: .seconds(5)) == ["last"])
    }

    /// Sending on a connection whose peer has gone does nothing (no SIGPIPE, no crash).
    @Test func sendingAfterThePeerLeftIsHarmless() async throws {
        let path = socketPath()
        let (listener, accepted) = try listen(at: path)
        defer {
            listener.stop()
        }
        let client = try SocketConnection.connect(to: path)
        let server = try #require(try await first(accepted))
        let atClient = allLines(client)
        server.close()
        #expect(try await atClient.wait(timeout: .seconds(5)) == [])
        for _ in 0..<100 {
            client.send(Data("into the void".utf8))
        }
        client.close()
        client.close()
    }

    @Test func connectingWithoutAListenerFails() {
        let path = socketPath()
        #expect(throws: SocketError.noListener(path: path)) {
            try SocketConnection.connect(to: path)
        }
    }

    @Test func connectingToAFileThatIsNotASocketFails() throws {
        let path = socketPath()
        let url = URL(filePath: path)
        try FileManager.default.createDirectory(at: url.deletingLastPathComponent(), withIntermediateDirectories: true)
        try Data().write(to: url)
        #expect(throws: SocketError.connectFailed(path: path, code: ENOTSOCK)) {
            try SocketConnection.connect(to: path)
        }
    }

    @Test func aTooLongPathIsRefused() {
        let path = "/tmp/" + String(repeating: "x", count: 200)
        #expect {
            try SocketConnection.connect(to: path)
        } throws: { error in
            guard case .pathTooLong(path, 205, let max)? = error as? SocketError else {
                return false
            }
            return max > 0 && max < 205
        }
        #expect(throws: SocketError.self) {
            try SocketListener(path: path, onConnection: dropConnection)
        }
    }

    @Test func aSecondListenerIsRefused() throws {
        let path = socketPath()
        let (listener, _) = try listen(at: path)
        defer {
            listener.stop()
        }
        #expect(throws: SocketError.alreadyListening(path: path)) {
            try SocketListener(path: path, onConnection: dropConnection)
        }
    }

    /// A listener whose queue is full refuses connections just as a dead socket does, but isn't
    /// mistaken for one.
    @Test func aBusyListenerKeepsItsSocket() throws {
        let path = socketPath()
        let gate = Pipe()
        // Stuck on the first connection until the gate closes, so the others stay queued.
        let listener = try SocketListener(path: path) { [gate] _ in
            _ = gate.fileHandleForReading.availableData
        }
        defer {
            try? gate.fileHandleForWriting.close()
            listener.stop()
        }
        var clients: [SocketConnection] = []
        #expect(throws: SocketError.noListener(path: path)) {
            while clients.count < 50 {
                clients.append(try SocketConnection.connect(to: path))
            }
        }
        #expect(throws: SocketError.alreadyListening(path: path)) {
            try SocketListener(path: path, onConnection: dropConnection)
        }
        #expect(FileManager.default.fileExists(atPath: path))
    }

    /// Nothing is left next to the socket once the listener has stopped, or failed to start.
    @Test func theLockFileGoesWithTheListener() throws {
        let path = socketPath()
        let (listener, _) = try listen(at: path)
        listener.stop()
        #expect(!FileManager.default.fileExists(atPath: path + ".lock"))
        try Data("keep me".utf8).write(to: URL(filePath: path))
        #expect(throws: SocketError.self) {
            try SocketListener(path: path, onConnection: dropConnection)
        }
        #expect(!FileManager.default.fileExists(atPath: path + ".lock"))
    }

    /// A socket that can't be connected to (here, for lack of permission) may be another kind of
    /// listener's: it isn't mistaken for a stale one.
    @Test func aSocketThatCannotBeCheckedIsLeftAlone() throws {
        let path = socketPath()
        let directory = URL(filePath: path).deletingLastPathComponent()
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        let listening = try listeningSocket(at: path)
        defer {
            close(listening)
        }
        try #require(chmod(path, 0) == 0)
        #expect(throws: SocketError.listenFailed(path: path, code: EACCES)) {
            try SocketListener(path: path, onConnection: dropConnection)
        }
        #expect(FileManager.default.fileExists(atPath: path))
    }

    /// Child processes don't inherit sockets.
    @Test func socketsAreClosedOnExec() throws {
        let path = socketPath()
        let (listener, _) = try listen(at: path)
        let client = try SocketConnection.connect(to: path)
        let inheritable = (0..<getdtablesize()).filter { fd in
            var address = sockaddr_un()
            var length = socklen_t(MemoryLayout<sockaddr_un>.size)
            let named = withUnsafeMutablePointer(to: &address) { pointer in
                pointer.withMemoryRebound(to: sockaddr.self, capacity: 1) { address in
                    getsockname(fd, address, &length)
                }
            }
            let name = withUnsafeBytes(of: &address.sun_path) { raw in
                String(decoding: raw.prefix(path.utf8.count), as: UTF8.self)
            }
            return named == 0 && name == path && fcntl(fd, F_GETFD) & FD_CLOEXEC == 0
        }
        #expect(inheritable == [])
        client.close()
        listener.stop()
    }

    /// A socket file left behind by a listener that died is replaced.
    @Test func aStaleSocketFileIsReplaced() async throws {
        let path = socketPath()
        let directory = URL(filePath: path).deletingLastPathComponent()
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        // Close a socket without unlinking it: what a crashed listener leaves.
        close(try listeningSocket(at: path))
        #expect(throws: SocketError.noListener(path: path)) {
            try SocketConnection.connect(to: path)
        }

        let (listener, accepted) = try listen(at: path)
        defer {
            listener.stop()
        }
        _ = try SocketConnection.connect(to: path)
        #expect(try await first(accepted) != nil)
    }

    /// Something at the path that isn't a socket is never deleted to make room.
    @Test func aFileThatIsNotASocketIsLeftAlone() throws {
        let path = socketPath()
        let url = URL(filePath: path)
        try FileManager.default.createDirectory(at: url.deletingLastPathComponent(), withIntermediateDirectories: true)
        try Data("keep me".utf8).write(to: url)
        #expect {
            try SocketListener(path: path, onConnection: dropConnection)
        } throws: { error in
            guard case .listenFailed(path, _)? = error as? SocketError else {
                return false
            }
            return true
        }
        #expect(try Data(contentsOf: url) == Data("keep me".utf8))
    }

    @Test func stoppingRemovesTheSocketFile() throws {
        let path = socketPath()
        let (listener, _) = try listen(at: path)
        #expect(FileManager.default.fileExists(atPath: path))
        listener.stop()
        #expect(!FileManager.default.fileExists(atPath: path))
        #expect(throws: SocketError.noListener(path: path)) {
            try SocketConnection.connect(to: path)
        }
        // A second stop is harmless.
        listener.stop()
    }

    /// A listener nobody holds any more stops accepting.
    @Test func droppingAListenerStopsIt() throws {
        let path = socketPath()
        var listener: SocketListener? = try SocketListener(path: path, onConnection: dropConnection)
        #expect(listener != nil)
        listener = nil
        #expect(throws: SocketError.noListener(path: path)) {
            try SocketConnection.connect(to: path)
        }
    }

    /// Stopping one listener mustn't remove the socket of another that took over the path.
    @Test func aStoppedListenerLeavesItsSuccessorAlone() throws {
        let path = socketPath()
        let first = try SocketListener(path: path, onConnection: dropConnection)
        first.stop()
        let second = try SocketListener(path: path, onConnection: dropConnection)
        defer {
            second.stop()
        }
        first.stop()
        _ = try SocketConnection.connect(to: path)
    }
}
