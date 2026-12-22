import Darwin
import Foundation
import Synchronization

/// One end of a Unix-domain stream socket carrying newline-delimited frames.
///
/// Incoming frames arrive as `lines`; `send(_:)` queues outgoing frames, written in order on a
/// private serial queue, so callers never block on a slow peer. Get one from
/// `connect(to:)`, or from a `SocketListener` for each peer it accepts.
///
/// The connection owns its socket descriptor. It stops reading on `close()`, or when it is
/// released, and the descriptor is closed once the last queued frame has been written.
/// Keep the connection while you read `lines`: releasing it closes it.
public final class SocketConnection: Sendable {
    /// Each frame received, without its newline, in order. Empty frames are skipped. The
    /// stream finishes when the peer closes its end, on a read error, or on `close()`.
    public let lines: AsyncStream<String>
    private let descriptor: OwnedDescriptor
    private let reader: any DispatchSourceRead
    private let writes: DispatchQueue
    private let closed = Mutex(false)

    /// Takes ownership of `fd`, a connected stream socket.
    init(fd: Int32) {
        // A write to a peer that has gone must fail, not kill the process with SIGPIPE.
        var one: Int32 = 1
        setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, socklen_t(MemoryLayout<Int32>.size))
        let descriptor = OwnedDescriptor(fd)
        self.descriptor = descriptor
        let (lines, cont) = AsyncStream<String>.makeStream(bufferingPolicy: .unbounded)
        self.lines = lines
        let splitter = LineSplitter(cont)
        // Dispatch sources stand in for the async socket API the SDK doesn't have.
        writes = DispatchQueue(label: "SystemIO.SocketConnection.write")
        let reader = DispatchSource.makeReadSource(
            fileDescriptor: fd, queue: DispatchQueue(label: "SystemIO.SocketConnection.read"))
        self.reader = reader
        // Strong capture of reader: Dispatch drops this handler once it's cancelled.
        reader.setEventHandler { [reader, splitter, descriptor] in
            var buf = [UInt8](repeating: 0, count: 65536)
            let n = read(descriptor.fd, &buf, buf.count)
            if n > 0 {
                splitter.consume(Data(buf[..<n]))
            } else if n == 0 || (errno != EAGAIN && errno != EINTR) {
                reader.cancel()
            }
        }
        // Runs once, after any read in progress: the stream ends after the last frame read.
        reader.setCancelHandler { [splitter] in
            splitter.finish()
        }
        reader.resume()
    }

    deinit {
        close()
    }

    /// Queues one frame; a newline is appended. A frame that itself contains a newline
    /// arrives as several. Frames queued before `close()` are still written; one that can't be
    /// written (the peer has gone, the connection is closed) is dropped without an error:
    /// the peer's absence shows as the end of `lines`.
    public func send(_ frame: Data) {
        // write(2) blocks on a slow peer: kept off the caller.
        writes.async { [descriptor] in
            var data = frame
            data.append(0x0A)
            data.withUnsafeBytes { raw in
                var off = 0
                while off < raw.count {
                    let n = write(descriptor.fd, raw.baseAddress! + off, raw.count - off)
                    if n > 0 {
                        off += n
                    } else if n < 0 && errno == EINTR {
                        continue
                    } else {
                        return
                    }
                }
            }
        }
    }

    /// Stops reading now (`lines` finishes), then shuts the socket down once the frames
    /// already queued are written, so the peer sees them followed by EOF. A peer that doesn't
    /// read them within five seconds is cut off: what it hasn't read is dropped. Calling it
    /// again does nothing.
    public func close() {
        let wasClosed = closed.withLock { isClosed in
            let was = isClosed
            isClosed = true
            return was
        }
        guard !wasClosed else {
            return
        }
        reader.cancel()
        // A write blocked on a peer that has stopped reading would hold its thread and the
        // socket forever: shutting the socket down makes it, and those queued behind it, fail.
        let cutOff = Task { [descriptor] in
            do {
                try await Task.sleep(for: Self.closeLimit)
            } catch {
                return     // everything was written in time
            }
            shutdown(descriptor.fd, SHUT_RDWR)
        }
        writes.async { [descriptor, cutOff] in
            cutOff.cancel()
            shutdown(descriptor.fd, SHUT_RDWR)
        }
    }

    /// How long `close()` lets the peer take to read what's queued.
    private static let closeLimit: Duration = .seconds(5)

    /// Connects to a `SocketListener` (or any Unix-domain stream socket) at `path`.
    ///
    /// Throws `SocketError.pathTooLong`, `.noListener` when nothing listens there,
    /// `.socketFailed`, or `.connectFailed`.
    public static func connect(to path: String) throws(SocketError) -> SocketConnection {
        var addr = try socketAddress(path)
        let fd = socket(AF_UNIX, SOCK_STREAM, 0)
        guard fd >= 0 else {
            throw .socketFailed(code: errno)
        }
        let r = withUnsafePointer(to: &addr) { pointer in
            pointer.withMemoryRebound(to: sockaddr.self, capacity: 1) { address in
                Darwin.connect(fd, address, socklen_t(MemoryLayout<sockaddr_un>.size))
            }
        }
        guard r == 0 else {
            let e = errno
            Darwin.close(fd)
            if e == ENOENT || e == ECONNREFUSED {
                throw .noListener(path: path)
            }
            throw .connectFailed(path: path, code: e)
        }
        return SocketConnection(fd: fd)
    }
}

/// The Unix-domain socket address for `path`.
func socketAddress(_ path: String) throws(SocketError) -> sockaddr_un {
    var addr = sockaddr_un()
    addr.sun_family = sa_family_t(AF_UNIX)
    let bytes = Array(path.utf8)
    let capacity = MemoryLayout.size(ofValue: addr.sun_path)
    guard bytes.count < capacity else {
        throw .pathTooLong(path: path, bytes: bytes.count, max: capacity - 1)
    }
    withUnsafeMutableBytes(of: &addr.sun_path) { dst in
        for (i, b) in bytes.enumerated() {
            dst[i] = b
        }
        dst[bytes.count] = 0
    }
    return addr
}

/// A descriptor closed when the last holder lets go, so a queued write or a read in progress
/// never reaches a descriptor number that has since been closed and reused.
final class OwnedDescriptor: Sendable {
    let fd: Int32

    /// Takes ownership of `fd`, and keeps child processes from inheriting it: a copy in a
    /// child would hold the socket open after it's closed here.
    init(_ fd: Int32) {
        self.fd = fd
        _ = fcntl(fd, F_SETFD, FD_CLOEXEC)
    }

    deinit {
        Darwin.close(fd)
    }
}
