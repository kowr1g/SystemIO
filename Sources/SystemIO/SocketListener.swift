import Darwin
import Foundation
import Synchronization

/// A Unix-domain stream socket listening at a path, accepting connections only from processes
/// running as the same user.
///
/// A peer of another user (checked with getpeereid(2)) is disconnected at once, without
/// reaching `onConnection`. The socket file itself is readable and writable only by this
/// user. Listening stops on `stop()`, or when the listener is released.
public final class SocketListener: Sendable {
    /// Where the socket file is.
    public let path: String
    /// Held while listening: what tells a live listener's socket from a stale one.
    private let lease: FileLease
    private let acceptor: any DispatchSourceRead
    private let stopped = Mutex(false)

    /// Starts listening at `path`, creating its directory if needed. `onConnection` runs, on
    /// the listener's private queue, with each accepted peer; keep the connection for as long
    /// as you use it.
    ///
    /// Throws `SocketError.alreadyListening` if a live listener is at `path`. A socket file
    /// left by a listener that has gone is replaced; anything else at `path`, including a
    /// socket that can't be connected to for another reason, is left alone and the call throws
    /// `.listenFailed`. Also `.pathTooLong` and `.socketFailed`.
    ///
    /// While it listens it holds a lock on a file next to the socket, named `path` plus
    /// ".lock", so another `SocketListener` never takes a live one, however busy, for gone.
    /// (Connecting can't tell: a full queue refuses connections just as a dead socket does.)
    /// For a listener of another kind, connecting is the only check there is.
    public init(path: String, onConnection: @escaping @Sendable (SocketConnection) -> Void) throws(SocketError) {
        self.path = path // lint: allow url-path — a String
        var addr = try socketAddress(path)
        // Creates the directory too.
        let lease = try Self.lease(for: path)
        self.lease = lease
        var listening = false
        defer {
            if !listening {
                lease.releaseAndRemove()
            }
        }
        try Self.removeStaleSocket(at: path)
        let fd = socket(AF_UNIX, SOCK_STREAM, 0)
        guard fd >= 0 else {
            throw .socketFailed(code: errno)
        }
        let descriptor = OwnedDescriptor(fd)
        let bound = withUnsafePointer(to: &addr) { pointer in
            pointer.withMemoryRebound(to: sockaddr.self, capacity: 1) { address in
                bind(fd, address, socklen_t(MemoryLayout<sockaddr_un>.size))
            }
        }
        guard bound == 0 else {
            throw .listenFailed(path: path, code: errno)
        }
        // This user only. (The peer check below is what keeps others out; this is the second fence.)
        chmod(path, 0o600)
        guard listen(fd, 16) == 0 else {
            let e = errno
            unlink(path)
            throw .listenFailed(path: path, code: e)
        }
        // A read source stands in for the async accept the SDK doesn't have.
        acceptor = DispatchSource.makeReadSource(
            fileDescriptor: fd, queue: DispatchQueue(label: "SystemIO.SocketListener.accept"))
        acceptor.setEventHandler { [descriptor, onConnection] in
            let c = accept(descriptor.fd, nil, nil)
            guard c >= 0 else {
                return
            }
            var uid: uid_t = 0
            var gid: gid_t = 0
            guard getpeereid(c, &uid, &gid) == 0, uid == getuid() else {
                Darwin.close(c)
                return
            }
            onConnection(SocketConnection(fd: c))
        }
        acceptor.resume()
        listening = true
    }

    /// Takes the lock that a live listener at `path` holds.
    private static func lease(for path: String) throws(SocketError) -> FileLease {
        do {
            return try FileLease(URL(filePath: path + ".lock"))
        } catch {
            switch error {
            case .busy:
                throw .alreadyListening(path: path)
            case .openFailed(_, let code), .lockFailed(_, let code):
                throw .listenFailed(path: path, code: code)
            }
        }
    }

    /// Removes a socket file nobody listens on any more. Throws if someone does, or if that
    /// can't be told: a socket that may be live is never removed.
    private static func removeStaleSocket(at path: String) throws(SocketError) {
        var info = stat()
        guard lstat(path, &info) == 0, info.st_mode & S_IFMT == S_IFSOCK else {
            // Nothing to replace; bind reports anything else that's in the way.
            return
        }
        let live: SocketConnection
        do {
            live = try SocketConnection.connect(to: path)
        } catch {
            switch error {
            case .noListener:
                unlink(path)
                return
            case .connectFailed(_, let code):
                throw .listenFailed(path: path, code: code)
            default:
                throw error
            }
        }
        live.close()
        throw .alreadyListening(path: path)
    }

    deinit {
        stop()
    }

    /// Stops accepting and removes the socket file. Connections already accepted stay open.
    /// Calling it again does nothing.
    public func stop() {
        let wasStopped = stopped.withLock { isStopped in
            let was = isStopped
            isStopped = true
            return was
        }
        guard !wasStopped else {
            return
        }
        acceptor.cancel()
        unlink(path)
        // Last: from here on a successor may make its own socket at `path`.
        lease.releaseAndRemove()
    }
}
