/// Why a Unix-domain socket couldn't be opened, by `SocketConnection.connect(to:)` or
/// `SocketListener.init(path:onConnection:)`.
///
/// Each `code` is the `errno` of the failing system call; `strerror(code)` describes it.
public enum SocketError: Error, Equatable, Sendable {
    /// `path` doesn't fit in a socket address: it is `bytes` bytes of UTF-8, and at most `max`
    /// fit. Use a shorter path (a socket's path, unlike a file's, is limited to about 100 bytes).
    case pathTooLong(path: String, bytes: Int, max: Int)
    /// Nothing listens at `path`: there is no socket file, or a stale one left by a listener
    /// that has gone (connect(2) failed with `ENOENT` or `ECONNREFUSED`). A listener that has
    /// too many connections waiting to be accepted refuses more the same way.
    case noListener(path: String)
    /// A live listener already accepts connections at `path`, so another can't take it over.
    case alreadyListening(path: String)
    /// socket(2) failed, typically for lack of descriptors (`EMFILE`, `ENFILE`).
    case socketFailed(code: Int32)
    /// connect(2) failed for a reason other than `noListener`: say, `ENOTSOCK` when the file
    /// at `path` isn't a socket, or `EACCES` when it isn't accessible.
    case connectFailed(path: String, code: Int32)
    /// bind(2) or listen(2) failed: say, `EADDRINUSE` when something that isn't a socket is
    /// at `path` (it is left alone), or `EACCES` / `ENOENT` when the directory can't be used.
    /// Also when a socket already at `path` can't be checked for a live listener: `code` is
    /// then connect(2)'s. Or when the lock file next to the socket can't be opened or locked.
    case listenFailed(path: String, code: Int32)
}
