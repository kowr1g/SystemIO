import Foundation
import Synchronization

/// Why a `FileLease` couldn't be taken.
public enum FileLeaseError: Error, Equatable, Sendable {
    /// Another holder, in this process or another, has the lock at `url`.
    case busy(url: URL)
    /// The lock file at `url` couldn't be opened or created; `code` is the `errno` of
    /// open(2): say, `EACCES`, or `ENOENT` when its directory couldn't be created.
    case openFailed(url: URL, code: Int32)
    /// The lock file at `url` was opened but can't be locked; `code` is the `errno` of
    /// flock(2): say, `ENOTSUP` on a file system without locks.
    case lockFailed(url: URL, code: Int32)
}

/// An exclusive, advisory lock shared between processes, held through a lock file (flock(2)).
///
/// Taking it never waits: it either succeeds or throws `.busy`. The lock is released on
/// `release()`, when the lease is released, or by the system when the process dies, so a
/// crash never leaves it held. It is advisory: it keeps out only those who take the lease
/// too. Two leases on the same file exclude each other within one process as well.
public final class FileLease: Sendable {
    /// The lock file.
    public let url: URL
    private let fd: Int32
    private let released = Mutex(false)

    /// Takes the lock at `url`, creating the file (and its directory) if needed.
    /// Throws `FileLeaseError.busy` if someone holds it, `.openFailed` if the file can't be
    /// opened, `.lockFailed` if it can't be locked.
    public init(_ url: URL) throws(FileLeaseError) {
        // A directory that can't be created shows as open's ENOENT below.
        try? FileManager.default.createDirectory(at: url.deletingLastPathComponent(), withIntermediateDirectories: true)
        self.url = url
        fd = try Self.lockedFile(at: url)
    }

    /// Opens and locks the file at `url`; returns its descriptor.
    private static func lockedFile(at url: URL) throws(FileLeaseError) -> Int32 {
        while true {
            let fd = open(url.path(percentEncoded: false), O_CREAT | O_RDWR | O_CLOEXEC, 0o600)
            guard fd >= 0 else {
                throw .openFailed(url: url, code: errno)
            }
            guard flock(fd, LOCK_EX | LOCK_NB) == 0 else {
                let code = errno
                close(fd)
                if code == EWOULDBLOCK {
                    throw .busy(url: url)
                }
                throw .lockFailed(url: url, code: code)
            }
            if isFile(fd, at: url) {
                return fd
            }
            // The last holder removed the file between our open and flock. A lock on a removed
            // file excludes nobody: the next taker creates a new one. Take the file there now.
            close(fd)
        }
    }

    /// Whether the open file `fd` is the one `url` names now.
    private static func isFile(_ fd: Int32, at url: URL) -> Bool {
        var opened = stat()
        var named = stat()
        guard fstat(fd, &opened) == 0, stat(url.path(percentEncoded: false), &named) == 0 else {
            return false
        }
        return opened.st_dev == named.st_dev && opened.st_ino == named.st_ino
    }

    deinit {
        release()
    }

    /// Releases the lock; the lock file stays. Calling it again does nothing.
    public func release() {
        release(removingFile: false)
    }

    /// Removes the lock file, then releases the lock: for a lock that's no longer needed
    /// (what it guarded is gone). The file goes while the lock is still held, so nobody
    /// takes the lock in between. Does nothing if the lease is already released.
    public func releaseAndRemove() {
        release(removingFile: true)
    }

    private func release(removingFile: Bool) {
        // All under the mutex: a release at the same time mustn't let the next holder in
        // before the file is removed.
        released.withLock { isReleased in
            guard !isReleased else {
                return
            }
            isReleased = true
            if removingFile, Self.isFile(fd, at: url) {
                try? FileManager.default.removeItem(at: url)
            }
            flock(fd, LOCK_UN)
            close(fd)
        }
    }
}
