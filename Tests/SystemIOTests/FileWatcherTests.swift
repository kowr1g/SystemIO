import SystemIO
import ConcurrencyPrimitives
import Foundation
import Synchronization
import Testing

/// Counts a watcher's change notifications and lets a test wait for the next ones.
private final class Changes: Sendable {
    private let count = Mutex(0)
    private let signal = Signal()

    func record() {
        count.withLock { count in
            count += 1
        }
        signal.fire()
    }

    var seen: Int {
        count.withLock { $0 }
    }

    /// Whether the count passes `n` within five seconds.
    func exceed(_ n: Int) async throws -> Bool {
        try await signal.wait(timeout: .seconds(5)) {
            self.seen > n
        }
    }
}

@Suite struct FileWatcherTests {
    let dir = FileManager.default.temporaryDirectory.appending(path: "watch-\(UUID().uuidString.prefix(8))")

    init() throws {
        try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
    }

    private func append(_ text: String, to url: URL) throws {
        let h = try FileHandle(forWritingTo: url)
        try h.seekToEnd()
        try h.write(contentsOf: Data(text.utf8))
        try h.close()
    }

    @Test func aWriteToAnyWatchedFileIsReported() async throws {
        let a = dir.appending(path: "a")
        let b = dir.appending(path: "b")
        try Data().write(to: a)
        try Data().write(to: b)
        let changes = Changes()
        let watcher = FileWatcher([a, b])
        watcher.start { [changes] in
            changes.record()
        }
        try append("1", to: a)
        #expect(try await changes.exceed(0))
        let seen = changes.seen
        try append("2", to: b)
        #expect(try await changes.exceed(seen))
    }

    @Test func aTruncationIsReported() async throws {
        let a = dir.appending(path: "a")
        try Data("text".utf8).write(to: a)
        let changes = Changes()
        let watcher = FileWatcher([a])
        watcher.start { [changes] in
            changes.record()
        }
        #expect(truncate(a.path(percentEncoded: false), 0) == 0)
        #expect(try await changes.exceed(0))
    }

    /// A file replaced by renaming another over it keeps being watched.
    @Test func aFileReplacedByRenameIsStillWatched() async throws {
        let a = dir.appending(path: "a")
        let tmp = dir.appending(path: "a.tmp")
        try Data().write(to: a)
        let changes = Changes()
        let watcher = FileWatcher([a])
        watcher.start { [changes] in
            changes.record()
        }
        try Data("new".utf8).write(to: tmp)
        #expect(rename(tmp.path(percentEncoded: false), a.path(percentEncoded: false)) == 0)
        #expect(try await changes.exceed(0))
        let seen = changes.seen
        try append("more", to: a)
        #expect(try await changes.exceed(seen))
    }

    /// A file deleted and later created again is watched again.
    @Test func aFileDeletedAndRecreatedIsStillWatched() async throws {
        let a = dir.appending(path: "a")
        try Data().write(to: a)
        let changes = Changes()
        let watcher = FileWatcher([a])
        watcher.start { [changes] in
            changes.record()
        }
        try FileManager.default.removeItem(at: a)
        #expect(try await changes.exceed(0))                       // the deletion
        let seen = changes.seen
        try Data("back".utf8).write(to: a)
        #expect(try await changes.exceed(seen))                    // the file came back
        let seenAgain = changes.seen
        try append("more", to: a)
        #expect(try await changes.exceed(seenAgain))               // and is watched again
    }

    /// A file that doesn't exist yet when watching starts is reported once it is created.
    @Test func aFileCreatedLaterIsWatched() async throws {
        let a = dir.appending(path: "a")
        let changes = Changes()
        let watcher = FileWatcher([a])
        watcher.start { [changes] in
            changes.record()
        }
        try Data("hello".utf8).write(to: a)
        #expect(try await changes.exceed(0))
        let seen = changes.seen
        try append("more", to: a)
        #expect(try await changes.exceed(seen))
    }
}
