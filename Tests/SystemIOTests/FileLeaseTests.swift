import SystemIO
import Foundation
import Synchronization
import Testing

@Suite struct FileLeaseTests {
    let url = FileManager.default.temporaryDirectory.appending(path: "lease-\(UUID().uuidString)/a.lock")

    @Test func aLeaseIsExclusiveUntilReleased() throws {
        let a = try FileLease(url)
        #expect(throws: FileLeaseError.busy(url: url)) {
            try FileLease(url)
        }
        a.release()
        let b = try FileLease(url)
        b.releaseAndRemove()
        #expect(!FileManager.default.fileExists(atPath: url.path(percentEncoded: false)))
    }

    @Test func releasingTheLeaseObjectReleasesTheLock() throws {
        var a: FileLease? = try FileLease(url)
        #expect(a != nil)
        a = nil
        _ = try FileLease(url)
    }

    /// A lease already released mustn't remove the file someone else now holds the lock on:
    /// a third taker would create a new file and lock that, and two would hold "the" lock.
    @Test func releaseAndRemoveAfterReleaseLeavesTheNextHolderAlone() throws {
        let a = try FileLease(url)
        a.release()
        let b = try FileLease(url)
        a.releaseAndRemove()
        #expect(throws: FileLeaseError.busy(url: url)) {
            try FileLease(url)
        }
        b.release()
    }

    /// Removing the file on release must not let a taker that had already opened it hold a lock
    /// on the removed file while another takes the new one.
    @Test func removingTheFileNeverLetsTwoHoldersIn() async {
        let url = self.url
        let holders = Atomic<Int>(0)
        let overlaps = Atomic<Int>(0)
        let taken = Atomic<Int>(0)
        DispatchQueue.concurrentPerform(iterations: 8) { _ in
            for _ in 0..<4000 {
                guard let lease = try? FileLease(url) else {
                    continue
                }
                if holders.add(1, ordering: .sequentiallyConsistent).newValue > 1 {
                    overlaps.add(1, ordering: .relaxed)
                }
                taken.add(1, ordering: .relaxed)
                holders.subtract(1, ordering: .sequentiallyConsistent)
                lease.releaseAndRemove()
            }
        }
        #expect(taken.load(ordering: .relaxed) > 0)
        #expect(overlaps.load(ordering: .relaxed) == 0)
    }

    @Test func aLockFileThatCannotBeCreatedIsReported() throws {
        let file = FileManager.default.temporaryDirectory.appending(path: "lease-\(UUID().uuidString)")
        try Data().write(to: file)                                  // a file where a directory should be
        let url = file.appending(path: "a.lock")
        #expect {
            try FileLease(url)
        } throws: { error in
            guard case .openFailed(url, let code)? = error as? FileLeaseError else {
                return false
            }
            return code == ENOTDIR
        }
    }
}
