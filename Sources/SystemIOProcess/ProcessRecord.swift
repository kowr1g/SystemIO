// macOS only: `proc_pidpath` (libproc) and signalling other processes aren't available on iOS.
// The guard keeps the package building for iOS, where this target is empty.
#if os(macOS)
import Darwin
import Foundation
import ConcurrencyPrimitives

/// A running process remembered by its pid *and* its executable's path, so it can be stopped
/// later (say, by the next run after a crash) without ever touching an unrelated process
/// that has since been given the same pid.
///
/// Saved as a two-line text file: the pid, then the executable path.
public struct ProcessRecord: Sendable, Equatable {
    /// The process id, always positive.
    public let pid: Int32
    /// The absolute path of the executable the process was started from.
    public let executablePath: String

    /// Serial target for the process-exit sources: kqueue has no async API.
    private static let queue = DispatchQueue(label: "SystemIO.ProcessRecord")

    /// The record of the running process `pid`; nil if no such process runs (or this user
    /// may not inspect it).
    public init?(pid: Int32) {
        guard pid > 0, let path = Self.executablePath(of: pid) else {
            return nil
        }
        self.pid = pid
        executablePath = path
    }

    /// The record saved in `file` by `write(to:)`; nil if the file is missing or malformed.
    public init?(contentsOf file: URL) {
        guard let text = try? String(contentsOf: file, encoding: .utf8) else {
            return nil
        }
        let parts = text
            .split(separator: "\n", maxSplits: 1)
            .map(String.init)
        guard parts.count == 2, let pid = Int32(parts[0]), pid > 0, parts[1].hasPrefix("/") else {
            return nil
        }
        self.pid = pid
        executablePath = parts[1]
    }

    /// Saves the record to `file` atomically, creating its directory. Throws the file
    /// system's error if it can't be written.
    public func write(to file: URL) throws {
        let directory = file.deletingLastPathComponent()
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        try "\(pid)\n\(executablePath)".write(to: file, atomically: true, encoding: .utf8)
    }

    /// Whether the pid still runs the recorded executable.
    public var isRunning: Bool {
        Self.executablePath(of: pid) == executablePath
    }

    /// Stops the process if the pid still runs the recorded executable: SIGTERM, then
    /// SIGKILL if it hasn't exited after `grace`. Returns whether it was running. Waits
    /// for the exit (up to two seconds after SIGKILL) with kqueue, not by polling.
    @discardableResult
    public func stop(grace: Duration = .seconds(5)) async -> Bool {
        guard isRunning else {
            return false
        }
        kill(pid, SIGTERM)
        if await Self.exited(pid, within: grace) {
            return true
        }
        guard isRunning else {
            return true
        }
        kill(pid, SIGKILL)
        _ = await Self.exited(pid, within: .seconds(2))
        return true
    }

    /// Waits for another process's exit; whether it exited within `timeout`. Cancelling the
    /// task cuts the wait short, as if the timeout had passed.
    static func exited(_ pid: Int32, within timeout: Duration) async -> Bool {
        let done = OneShot<Void>()
        let src = DispatchSource.makeProcessSource(identifier: pid, eventMask: .exit, queue: queue)
        src.setEventHandler { [done] in
            done.fire(())
        }
        src.resume()
        if executablePath(of: pid) == nil {
            // Already gone before the watch began.
            done.fire(())
        }
        let exit: Void? = try? await done.wait(timeout: timeout)
        src.cancel()
        return exit != nil
    }

    /// The path of the executable process `pid` was started from, or nil if it isn't
    /// running (or this user may not inspect it).
    public static func executablePath(of pid: Int32) -> String? {
        guard pid > 0 else {
            return nil
        }
        var buf = [CChar](repeating: 0, count: Int(4 * MAXPATHLEN))
        let n = proc_pidpath(pid, &buf, UInt32(buf.count))
        guard n > 0 else {
            return nil
        }
        let bytes = buf
            .prefix(Int(n))
            .map { char in
                UInt8(bitPattern: char)
            }
        return String(decoding: bytes, as: UTF8.self)
    }
}
#endif
