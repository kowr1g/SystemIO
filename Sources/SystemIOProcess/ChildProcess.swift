// macOS only: Foundation `Process` (the only way the SDK spawns a child) doesn't exist on iOS.
// The guard keeps the package building for iOS, where this target is empty.
#if os(macOS)
import Foundation
import Synchronization
import SystemIO
import ConcurrencyPrimitives

/// Why a `ChildProcess` couldn't be started.
public enum ChildProcessError: Error, Equatable, Sendable {
    /// `start()` was already called.
    case alreadyStarted
    /// The executable couldn't be launched. `code` is the `errno` behind it when known: say,
    /// `ENOENT` (no such file) or `EACCES` (not executable).
    case launchFailed(executable: URL, code: Int32?)
}

/// A child process with line-oriented stdout, writes to its stdin, and stderr copied to a
/// file.
///
/// Create it, then `start()` it. Its stdout arrives as `lines`. `stop(grace:)` ends it
/// politely, escalating SIGINT → SIGTERM → SIGKILL. Output is read until the child closes
/// it, even if this object is released first; releasing it doesn't stop the child.
///
/// The child gets exactly `environment`, nothing inherited. Its stdin, stdout and stderr are
/// pipes owned by this object; other descriptors aren't passed on.
///
/// **When the stderr log is complete:** once `waitForExit()` (or `waitForExit(timeout:)`,
/// or `stop(grace:)`) has returned a status, everything the child wrote to stderr is in the
/// log. The exit is reported only after stderr has reached end of file, or, if a grandchild
/// that inherited stderr keeps it open, `stderrDrainLimit` after the child exited; what that
/// grandchild writes later still goes to the log. `exitStatus` doesn't wait: it is there as
/// soon as the child has exited, while the log may still be catching up.
public final class ChildProcess: Sendable {
    /// How a child ended.
    public enum ExitStatus: Hashable, Sendable, CustomStringConvertible {
        /// It exited by itself with this code; 0 means success by convention.
        case exited(Int32)
        /// A signal it didn't handle, with this number (say, `SIGKILL`), ended it.
        case signaled(Int32)

        /// Whether it exited with code 0.
        public var isSuccess: Bool {
            self == .exited(0)
        }

        /// "exit 3" or "signal 9".
        public var description: String {
            switch self {
            case .exited(let code): "exit \(code)"
            case .signaled(let signal): "signal \(signal)"
            }
        }

        /// The status of `process`, which has exited.
        init(of process: Process) {
            let status = process.terminationStatus
            self = process.terminationReason == .uncaughtSignal ? .signaled(status) : .exited(status)
        }
    }

    private let process = Process()
    private let stdinPipe = Pipe()
    private let stdoutPipe = Pipe()
    private let stderrPipe = Pipe()
    private let stderrHandle: FileHandle?
    private let splitter: LineSplitter
    /// Fired once the child has exited and its stderr is drained (see the type's doc).
    private let exit = OneShot<ExitStatus>()
    /// Fired when the stderr reader reaches end of file, after its last write to the log.
    private let stderrDrained = OneShot<Void>()
    private let stderrDrainLimit: Duration
    private let started = Mutex(false)
    private let executable: URL

    /// Each complete line the child writes to stdout, without its newline, in order (split
    /// as `LineSplitter` does). Finishes when the child closes stdout, usually at exit.
    public let lines: AsyncStream<String>

    /// A child that will run `executable` with `arguments` in `workingDirectory`, with exactly
    /// `environment`. Its stderr is appended to `stderrLog` (created, or emptied, now), or
    /// discarded if that is nil or can't be opened. `stderrDrainLimit` bounds how long after
    /// the child's exit the exit is held back waiting for stderr to end (see the type's doc).
    public init(executable: URL, arguments: [String], workingDirectory: URL, environment: [String: String], stderrLog: URL?,
                stderrDrainLimit: Duration = .seconds(2)) {
        let (lines, continuation) = AsyncStream<String>.makeStream(bufferingPolicy: .unbounded)
        self.lines = lines
        splitter = LineSplitter(continuation)
        self.stderrDrainLimit = stderrDrainLimit
        self.executable = executable
        process.executableURL = executable
        process.arguments = arguments
        process.currentDirectoryURL = workingDirectory
        process.environment = environment
        process.standardInput = stdinPipe
        process.standardOutput = stdoutPipe
        process.standardError = stderrPipe
        stderrHandle = stderrLog.flatMap { log in
            FileManager.default.createFile(atPath: log.path(percentEncoded: false), contents: nil)
            return try? FileHandle(forWritingTo: log)
        }
        // Writing to a child that has exited must fail, not kill this process with SIGPIPE.
        _ = fcntl(stdinPipe.fileHandleForWriting.fileDescriptor, F_SETNOSIGPIPE, 1)
    }

    /// Launches the child. Throws `ChildProcessError.alreadyStarted` on a second call, and
    /// `.launchFailed` if it can't be launched (then `lines` finishes at once).
    public func start() throws(ChildProcessError) {
        let wasStarted = started.withLock { isStarted in
            let was = isStarted
            isStarted = true
            return was
        }
        guard !wasStarted else {
            throw .alreadyStarted
        }
        let splitter = self.splitter
        let log = stderrHandle
        let exit = self.exit
        let drained = stderrDrained
        let limit = stderrDrainLimit
        // The exit is reported once stderr is in the log too, or `limit` after the exit if a
        // grandchild keeps stderr open.
        process.terminationHandler = { [exit, drained, limit] p in
            let status = ExitStatus(of: p)
            Task { [exit, drained, limit, status] in
                // Nobody cancels this task, so the wait can't throw.
                _ = try? await drained.wait(timeout: limit)
                exit.fire(status)
            }
        }
        do {
            try process.run()
        } catch {
            splitter.finish()
            throw .launchFailed(executable: executable, code: Self.posixCode(error, executable: executable))
        }
        // A read source per pipe, not `FileHandle`'s `bytes` (see `DescriptorReader`): a silent
        // stderr must not starve stdout. Each keeps its handle (which owns the descriptor) open.
        let stdout = stdoutPipe.fileHandleForReading
        let stderr = stderrPipe.fileHandleForReading
        DescriptorReader.read(
            stdout.fileDescriptor, label: "SystemIO.ChildProcess.stdout", keeping: stdout
        ) { [splitter] chunk in
            splitter.consume(chunk)
        } finished: { [splitter] in
            splitter.finish()
        }
        DescriptorReader.read(
            stderr.fileDescriptor, label: "SystemIO.ChildProcess.stderr", keeping: stderr
        ) { [log] chunk in
            try? log?.write(contentsOf: chunk)
        } finished: { [drained] in
            drained.fire(())
        }
    }

    /// The `errno` behind a launch failure, if there is one. `Process.run()` reports a missing
    /// and a non-executable file alike ("no such file", no errno), so ask access(2).
    private static func posixCode(_ error: any Error, executable: URL?) -> Int32? {
        if let e = error as? POSIXError {
            return e.code.rawValue
        }
        guard let executable else {
            return nil
        }
        let executableNow = access(executable.path(percentEncoded: false), X_OK) == 0
        return executableNow ? nil : errno
    }

    /// Writes `text` to the child's stdin, as UTF-8. Blocks while the pipe is full (the child
    /// isn't reading). Dropped without an error if the child has closed its stdin or exited,
    /// or after `closeStdin()`.
    public func write(_ text: String) {
        try? stdinPipe.fileHandleForWriting.write(contentsOf: Data(text.utf8))
    }

    /// Writes `text` followed by a newline; see `write(_:)`.
    public func writeLine(_ text: String) {
        write(text + "\n")
    }

    /// Closes the child's stdin: it reads end of file. Calling it again does nothing.
    public func closeStdin() {
        try? stdinPipe.fileHandleForWriting.close()
    }

    /// Whether the child has been started and hasn't exited yet.
    public var isRunning: Bool {
        process.isRunning
    }

    /// The child's process id once started; nil before.
    public var processIdentifier: Int32? {
        let isStarted = started.withLock { $0 }
        guard isStarted, process.processIdentifier > 0 else {
            return nil
        }
        return process.processIdentifier
    }

    /// Sends `signal` (say, `SIGUSR1`) to the child if it is running; otherwise does nothing.
    public func signal(_ signal: Int32) {
        if process.isRunning {
            kill(process.processIdentifier, signal)
        }
    }

    /// Sends SIGINT, which interactive tools commonly take as "stop what you're doing", if
    /// the child is running.
    public func interrupt() {
        signal(SIGINT)
    }

    /// Sends SIGTERM if the child is running.
    public func terminate() {
        signal(SIGTERM)
    }

    /// How the child ended, once it has, else nil. Doesn't wait for the stderr log;
    /// `waitForExit()` does.
    public var exitStatus: ExitStatus? {
        if let status = exit.value {
            return status
        }
        guard processIdentifier != nil, !process.isRunning else {
            return nil
        }
        return ExitStatus(of: process)
    }

    /// Waits for the child to exit and its stderr log to be complete (see the type's doc),
    /// and returns its exit status. Throws `CancellationError` if the waiting task is
    /// cancelled first; the child is unaffected. Call it only once `start()` has succeeded: a
    /// child that never ran never exits.
    public func waitForExit() async throws(CancellationError) -> ExitStatus {
        try await exit.wait()
    }

    /// Like `waitForExit()`, but nil if that hasn't happened within `timeout`.
    public func waitForExit(timeout: Duration) async throws(CancellationError) -> ExitStatus? {
        try await exit.wait(timeout: timeout)
    }

    /// Stops the child: SIGINT, then SIGTERM if it hasn't exited after `grace`, then SIGKILL
    /// after another `grace`. Returns the exit status once the stderr log is complete (see
    /// the type's doc), or nil if the child still hasn't exited `grace` after SIGKILL, or was
    /// never started. Cancelling the calling task cuts each wait short, so the signals follow
    /// at once.
    @discardableResult
    public func stop(grace: Duration = .seconds(3)) async -> ExitStatus? {
        guard processIdentifier != nil else {
            return nil
        }
        for signal in [SIGINT, SIGTERM, SIGKILL] {
            self.signal(signal)
            // `try?`: a cancelled wait counts as a grace period that has run out (see above).
            if let status = try? await waitForExit(timeout: grace) {
                return status
            }
            if !process.isRunning {
                // Exited; its stderr is still draining.
                break
            }
        }
        // Exited: reported within `stderrDrainLimit` at most. Still running: nil.
        let reported = try? await waitForExit(timeout: stderrDrainLimit)
        return reported ?? exitStatus
    }
}
#endif
