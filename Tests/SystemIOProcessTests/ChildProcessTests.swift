#if os(macOS)
import SystemIOProcess
import ConcurrencyPrimitives
import Foundation
import Testing

private let tmp = FileManager.default.temporaryDirectory

private func shell(_ script: String, stderrLog: URL? = nil) -> ChildProcess {
    ChildProcess(executable: URL(filePath: "/bin/sh"), arguments: ["-c", script], workingDirectory: tmp,
                 environment: ["PATH": "/usr/bin:/bin"], stderrLog: stderrLog)
}

@Suite struct ChildProcessTests {
    /// A child that keeps stderr silent must still deliver stdout as it's written. (With
    /// `FileHandle`'s `bytes` the stderr reader blocked the one queue all readers share, and
    /// children hung waiting for their first line.)
    @Test func stdoutFlowsWhileStderrIsSilent() async throws {
        let child = shell("echo one; sleep 0.3; echo two; exec sleep 30")
        try child.start()
        let got = OneShot<[String]>()
        let reader = Task { [lines = child.lines, got] in
            var seen: [String] = []
            for await l in lines {
                seen.append(l)
                if seen.count == 2 {
                    got.fire(seen)
                    return
                }
            }
        }
        #expect(try await got.wait(timeout: .seconds(5)) == ["one", "two"])
        reader.cancel()
        _ = await child.stop()
    }

    @Test func stdinStdoutStderrAndExitStatus() async throws {
        let log = tmp.appending(path: "child-\(UUID().uuidString.prefix(8)).stderr")
        defer {
            try? FileManager.default.removeItem(at: log)
        }
        let child = shell("read a; echo \"got $a\"; echo oops >&2; exit 3", stderrLog: log)
        #expect(child.processIdentifier == nil)
        try child.start()
        #expect(child.processIdentifier != nil)
        child.writeLine("hello")
        child.closeStdin()
        var lines: [String] = []
        for await l in child.lines {
            lines.append(l)
        }
        #expect(lines == ["got hello"])
        #expect(try await child.waitForExit() == .exited(3))
        #expect(child.exitStatus == .exited(3))
        #expect(!child.isRunning)
        #expect(try String(contentsOf: log, encoding: .utf8) == "oops\n")
    }

    /// The stderr log is complete once `waitForExit()` returns. (It is copied by its own
    /// reader, which used to lag behind the exit notification: one run in a few showed a
    /// short log.) Many runs, so the race shows if it is there.
    @Test func theStderrLogIsCompleteWhenWaitForExitReturns() async throws {
        let log = tmp.appending(path: "child-\(UUID().uuidString.prefix(8)).stderr")
        defer {
            try? FileManager.default.removeItem(at: log)
        }
        let expected = (1...50)
            .map { n in
                "line \(n)\n"
            }
            .joined()
        var short = 0
        for _ in 0..<200 {
            let child = shell("i=1; while [ $i -le 50 ]; do echo \"line $i\" >&2; i=$((i+1)); done", stderrLog: log)
            try child.start()
            child.closeStdin()
            #expect(try await child.waitForExit().isSuccess)
            if try String(contentsOf: log, encoding: .utf8) != expected {
                short += 1
            }
        }
        #expect(short == 0)
    }

    /// A grandchild that inherits stderr and keeps it open mustn't hold up `waitForExit()`
    /// for longer than the drain limit.
    @Test func aGrandchildHoldingStderrOpenDoesNotHangWaitForExit() async throws {
        let child = ChildProcess(executable: URL(filePath: "/bin/sh"), arguments: ["-c", "sleep 5 & echo oops >&2; exit 3"],
                                 workingDirectory: tmp, environment: ["PATH": "/usr/bin:/bin"], stderrLog: nil,
                                 stderrDrainLimit: .milliseconds(200))
        try child.start()
        child.closeStdin()
        #expect(try await child.waitForExit(timeout: .seconds(3)) == .exited(3))
    }

    /// Exiting with code 9 and being killed by signal 9 aren't the same thing.
    @Test func anExitCodeAndASignalAreToldApart() async throws {
        let exits = shell("exit 9")
        try exits.start()
        let exited = try await exits.waitForExit()
        #expect(exited == .exited(9))
        #expect(exited.description == "exit 9")
        let dies = shell("kill -9 $$")
        try dies.start()
        let killed = try await dies.waitForExit()
        #expect(killed == .signaled(SIGKILL))
        #expect(killed.description == "signal 9")
        #expect(!killed.isSuccess)
    }

    @Test func stopEscalatesToAChildThatIgnoresSIGINT() async throws {
        let child = shell("trap '' INT; echo ready; exec sleep 30")
        try child.start()
        for await _ in child.lines {
            // The trap is set.
            break
        }
        let status = await child.stop(grace: .milliseconds(300))
        #expect(status == .signaled(SIGTERM))
        #expect(!child.isRunning)
    }

    @Test func aMissingExecutableFailsToLaunch() {
        let exe = URL(filePath: "/nonexistent/tool")
        let child = ChildProcess(executable: exe, arguments: [], workingDirectory: tmp, environment: [:], stderrLog: nil)
        #expect(throws: ChildProcessError.launchFailed(executable: exe, code: ENOENT)) {
            try child.start()
        }
    }

    @Test func aFileThatIsNotExecutableFailsToLaunch() throws {
        let exe = tmp.appending(path: "plain-\(UUID().uuidString.prefix(8))")
        try Data("not a program".utf8).write(to: exe)
        defer {
            try? FileManager.default.removeItem(at: exe)
        }
        let child = ChildProcess(executable: exe, arguments: [], workingDirectory: tmp, environment: [:], stderrLog: nil)
        #expect(throws: ChildProcessError.launchFailed(executable: exe, code: EACCES)) {
            try child.start()
        }
    }

    @Test func startingTwiceIsRefused() async throws {
        let child = shell("exit 0")
        try child.start()
        #expect(throws: ChildProcessError.alreadyStarted) {
            try child.start()
        }
        _ = try await child.waitForExit()
    }

    /// Writing to a child that has exited must not kill this process with SIGPIPE.
    @Test func writingToAnExitedChildIsHarmless() async throws {
        let child = ChildProcess(executable: URL(filePath: "/usr/bin/true"), arguments: [],
                                 workingDirectory: tmp, environment: [:], stderrLog: nil)
        try child.start()
        #expect(try await child.waitForExit().isSuccess)
        for _ in 0..<10 {
            child.writeLine(String(repeating: "x", count: 100_000))
        }
    }

    /// Stopping a child that never started signals nothing. (Before it was started its pid is
    /// 0, and kill(0, …) signals this process's whole process group.)
    @Test func stoppingAChildThatNeverStartedDoesNothing() async {
        let child = shell("exit 0")
        #expect(await child.stop(grace: .milliseconds(10)) == nil)
        child.interrupt()
        child.terminate()
        child.signal(SIGKILL)
        #expect(child.exitStatus == nil)
    }
}

@Suite struct ProcessRecordTests {
    let dir = tmp.appending(path: "records-\(UUID().uuidString.prefix(8))")

    @Test func stopsTheRecordedProcess() async throws {
        let p = Process()
        p.executableURL = URL(filePath: "/bin/sleep")
        p.arguments = ["60"]
        try p.run()
        let file = dir.appending(path: "sleep.pid")
        try #require(ProcessRecord(pid: p.processIdentifier)).write(to: file)
        let record = try #require(ProcessRecord(contentsOf: file))
        #expect(record.executablePath == "/bin/sleep")
        #expect(record.isRunning)
        #expect(await record.stop())
        p.waitUntilExit()
        #expect(p.terminationReason == .uncaughtSignal)
        // Gone now.
        #expect(await record.stop() == false)
    }

    @Test func leavesAReusedPidAlone() async throws {
        let p = Process()
        p.executableURL = URL(filePath: "/bin/sleep")
        p.arguments = ["60"]
        try p.run()
        defer {
            p.terminate()
        }
        // A record naming a different program for this pid (as after pid reuse).
        let file = dir.appending(path: "other.pid")
        try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
        try "\(p.processIdentifier)\n/usr/local/bin/other".write(to: file, atomically: true, encoding: .utf8)
        let record = try #require(ProcessRecord(contentsOf: file))
        #expect(!record.isRunning)
        #expect(await record.stop() == false)
        #expect(p.isRunning)
    }

    /// A record never names pid 0 or a negative pid: kill(2) takes those to mean a whole
    /// process group, or every process this user may signal.
    @Test func aRecordWithAnInvalidPidIsRejected() throws {
        try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
        let file = dir.appending(path: "bad.pid")
        for text in ["-1\n/bin/sleep", "0\n/bin/sleep", "12\nrelative/path", "12", ""] {
            try text.write(to: file, atomically: true, encoding: .utf8)
            #expect(ProcessRecord(contentsOf: file) == nil, "\(text)")
        }
        #expect(ProcessRecord(pid: 0) == nil)
        #expect(ProcessRecord(pid: -1) == nil)
        #expect(ProcessRecord(contentsOf: dir.appending(path: "missing.pid")) == nil)
    }
}
#endif
