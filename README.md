# SystemIO

Small async, typed Swift wrappers for the POSIX and kernel edges that have no Swift-native API
yet: reading descriptors, file locks, file change notifications, Unix-domain sockets, and
child processes. Built for Swift 6 strict concurrency: every type is `Sendable`, state is
guarded by `Mutex`, and nothing polls. Kernel events come from dispatch sources and are
handed on as `AsyncStream`s or callbacks.

## Products and platforms

| Product | Types | Platforms |
|---|---|---|
| `SystemIO` | `DescriptorReader`, `LineSplitter`, `FileLease`, `FileWatcher`, `SocketConnection`, `SocketListener`, `SocketError`, `FileLeaseError` | macOS 15+, iOS 18+ |
| `SystemIOProcess` | `ChildProcess`, `ChildProcessError`, `ProcessRecord` | macOS 15+ (builds empty on iOS, which can't spawn processes) |

Swift 6 language mode, Swift tools 6.0 or later. `SystemIOProcess` depends on
[ConcurrencyPrimitives](https://github.com/kowr1g/ConcurrencyPrimitives) (`OneShot`).

## Adding it with SwiftPM

```swift
// Package.swift
dependencies: [
    .package(url: "https://github.com/kowr1g/SystemIO.git", from: "1.0.0"),
],
targets: [
    .target(name: "MyTool", dependencies: [
        .product(name: "SystemIO", package: "SystemIO"),
        .product(name: "SystemIOProcess", package: "SystemIO"),   // macOS only
    ]),
]
```

## `SystemIO`

### `DescriptorReader`: read a descriptor as data arrives

Each reader has its own dispatch read source and only reads when data is there, so one
silent descriptor never holds up another. (`FileHandle.bytes` sequences share one serial
queue and block in read(2) on it.) The descriptor isn't closed for you: pass its owner as
`keeping:` to keep it open until the end.

```swift
let pipe = Pipe()
for await line in DescriptorReader.lines(pipe.fileHandleForReading.fileDescriptor,
                                         label: "example.reader",
                                         keeping: pipe.fileHandleForReading) {
    print(line)            // until the writing end is closed
}
```

`DescriptorReader.read(_:label:keeping:_:finished:)` hands over raw `Data` chunks instead.

### `LineSplitter`: bytes in, lines out

Feed it chunks of any size; it yields complete lines (split at `\n`, decoded as UTF-8, empty
lines skipped) to an `AsyncStream`.

```swift
let (lines, continuation) = AsyncStream<String>.makeStream()
let splitter = LineSplitter(continuation)
splitter.consume(Data("first\nsec".utf8))
splitter.consume(Data("ond\nlast".utf8))
splitter.finish()          // yields "last", then ends the stream
// lines: "first", "second", "last"
```

### `FileLease`: an exclusive lock shared between processes

`flock(2)` on a lock file. Taking it never waits; the system releases it if the process dies.

```swift
do {
    let lease = try FileLease(URL(filePath: "/tmp/example/job.lock"))
    defer { lease.release() }
    // … only one process at a time gets here …
} catch .busy {
    // someone else holds it
} catch .openFailed(let url, let code) {
    // couldn't create or open the lock file
} catch .lockFailed(let url, let code) {
    // the file system can't lock it
}
```

### `FileWatcher`: get told when files change

kqueue vnode events for a set of files. Files that are replaced (renamed over, or deleted and
recreated) stay watched, and so do files that don't exist yet.

```swift
let watcher = FileWatcher([URL(filePath: "/tmp/example/settings.json")])
watcher.start {
    // runs on the watcher's queue: "something changed, look again"
}
// … watcher.stop(), or release it …
```

### `SocketConnection`, `SocketListener`: newline-delimited frames over a Unix socket

The listener accepts only peers running as the same user (checked with `getpeereid`), keeps
its socket file private to the user, refuses to start where a live listener already is, and
replaces a stale socket file left by one that died. (It tells the two apart by a lock file next
to the socket, held while it listens.) Failures are a typed `SocketError`.

```swift
let path = "/tmp/example/service.sock"
let listener = try SocketListener(path: path) { connection in
    Task {
        for await line in connection.lines { connection.send(Data("echo: \(line)".utf8)) }
    }
}

let client = try SocketConnection.connect(to: path)
client.send(Data("hello".utf8))
for await reply in client.lines { print(reply); break }   // "echo: hello"
client.close()
listener.stop()
```

Writes are queued in order and never block the caller. `close()` stops reading at once and
shuts the socket down after the queued frames are written; releasing a connection closes it.

## `SystemIOProcess` (macOS)

### `ChildProcess`: run a child, talk to it line by line

Stdout arrives as lines, stdin takes writes, stderr goes to a file. `stop(grace:)` ends the
child politely: SIGINT, then SIGTERM, then SIGKILL, waiting `grace` after each.

```swift
let child = ChildProcess(executable: URL(filePath: "/bin/cat"), arguments: [],
                         workingDirectory: URL(filePath: "/tmp"),
                         environment: ["PATH": "/usr/bin:/bin"],
                         stderrLog: nil)
try child.start()
child.writeLine("hello")
child.closeStdin()
for await line in child.lines { print(line) }             // "hello"
let status = try await child.waitForExit()                // .exited(0)
```

The status is `.exited(code)` or `.signaled(signal)`.

Writing to a child that has exited is dropped, not a SIGPIPE. Launch failures throw a typed
`ChildProcessError`.

### `ProcessRecord`: stop a process later, safely

Remembers a process by pid *and* executable path (a two-line file), so a later run can stop
a process left over from a crash without ever touching an unrelated process that reused the
pid.

```swift
let file = URL(filePath: "/tmp/example/worker.pid")
try ProcessRecord(pid: child.processIdentifier!)?.write(to: file)

// Later, maybe in another run:
if let record = ProcessRecord(contentsOf: file) {
    await record.stop()      // SIGTERM, then SIGKILL; only if the pid still runs that executable
}
```

## Building and testing

```sh
swift build
swift test
# iOS Simulator (the SystemIO product; SystemIOProcess builds empty):
swift build --triple arm64-apple-ios18.0-simulator --sdk "$(xcrun --sdk iphonesimulator --show-sdk-path)"
```

## License

MIT, see [LICENSE](LICENSE).
