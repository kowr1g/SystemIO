import Foundation
import Synchronization

/// Splits a byte stream, fed in chunks of any size, into lines, and yields them to an
/// `AsyncStream`.
///
/// Lines end at `\n` (a `\r` before it is kept), are decoded as UTF-8 (invalid bytes become
/// U+FFFD), and empty lines are skipped. Other line separators, such as U+2028, don't end a
/// line. Chunks may split a line, or a multi-byte character, anywhere.
public final class LineSplitter: Sendable {
    /// The line under way: everything since the last newline.
    private let buffer = Mutex(Data())
    private let continuation: AsyncStream<String>.Continuation

    /// A splitter that yields each line to `continuation`, and finishes it on `finish()`.
    public init(_ continuation: AsyncStream<String>.Continuation) {
        self.continuation = continuation
    }

    /// Adds the next chunk, yielding every line it completes.
    public func consume(_ chunk: Data) {
        let ready: [String] = buffer.withLock { b in
            // Only the new bytes are searched, so a long line arriving in many chunks takes time
            // in proportion to its length.
            var out: [String] = []
            var rest = chunk
            while let nl = rest.firstIndex(of: 0x0A) {
                b.append(rest[..<nl])
                out.append(String(decoding: b, as: UTF8.self))
                b.removeAll()
                rest = rest[(nl + 1)...]
            }
            b.append(rest)
            return out
        }
        for line in ready where !line.isEmpty {
            continuation.yield(line)
        }
    }

    /// The end of the input: yields an unterminated last line, if any, then finishes the stream.
    public func finish() {
        let rest = buffer.withLock { b in
            let text = String(decoding: b, as: UTF8.self)
            b.removeAll()
            return text
        }
        if !rest.isEmpty {
            continuation.yield(rest)
        }
        continuation.finish()
    }
}
