import Foundation

/// Reads a file descriptor (a pipe, a socket, a terminal) as data arrives, on its own serial
/// queue, until end of file or a read error.
///
/// Each reader has its own dispatch read source, which reads only when data is there, so
/// readers never hold each other up. (`FileHandle`'s `bytes` sequences, by contrast, share
/// one serial queue and block in read(2) on it, so one silent descriptor, like a child's
/// stderr, starves all the others.)
///
/// The reader doesn't close the descriptor, and the descriptor must stay open until
/// reading ends: hand its owner (say, the `FileHandle` that closes it when released) as
/// `owner`, and the reader keeps it alive until then. Reading ends only at end of file or on
/// an error; there's no way to stop it earlier, so close the writing end.
public enum DescriptorReader {
    /// Reads `fd` until end of file or a read error, handing each chunk to `deliver`, then
    /// calls `finished` once. Both run on a private serial queue named `label`, in order.
    /// `owner` is kept alive until `finished` has run.
    public static func read(_ fd: Int32, label: String, keeping owner: (any Sendable)? = nil,
                            _ deliver: @escaping @Sendable (Data) -> Void,
                            finished: @escaping @Sendable () -> Void) {
        let source = DispatchSource.makeReadSource(fileDescriptor: fd, queue: DispatchQueue(label: label))
        // Strong captures: source and owner live until EOF; Dispatch drops this handler once
        // cancelled.
        source.setEventHandler { [source, owner, fd, deliver, finished] in
            withExtendedLifetime(owner) {
                var buf = [UInt8](repeating: 0, count: 65536)
                let n = Darwin.read(fd, &buf, buf.count)
                if n > 0 {
                    deliver(Data(buf[..<n]))
                } else if n == 0 || (errno != EAGAIN && errno != EINTR) {
                    finished()
                    source.cancel()
                }
            }
        }
        source.resume()
    }

    /// The lines read from `fd`, split as `LineSplitter` does; the stream finishes at end of
    /// file or on a read error. `label` and `owner` are as for `read(_:label:keeping:_:finished:)`.
    public static func lines(_ fd: Int32, label: String, keeping owner: (any Sendable)? = nil) -> AsyncStream<String> {
        let (lines, cont) = AsyncStream<String>.makeStream(bufferingPolicy: .unbounded)
        let splitter = LineSplitter(cont)
        read(fd, label: label, keeping: owner) { [splitter] chunk in
            splitter.consume(chunk)
        } finished: { [splitter] in
            splitter.finish()
        }
        return lines
    }
}
