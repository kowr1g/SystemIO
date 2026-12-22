import SystemIO
import ConcurrencyPrimitives
import Foundation
import Testing

@Suite struct DescriptorReaderTests {
    /// Readers are independent: one descriptor that never gets data doesn't hold up another.
    @Test func aSilentDescriptorDoesNotStarveAnother() async throws {
        let silent = Pipe()
        let talking = Pipe()
        DescriptorReader.read(
            silent.fileHandleForReading.fileDescriptor, label: "test.silent", keeping: silent.fileHandleForReading
        ) { _ in
            // The silent pipe never delivers.
        } finished: {}
        let lines = DescriptorReader.lines(talking.fileHandleForReading.fileDescriptor, label: "test.talking",
                                           keeping: talking.fileHandleForReading)
        let got = OneShot<[String]>()
        let reader = Task { [lines, got] in
            var seen: [String] = []
            for await l in lines {
                seen.append(l)
            }
            got.fire(seen)
        }
        talking.fileHandleForWriting.write(Data("one\n".utf8))
        try await Task.sleep(for: .milliseconds(50))
        talking.fileHandleForWriting.write(Data("two\u{2028}still two\n".utf8))
        // EOF ends the lines.
        try talking.fileHandleForWriting.close()
        #expect(try await got.wait(timeout: .seconds(5)) == ["one", "two\u{2028}still two"])
        reader.cancel()
        try silent.fileHandleForWriting.close()
    }
}
