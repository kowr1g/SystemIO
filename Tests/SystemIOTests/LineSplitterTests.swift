import SystemIO
import Foundation
import Testing

@Suite struct LineSplitterTests {
    private func split(_ chunks: [[UInt8]]) async -> [String] {
        let (lines, cont) = AsyncStream<String>.makeStream()
        let splitter = LineSplitter(cont)
        for c in chunks {
            splitter.consume(Data(c))
        }
        splitter.finish()
        var out: [String] = []
        for await l in lines {
            out.append(l)
        }
        return out
    }

    @Test func linesSplitAcrossChunksAreJoined() async {
        let bytes = Array("héllo\nwörld\n".utf8)
        // One byte at a time: splits the two-byte "é" and "ö" too.
        #expect(await split(bytes.map { [$0] }) == ["héllo", "wörld"])
    }

    @Test func emptyLinesAreSkippedAndCarriageReturnsKept() async {
        #expect(await split([Array("a\n\n\nb\r\n".utf8)]) == ["a", "b\r"])
    }

    @Test func severalLinesInOneChunkFinishTheLineUnderWay() async {
        let chunks = ["a", "b\nc\nd", "e\n"].map { text in
            Array(text.utf8)
        }
        #expect(await split(chunks) == ["ab", "c", "de"])
    }

    /// Time grows with the length of a line, not its square: searching the whole line again for
    /// each chunk would take minutes here.
    @Test(.timeLimit(.minutes(1))) func aLongLineInManyChunksIsJoinedQuickly() async {
        let chunk = [UInt8](repeating: 0x61, count: 16384)
        let lines = await split(Array(repeating: chunk, count: 2048) + [[0x0A]])
        #expect(lines.map { $0.utf8.count } == [16384 * 2048])
    }

    @Test func anUnterminatedLastLineIsYieldedAtTheEnd() async {
        #expect(await split([Array("a\nrest".utf8)]) == ["a", "rest"])
        #expect(await split([]) == [])
    }
}
