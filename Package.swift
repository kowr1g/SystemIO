// swift-tools-version: 6.0
import PackageDescription

let package = Package(
    name: "SystemIO",
    platforms: [.macOS(.v15), .iOS(.v18)],
    products: [
        /// Descriptors, file lease, file watcher, Unix socket: macOS and iOS.
        .library(name: "SystemIO", targets: ["SystemIO"]),
        /// Child processes and process records: macOS only (empty on iOS).
        .library(name: "SystemIOProcess", targets: ["SystemIOProcess"]),
    ],
    dependencies: [
        .package(url: "https://github.com/kowr1g/ConcurrencyPrimitives.git", from: "1.0.0"),
    ],
    targets: [
        .target(name: "SystemIO"),
        .target(name: "SystemIOProcess", dependencies: ["SystemIO", "ConcurrencyPrimitives"]),
        // The tests await a `OneShot`; the SystemIO target itself doesn't use ConcurrencyPrimitives.
        .testTarget(name: "SystemIOTests", dependencies: ["SystemIO", "ConcurrencyPrimitives"]),
        .testTarget(name: "SystemIOProcessTests", dependencies: ["SystemIOProcess", "ConcurrencyPrimitives"]),
    ],
    swiftLanguageModes: [.v6]
)
