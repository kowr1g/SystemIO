import Foundation
import Synchronization

/// Calls back when any of a set of files changes on disk: written, extended, truncated,
/// deleted, renamed, or created, or its attributes (such as permissions) changed.
///
/// Uses kqueue vnode events, without polling. A watched file that is replaced (renamed over,
/// or deleted and created again) keeps being watched, and so does one that doesn't exist yet
/// when watching starts: its directory is watched until it appears. A file whose directory
/// doesn't exist isn't watched.
///
/// Notifications don't say which file changed or how, and several changes in quick
/// succession may come as one: treat each as "look again". Watching stops on `stop()`, or
/// when the watcher is released; the descriptors it opens are closed then.
public final class FileWatcher: Sendable {
    private struct State {
        var onChange: (@Sendable () -> Void)?
        var files: [String: any DispatchSourceFileSystemObject] = [:]
        /// The directories of watched files that don't exist, keyed by directory path.
        var directories: [String: any DispatchSourceFileSystemObject] = [:]
        var missing: Set<String> = []
        var stopped = false
    }

    private let paths: [String]
    private let state = Mutex(State())
    /// Serial target for the vnode sources: kqueue has no async API.
    private let queue: DispatchQueue

    /// A watcher for `files`; nothing is watched until `start(onChange:)`. `label` names
    /// the private dispatch queue the notifications run on (it shows in debuggers and crash
    /// reports).
    public init(_ files: [URL], label: String = "SystemIO.FileWatcher") {
        paths = files.map { file in
            file.path(percentEncoded: false)
        }
        queue = DispatchQueue(label: label)
    }

    deinit {
        stop()
    }

    /// Starts watching. `onChange` runs on the watcher's private queue, one call at a time,
    /// after each change. Changes made after this returns are reported. Call it once.
    public func start(onChange: @escaping @Sendable () -> Void) {
        state.withLock { s in
            s.onChange = onChange
        }
        for path in paths {
            arm(path)
        }
    }

    /// Stops watching: `onChange` isn't called after the notification in progress, if any.
    /// Calling it again does nothing.
    public func stop() {
        let sources = state.withLock { s in
            let sources = Array(s.files.values) + Array(s.directories.values)
            s.files = [:]
            s.directories = [:]
            s.missing = []
            s.onChange = nil
            s.stopped = true
            return sources
        }
        for source in sources {
            source.cancel()
        }
    }

    private func notify() {
        let onChange = state.withLock { $0.onChange }
        onChange?()
    }

    /// The directory that holds the file at `path`.
    private static func directory(of path: String) -> String {
        URL(filePath: path)
            .deletingLastPathComponent()
            .path(percentEncoded: false)
    }

    /// Watches the file at `path` if it exists, or its directory until it does. Returns
    /// whether the file itself is now watched.
    @discardableResult
    private func arm(_ path: String) -> Bool {
        let fd = open(path, O_EVTONLY | O_CLOEXEC)
        guard fd >= 0 else {
            watchForCreation(of: path)
            return false
        }
        // `.attrib`: truncating a file shows only as an attribute change.
        let source = DispatchSource.makeFileSystemObjectSource(
            fileDescriptor: fd, eventMask: [.write, .extend, .attrib, .delete, .rename], queue: queue)
        source.setEventHandler { [weak self, weak source, path] in
            guard let self, let source else {
                return
            }
            if !source.data.isDisjoint(with: [.delete, .rename]) {
                // Replaced: watch what's there now.
                source.cancel()
                self.arm(path)
            }
            self.notify()
        }
        source.setCancelHandler { [fd] in
            close(fd)
        }
        let installed = state.withLock { s in
            guard !s.stopped else {
                return false
            }
            s.files[path]?.cancel()
            s.files[path] = source
            s.missing.remove(path)
            return true
        }
        source.resume()
        if !installed {
            source.cancel()
        }
        return installed
    }

    /// Watches the directory of `path` (a missing file) for entries being added.
    private func watchForCreation(of path: String) {
        let directory = Self.directory(of: path)
        let watched = state.withLock { s in
            guard !s.stopped else {
                return true
            }
            s.missing.insert(path)
            return s.directories[directory] != nil
        }
        guard !watched else {
            return
        }
        let fd = open(directory, O_EVTONLY | O_CLOEXEC)
        guard fd >= 0 else {
            // No directory: the file isn't watched.
            return
        }
        let source = DispatchSource.makeFileSystemObjectSource(
            fileDescriptor: fd, eventMask: [.write], queue: queue)
        source.setEventHandler { [weak self, directory] in
            self?.directoryChanged(directory)
        }
        source.setCancelHandler { [fd] in
            close(fd)
        }
        let installed = state.withLock { s in
            guard !s.stopped, s.directories[directory] == nil else {
                return false
            }
            s.directories[directory] = source
            return true
        }
        source.resume()
        guard installed else {
            source.cancel()
            return
        }
        // The file may have been created between the failed open and now.
        queue.async { [weak self, directory] in
            self?.directoryChanged(directory)
        }
    }

    /// Something in `directory` changed: watch the missing files that have appeared there.
    private func directoryChanged(_ directory: String) {
        let waiting = state.withLock { s in
            s.missing.filter { path in
                Self.directory(of: path) == directory
            }
        }
        var appeared = false
        for path in waiting.sorted() where arm(path) {
            appeared = true
        }
        let idle: (any DispatchSourceFileSystemObject)? = state.withLock { s in
            let stillMissing = s.missing.contains { path in
                Self.directory(of: path) == directory
            }
            if stillMissing {
                return nil
            }
            return s.directories.removeValue(forKey: directory)
        }
        idle?.cancel()
        if appeared {
            notify()
        }
    }
}
