//
//  KeyValueStore.swift
//  Pods-CoreDataExample
//
//  Created by Manuel Entrena on 25/04/2019.
//

import Foundation
import Darwin
import RealmSwiftGaps

private let bigSyncInterruptedOperationAttemptLimit = 8

/// Retries only operations that failed because a syscall was interrupted
/// before completion. Foundation commonly wraps `EINTR` in a Cocoa error, so
/// inspect the underlying-error chain rather than only the outer domain.
/// Other failures remain fail-closed and are returned immediately.
internal func bigSyncRetryingInterruptedOperation<T>(
    _ operation: () throws -> T
) throws -> T {
    for attempt in 1 ... bigSyncInterruptedOperationAttemptLimit {
        do {
            return try operation()
        } catch {
            guard attempt < bigSyncInterruptedOperationAttemptLimit,
                  bigSyncErrorWasInterrupted(error) else {
                throw error
            }
        }
    }
    preconditionFailure("Interrupted-operation retry loop exhausted unexpectedly")
}

private func bigSyncErrorWasInterrupted(_ error: Error) -> Bool {
    var candidate: NSError? = error as NSError
    for _ in 0 ..< 8 {
        guard let current = candidate else { return false }
        if current.domain == NSPOSIXErrorDomain,
           current.code == Int(EINTR) {
            return true
        }
        candidate = current.userInfo[NSUnderlyingErrorKey] as? NSError
    }
    return false
}

@discardableResult
internal func bigSyncFlock(
    _ descriptor: Int32,
    _ operation: Int32
) -> Int32 {
    while true {
        let result = flock(descriptor, operation)
        if result == 0 || errno != EINTR {
            return result
        }
    }
}

/// Mobile lock admission must remain interruptible: a suspended peer must not
/// strand a caller past its execution deadline. Desktop clients without a host
/// policy retain their existing blocking coordination behavior.
internal func bigSyncAcquireFileLock(
    _ descriptor: Int32, mode: Int32, execution: RealmWriteExecutionLease?
) throws {
    guard let execution else {
        guard bigSyncFlock(descriptor, mode) == 0 else {
            throw POSIXError(POSIXErrorCode(rawValue: errno) ?? .EIO)
        }
        return
    }
    let deadline = DispatchTime.now() + .milliseconds(250)
    while true {
        try execution.checkpoint()
        if flock(descriptor, mode | LOCK_NB) == 0 { return }
        let code = errno
        guard code == EINTR || code == EWOULDBLOCK || code == EAGAIN else {
            throw POSIXError(POSIXErrorCode(rawValue: code) ?? .EIO)
        }
        // Admission did not enter a mutation. Existing lifecycle retry paths
        // can defer this work without interpreting contention as corrupt data.
        if DispatchTime.now() >= deadline { throw CancellationError() }
        Thread.sleep(forTimeInterval: 0.005)
    }
}

/// Creates every missing path component and durably publishes each directory
/// entry in its parent before returning. A leaf-directory fsync alone cannot
/// prove that a newly-created namespace survives power loss: the entry that
/// names that directory belongs to its parent.
internal func bigSyncCreateDirectoryDurably(
    at directoryURL: URL,
    fileManager: FileManager = .default
) throws {
    let targetURL = directoryURL.standardizedFileURL
    var missingDirectories = [URL]()
    var cursor = targetURL
    var isDirectory: ObjCBool = false

    while !fileManager.fileExists(
        atPath: cursor.path,
        isDirectory: &isDirectory
    ) {
        missingDirectories.append(cursor)
        let parent = cursor.deletingLastPathComponent().standardizedFileURL
        guard parent.path != cursor.path else {
            throw POSIXError(.ENOENT)
        }
        cursor = parent
    }
    guard isDirectory.boolValue else {
        throw CocoaError(.fileWriteFileExists)
    }

    for directory in missingDirectories.reversed() {
        do {
            try fileManager.createDirectory(
                at: directory,
                withIntermediateDirectories: false
            )
        } catch {
            var racedDirectory: ObjCBool = false
            guard fileManager.fileExists(
                atPath: directory.path,
                isDirectory: &racedDirectory
            ), racedDirectory.boolValue else {
                throw error
            }
        }
        try bigSyncSynchronizeDirectory(
            at: directory.deletingLastPathComponent()
        )
    }
}

internal func bigSyncSynchronizeDirectory(at directoryURL: URL) throws {
    let descriptor = Darwin.open(directoryURL.path, O_RDONLY | O_DIRECTORY)
    guard descriptor >= 0 else {
        throw POSIXError(POSIXErrorCode(rawValue: errno) ?? .EIO)
    }
    defer { Darwin.close(descriptor) }
    guard Darwin.fsync(descriptor) == 0 else {
        throw POSIXError(POSIXErrorCode(rawValue: errno) ?? .EIO)
    }
}


/// Interface for persisting and loading values.
@objc public protocol KeyValueStore {
    
    
    /// Returns the object associated with the specified key.
    /// - Parameter defaultName: A key in the current store.
    func object(forKey defaultName: String) -> Any?
    
    /// Returns the Boolean value associated with the specified key.
    /// - Parameter defaultName: A key in the current store.
    func bool(forKey defaultName: String) -> Bool
    
    /// Sets the value of the specified key.
    /// - Parameters:
    ///   - value: The object to store in the store.
    ///   - defaultName: The key with which to associate the value.
    func set(value: Any?, forKey defaultName: String)
    
    /// Sets the value of the specified key to the specified Boolean value.
    /// - Parameters:
    ///   - boolValue: The Boolean value to store.
    ///   - defaultName: The key with which to associate the value.
    func set(boolValue: Bool, forKey defaultName: String)
    
    /// Removes the value of the specified default key.
    /// - Parameter defaultName: The key whose value you want to remove.
    func removeObject(forKey defaultName: String)

    /// Flushes pending mutations to durable storage.
    ///
    /// CloudKit lifecycle/reset envelopes use this as a crash-consistency
    /// boundary before clearing cursors or tracking state. Custom stores that
    /// don't implement it fail closed for those operations rather than
    /// claiming that an in-memory read-back is durable.
    @objc optional func synchronize() -> Bool
}

/// A `KeyValueStore` whose reads and mutations have an explicit durable error
/// boundary. BigSyncKit's production store implements this protocol so a
/// corrupt plist or failed atomic replacement can never be mistaken for an
/// empty namespace or a committed cursor.
public protocol DurableKeyValueStore: KeyValueStore {
    /// Opens and durably rewrites the current property-list snapshot. This is
    /// used during production construction to prove that the namespace is
    /// readable and writable before a Realm provider or synchronizer exists.
    func prepareForUse() throws

    /// Reloads the current snapshot and throws if storage is unreadable or if
    /// a prior mutation has not been durably committed.
    func validateDurability() throws

    func durableObject(forKey defaultName: String) throws -> Any?
    func setDurably(value: Any?, forKey defaultName: String) throws
    func removeDurably(forKey defaultName: String) throws
}

public enum DurableKeyValueStoreError: Error, LocalizedError {
    case unavailable
    case mutationNotDurable

    public var errorDescription: String? {
        switch self {
        case .unavailable:
            return "The durable key-value store is unavailable."
        case .mutationNotDurable:
            return "The durable key-value mutation could not be committed."
        }
    }
}

extension KeyValueStore {
    internal func bigSyncValidateDurability() throws {
        if let durableStore = self as? any DurableKeyValueStore {
            try durableStore.validateDurability()
            return
        }
        guard synchronize?() == true else {
            throw DurableKeyValueStoreError.unavailable
        }
    }

    internal func bigSyncDurableObject(forKey key: String) throws -> Any? {
        if let durableStore = self as? any DurableKeyValueStore {
            return try durableStore.durableObject(forKey: key)
        }
        try bigSyncValidateDurability()
        return object(forKey: key)
    }

    /// Only for a cursor that can replay its old page or a retry deadline
    /// retained in memory. The caller still receives every write error.
    internal func bigSyncSetReplayableState(_ value: Any?, forKey key: String) throws {
        if let fileStore = self as? FileKeyValueStore {
            try fileStore.setDurably(value: value, forKey: key, replayable: true)
        } else if let value {
            try bigSyncSetDurably(value: value, forKey: key)
        } else {
            try bigSyncRemoveDurably(forKey: key)
        }
    }

    internal func bigSyncSetDurably(value: Any?, forKey key: String) throws {
        if let durableStore = self as? any DurableKeyValueStore {
            try durableStore.setDurably(value: value, forKey: key)
            return
        }
        set(value: value, forKey: key)
        try bigSyncValidateDurability()
        guard Self.bigSyncPropertyListsEqual(object(forKey: key), value) else {
            throw DurableKeyValueStoreError.mutationNotDurable
        }
    }

    internal func bigSyncRemoveDurably(forKey key: String) throws {
        if let durableStore = self as? any DurableKeyValueStore {
            try durableStore.removeDurably(forKey: key)
            return
        }
        removeObject(forKey: key)
        try bigSyncValidateDurability()
        guard object(forKey: key) == nil else {
            throw DurableKeyValueStoreError.mutationNotDurable
        }
    }

    private static func bigSyncPropertyListsEqual(_ lhs: Any?, _ rhs: Any?) -> Bool {
        switch (lhs, rhs) {
        case (nil, nil):
            return true
        case let (lhs?, rhs?):
            return (lhs as? NSObject)?.isEqual(rhs) == true
        default:
            return false
        }
    }
}


/// Implementation of `KeyValueStore` using `UserDefaults`
@objc public class UserDefaultsAdapter: NSObject, KeyValueStore {
    
    
    /// `UserDefaults` used internally by this adapter.
    @objc public let userDefaults: UserDefaults
    
    /// Creates a new `UserDefaultsAdapter` with the given default.
    /// - Parameter userDefaults: `UserDefaults` instance.
    @objc public init(userDefaults: UserDefaults) {
        self.userDefaults = userDefaults
    }
    
    /// Returns the object associated with the specified key.
    /// - Parameter defaultName: A key in the current store.
    @objc public func object(forKey defaultName: String) -> Any? {
        return userDefaults.object(forKey: defaultName)
    }
    
    /// Returns the Boolean value associated with the specified key.
    /// - Parameter defaultName: A key in the current store.
    @objc public func bool(forKey defaultName: String) -> Bool {
        return userDefaults.bool(forKey: defaultName)
    }
    
    /// Sets the value of the specified key.
    /// - Parameters:
    ///   - value: The object to store in the store.
    ///   - defaultName: The key with which to associate the value.
    @objc public func set(value: Any?, forKey defaultName: String) {
        userDefaults.set(value, forKey: defaultName)
    }
    
    /// Sets the value of the specified key to the specified Boolean value.
    /// - Parameters:
    ///   - boolValue: The Boolean value to store.
    ///   - defaultName: The key with which to associate the value.
    @objc public func set(boolValue: Bool, forKey defaultName: String) {
        userDefaults.set(boolValue, forKey: defaultName)
    }
    
    /// Removes the value of the specified default key.
    /// - Parameter defaultName: The key whose value you want to remove.
    @objc public func removeObject(forKey defaultName: String) {
        userDefaults.removeObject(forKey: defaultName)
    }

    @objc public func synchronize() -> Bool {
        userDefaults.synchronize()
    }
}

/// A synchronous, file-backed `KeyValueStore` for an isolated synchronizer
/// client. Values are kept in a property-list file at the caller-supplied URL;
/// every mutation replaces that file atomically by default.
///
/// This store is thread-safe for callers sharing an instance. It is intended
/// for one client namespace; separate instances must use separate file URLs.
@objc public final class FileKeyValueStore: NSObject, KeyValueStore, DurableKeyValueStore {
    public let fileURL: URL
    public let writesAtomically: Bool

    private let lock = NSLock()
    /// The most recent durable-state error.  The `KeyValueStore` Objective-C
    /// surface predates throwing mutations, so callers that need an immediate
    /// error can inspect this in addition to the false returned by
    /// `synchronize()`.  We intentionally retain an unreadable-file error:
    /// treating corrupt existing state as an empty dictionary could cause a
    /// synchronizer to create fresh cursors over an old namespace.
    @objc public var lastPersistenceError: NSError? {
        lock.withLock { _lastPersistenceError }
    }
    private var _lastPersistenceError: NSError?
    private var uncommittedFailedKeys = Set<String>()
    private var hasGeneralUncommittedFailure = false
    private var hasUncommittedMutationFailure: Bool {
        !uncommittedFailedKeys.isEmpty || hasGeneralUncommittedFailure
    }

    private let lockFileURL: URL
    private let beforeAtomicReplace: (() throws -> Void)?
    /// Reuse the namespace lock descriptor instead of reopening the same file
    /// for every durable read. We still verify the path's device/inode after
    /// acquiring the lock, so an external lock-file replacement cannot split
    /// cooperating stores across two lock domains.
    private var lockFileDescriptor: Int32 = -1
    private var lockFileDevice: dev_t?
    private var lockFileInode: ino_t?
    private var currentExecution: RealmWriteExecutionLease?

    struct FileStatFingerprint: Equatable {
        let device: dev_t
        let inode: ino_t
        let size: off_t
        let mtimeSec: Int
        let mtimeNsec: Int
        let ctimeSec: Int
        let ctimeNsec: Int
    }
    private var cachedStorageFingerprint: FileStatFingerprint?
    private var cachedStorage: [String: Any]?

    private final class UnreadableValue: NSObject {
        static let shared = UnreadableValue()
    }

    private enum LoadedStorage {
        case missing
        case value([String: Any])
        case unreadable(NSError)
    }

    @objc public init(fileURL: URL, writesAtomically: Bool = true) {
        self.fileURL = fileURL.standardizedFileURL
        self.writesAtomically = writesAtomically
        beforeAtomicReplace = nil
        lockFileURL = fileURL.standardizedFileURL
            .appendingPathExtension("lock")
        super.init()
        lock.withLock {
            _ = reloadStorage(lockMode: LOCK_SH)
        }
    }

    deinit {
        if lockFileDescriptor >= 0 {
            Darwin.close(lockFileDescriptor)
        }
    }

    /// Fault-injection seam for behavioral tests of the atomic commit
    /// boundary. Production always uses the public initializer above.
    internal init(
        fileURL: URL,
        writesAtomically: Bool = true,
        beforeAtomicReplace: @escaping () throws -> Void
    ) {
        self.fileURL = fileURL.standardizedFileURL
        self.writesAtomically = writesAtomically
        self.beforeAtomicReplace = beforeAtomicReplace
        lockFileURL = fileURL.standardizedFileURL
            .appendingPathExtension("lock")
        super.init()
        lock.withLock {
            _ = reloadStorage(lockMode: LOCK_SH)
        }
    }

    @objc public func object(forKey defaultName: String) -> Any? {
        lock.withLock {
            guard let storage = reloadStorage(lockMode: LOCK_SH) else {
                // Deliberately non-nil. A malformed, nonempty plist must not
                // be indistinguishable from a newly-created empty store.
                return UnreadableValue.shared
            }
            return storage[defaultName]
        }
    }

    @objc public func bool(forKey defaultName: String) -> Bool {
        lock.withLock {
            guard let storage = reloadStorage(lockMode: LOCK_SH) else {
                return false
            }
            return storage[defaultName] as? Bool ?? false
        }
    }

    @objc public func set(value: Any?, forKey defaultName: String) {
        lock.withLock {
            withFileLock(mode: LOCK_EX, mutatedKey: defaultName) {
                guard var updatedStorage = reloadStorageLocked() else { return }
                guard !hasUncommittedMutationFailure else { return }
                if let value {
                    updatedStorage[defaultName] = value
                } else {
                    updatedStorage.removeValue(forKey: defaultName)
                }
                persist(updatedStorage, mutatedKey: defaultName)
            }
        }
    }

    @objc public func set(boolValue: Bool, forKey defaultName: String) {
        set(value: boolValue, forKey: defaultName)
    }

    @objc public func removeObject(forKey defaultName: String) {
        set(value: nil, forKey: defaultName)
    }

    @objc public func synchronize() -> Bool {
        lock.withLock {
            guard reloadStorage(lockMode: LOCK_SH) != nil else { return false }
            return _lastPersistenceError == nil
        }
    }

    public func prepareForUse() throws {
        try lock.withLock {
            try withFileLockThrowing(mode: LOCK_EX) {
                let storage = try reloadStorageLockedThrowing()
                if hasUncommittedMutationFailure {
                    throw _lastPersistenceError
                        ?? DurableKeyValueStoreError.mutationNotDurable
                }
                try persistThrowing(storage)
            }
        }
    }

    public func validateDurability() throws {
        try lock.withLock {
            try withFileLockThrowing(mode: LOCK_SH) {
                _ = try reloadStorageLockedThrowing()
                if hasUncommittedMutationFailure {
                    throw _lastPersistenceError
                        ?? DurableKeyValueStoreError.mutationNotDurable
                }
            }
        }
    }

    public func durableObject(forKey defaultName: String) throws -> Any? {
        try lock.withLock {
            try withFileLockThrowing(mode: LOCK_SH) {
                let storage = try reloadStorageLockedThrowing()
                if hasUncommittedMutationFailure {
                    throw _lastPersistenceError
                        ?? DurableKeyValueStoreError.mutationNotDurable
                }
                return storage[defaultName]
            }
        }
    }

    /// Initialize only the additive local publication epoch under the same
    /// exclusive read/modify/write turn. A second process must not overwrite a
    /// newer port while upgrading an existing v1 binding without an epoch.
    func prepareReplicaPublicationEpoch(forKey key: String) throws -> Bool {
        guard !BigSyncReplicaPublicationReadScope.isActive else {
            throw BigSyncReplicaPublicationError.reentrantPublication
        }
        return try lock.withLock {
            do {
                return try withFileLockThrowing(mode: LOCK_EX) {
                    var snapshot = try reloadStorageLockedThrowing()
                    guard !hasUncommittedMutationFailure else {
                        throw _lastPersistenceError ?? DurableKeyValueStoreError.mutationNotDurable
                    }
                    guard let raw = snapshot[key] as? [String: Any] else {
                        throw BigSyncReplicaBindingError.corrupt
                    }
                    _ = try BigSyncReplicaBindingStateStore.decode(raw)
                    guard try BigSyncReplicaBindingStateStore.publicationEpoch(from: raw) == nil else { return false }
                    var upgraded = raw
                    upgraded["publicationEpoch"] = UUID().uuidString
                    snapshot[key] = upgraded
                    try persistThrowing(snapshot, mutatedKey: key)
                    return true
                }
            } catch is CancellationError {
                // Denied admission is retryable. persistThrowing records any
                // failure after publication began before control returns here.
                throw CancellationError()
            } catch {
                _lastPersistenceError = error as NSError
                throw error
            }
        }
    }

    /// Internal identity-owner frontier. The existing namespace file guard stays
    /// held through the caller's bounded publication, excluding every peer's
    /// durable binding write. The callback must not reenter this store.
    func withDurableSnapshot<Value>(_ body: ([String: Any]) throws -> Value) throws -> Value {
        try withDurableSnapshot { snapshot, _ in try body(snapshot) }
    }

    func withDurableSnapshot<Value>(
        _ body: ([String: Any], FileStatFingerprint?) throws -> Value
    ) throws -> Value {
        try lock.withLock {
            try withFileLockThrowing(mode: LOCK_SH) {
                let snapshot = try reloadStorageLockedThrowing()
                guard !hasUncommittedMutationFailure else {
                    throw _lastPersistenceError ?? DurableKeyValueStoreError.mutationNotDurable
                }
                return try body(snapshot, cachedStorageFingerprint)
            }
        }
    }

    public func setDurably(value: Any?, forKey defaultName: String) throws {
        try setDurably(value: value, forKey: defaultName, replayable: false)
    }

    fileprivate func setDurably(value: Any?, forKey defaultName: String, replayable: Bool) throws {
        try lock.withLock {
            do {
                try withFileLockThrowing(mode: LOCK_EX) {
                    var storage = try reloadStorageLockedThrowing()
                    if let value {
                        storage[defaultName] = value
                    } else {
                        storage.removeValue(forKey: defaultName)
                    }
                    try persistThrowing(storage, mutatedKey: defaultName, replayable: replayable)
                }
            } catch is CancellationError {
                // Denied admission is retryable. persistThrowing records any
                // failure after publication began before control returns here.
                throw CancellationError()
            } catch {
                // A throwing caller observes this failure immediately, while
                // the retained mutation error also prevents a later terminal
                // sync boundary from silently succeeding after a plain read.
                // persistThrowing latches publication failures. An admission
                // failure happened before publication and remains retryable.
                _lastPersistenceError = error as NSError
                throw error
            }
        }
    }

    public func removeDurably(forKey defaultName: String) throws {
        try setDurably(value: nil, forKey: defaultName)
    }

    /// Acquires an advisory lock shared by all `FileKeyValueStore` instances
    /// targeting this namespace. Mutations reload only after gaining an
    /// exclusive lock, eliminating stale read/modify/write lost updates.
    private func reloadStorage(lockMode: Int32) -> [String: Any]? {
        var storage: [String: Any]?
        guard withFileLock(mode: lockMode, {
            storage = reloadStorageLocked()
        }) else { return nil }
        return storage
    }

    @discardableResult
    private func withFileLock(mode: Int32, mutatedKey: String? = nil, _ body: () -> Void) -> Bool {
        do {
            try withFileLockThrowing(mode: mode, body)
            return true
        } catch {
            // Classify cancellation before bridging to NSError.
            if let mutatedKey, !(error is CancellationError) {
                uncommittedFailedKeys.insert(mutatedKey)
            }
            _lastPersistenceError = error as NSError
            return false
        }
    }

    private func withFileLockThrowing<T>(
        mode: Int32,
        _ body: () throws -> T
    ) throws -> T {
        let execution = try RealmWriteExecutionProtection.acquireSynchronousLease()
        defer { execution?.release() }
        try execution?.checkpoint()
        currentExecution = execution
        defer { currentExecution = nil }
        // A lock file is never intentionally replaced, but validate the path
        // after flock so external cleanup/recreation cannot leave this store
        // locking an unlinked inode while a peer locks the replacement.
        for _ in 0 ..< 3 {
            let descriptor = try preparedLockFileDescriptor()
            try bigSyncAcquireFileLock(descriptor, mode: mode, execution: execution)
            // Install settlement before any throwing interruption check.
            var ownsLock = true
            defer { if ownsLock { _ = bigSyncFlock(descriptor, LOCK_UN) } }
            try execution?.checkpoint()
            guard lockFileIdentityMatchesPath() else {
                _ = bigSyncFlock(descriptor, LOCK_UN)
                ownsLock = false
                closePreparedLockFileDescriptor()
                continue
            }
            let result = try body()
            if mode == LOCK_SH { try execution?.checkpoint() }
            return result
        }
        throw POSIXError(.EBUSY)
    }

    private func preparedLockFileDescriptor() throws -> Int32 {
        if lockFileDescriptor >= 0,
           lockFileDevice != nil,
           lockFileInode != nil {
            return lockFileDescriptor
        }
        try bigSyncCreateDirectoryDurably(
            at: fileURL.deletingLastPathComponent()
        )
        let descriptor = Darwin.open(
            lockFileURL.path,
            O_CREAT | O_RDWR,
            S_IRUSR | S_IWUSR
        )
        guard descriptor >= 0 else {
            throw POSIXError(POSIXErrorCode(rawValue: errno) ?? .EIO)
        }
        do {
            try markExcludedFromBackup(lockFileURL)
            var fileInformation = stat()
            guard Darwin.fstat(descriptor, &fileInformation) == 0 else {
                throw POSIXError(
                    POSIXErrorCode(rawValue: errno) ?? .EIO
                )
            }
            lockFileDescriptor = descriptor
            lockFileDevice = fileInformation.st_dev
            lockFileInode = fileInformation.st_ino
            return descriptor
        } catch {
            Darwin.close(descriptor)
            throw error
        }
    }

    private func lockFileIdentityMatchesPath() -> Bool {
        guard let lockFileDevice, let lockFileInode else { return false }
        var pathInformation = stat()
        guard Darwin.lstat(lockFileURL.path, &pathInformation) == 0 else {
            return false
        }
        return pathInformation.st_dev == lockFileDevice
            && pathInformation.st_ino == lockFileInode
    }

    private func closePreparedLockFileDescriptor() {
        if lockFileDescriptor >= 0 {
            Darwin.close(lockFileDescriptor)
        }
        lockFileDescriptor = -1
        lockFileDevice = nil
        lockFileInode = nil
    }

    private func currentStatFingerprint() -> FileStatFingerprint? {
        var info = stat()
        guard Darwin.lstat(fileURL.path, &info) == 0,
              (info.st_mode & S_IFMT) != S_IFLNK else {
            return nil
        }
        return FileStatFingerprint(
            device: info.st_dev,
            inode: info.st_ino,
            size: info.st_size,
            mtimeSec: info.st_mtimespec.tv_sec,
            mtimeNsec: info.st_mtimespec.tv_nsec,
            ctimeSec: info.st_ctimespec.tv_sec,
            ctimeNsec: info.st_ctimespec.tv_nsec
        )
    }

    private func reloadStorageLocked() -> [String: Any]? {
        try? reloadStorageLockedThrowing()
    }

    private func reloadStorageLockedThrowing() throws -> [String: Any] {
        let fingerprintBeforeRead = writesAtomically ? currentStatFingerprint() : nil
        if let fingerprintBeforeRead, fingerprintBeforeRead == cachedStorageFingerprint, let cachedStorage {
            if !hasUncommittedMutationFailure { _lastPersistenceError = nil }
            return cachedStorage
        }
        switch Self.loadStorage(from: fileURL) {
        case .missing:
            cachedStorageFingerprint = nil
            cachedStorage = nil
            if !hasUncommittedMutationFailure { _lastPersistenceError = nil }
            return [:]
        case let .value(storage):
            if writesAtomically,
               let fingerprintBeforeRead,
               let fingerprintAfterRead = currentStatFingerprint(),
               fingerprintBeforeRead == fingerprintAfterRead {
                cachedStorageFingerprint = fingerprintAfterRead
                cachedStorage = storage
            } else {
                cachedStorageFingerprint = nil
                cachedStorage = nil
            }
            if !hasUncommittedMutationFailure { _lastPersistenceError = nil }
            return storage
        case let .unreadable(error):
            cachedStorageFingerprint = nil
            cachedStorage = nil
            _lastPersistenceError = error
            throw error
        }
    }

    private func persist(_ updatedStorage: [String: Any], mutatedKey: String? = nil) {
        do {
            try persistThrowing(updatedStorage, mutatedKey: mutatedKey)
        } catch {
            if !(error is CancellationError) {
                if let mutatedKey {
                    uncommittedFailedKeys.insert(mutatedKey)
                } else {
                    hasGeneralUncommittedFailure = true
                }
            }
            _lastPersistenceError = error as NSError
        }
    }

    private func persistThrowing(
        _ updatedStorage: [String: Any], mutatedKey: String? = nil, replayable: Bool = false
    ) throws {
        try currentExecution?.checkpoint()
        guard PropertyListSerialization.propertyList(updatedStorage, isValidFor: .binary) else {
            if let mutatedKey {
                uncommittedFailedKeys.insert(mutatedKey)
            } else {
                hasGeneralUncommittedFailure = true
            }
            let error = NSError(
                domain: "FileKeyValueStore",
                code: 1,
                userInfo: [NSLocalizedDescriptionKey: "FileKeyValueStore accepts property-list values only"]
            )
            _lastPersistenceError = error
            throw error
        }
        cachedStorageFingerprint = nil
        cachedStorage = nil
        var publicationStarted = false
        do {
            let data = try PropertyListSerialization.data(
                fromPropertyList: updatedStorage,
                format: .binary,
                options: 0
            )
            if writesAtomically {
                let temporaryURL = fileURL.deletingLastPathComponent()
                    .appendingPathComponent(".\(fileURL.lastPathComponent).\(UUID().uuidString).tmp")
                var shouldRemoveTemporaryFile = true
                defer {
                    if shouldRemoveTemporaryFile,
                       FileManager.default.fileExists(atPath: temporaryURL.path) {
                        try? FileManager.default.removeItem(at: temporaryURL)
                    }
                }
                try bigSyncRetryingInterruptedOperation {
                    try data.write(to: temporaryURL)
                }
                try bigSyncRetryingInterruptedOperation {
                    try markExcludedFromBackup(temporaryURL)
                }
                let handle = try FileHandle(forWritingTo: temporaryURL)
                try bigSyncRetryingInterruptedOperation {
                    try handle.synchronize()
                }
                try handle.close()
                try beforeAtomicReplace?()
                try currentExecution?.checkpoint()
                guard Darwin.rename(temporaryURL.path, fileURL.path) == 0 else {
                    throw POSIXError(POSIXErrorCode(rawValue: errno) ?? .EIO)
                }
                publicationStarted = true
                shouldRemoveTemporaryFile = false
            } else {
                try currentExecution?.checkpoint()
                publicationStarted = true
                try bigSyncRetryingInterruptedOperation {
                    try data.write(to: fileURL)
                }
                let handle = try FileHandle(forWritingTo: fileURL)
                try bigSyncRetryingInterruptedOperation {
                    try handle.synchronize()
                }
                try handle.close()
            }
            try synchronizeDirectory()
            let fingerprintBeforeVerify = writesAtomically ? currentStatFingerprint() : nil
            guard case let .value(persisted) = Self.loadStorage(from: fileURL),
                  NSDictionary(dictionary: persisted).isEqual(to: updatedStorage) else {
                throw NSError(
                    domain: "FileKeyValueStore",
                    code: 2,
                    userInfo: [NSLocalizedDescriptionKey: "FileKeyValueStore could not verify its persisted plist"]
                )
            }
            if let mutatedKey {
                uncommittedFailedKeys.remove(mutatedKey)
            } else {
                hasGeneralUncommittedFailure = false
            }
            if !hasUncommittedMutationFailure {
                _lastPersistenceError = nil
            }
            if writesAtomically,
               let fingerprintBeforeVerify,
               let fingerprintAfterVerify = currentStatFingerprint(),
               fingerprintBeforeVerify == fingerprintAfterVerify {
                cachedStorageFingerprint = fingerprintAfterVerify
                cachedStorage = persisted
            }
        } catch {
            // A failed temporary write or rename leaves the previous file intact.
            // A replayable operation can retry from it. Once publication starts,
            // even a replayable write has ambiguous durability and must block.
            if publicationStarted || (!replayable && !(error is CancellationError)) {
                if let mutatedKey {
                    uncommittedFailedKeys.insert(mutatedKey)
                } else {
                    hasGeneralUncommittedFailure = true
                }
            }
            _lastPersistenceError = error as NSError
            throw error
        }
    }

    private func markExcludedFromBackup(_ url: URL) throws {
        var mutableURL = url
        var values = URLResourceValues()
        values.isExcludedFromBackup = true
        try mutableURL.setResourceValues(values)
    }

    private func synchronizeDirectory() throws {
        try bigSyncSynchronizeDirectory(
            at: fileURL.deletingLastPathComponent()
        )
    }

    private static func loadStorage(from fileURL: URL) -> LoadedStorage {
        do {
            let data = try bigSyncRetryingInterruptedOperation {
                try Data(contentsOf: fileURL)
            }
            let propertyList = try PropertyListSerialization.propertyList(
                from: data,
                options: [],
                format: nil
            )
            guard let storage = propertyList as? [String: Any] else {
                throw NSError(
                    domain: "FileKeyValueStore",
                    code: 3,
                    userInfo: [NSLocalizedDescriptionKey: "FileKeyValueStore plist root is not a dictionary"]
                )
            }
            return .value(storage)
        } catch let error as CocoaError where
            error.code == .fileReadNoSuchFile || error.code == .fileNoSuchFile {
            return .missing
        } catch {
            return .unreadable(error as NSError)
        }
    }
}
