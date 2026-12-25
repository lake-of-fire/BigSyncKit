//
//  CloudKitSynchronizer.swift
//  Pods
//
//  Created by Manuel Entrena on 05/04/2019.
//

import Foundation
import class OSLog.OSLog
import func OSLog.os_log
#if os(iOS)
import UIKit
#endif
import CloudKit
import CryptoKit
import Logging
import RealmSwiftGaps
import SwiftUtilities

private let bigSyncExecutionDiagnosticLog = OSLog(
    subsystem: "io.manabi.ManabiReader", category: "DurableExecution"
)

/// Owns only execution-lease state, never account or Realm publication state.
/// Expiration signals the exact queued write rather than cancelling whichever
/// synchronization attempt happens to be current when a callback is delivered.
final class BigSyncWriteExecutionState: @unchecked Sendable {
    private let lock = NSLock()
    private var interrupted = false
    private var released = false
    private var interruptionHandler: (@Sendable () -> Void)?
    private var releaseHandler: (@Sendable () -> Void)?

    var lease: RealmWriteExecutionLease {
        RealmWriteExecutionLease(
            checkpoint: { [self] in try checkpoint() },
            installInterruptionHandler: { [self] in installInterruptionHandler($0) },
            release: { [self] in release() }
        )
    }

    func checkpoint() throws {
        let denial = lock.withLock { (interrupted: interrupted, released: released) }
        if denial.interrupted || denial.released {
            os_log(.error, log: bigSyncExecutionDiagnosticLog,
                   "operation=durable-execution.checkpoint interrupted=%{public}@ released=%{public}@ taskIsCancelled=%{public}@",
                   denial.interrupted ? "true" : "false", denial.released ? "true" : "false",
                   Task.isCancelled ? "true" : "false")
            throw CancellationError()
        }
    }

    func interrupt() {
        let handler: (@Sendable () -> Void)? = lock.withLock {
            guard !released else { return nil }
            interrupted = true
            return interruptionHandler
        }
        handler?()
    }

    func installInterruptionHandler(_ handler: @escaping @Sendable () -> Void) {
        let callNow = lock.withLock {
            if interrupted || released { return true }
            interruptionHandler = handler
            return false
        }
        if callNow { handler() }
    }

    func installReleaseHandler(_ handler: @escaping @Sendable () -> Void) {
        let callNow = lock.withLock {
            if released { return true }
            releaseHandler = handler
            return false
        }
        if callNow { handler() }
    }

    func release() {
        let handler: (@Sendable () -> Void)? = lock.withLock {
            guard !released else { return nil }
            released = true
            interruptionHandler = nil
            let handler = releaseHandler
            releaseHandler = nil
            return handler
        }
        handler?()
    }
}

/// A fresh assertion for one durable critical section. Network requests do not
/// retain it, and long-lived observation tasks inherit this acquisition policy
/// rather than an assertion belonging to a retired synchronization attempt.
public enum BigSyncDurableWriteExecution {
#if os(iOS)
    @MainActor private static var hasInstalledApplicationPolicy = false
#endif

    /// Reject storage admission before UIKit supplies a valid application.
    @MainActor
    public static func prepareApplicationPolicy() {
#if os(iOS)
        guard !hasInstalledApplicationPolicy else { return }
        RealmWriteExecutionProtection.installDefaultSynchronousAcquisition {
            throw CancellationError()
        }
#endif
    }
    /// UIApplication's begin/end background-task APIs are explicitly
    /// nonisolated and thread-safe. Capture its singleton on MainActor once;
    /// subsequent acquisition/release must not hop there while a journal's
    /// caller holds an account/database fence.
    #if os(iOS)
    @MainActor
    public static func installApplicationPolicy(application: UIApplication) {
        hasInstalledApplicationPolicy = true
        RealmWriteExecutionProtection.installDefaultSynchronousAcquisition {
            try makeLease(application: application)
        }
    }
#endif

    public static func acquire() async throws -> RealmWriteExecutionLease {
        try Task.checkCancellation()
        if let lease = try RealmWriteExecutionProtection.acquireSynchronousLease() {
            return lease
        }
#if os(iOS)
        // App startup owns policy installation; acquisition cannot initialize UIKit.
        throw CancellationError()
#else
        return RealmWriteExecutionLease(
            checkpoint: { try Task.checkCancellation() },
            installInterruptionHandler: { _ in },
            release: {}
        )
#endif
    }

#if os(iOS)
    private static func makeLease(application: UIApplication) throws -> RealmWriteExecutionLease {
        // Synchronous journal cleanup may intentionally finish after caller
        // cancellation. Admission here depends on OS execution, not that flag;
        // the owned Realm bridge enforces its own Task cancellation boundary.
        let state = BigSyncWriteExecutionState()
        let identifier = application.beginBackgroundTask(
            withName: "Manabi durable write"
        ) {
            state.interrupt()
        }
        guard identifier != .invalid else {
            os_log(.error, log: bigSyncExecutionDiagnosticLog,
                   "operation=durable-execution.acquire backgroundTaskIdentifierInvalid=true taskIsCancelled=%{public}@",
                   Task.isCancelled ? "true" : "false")
            throw CancellationError()
        }
        state.installReleaseHandler { application.endBackgroundTask(identifier) }
        do {
            try state.checkpoint()
            return state.lease
        } catch {
            state.release()
            throw error
        }
    }
#endif
}

/// Bridges callback-only CloudKit APIs without pinning the caller to a checked
/// continuation after its task is cancelled. The callback may still arrive,
/// but `AsyncThrowingStream` safely discards it after termination.
internal func awaitCancellableCloudKitCallback<Value: Sendable>(
    timeoutNanoseconds: UInt64? = nil,
    now: @escaping @Sendable () -> UInt64 = { DispatchTime.now().uptimeNanoseconds },
    _ start: (@escaping (Result<Value, Error>) -> Void) -> Void
) async throws -> Value {
    try Task.checkCancellation()
    let deadline = timeoutNanoseconds.map { duration in
        let sum = now().addingReportingOverflow(duration)
        return sum.overflow ? UInt64.max : sum.partialValue
    }
    let deadlineError: @Sendable () -> CKError = {
        CKError(
            .networkFailure,
            userInfo: [
                NSLocalizedDescriptionKey:
                    "CloudKit callback exceeded its deadline"
            ]
        )
    }
    if let deadline, now() >= deadline { throw deadlineError() }
    let (stream, continuation) = AsyncThrowingStream<Value, Error>.makeStream()
    defer { continuation.finish() }
    try Task.checkCancellation()
    start { result in
        // Delivery, not timer scheduling, decides whether a callback is on time.
        if let deadline, now() >= deadline {
            continuation.finish(throwing: deadlineError())
            return
        }
        switch result {
        case .success(let value):
            continuation.yield(value)
            continuation.finish()
        case .failure(let error):
            continuation.finish(throwing: error)
        }
    }
    let timeoutTask = deadline.map { deadline in
        Task.detached {
            while !Task.isCancelled {
                let instant = now()
                guard instant < deadline else {
                    continuation.finish(throwing: deadlineError())
                    return
                }
                do { try await Task.sleep(nanoseconds: deadline - instant) }
                catch { return } // Timer cancellation is not deadline expiry.
            }
        }
    }
    defer { timeoutTask?.cancel() }
    do {
        try Task.checkCancellation()
        var iterator = stream.makeAsyncIterator()
        guard let value = try await iterator.next() else {
            throw CancellationError()
        }
        // Preserve an on-time accepted callback despite later scheduling, but
        // never deliver its buffered result to a caller that was cancelled.
        try Task.checkCancellation()
        return value
    } catch {
        try Task.checkCancellation()
        throw error
    }
}

/// Durable, account-scoped progress for the one-time transition to the
/// page-oriented CloudKit change feed.  This deliberately lives beside the
/// synchronizer's other local metadata rather than in a target Realm: a
/// migration can be resumed after a process death before an adapter has opened
/// its tracking Realm.
internal struct ChangeFeedMigrationState {
    static let version = 3
    // Epochs are durable adapter identities, not merely counters inside one KVS
    // key. Reserve a disjoint range for each future migration version so a v2
    // reset can never be mistaken for an already-completed v1 reset.
    static let epochRangeSize = 1_000_000_000
    static var initialEpoch: Int {
        (version * epochRangeSize) + 1
    }

    enum Phase: String {
        case requested
        case prepared
        case serverBootstrap
        case reconciled
        case finishing
        case completed
    }

    let key: String
    let accountScopeIdentifier: String
    let zoneName: String
    let zoneOwnerName: String
    let epoch: Int
    var mode: ChangeFeedResetMode
    var phase: Phase
    let backupRestoreEventIdentifier: String?

    init(
        key: String,
        accountScopeIdentifier: String,
        zoneID: CKRecordZone.ID,
        epoch: Int,
        mode: ChangeFeedResetMode,
        phase: Phase,
        backupRestoreEventIdentifier: String? = nil
    ) {
        self.key = key
        self.accountScopeIdentifier = accountScopeIdentifier
        zoneName = zoneID.zoneName
        zoneOwnerName = zoneID.ownerName
        self.epoch = epoch
        self.mode = mode
        self.phase = phase
        self.backupRestoreEventIdentifier = backupRestoreEventIdentifier
    }

    init?(
        key: String,
        propertyList: [String: Any],
        accountScopeIdentifier: String,
        zoneID: CKRecordZone.ID
    ) {
        guard (propertyList["version"] as? NSNumber)?.intValue == Self.version,
              propertyList["accountScopeIdentifier"] as? String
                == accountScopeIdentifier,
              propertyList["zoneName"] as? String == zoneID.zoneName,
              propertyList["zoneOwnerName"] as? String == zoneID.ownerName,
              let epoch = (propertyList["epoch"] as? NSNumber)?.intValue,
              epoch >= Self.initialEpoch,
              let rawMode = propertyList["mode"] as? String,
              let mode = ChangeFeedResetMode(rawValue: rawMode),
              let rawPhase = propertyList["phase"] as? String,
              let phase = Phase(rawValue: rawPhase) else {
            return nil
        }
        let backupRestoreEventIdentifier = propertyList[
            "backupRestoreEventIdentifier"
        ] as? String
        guard mode != .backupRestore
            || backupRestoreEventIdentifier.flatMap(UUID.init(uuidString:)) != nil else {
            return nil
        }
        self.init(
            key: key,
            accountScopeIdentifier: accountScopeIdentifier,
            zoneID: zoneID,
            epoch: epoch,
            mode: mode,
            phase: phase,
            backupRestoreEventIdentifier: backupRestoreEventIdentifier
        )
    }

    var propertyList: [String: Any] {
        var value: [String: Any] = [
            "version": Self.version,
            "accountScopeIdentifier": accountScopeIdentifier,
            "zoneName": zoneName,
            "zoneOwnerName": zoneOwnerName,
            "epoch": epoch,
            "mode": mode.rawValue,
            "phase": phase.rawValue,
        ]
        if let backupRestoreEventIdentifier {
            value["backupRestoreEventIdentifier"] =
                backupRestoreEventIdentifier
        }
        return value
    }
}

internal enum ChangeFeedMigrationPersistenceError: Error, Equatable {
    case stateNotDurable
}

/// A production migration must never recreate a zone that CloudKit reports as
/// deleted, purged, or reset.  The target Realm and durable journal remain
/// intact so a future, explicitly supported recovery can classify the state.
public enum ChangeFeedMigrationError: LocalizedError, CustomNSError {
    case establishedZoneUnavailable(
        CKRecordZone.ID,
        CloudKitZoneDeletionKind
    )

    /// The lifecycle outcome retains the failed operation's independent
    /// constraints. Database-history deletions have no operation error.
    case constrainedZoneUnavailable(CKRecordZone.ID, CloudKitZoneDeletionKind, Error)

    public static var errorDomain: String { "BigSyncKit.ChangeFeedMigrationError" }
    public var errorCode: Int { 1 }
    public var errorUserInfo: [String: Any] {
        var info: [String: Any] = [NSLocalizedDescriptionKey: errorDescription ?? "Zone unavailable"]
        if case .constrainedZoneUnavailable(_, _, let cause) = self {
            info[NSUnderlyingErrorKey] = cause
        }
        return info
    }

    internal func preservingOperationError(_ cause: Error) -> ChangeFeedMigrationError {
        let constraints = CloudKitRetryConstraints(cause)
        guard !constraints.isErrorGraphComplete || constraints.blocksAccountOperations
                || constraints.blocksImmediateRetry || constraints.requestsTokenRecovery
        else { return self }
        switch self {
        case .establishedZoneUnavailable(let zone, let kind):
            return .constrainedZoneUnavailable(zone, kind, cause)
        case .constrainedZoneUnavailable:
            return self
        }
    }

    public var deletionKind: CloudKitZoneDeletionKind {
        switch self {
        case .establishedZoneUnavailable(_, let kind),
             .constrainedZoneUnavailable(_, let kind, _):
            return kind
        }
    }

    public var errorDescription: String? {
        switch self {
        case .establishedZoneUnavailable(let zoneID, let kind),
             .constrainedZoneUnavailable(let zoneID, let kind, _):
            return "The established CloudKit zone \(zoneID.zoneName) is unavailable (\(kind.rawValue)); local data was preserved and upload is blocked"
        }
    }
}

public struct CloudKitTerminalZoneState: Sendable, Equatable {
    public let zoneName: String
    public let ownerName: String
    public let deletionKind: CloudKitZoneDeletionKind
    public let observedAt: Date

    public init(
        zoneName: String,
        ownerName: String,
        deletionKind: CloudKitZoneDeletionKind,
        observedAt: Date
    ) {
        self.zoneName = zoneName
        self.ownerName = ownerName
        self.deletionKind = deletionKind
        self.observedAt = observedAt
    }
}

// For Swift
public extension Notification.Name {
    /// Sent when the synchronizer is going to start a sync with CloudKit.
    static let SynchronizerWillSynchronize = Notification.Name("QSCloudKitSynchronizerWillSynchronizeNotification")
    /// Sent when the synchronizer is going to start the fetch stage, where it downloads any new changes from CloudKit.
    static let SynchronizerWillFetchChanges = Notification.Name("QSCloudKitSynchronizerWillFetchChangesNotification")
    /// Sent when the synchronizer is going to start the upload stage, where it sends changes to CloudKit.
    static let SynchronizerWillUploadChanges = Notification.Name("QSCloudKitSynchronizerWillUploadChangesNotification")
    //    /// Sent when the synchronizer finishes syncing.
    static let SynchronizerDidSynchronize = Notification.Name("QSCloudKitSynchronizerDidSynchronizeNotification")
    /// Sent when the synchronizer encounters an error while syncing.
    static let SynchronizerDidFailToSynchronize = Notification.Name("QSCloudKitSynchronizerDidFailToSynchronizeNotification")
    /// Reports remaining changes
    static let SynchronizerChangesRemainingToUpload = Notification.Name("QSCloudKitSynchronizerChangesRemainingToUploadNotification")
}

// For Obj-C
@objc public extension NSNotification {
    /// Sent when the synchronizer is going to start a sync with CloudKit.
    @MainActor
    static let CloudKitSynchronizerWillSynchronizeNotification: NSString = "QSCloudKitSynchronizerWillSynchronizeNotification"
    /// Sent when the synchronizer is going to start the fetch stage, where it downloads any new changes from CloudKit.
    @MainActor
    static let CloudKitSynchronizerWillFetchChangesNotification: NSString = "QSCloudKitSynchronizerWillFetchChangesNotification"
    /// Sent when the synchronizer is going to start the upload stage, where it sends changes to CloudKit.
    @MainActor
    static let CloudKitSynchronizerWillUploadChangesNotification: NSString = "QSCloudKitSynchronizerWillUploadChangesNotification"
    /// Sent when the synchronizer finishes syncing.
    @MainActor
    static let CloudKitSynchronizerDidSynchronizeNotification: NSString = "QSCloudKitSynchronizerDidSynchronizeNotification"
    /// Sent when the synchronizer encounters an error while syncing.
    @MainActor
    static let CloudKitSynchronizerDidFailToSynchronizeNotification: NSString = "QSCloudKitSynchronizerDidFailToSynchronizeNotification"
}

//@objc public protocol CloudKitSynchronizerDelegate: AnyObject {
public protocol CloudKitSynchronizerDelegate: AnyObject {
    func synchronizerWillFetchChanges(_ synchronizer: CloudKitSynchronizer, in recordZone: CKRecordZone.ID)
    func synchronizerWillUploadChanges(_ synchronizer: CloudKitSynchronizer, to recordZone: CKRecordZone.ID)
    func synchronizerDidSync(_ synchronizer: CloudKitSynchronizer)
    func synchronizerDidfailToSync(_ synchronizer: CloudKitSynchronizer, error: Error)
    func synchronizer(_ synchronizer: CloudKitSynchronizer, zoneIDWasDeleted zoneID: CKRecordZone.ID)
}

internal struct ChangeRequest: Sendable {
    let downloadedRecord: CKRecord?
    let deletedRecordID: CKRecord.ID?
    let adapter: ModelAdapter
    let runID: UUID?

    init(
        downloadedRecord: CKRecord?,
        deletedRecordID: CKRecord.ID?,
        adapter: ModelAdapter,
        runID: UUID? = nil
    ) {
        self.downloadedRecord = downloadedRecord
        self.deletedRecordID = deletedRecordID
        self.adapter = adapter
        self.runID = runID
    }
}

internal struct InboundProcessingOutcomes: Sendable {
    var liveResults = [InboundLiveResult]()
    var deletionResults = [InboundDeletionResult]()

    var appliedModelChanges: Bool {
        liveResults.contains(where: \.didApplyModelChange)
            || deletionResults.contains(where: \.didApplyModelChange)
    }

    mutating func append(_ other: Self) {
        liveResults.append(contentsOf: other.liveResults)
        deletionResults.append(contentsOf: other.deletionResults)
    }
}

public enum OneOffRecordZoneResetError: LocalizedError {
    case cloudKitAccountChanged
    case cloudKitAccountUnavailable
    case disposableClientMustUseExactlyOneRecordZone
    case disposableZoneDeletionNotAllowed

    public var errorDescription: String? {
        switch self {
        case .cloudKitAccountChanged:
            return "The iCloud account changed during the CloudKit reset"
        case .cloudKitAccountUnavailable:
            return "The current iCloud account could not be identified"
        case .disposableClientMustUseExactlyOneRecordZone:
            return "A disposable synchronization client must use exactly one record zone"
        case .disposableZoneDeletionNotAllowed:
            return "This synchronizer is not permitted to delete CloudKit zones"
        }
    }
}

@BigSyncBackgroundActor
internal class ChangeRequestProcessor {
    static let defaultFetchedChangeBatchSize = 300
    
//    internal var logger: Logging.Logger?

    internal var cancelSync = false
    
    init() {}
    
    private var changeRequests = [ChangeRequest]()
    private var localErrors: [Error] = []
    private var activeRunID = UUID()
    private var processingTasks = [UUID: Task<InboundProcessingOutcomes, Error>]()
    internal var fetchedChangeBatchSize = ChangeRequestProcessor.defaultFetchedChangeBatchSize
    
    internal func addFetchedChangeRequest(_ request: ChangeRequest) {
        guard !cancelSync,
              request.runID == nil || request.runID == activeRunID else { return }
        changeRequests.append(request)
    }

    private func activateNewRun() -> UUID {
        activeRunID = UUID()
        cancelSync = false
        return activeRunID
    }

    @discardableResult
    func beginRun() async -> UUID {
        reset()
        await waitForProcessingToStop()
        return activateNewRun()
    }

    /// Starts a replacement run only while the caller's external authority
    /// remains valid across the old-child join. A rejection after reset leaves
    /// this processor stopped rather than reopening work for a retired owner.
    @discardableResult
    func beginRun(
        validating validate: @BigSyncBackgroundActor @Sendable () throws -> Void
    ) async throws -> UUID {
        try validate()
        reset()
        await waitForProcessingToStop()
        try validate()
        return activateNewRun()
    }

    private func checkProcessingRun(_ runID: UUID) throws {
        try Task.checkCancellation()
        guard !cancelSync, activeRunID == runID else {
            throw CancellationError()
        }
    }

    private func entityType(for request: ChangeRequest) -> String? {
        if let recordType = request.downloadedRecord?.recordType {
            return recordType
        }
        guard let recordName = request.deletedRecordID?.recordName else { return nil }
        return recordName.split(separator: ".", maxSplits: 1).first.map(String.init)
    }

    private func dequeueBatch(
        for adapter: ModelAdapter,
        restrictedToEntityType restrictedEntityType: String?,
        runID: UUID
    ) -> [ChangeRequest] {
        guard activeRunID == runID, !cancelSync else { return [] }
        var batch = [ChangeRequest]()
        var remaining = [ChangeRequest]()
        batch.reserveCapacity(min(fetchedChangeBatchSize, changeRequests.count))
        remaining.reserveCapacity(changeRequests.count)

        for request in changeRequests {
            guard request.runID == nil || request.runID == runID else {
                continue
            }
            let isMatchingAdapter = request.adapter.recordZoneID == adapter.recordZoneID
            let isMatchingRestriction = restrictedEntityType == nil || entityType(for: request) == restrictedEntityType
            if batch.count < fetchedChangeBatchSize &&
                isMatchingAdapter &&
                isMatchingRestriction {
                batch.append(request)
            } else {
                remaining.append(request)
            }
        }
        changeRequests = remaining

        return batch
    }
    
    private func runProcessFetchedChangeRequests(
        for adapter: ModelAdapter,
        restrictedToEntityType restrictedEntityType: String?
    ) async throws -> InboundProcessingOutcomes {
        let runID = activeRunID
        try checkProcessingRun(runID)
        let taskID = UUID()
        let task = Task { @BigSyncBackgroundActor [weak self] in
            guard let self else { throw CancellationError() }
            return try await processFetchedChangeRequests(
                for: adapter,
                restrictedToEntityType: restrictedEntityType,
                runID: runID
            )
        }
        processingTasks[taskID] = task
        defer {
            processingTasks.removeValue(forKey: taskID)
        }
        // Cancellation belongs to this captured child, not whichever task a
        // later caller may have installed in processingTask. Awaiting the result
        // still joins noncooperative adapter work before returning.
        let result = await withTaskCancellationHandler {
            await task.result
        } onCancel: {
            task.cancel()
        }
        try checkProcessingRun(runID)
        return try result.get()
    }
    
    private func processFetchedChangeRequests(
        for adapter: ModelAdapter,
        restrictedToEntityType restrictedEntityType: String?,
        runID: UUID
    ) async throws -> InboundProcessingOutcomes {
        var outcomes = InboundProcessingOutcomes()
        
        while true {
            try checkProcessingRun(runID)
            let batch = dequeueBatch(
                for: adapter,
                restrictedToEntityType: restrictedEntityType,
                runID: runID
            )
            guard !batch.isEmpty else { return outcomes }
            
            do {
                let downloadedRecords = try batch.compactMap {
                    try Task.checkCancellation()
                    return $0.downloadedRecord
                }
                
                if !downloadedRecords.isEmpty {
                    let results = try await batch.first?.adapter.saveChanges(
                        in: downloadedRecords,
                        forceSave: false
                    ) ?? []
                    try Self.validateInboundLiveResults(
                        results,
                        records: downloadedRecords
                    )
                    outcomes.liveResults.append(contentsOf: results)
                    try checkProcessingRun(runID)
                }
                
                let deletedRecordIDs = try batch.compactMap {
                    try Task.checkCancellation()
                    return $0.deletedRecordID
                }
                if !deletedRecordIDs.isEmpty {
                    let results = try await batch.first?.adapter.deleteRecords(
                        with: deletedRecordIDs
                    ) ?? []
                    try Self.validateInboundDeletionResults(
                        results,
                        recordIDs: deletedRecordIDs
                    )
                    outcomes.deletionResults.append(contentsOf: results)
                    try checkProcessingRun(runID)
                }
            } catch is CancellationError {
                // The page token is committed only after the complete fetched page
                // publishes successfully. Discard this batch and let CloudKit
                // redeliver it; requeueing can leak an old run into a newer one.
                throw CancellationError()
            } catch {
                // Adapter failures may arrive after reset while its old child
                // is being joined. They do not belong to a successor run.
                try checkProcessingRun(runID)
                localErrors.append(error)
                // As above, retaining a failed value batch is unnecessary because
                // its page token has not advanced.
                return outcomes
            }
            
            try await Task.sleep(nanoseconds: 500_000)
        }
    }

    static func validateInboundLiveResults(
        _ results: [InboundLiveResult],
        records: [CKRecord]
    ) throws {
        guard results.count == records.count else {
            throw InboundDispositionValidationError.cardinality(
                expected: records.count,
                actual: results.count
            )
        }
        for (ordinal, pair) in zip(records.indices, zip(records, results)) {
            guard pair.1.event.matches(
                ordinal: ordinal,
                entityType: pair.0.recordType,
                recordID: pair.0.recordID
            ) else {
                throw InboundDispositionValidationError.identityMismatch(
                    ordinal: ordinal,
                    expectedRecordName: pair.0.recordID.recordName
                )
            }
        }
    }

    static func validateInboundDeletionResults(
        _ results: [InboundDeletionResult],
        recordIDs: [CKRecord.ID]
    ) throws {
        guard results.count == recordIDs.count else {
            throw InboundDispositionValidationError.cardinality(
                expected: recordIDs.count,
                actual: results.count
            )
        }
        for (ordinal, pair) in zip(
            recordIDs.indices,
            zip(recordIDs, results)
        ) {
            guard pair.1.event.matches(
                ordinal: ordinal,
                recordID: pair.0
            ) else {
                throw InboundDispositionValidationError.identityMismatch(
                    ordinal: ordinal,
                    expectedRecordName: pair.0.recordName
                )
            }
        }
    }

    /// Reject malformed transport pages before an adapter can publish any of
    /// their target or tracking state. Commit-time receipt validation remains
    /// as a second fence around cursor advancement.
    static func validateInboundPageIdentities(
        records: [CKRecord],
        deletedRecordIDs: [CKRecord.ID],
        expectedZoneID: CKRecordZone.ID
    ) throws {
        var representedRecordIDs = Set<CKRecord.ID>()
        for recordID in records.map(\.recordID) + deletedRecordIDs {
            guard recordID.zoneID == expectedZoneID else {
                throw InboundDispositionValidationError
                    .eventOutsideExpectedZone(
                        recordName: recordID.recordName
                    )
            }
            guard representedRecordIDs.insert(recordID).inserted else {
                throw InboundDispositionValidationError
                    .duplicateInboundEvent(recordName: recordID.recordName)
            }
        }
    }
    
    func getErrors() -> [Error] {
        return localErrors
    }
    
    func clearErrors() {
        localErrors.removeAll()
    }

    func reset() {
        cancelSync = true
        for task in processingTasks.values {
            task.cancel()
        }
        changeRequests.removeAll(keepingCapacity: false)
        localErrors.removeAll(keepingCapacity: false)
    }

    func waitForProcessingToStop() async {
        // Snapshot every admitted child. reset() closes new admission first, so
        // this set cannot gain another current-run child while it is joined.
        let tasks = Array(processingTasks.values)
        for task in tasks { task.cancel() }
        for task in tasks { _ = await task.result }
    }
    
    @BigSyncBackgroundActor
    func hasPendingChangeRequests(
        for adapter: ModelAdapter,
        restrictedToEntityType restrictedEntityType: String? = nil
    ) -> Bool {
        changeRequests.contains { request in
            request.adapter.recordZoneID == adapter.recordZoneID &&
            (restrictedEntityType == nil || entityType(for: request) == restrictedEntityType)
        }
    }

    @BigSyncBackgroundActor
    @discardableResult
    func finishProcessing(
        for adapter: ModelAdapter,
        restrictedToEntityType restrictedEntityType: String? = nil
    ) async throws -> InboundProcessingOutcomes {
        try Task.checkCancellation()
        return try await runProcessFetchedChangeRequests(
            for: adapter,
            restrictedToEntityType: restrictedEntityType
        )
    }

    @BigSyncBackgroundActor
    @discardableResult
    func finishProcessing() async throws -> InboundProcessingOutcomes {
        let runID = activeRunID
        try checkProcessingRun(runID)
        var outcomes = InboundProcessingOutcomes()
        while let adapter = changeRequests.first?.adapter {
            let result = try await finishProcessing(for: adapter)
            try checkProcessingRun(runID)
            outcomes.append(result)
        }
        return outcomes
    }
}

let cloudKitSynchronizerDeviceUUIDKey = "QSCloudKitDeviceUUIDKey"
let cloudKitSynchronizerModelCompatibilityVersionKey = "QSCloudKitModelCompatibilityVersionKey"
public let cloudKitSynchronizerErrorDomain = "CloudKitSynchronizerErrorDomain"
public let cloudKitSynchronizerErrorKey = "CloudKitSynchronizerErrorKey"

/// Revokes account authority immediately while actor-isolated durable
/// invalidation catches up.
final class AccountScopeAuthorityFence: @unchecked Sendable {
    // An injected store can deliver CKAccountChanged on the committing thread.
    // Let its observer revoke authority immediately, then check the generation
    // again on return. Cross-thread notifications still serialize with commits.
    private let lock = NSRecursiveLock()
    private var isPoisoned = true
    private var rotatesGeneration = false
    private var invalidationGeneration: UInt64 = 0

    /// Initial writer authority is closed until normal account validation.
    /// Read-only publication inspection may still verify saved evidence then;
    /// an actual subsequent invalidation must reject or supersede that probe.
    var publicationInspectionGeneration: UInt64? {
        lock.lock()
        defer { lock.unlock() }
        guard !isPoisoned || invalidationGeneration == 0 else { return nil }
        return invalidationGeneration
    }

    /// Monotonic identity for one account-validation authority window.
    /// This remains readable while poisoned so a validation suspended in an
    /// application callback can detect a newer synchronous account-change
    /// notification before actor-isolated cancellation catches up.
    var invalidationGenerationSnapshot: UInt64 {
        lock.lock()
        defer { lock.unlock() }
        return invalidationGeneration
    }

    /// Captures authority only while the synchronous fence is open. Callers
    /// that are themselves responsible for fresh validation use the raw
    /// generation snapshot instead; external commit paths must not adopt an
    /// already-poisoned generation.
    var authorizedInvalidationGenerationSnapshot: UInt64? {
        lock.lock()
        defer { lock.unlock() }
        guard !isPoisoned else { return nil }
        return invalidationGeneration
    }

    /// Serializes one non-suspending authority commit against synchronous
    /// poison delivery. A poison that wins first rejects the commit; a poison
    /// delivered reentrantly invalidates the result of the in-progress commit.
    func withAuthorizedInvalidationGeneration<T>(
        _ expected: UInt64,
        _ body: () throws -> T
    ) rethrows -> T? {
        lock.lock()
        defer { lock.unlock() }
        guard !isPoisoned, invalidationGeneration == expected else {
            return nil
        }
        let result = try body()
        guard !isPoisoned, invalidationGeneration == expected else { return nil }
        return result
    }

    /// Commits only an explicitly requested port whose destination account was
    /// freshly validated in this generation. Ordinary run/writer authority may
    /// remain poisoned throughout: this does not reopen it. Any notification
    /// delivered after that validation began rejects the port commit.
    func withRevalidatedPortGeneration<T>(
        _ expected: UInt64,
        _ body: () throws -> T
    ) rethrows -> T? {
        lock.lock()
        defer { lock.unlock() }
        guard invalidationGeneration == expected else { return nil }
        let result = try body()
        guard invalidationGeneration == expected else { return nil }
        return result
    }

    @discardableResult
    func poison(
        requiresGenerationRotation: Bool = true,
        ifInvalidationGenerationMatches expected: UInt64? = nil
    ) -> Bool {
        lock.lock()
        defer { lock.unlock() }
        if let expected, invalidationGeneration != expected { return false }
        invalidationGeneration += 1
        isPoisoned = true
        rotatesGeneration = rotatesGeneration || requiresGenerationRotation
        return true
    }

    func clear() {
        lock.lock()
        isPoisoned = false
        rotatesGeneration = false
        lock.unlock()
    }

    @discardableResult
    func clear(ifInvalidationGenerationMatches expected: UInt64) -> Bool {
        lock.lock()
        defer { lock.unlock() }
        guard invalidationGeneration == expected else { return false }
        isPoisoned = false
        rotatesGeneration = false
        return true
    }

    var rejectsAuthority: Bool {
        lock.lock()
        defer { lock.unlock() }
        return isPoisoned
    }

    var requiresGenerationRotation: Bool {
        lock.lock()
        defer { lock.unlock() }
        return rotatesGeneration
    }
}

///  These keys will be added to CKRecords uploaded to CloudKit and are used by SyncKit internally.
public let cloudKitSynchronizerMetadataKeys: [String] = [
    cloudKitSynchronizerDeviceUUIDKey,
    cloudKitSynchronizerModelCompatibilityVersionKey,
]

/**
 A `CloudKitSynchronizer` object takes care of making all the required calls to CloudKit to keep your model synchronized, using the provided
 `ModelAdapter` to interact with it.
 
 `CloudKitSynchronizer` will post notifications at different steps of the synchronization process.
 */
@BigSyncBackgroundActor
public class CloudKitSynchronizer: NSObject {
    public typealias AccountIdentifierProvider = @Sendable () async throws -> String
    public typealias AccountStatusProvider = @Sendable () async throws
        -> CKAccountStatus
    /// Optional, actor-isolated lifecycle observation for diagnostics. Production
    /// callers receive a no-op unless they explicitly provide a handler.
    public typealias ProgressHandler = @BigSyncBackgroundActor @Sendable (String) -> Void
    public typealias SynchronizationWillConsumeServerChangesHandler =
        @BigSyncBackgroundActor @Sendable (
            SynchronizationBoundaryContext
        ) async throws -> Void
    public typealias DomainPrepublicationHandler =
        @BigSyncBackgroundActor @Sendable (
            PrepublicationBoundaryContext
        ) async throws -> [DomainBlocker]
    public typealias DomainPublicationScopeIdentifierProvider =
        @BigSyncBackgroundActor @Sendable () async throws -> String?

    public struct DomainBlocker: Sendable, Equatable, Hashable {
        public let code: String
        public let detail: String?

        public init(code: String, detail: String? = nil) {
            precondition(!code.isEmpty)
            self.code = code
            self.detail = detail
        }
    }

    /// Fenced transport identity exposed immediately before a synchronization
    /// run may make downloaded target rows visible.
    public struct SynchronizationBoundaryContext: Sendable, Equatable {
        public let accountScopeIdentifier: String
        public let replicaBindingGenerationIdentifier: String?
        public let runID: UUID
        public let isEncryptedDataResetRecoveryActive: Bool

        internal init(
            context: RunContext,
            isEncryptedDataResetRecoveryActive: Bool = false
        ) {
            accountScopeIdentifier = context.accountScopeIdentifier
            replicaBindingGenerationIdentifier =
                context.replicaBindingGenerationIdentifier
            runID = context.runID
            self.isEncryptedDataResetRecoveryActive =
                isEncryptedDataResetRecoveryActive
        }
    }

    internal struct RunContext: Sendable, Equatable {
        let attemptID: UUID
        let runID: UUID
        let accountIdentifier: String
        let accountScopeIdentifier: String
        let replicaBindingGenerationIdentifier: String?

        init(
            attemptID: UUID,
            runID: UUID,
            accountIdentifier: String,
            accountScopeIdentifier: String,
            replicaBindingGenerationIdentifier: String? = nil
        ) {
            self.attemptID = attemptID
            self.runID = runID
            self.accountIdentifier = accountIdentifier
            self.accountScopeIdentifier = accountScopeIdentifier
            self.replicaBindingGenerationIdentifier =
                replicaBindingGenerationIdentifier
        }
    }

    public struct SynchronizationReceipt: Sendable, Equatable {
        public let accountScopeIdentifier: String
        public let replicaBindingGenerationIdentifier: String?
        public let runID: UUID
        /// Latest record-zone cursor durably consumed by the terminal drain.
        /// It is distinct from any domain activation/floor boundary.
        public let consumedServerBoundaryIdentifier: String?
        internal let accountIdentifier: String
        internal let issuerID: UUID
        internal let authorizationID: UUID

        internal init(
            context: RunContext,
            issuerID: UUID,
            authorizationID: UUID,
            consumedServerBoundaryIdentifier: String? = nil
        ) {
            accountScopeIdentifier = context.accountScopeIdentifier
            replicaBindingGenerationIdentifier =
                context.replicaBindingGenerationIdentifier
            runID = context.runID
            self.consumedServerBoundaryIdentifier =
                consumedServerBoundaryIdentifier
            accountIdentifier = context.accountIdentifier
            self.issuerID = issuerID
            self.authorizationID = authorizationID
        }
    }

    /// Identity of a terminal outcome, including blocked outcomes. This is
    /// not a success receipt and cannot authorize destructive transport work.
    public struct TerminalSynchronizationBoundary: Sendable, Equatable {
        public let accountScopeIdentifier: String
        public let replicaBindingGenerationIdentifier: String?
        public let runID: UUID
        public let consumedServerBoundaryIdentifier: String?

        public init(
            accountScopeIdentifier: String,
            replicaBindingGenerationIdentifier: String?,
            runID: UUID,
            consumedServerBoundaryIdentifier: String?
        ) {
            self.accountScopeIdentifier = accountScopeIdentifier
            self.replicaBindingGenerationIdentifier = replicaBindingGenerationIdentifier
            self.runID = runID
            self.consumedServerBoundaryIdentifier = consumedServerBoundaryIdentifier
        }

        internal init(_ receipt: SynchronizationReceipt) {
            self.init(
                accountScopeIdentifier: receipt.accountScopeIdentifier,
                replicaBindingGenerationIdentifier: receipt.replicaBindingGenerationIdentifier,
                runID: receipt.runID,
                consumedServerBoundaryIdentifier: receipt.consumedServerBoundaryIdentifier
            )
        }
    }

    public struct SynchronizationResult: Sendable, Equatable {
        public enum CompletionScope: Sendable, Equatable {
            case fullSynchronization
            /// Inbound work completed; local upload work may remain. This
            /// result cannot authorize reset, cutover or full publication.
            case downloadOnly
        }

        public enum PublicationState: Sendable, Equatable {
            case complete
            case blocked([DomainBlocker])
        }

        /// True for inbound model writes. Event consumption and recovery
        /// replay are tracked separately by didImportChanges.
        public let didApplyModelChanges: Bool
        public let didImportChanges: Bool
        public let receipt: SynchronizationReceipt?
        public let publicationState: PublicationState
        public let completionScope: CompletionScope
        public let terminalBoundary: TerminalSynchronizationBoundary?

        public init(
            didImportChanges: Bool,
            didApplyModelChanges: Bool? = nil,
            receipt: SynchronizationReceipt? = nil,
            publicationState: PublicationState = .complete,
            terminalBoundary: TerminalSynchronizationBoundary? = nil,
            completionScope: CompletionScope = .fullSynchronization
        ) {
            precondition(
                completionScope == .fullSynchronization || receipt == nil,
                "Download-only completion cannot carry full-drain authorization"
            )
            precondition(
                publicationState == .complete || receipt == nil,
                "A semantically blocked synchronization cannot publish a terminal receipt"
            )
            let receiptBoundary = receipt.map(TerminalSynchronizationBoundary.init)
            precondition(
                receiptBoundary == nil || terminalBoundary == nil
                    || receiptBoundary == terminalBoundary,
                "A terminal boundary must match its success receipt"
            )
            self.didImportChanges = didImportChanges
            self.didApplyModelChanges = didApplyModelChanges ?? didImportChanges
            self.receipt = receipt
            self.publicationState = publicationState
            self.completionScope = completionScope
            self.terminalBoundary = terminalBoundary ?? receiptBoundary
        }
    }

    /// Immutable causal boundary available to application reconciliation
    /// before BigSync authorizes any terminal receipt.
    public struct PrepublicationBoundaryContext: Sendable, Equatable {
        public let accountScopeIdentifier: String
        public let replicaBindingGenerationIdentifier: String?
        public let runID: UUID
        public let consumedServerBoundaryIdentifier: String?
        public let didImportChanges: Bool
        public let committedInboundIdentities: [CommittedInboundIdentity]

        internal init(
            context: RunContext,
            consumedServerBoundaryIdentifier: String?,
            didImportChanges: Bool,
            committedInboundIdentities: [CommittedInboundIdentity] = []
        ) {
            accountScopeIdentifier = context.accountScopeIdentifier
            replicaBindingGenerationIdentifier =
                context.replicaBindingGenerationIdentifier
            runID = context.runID
            self.consumedServerBoundaryIdentifier =
                consumedServerBoundaryIdentifier
            self.didImportChanges = didImportChanges
            self.committedInboundIdentities = committedInboundIdentities
        }
    }

    /// SyncError
    public enum SyncError: Int, Error {
        /**
         *  A synchronizer with a higer `compatibilityVersion` value uploaded changes to CloudKit, so those changes won't be imported here.
         *  This error can be detected to prompt the user to update the app to a newer version.
         */
        case higherModelVersionFound = 1
        /**
         *  A record fot the provided object was not found, so the object cannot be shared on CloudKit.
         */
        //        case recordNotFound = 2
        /**
         *  Synchronization was manually cancelled.
         */
        case cancelled = 3
        /// Synchronization cannot start until an iCloud account is available.
        case notAuthenticated = 4
        /// The inbound cursor changed during download-only domain reconciliation.
        /// No result or full-drain authorization was published; a new download
        /// may retry the now-current boundary.
        case inboundBoundaryChanged = 5
    }
    
    /// `CloudKitSynchronizer` can be configured to only download changes, never uploading local changes to CloudKit.
    public enum SynchronizeMode: Int {
        /// Download and upload all changes
        case sync
        /// Only download changes
        case downloadOnly
    }
    
    /**
     More than one `CloudKitSynchronizer` may be created in an app.
     The identifier is used to persist some state, so it should always be the same for a synchronizer –if you change your app to use a different identifier state might be lost.
     */
    public let identifier: String
    
    /// iCloud container identifier.
    public let containerIdentifier: String

    /// The sole private custom record zone owned by this synchronizer.
    ///
    /// Binding the zone at construction time makes it part of the durable
    /// client identity before backup detection, cursors, subscriptions, or
    /// migration state can be read or written.
    public private(set) var recordZoneID: CKRecordZone.ID
    
    /// Adapter wrapping a `CKDatabase`. The synchronizer will run CloudKit operations on the given database.
//    @BigSyncBackgroundActor
    public let database: CloudKitDatabaseAdapter
    
    /// Required by the synchronizer to persist some state. `UserDefaults` can be used via `UserDefaultsAdapter`.
    public let keyValueStore: KeyValueStore
    internal let accountIdentifierProvider: AccountIdentifierProvider
    internal let accountStatusProvider: AccountStatusProvider
    private let progressHandler: ProgressHandler
    internal var synchronizationWillConsumeServerChangesHandler:
        SynchronizationWillConsumeServerChangesHandler?
    internal var domainPrepublicationHandler: DomainPrepublicationHandler?
    /// Once per terminal drain, before its waiters are resumed. The handler
    /// must not synchronously await a new synchronize() on this synchronizer.
    internal var synchronizationCompletionHandler:
        BigSyncBackgroundWorkerConfiguration.SynchronizationCompletionHandler?
    private var completingPublicationAttemptID: UUID?
    private var activeAccountValidationAuthority: (
        attemptID: UUID,
        fenceGeneration: UInt64
    )?
    internal var domainPublicationScopeIdentifierProvider:
        DomainPublicationScopeIdentifierProvider?
    private let backupDetectionBaseURL: URL?
    private var allowsDisposableZoneDeletion: Bool
    /// Page-oriented history transport. A non-default database adapter must
    /// inject this explicitly; callback fetch operations are intentionally not
    /// a fallback.
    @available(iOS 15.0, macOS 12.0, watchOS 8.0, *)
    internal let changeFeed: any CloudKitChangeFeed
    /// Async lifecycle transport. Unlike the callback database façade, this
    /// provides exact-ID lookups and per-subscription mutation results.
    @available(iOS 15.0, macOS 12.0, watchOS 8.0, *)
    internal let subscriptionStore: any CloudKitSubscriptionStore
    internal let zoneStore: any CloudKitZoneStore
    internal let recordStore: any CloudKitRecordStore
    internal let synchronizationReceiptIssuerID = UUID()
    /// Every durable synchronizer value belongs to exactly one CloudKit
    /// container and database scope. By default this namespace includes the
    /// active private transport zone; callers replacing that zone may provide
    /// a stable durable-state zone identity instead.
    internal private(set) var durableStateNamespace: String
    @BigSyncBackgroundActor
    var accountScopeInvalidationHandler:
        BigSyncBackgroundWorkerConfiguration.AccountScopeInvalidationHandler?
    internal private(set) var pendingAccountScopeInvalidation: (
        id: UUID,
        reason: BigSyncAccountScopeInvalidationReason
    )?
#if DEBUG
    private var allowsRecordZoneRebindingForTesting = false
#endif

    nonisolated internal static func makeDurableStateNamespace(
        identifier: String,
        containerIdentifier: String,
        databaseScope: CKDatabase.Scope,
        recordZoneID: CKRecordZone.ID
    ) -> String {
        let fields = [
            containerIdentifier,
            identifier,
            String(databaseScope.rawValue),
            recordZoneID.ownerName,
            recordZoneID.zoneName,
        ]
        let framedIdentity = fields.map { field in
            "\(field.utf8.count):\(field)"
        }.joined(separator: "|")
        let digest = SHA256.hash(data: Data(framedIdentity.utf8))
            .map { String(format: "%02x", $0) }
            .joined()
        return "BigSyncKit.v3.\(digest)"
    }

    /// Canonical identity of one fully consumed record-zone cursor. The
    /// cursor bytes are meaningful only inside their container, database,
    /// account, zone, and replica-binding namespace, so all of those fields
    /// participate in the digest.
    nonisolated internal static func makeConsumedServerBoundaryIdentifier(
        containerIdentifier: String,
        databaseScope: CKDatabase.Scope,
        accountScopeIdentifier: String,
        replicaBindingGenerationIdentifier: String?,
        recordZoneID: CKRecordZone.ID,
        changeFeedEpoch: Int = 0,
        cursorData: Data
    ) -> String? {
        guard !containerIdentifier.isEmpty,
              !accountScopeIdentifier.isEmpty,
              !recordZoneID.ownerName.isEmpty,
              !recordZoneID.zoneName.isEmpty,
              changeFeedEpoch >= 0,
              !cursorData.isEmpty,
              replicaBindingGenerationIdentifier?.isEmpty != true else {
            return nil
        }

        var bytes = Data()
        func append(_ value: Data) {
            var length = UInt64(value.count).bigEndian
            withUnsafeBytes(of: &length) {
                bytes.append(contentsOf: $0)
            }
            bytes.append(value)
        }
        func append(_ value: String) {
            append(Data(value.utf8))
        }

        append("BigSyncServerBoundary.v3")
        append(containerIdentifier)
        append(String(databaseScope.rawValue))
        append(accountScopeIdentifier)
        append(recordZoneID.ownerName)
        append(recordZoneID.zoneName)
        append(String(changeFeedEpoch))
        if let replicaBindingGenerationIdentifier {
            bytes.append(1)
            append(replicaBindingGenerationIdentifier)
        } else {
            bytes.append(0)
        }
        append(cursorData)
        return SHA256.hash(data: bytes).map {
            String(format: "%02x", $0)
        }.joined()
    }

    internal func durableStateKey(_ suffix: String) -> String {
        "\(durableStateNamespace).\(suffix)"
    }

    private var cloudKitAccountIdentifierKey: String {
        durableStateKey("CloudKitAccountIdentifier")
    }

    private var accountScopeLeaseKey: String {
        durableStateKey("AccountScopeLease.v1")
    }

    private var replicaBindingStateKey: String {
        durableStateKey("ReplicaBinding.v1")
    }

    private var transientRetryStateKey: String {
        durableStateKey("TransientRetryState.v2")
    }
    internal var accountValidationRequired = true
    let accountScopeAuthorityFence = AccountScopeAuthorityFence()
    private var accountChangeObserver: NSObjectProtocol?
    /// Set during construction when the local defaults marker survived a backup
    /// but the excluded-from-backup sentinel did not. The synchronization
    /// bootstrap consumes this before any fetch can advance a token.
    internal private(set) var backupRestoreDetected = false
    internal private(set) var backupDetectionError: Error?
    
    /// Indicates whether the instance is currently synchronizing data.
    @BigSyncBackgroundActor
    public internal(set) var syncing: Bool = false
    
    /// Indicates whether it failed to synchronize due to the user being unauthenticated. May not auto-recover.
    @BigSyncBackgroundActor
    public internal(set) var cancelledDueToUnauthentication = false

    ///  Number of records that are sent in an upload operation.
    @BigSyncBackgroundActor
    public var batchSize: Int = CloudKitSynchronizer.defaultInitialBatchSize
    
    /**
     *  When set, if the synchronizer finds records uploaded by a different device using a higher compatibility version,
     *   it will end synchronization with a `higherModelVersionFound` error.
     */
    public var compatibilityVersion: Int = 0
    
    /// Whether the synchronizer will only download data or also upload any local changes.
    public var syncMode: SynchronizeMode = .sync
    // Configuration changes during a suspension apply to the next logical
    // drain, never to the completion authority of an already-running one.
    internal var synchronizationDrainMode: SynchronizeMode?
    internal var activeSynchronizationMode: SynchronizeMode {
        synchronizationDrainMode ?? syncMode
    }
    
//    @BigSyncBackgroundActor
    public weak var delegate: CloudKitSynchronizerDelegate?
    
    //    internal let dispatchQueue = DispatchQueue(label: "QSCloudKitSynchronizer")
//    @BigSyncBackgroundActor
    internal let operationQueue: OperationQueue = {
        let queue = OperationQueue()
        //        queue.maxConcurrentOperationCount = 1
        return queue
    }()
    internal var modelAdapterDictionary = [CKRecordZone.ID: ModelAdapter]()
    internal var serverChangeToken: DatabaseChangeCursor?
    internal var activeZoneTokens = [CKRecordZone.ID: RecordZoneChangeCursor]()
    @BigSyncBackgroundActor
    internal var cancelSync = false
    @BigSyncBackgroundActor
    internal var retrySleepUntil: Date?
    @BigSyncBackgroundActor
    private var unpersistedTransientRetryState: TransientRetryState?
    @BigSyncBackgroundActor
    private var accountRequestRetryNotBefore: UInt64 = 0
    @BigSyncBackgroundActor
    internal var accountRequestRetryClock: @Sendable () -> UInt64 = {
        DispatchTime.now().uptimeNanoseconds
    }
    /// In-memory mirror of the current account-scoped durable retry count.
    /// An explicit cancellation stops the active sleep but deliberately keeps
    /// a server-directed floor durable; account replacement rejects and clears
    /// a state belonging to another account.
    @BigSyncBackgroundActor
    internal var consecutiveTransientCloudKitFailures = 0
    @BigSyncBackgroundActor
    internal var consecutiveTokenRecoveryRetries = 0
    @BigSyncBackgroundActor
    internal var preparedZoneIDsInCurrentRun = Set<CKRecordZone.ID>()
    internal var lastUploadPerformedMutations = false
    @BigSyncBackgroundActor
    internal var hasSupersededColdStartPublicationRestoration = false
    
    internal var uploadRetries = 0
    internal var didNotifyUpload = Set<CKRecordZone.ID>()
    internal var synchronizationTask: Task<Void, Never>?
    internal var synchronizationRequestedWhileRunning = false
    internal var synchronizationDrainIsActive = false
    internal var synchronizationDrainDidApplyModelChanges = false
    internal var synchronizationDrainDidImportChanges = false
    private var portActivationRequiresWorkerRestart = false
    private var synchronizationWaiters = [
        UUID: CheckedContinuation<SynchronizationResult, Error>
    ]()
    private var synchronizationFailureHandlers = [UUID: BigSyncSynchronizationFailureHandler]()
    private var lastSynchronizationProgressStage: String?
    private var activeRunCallbackCount = 0
#if DEBUG
    /// Test-only compatibility seam for older focused fixtures that construct
    /// the transport before their fake adapter. Production clients bind their
    /// one zone in the initializer and can never rebind it.
    internal func _allowRecordZoneRebindingForTesting() {
        precondition(modelAdapterDictionary.isEmpty)
        allowsRecordZoneRebindingForTesting = true
    }

    internal var _testActiveRunCallbackCount: Int {
        activeRunCallbackCount
    }
#endif
    private var runCallbackWaiters = [CheckedContinuation<Void, Never>]()
    private var attemptCallbackContinuations = [
        UUID: [
            UUID: AsyncThrowingStream<Void, Error>.Continuation
        ]
    ]()

    internal var lastDatabaseChangesEmptyAt: Date?
    internal var lastZoneChangesEmptyAt: Date?
    internal let changeRequestProcessor = ChangeRequestProcessor()
    internal var synchronizationAttemptID = UUID()
    internal var synchronizationRunID = UUID()
    internal var activeRunContext: RunContext?
    internal var activeReceiptAuthorizationID: UUID?
    private var reservedReceiptAuthorizationID: UUID?
    /// Non-nil only for the attempt currently performing the durable
    /// change-feed migration.  Adapter state remains the source of truth for
    /// per-zone provenance; this value merely fences the orchestration.
    internal var activeChangeFeedMigration: ChangeFeedMigrationState?
 
    internal let logger: Logging.Logger
    public let accountReplacementPolicy: BigSyncCloudAccountReplacementPolicy
    internal let initialReplicaBindingAdmissionHandler:
        BigSyncBackgroundWorkerConfiguration
            .InitialReplicaBindingAdmissionHandler?
    
    /// Default number of records to send in an upload operation.
    public nonisolated static let defaultInitialBatchSize = 300
    public nonisolated static let maxBatchSize = 400 // Apple's suggestion is 400
    
    /// Initializes a newly allocated synchronizer.
    /// - Parameters:
    ///   - identifier: Identifier for the `QSCloudKitSynchronizer`.
    ///   - containerIdentifier: Identifier of the iCloud container to be used. The application must have the right entitlements to be able to access this container.
    ///   - database: Private CloudKit Database. BigSyncKit supports one
    ///     private-zone adapter per synchronizer.
    ///   - keyValueStore: Object conforming to KeyValueStore (`UserDefaultsAdapter`, for example)
    /// - Returns: Initialized synchronizer or `nil` if no iCloud container can be found with the provided identifier.
    public init(
        identifier: String,
        containerIdentifier: String,
        database: CloudKitDatabaseAdapter,
        recordZoneID: CKRecordZone.ID,
        durableStateRecordZoneID: CKRecordZone.ID? = nil,
        keyValueStore: KeyValueStore = UserDefaultsAdapter(userDefaults: UserDefaults.standard),
        compatibilityVersion: Int = 0,
        accountIdentifierProvider: AccountIdentifierProvider? = nil,
        accountStatusProvider: AccountStatusProvider? = nil,
        progressHandler: ProgressHandler? = nil,
        changeFeed: (any CloudKitChangeFeed)? = nil,
        subscriptionStore: (any CloudKitSubscriptionStore)? = nil,
        zoneStore: (any CloudKitZoneStore)? = nil,
        recordStore: (any CloudKitRecordStore)? = nil,
        backupDetectionBaseURL: URL? = nil,
        initialReplicaBindingAdmissionHandler:
            BigSyncBackgroundWorkerConfiguration
                .InitialReplicaBindingAdmissionHandler? = nil,
        accountReplacementPolicy: BigSyncCloudAccountReplacementPolicy =
            .serverReconciliation,
        logger: Logging.Logger
    ) {
        precondition(
            database.databaseScope == .private,
            "BigSyncKit supports exactly one adapter in one private CloudKit record zone"
        )
        precondition(
            !containerIdentifier.isEmpty,
            "BigSyncKit requires an explicit CloudKit container identifier so durable state cannot collide across containers"
        )
        self.identifier = identifier
        self.containerIdentifier = containerIdentifier
        self.recordZoneID = recordZoneID
        self.database = database
        let durableStateZoneID = durableStateRecordZoneID ?? recordZoneID
        self.durableStateNamespace = Self.makeDurableStateNamespace(
            identifier: identifier,
            containerIdentifier: containerIdentifier,
            databaseScope: database.databaseScope,
            recordZoneID: durableStateZoneID
        )
        self.keyValueStore = keyValueStore
        self.compatibilityVersion = compatibilityVersion
        if let accountIdentifierProvider {
            self.accountIdentifierProvider = accountIdentifierProvider
        } else {
            self.accountIdentifierProvider = {
                let configuration = CKOperation.Configuration()
                configuration.timeoutIntervalForRequest = 15
                configuration.timeoutIntervalForResource = 20
                let container = CKContainer(identifier: containerIdentifier)
                return try await container.configuredWith(
                    configuration: configuration
                ) { configuredContainer in
                    try await awaitCancellableCloudKitCallback(
                        timeoutNanoseconds: 20_000_000_000
                    ) { completion in
                        configuredContainer.fetchUserRecordID { recordID, error in
                            if let error {
                                completion(.failure(error))
                            } else if let recordID {
                                completion(.success(recordID.recordName))
                            } else {
                                completion(.failure(
                                    OneOffRecordZoneResetError.cloudKitAccountUnavailable
                                ))
                            }
                        }
                    }
                }
            }
        }
        if let accountStatusProvider {
            self.accountStatusProvider = accountStatusProvider
        } else {
            self.accountStatusProvider = {
                let configuration = CKOperation.Configuration()
                configuration.timeoutIntervalForRequest = 15
                configuration.timeoutIntervalForResource = 20
                let container = CKContainer(identifier: containerIdentifier)
                return try await container.configuredWith(
                    configuration: configuration
                ) { configuredContainer in
                    try await configuredContainer.accountStatus()
                }
            }
        }
        self.progressHandler = progressHandler ?? { _ in }
        self.backupDetectionBaseURL = backupDetectionBaseURL
        self.allowsDisposableZoneDeletion = false
        guard #available(iOS 15.0, macOS 12.0, watchOS 8.0, *),
              let resolvedChangeFeed = changeFeed ?? (database as? any CloudKitChangeFeed) else {
            preconditionFailure("CloudKitSynchronizer requires an async CloudKitChangeFeed")
        }
        self.changeFeed = resolvedChangeFeed
        guard let resolvedSubscriptionStore = subscriptionStore
            ?? (database as? any CloudKitSubscriptionStore) else {
            preconditionFailure(
                "CloudKitSynchronizer requires an async CloudKitSubscriptionStore"
            )
        }
        self.subscriptionStore = resolvedSubscriptionStore
        guard let resolvedZoneStore = zoneStore
            ?? (database as? any CloudKitZoneStore) else {
            preconditionFailure(
                "CloudKitSynchronizer requires an async CloudKitZoneStore"
            )
        }
        self.zoneStore = resolvedZoneStore
        guard let resolvedRecordStore = recordStore
            ?? (database as? any CloudKitRecordStore) else {
            preconditionFailure(
                "CloudKitSynchronizer requires an async CloudKitRecordStore"
            )
        }
        self.recordStore = resolvedRecordStore
        self.initialReplicaBindingAdmissionHandler =
            initialReplicaBindingAdmissionHandler
        self.accountReplacementPolicy = accountReplacementPolicy
        self.logger = logger
        super.init()

        accountChangeObserver = NotificationCenter.default.addObserver(
            forName: .CKAccountChanged,
            object: nil,
            queue: nil
        ) { [weak self] _ in
            // The notification can arrive while the background actor is busy.
            // Revoke leases before queuing the durable invalidation work.
            self?.accountScopeAuthorityFence.poison()
            Task { @BigSyncBackgroundActor [weak self] in
                guard let self else { return }
#if DEBUG
                // Bind the one-shot completion to the next observer task
                // that starts. Looking up the handler in defer would let an
                // older suspended task consume a newly registered handler.
                let observerDidFinish = _testAccountChangeObserverDidFinishHandler
                _testAccountChangeObserverDidFinishHandler = nil
                defer { observerDidFinish?() }
#endif
                // Revoke run ownership before application invalidation can
                // suspend and allow actor reentrancy.
                accountValidationRequired = true
                cancelSynchronization()
                queueAccountScopeInvalidation(.accountChanged)
                do {
                    try await performPendingAccountScopeInvalidation()
                } catch {
                    logger.error(
                        "QSCloudKitSynchronizer >> Failed to invalidate account-scoped authority: \(error)"
                    )
                    return
                }
                // CloudKit's account-change contract requires a fresh account
                // validation. This entry point performs no record/zone work
                // until the new account identity has been established.
                if modelAdapterDictionary.count == 1 {
                    beginSynchronization()
                }
            }
        }
        
        do {
            let result = try BackupDetection.run(
                store: keyValueStore,
                namespace: durableStateNamespace,
                sharedSentinelBaseURL: backupDetectionBaseURL
            )
            refreshBackupRestoreRequirement()
            if result == .restoredFromBackup || backupRestoreDetected {
                accountScopeAuthorityFence.poison()
                clearDeviceIdentifier()
                try invalidateAccountScopeLeaseDurably()
                queueAccountScopeInvalidation(.restoreDetected)
            }
        } catch {
            accountScopeAuthorityFence.poison()
            backupDetectionError = error
            logger.error("QSCloudKitSynchronizer >> Backup detection failed: \(error)")
        }
        
//        Task {
//            ChangeRequestProcessor.shared.logger = logger
//        }
    }

#if DEBUG
    @BigSyncBackgroundActor
    internal var _testAccountChangeObserverDidFinishHandler: (() -> Void)?

    @BigSyncBackgroundActor
    internal var processKillCheckpointHandler:
        BigSyncBackgroundWorkerConfiguration.ProcessKillCheckpointHandler?

    /// Test-only capability for an isolated synchronizer with a disposable
    /// CloudKit zone. Production construction always leaves deletion disabled.
    internal func _enableDisposableZoneDeletionForTesting() {
        allowsDisposableZoneDeletion = true
    }
#endif

    @BigSyncBackgroundActor
    internal func reportProgress(_ checkpoint: String) {
        if !synchronizationFailureHandlers.isEmpty {
            lastSynchronizationProgressStage = checkpoint
        }
        progressHandler(checkpoint)
    }

    internal var isChangeFeedMigrationActive: Bool {
        activeChangeFeedMigration != nil
    }

    internal var isEncryptedDataResetRecoveryActive: Bool {
        activeChangeFeedMigration?.mode == .encryptedDataReset
    }

    internal func markConfiguredZoneEstablished(
        _ zoneID: CKRecordZone.ID,
        accountScopeIdentifier: String,
        validating context: RunContext? = nil
    ) throws {
        var state = try storedZoneLifecycleState(
            zoneID,
            accountScopeIdentifier: accountScopeIdentifier
        ) ?? baseZoneLifecycleState(
            zoneID,
            accountScopeIdentifier: accountScopeIdentifier
        )
        if state["established"] as? Bool == true {
            if let context { try checkSynchronizationAttempt(context.attemptID) }
            return
        }
        state["established"] = true
        try persistZoneLifecycleState(
            state,
            zoneID: zoneID,
            accountScopeIdentifier: accountScopeIdentifier,
            validating: context
        )
        if let context { try checkRunContext(context) }
    }

    internal func markConfiguredZoneTerminal(
        _ zoneID: CKRecordZone.ID,
        kind: CloudKitZoneDeletionKind,
        accountScopeIdentifier: String,
        observedAt: Date = Date()
    ) throws {
        // A database-history deletion event is itself durable proof that the
        // zone existed. All deletion kinds are terminal for production sync:
        // preserve the concrete reason and never silently recreate the zone
        // from possibly stale local objects.
        var state = baseZoneLifecycleState(
            zoneID,
            accountScopeIdentifier: accountScopeIdentifier
        )
        state["established"] = true
        state["terminal"] = kind.rawValue
        state["terminalObservedAt"] = observedAt
        try persistZoneLifecycleState(
            state,
            zoneID: zoneID,
            accountScopeIdentifier: accountScopeIdentifier
        )
    }

    internal func configuredZoneIsEstablished(_ zoneID: CKRecordZone.ID) throws -> Bool {
        guard let context = activeRunContext else { return false }
        return try storedZoneLifecycleState(
            zoneID,
            accountScopeIdentifier: context.accountScopeIdentifier
        )?["established"] as? Bool == true
    }

    internal func configuredZoneIsTerminal(_ zoneID: CKRecordZone.ID) throws -> Bool {
        try configuredZoneTerminalState(zoneID) != nil
    }

    internal func configuredZoneTerminalState(
        _ zoneID: CKRecordZone.ID
    ) throws -> CloudKitTerminalZoneState? {
        guard let context = activeRunContext,
              let state = try storedZoneLifecycleState(
                zoneID,
                accountScopeIdentifier: context.accountScopeIdentifier
              ),
              let rawKind = state["terminal"] as? String else {
            return nil
        }
        let deletionKind = CloudKitZoneDeletionKind(rawValue: rawKind)
            ?? .unknown
        let observedAt = state["terminalObservedAt"] as? Date ?? .distantPast
        return CloudKitTerminalZoneState(
            zoneName: zoneID.zoneName,
            ownerName: zoneID.ownerName,
            deletionKind: deletionKind,
            observedAt: observedAt
        )
    }

    internal func clearConfiguredZoneTerminal(
        _ zoneID: CKRecordZone.ID,
        accountScopeIdentifier: String,
        resetEstablished: Bool = false
    ) throws {
        guard var state = try storedZoneLifecycleState(
            zoneID,
            accountScopeIdentifier: accountScopeIdentifier
        ) else { return }
        state.removeValue(forKey: "terminal")
        state.removeValue(forKey: "terminalObservedAt")
        if resetEstablished {
            state["established"] = false
        }
        try persistZoneLifecycleState(
            state,
            zoneID: zoneID,
            accountScopeIdentifier: accountScopeIdentifier
        )
    }

    private func zoneLifecycleStateKey(
        _ zoneID: CKRecordZone.ID,
        accountScopeIdentifier: String
    ) -> String {
        durableStateKey(
            "ZoneLifecycle.v3.\(accountScopeIdentifier).\(zoneID.ownerName).\(zoneID.zoneName)"
        )
    }

    private func baseZoneLifecycleState(
        _ zoneID: CKRecordZone.ID,
        accountScopeIdentifier: String
    ) -> [String: Any] {
        [
            "version": 3,
            "accountScopeIdentifier": accountScopeIdentifier,
            "zoneOwnerName": zoneID.ownerName,
            "zoneName": zoneID.zoneName,
        ]
    }

    private func storedZoneLifecycleState(
        _ zoneID: CKRecordZone.ID,
        accountScopeIdentifier: String
    ) throws -> [String: Any]? {
        guard let state = try keyValueStore.bigSyncDurableObject(forKey: zoneLifecycleStateKey(
            zoneID,
            accountScopeIdentifier: accountScopeIdentifier
        )) as? [String: Any],
        (state["version"] as? NSNumber)?.intValue == 3,
        state["accountScopeIdentifier"] as? String == accountScopeIdentifier,
        state["zoneOwnerName"] as? String == zoneID.ownerName,
        state["zoneName"] as? String == zoneID.zoneName else {
            return nil
        }
        return state
    }

    private func persistZoneLifecycleState(
        _ state: [String: Any],
        zoneID: CKRecordZone.ID,
        accountScopeIdentifier: String,
        validating context: RunContext? = nil
    ) throws {
        let key = zoneLifecycleStateKey(
            zoneID,
            accountScopeIdentifier: accountScopeIdentifier
        )
        let previousValue = try keyValueStore.bigSyncDurableObject(forKey: key)
        // Reading existing state can reenter the owner. Recheck the exact
        // run after those reads, then serialize only the marker mutation
        // against synchronous account notifications. Keep binding reads and
        // durability verification outside the commit's critical section.
        let generation: UInt64?
        if let context {
            guard accountScopeIdentifier == context.accountScopeIdentifier,
                  let authorized = accountScopeAuthorityFence.authorizedInvalidationGenerationSnapshot
            else { throw CancellationError() }
            try checkRunContext(context)
            generation = authorized
        } else {
            generation = nil
        }
        do {
            if let generation {
                guard try accountScopeAuthorityFence.withAuthorizedInvalidationGeneration(generation, {
                    try Task.checkCancellation()
                    try keyValueStore.bigSyncSetDurably(value: state, forKey: key)
                    return true
                }) == true else { throw CancellationError() }
            } else {
                try keyValueStore.bigSyncSetDurably(value: state, forKey: key)
            }
            guard let persisted = try storedZoneLifecycleState(
                zoneID,
                accountScopeIdentifier: accountScopeIdentifier
            ), NSDictionary(dictionary: persisted).isEqual(to: state) else {
                throw ChangeFeedMigrationPersistenceError.stateNotDurable
            }
        } catch is CancellationError {
            throw CancellationError()
        } catch {
            restoreLegacyRecoveryValue(previousValue, forKey: key)
            throw ChangeFeedMigrationPersistenceError.stateNotDurable
        }
    }

    private func restoreLegacyRecoveryValue(_ value: Any?, forKey key: String) {
        // Legacy stores mutate their in-process dictionary before synchronize
        // can report failure. Restore that view without bypassing an atomic
        // DurableKeyValueStore's own publication/error latch.
        guard !(keyValueStore is any DurableKeyValueStore) else { return }
        if let value { keyValueStore.set(value: value, forKey: key) }
        else { keyValueStore.removeObject(forKey: key) }
        _ = keyValueStore.synchronize?()
    }

    deinit {
        if let accountChangeObserver {
            NotificationCenter.default.removeObserver(accountChangeObserver)
        }
    }
    
    fileprivate var _deviceIdentifier: String!
    @BigSyncBackgroundActor
    var deviceIdentifier: String {
        if _deviceIdentifier == nil {
            // This is an optimization tag, not durable client identity. Keeping
            // it across launches lets a restored backup suppress newer records
            // written by the original installation while still advancing its
            // cursor. A process-scoped value filters only the current process's
            // immediate post-upload echo.
            _deviceIdentifier = UUID().uuidString
        }
        return _deviceIdentifier
    }
    
    internal func clearDeviceIdentifier() {
        // The modern transport's echo tag is deliberately process-scoped.
        // Do not mutate the obsolete persisted key: it is never read, and a
        // best-effort deletion must not introduce a durable-state failure into
        // an otherwise unrelated recovery transaction.
        _deviceIdentifier = nil
    }
    
    /// Resets synchronization metadata after crossing the cancellation barrier.
    ///
    /// This remains internal because a metadata-only reset outside the fenced
    /// change-feed migration can rediscover established local objects as new and
    /// re-upload them. Internal recovery flows call it only after establishing
    /// exclusive attempt ownership.
    @BigSyncBackgroundActor
    internal func resetSyncCaches(
        cancelSynchronization _: Bool,
        includingAdapters: Bool = true
    ) async throws {
        await cancelSynchronizationAndWait()
        try await resetSyncCachesOwnedByCurrentFlow(
            includingAdapters: includingAdapters
        )
    }

    @BigSyncBackgroundActor
    internal func prepareForDatasetConflictResolution(
        mode: BigSyncDatasetConflictResolutionMode
    ) async throws {
        // Resolve account scope BEFORE cancelling/wiping caches so an offline
        // `accountIdentifierProvider()` failure cannot wipe local tracking or
        // leave adapters stranded cancelled without persisting migration state.
        var resolvedScope: String?
        if let activeLease = try? accountScopeLease() {
            resolvedScope = activeLease.accountScopeIdentifier
        } else if !accountScopeAuthorityFence.requiresGenerationRotation,
                  backupDetectionError == nil,
                  !backupRestoreDetected,
                  pendingAccountScopeInvalidation == nil,
                  let persistedLease = try? readAccountScopeLeaseDurably().lease {
            resolvedScope = persistedLease.accountScopeIdentifier
        }
        if resolvedScope == nil || resolvedScope?.isEmpty == true {
            let accountIdentifier = try await accountIdentifierProvider()
            resolvedScope = Self.accountScopeIdentifier(for: accountIdentifier)
        }
        guard let scope = resolvedScope, !scope.isEmpty else {
            throw OneOffRecordZoneResetError.cloudKitAccountUnavailable
        }

        await cancelSynchronizationAndWait()
        preparedZoneIDsInCurrentRun.removeAll()
        activeChangeFeedMigration = nil

        let stateKey = durableStateKey(
            "ChangeFeedMigration.v\(ChangeFeedMigrationState.version).\(scope).\(recordZoneID.ownerName).\(recordZoneID.zoneName)"
        )
        let existingPropertyList = try keyValueStore.bigSyncDurableObject(forKey: stateKey) as? [String: Any]
        let existingState = existingPropertyList.flatMap {
            ChangeFeedMigrationState(
                key: stateKey,
                propertyList: $0,
                accountScopeIdentifier: scope,
                zoneID: recordZoneID
            )
        }
        let previousEpoch = existingState?.epoch
            ?? (ChangeFeedMigrationState.initialEpoch - 1)
        let resetMode: ChangeFeedResetMode = switch mode {
        case .adoptRemote: .serverReconciliation
        case .replaceRemoteWithLocal: .localDatasetRebootstrap
        }
        // Carry any pending backup-restore event identifier into
        // `.localDatasetRebootstrap` so `prepareRestoredBackupRecoveryIfNeeded`
        // does not downgrade it to `.backupRestore` (which would drop restored
        // local mutations instead of uploading them to the newly reset zone).
        let carriedRestoreEventIdentifier: String?
        if resetMode == .localDatasetRebootstrap,
           BackupDetection.restoreResetIsRequired(
            namespace: durableStateNamespace,
            sharedSentinelBaseURL: backupDetectionBaseURL
           ) {
            carriedRestoreEventIdentifier = BackupDetection.restoreResetEventIdentifier(
                namespace: durableStateNamespace,
                sharedSentinelBaseURL: backupDetectionBaseURL
            )
        } else {
            carriedRestoreEventIdentifier = nil
        }
        let requested = ChangeFeedMigrationState(
            key: stateKey,
            accountScopeIdentifier: scope,
            zoneID: recordZoneID,
            epoch: max(previousEpoch + 1, ChangeFeedMigrationState.initialEpoch),
            mode: resetMode,
            phase: .requested,
            backupRestoreEventIdentifier: carriedRestoreEventIdentifier
        )
        try clearConfiguredZoneTerminal(
            recordZoneID,
            accountScopeIdentifier: scope,
            resetEstablished: true
        )
        try persistChangeFeedMigrationState(requested)
        // Keep adapters cancelled until the caller finishes wiping/rebuilding
        // local Realms and starts the next `synchronizeCloudKit()` run, so live
        // Realm observers cannot forward doomed local mutations into persistence
        // between cache reset and local Realm cleanup/rebuild.
        try await resetSyncCachesOwnedByCurrentFlow(
            includingAdapters: true,
            resumeAdapters: false
        )
    }

    @BigSyncBackgroundActor
    private func resetSyncCachesOwnedByCurrentFlow(
        includingAdapters: Bool,
        resumeAdapters: Bool = true
    ) async throws {
        clearDeviceIdentifier()
        try resetDatabaseToken()
        resetActiveTokens()
        lastDatabaseChangesEmptyAt = nil

        if includingAdapters {
            for adapter in modelAdapters {
                try await adapter.resetSyncCaches()
                if resumeAdapters {
                    try await adapter.unsetCancellation()
                }
            }
        }
    }

    @BigSyncBackgroundActor
    private func refreshBackupRestoreRequirement() {
        backupRestoreDetected = BackupDetection.restoreResetIsRequired(
            namespace: durableStateNamespace,
            sharedSentinelBaseURL: backupDetectionBaseURL
        )
    }

    @BigSyncBackgroundActor
    private func prepareRestoredBackupRecoveryIfNeeded(
        context: RunContext
    ) async throws {
        refreshBackupRestoreRequirement()
        guard backupRestoreDetected else {
            return
        }
        guard let restoreEventIdentifier = BackupDetection
            .restoreResetEventIdentifier(
            namespace: durableStateNamespace,
            sharedSentinelBaseURL: backupDetectionBaseURL
        ) else {
            // An unreadable event remains restore evidence, but cannot safely
            // identify an idempotent recovery epoch.
            throw CocoaError(.fileReadCorruptFile)
        }

        try await revalidateRunContext(context)
        // Do not reset adapter tracking here. The durable migration activates
        // provenance before clearing tracking, so a restored local object that
        // has since been deleted remotely cannot be rediscovered as new work.
        clearDeviceIdentifier()
        try resetDatabaseToken()
        resetActiveTokens()
        try clearAllStoredSubscriptionIDs()
        clearPersistedTransientRetryState()
        lastDatabaseChangesEmptyAt = nil
        try requestChangeFeedRecovery(
            context: context,
            mode: .backupRestore,
            backupRestoreEventIdentifier: restoreEventIdentifier
        )
        guard let recovery = try storedChangeFeedMigrationState(for: context),
              recovery.phase != .completed,
              (recovery.mode == .backupRestore
               || ((recovery.mode == .encryptedDataReset
                    || recovery.mode == .localDatasetRebootstrap)
                   && recovery.backupRestoreEventIdentifier == restoreEventIdentifier)) else {
            // The restore event remains on disk. Do not recreate upload state
            // or acknowledge recovery unless its migration envelope can be
            // read back from the client's durable store.
            throw CocoaError(.fileWriteUnknown)
        }
        // The restore event and its migration envelope are now both durable.
        // A terminal marker copied from the backup is sync metadata, not fresh
        // server evidence, so it must not fence the reconciliation it requested.
        // If the nil-token feed observes a current deletion, that event records
        // a new terminal marker and aborts before migration completion.
        try clearConfiguredZoneTerminal(
            recordZoneID,
            accountScopeIdentifier: context.accountScopeIdentifier,
            resetEstablished: true
        )
        try await revalidateRunContext(context)
    }

    /// Retries construction-time backup detection before this attempt obtains
    /// an account lease or creates a run context. A restored process must first
    /// revoke the copied lease and let the application fence its copied domain
    /// authority; only a subsequent fresh account validation may continue.
    @BigSyncBackgroundActor
    private func retryBackupDetectionBeforeAccountValidationIfNeeded(
        attemptID: UUID
    ) async throws {
        guard backupDetectionError != nil else { return }
        let result = try BackupDetection.run(
            store: keyValueStore,
            namespace: durableStateNamespace,
            sharedSentinelBaseURL: backupDetectionBaseURL
        )
        refreshBackupRestoreRequirement()
        guard result == .restoredFromBackup || backupRestoreDetected else {
            backupDetectionError = nil
            return
        }

        clearDeviceIdentifier()
        try invalidateAccountScopeLeaseDurably()
        accountValidationRequired = true
        queueAccountScopeInvalidation(.restoreDetected)
        try await performPendingAccountScopeInvalidation()
        try checkSynchronizationAttempt(attemptID)
        // Clear only after both authority barriers completed. A failed durable
        // invalidation or cancelled handler is retried idempotently next time.
        backupDetectionError = nil
    }

    @BigSyncBackgroundActor
    private func completeRestoredBackupRecoveryIfNeeded(
        expectedEventIdentifier: String? = nil
    ) throws {
        refreshBackupRestoreRequirement()
        guard backupRestoreDetected else { return }
        guard let expectedEventIdentifier = try expectedEventIdentifier
            ?? activeChangeFeedMigration?.backupRestoreEventIdentifier
            ?? activeRunContext.flatMap({ context in
                try storedChangeFeedMigrationState(for: context)?
                    .backupRestoreEventIdentifier
            }) else {
            throw CocoaError(.fileReadCorruptFile)
        }
        try BackupDetection.markRestoreResetCompleted(
            namespace: durableStateNamespace,
            expectedEventIdentifier: expectedEventIdentifier,
            sharedSentinelBaseURL: backupDetectionBaseURL
        )
        refreshBackupRestoreRequirement()
        guard !backupRestoreDetected else {
            throw CocoaError(.fileWriteUnknown)
        }
    }

    // MARK: - Public

    /// Synchronize data with CloudKit.
    /// - Parameter onFailure: Block that receives an error if the synchronization stopped due to a failure. Could be a `SyncError`, `CKError`, or any other error found during synchronization.
    @BigSyncBackgroundActor
    @objc public func beginSynchronization() { //onFailure: ((Error) -> ())?) {
        precondition(
            modelAdapterDictionary.count == 1,
            "BigSyncKit requires exactly one model adapter before synchronization"
        )
        guard !portActivationRequiresWorkerRestart else { return }
        guard !syncing else {
            synchronizationRequestedWhileRunning = true
            return
        }

        logger.info("QSCloudKitSynchronizer >> Begin synchronization...")
        if !synchronizationDrainIsActive {
            synchronizationDrainIsActive = true
            consecutiveTokenRecoveryRetries = 0
            synchronizationDrainDidImportChanges = false
            synchronizationDrainDidApplyModelChanges = false
            synchronizationDrainMode = syncMode
        }
        cancelSync = false
        syncing = true
        retrySleepUntil = nil
        let accountValidationFenceGeneration =
            accountScopeAuthorityFence.invalidationGenerationSnapshot
        let attemptID = UUID()
        synchronizationAttemptID = attemptID
        activeRunContext = nil
        activeReceiptAuthorizationID = nil
        reservedReceiptAuthorizationID = nil
        lastSynchronizationProgressStage = nil

        synchronizationTask?.cancel()
        // Synchronization is deferrable user-data work, but it must still make
        // progress under sustained system load. `.background` cooperative
        // tasks can be starved indefinitely; utility QoS preserves energy
        // intent without making CloudKit work user-interactive.
        synchronizationTask = Task(priority: .utility) { @BigSyncBackgroundActor [weak self] in
            guard let self else { return }
#if DEBUG
            let diagnosticCorrelationID = BigSyncDebugDiagnostics.currentOrNewCorrelationID()
            let diagnosticStartedAt = DispatchTime.now().uptimeNanoseconds
            BigSyncDebugDiagnostics.record(.syncWorkerStarted, correlationID: diagnosticCorrelationID)
            defer {
                BigSyncDebugDiagnostics.record(
                    .syncWorkerSettled,
                    correlationID: diagnosticCorrelationID,
                    elapsedMilliseconds: (DispatchTime.now().uptimeNanoseconds - diagnosticStartedAt) / 1_000_000
                )
            }
#endif
            // Each actual Realm write owns its assertion through rollback or
            // commit settlement, including writes in unstructured callbacks.
            // A waiter or orchestration task may finish independently.
            await RealmWriteExecutionProtection.$acquire.withValue({
                try await BigSyncDurableWriteExecution.acquire()
            }) {
            do {
                await waitForRunCallbacksToFinish()
                try checkSynchronizationAttempt(attemptID)
                // Fail before the first CloudKit/account request if durable
                // local state is corrupt, unreadable, or carries an
                // uncommitted mutation from an earlier attempt. Treating that
                // state as empty could advance a fresh cursor over an old
                // namespace.
                if let durableStore = keyValueStore as? any DurableKeyValueStore {
                    try durableStore.validateDurability()
                }
                try await retryBackupDetectionBeforeAccountValidationIfNeeded(
                    attemptID: attemptID
                )
                try await performPendingAccountScopeInvalidation()
                try await validateAccountAvailabilityIfNeeded(
                    attemptID: attemptID,
                    fenceGeneration: accountValidationFenceGeneration
                )
                let accountIdentifier = try await validateSynchronizationAccount(
                    attemptID: attemptID,
                    fenceGeneration: accountValidationFenceGeneration
                )
                reportProgress("account-identity-validated")
                let replicaBindingGenerationIdentifier = try
                    activeReplicaBindingGenerationIdentifierForRun(
                    accountScopeIdentifier: Self.accountScopeIdentifier(
                        for: accountIdentifier
                    )
                )
                let runID = try await changeRequestProcessor.beginRun {
                    try checkAccountValidationAttempt(
                        attemptID,
                        fenceGeneration: accountValidationFenceGeneration
                    )
                }
                let context = RunContext(
                    attemptID: attemptID,
                    runID: runID,
                    accountIdentifier: accountIdentifier,
                    accountScopeIdentifier: Self.accountScopeIdentifier(
                        for: accountIdentifier
                    ),
                    replicaBindingGenerationIdentifier:
                        replicaBindingGenerationIdentifier
                )
                // Account-change notifications can poison authority from
                // outside this actor. Publish the processor run and context
                // under the same synchronous fence that protects writer commits.
                let didPublishContext =
                    accountScopeAuthorityFence.withAuthorizedInvalidationGeneration(
                        accountValidationFenceGeneration
                    ) {
                        guard synchronizationAttemptID == attemptID,
                              !Task.isCancelled else { return false }
                        synchronizationRunID = runID
                        activeRunContext = context
                        return true
                    } ?? false
                guard didPublishContext else {
                    changeRequestProcessor.reset()
                    throw CancellationError()
                }
                for adapter in modelAdapters {
                    // Cancellation or an actor-owned replacement after context
                    // publication must still fail before adapter activation.
                    try checkRunContext(context)
                    try await adapter.activateTransportNamespace(
                        containerIdentifier: containerIdentifier,
                        databaseScope: database.databaseScope
                    )
                    try checkRunContext(context)
                    try await adapter.activateReplicaBinding(
                        accountScopeIdentifier:
                            context.accountScopeIdentifier,
                        replicaBindingGenerationIdentifier:
                            context.replicaBindingGenerationIdentifier
                    )
                    try checkRunContext(context)
                }
                // A verified restored-backup event invalidates copied sync-only
                // lifecycle markers. Establish its durable reconciliation
                // request before consulting those stale markers. A deletion
                // observed by the fresh nil-token feed will fence the zone
                // again under current server truth.
                try await prepareRestoredBackupRecoveryIfNeeded(context: context)
                let isRestoredBackupRecovery = backupRestoreDetected
                if !isRestoredBackupRecovery,
                   let terminalState = try configuredZoneTerminalState(recordZoneID),
                   !(try hasPendingEncryptedDataResetRecovery(context: context)) {
                    let terminalZoneID = CKRecordZone.ID(
                        zoneName: terminalState.zoneName,
                        ownerName: terminalState.ownerName
                    )
                    if terminalState.deletionKind == .encryptedDataReset {
                        // Repair a process death or durability loss between
                        // observing CloudKit's encrypted reset and publishing
                        // its recovery envelope. User data and journals remain
                        // untouched; the reset begins with a fresh epoch.
                        try requestChangeFeedRecovery(
                            context: context,
                            mode: .encryptedDataReset
                        )
                    } else {
                        throw ChangeFeedMigrationError
                            .establishedZoneUnavailable(
                                terminalZoneID,
                                terminalState.deletionKind
                            )
                    }
                }
                try await waitForPersistedTransientRetryIfNeeded(
                    context: context
                )
                try recordSyncHealth(.syncing, context: context)
                // Subscription identifiers are account-scoped sync metadata.
                // Account validation clears them after an iCloud account
                // change, so ensure the current account has a subscription as
                // part of every attempt. Revalidate the server subscription
                // even when its deterministic ID is cached locally.
                try await subscribeForChangesInDatabase()
                reportProgress("subscription-completed")
                try await revalidateRunContext(context)
                // A cancelled partial/download-only migration must be able
                // to resume its persisted phase. Reset the Realm adapter's
                // cancellation gate without starting normal discovery or
                // journal observation before provenance preparation.
                for adapter in modelAdapters {
                    await adapter.waitForCancellation()
                    try checkRunContext(context)
                    if let realmAdapter = adapter as? RealmSwiftAdapter {
                        try realmAdapter.prepareForFencedMigrationAfterCancellation()
                    }
                }
                try await beginChangeFeedMigrationIfNeeded(context: context)
                try await revalidateRunContext(context)
                reportProgress("change-feed-migration-ready")
                // Migration preparation must precede setup. In recovery modes it
                // activates Realm provenance (and, for backup restore, retires
                // the copied outbox) before setup can scan target objects.
                for adapter in modelAdapters {
                    await adapter.waitForCancellation()
                    try await adapter.unsetCancellation()
                    try checkRunContext(context)
                }
                reportProgress("adapters-ready")
                // A new import attempt makes the previous terminal snapshot
                // stale before its first page can become visible.
                try clearDurablePublicationEvidence()
                hasSupersededColdStartPublicationRestoration = true
                if let handler =
                    synchronizationWillConsumeServerChangesHandler {
                    try await handler(
                        SynchronizationBoundaryContext(
                            context: context,
                            isEncryptedDataResetRecoveryActive:
                                isEncryptedDataResetRecoveryActive
                        )
                    )
                    try await revalidateRunContext(context)
                }
                try Task.checkCancellation()
                await performSynchronization()
            } catch {
                guard synchronizationAttemptID == attemptID else { return }
                await failSynchronization(error: error, for: attemptID)
            }
            }
        }
    }

    /// Starts synchronization, coalesces with any in-flight request, and returns
    /// only after the full fetch/import/upload drain has finished.
    @BigSyncBackgroundActor
    public func synchronize() async throws -> SynchronizationResult {
        try await synchronize(failureHandler: nil)
    }

    @BigSyncBackgroundActor
    internal func synchronize(
        failureHandler: BigSyncSynchronizationFailureHandler?,
        admitRequest: @BigSyncBackgroundActor () -> Bool = { true }
    ) async throws -> SynchronizationResult {
        guard !portActivationRequiresWorkerRestart else {
            let error = BigSyncCloudAccountPortError.workerRestartRequired
            failureHandler?(failureDiagnostic(
                error: error, category: .failed, requestIdentifier: UUID()
            ))
            throw error
        }
        precondition(
            modelAdapterDictionary.count == 1,
            "BigSyncKit requires exactly one model adapter before synchronization"
        )
        let requestID = UUID()
        return try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { continuation in
                // No suspension between the worker handing off its wakeups
                // and the drain taking ownership of this request.
                guard !Task.isCancelled, admitRequest() else {
                    continuation.resume(throwing: CancellationError())
                    return
                }
                synchronizationWaiters[requestID] = continuation
                synchronizationFailureHandlers[requestID] = failureHandler
                beginSynchronization()
            }
        } onCancel: {
            Task { @BigSyncBackgroundActor [weak self] in
                self?.cancelSynchronizationRequest(requestID)
            }
        }
    }

    /// Settle a current attempt even when CancellationError was thrown by an
    /// application hook, or its binding was revoked, without cancelling this
    /// Task. Do not use checkRunContext here: revoked authority is precisely
    /// why this owner must release its waiters. No suspension separates the
    /// ownership test from the existing cancellation cleanup.
    internal func settleCancellationIfCurrentAttempt(_ attemptID: UUID) {
        guard synchronizationAttemptID == attemptID,
              synchronizationDrainIsActive else { return }
        cancelSynchronization(category: .attemptCancellation)
    }

    /// Final settlement owns only its classified account revocation. Health
    /// persistence and its notification must finish before entering this region.
    internal func finishAccountStoppedSynchronization(
        error: Error, attemptID: UUID, context: RunContext?,
        authorityGeneration: UInt64,
        category: CloudKitSyncHealthSnapshot.Category
    ) {
        guard synchronizationAttemptID == attemptID else { return }
        // External poison wins even if it crossed the caller's last check.
        guard !Task.isCancelled, !cancelSync,
              accountScopeAuthorityFence.poison(
                requiresGenerationRotation: false,
                ifInvalidationGenerationMatches: authorityGeneration
              ) else {
            settleCancellationIfCurrentAttempt(attemptID)
            return
        }
        // No suspension or application callout occurs between revocation and
        // retirement. The drain captures its waiters before delivering handlers;
        // a handler-admitted successor owns every subsequent state mutation.
        // Rotate the existing attempt fence before clearing its context: an
        // old callback must not regain prevalidation admission through nil.
        synchronizationAttemptID = UUID()
        cancelAttemptCallbacks(for: attemptID)
        changeRequestProcessor.reset()
        cancelledDueToUnauthentication = category == .notAuthenticated
        accountValidationRequired = true
        activeRunContext = nil
        activeAccountValidationAuthority = nil
        activeReceiptAuthorizationID = nil
        reservedReceiptAuthorizationID = nil
        activeChangeFeedMigration = nil
        preparedZoneIDsInCurrentRun.removeAll()
        syncing = false
        synchronizationTask = nil
        retrySleepUntil = nil
        finishSynchronizationDrain(
            with: .failure(error),
            failureAttemptIdentifier: attemptID,
            failureRunIdentifier: context?.runID
        )
    }

    private func cancelSynchronizationRequest(_ requestID: UUID) {
        guard let waiter = synchronizationWaiters.removeValue(forKey: requestID) else { return }
        let handler = synchronizationFailureHandlers.removeValue(forKey: requestID)
        handler?(failureDiagnostic(
            error: CancellationError(), category: .requestCancellation, requestIdentifier: requestID
        ))
        waiter.resume(throwing: CancellationError())
    }

    private func failureDiagnostic(
        error: Error, category: BigSyncSynchronizationFailure.Category,
        requestIdentifier: UUID, attemptIdentifier: UUID? = nil,
        runIdentifier: UUID? = nil
    ) -> BigSyncSynchronizationFailure {
        BigSyncSynchronizationFailure(
            category: category, requestIdentifier: requestIdentifier,
            attemptIdentifier: attemptIdentifier ?? synchronizationAttemptID,
            runIdentifier: runIdentifier ?? activeRunContext?.runID,
            lastProgressStage: lastSynchronizationProgressStage, error: error
        )
    }

    /// Checks that an asynchronous callback still belongs to the active sync.
    ///
    /// CloudKit callbacks and adapter calls can suspend the global actor. A
    /// cancellation or account change may start a newer attempt while they are
    /// suspended, so checking only when a callback first enters is insufficient.
    internal func checkSynchronizationAttempt(_ attemptID: UUID) throws {
        try Task.checkCancellation()
        guard synchronizationAttemptID == attemptID, !cancelSync else {
            throw CancellationError()
        }
        // Before account validation there is deliberately no active RunContext:
        // a poisoned fence is exactly why the attempt must validate/reconcile.
        // Once a context has been published, synchronous account poison revokes
        // every continuation immediately, before actor-isolated cancellation
        // can rotate the attempt or set cancelSync.
        if activeRunContext?.attemptID == attemptID,
           accountScopeAuthorityFence.rejectsAuthority {
            throw CancellationError()
        }
    }

    internal func checkRunContext(_ context: RunContext) throws {
        try checkSynchronizationAttempt(context.attemptID)
        guard activeRunContext == context,
              synchronizationRunID == context.runID else {
            throw CancellationError()
        }
        if let expectedBinding =
            context.replicaBindingGenerationIdentifier {
            guard let binding = try BigSyncReplicaBindingStateStore.load(
                store: keyValueStore,
                key: replicaBindingStateKey
            ), binding.pendingPort == nil,
            binding.activeGenerationIdentifier == expectedBinding,
            binding.activeAccountScopeIdentifier
                == context.accountScopeIdentifier else {
                throw CancellationError()
            }
            // Loading the binding calls into the injected store. A valid
            // buffered binding cannot revive ownership retired by that callout.
            try checkSynchronizationAttempt(context.attemptID)
            guard activeRunContext == context,
                  synchronizationRunID == context.runID else {
                throw CancellationError()
            }
        }
    }

    /// Revalidates application work performed from the pre-inbound callback
    /// against this synchronizer's exact active run and durable replica
    /// binding. This intentionally performs no network request: the enclosing
    /// synchronization revalidates the CloudKit account after the callback,
    /// while callers use this check on both sides of their own suspension.
    internal func validateBoundaryContext(
        _ context: SynchronizationBoundaryContext
    ) throws {
        guard let activeRunContext,
              activeRunContext.runID == context.runID,
              activeRunContext.accountScopeIdentifier
                == context.accountScopeIdentifier,
              activeRunContext.replicaBindingGenerationIdentifier
                == context.replicaBindingGenerationIdentifier else {
            throw CancellationError()
        }
        try checkRunContext(activeRunContext)
    }

    /// Revalidates application work performed from the terminal
    /// prepublication callback. See the synchronization-boundary overload for
    /// the account and suspension contract.
    internal func validateBoundaryContext(
        _ context: PrepublicationBoundaryContext
    ) throws {
        guard let activeRunContext,
              activeRunContext.runID == context.runID,
              activeRunContext.accountScopeIdentifier
                == context.accountScopeIdentifier,
              activeRunContext.replicaBindingGenerationIdentifier
                == context.replicaBindingGenerationIdentifier else {
            throw CancellationError()
        }
        try checkRunContext(activeRunContext)
    }

    /// Revalidates the exact CloudKit account as well as the active run and
    /// durable replica binding. Application callbacks use this immediately
    /// before an irreversible local mutation after suspended CloudKit work.
    internal func revalidateBoundaryContext(
        _ context: SynchronizationBoundaryContext
    ) async throws {
        try validateBoundaryContext(context)
        guard let activeRunContext else {
            throw CancellationError()
        }
        try await revalidateRunContext(activeRunContext)
        try validateBoundaryContext(context)
    }

    /// Terminal-prepublication counterpart of the synchronization-boundary
    /// exact-account revalidation.
    internal func revalidateBoundaryContext(
        _ context: PrepublicationBoundaryContext
    ) async throws {
        try validateBoundaryContext(context)
        guard let activeRunContext else {
            throw CancellationError()
        }
        try await revalidateRunContext(activeRunContext)
        try validateBoundaryContext(context)
    }

    /// Revalidates the account-validation attempt that owns initial dataset
    /// admission. A context manually constructed outside BigSync lacks this
    /// private authority and is rejected.
    internal func revalidateInitialReplicaBindingContext(
        _ context: BigSyncInitialReplicaBindingContext
    ) async throws {
        guard let expectedAccountIdentifier = context.accountIdentifier,
              let validationAttemptID = context.validationAttemptID,
              let authority = activeAccountValidationAuthority,
              authority.attemptID == validationAttemptID else {
            throw CancellationError()
        }
        try checkAccountValidationAttempt(
            validationAttemptID,
            fenceGeneration: authority.fenceGeneration
        )
        try await waitForAccountAdmission(validationAttemptID, fenceGeneration: authority.fenceGeneration)
        try validatePendingReplicaBinding(context)
        let currentAccountIdentifier = try await accountIdentifierProvider()
        try checkAccountValidationAttempt(
            validationAttemptID,
            fenceGeneration: authority.fenceGeneration
        )
        try validatePendingReplicaBinding(context)
        guard currentAccountIdentifier == expectedAccountIdentifier,
              Self.accountScopeIdentifier(for: currentAccountIdentifier)
                == context.accountScopeIdentifier else {
            accountValidationRequired = true
            throw OneOffRecordZoneResetError.cloudKitAccountChanged
        }
    }

    private func validatePendingReplicaBinding(
        _ context: BigSyncInitialReplicaBindingContext
    ) throws {
        guard let binding = try BigSyncReplicaBindingStateStore.load(
            store: keyValueStore,
            key: replicaBindingStateKey
        ), binding.mutationGenerationIdentifier
            == context.replicaBindingGenerationIdentifier else {
            throw CancellationError()
        }
        if let pending = binding.pendingPort {
            guard pending.bindingGenerationIdentifier
                    == context.replicaBindingGenerationIdentifier,
                  pending.destinationAccountScopeIdentifier
                    == context.accountScopeIdentifier else {
                throw CancellationError()
            }
        } else if let activeAccountScopeIdentifier =
                    binding.activeAccountScopeIdentifier {
            guard activeAccountScopeIdentifier
                    == context.accountScopeIdentifier else {
                throw CancellationError()
            }
        }
    }

    internal func revalidateRunContext(_ context: RunContext) async throws {
        try checkRunContext(context)
        while let remaining = accountRequestRetryDelayNanoseconds {
            try await accountRequestRetrySleep(remaining)
            try checkRunContext(context)
        }
        let currentAccountIdentifier = try await accountIdentifierProvider()
        try checkRunContext(context)
        guard currentAccountIdentifier == context.accountIdentifier else {
            accountValidationRequired = true
            throw OneOffRecordZoneResetError.cloudKitAccountChanged
        }
    }

    internal func revalidateActiveRunContext(
        for attemptID: UUID
    ) async throws {
        try checkSynchronizationAttempt(attemptID)
        guard let context = activeRunContext else { return }
        try await revalidateRunContext(context)
    }

    internal func revalidateActiveRunContext(
        for attemptID: UUID,
        preserving operationError: Error
    ) async throws {
        try checkSynchronizationAttempt(attemptID)
        guard let context = activeRunContext else { return }
        try await revalidateRunContext(context, preserving: operationError)
    }

    /// An operation failure remains evidence even when the subsequent account
    /// probe fails independently. Preserve both causes so lifecycle handling
    /// retains server retry floors, account stops and token-recovery debt.
    /// Cancellation still retires the caller without scheduling another retry.
    internal func revalidateRunContext(
        _ context: RunContext,
        preserving operationError: Error
    ) async throws {
        if operationError is CancellationError { throw operationError }
        try checkRunContext(context)
        let constraints = CloudKitRetryConstraints(operationError)
        try checkRunContext(context)
        // A prior account rejection is already final. Probing again would
        // wrap a pure account change and could issue account work after a
        // wrapped rejection. Keep any original CloudKit causes intact.
        if constraints.containsAccountChange { throw operationError }
        do {
            try await revalidateRunContext(context)
        } catch is CancellationError {
            throw CancellationError()
        } catch {
            throw NSError(
                domain: "BigSyncKit.CloudKitOperationRevalidation",
                code: 1,
                userInfo: [
                    NSUnderlyingErrorKey: error as NSError,
                    NSMultipleUnderlyingErrorsKey: [operationError as NSError],
                ]
            )
        }
    }

    /// Registers an asynchronous CloudKit callback as work owned by its
    /// synchronization attempt. A newer run does not clear adapter cancellation
    /// until every callback that entered the old attempt has left.
    @discardableResult
    internal func beginRunCallback(for attemptID: UUID) -> Bool {
        guard synchronizationAttemptID == attemptID else { return false }
        activeRunCallbackCount += 1
        return true
    }

    internal func endRunCallback() {
        precondition(activeRunCallbackCount > 0)
        activeRunCallbackCount -= 1
        guard activeRunCallbackCount == 0 else { return }
        let waiters = runCallbackWaiters
        runCallbackWaiters.removeAll(keepingCapacity: false)
        waiters.forEach { $0.resume() }
    }

    internal func waitForRunCallbacksToFinish() async {
        guard activeRunCallbackCount > 0 else { return }
        await withCheckedContinuation { continuation in
            runCallbackWaiters.append(continuation)
        }
    }

    /// Bridges callback work that belongs to a synchronization attempt.
    /// Cancelling that attempt finishes the waiter even when an underlying
    /// callback API fails to invoke its completion handler.
    internal func awaitAttemptCallback(
        for attemptID: UUID,
        _ start: (@escaping @Sendable (Result<Void, Error>) -> Void) -> Task<Void, Never>
    ) async throws {
        try checkSynchronizationAttempt(attemptID)
        let callbackID = UUID()
        let (stream, continuation) =
            AsyncThrowingStream<Void, Error>.makeStream()
        attemptCallbackContinuations[attemptID, default: [:]][callbackID] =
            continuation
        let callbackTask = start { [weak self] result in
            Task { @BigSyncBackgroundActor [weak self] in
                guard let self else {
                    continuation.finish(throwing: CancellationError())
                    return
                }
                guard let registered =
                    attemptCallbackContinuations[attemptID]?
                        .removeValue(forKey: callbackID) else { return }
                if attemptCallbackContinuations[attemptID]?.isEmpty == true {
                    attemptCallbackContinuations.removeValue(forKey: attemptID)
                }
                switch result {
                case .success:
                    registered.yield(())
                    registered.finish()
                case .failure(let error):
                    registered.finish(throwing: error)
                }
            }
        }
        defer {
            attemptCallbackContinuations[attemptID]?
                .removeValue(forKey: callbackID)
            if attemptCallbackContinuations[attemptID]?.isEmpty == true {
                attemptCallbackContinuations.removeValue(forKey: attemptID)
            }
            continuation.finish()
        }
        // The stream settles its waiter on cancellation, but the task started
        // by the bridge is unstructured. Cancel that captured task immediately
        // so its suspended transport cannot resume with live account authority.
        // Keep the stream's existing attempt-cancellation settlement unchanged.
        defer { callbackTask.cancel() }
        try await withTaskCancellationHandler {
            var iterator = stream.makeAsyncIterator()
            guard try await iterator.next() != nil else {
                throw CancellationError()
            }
        } onCancel: {
            callbackTask.cancel()
        }
        try checkSynchronizationAttempt(attemptID)
    }

    private func cancelAttemptCallbacks(for attemptID: UUID) {
        guard let continuations = attemptCallbackContinuations
            .removeValue(forKey: attemptID) else { return }
        for continuation in continuations.values {
            continuation.finish(throwing: CancellationError())
        }
    }

    private func checkAccountValidationAttempt(
        _ attemptID: UUID,
        fenceGeneration: UInt64? = nil
    ) throws {
        try Task.checkCancellation()
        guard synchronizationAttemptID == attemptID,
              fenceGeneration.map({
                  accountScopeAuthorityFence.invalidationGenerationSnapshot == $0
              }) ?? true else {
            throw CancellationError()
        }
    }

    @BigSyncBackgroundActor
    internal var accountRequestRetrySleep: @Sendable (UInt64) async throws -> Void = { nanoseconds in
        try await BigSyncRetrySleep.sleep(for: Double(nanoseconds) / 1_000_000_000)
    }

    // A concurrent caller can receive a new server minimum during any account
    // probe. Recheck just before each request, with the original authority.
    @BigSyncBackgroundActor
    private func waitForAccountAdmission(_ attemptID: UUID, fenceGeneration: UInt64) async throws {
        try checkAccountValidationAttempt(attemptID, fenceGeneration: fenceGeneration)
        while let remaining = accountRequestRetryDelayNanoseconds {
            try await accountRequestRetrySleep(remaining)
            try checkAccountValidationAttempt(attemptID, fenceGeneration: fenceGeneration)
        }
    }

    @BigSyncBackgroundActor
    private func validateAccountAvailabilityIfNeeded(
        attemptID: UUID,
        fenceGeneration: UInt64
    ) async throws {
        try checkAccountValidationAttempt(
            attemptID,
            fenceGeneration: fenceGeneration
        )
        guard accountValidationRequired
                || cancelledDueToUnauthentication else { return }
        try await waitForAccountAdmission(attemptID, fenceGeneration: fenceGeneration)
        let status = try await accountStatusProvider()
        try checkAccountValidationAttempt(
            attemptID,
            fenceGeneration: fenceGeneration
        )
        switch status {
        case .available:
            return
        case .noAccount, .restricted:
            throw CKError(.notAuthenticated)
        case .couldNotDetermine, .temporarilyUnavailable:
            throw CKError(.accountTemporarilyUnavailable)
        @unknown default:
            throw CKError(.accountTemporarilyUnavailable)
        }
    }

    internal func publishSynchronizationResult(
        _ result: SynchronizationResult,
        context: RunContext
    ) async {
        guard synchronizationDrainIsActive,
              completingPublicationAttemptID == nil else { return }
        completingPublicationAttemptID = context.attemptID
        defer {
            if completingPublicationAttemptID == context.attemptID {
                completingPublicationAttemptID = nil
            }
        }
        await synchronizationCompletionHandler?(result)
        // Cancellation/account replacement may cross the domain await. The
        // cancellation path already released this drain's waiters; never
        // release or clear a replacement run's state here.
        do {
            try checkRunContext(context)
        } catch is CancellationError {
            settleCancellationIfCurrentAttempt(context.attemptID)
            return
        } catch {
            guard synchronizationAttemptID == context.attemptID else { return }
            await failSynchronization(error: error, for: context.attemptID)
            return
        }
        let needsFollowUp = synchronizationRequestedWhileRunning
            && result.completionScope == .fullSynchronization
        finishSynchronizationDrain(with: .success(result))
        syncing = false
        synchronizationTask = nil
        if result.publicationState == .complete {
            postNotification(.SynchronizerDidSynchronize)
            delegate?.synchronizerDidSync(self)
        }
        // A notification observer may already have started the follow-up.
        if needsFollowUp, !syncing, !cancelSync {
            beginSynchronization()
        }
    }

    internal func finishSynchronizationDrain(
        with result: Result<SynchronizationResult, Error>,
        failureCategory: BigSyncSynchronizationFailure.Category = .failed,
        failureAttemptIdentifier: UUID? = nil,
        failureRunIdentifier: UUID? = nil
    ) {
        synchronizationDrainIsActive = false
        synchronizationDrainMode = nil
        synchronizationRequestedWhileRunning = false
        let waiters = synchronizationWaiters
        let failureHandlers = synchronizationFailureHandlers
        synchronizationWaiters.removeAll(keepingCapacity: false)
        synchronizationFailureHandlers.removeAll(keepingCapacity: false)
        // Snapshot every observer's evidence before the first callout. A
        // synchronous observer can reenter cancellation/settlement or start a
        // successor; later waiters must not inherit its origin or task state.
        let attemptIdentifier = failureAttemptIdentifier ?? synchronizationAttemptID
        let runIdentifier = failureRunIdentifier ?? activeRunContext?.runID
        let progressStage = lastSynchronizationProgressStage
        lastSynchronizationProgressStage = nil
        var failures = [UUID: BigSyncSynchronizationFailure]()
        if case .failure(let error) = result {
            for requestIdentifier in waiters.keys where failureHandlers[requestIdentifier] != nil {
                failures[requestIdentifier] = BigSyncSynchronizationFailure(
                    category: failureCategory, requestIdentifier: requestIdentifier,
                    attemptIdentifier: attemptIdentifier, runIdentifier: runIdentifier,
                    lastProgressStage: progressStage, error: error
                )
            }
        }
        for (requestIdentifier, waiter) in waiters {
            if let failure = failures[requestIdentifier] {
                failureHandlers[requestIdentifier]?(failure)
            }
            waiter.resume(with: result)
        }
    }

    @BigSyncBackgroundActor
    private func validateSynchronizationAccount(
        attemptID validationAttemptID: UUID,
        fenceGeneration validationFenceGeneration: UInt64
    ) async throws -> String {
        try checkAccountValidationAttempt(
            validationAttemptID,
            fenceGeneration: validationFenceGeneration
        )
        activeAccountValidationAuthority = (
            validationAttemptID,
            validationFenceGeneration
        )
        defer {
            if activeAccountValidationAuthority?.attemptID
                    == validationAttemptID,
               activeAccountValidationAuthority?.fenceGeneration
                    == validationFenceGeneration {
                activeAccountValidationAuthority = nil
            }
        }
        let previousAccountIdentifier: String?
        let preparedReplicaBinding: BigSyncReplicaBindingSnapshot?
        if accountReplacementPolicy.usesDatasetReplicaBinding {
            previousAccountIdentifier = try durableAccountIdentifier()
            var binding = try prepareReplicaBindingState()
            // An existing installation can have an account marker but no
            // replica binding yet. Record that account as the dataset owner
            // before asking which account is signed in now. Otherwise an
            // account switch could silently claim the existing local dataset.
            if binding.datasetOwnerAccountScopeIdentifier == nil,
               let previousAccountIdentifier {
                binding = try BigSyncReplicaBindingStateStore
                    .bindInitialAccount(
                        Self.accountScopeIdentifier(
                            for: previousAccountIdentifier
                        ),
                        store: keyValueStore,
                        key: replicaBindingStateKey
                    )
            }
            preparedReplicaBinding = binding
        } else {
            previousAccountIdentifier = try keyValueStore.bigSyncDurableObject(
                forKey: cloudKitAccountIdentifierKey
            ) as? String
            preparedReplicaBinding = nil
        }
        try await waitForAccountAdmission(validationAttemptID, fenceGeneration: validationFenceGeneration)
        let currentAccountIdentifier = try await accountIdentifierProvider()
        try checkAccountValidationAttempt(
            validationAttemptID,
            fenceGeneration: validationFenceGeneration
        )
        var confirmedAccountIdentifier = currentAccountIdentifier
        let currentAccountScopeIdentifier = Self.accountScopeIdentifier(
            for: currentAccountIdentifier
        )
        var didReplaceAccount: Bool
        if let preparedReplicaBinding {
            didReplaceAccount = preparedReplicaBinding
                .datasetOwnerAccountScopeIdentifier
                .map { $0 != currentAccountScopeIdentifier }
                ?? false
        } else {
            didReplaceAccount = previousAccountIdentifier
                .map { $0 != currentAccountIdentifier }
                ?? false
        }
        var requiresLocalDatasetRebootstrap = false
        if didReplaceAccount {
            if accountReplacementPolicy == .requireExplicitDatasetPort {
                logger.info(
                    "QSCloudKitSynchronizer >> CloudKit account changed; an explicit local-dataset port is required"
                )
            } else {
                logger.info(
                    "QSCloudKitSynchronizer >> CloudKit account changed; rebuilding local sync metadata for the new account"
                )
            }
            // Confirm the provider still reports the same replacement account
            // before either publishing a port gate or preparing reconciliation.
            try await waitForAccountAdmission(validationAttemptID, fenceGeneration: validationFenceGeneration)
            confirmedAccountIdentifier = try await accountIdentifierProvider()
            try checkAccountValidationAttempt(
                validationAttemptID,
                fenceGeneration: validationFenceGeneration
            )
        }
        guard confirmedAccountIdentifier == currentAccountIdentifier else {
            accountValidationRequired = true
            accountScopeAuthorityFence.poison()
            throw OneOffRecordZoneResetError.cloudKitAccountChanged
        }
        if accountReplacementPolicy == .requireExplicitDatasetPort {
            let currentScope = currentAccountScopeIdentifier
            if let pendingPortRequirement = try
                pendingCloudAccountPortRequirement() {
                accountValidationRequired = true
                try await invalidateAccountScope(.accountReplaced)
                throw BigSyncCloudAccountPortError.required(
                    pendingPortRequirement
                )
            }
            if didReplaceAccount {
                guard let sourceAccountScopeIdentifier =
                        preparedReplicaBinding?
                            .datasetOwnerAccountScopeIdentifier else {
                    throw BigSyncReplicaBindingError.corrupt
                }
                let requirement = try BigSyncReplicaBindingStateStore
                    .requirePort(
                        sourceAccountScopeIdentifier:
                            sourceAccountScopeIdentifier,
                        destinationAccountScopeIdentifier: currentScope,
                        store: keyValueStore,
                        key: replicaBindingStateKey
                    )
                accountValidationRequired = true
                try await invalidateAccountScope(.accountReplaced)
                throw BigSyncCloudAccountPortError.required(requirement)
            }
            try await admitInitialReplicaBindingIfNeeded(
                accountIdentifier: confirmedAccountIdentifier,
                accountScopeIdentifier: currentScope,
                validationAttemptID: validationAttemptID,
                validationFenceGeneration: validationFenceGeneration
            )
            _ = try BigSyncReplicaBindingStateStore.bindInitialAccount(
                currentScope,
                store: keyValueStore,
                key: replicaBindingStateKey
            )
        } else if accountReplacementPolicy == .localDatasetRebootstrap {
            let currentScope = currentAccountScopeIdentifier
            guard var binding = try BigSyncReplicaBindingStateStore.load(
                store: keyValueStore,
                key: replicaBindingStateKey
            ) else {
                throw BigSyncReplicaBindingError.corrupt
            }

            if let pending = binding.pendingPort {
                if currentScope == pending.sourceAccountScopeIdentifier {
                    binding = try BigSyncReplicaBindingStateStore.cancelPort(
                        pending,
                        store: keyValueStore,
                        key: replicaBindingStateKey
                    )
                    requiresLocalDatasetRebootstrap = true
                } else if currentScope
                            == pending.destinationAccountScopeIdentifier {
                    try await admitReplicaBinding(
                        accountIdentifier: confirmedAccountIdentifier,
                        accountScopeIdentifier: currentScope,
                        generationIdentifier:
                            pending.bindingGenerationIdentifier,
                        expectedBinding: binding,
                        validationAttemptID: validationAttemptID,
                validationFenceGeneration: validationFenceGeneration
                    )
                    binding = try BigSyncReplicaBindingStateStore.activatePort(
                        pending,
                        store: keyValueStore,
                        key: replicaBindingStateKey
                    )
                    requiresLocalDatasetRebootstrap = true
                } else {
                    // Automatic rebootstrap may outlive a failed admission to
                    // an account the user has since left. Retire only that
                    // unactivated transfer; the dataset owner below must still
                    // admit the current account with a fresh binding and the
                    // ordinary attempt/account revalidation around its awaits.
                    binding = try BigSyncReplicaBindingStateStore.cancelPort(
                        pending,
                        store: keyValueStore,
                        key: replicaBindingStateKey
                    )
                }
            }

            if let sourceScope = binding.datasetOwnerAccountScopeIdentifier,
               sourceScope != currentScope {
                guard didReplaceAccount else {
                    throw BigSyncReplicaBindingError.accountMismatch
                }
                let pending = try BigSyncReplicaBindingStateStore.requirePort(
                    sourceAccountScopeIdentifier: sourceScope,
                    destinationAccountScopeIdentifier: currentScope,
                    store: keyValueStore,
                    key: replicaBindingStateKey
                )
                binding = try BigSyncReplicaBindingStateStore.load(
                    store: keyValueStore,
                    key: replicaBindingStateKey
                ) ?? binding
                try await admitReplicaBinding(
                    accountIdentifier: confirmedAccountIdentifier,
                    accountScopeIdentifier: currentScope,
                    generationIdentifier:
                        pending.bindingGenerationIdentifier,
                    expectedBinding: binding,
                    validationAttemptID: validationAttemptID,
                validationFenceGeneration: validationFenceGeneration
                )
                binding = try BigSyncReplicaBindingStateStore.activatePort(
                    pending,
                    store: keyValueStore,
                    key: replicaBindingStateKey
                )
                requiresLocalDatasetRebootstrap = true
            } else if binding.activeAccountScopeIdentifier == nil {
                try await admitInitialReplicaBindingIfNeeded(
                    accountIdentifier: confirmedAccountIdentifier,
                    accountScopeIdentifier: currentScope,
                    validationAttemptID: validationAttemptID,
                validationFenceGeneration: validationFenceGeneration
                )
                binding = try BigSyncReplicaBindingStateStore
                    .bindInitialAccount(
                        currentScope,
                        store: keyValueStore,
                        key: replicaBindingStateKey
                    )
            } else if previousAccountIdentifier.map({
                $0 != confirmedAccountIdentifier
            }) == true {
                // Resume a process death after binding activation but before
                // the destination recovery envelope was published.
                requiresLocalDatasetRebootstrap = true
            }
            guard binding.activeAccountScopeIdentifier == currentScope,
                  binding.pendingPort == nil else {
                throw BigSyncReplicaBindingError.accountMismatch
            }
        }
        if didReplaceAccount || requiresLocalDatasetRebootstrap {
            accountValidationRequired = true
            try await invalidateAccountScope(.accountReplaced)
            try checkAccountValidationAttempt(
                validationAttemptID,
                fenceGeneration: validationFenceGeneration
            )
            let currentScope = currentAccountScopeIdentifier
            let activeBindingGenerationIdentifier = try
                activeReplicaBindingGenerationIdentifierForRun(
                accountScopeIdentifier: currentScope
            )
            let recoveryContext = RunContext(
                attemptID: validationAttemptID,
                runID: synchronizationRunID,
                accountIdentifier: confirmedAccountIdentifier,
                accountScopeIdentifier: currentScope,
                replicaBindingGenerationIdentifier:
                    activeBindingGenerationIdentifier
            )
            // The new account's recovery envelope is the durable hand-off.
            // Do not discard the old account's cursors, subscriptions, or
            // retry state until that hand-off is readable after a restart.
            try requestChangeFeedRecovery(
                context: recoveryContext,
                mode: requiresLocalDatasetRebootstrap
                    ? .localDatasetRebootstrap
                    : .serverReconciliation
            )
            changeRequestProcessor.reset()
            try resetDatabaseToken()
            resetActiveTokens()
            try clearAllStoredSubscriptionIDs()
            clearPersistedTransientRetryState()
        }
        try checkAccountValidationAttempt(
            validationAttemptID,
            fenceGeneration: validationFenceGeneration
        )
        try establishAccountScopeLeaseDurably(
            accountIdentifier: confirmedAccountIdentifier,
            forceInvalidation:
                didReplaceAccount || requiresLocalDatasetRebootstrap
                    || accountScopeAuthorityFence.requiresGenerationRotation
        )
        // Publish the new account identity only after its server-first rebuild
        // still sees the old account and idempotently requests the same reset;
        // it can never observe a new account paired with an old completed
        // migration and rediscover retained user data as fresh uploads.
        try keyValueStore.bigSyncSetDurably(
            value: confirmedAccountIdentifier,
            forKey: cloudKitAccountIdentifierKey
        )
        try checkAccountValidationAttempt(
            validationAttemptID,
            fenceGeneration: validationFenceGeneration
        )
        accountValidationRequired = false
        guard accountScopeAuthorityFence.clear(
            ifInvalidationGenerationMatches: validationFenceGeneration
        ) else {
            accountValidationRequired = true
            throw CancellationError()
        }
        cancelSync = false
        cancelledDueToUnauthentication = false
        return confirmedAccountIdentifier
    }

    /// Resolves application-specific dataset identity before BigSync claims an
    /// initial account. The callback may suspend for Realm and CloudKit work,
    /// so the exact attempt, account, and binding generation are all sampled
    /// again before account publication can continue.
    private func admitInitialReplicaBindingIfNeeded(
        accountIdentifier: String,
        accountScopeIdentifier: String,
        validationAttemptID: UUID,
        validationFenceGeneration: UInt64
    ) async throws {
        guard let expectedBinding = try BigSyncReplicaBindingStateStore.load(
            store: keyValueStore,
            key: replicaBindingStateKey
        ) else {
            throw BigSyncReplicaBindingError.corrupt
        }
        guard expectedBinding.pendingPort == nil else {
            throw BigSyncCloudAccountPortError.corruptRequirement
        }
        guard expectedBinding.activeAccountScopeIdentifier == nil else {
            return
        }
        try await admitReplicaBinding(
            accountIdentifier: accountIdentifier,
            accountScopeIdentifier: accountScopeIdentifier,
            generationIdentifier:
                expectedBinding.activeGenerationIdentifier,
            expectedBinding: expectedBinding,
            validationAttemptID: validationAttemptID,
            validationFenceGeneration: validationFenceGeneration
        )
    }

    private func admitReplicaBinding(
        accountIdentifier: String,
        accountScopeIdentifier: String,
        generationIdentifier: String,
        expectedBinding: BigSyncReplicaBindingSnapshot,
        validationAttemptID: UUID,
        validationFenceGeneration: UInt64
    ) async throws {
        guard let handler = initialReplicaBindingAdmissionHandler else {
            throw BigSyncCloudAccountPortError
                .initialDatasetAdmissionUnavailable
        }

        try await handler(BigSyncInitialReplicaBindingContext(
            accountIdentifier: accountIdentifier,
            accountScopeIdentifier: accountScopeIdentifier,
            replicaBindingGenerationIdentifier:
                generationIdentifier,
            validationAttemptID: validationAttemptID
        ))
        try checkAccountValidationAttempt(
            validationAttemptID,
            fenceGeneration: validationFenceGeneration
        )
        try await waitForAccountAdmission(validationAttemptID, fenceGeneration: validationFenceGeneration)
        let revalidatedAccountIdentifier = try await accountIdentifierProvider()
        try checkAccountValidationAttempt(
            validationAttemptID,
            fenceGeneration: validationFenceGeneration
        )
        guard revalidatedAccountIdentifier == accountIdentifier else {
            accountValidationRequired = true
            throw OneOffRecordZoneResetError.cloudKitAccountChanged
        }
        guard try BigSyncReplicaBindingStateStore.load(
            store: keyValueStore,
            key: replicaBindingStateKey
        ) == expectedBinding else {
            throw CancellationError()
        }
    }

    private func durableAccountIdentifier() throws -> String? {
        guard let value = try keyValueStore.bigSyncDurableObject(
            forKey: cloudKitAccountIdentifierKey
        ) else {
            return nil
        }
        guard let value = value as? String, !value.isEmpty else {
            throw BigSyncCloudAccountPortError.corruptRequirement
        }
        return value
    }

    /// Returns the durable account-port gate, if one is active.
    @BigSyncBackgroundActor
    public func pendingCloudAccountPortRequirement() throws
        -> BigSyncCloudAccountPortRequirement? {
        try BigSyncReplicaBindingStateStore.load(
            store: keyValueStore,
            key: replicaBindingStateKey
        )?.pendingPort
    }

    /// Publishes an exact destination binding for clients that implement the
    /// optional explicit-transfer policy outside an ordinary sync run.
    @BigSyncBackgroundActor
    public func activateCloudAccountPort(
        _ expected: BigSyncCloudAccountPortRequirement
    ) async throws {
        guard accountReplacementPolicy == .requireExplicitDatasetPort,
              !syncing,
              !synchronizationDrainIsActive,
              try pendingCloudAccountPortRequirement() == expected else {
            throw BigSyncCloudAccountPortError.corruptRequirement
        }
        let attemptID = synchronizationAttemptID
        // A pending port deliberately prevents ordinary account validation
        // from reopening the fence. Establish authority for this explicit
        // operation independently, including after a process restart, without
        // granting any run or journal writer authority.
        let fenceGeneration = accountScopeAuthorityFence
            .invalidationGenerationSnapshot

        @BigSyncBackgroundActor
        func checkPortActivation(_ requirementError: Error) throws {
            try checkAccountValidationAttempt(attemptID, fenceGeneration: fenceGeneration)
            guard !syncing, !synchronizationDrainIsActive,
                  try pendingCloudAccountPortRequirement() == expected else {
                throw requirementError
            }
            try checkAccountValidationAttempt(attemptID, fenceGeneration: fenceGeneration)
        }

        @BigSyncBackgroundActor
        func readPortAccountIdentifier(_ requirementError: Error) async throws -> String {
            try await waitForAccountAdmission(attemptID, fenceGeneration: fenceGeneration)
            try checkPortActivation(requirementError)
            let accountIdentifier: String
            do {
                accountIdentifier = try await accountIdentifierProvider()
            } catch {
                retainAccountRequestRetryFloor(CloudKitRetryConstraints(error).serverMinimum)
                try checkPortActivation(requirementError)
                throw error
            }
            try checkPortActivation(requirementError)
            return accountIdentifier
        }

        try await waitForAccountAdmission(attemptID, fenceGeneration: fenceGeneration)
        try checkPortActivation(BigSyncCloudAccountPortError.corruptRequirement)
        let statusProvider = accountStatusProvider
        let availability = await CloudKitAccountAvailabilityGate(
            statusProvider: { _ in
                do {
                    let status = try await statusProvider()
                    return status == .available ? .available : .unavailable(status)
                } catch {
                    return .failure(error)
                }
            }
        ).availability(for: containerIdentifier)
        if case .cloudKitFailure(let retryAfter, _) = availability {
            retainAccountRequestRetryFloor(retryAfter)
        }
        try checkPortActivation(BigSyncCloudAccountPortError.corruptRequirement)
        switch availability {
        case .available:
            break
        case .unavailable(let status):
            switch status {
            case .noAccount, .restricted:
                throw CKError(.notAuthenticated)
            default:
                throw CKError(.accountTemporarilyUnavailable)
            }
        case .failed, .cloudKitFailure:
            throw CKError(.accountTemporarilyUnavailable)
        }
        let accountIdentifier = try await readPortAccountIdentifier(
            BigSyncCloudAccountPortError.corruptRequirement
        )
        guard Self.accountScopeIdentifier(for: accountIdentifier)
                == expected.destinationAccountScopeIdentifier else {
            throw BigSyncCloudAccountPortError.corruptRequirement
        }
        let confirmedAccountIdentifier = try await readPortAccountIdentifier(
            OneOffRecordZoneResetError.cloudKitAccountChanged
        )
        guard confirmedAccountIdentifier == accountIdentifier else {
            throw OneOffRecordZoneResetError.cloudKitAccountChanged
        }

        guard try accountScopeAuthorityFence
            .withRevalidatedPortGeneration(fenceGeneration, {
                _ = try BigSyncReplicaBindingStateStore.activatePort(
                    expected,
                    store: keyValueStore,
                    key: replicaBindingStateKey
                ) {
                    // Loading the pending binding can reenter the account observer.
                    try checkAccountValidationAttempt(attemptID, fenceGeneration: fenceGeneration)
                }
                // A committed port must retire this worker even if the store
                // delivers an account notification or the legacy marker fails.
                accountValidationRequired = true
                cancelSync = true
                portActivationRequiresWorkerRestart = true
                try checkAccountValidationAttempt(attemptID, fenceGeneration: fenceGeneration)
                try keyValueStore.bigSyncSetDurably(
                    value: confirmedAccountIdentifier,
                    forKey: cloudKitAccountIdentifierKey
                )
                return true
            }) == true else {
            throw CancellationError()
        }
    }

    /// Stops an ordinary journal wakeup at the durable replica-binding gate.
    /// Account-change notifications deliberately call `beginSynchronization`
    /// directly so they can revalidate the current account while preserving
    /// the first pending transition. Local writes use this helper through the
    /// model-adapter delegate and never perform doomed account or CloudKit I/O.
    @discardableResult
    internal func reportPendingCloudAccountPortIfNeeded() -> Bool {
        guard accountReplacementPolicy == .requireExplicitDatasetPort else {
            return false
        }
        do {
            guard let requirement = try
                    pendingCloudAccountPortRequirement() else {
                return false
            }
            postNotification(
                .SynchronizerDidFailToSynchronize,
                userInfo: [
                    cloudKitSynchronizerErrorKey:
                        BigSyncCloudAccountPortError.required(requirement),
                ]
            )
            logger.info(
                "QSCloudKitSynchronizer >> Synchronization remains paused for the pending local-dataset port"
            )
            return true
        } catch {
            let reportedError: Error =
                error is BigSyncReplicaBindingError
                    ? BigSyncCloudAccountPortError.corruptRequirement
                    : error
            postNotification(
                .SynchronizerDidFailToSynchronize,
                userInfo: [
                    cloudKitSynchronizerErrorKey: reportedError,
                ]
            )
            logger.error(
                "QSCloudKitSynchronizer >> Pending account-port state is unreadable: \(error)"
            )
            return true
        }
    }

    private func prepareReplicaBindingState() throws
        -> BigSyncReplicaBindingSnapshot {
        guard let installationIdentifier = BackupDetection
            .installationIdentifier(
                namespace: durableStateNamespace,
                sharedSentinelBaseURL: backupDetectionBaseURL
            ) else {
            throw BigSyncReplicaBindingError.corrupt
        }
        return try BigSyncReplicaBindingStateStore.prepare(
            store: keyValueStore,
            key: replicaBindingStateKey,
            installationIdentifier: installationIdentifier
        )
    }

    internal func activeReplicaBindingGenerationIdentifierForRun(
        accountScopeIdentifier: String
    ) throws -> String? {
        guard accountReplacementPolicy.usesDatasetReplicaBinding else {
            return nil
        }
        guard let binding = try BigSyncReplicaBindingStateStore.load(
            store: keyValueStore,
            key: replicaBindingStateKey
        ), binding.pendingPort == nil,
        binding.activeAccountScopeIdentifier == accountScopeIdentifier else {
            throw BigSyncReplicaBindingError.accountMismatch
        }
        return binding.activeGenerationIdentifier
    }

    /// Returns the last durably validated CloudKit account lease. Temporary
    /// network or account-status failures do not invalidate this value;
    /// `.CKAccountChanged`, restore, and a proved account replacement do.
    @BigSyncBackgroundActor
    public func accountScopeLease() throws -> BigSyncAccountScopeLease? {
        guard !accountScopeAuthorityFence.rejectsAuthority,
              !accountValidationRequired,
              backupDetectionError == nil,
              !backupRestoreDetected else {
            return nil
        }
        return try readAccountScopeLeaseDurably().lease
    }

    /// Revalidates a captured lease after suspension. Domain writers should
    /// also mirror this epoch into their local Realm and compare it inside the
    /// final non-suspending write transaction.
    @BigSyncBackgroundActor
    public func validateAccountScopeLease(
        _ expected: BigSyncAccountScopeLease
    ) throws {
        guard let current = try accountScopeLease() else {
            throw BigSyncAccountScopeLeaseError.unavailable
        }
        guard current.accountScopeIdentifier
                == expected.accountScopeIdentifier,
              current.invalidationGeneration
                == expected.invalidationGeneration else {
            throw BigSyncAccountScopeLeaseError.stale
        }
    }

    internal typealias PersistedAccountScopeLease = BigSyncPersistedAccountScopeLease

    internal func readAccountScopeLeaseDurably() throws
        -> PersistedAccountScopeLease {
        guard let raw = try keyValueStore.bigSyncDurableObject(
            forKey: accountScopeLeaseKey
        ) else {
            return PersistedAccountScopeLease(generation: 0, lease: nil)
        }
        return try PersistedAccountScopeLease(persistedValue: raw)
    }

    private func persistAccountScopeLease(
        generation: Int64,
        accountScopeIdentifier: String?,
        validatedAt: Date?
    ) throws {
        var value: [String: Any] = [
            "version": 1,
            "generation": NSNumber(value: generation),
            "isValid": accountScopeIdentifier != nil,
        ]
        if let accountScopeIdentifier, let validatedAt {
            value["accountScopeIdentifier"] = accountScopeIdentifier
            value["validatedAt"] = validatedAt
        }
        _ = try PersistedAccountScopeLease(persistedValue: value)
        try keyValueStore.bigSyncSetDurably(
            value: value,
            forKey: accountScopeLeaseKey
        )
    }

    private func invalidateAccountScopeLeaseDurably() throws {
        let persisted = try readAccountScopeLeaseDurably()
        guard persisted.lease != nil else { return }
        guard persisted.generation < Int64.max else {
            throw BigSyncAccountScopeLeaseError.corrupt
        }
        try persistAccountScopeLease(
            generation: persisted.generation + 1,
            accountScopeIdentifier: nil,
            validatedAt: nil
        )
    }

    private var activeAccountScopeInvalidationTask: Task<Void, Error>?

    private func queueAccountScopeInvalidation(
        _ reason: BigSyncAccountScopeInvalidationReason
    ) {
        // Never allow a weaker `.accountChanged` invalidation to overwrite an
        // unconsumed `.restoreDetected` invalidation; backup-restore quarantine
        // must take precedence.
        if let existing = pendingAccountScopeInvalidation,
           existing.reason == .restoreDetected,
           reason != .restoreDetected {
            return
        }
        pendingAccountScopeInvalidation = (UUID(), reason)
    }

    private func invalidateAccountScope(
        _ reason: BigSyncAccountScopeInvalidationReason
    ) async throws {
        queueAccountScopeInvalidation(reason)
        try await performPendingAccountScopeInvalidation()
    }

    private func performPendingAccountScopeInvalidation() async throws {
        while true {
            if let existingTask = activeAccountScopeInvalidationTask {
                try await existingTask.value
                try Task.checkCancellation()
                if pendingAccountScopeInvalidation == nil {
                    return
                }
                continue
            }
            guard pendingAccountScopeInvalidation != nil else { return }
            let task = Task { @BigSyncBackgroundActor in
                defer { self.activeAccountScopeInvalidationTask = nil }
                while let pending = self.pendingAccountScopeInvalidation {
                    try self.invalidateAccountScopeLeaseDurably()
                    try await self.accountScopeInvalidationHandler?(pending.reason)
                    if self.pendingAccountScopeInvalidation?.id == pending.id {
                        self.pendingAccountScopeInvalidation = nil
                    }
                }
            }
            activeAccountScopeInvalidationTask = task
            try await task.value
            try Task.checkCancellation()
            if pendingAccountScopeInvalidation == nil {
                return
            }
        }
    }

    private func establishAccountScopeLeaseDurably(
        accountIdentifier: String,
        forceInvalidation: Bool
    ) throws {
        let scope = Self.accountScopeIdentifier(for: accountIdentifier)
        var persisted = try readAccountScopeLeaseDurably()
        if forceInvalidation || (
            persisted.lease != nil
                && persisted.lease?.accountScopeIdentifier != scope
        ) {
            try invalidateAccountScopeLeaseDurably()
            persisted = try readAccountScopeLeaseDurably()
        }
        if persisted.lease?.accountScopeIdentifier == scope {
            return
        }
        try persistAccountScopeLease(
            generation: persisted.generation,
            accountScopeIdentifier: scope,
            validatedAt: Date()
        )
    }

    private struct TransientRetryState: Equatable {
        let accountScopeIdentifier: String
        let notBefore: Date
        let consecutiveFailures: Int
    }

    private func persistedTransientRetryState() throws -> TransientRetryState? {
        guard let rawValue = try keyValueStore.bigSyncDurableObject(
            forKey: transientRetryStateKey
        ) else { return nil }
        guard let value = rawValue as? [String: Any],
        let accountScopeIdentifier = value["accountScopeIdentifier"] as? String,
        !accountScopeIdentifier.isEmpty,
        let notBefore = value["notBefore"] as? Date,
        notBefore.timeIntervalSinceReferenceDate.isFinite,
        let consecutiveFailures = value["consecutiveFailures"] as? Int,
        consecutiveFailures > 0 else {
            throw CocoaError(.fileReadCorruptFile)
        }
        return TransientRetryState(
            accountScopeIdentifier: accountScopeIdentifier,
            notBefore: notBefore,
            consecutiveFailures: consecutiveFailures
        )
    }

    @BigSyncBackgroundActor
    internal func persistTransientRetryState(
        context: RunContext,
        notBefore: Date,
        consecutiveFailures: Int,
        validateOwnership: () throws -> Void = {}
    ) {
        guard (try? validateOwnership()) != nil,
              notBefore.timeIntervalSinceReferenceDate.isFinite else { return }
        let state: TransientRetryState
        if let pending = unpersistedTransientRetryState,
           pending.accountScopeIdentifier == context.accountScopeIdentifier,
           pending.notBefore >= notBefore {
            state = pending
        } else {
            state = TransientRetryState(
                accountScopeIdentifier: context.accountScopeIdentifier,
                notBefore: notBefore,
                consecutiveFailures: max(1, consecutiveFailures)
            )
            // Keep a floor for later attempts in this process if either
            // storage call fails or retires this attempt.
            unpersistedTransientRetryState = state
        }
        do {
            let existing = try persistedTransientRetryState()
            // A custom store can retire this attempt during a read or write.
            guard (try? validateOwnership()) != nil else { return }
            if existing?.accountScopeIdentifier != state.accountScopeIdentifier
                || (existing?.notBefore ?? .distantPast) < state.notBefore {
                try keyValueStore.bigSyncSetReplayableState([
                    "accountScopeIdentifier": state.accountScopeIdentifier,
                    "notBefore": state.notBefore,
                    "consecutiveFailures": state.consecutiveFailures,
                ], forKey: transientRetryStateKey)
                guard (try? validateOwnership()) != nil else { return }
            }
            if unpersistedTransientRetryState == state {
                unpersistedTransientRetryState = nil
            }
        } catch {
            logger.warning("QSCloudKitSynchronizer >> Could not persist CloudKit retry deadline: \(error)")
        }
    }

    @BigSyncBackgroundActor
    internal func clearPersistedTransientRetryState() {
        unpersistedTransientRetryState = nil
        try? keyValueStore.bigSyncSetReplayableState(nil, forKey: transientRetryStateKey)
    }

    /// The identity may be unknown when an account request is throttled.
    /// Retain its deadline on this container's synchronizer until it expires.
    @BigSyncBackgroundActor
    internal func retainAccountRequestRetryFloor(_ minimum: TimeInterval?) {
        guard let minimum, minimum > 0,
              let duration = UInt64(exactly: (minimum * 1_000_000_000).rounded(.up))
        else { return }
        let deadline = accountRequestRetryClock().addingReportingOverflow(duration)
        accountRequestRetryNotBefore = max(
            accountRequestRetryNotBefore,
            deadline.overflow ? .max : deadline.partialValue
        )
    }

    @BigSyncBackgroundActor
    internal var accountRequestRetryDelayNanoseconds: UInt64? {
        let now = accountRequestRetryClock()
        guard accountRequestRetryNotBefore > now else { return nil }
        return accountRequestRetryNotBefore - now
    }

    @BigSyncBackgroundActor
    internal func waitForPersistedTransientRetryIfNeeded(
        context: RunContext
    ) async throws {
        try checkRunContext(context)
        var retriedPendingWrite = false
        while true {
            let persisted = try persistedTransientRetryState()
            try checkRunContext(context)
            let pending = unpersistedTransientRetryState
            let state = [persisted, pending].compactMap { $0 }.filter {
                $0.accountScopeIdentifier == context.accountScopeIdentifier
            }.max { $0.notBefore < $1.notBefore }
            if let state {
                consecutiveTransientCloudKitFailures = state.consecutiveFailures
            }
            let delay = state?.notBefore.timeIntervalSinceNow ?? 0
            guard let state, delay > 0 else {
                if persisted != nil {
                    clearPersistedTransientRetryState()
                    try checkRunContext(context)
                } else {
                    unpersistedTransientRetryState = nil
                }
                return
            }
            // Give storage one chance per attempt to recover the deadline
            // before sleeping, so a subsequent launch can restore it.
            if !retriedPendingWrite, pending == state,
               persisted?.accountScopeIdentifier != state.accountScopeIdentifier
                    || (persisted?.notBefore ?? .distantPast) < state.notBefore {
                retriedPendingWrite = true
                persistTransientRetryState(
                    context: context,
                    notBefore: state.notBefore,
                    consecutiveFailures: state.consecutiveFailures,
                    validateOwnership: { try checkRunContext(context) }
                )
                try checkRunContext(context)
            }
            retrySleepUntil = state.notBefore
            do {
                try await BigSyncRetrySleep.sleep(for: delay)
                try await revalidateRunContext(context)
            } catch {
                if activeRunContext == context, retrySleepUntil == state.notBefore {
                    retrySleepUntil = nil
                }
                throw error
            }
            retrySleepUntil = nil
            // Another observation may have extended the floor while we slept.
            // Re-read it before clearing metadata or admitting transport.
        }
    }

#if DEBUG
    internal func _test_persistedTransientRetryNotBefore(
        accountScopeIdentifier: String
    ) -> Date? {
        guard let state = try? persistedTransientRetryState(),
              state.accountScopeIdentifier == accountScopeIdentifier else {
            return nil
        }
        return state.notBefore
    }
#endif

    /// Stable, non-reversible identifier for account-scoped safety markers.
    @BigSyncBackgroundActor
    public func cloudKitAccountScopeIdentifier() async throws -> String {
        let accountIdentifier = try await accountIdentifierProvider()
        return Self.accountScopeIdentifier(for: accountIdentifier)
    }

    internal static func accountScopeIdentifier(
        for accountIdentifier: String
    ) -> String {
        SHA256.hash(data: Data(accountIdentifier.utf8))
            .map { String(format: "%02x", $0) }
            .joined()
    }

    // MARK: - Change-feed migration

    @BigSyncBackgroundActor
    private func changeFeedMigrationStateKey(
        for context: RunContext
    ) -> String {
        return durableStateKey(
            "ChangeFeedMigration.v\(ChangeFeedMigrationState.version).\(context.accountScopeIdentifier).\(recordZoneID.ownerName).\(recordZoneID.zoneName)"
        )
    }

    @BigSyncBackgroundActor
    private func storedChangeFeedMigrationState(
        for context: RunContext
    ) throws -> ChangeFeedMigrationState? {
        let key = changeFeedMigrationStateKey(for: context)
        guard let propertyList = try keyValueStore.bigSyncDurableObject(forKey: key)
            as? [String: Any] else { return nil }
        return ChangeFeedMigrationState(
            key: key,
            propertyList: propertyList,
            accountScopeIdentifier: context.accountScopeIdentifier,
            zoneID: recordZoneID
        )
    }

    @BigSyncBackgroundActor
    private func persistChangeFeedMigrationState(
        _ state: ChangeFeedMigrationState
    ) throws {
        // One property-list mutation is the crash-consistency boundary. If it
        // is not durable, the database cursor is still uncommitted and
        // CloudKit replays the loss event. No partially updated mode/epoch/
        // phase combination can be observed after relaunch.
        let previousValue = try keyValueStore.bigSyncDurableObject(forKey: state.key)
        do {
            try keyValueStore.bigSyncSetDurably(value: state.propertyList, forKey: state.key)
            guard let propertyList = try keyValueStore.bigSyncDurableObject(forKey: state.key)
                as? [String: Any],
              let persisted = ChangeFeedMigrationState(
                key: state.key,
                propertyList: propertyList,
                accountScopeIdentifier: state.accountScopeIdentifier,
                zoneID: CKRecordZone.ID(
                    zoneName: state.zoneName,
                    ownerName: state.zoneOwnerName
                )
              ),
              persisted.epoch == state.epoch,
              persisted.mode == state.mode,
              persisted.phase == state.phase,
              persisted.backupRestoreEventIdentifier
                == state.backupRestoreEventIdentifier else {
                throw ChangeFeedMigrationPersistenceError.stateNotDurable
            }
        } catch is CancellationError {
            throw CancellationError()
        } catch {
            restoreLegacyRecoveryValue(previousValue, forKey: state.key)
            throw ChangeFeedMigrationPersistenceError.stateNotDurable
        }
    }

    @BigSyncBackgroundActor
    internal func hasPendingEncryptedDataResetRecovery(
        context: RunContext
    ) throws -> Bool {
        guard let state = try storedChangeFeedMigrationState(for: context) else {
            return false
        }
        return state.phase != .completed && state.mode == .encryptedDataReset
    }

    /// Requests a new server-first rebuild after opaque CloudKit history can no
    /// longer continue. Target Realms and their durable mutation journals remain
    /// untouched; only adapter tracking/provenance is rebuilt on the next run.
    @BigSyncBackgroundActor
    internal func requestChangeFeedRecovery(
        context: RunContext,
        mode: ChangeFeedResetMode = .serverReconciliation,
        backupRestoreEventIdentifier: String? = nil
    ) throws {
        precondition(
            mode == .backupRestore
                ? backupRestoreEventIdentifier.flatMap(UUID.init(uuidString:)) != nil
                : (backupRestoreEventIdentifier == nil
                   || ((mode == .encryptedDataReset
                        || mode == .localDatasetRebootstrap)
                       && backupRestoreEventIdentifier.flatMap(UUID.init(uuidString:)) != nil)),
            "Only backup-restore, local-dataset-rebootstrap, or superseding encrypted-data-reset recovery may carry a restore event identifier"
        )
        let stateKey = changeFeedMigrationStateKey(for: context)
        let current = try storedChangeFeedMigrationState(for: context)

        // A migration already in progress owns valid provenance for this exact
        // epoch. Restarting its nil-token bootstrap is idempotent; incrementing
        // here would discard evidence captured before the interrupted fetch.
        if let current, current.phase != .completed, current.mode == mode {
            if mode != .backupRestore
                || current.backupRestoreEventIdentifier
                    == backupRestoreEventIdentifier {
                return
            }
            // A fresh restore event supersedes an unfinished backup-recovery
            // envelope copied from an older installation. Allocate a new
            // epoch below so a copied envelope cannot consume the newer
            // installation's restore event.
        }

        // Preserve any pending backup-restore event identifier when
        // encrypted-data-reset or explicit local-dataset-rebootstrap recovery
        // supersedes backupRestore so the two modes cannot ping-pong forever
        // and the restore event is cleanly acknowledged once recovery completes.
        if let current, current.phase != .completed,
           (current.mode == .encryptedDataReset || current.mode == .localDatasetRebootstrap),
           mode == .backupRestore,
           current.backupRestoreEventIdentifier == backupRestoreEventIdentifier {
            return
        }

        // Never downgrade a stronger local bootstrap recovery (.initialImport or
        // .localDatasetRebootstrap) to a conservative .serverReconciliation.
        // `.encryptedDataReset` is allowed to upgrade `.localDatasetRebootstrap`
        // (both re-upload retained local data, and `.encryptedDataReset` clears
        // the ADP terminal zone marker on completion).
        if let current, current.phase != .completed,
           current.mode == .localDatasetRebootstrap,
           mode == .serverReconciliation {
            return
        }
        if let current, current.phase != .completed,
           current.mode == .initialImport,
           mode == .serverReconciliation {
            return
        }

        // A verified restore event describes the provenance of every migration
        // envelope copied in that backup. Replace it with a fresh restore epoch.
        // A subsequently observed encrypted-reset error can still supersede it.
        if let current, current.phase != .completed,
           mode == .backupRestore {
            // Continue below and allocate a new epoch.
        } else if let current, current.phase != .completed,
                  current.mode == .backupRestore,
                  mode != .encryptedDataReset {
            return
        }

        // An encrypted-data reset supersedes a conservative server
        // reconciliation already in flight. Its next epoch must rebuild all
        // live local records rather than interpret the empty server as remote
        // deletion. A conservative recovery never downgrades an encrypted
        // reset already in progress.
        if let current, current.phase != .completed,
           current.mode == .encryptedDataReset,
           mode != .backupRestore {
            return
        }

        let carriedRestoreEventIdentifier: String?
        if mode == .backupRestore {
            carriedRestoreEventIdentifier = backupRestoreEventIdentifier
        } else if mode == .encryptedDataReset,
                  let current, current.phase != .completed,
                  (current.mode == .backupRestore
                   || current.mode == .localDatasetRebootstrap) {
            carriedRestoreEventIdentifier = backupRestoreEventIdentifier
                ?? current.backupRestoreEventIdentifier
        } else {
            carriedRestoreEventIdentifier = nil
        }

        let previousEpoch = current?.epoch
            ?? (ChangeFeedMigrationState.initialEpoch - 1)
        let requested = ChangeFeedMigrationState(
            key: stateKey,
            accountScopeIdentifier: context.accountScopeIdentifier,
            zoneID: recordZoneID,
            epoch: max(previousEpoch + 1, ChangeFeedMigrationState.initialEpoch),
            mode: mode,
            phase: .requested,
            backupRestoreEventIdentifier: carriedRestoreEventIdentifier
        )
        try persistChangeFeedMigrationState(requested)
        activeChangeFeedMigration = nil
    }

    /// Starts (or resumes) the production migration before any normal token
    /// can advance.  Every suspension is followed by a run-context validation;
    /// a changed account or superseding attempt therefore leaves the durable
    /// requested state for the next valid attempt instead of publishing stale
    /// progress.
    @BigSyncBackgroundActor
    internal func beginChangeFeedMigrationIfNeeded(
        context: RunContext
    ) async throws {
        guard let modelAdapter = modelAdapters.first,
              let migratingAdapter = modelAdapter
                as? any ChangeFeedResetMigrating else { return }

        let stateKey = changeFeedMigrationStateKey(for: context)
        var stored = try storedChangeFeedMigrationState(for: context)
        if stored == nil {
            let initial = ChangeFeedMigrationState(
                key: stateKey,
                accountScopeIdentifier: context.accountScopeIdentifier,
                zoneID: modelAdapter.recordZoneID,
                epoch: ChangeFeedMigrationState.initialEpoch,
                mode: .initialImport,
                phase: .requested
            )
            try persistChangeFeedMigrationState(initial)
            stored = initial
        }
        guard var migration = stored, migration.phase != .completed else {
            activeChangeFeedMigration = nil
            try completeRestoredBackupRecoveryIfNeeded(
                expectedEventIdentifier: stored?
                    .backupRestoreEventIdentifier
            )
            return
        }
        // A cold or unavailable adapter is not completion evidence. Only the
        // exact durable terminal marker can close the finishing crash window.
        if migration.phase == .finishing {
            let completionIsDurable = try await migratingAdapter
                .changeFeedResetCompletionIsDurable(
                    accountScopeIdentifier: migration.accountScopeIdentifier,
                    epoch: migration.epoch,
                    mode: migration.mode
                )
            try await revalidateRunContext(context)
            if completionIsDurable {
                if migration.mode == .encryptedDataReset {
                    try clearConfiguredZoneTerminal(
                        modelAdapter.recordZoneID,
                        accountScopeIdentifier: context.accountScopeIdentifier
                    )
                }
                migration.phase = .completed
                try persistChangeFeedMigrationState(migration)
                activeChangeFeedMigration = nil
                try completeRestoredBackupRecoveryIfNeeded(
                    expectedEventIdentifier: migration
                        .backupRestoreEventIdentifier
                )
                return
            }
            migration.phase = .requested
        }
        if migration.phase == .serverBootstrap || migration.phase == .reconciled {
            let canResume = try await migratingAdapter.changeFeedServerBootstrapCursorIsResumable(
                accountScopeIdentifier: migration.accountScopeIdentifier,
                epoch: migration.epoch,
                mode: migration.mode,
                requireCommittedCursor: migration.phase == .reconciled
            )
            try await revalidateRunContext(context)
            if canResume {
                let hasEstablishedServerEvidence = try await migratingAdapter
                    .hasChangeFeedEstablishedServerEvidence()
                try await revalidateRunContext(context)
                if hasEstablishedServerEvidence {
                    try markConfiguredZoneEstablished(
                        modelAdapter.recordZoneID,
                        accountScopeIdentifier: context.accountScopeIdentifier,
                        validating: context
                    )
                    try checkRunContext(context)
                }
                try resetDatabaseToken()
                resetActiveTokens()
                activeChangeFeedMigration = migration
                return
            }
        }
        migration.phase = .requested
        try persistChangeFeedMigrationState(migration)
        activeChangeFeedMigration = migration

        // A database cursor is not record-zone evidence. It may predate this
        // configured zone, so only the adapter's valid server record proof or
        // a previously persisted lifecycle marker may establish the zone.
        let hasEstablishedServerEvidence = try await migratingAdapter
            .hasChangeFeedEstablishedServerEvidence()
        try await revalidateRunContext(context)
        if hasEstablishedServerEvidence {
            try markConfiguredZoneEstablished(
                modelAdapter.recordZoneID,
                accountScopeIdentifier: context.accountScopeIdentifier,
                validating: context
            )
            try checkRunContext(context)
        }

        try await migratingAdapter.prepareChangeFeedReset(
            accountScopeIdentifier: context.accountScopeIdentifier,
            epoch: migration.epoch,
            mode: migration.mode
        )
        try await revalidateRunContext(context)
        migration.phase = .prepared
        activeChangeFeedMigration = migration
        try persistChangeFeedMigrationState(migration)
        try await migratingAdapter.beginChangeFeedServerBootstrap(
            accountScopeIdentifier: context.accountScopeIdentifier,
            epoch: migration.epoch,
            mode: migration.mode
        )
        try await revalidateRunContext(context)

        // A nil database and zone token is the explicit full-server bootstrap
        // contract. Do not reuse a token from the pre-change-feed transport.
        try resetDatabaseToken()
        resetActiveTokens()
        try await modelAdapter.saveToken(nil)
        try await revalidateRunContext(context)
        migration.phase = .serverBootstrap
        activeChangeFeedMigration = migration
        try persistChangeFeedMigrationState(migration)
    }

    /// Runs exactly after the nil-token feed has consumed its pages and before
    /// upload discovery.  Remote tracking rows and the target Realm's durable
    /// mutation journal win over captured provenance during reconciliation.
    @BigSyncBackgroundActor
    internal func reconcileChangeFeedMigrationIfNeeded(
        context: RunContext
    ) async throws {
        guard var migration = activeChangeFeedMigration,
              migration.phase == .serverBootstrap else { return }
        guard let adapter = modelAdapters.first
            as? any ChangeFeedResetMigrating else { return }
        try await adapter.reconcileAfterChangeFeedServerBootstrap(
            accountScopeIdentifier: migration.accountScopeIdentifier,
            epoch: migration.epoch,
            mode: migration.mode
        )
        try await revalidateRunContext(context)
        migration.phase = .reconciled
        activeChangeFeedMigration = migration
        try persistChangeFeedMigrationState(migration)
    }

    /// Called only at the normal terminal receipt, after the post-upload
    /// refetch establishes quiescence.  Interrupted migrations intentionally
    /// retain their non-complete state and restart safely with nil tokens.
    @BigSyncBackgroundActor
    internal func finishChangeFeedMigrationIfNeeded(
        context: RunContext
    ) async throws {
        guard var migration = activeChangeFeedMigration,
              migration.phase == .reconciled else { return }
        migration.phase = .finishing
        activeChangeFeedMigration = migration
        try persistChangeFeedMigrationState(migration)
        guard let modelAdapter = modelAdapters.first,
              let migratingAdapter = modelAdapter
                as? any ChangeFeedResetMigrating else { return }
        try await migratingAdapter.finishChangeFeedReset(
            accountScopeIdentifier: migration.accountScopeIdentifier,
            epoch: migration.epoch,
            mode: migration.mode
        )
        try await revalidateRunContext(context)
        if migration.mode == .encryptedDataReset {
            // Clear the terminal fence only after every adapter has completed
            // its journal-backed re-upload and the normal terminal drain has
            // proven quiescence. Clearing before the durable `completed`
            // marker makes the crash window safely resumable.
            try clearConfiguredZoneTerminal(
                modelAdapter.recordZoneID,
                accountScopeIdentifier: migration.accountScopeIdentifier
            )
        }
        migration.phase = .completed
        try persistChangeFeedMigrationState(migration)
        activeChangeFeedMigration = nil
        try completeRestoredBackupRecoveryIfNeeded(
            expectedEventIdentifier: migration.backupRestoreEventIdentifier
        )
    }

#if DEBUG
    @BigSyncBackgroundActor
    func _test_validateSynchronizationAccount() async throws {
        let attemptID = synchronizationAttemptID
        let fenceGeneration =
            accountScopeAuthorityFence.invalidationGenerationSnapshot
        _ = try await validateSynchronizationAccount(
            attemptID: attemptID,
            fenceGeneration: fenceGeneration
        )
    }

    @BigSyncBackgroundActor
    func _test_validateAccountBootstrap() async throws {
        let attemptID = synchronizationAttemptID
        let fenceGeneration =
            accountScopeAuthorityFence.invalidationGenerationSnapshot
        try await validateAccountAvailabilityIfNeeded(
            attemptID: attemptID,
            fenceGeneration: fenceGeneration
        )
        _ = try await validateSynchronizationAccount(
            attemptID: attemptID,
            fenceGeneration: fenceGeneration
        )
    }

    @BigSyncBackgroundActor
    func _test_requireBackupDetectionRetry(_ error: Error) {
        backupDetectionError = error
    }
#endif
    
    /// Cancel synchronization. It will cause a current synchronization to end with a `cancelled` error.
    @BigSyncBackgroundActor
    @objc public func cancelSynchronization() {
        cancelSynchronization(category: .explicitSynchronizationCancellation)
    }

    @BigSyncBackgroundActor
    private func cancelSynchronization(category: BigSyncSynchronizationFailure.Category) {
        // Capture the origin before revoking attempt/run ownership.
        let cancelledAttemptID = synchronizationAttemptID
        let cancelledRunID = activeRunContext?.runID
        synchronizationAttemptID = UUID()
        cancelAttemptCallbacks(for: cancelledAttemptID)
        activeRunContext = nil
        activeChangeFeedMigration = nil
        preparedZoneIDsInCurrentRun.removeAll()
        activeAccountValidationAuthority = nil
        activeReceiptAuthorizationID = nil
        reservedReceiptAuthorizationID = nil
        changeRequestProcessor.reset()
        synchronizationTask?.cancel()
        synchronizationTask = nil
        if !cancelSync {
            logger.info("QSCloudKitSynchronizer >> Cancelling synchronization...")
        }
        cancelSync = true
        syncing = false
        lastUploadPerformedMutations = false
        retrySleepUntil = nil
        consecutiveTransientCloudKitFailures = 0
        consecutiveTokenRecoveryRetries = 0
        
        for adapter in modelAdapters {
            adapter.cancelSynchronization()
        }
        finishSynchronizationDrain(
            with: .failure(CancellationError()),
            failureCategory: category,
            failureAttemptIdentifier: cancelledAttemptID,
            failureRunIdentifier: cancelledRunID
        )
    }

    /// Establishes a logical cancellation barrier before destructive metadata
    /// or zone changes. Operation callbacks are fenced by attempt ID, so the
    /// barrier does not need a second lock or an unbounded operation poll.
    @BigSyncBackgroundActor
    public func cancelSynchronizationAndWait() async {
        cancelSynchronization()
        // Capture each adapter's cancelled work before the first suspension.
        // A foreground successor may start while processor/callback work joins;
        // this older barrier must never discover and cancel its new tasks.
        let adapterBarriers = modelAdapters.map { $0.captureCancellationBarrier() }
        // Do not await the orchestration task itself. An async CloudKit request
        // is allowed to ignore cooperative task cancellation and can therefore
        // remain suspended indefinitely. Attempt/run-context fencing prevents
        // that task from publishing anything if it eventually resumes; the
        // barriers below cover the callback and adapter work that can mutate
        // durable state.
        await changeRequestProcessor.waitForProcessingToStop()
        await waitForRunCallbacksToFinish()
        for barrier in adapterBarriers {
            await barrier()
        }
    }
    
    /**
     *  Deletes saved database token, so next synchronization will include changes in all record zones in the database.
     * This does not reset tokens stored by model adapters.
     */
    @BigSyncBackgroundActor
    @objc internal func resetDatabaseToken() throws {
        try persistDatabaseToken(nil)
    }
    
    internal func activeZoneToken(zoneID: CKRecordZone.ID) -> RecordZoneChangeCursor? {
        return activeZoneTokens[zoneID]
    }
    
    /// Ensures that the one active custom zone of a disposable synchronizer
    /// client no longer exists.
    ///
    /// The caller must discard the synchronizer and all of its adapters after
    /// this succeeds: their local tracking state now refers to an absent zone.
    /// This is intentionally limited to a client whose every adapter targets
    /// one identical zone, such as an isolated end-to-end test client.
    ///
    /// CloudKit reporting the zone already absent is also success. That makes
    /// a crash after remote delete but before the caller's local receipt
    /// durably resumable.
    @BigSyncBackgroundActor
    public func deleteActiveRecordZoneForDisposableClient(
        using receipt: SynchronizationReceipt
    ) async throws {
        let activeZoneIDs = Set(modelAdapters.map(\.recordZoneID))
        guard activeZoneIDs.count == 1,
              let activeZoneID = activeZoneIDs.first else {
            throw OneOffRecordZoneResetError.disposableClientMustUseExactlyOneRecordZone
        }
        try await deleteDisposableRecordZoneIfPresent(
            activeZoneID,
            using: receipt
        )
    }

    private func deleteDisposableRecordZoneIfPresent(
        _ zoneID: CKRecordZone.ID,
        using receipt: SynchronizationReceipt
    ) async throws {
        guard allowsDisposableZoneDeletion else {
            throw OneOffRecordZoneResetError.disposableZoneDeletionNotAllowed
        }
        guard receipt.issuerID == synchronizationReceiptIssuerID else {
            throw OneOffRecordZoneResetError.cloudKitAccountChanged
        }
        guard activeReceiptAuthorizationID == receipt.authorizationID else {
            throw OneOffRecordZoneResetError.cloudKitAccountChanged
        }
        guard reservedReceiptAuthorizationID == nil else {
            throw OneOffRecordZoneResetError.cloudKitAccountChanged
        }
        // Reserve before suspending so a concurrent/replayed call cannot use
        // this authorization. Consume only after a terminal delete outcome;
        // transient CloudKit failures may safely retry the same fenced receipt.
        reservedReceiptAuthorizationID = receipt.authorizationID
        var shouldConsumeAuthorization = false
        func validateReservedAuthorization() throws {
            guard activeReceiptAuthorizationID == receipt.authorizationID,
                  reservedReceiptAuthorizationID == receipt.authorizationID else {
                throw OneOffRecordZoneResetError.cloudKitAccountChanged
            }
        }
        defer {
            if reservedReceiptAuthorizationID == receipt.authorizationID {
                reservedReceiptAuthorizationID = nil
            }
            if shouldConsumeAuthorization,
               activeReceiptAuthorizationID == receipt.authorizationID {
                activeReceiptAuthorizationID = nil
            }
        }
        do {
            try await ensureCurrentAccount(receipt.accountIdentifier)
            try validateReservedAuthorization()
            do {
                try await deleteRecordZone(zoneID)
            } catch {
                guard isMissingRecordZoneError(error) else { throw error }
            }
            try validateReservedAuthorization()
            try await ensureCurrentAccount(receipt.accountIdentifier)
            try validateReservedAuthorization()
            shouldConsumeAuthorization = true
        } catch {
            throw error
        }
    }

    @BigSyncBackgroundActor
    private func ensureCurrentAccount(_ expectedIdentifier: String) async throws {
        guard try await accountIdentifierProvider() == expectedIdentifier else {
            throw OneOffRecordZoneResetError.cloudKitAccountChanged
        }
    }

    @BigSyncBackgroundActor
    private func deleteRecordZone(_ zoneID: CKRecordZone.ID) async throws {
        try await zoneStore.deleteRecordZone(withID: zoneID)
    }

    private func isMissingRecordZoneError(_ error: Error) -> Bool {
        let nsError = error as NSError
        return nsError.domain == CKErrorDomain &&
            [
                CKError.zoneNotFound.rawValue,
                CKError.userDeletedZone.rawValue,
            ].contains(nsError.code)
    }

    /// Model adapters in use by this synchronizer
    public var modelAdapters: [ModelAdapter] {
        return Array(modelAdapterDictionary.values)
    }

    /// Returns whether `adapter` is the synchronizer's sole private-zone
    /// adapter. Re-registering the same instance is idempotent; every other
    /// topology is rejected at configuration time.
    internal func canAddModelAdapter(_ adapter: ModelAdapter) -> Bool {
        if let existing = modelAdapterDictionary[adapter.recordZoneID] {
            return existing === adapter
        }
        guard modelAdapterDictionary.isEmpty,
              adapter.recordZoneID.ownerName == CKCurrentUserDefaultName,
              adapter.recordZoneID != CKRecordZone.default().zoneID else {
            return false
        }
#if DEBUG
        if allowsRecordZoneRebindingForTesting {
            return true
        }
#endif
        guard adapter.recordZoneID == recordZoneID,
              adapter is any ChangeFeedResetMigrating else { return false }
        return true
    }
    
    /// Adds a new model adapter to be synchronized with CloudKit.
    /// - Parameter adapter: The adapter to be managed by this synchronizer.
    public func addModelAdapter(_ adapter: ModelAdapter) {
        precondition(
            canAddModelAdapter(adapter),
            "BigSyncKit supports exactly one adapter in one private custom record zone"
        )
#if DEBUG
        if allowsRecordZoneRebindingForTesting,
           modelAdapterDictionary.isEmpty,
           adapter.recordZoneID != recordZoneID {
            recordZoneID = adapter.recordZoneID
            durableStateNamespace = Self.makeDurableStateNamespace(
                identifier: identifier,
                containerIdentifier: containerIdentifier,
                databaseScope: database.databaseScope,
                recordZoneID: adapter.recordZoneID
            )
        }
        allowsRecordZoneRebindingForTesting = false
#endif
        modelAdapterDictionary[adapter.recordZoneID] = adapter
        adapter.modelAdapterDelegate = self
    }
    
}

extension CloudKitSynchronizer: ModelAdapterDelegate {
    public func needsInitialSetup() async throws {
        try await resetSyncCachesOwnedByCurrentFlow(
            includingAdapters: false
        )
    }
    
    public func hasChangesToUpload() async {
        guard !cancelledDueToUnauthentication else { return }
        guard !reportPendingCloudAccountPortIfNeeded() else { return }
        beginSynchronization()
    }
}
