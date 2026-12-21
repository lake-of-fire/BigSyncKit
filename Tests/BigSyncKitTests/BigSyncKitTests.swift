import XCTest
#if os(iOS)
import UIKit
#endif
import CloudKit
import CoreFoundation
import CryptoKit
import Logging
@_spi(CloudKitE2E) @testable import BigSyncKit
import RealmSwift
import RealmSwiftGaps

/// Account revalidation preserves the original operation failure alongside its
/// exact account-change cause. A generic wrapper is not proof of replacement.
private func isAccountReplacementFailure(_ error: Error) -> Bool {
    if (error as? OneOffRecordZoneResetError) == .cloudKitAccountChanged { return true }
    let wrapped = error as NSError
    let expected = OneOffRecordZoneResetError.cloudKitAccountChanged as NSError
    guard wrapped.domain == "BigSyncKit.CloudKitOperationRevalidation", wrapped.code == 1,
          let accountFailure = wrapped.userInfo[NSUnderlyingErrorKey] as? NSError,
          accountFailure.domain == expected.domain, accountFailure.code == expected.code,
          let operationFailures = wrapped.userInfo[NSMultipleUnderlyingErrorsKey] as? [NSError],
          !operationFailures.isEmpty else { return false }
    return true
}

/// Realm exposes persisted properties through KVC, but a Swift @Persisted
/// key path has no Objective-C key-path string for NSObject.observe to extract.
/// Use the actual persisted column and preserve the synchronous KVO call stack.
private final class RelationshipColumnObservation: NSObject {
    private var observedObject: NSObject?
    private let keyPath: String
    private let onChange: @Sendable () -> Void

    init(object: NSObject, keyPath: String, onChange: @escaping @Sendable () -> Void) {
        observedObject = object
        self.keyPath = keyPath
        self.onChange = onChange
        super.init()
        object.addObserver(self, forKeyPath: keyPath, options: [.new], context: nil)
    }

    override func observeValue(forKeyPath keyPath: String?, of object: Any?,
                               change: [NSKeyValueChangeKey: Any]?, context: UnsafeMutableRawPointer?) {
        onChange()
    }

    func invalidate() {
        guard let object = observedObject else { return }
        observedObject = nil
        object.removeObserver(self, forKeyPath: keyPath)
    }

    deinit { invalidate() }
}

private final class DictionaryKeyValueStore: NSObject, KeyValueStore {
    private var storage = [String: Any]()
    var synchronizesDurably = true

    var propertyListEntries: [String: [String: Any]] {
        storage.compactMapValues { $0 as? [String: Any] }
    }

    func object(forKey defaultName: String) -> Any? { storage[defaultName] }
    func bool(forKey defaultName: String) -> Bool { storage[defaultName] as? Bool ?? false }
    func set(value: Any?, forKey defaultName: String) { storage[defaultName] = value }
    func set(boolValue: Bool, forKey defaultName: String) { storage[defaultName] = boolValue }
    func removeObject(forKey defaultName: String) { storage.removeValue(forKey: defaultName) }
    func synchronize() -> Bool { synchronizesDurably }
}

private struct RealmAdapterFixtureCleanup {
    let configuration: Realm.Configuration
    let dispose: @Sendable () async -> Void
}

private enum TestSynchronizationError: Error {
    case initialSetupFailed
    case backupDetectionFailed
    case accountScopeInvalidationFailed
    case terminalForwardingFailed
    case importedPersistenceCacheFailed
    case subscriptionMutationFailed
}

@BigSyncBackgroundActor
private final class TerminalCallbackObservation: NSObject {
    private let synchronizer: CloudKitSynchronizer
    private(set) var sawCompletedDrain = false

    init(synchronizer: CloudKitSynchronizer) {
        self.synchronizer = synchronizer
    }

    @objc func synchronizerDidSynchronize(_ notification: Notification) {
        guard notification.object as? CloudKitSynchronizer === synchronizer else {
            return
        }
        sawCompletedDrain = !synchronizer.synchronizationDrainIsActive
        synchronizer.beginSynchronization()
    }
}

@BigSyncBackgroundActor
private final class ProcessKillCompletionDelegate:
    CloudKitSynchronizerDelegate {
    private(set) var didSync = false
    private(set) var didFail = false

    func synchronizerWillFetchChanges(
        _ synchronizer: CloudKitSynchronizer,
        in recordZone: CKRecordZone.ID
    ) {}

    func synchronizerWillUploadChanges(
        _ synchronizer: CloudKitSynchronizer,
        to recordZone: CKRecordZone.ID
    ) {}

    func synchronizerDidSync(_ synchronizer: CloudKitSynchronizer) {
        didSync = true
    }

    func synchronizerDidfailToSync(
        _ synchronizer: CloudKitSynchronizer,
        error: Error
    ) {
        didFail = true
    }

    func synchronizer(
        _ synchronizer: CloudKitSynchronizer,
        zoneIDWasDeleted zoneID: CKRecordZone.ID
    ) {}
}

private struct FakeZoneChangePage {
    let zoneID: CKRecordZone.ID
    let records: [CKRecord]
    let deletedRecordIDs: [CKRecord.ID]
    let moreComing: Bool
}

private struct FakeDatabaseChangePage {
    let changedZoneIDs: [CKRecordZone.ID]
    let deletions: [CloudKitZoneDeletion]
    let moreComing: Bool
}

private final class FakeCloudKitDatabase: NSObject, CloudKitDatabaseAdapter, @unchecked Sendable {
    var databaseScope: CKDatabase.Scope { .private }
    var deleteZoneError: Error?
    var completesModifyOperations = true
    var completesFetchDatabaseChanges = true
    var completesRecordZoneFetches = true
    var completesRecordZoneSaves = true
    // Allows a zero-zone token probe to reach its terminal callback.
    var completesEmptyZoneChangeOperation = false
    var zoneExists = true
    var recordZoneFetchHandler: (@Sendable () -> Void)?
    var completesSubscriptionFetches = true
    var subscriptionLookupError: Error?
    var subscriptionSaveError: Error?
    var subscriptionDeleteError: Error?
    var subscriptionSaveHandler: (@Sendable (Int) -> Void)?
    var accountIdentifierAfterNextSubscriptionLookup: String?
    var accountIdentifierAfterNextSubscriptionSave: String?
    var accountIdentifierAfterNextSubscriptionDelete: String?
    var reportsDeletedRecordsAsUnknownItems = false
    var partialSaveErrorsByRecordID = [CKRecord.ID: NSError]()
    var partialSaveErrorsOnceByRecordID = [CKRecord.ID: NSError]()
    var partialDeleteErrorsByRecordID = [CKRecord.ID: NSError]()
    var partialDeleteErrorsOnceByRecordID = [CKRecord.ID: NSError]()
    var recordMutationTopLevelError: Error?
    /// Test-only one-shot transport failure. A real CloudKit retry receives a
    /// fresh operation, so leaving the injected error installed would model a
    /// permanently failing server rather than an encrypted-key reset event.
    var recordMutationTopLevelErrorOnce: Error?
    var accountIdentifier = "test-account"
    var accountIdentifierAfterNextRecordFetch: String?
    var accountIdentifierAfterNextZoneFetch: String?
    var accountIdentifierAfterNextZoneSave: String?
    // Review findings 3 and 4 test seams for account replacement at callback
    // and final CloudKit mutation boundaries.
    var accountIdentifierAfterNextDatabaseChangesFetch: String?
    var databaseDeletedZoneIDs = [CKRecordZone.ID]()
    var fetchedSubscriptions = [CKSubscription]()
    var accountIdentifierAfterNextMigrationMarkerSave: String?
    var accountIdentifierAfterNextModifyRecords: String?
    var accountIdentifierAfterNextZoneDeletion: String?
    var migrationClaimFetchDelayNanoseconds: UInt64?
    var deleteZoneDelayNanoseconds: UInt64?
    var deleteZoneHandler: (@Sendable () -> Void)?
    var zoneChangePages = [FakeZoneChangePage]()
    var databaseChangePages = [FakeDatabaseChangePage]()
    var nextDatabaseChangesError: Error?
    var databaseCursorErrors: [CKError.Code] = []
    var nextRecordZoneChangesError: Error?
    var reviewDatabaseGate: (@Sendable () async throws -> Void)?
    var reviewZoneGate: (@Sendable () async throws -> Void)?
    var reviewZoneSaveGate: (@Sendable () async throws -> Void)?
    var reviewMutationGate: (@Sendable () async throws -> Void)?
    var reviewMaximumMutationCount: Int?
    private(set) var reviewMutationBatchCounts = [Int]()
    private(set) var deletedZoneIDs = [CKRecordZone.ID]()
    private(set) var savedSubscriptionCount = 0
    private(set) var savedSubscriptions = [CKSubscription]()
    private(set) var deletedSubscriptionIDs = [CKSubscription.ID]()
    private(set) var subscriptionFetchCount = 0
    private(set) var modifySubscriptionOperationCount = 0
    private(set) var modifyRecordsOperationCount = 0
    private(set) var recordZoneFetchCount = 0
    private(set) var databaseChangeFetchCount = 0
    private(set) var lastDatabaseChangeCursor: DatabaseChangeCursor?
    private(set) var recordZoneChangeFetchCount = 0
    private(set) var lastRecordZoneChangeCursor: RecordZoneChangeCursor?
    private(set) var recordZoneChangeRequests: [(
        cursor: RecordZoneChangeCursor?, limit: Int?, requestedAt: Date
    )] = []
    private(set) var savedZoneCount = 0
    private(set) var modifyRecordsAtomicValues = [Bool]()
    private(set) var modifyRecordsSavePolicies = [CKModifyRecordsOperation.RecordSavePolicy]()
    private let recordsLock = NSLock()
    private var records = [CKRecord.ID: CKRecord]()
    private var conditionallyFetchedRecordIDs = Set<CKRecord.ID>()

    private func withRecordsLock<T>(_ operation: () throws -> T) rethrows -> T {
        recordsLock.lock()
        defer { recordsLock.unlock() }
        return try operation()
    }

    func setDate(_ date: Date, field: String, for recordID: CKRecord.ID) {
        withRecordsLock {
            records[recordID]?[field] = date as CKRecordValue
        }
    }

    func seed(_ record: CKRecord) {
        withRecordsLock {
            records[record.recordID] = record
        }
    }

    func record(for recordID: CKRecord.ID) -> CKRecord? {
        withRecordsLock { records[recordID] }
    }

    func removeAllRecords() {
        withRecordsLock {
            records.removeAll()
            conditionallyFetchedRecordIDs.removeAll()
        }
    }

}

@available(iOS 15.0, macOS 12.0, watchOS 8.0, *)
extension FakeCloudKitDatabase: CloudKitSubscriptionStore {
    func subscription(withID identifier: CKSubscription.ID) async throws
        -> CKSubscription? {
        subscriptionFetchCount += 1
        if let subscriptionLookupError {
            throw subscriptionLookupError
        }
        guard completesSubscriptionFetches else {
            // Some cancellation-barrier tests deliberately model a CloudKit
            // callback that never arrives, even after its owning task is
            // cancelled. An unsafe continuation is intentional here: a
            // checked continuation would diagnose the simulated abandonment
            // as an implementation bug when the test fixture is released.
            return try await withUnsafeThrowingContinuation {
                (_: UnsafeContinuation<CKSubscription?, Error>) in
            }
        }
        let subscription = fetchedSubscriptions.first {
            $0.subscriptionID == identifier
        }
        if let nextAccountIdentifier =
            accountIdentifierAfterNextSubscriptionLookup {
            accountIdentifier = nextAccountIdentifier
            accountIdentifierAfterNextSubscriptionLookup = nil
        }
        return subscription
    }

    func save(subscription: CKSubscription) async throws -> CKSubscription {
        savedSubscriptionCount += 1
        savedSubscriptions.append(subscription)
        subscriptionSaveHandler?(savedSubscriptionCount)
        if let subscriptionSaveError {
            throw subscriptionSaveError
        }
        if let nextAccountIdentifier = accountIdentifierAfterNextSubscriptionSave {
            accountIdentifier = nextAccountIdentifier
            accountIdentifierAfterNextSubscriptionSave = nil
        }
        return subscription
    }

    func deleteSubscription(withID identifier: CKSubscription.ID) async throws {
        deletedSubscriptionIDs.append(identifier)
        if let subscriptionDeleteError {
            throw subscriptionDeleteError
        }
        if let nextAccountIdentifier =
            accountIdentifierAfterNextSubscriptionDelete {
            accountIdentifier = nextAccountIdentifier
            accountIdentifierAfterNextSubscriptionDelete = nil
        }
    }
}

@available(iOS 15.0, macOS 12.0, watchOS 8.0, *)
extension FakeCloudKitDatabase: CloudKitZoneStore {
    func recordZone(withID identifier: CKRecordZone.ID) async throws
        -> CKRecordZone {
        recordZoneFetchCount += 1
        recordZoneFetchHandler?()
        guard completesRecordZoneFetches else {
            try await Task.sleep(nanoseconds: .max)
            throw CancellationError()
        }
        if let nextAccountIdentifier = accountIdentifierAfterNextZoneFetch {
            accountIdentifier = nextAccountIdentifier
            accountIdentifierAfterNextZoneFetch = nil
        }
        guard zoneExists else {
            throw CKError(.zoneNotFound)
        }
        return CKRecordZone(zoneID: identifier)
    }

    func save(recordZone: CKRecordZone) async throws -> CKRecordZone {
        savedZoneCount += 1
        try await reviewZoneSaveGate?()
        guard completesRecordZoneSaves else {
            try await Task.sleep(nanoseconds: .max)
            throw CancellationError()
        }
        if let nextAccountIdentifier = accountIdentifierAfterNextZoneSave {
            accountIdentifier = nextAccountIdentifier
            accountIdentifierAfterNextZoneSave = nil
        }
        zoneExists = true
        return recordZone
    }

    func deleteRecordZone(withID identifier: CKRecordZone.ID) async throws {
        deletedZoneIDs.append(identifier)
        deleteZoneHandler?()
        if let nextAccountIdentifier = accountIdentifierAfterNextZoneDeletion {
            accountIdentifier = nextAccountIdentifier
            accountIdentifierAfterNextZoneDeletion = nil
        }
        if let deleteZoneDelayNanoseconds {
            try await Task.sleep(nanoseconds: deleteZoneDelayNanoseconds)
        }
        if let deleteZoneError {
            throw deleteZoneError
        }
    }
}

@available(iOS 15.0, macOS 12.0, watchOS 8.0, *)
extension FakeCloudKitDatabase: CloudKitRecordStore {
    func modifyRecords(
        saving recordsToSave: [CKRecord],
        deleting recordIDsToDelete: [CKRecord.ID],
        savePolicy: CKModifyRecordsOperation.RecordSavePolicy,
        atomically: Bool
    ) async throws -> CloudKitRecordMutationResults {
        modifyRecordsOperationCount += 1
        let attemptedCount = recordsToSave.count + recordIDsToDelete.count
        reviewMutationBatchCounts.append(attemptedCount)
        try await reviewMutationGate?()
        if let maximum = reviewMaximumMutationCount, attemptedCount > maximum {
            throw CKError(.limitExceeded)
        }
        modifyRecordsAtomicValues.append(atomically)
        modifyRecordsSavePolicies.append(savePolicy)
        guard completesModifyOperations else {
            try await Task.sleep(nanoseconds: .max)
            throw CancellationError()
        }
        if let recordMutationTopLevelErrorOnce {
            self.recordMutationTopLevelErrorOnce = nil
            throw recordMutationTopLevelErrorOnce
        }
        if let recordMutationTopLevelError {
            throw recordMutationTopLevelError
        }
        if let nextAccountIdentifier = accountIdentifierAfterNextModifyRecords {
            accountIdentifier = nextAccountIdentifier
            accountIdentifierAfterNextModifyRecords = nil
        }
        if let nextAccountIdentifier = accountIdentifierAfterNextMigrationMarkerSave,
           !recordsToSave.isEmpty {
            accountIdentifier = nextAccountIdentifier
            accountIdentifierAfterNextMigrationMarkerSave = nil
        }

        var saveResults = [CKRecord.ID: Result<CKRecord, Error>]()
        for record in recordsToSave {
            if let error = partialSaveErrorsOnceByRecordID.removeValue(
                forKey: record.recordID
            ) ?? partialSaveErrorsByRecordID[record.recordID] {
                saveResults[record.recordID] = .failure(error)
                continue
            }
            let existing = withRecordsLock { records[record.recordID] }
            let wasConditionallyFetched = withRecordsLock {
                conditionallyFetchedRecordIDs.contains(record.recordID)
            }
            if savePolicy == .ifServerRecordUnchanged,
               let existing,
               !wasConditionallyFetched {
                saveResults[record.recordID] = .failure(
                    CKError(
                        .serverRecordChanged,
                        userInfo: [CKRecordChangedErrorServerRecordKey: existing]
                    )
                )
                continue
            }
            withRecordsLock {
                records[record.recordID] = record
                conditionallyFetchedRecordIDs.remove(record.recordID)
            }
            saveResults[record.recordID] = .success(record)
        }

        var deleteResults = [CKRecord.ID: Result<Void, Error>]()
        for recordID in recordIDsToDelete {
            if let error = partialDeleteErrorsOnceByRecordID.removeValue(
                forKey: recordID
            ) ?? partialDeleteErrorsByRecordID[recordID] {
                deleteResults[recordID] = .failure(error)
            } else if reportsDeletedRecordsAsUnknownItems {
                deleteResults[recordID] = .failure(CKError(.unknownItem))
            } else {
                _ = withRecordsLock { records.removeValue(forKey: recordID) }
                deleteResults[recordID] = .success(())
            }
        }
        return CloudKitRecordMutationResults(
            saveResults: saveResults,
            deleteResults: deleteResults
        )
    }
}

@available(iOS 15.0, macOS 12.0, watchOS 8.0, *)
extension FakeCloudKitDatabase: CloudKitChangeFeed {
    func databaseChanges(since cursor: DatabaseChangeCursor?, resultsLimit: Int?) async throws -> CloudKitDatabaseChangePage {
        try await reviewDatabaseGate?()
        if let nextDatabaseChangesError {
            self.nextDatabaseChangesError = nil
            throw nextDatabaseChangesError
        }
        if cursor != nil, !databaseCursorErrors.isEmpty {
            throw CKError(databaseCursorErrors.removeFirst())
        }
        guard completesFetchDatabaseChanges else {
            return try await withUnsafeThrowingContinuation {
                (_: UnsafeContinuation<CloudKitDatabaseChangePage, Error>) in
            }
        }
        if let nextAccountIdentifier = accountIdentifierAfterNextDatabaseChangesFetch {
            accountIdentifier = nextAccountIdentifier
            accountIdentifierAfterNextDatabaseChangesFetch = nil
        }
        databaseChangeFetchCount += 1
        lastDatabaseChangeCursor = cursor
        let page = databaseChangePages.isEmpty
            ? FakeDatabaseChangePage(
                changedZoneIDs: [],
                deletions: databaseDeletedZoneIDs.map {
                    CloudKitZoneDeletion(zoneID: $0, kind: .deleted)
                },
                moreComing: false
            )
            : databaseChangePages.removeFirst()
        return CloudKitDatabaseChangePage(
            cursor: DatabaseChangeCursor(
                serializedData: Data("database-\(databaseChangeFetchCount)".utf8)
            ),
            changedZoneIDs: page.changedZoneIDs,
            deletions: page.deletions,
            moreComing: page.moreComing
        )
    }

    func recordZoneChanges(in zoneID: CKRecordZone.ID, since cursor: RecordZoneChangeCursor?, desiredKeys: [CKRecord.FieldKey]?, resultsLimit: Int?) async throws -> CloudKitRecordZoneChangePage {
        recordZoneChangeRequests.append((cursor, resultsLimit, Date()))
        try await reviewZoneGate?()
        if let nextRecordZoneChangesError {
            self.nextRecordZoneChangesError = nil
            throw nextRecordZoneChangesError
        }
        guard zoneExists else {
            throw CKError(.zoneNotFound)
        }
        guard !zoneChangePages.isEmpty || completesEmptyZoneChangeOperation else {
            return try await withUnsafeThrowingContinuation {
                (_: UnsafeContinuation<CloudKitRecordZoneChangePage, Error>) in
            }
        }
        recordZoneChangeFetchCount += 1
        lastRecordZoneChangeCursor = cursor
        let page = zoneChangePages.isEmpty
            ? FakeZoneChangePage(zoneID: zoneID, records: [], deletedRecordIDs: [], moreComing: false)
            : zoneChangePages.removeFirst()
        return CloudKitRecordZoneChangePage(
            cursor: RecordZoneChangeCursor(serializedData: Data("zone-\(recordZoneChangeFetchCount)".utf8)),
            records: page.records,
            deletedRecordIDs: page.deletedRecordIDs,
            moreComing: page.moreComing
        )
    }
}

private final class FakeModelAdapterDelegate: ModelAdapterDelegate {
    private(set) var initialSetupCount = 0
    private(set) var uploadWakeupCount = 0
    // Review finding 1 test seam for throwing adapter readiness.
    var initialSetupHandler: (@Sendable () async throws -> Void)?

    func needsInitialSetup() async throws {
        initialSetupCount += 1
        try await initialSetupHandler?()
    }

    func hasChangesToUpload() async {
        uploadWakeupCount += 1
    }
}

private actor AsyncGate {
    private var continuations: [CheckedContinuation<Void, Never>] = []
    private var isOpen = false

    // Cancellation does not release this test barrier; its owner must open it.
    func wait() async {
        guard !isOpen else { return }
        await withCheckedContinuation {
            continuations.append($0)
        }
    }

    func open() {
        guard !isOpen else { return }
        isOpen = true
        let waiting = continuations
        continuations.removeAll()
        for continuation in waiting {
            continuation.resume()
        }
    }

    func hasOpened() -> Bool {
        isOpen
    }

    func waitingCount() -> Int {
        continuations.count
    }
}

private actor AccountIdentifierSequence {
    private var identifiers: [String]

    init(_ identifiers: [String]) {
        self.identifiers = identifiers
    }

    func next() -> String {
        guard identifiers.count > 1 else {
            return identifiers[0]
        }
        return identifiers.removeFirst()
    }
}

private actor GatedAccountIdentifierSequence {
    private var identifiers: [String]
    private var callCount = 0
    private let gatedCall: Int
    private let enteredConfirmation: XCTestExpectation
    private let releaseGate: AsyncGate

    init(
        _ identifiers: [String],
        gatedCall: Int,
        enteredConfirmation: XCTestExpectation,
        releaseGate: AsyncGate
    ) {
        self.identifiers = identifiers
        self.gatedCall = gatedCall
        self.enteredConfirmation = enteredConfirmation
        self.releaseGate = releaseGate
    }

    func next() async -> String {
        callCount += 1
        let identifier: String
        if identifiers.count > 1 {
            identifier = identifiers.removeFirst()
        } else {
            identifier = identifiers[0]
        }
        if callCount == gatedCall {
            enteredConfirmation.fulfill()
            await releaseGate.wait()
        }
        return identifier
    }
}

private final class FakeModelAdapter:
    NSObject,
    ModelAdapter,
    TerminalSynchronizationStateModelAdapter,
    @unchecked Sendable {
    let recordZoneID: CKRecordZone.ID
    let priorityEntityTypeNames: [String]
    weak var modelAdapterDelegate: ModelAdapterDelegate?
    var mergePolicy: MergePolicy = .server

    private(set) var events = [String]()
    private(set) var savedBatchSizes = [Int]()
    // Review finding 2 test seam for the post-cleanup forwarding boundary.
    private(set) var didFinishImportCount = 0
    private var uploadedByEntity: [String: [CKRecord]]
    private var deletedByEntity: [String: [CKRecord.ID]]
    private var storedServerChangeToken: RecordZoneChangeCursor?
    var didFinishImportHandler: (@Sendable () async throws -> Void)?
    var cleanUpHandler: (@Sendable () async throws -> Void)?
    var resetSyncCachesHandler: (@Sendable () async throws -> Void)?
    var saveChangesHandler: (@Sendable () async throws -> Void)?
    var persistImportedChangesError: Error?
    var quarantinedRecordNames = Set<String>()
    var recordsToUploadHandler: (@Sendable () async throws -> Void)?
    var terminalPendingChanges = false
    var semanticBlockers = [CloudKitSynchronizer.DomainBlocker]()
    var domainHookInvocationCount = 0
    var repeatsPreparedUploads = false
    var repeatsPreparedDeletions = false

    var hasChanges: Bool {
        uploadedByEntity.values.contains(where: { !$0.isEmpty }) ||
        deletedByEntity.values.contains(where: { !$0.isEmpty })
    }

    init(
        zoneID: CKRecordZone.ID,
        priorities: [String],
        uploadedByEntity: [String: [CKRecord]] = [:],
        deletedByEntity: [String: [CKRecord.ID]] = [:]
    ) {
        self.recordZoneID = zoneID
        self.priorityEntityTypeNames = priorities
        self.uploadedByEntity = uploadedByEntity
        self.deletedByEntity = deletedByEntity
    }

    func cleanUp() async throws {
        events.append("cleanUp")
        try await cleanUpHandler?()
    }
    func resetSyncCaches() async throws {
        events.append("resetSyncCaches")
        try await resetSyncCachesHandler?()
    }
    func hasChanges(record: CKRecord, object: RealmSwift.Object) -> Bool { true }

    func saveChanges(
        in records: [CKRecord],
        forceSave: Bool
    ) async throws -> [InboundLiveResult] {
        savedBatchSizes.append(records.count)
        let recordTypes = records.map { $0.recordType }.joined(separator: ",")
        events.append("save:\(recordTypes)")
        try await saveChangesHandler?()
        return records.enumerated().map {
            InboundLiveResult(
                event: .init(
                    ordinal: $0.offset,
                    entityType: $0.element.recordType,
                    recordID: $0.element.recordID
                ),
                disposition: quarantinedRecordNames.contains($0.element.recordID.recordName)
                    ? .quarantined(lineageID: "test-semantic-quarantine") : .applied
            )
        }
    }

    func deleteRecords(
        with recordIDs: [CKRecord.ID]
    ) async throws -> [InboundDeletionResult] {
        let recordNames = recordIDs.map { $0.recordName }.joined(separator: ",")
        events.append("deleteRemote:\(recordNames)")
        return recordIDs.enumerated().map {
            InboundDeletionResult(
                event: .init(
                    ordinal: $0.offset,
                    entityType: "FakeDeletedObject",
                    recordID: $0.element
                ),
                disposition: .appliedTombstone
            )
        }
    }

    func persistImportedChanges() async throws {
        events.append("persist")
        if let persistImportedChangesError { throw persistImportedChangesError }
    }

    func preparedRecordsToUpload(
        limit: Int,
        restrictedToEntityType: String?
    ) async throws -> [PreparedRecordUpload] {
        try await recordsToUploadHandler?()
        let target = restrictedToEntityType ?? nextEntityTypeWithPendingUploads()
        events.append("recordsToUpload:\(target ?? "*")")
        guard let target else { return [] }
        let allRecords = uploadedByEntity[target] ?? []
        let selectedRecords = Array(allRecords.prefix(limit))
        if !repeatsPreparedUploads {
            uploadedByEntity[target] = Array(
                allRecords.dropFirst(selectedRecords.count)
            )
        }
        return selectedRecords.map {
            PreparedRecordUpload(record: $0, generation: nil)
        }
    }

    func didUpload(
        savedRecords: [CKRecord],
        matchingGenerations: [String: String]
    ) async throws {
        let recordNames = savedRecords.map { $0.recordID.recordName }.joined(separator: ",")
        events.append("didUpload:\(recordNames)")
    }

    func preparedRecordDeletions(
        limit: Int,
        restrictedToEntityType: String?
    ) async throws -> [PreparedRecordDeletion] {
        let target = restrictedToEntityType ?? nextEntityTypeWithPendingDeletions()
        events.append("recordIDsMarkedForDeletion:\(target ?? "*")")
        guard let target else { return [] }
        let allRecordIDs = deletedByEntity[target] ?? []
        let selectedRecordIDs = Array(allRecordIDs.prefix(limit))
        if !repeatsPreparedDeletions {
            deletedByEntity[target] = Array(allRecordIDs.dropFirst(selectedRecordIDs.count))
        }
        return selectedRecordIDs.map {
            PreparedRecordDeletion(recordID: $0, generation: nil)
        }
    }

    func didDelete(
        recordIDs: [CKRecord.ID],
        matchingGenerations: [String: String]
    ) async throws {
        let recordNames = recordIDs.map { $0.recordName }.joined(separator: ",")
        events.append("didDelete:\(recordNames)")
        if repeatsPreparedDeletions {
            let acknowledged = Set(recordIDs)
            for entityType in deletedByEntity.keys {
                deletedByEntity[entityType]?.removeAll { acknowledged.contains($0) }
            }
        }
    }

    func requeueMissingServerRecords(
        _ recordIDs: [CKRecord.ID],
        matchingPreparedGenerations: [String: String]
    ) async throws {
        let recordNames = recordIDs.map(\.recordName).joined(separator: ",")
        events.append("deleteTracking:\(recordNames)")
    }

    @BigSyncBackgroundActor
    func rebasePendingDeletionMetadata(
        using serverRecords: [CKRecord],
        matchingPreparedGenerations: [String: String]
    ) async throws {
        // This fake has no target model values or durable generations to
        // overwrite. Recording the same import/persist boundary models a
        // tombstone-preserving adapter for the mutation-drain behavior tests.
        _ = matchingPreparedGenerations
        try await saveChanges(in: serverRecords, forceSave: true)
        try await persistImportedChanges()
    }

    var serverChangeToken: RecordZoneChangeCursor? {
        get async { storedServerChangeToken }
    }

    func saveToken(_ token: RecordZoneChangeCursor?) async throws {
        storedServerChangeToken = token
        events.append("saveToken")
    }

    @BigSyncBackgroundActor
    func consumedServerBoundaryIdentifier(
        accountScopeIdentifier: String,
        replicaBindingGenerationIdentifier: String?,
        containerIdentifier: String,
        databaseScope: CKDatabase.Scope
    ) throws -> String? {
        guard !accountScopeIdentifier.isEmpty,
              let token = storedServerChangeToken?.serializedData else {
            return nil
        }
        return CloudKitSynchronizer.makeConsumedServerBoundaryIdentifier(
            containerIdentifier: containerIdentifier,
            databaseScope: databaseScope,
            accountScopeIdentifier: accountScopeIdentifier,
            replicaBindingGenerationIdentifier:
                replicaBindingGenerationIdentifier,
            recordZoneID: recordZoneID,
            cursorData: token
        )
    }

    func didFinishImport() async throws {
        didFinishImportCount += 1
        try await didFinishImportHandler?()
    }
    func cancelSynchronization() {}
    func unsetCancellation() async throws {
        events.append("unsetCancellation")
    }

    @BigSyncBackgroundActor
    func hasPendingChangesAtTerminalBoundary() throws -> Bool {
        events.append("terminalPendingState")
        return terminalPendingChanges || hasChanges
    }

    @BigSyncBackgroundActor
    func semanticPublicationBlockers() async throws
        -> [CloudKitSynchronizer.DomainBlocker] {
        semanticBlockers
    }

    private func nextEntityTypeWithPendingUploads() -> String? {
        priorityEntityTypeNames.first(where: { !(uploadedByEntity[$0] ?? []).isEmpty }) ??
        uploadedByEntity.keys.sorted().first(where: { !(uploadedByEntity[$0] ?? []).isEmpty })
    }

    private func nextEntityTypeWithPendingDeletions() -> String? {
        priorityEntityTypeNames.first(where: { !(deletedByEntity[$0] ?? []).isEmpty }) ??
        deletedByEntity.keys.sorted().first(where: { !(deletedByEntity[$0] ?? []).isEmpty })
    }
}

@objc(BigSyncTrackedObject)
private final class BigSyncTrackedObject: Object, ChangeMetadataRecordable,
CloudKitInitialSyncEligibilityModel, BigSyncStringEncodedIntegerModel {
    @Persisted(primaryKey: true) var id: String
    @Persisted var createdAt: Date
    @Persisted var modifiedAt: Date
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false
    @Persisted var cloudKitAccountScopeIdentifier = ""
    @Persisted var tags: List<String>
    @Persisted var urls: List<URL>
    @Persisted var scores: MutableSet<Int>
    @Persisted var attributes: Map<String, String>
    @Persisted var ordinaryScalarInteger: Int64 = 0
    @Persisted var scalarInteger: Int64 = 0
    @Persisted var optionalScalarInteger: Int?
    @Persisted var payload: Data?
    @Persisted var initialCloudKitSyncEligible = true

    static var initialCloudKitSyncEligibilityPredicate: NSPredicate {
        NSPredicate(format: "initialCloudKitSyncEligible == true")
    }

    static let bigSyncStringEncodedIntegerPropertyNames: Set<String> = [
        "scalarInteger",
        "optionalScalarInteger",
    ]

    convenience init(id: String, createdAt: Date, modifiedAt: Date, explicitlyModifiedAt: Date?) {
        self.init()
        self.id = id
        self.createdAt = createdAt
        self.modifiedAt = modifiedAt
        self.explicitlyModifiedAt = explicitlyModifiedAt
    }
}

@objc(BigSyncTypedLinkFixture)
private final class BigSyncTypedLinkFixture: Object {
    override class func shouldIncludeInDefaultSchema() -> Bool { false }
    @Persisted(primaryKey: true) var id = "parent"
    @Persisted var child: BigSyncIntegerKeyedObject?
    @Persisted var children: List<BigSyncIntegerKeyedObject>
}

@objc(BigSyncIntegerKeyedObject)
private final class BigSyncIntegerKeyedObject: Object,
    ChangeMetadataRecordable {
    @Persisted(primaryKey: true) var id = 0
    @Persisted var createdAt = Date()
    @Persisted var modifiedAt = Date()
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false
}

private enum TestInboundSemanticFailure: Error,
    BigSyncInboundSemanticValidationFailure {
    case rejected

    var bigSyncValidationCode: String { "test-semantic-rejection" }
}

@objc(BigSyncSemanticallyValidatedObject)
private final class BigSyncSemanticallyValidatedObject: Object,
    ChangeMetadataRecordable, BigSyncInboundSemanticRecordValidating,
    BigSyncInboundSemanticReplacementValidating,
    BigSyncInboundSemanticDeletionValidating {
    @Persisted(primaryKey: true) var id = ""
    @Persisted var semanticValue = ""
    @Persisted var immutableNonce = ""
    @Persisted var createdAt = Date()
    @Persisted var modifiedAt = Date()
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false

    static func validateInboundSemanticRecord(_ record: CKRecord) throws {
        guard record["semanticValue"] as? String == "valid" else {
            throw TestInboundSemanticFailure.rejected
        }
    }

    static func inboundSemanticQuarantineScopeIdentifier(
        _ record: CKRecord
    ) -> String? {
        guard let value = record["semanticScope"] as? String,
              !value.isEmpty else { return nil }
        return value
    }

    static func validateInboundSemanticReplacement(
        _ record: CKRecord,
        existingObject: Object?
    ) throws {
        guard let existing = existingObject as?
                BigSyncSemanticallyValidatedObject else { return }
        guard record["immutableNonce"] as? String
                == existing.immutableNonce else {
            throw TestInboundSemanticFailure.rejected
        }
    }

    static func inboundSemanticReplacementDisposition(
        _ record: CKRecord,
        existingObject: Object?
    ) throws -> BigSyncInboundSemanticReplacementDisposition {
        try validateInboundSemanticReplacement(
            record,
            existingObject: existingObject
        )
        return existingObject == nil
            ? .applyIncomingRecord
            : .preserveExistingObject
    }

    static func validateInboundSemanticDeletion(
        _ recordID: CKRecord.ID,
        existingObject: Object?
    ) throws {
        throw TestInboundSemanticFailure.rejected
    }

    static func inboundSemanticDeletionQuarantineScopeIdentifier(
        _ recordID: CKRecord.ID,
        existingObject: Object?
    ) -> String? {
        guard let existing = existingObject as? Self,
              !existing.immutableNonce.isEmpty else { return nil }
        return existing.immutableNonce
    }
}

@objc(BigSyncSecondSemanticallyValidatedObject)
private final class BigSyncSecondSemanticallyValidatedObject: Object,
    ChangeMetadataRecordable, BigSyncInboundSemanticRecordValidating {
    @Persisted(primaryKey: true) var id = ""
    @Persisted var createdAt = Date()
    @Persisted var modifiedAt = Date()
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false

    static func validateInboundSemanticRecord(_ record: CKRecord) throws {
        throw TestInboundSemanticFailure.rejected
    }
}

@objc(BigSyncRelationshipChild)
private final class BigSyncRelationshipChild: Object, ChangeMetadataRecordable,
SoftDeletable {
    @Persisted(primaryKey: true) var id = ""
    @Persisted var createdAt = Date()
    @Persisted var modifiedAt = Date()
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false
}

@objc(BigSyncRelationshipParent)
private final class BigSyncRelationshipParent: Object, ChangeMetadataRecordable,
SoftDeletable {
    @Persisted(primaryKey: true) var id = ""
    @Persisted var createdAt = Date()
    @Persisted var modifiedAt = Date()
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false
    @Persisted var children: List<BigSyncRelationshipChild>
    @Persisted var relatedChildren: MutableSet<BigSyncRelationshipChild>
    @Persisted var favoriteChild: BigSyncRelationshipChild?
}

private actor SynchronizationResultRecorder {
    private var result: CloudKitSynchronizer.SynchronizationResult?

    func record(_ result: CloudKitSynchronizer.SynchronizationResult) {
        self.result = result
    }

    func value() -> CloudKitSynchronizer.SynchronizationResult? {
        result
    }
}

private actor SynchronizationBoundaryEventRecorder {
    private var events = [String]()
    private var context:
        CloudKitSynchronizer.SynchronizationBoundaryContext?

    func recordWillConsume(
        _ context: CloudKitSynchronizer.SynchronizationBoundaryContext
    ) {
        self.context = context
        events.append("will-consume")
    }

    func recordImport() {
        events.append("import")
    }

    func record(_ event: String) {
        events.append(event)
    }

    func snapshot() -> (
        events: [String],
        context: CloudKitSynchronizer.SynchronizationBoundaryContext?
    ) {
        (events, context)
    }
}

private actor RestoreAuthorityBarrierRecorder {
    struct Event: Sendable, Equatable {
        let reason: BigSyncAccountScopeInvalidationReason
        let leaseWasInvalidated: Bool
        let cloudKitOperationCount: Int
    }

    private var events = [Event]()
    private var failuresRemaining: Int

    init(failuresRemaining: Int = 0) {
        self.failuresRemaining = failuresRemaining
    }

    func record(
        reason: BigSyncAccountScopeInvalidationReason,
        leaseWasInvalidated: Bool,
        cloudKitOperationCount: Int
    ) throws {
        events.append(Event(
            reason: reason,
            leaseWasInvalidated: leaseWasInvalidated,
            cloudKitOperationCount: cloudKitOperationCount
        ))
        if failuresRemaining > 0 {
            failuresRemaining -= 1
            throw TestSynchronizationError.accountScopeInvalidationFailed
        }
    }

    func snapshot() -> [Event] { events }
}

private final class MutationJournalIdentitySequence: @unchecked Sendable {
    private let lock = NSLock()
    private let identities: [BigSyncMutationJournalIdentity]
    private var nextIndex = 0

    init(_ identities: [BigSyncMutationJournalIdentity]) {
        precondition(!identities.isEmpty)
        self.identities = identities
    }

    func next() -> BigSyncMutationJournalIdentity {
        lock.lock()
        defer {
            nextIndex += 1
            lock.unlock()
        }
        return identities[min(nextIndex, identities.count - 1)]
    }

    var invocationCount: Int {
        lock.lock()
        defer { lock.unlock() }
        return nextIndex
    }
}

private final class MutableMutationJournalIdentity: @unchecked Sendable {
    private let lock = NSLock()
    private var storedIdentity: BigSyncMutationJournalIdentity

    init(_ identity: BigSyncMutationJournalIdentity) {
        storedIdentity = identity
    }

    func load() -> BigSyncMutationJournalIdentity {
        lock.lock()
        defer { lock.unlock() }
        return storedIdentity
    }

    func store(_ identity: BigSyncMutationJournalIdentity) {
        lock.lock()
        storedIdentity = identity
        lock.unlock()
    }
}

private actor ReevaluationCutoffAccountProbe {
    private var remaining: Int?
    func arm() { remaining = 2 }
    func next(adapter: FakeModelAdapter) async -> String {
        if let count = remaining {
            remaining = count - 1
            if count == 1 {
                await { @BigSyncBackgroundActor in adapter.terminalPendingChanges = true }()
            }
        }
        return "test-account"
    }
}

private actor ReevaluationTerminalRecorder {
    private var values = [CloudKitSynchronizer.SynchronizationResult]()
    func append(_ value: CloudKitSynchronizer.SynchronizationResult) { values.append(value) }
    func results() -> [CloudKitSynchronizer.SynchronizationResult] { values }
}

@BigSyncBackgroundActor
private final class ReevaluationProgressRecorder {
    private(set) var checkpoints = [String]()

    func append(_ checkpoint: String) {
        checkpoints.append(checkpoint)
    }

    func contains(_ checkpoint: String) -> Bool {
        checkpoints.contains(checkpoint)
    }
}

private actor ReevaluationTerminalPhaseHold {
    private var continuation: CheckedContinuation<Void, Never>?
    private var wasReleased = false

    func wait() async {
        guard !wasReleased else { return }
        await withCheckedContinuation { continuation = $0 }
    }

    func isWaiting() -> Bool { continuation != nil }

    func release() {
        wasReleased = true
        continuation?.resume()
        continuation = nil
    }
}

private actor ReevaluationHeldCompletion {
    private var continuation: CheckedContinuation<Void, Never>?
    private var values = [CloudKitSynchronizer.SynchronizationResult]()

    func receive(_ result: CloudKitSynchronizer.SynchronizationResult) async {
        values.append(result)
        if values.count == 1 {
            await withCheckedContinuation { continuation = $0 }
        }
    }

    func isHolding() -> Bool { continuation != nil }
    func count() -> Int { values.count }
    func release() {
        continuation?.resume()
        continuation = nil
    }
}

final class BigSyncKitTests: XCTestCase {
#if os(iOS)
    override func setUp() async throws {
        try await super.setUp()
        // The lightweight XCTest host skips Reader startup. Synchronization
        // still needs a real UIKit assertion for each durable Realm write.
        await MainActor.run {
            BigSyncDurableWriteExecution.installApplicationPolicy(application: .shared)
        }
    }
#endif

    func testAsyncGateReleasesEveryRegisteredWaiter() async {
        let gate = AsyncGate()
        addTeardownBlock { await gate.open() }
        let first = Task { await gate.wait() }
        let second = Task { await gate.wait() }
        // Observe registration before opening: both continuations must be owned.
        for _ in 0..<1_000 {
            if await gate.waitingCount() == 2 { break }
            await Task.yield()
        }
        let registered = await gate.waitingCount()
        XCTAssertEqual(registered, 2)
        await gate.open()
        await first.value
        await second.value
        let remaining = await gate.waitingCount()
        XCTAssertEqual(remaining, 0)
    }

    func testAsyncGateOpenIsIdempotentAndAllowsLaterWaiters() async {
        let gate = AsyncGate()
        addTeardownBlock { await gate.open() }
        await gate.open()
        await gate.open()
        await gate.wait()
        await gate.open()
        let opened = await gate.hasOpened()
        let remaining = await gate.waitingCount()
        XCTAssertTrue(opened)
        XCTAssertEqual(remaining, 0)
    }

    @BigSyncBackgroundActor
    private lazy var realmFixtureOwner = RealmAdapterFixtureOwner(testCase: self)

    @BigSyncBackgroundActor
    func testClosureMigrationFailureCannotForwardJournalBeforePreparation() async throws {
        let fixture = try await makeRealmAdapterFixture()
        fixture.adapter.cancelSynchronization()
        await fixture.adapter.waitForCancellation()
        let object = BigSyncTrackedObject(
            id: "closure-failed-preparation", createdAt: Date(),
            modifiedAt: Date(), explicitlyModifiedAt: nil
        )
        let recordName = BigSyncTrackedObject.className() + "." + object.id
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let generation = try XCTUnwrap(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: recordName
        )?.generation)
        XCTAssertNil(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self, forPrimaryKey: recordName
        ))
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let synchronizer = makeSynchronizer(database: database,
                                             recordZoneID: fixture.adapter.recordZoneID)
        synchronizer.addModelAdapter(fixture.adapter)
        synchronizer.syncing = true
        synchronizer.synchronizationDrainIsActive = true
        synchronizer.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
        synchronizer.activeRunContext = reviewContext(synchronizer)
        try fixture.adapter.prepareForFencedMigrationAfterCancellation()
        // Exercise the real failure handler's explicit flush, not just the
        // debounced observer. Preparation itself has not committed provenance.
        await synchronizer.failSynchronization(
            error: TestSynchronizationError.initialSetupFailed,
            for: synchronizer.synchronizationAttemptID
        )
        fixture.persistenceRealm.refresh()
        fixture.targetRealm.refresh()
        XCTAssertNil(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self, forPrimaryKey: recordName
        ), "Failure cleanup must not forward a preparation-phase journal")
        XCTAssertEqual(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: recordName
        )?.generation, generation)
        await synchronizer.cancelSynchronizationAndWait()
        let recovered = try await synchronizer.synchronize()
        XCTAssertNotNil(recovered.receipt)
        fixture.targetRealm.refresh()
        XCTAssertTrue(fixture.targetRealm.objects(BigSyncPendingMutation.self).isEmpty)
        await synchronizer.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testClosureMigrationPreparationKeepsObservedJournalsQueued() async throws {
        let fixture = try await reviewJournalBatch(count: 1)
        let recordName = BigSyncTrackedObject.className() + "." + fixture.2[0].id
        fixture.0.cancelSynchronization()
        await fixture.0.waitForCancellation()
        try fixture.0.prepareForFencedMigrationAfterCancellation()
        fixture.0._test_enqueueObservedJournalRecordNames([recordName])
        fixture.0._test_startObservedRealmChangesTaskIfNeeded()
        for _ in 0..<20 { await Task.yield() }
        XCTAssertTrue(fixture.0._test_hasPendingObservedRealmChanges(),
                      "Migration preparation must not restart ordinary journal observation")
        fixture.1.refresh()
        XCTAssertEqual(fixture.1.objects(BigSyncPendingMutation.self).count, 1)
        try await fixture.0.unsetCancellation()
        try await fixture.0.didFinishImport()
        fixture.0.cancelSynchronization()
        await fixture.0.waitForCancellation()
    }

    @BigSyncBackgroundActor
    func testClosureExplicitDownloadCancellationResumesUnfinishedMigration() async throws {
        let fixture = try await reviewJournalBatch(count: 1)
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let synchronizer = makeSynchronizer(database: database, recordZoneID: fixture.0.recordZoneID)
        synchronizer.addModelAdapter(fixture.0)
        synchronizer.syncMode = .downloadOnly
        let inbound = try await synchronizer.synchronize()
        XCTAssertEqual(inbound.completionScope, .downloadOnly)
        XCTAssertNil(inbound.receipt)
        await synchronizer.cancelSynchronizationAndWait()
        synchronizer.syncMode = .sync
        let full = try await synchronizer.synchronize()
        XCTAssertNotNil(full.receipt)
        fixture.1.refresh()
        XCTAssertTrue(fixture.1.objects(BigSyncPendingMutation.self).isEmpty)
        await synchronizer.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    private func closureCancellationCase(scopeProvider: Bool,
                                         breaksDurability: Bool = false,
                                         downloadOnly: Bool = false) async throws {
        let store = DictionaryKeyValueStore()
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let fixture = try await reviewJournalBatch(count: 1)
        let synchronizer = makeSynchronizer(database: database, keyValueStore: store,
                                             recordZoneID: fixture.0.recordZoneID)
        synchronizer.addModelAdapter(fixture.0)
        synchronizer.syncMode = downloadOnly ? .downloadOnly : .sync
        let entered = expectation(description: "terminal hook entered")
        let secondStarted = expectation(description: "second caller started")
        let finished = expectation(description: "both callers settled")
        finished.expectedFulfillmentCount = 2
        let release = AsyncGate()
        let fail: @Sendable () async throws -> Void = {
            entered.fulfill()
            await release.wait()
            try await { @BigSyncBackgroundActor in
                if breaksDurability { store.synchronizesDurably = false }
                throw CancellationError()
            }()
        }
        if scopeProvider {
            synchronizer.domainPublicationScopeIdentifierProvider = {
                try await fail()
                return nil
            }
        } else {
            synchronizer.domainPrepublicationHandler = { _ in
                try await fail()
                return []
            }
        }
        let first = Task { @BigSyncBackgroundActor in
            do {
                _ = try await synchronizer.synchronize()
                XCTFail("Cancelled terminal work cannot publish success")
            } catch {
                XCTAssertTrue(error is CancellationError, "Unexpected error: \(error)")
            }
            finished.fulfill()
        }
        await fulfillment(of: [entered], timeout: 5)
        let second = Task { @BigSyncBackgroundActor in
            secondStarted.fulfill()
            do {
                _ = try await synchronizer.synchronize()
                XCTFail("A coalesced caller must receive cancellation")
            } catch {
                XCTAssertTrue(error is CancellationError, "Unexpected error: \(error)")
            }
            finished.fulfill()
        }
        await fulfillment(of: [secondStarted], timeout: 5)
        await release.open()
        await fulfillment(of: [finished], timeout: 5)
        XCTAssertFalse(synchronizer.syncing, "A current CancellationError must settle its drain")
        XCTAssertFalse(synchronizer.synchronizationDrainIsActive)
        XCTAssertNil(synchronizer.activeReceiptAuthorizationID)
        fixture.1.refresh()
        if downloadOnly {
            XCTAssertEqual(fixture.1.objects(BigSyncPendingMutation.self).count, 1)
            XCTAssertEqual(database.modifyRecordsOperationCount, 0)
        }
        // Also bounds the negative control: do not leave abandoned waiters or
        // native tasks alive after a deliberately failed assertion.
        if synchronizer.syncing || synchronizer.synchronizationDrainIsActive {
            first.cancel()
            second.cancel()
            await synchronizer.cancelSynchronizationAndWait()
        }
        await first.value
        await second.value
        store.synchronizesDurably = true
        synchronizer.domainPrepublicationHandler = nil
        synchronizer.domainPublicationScopeIdentifierProvider = nil
        synchronizer.syncMode = .sync
        let recovered = try await synchronizer.synchronize()
        XCTAssertNotNil(recovered.receipt)
        XCTAssertFalse(synchronizer.synchronizationDrainIsActive)
        fixture.1.refresh()
        XCTAssertTrue(fixture.1.objects(BigSyncPendingMutation.self).isEmpty)
        await synchronizer.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testClosurePrepublicationCancellationSettlesCoalescedCallers() async throws {
        try await closureCancellationCase(scopeProvider: false)
    }

    @BigSyncBackgroundActor
    func testClosureScopeProviderCancellationSettlesCoalescedCallers() async throws {
        try await closureCancellationCase(scopeProvider: true)
    }

    @BigSyncBackgroundActor
    func testClosureCancellationSettlementDoesNotDependOnHealthDurability() async throws {
        try await closureCancellationCase(scopeProvider: false, breaksDurability: true)
    }

    @BigSyncBackgroundActor
    func testClosureDownloadCancellationPreservesRealJournalAndRecovers() async throws {
        try await closureCancellationCase(scopeProvider: false, downloadOnly: true)
    }

    @BigSyncBackgroundActor
    func testClosureObsoleteCancellationCannotSettleReplacement() async throws {
        let database = FakeCloudKitDatabase()
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(FakeModelAdapter(zoneID: synchronizer.recordZoneID, priorities: []))
        let obsolete = synchronizer.synchronizationAttemptID
        synchronizer.cancelSynchronization()
        synchronizer.cancelSync = false
        synchronizer.syncing = true
        synchronizer.synchronizationDrainIsActive = true
        let replacement = synchronizer.synchronizationAttemptID
        synchronizer.settleCancellationIfCurrentAttempt(obsolete)
        XCTAssertEqual(synchronizer.synchronizationAttemptID, replacement)
        XCTAssertTrue(synchronizer.syncing)
        XCTAssertTrue(synchronizer.synchronizationDrainIsActive)
        synchronizer.settleCancellationIfCurrentAttempt(replacement)
        XCTAssertFalse(synchronizer.syncing)
        XCTAssertFalse(synchronizer.synchronizationDrainIsActive)
        await synchronizer.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    private func reviewContext(_ synchronizer: CloudKitSynchronizer,
                               account: String = "test-account") -> CloudKitSynchronizer.RunContext {
        .init(attemptID: synchronizer.synchronizationAttemptID,
              runID: synchronizer.synchronizationRunID,
              accountIdentifier: account,
              accountScopeIdentifier: CloudKitSynchronizer.accountScopeIdentifier(for: account))
    }

    @BigSyncBackgroundActor
    private func reviewLateFailure(operation: String, changesAccountOnly: Bool) async throws {
        for encrypted in [false, true] {
            let store = DictionaryKeyValueStore()
            let database = FakeCloudKitDatabase()
            let zoneID = CKRecordZone.ID(zoneName: "review-late-" + UUID().uuidString,
                                        ownerName: CKCurrentUserDefaultName)
            let sync = makeSynchronizer(database: database, keyValueStore: store,
                recordZoneID: zoneID, accountIdentifierProvider: { database.accountIdentifier })
            let adapter = FakeModelAdapter(zoneID: zoneID, priorities: [])
            sync.addModelAdapter(adapter)
            sync.syncing = true
            sync.synchronizationDrainIsActive = true
            let original = reviewContext(sync)
            sync.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
            sync.activeRunContext = original
            let entered = AsyncGate(), release = AsyncGate()
            let operationError = CKError(encrypted ? .zoneNotFound : .userDeletedZone, userInfo: encrypted
                ? [CKErrorUserDidResetEncryptedDataKey: true] : [:])
            let gate: @Sendable () async throws -> Void = {
                await entered.open()
                await release.wait()
                throw operationError
            }
            switch operation {
            case "database": database.reviewDatabaseGate = gate
            case "zone": database.reviewZoneGate = gate
            default:
                database.zoneExists = false
                database.reviewZoneSaveGate = gate
            }
            let task = Task { @BigSyncBackgroundActor () -> Bool in
                do {
                    switch operation {
                    case "database": _ = try await sync.fetchDatabaseChanges()
                    case "zone": try await sync.fetchZoneChanges([zoneID])
                    default:
                        var completionError: Error?
                        try await sync.setupRecordZoneID(zoneID, attemptID: original.attemptID) {
                            completionError = $0
                        }
                        if let completionError { throw completionError }
                    }
                    return false
                } catch {
                    if changesAccountOnly {
                        let retained = cloudKitErrors(in: error)
                        XCTAssertEqual(retained.map(\.code), [operationError.code])
                        if encrypted {
                            XCTAssertEqual(retained.first?.userInfo[CKErrorUserDidResetEncryptedDataKey] as? Bool, true)
                        }
                    }
                    if error is CancellationError { return true }
                    let constraints = CloudKitRetryConstraints(error)
                    XCTAssertTrue(constraints.blocksAccountOperations)
                    // A real CloudKit failure and a later account replacement
                    // are independent causes. Rejection must retain both.
                    XCTAssertTrue(cloudKitErrors(in: error).contains {
                        $0.code == (encrypted ? .zoneNotFound : .userDeletedZone)
                            && (!encrypted || ($0.userInfo[CKErrorUserDidResetEncryptedDataKey] as? Bool) == true)
                    })
                    return constraints.containsAccountChange
                }
            }
            await entered.wait()
            if changesAccountOnly {
                // No notification or replacement attempt: error-side account
                // validation must still reject the old account's failure.
                database.accountIdentifier = "account-b"
            } else {
                await sync.cancelSynchronizationAndWait()
                sync.cancelSync = false
                sync.syncing = true
                sync.synchronizationDrainIsActive = true
                sync.synchronizationAttemptID = UUID()
                sync.synchronizationRunID = UUID()
                database.accountIdentifier = "account-b"
                sync.activeRunContext = reviewContext(sync, account: "account-b")
            }
            let before = NSDictionary(dictionary: store.propertyListEntries)
            await release.open()
            let rejected = await task.value
            XCTAssertTrue(rejected, "\(operation), encrypted=\(encrypted) must reject obsolete authority")
            XCTAssertEqual(NSDictionary(dictionary: store.propertyListEntries), before,
                "Neither original nor replacement scope may acquire lifecycle/recovery state")
            XCTAssertFalse(try sync.configuredZoneIsTerminal(zoneID))
            await sync.cancelSynchronizationAndWait()
        }
    }

    @BigSyncBackgroundActor
    func testReviewLateDatabaseFailureCannotFenceEitherScope() async throws {
        try await reviewLateFailure(operation: "database", changesAccountOnly: false)
    }

    @BigSyncBackgroundActor
    func testReviewLateZoneFailureCannotFenceEitherScope() async throws {
        try await reviewLateFailure(operation: "zone", changesAccountOnly: false)
    }

    @BigSyncBackgroundActor
    func testReviewLateZoneSaveFailureCannotFenceEitherScope() async throws {
        try await reviewLateFailure(operation: "save", changesAccountOnly: false)
    }

    @BigSyncBackgroundActor
    func testReviewFailedOperationsRevalidateUnannouncedAccountChange() async throws {
        for operation in ["database", "zone", "save"] {
            try await reviewLateFailure(operation: operation, changesAccountOnly: true)
        }
    }

    @BigSyncBackgroundActor
    func testAlreadyRejectedAccountDoesNotProbeOrRewrapError() async throws {
        let accountChange = OneOffRecordZoneResetError.cloudKitAccountChanged
        let wrapped = NSError(domain: "account-change-wrapper", code: 1, userInfo: [
            NSUnderlyingErrorKey: accountChange as NSError,
            NSMultipleUnderlyingErrorsKey: [CKError(.requestRateLimited,
                userInfo: [CKErrorRetryAfterKey: 91]) as NSError],
        ])
        let failures: [Error] = [accountChange, wrapped]
        for failure in failures {
            let sync = makeSynchronizer(accountIdentifierProvider: {
                XCTFail("An already rejected account must not be probed again")
                return "account-b"
            })
            sync.accountScopeAuthorityFence.clear()
            let context = reviewContext(sync)
            sync.activeRunContext = context
            do {
                try await sync.revalidateRunContext(context, preserving: failure)
                XCTFail("Account replacement must remain a failure")
            } catch {
                if failure is OneOffRecordZoneResetError {
                    XCTAssertEqual(error as? OneOffRecordZoneResetError, .cloudKitAccountChanged)
                } else {
                    XCTAssertTrue((error as NSError) === wrapped,
                        "A second boundary must retain the whole original failure graph")
                    XCTAssertEqual(CloudKitRetryConstraints(error).serverMinimum, 91)
                }
            }
            sync.synchronizationAttemptID = UUID()
            do {
                try await sync.revalidateRunContext(context, preserving: failure)
                XCTFail("A superseded attempt must lose authority even for a known account stop")
            } catch {
                XCTAssertTrue(error is CancellationError)
            }
            await sync.cancelSynchronizationAndWait()
        }
    }

    @BigSyncBackgroundActor
    func testNestedAccountChangeBlocksZoneRetryWithoutInventingForeignAccountErrors() {
        let accountChange = OneOffRecordZoneResetError.cloudKitAccountChanged as NSError
        let store = DictionaryKeyValueStore()
        let sync = makeSynchronizer(keyValueStore: store)
        sync.accountScopeAuthorityFence.clear()
        let context = reviewContext(sync)
        sync.activeRunContext = context
        let before = NSDictionary(dictionary: store.propertyListEntries)
        for accountCause in [
            accountChange,
            NSError(domain: "aggregate-account-stop", code: 1,
                userInfo: [NSMultipleUnderlyingErrorsKey: [accountChange]]),
        ] {
            let failure = CKError(.partialFailure, userInfo: [CKPartialErrorsByItemIDKey: [
                "missing": CKError(.zoneNotFound) as NSError,
                "account": accountCause,
            ]])
            let constraints = CloudKitRetryConstraints(failure)
            XCTAssertTrue(constraints.containsAccountChange)
            XCTAssertTrue(constraints.blocksAccountOperations)
            XCTAssertFalse(sync.shouldRetryUpload(for: failure as NSError))
            XCTAssertNil(sync.applyCloudKitLoss(error: failure,
                defaultZoneID: sync.recordZoneID, context: context))
            XCTAssertEqual(NSDictionary(dictionary: store.propertyListEntries), before)
        }
        let foreign = NSError(domain: "unrelated-application-error", code: accountChange.code)
        XCTAssertFalse(CloudKitRetryConstraints(foreign).containsAccountChange)
        XCTAssertFalse(CloudKitRetryConstraints(OneOffRecordZoneResetError.cloudKitAccountUnavailable)
            .containsAccountChange)
    }

    @BigSyncBackgroundActor
    func testAccountReplacementPreservesMixedFailureWithoutRecoveringObsoleteScope() async throws {
        let store = DictionaryKeyValueStore()
        let database = FakeCloudKitDatabase()
        database.accountIdentifier = "account-b"
        let sync = makeSynchronizer(database: database, keyValueStore: store,
            accountIdentifierProvider: { database.accountIdentifier })
        sync.addModelAdapter(FakeModelAdapter(zoneID: sync.recordZoneID, priorities: []))
        sync.accountScopeAuthorityFence.clear()
        sync.syncing = true
        sync.synchronizationDrainIsActive = true
        sync.synchronizationRequestedWhileRunning = true
        let context = reviewContext(sync)
        sync.activeRunContext = context
        let original = CKError(.partialFailure, userInfo: [CKPartialErrorsByItemIDKey: [
            "loss": CKError(.userDeletedZone),
            "expired": CKError(.changeTokenExpired),
            "deadline": CKError(.requestRateLimited, userInfo: [CKErrorRetryAfterKey: 91]),
        ]])
        var failure: Error?
        do {
            try await sync.revalidateRunContext(context, preserving: original)
            XCTFail("The operation's account was replaced")
        } catch { failure = error }
        let error = try XCTUnwrap(failure)
        let constraints = CloudKitRetryConstraints(error)
        XCTAssertTrue(constraints.containsAccountChange)
        XCTAssertTrue(constraints.blocksAccountOperations)
        XCTAssertTrue(constraints.isErrorGraphComplete)
        XCTAssertTrue(constraints.codes.contains(.userDeletedZone))
        XCTAssertTrue(constraints.requestsTokenRecovery)
        XCTAssertTrue(constraints.requiresDeferredRetry)
        XCTAssertEqual(constraints.serverMinimum, 91)
        let preserved = try XCTUnwrap((error as NSError).userInfo[NSMultipleUnderlyingErrorsKey] as? [NSError])
        XCTAssertEqual(preserved.count, 1)
        let preservedOriginal = try XCTUnwrap(preserved.first)
        XCTAssertEqual((preservedOriginal as? CKError)?.code, .partialFailure)
        XCTAssertFalse(sync.shouldRetryUpload(for: error as NSError))
        let before = NSDictionary(dictionary: store.propertyListEntries)
        XCTAssertNil(sync.applyCloudKitLoss(error: error, defaultZoneID: sync.recordZoneID, context: context))
        XCTAssertEqual(NSDictionary(dictionary: store.propertyListEntries), before)
        XCTAssertFalse(try sync.configuredZoneIsTerminal(sync.recordZoneID))
        let attemptID = sync.synchronizationAttemptID
        await sync.failSynchronization(error: error, for: attemptID)
        XCTAssertNotEqual(sync.synchronizationAttemptID, attemptID)
        XCTAssertNil(sync.activeRunContext)
        XCTAssertFalse(sync.syncing)
        XCTAssertFalse(sync.synchronizationDrainIsActive)
        XCTAssertNil(sync.retrySleepUntil)
        XCTAssertFalse(store.propertyListEntries.keys.contains { $0.contains("ChangeFeedMigration") },
            "A known replacement cannot write token recovery for the old account")
        XCTAssertNil(sync._test_persistedTransientRetryNotBefore(accountScopeIdentifier: context.accountScopeIdentifier))
        XCTAssertEqual(database.databaseChangeFetchCount, 0)
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
        XCTAssertEqual(database.recordZoneFetchCount, 0)
        await sync.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testReviewCurrentLossStillPersistsLifecycleAndEncryptedRecovery() async throws {
        for encrypted in [false, true] {
            let store = DictionaryKeyValueStore()
            let database = FakeCloudKitDatabase()
            let sync = makeSynchronizer(database: database, keyValueStore: store)
            sync.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
            sync.activeRunContext = reviewContext(sync)
            database.nextDatabaseChangesError = CKError(encrypted ? .zoneNotFound : .userDeletedZone,
                userInfo: encrypted ? [CKErrorUserDidResetEncryptedDataKey: true] : [:])
            do {
                _ = try await sync.fetchDatabaseChanges()
                XCTFail("A current loss must still fail the attempt")
            } catch is ChangeFeedMigrationError {}
            XCTAssertTrue(try sync.configuredZoneIsTerminal(sync.recordZoneID))
            let context = try XCTUnwrap(sync.activeRunContext)
            XCTAssertEqual(try sync.hasPendingEncryptedDataResetRecovery(context: context), encrypted)
            await sync.cancelSynchronizationAndWait()
        }
    }

    @BigSyncBackgroundActor
    private func reviewJournalBatch(count: Int, deletion: Bool = false) async throws
        -> (RealmSwiftAdapter, Realm, [BigSyncTrackedObject]) {
        let fixture = try await makeRealmAdapterFixture()
        let configuration = fixture.targetRealm.configuration
        let objectIDs = (0..<count).map { "review-limit-\($0)" }
        try await Task { @RealmBackgroundActor in
            try await RealmBackgroundActor.shared.write(configuration: configuration) { writer in
                for objectID in objectIDs {
                    let object = BigSyncTrackedObject(
                        id: objectID, createdAt: Date(), modifiedAt: Date(), explicitlyModifiedAt: nil
                    )
                    writer.add(object)
                    object.refreshChangeMetadata(explicitlyModified: true)
                }
            }
        }.value
        var targetRealm = try XCTUnwrap(fixture.adapter.realmProvider?.targetReaderRealms?.first)
        await targetRealm.asyncRefresh()
        try await fixture.adapter.didFinishImport()
        if deletion {
            let prepared = try await fixture.adapter.preparedRecordsToUpload(
                limit: count, restrictedToEntityType: nil)
            XCTAssertEqual(prepared.count, count)
            let generations = Dictionary(uniqueKeysWithValues: prepared.compactMap { item in
                item.generation.map { (item.record.recordID.recordName, $0) }
            })
            try await fixture.adapter.didUpload(savedRecords: prepared.map(\.record),
                                                matchingGenerations: generations)
            try await Task { @RealmBackgroundActor in
                try await RealmBackgroundActor.shared.write(configuration: configuration) { writer in
                    for objectID in objectIDs {
                        let object = try XCTUnwrap(writer.object(
                            ofType: BigSyncTrackedObject.self, forPrimaryKey: objectID
                        ))
                        object.isDeleted = true
                        object.refreshChangeMetadata(explicitlyModified: true)
                    }
                }
            }.value
        }
        targetRealm = try XCTUnwrap(fixture.adapter.realmProvider?.targetReaderRealms?.first)
        await targetRealm.asyncRefresh()
        try await fixture.adapter.didFinishImport()
        targetRealm = try XCTUnwrap(fixture.adapter.realmProvider?.targetReaderRealms?.first)
        await targetRealm.asyncRefresh()
        let objects = try objectIDs.map { objectID in
            try XCTUnwrap(targetRealm.object(ofType: BigSyncTrackedObject.self, forPrimaryKey: objectID))
        }
        return (fixture.adapter, targetRealm, objects)
    }

    @BigSyncBackgroundActor
    func testReviewOperationLimitsShrinkAndDrainRealJournalUploads() async throws {
        let (adapter, realm, objects) = try await reviewJournalBatch(count: 20)
        let database = FakeCloudKitDatabase()
        database.reviewMaximumMutationCount = 2
        let sync = makeSynchronizer(database: database, recordZoneID: adapter.recordZoneID)
        sync.addModelAdapter(adapter)
        sync.batchSize = 200
        try await sync.synchronizeAdapter(adapter)
        realm.refresh()
        XCTAssertEqual(Array(database.reviewMutationBatchCounts.prefix(4)), [20, 10, 5, 2])
        XCTAssertTrue(database.reviewMutationBatchCounts.dropFirst(3).allSatisfy { $0 <= 2 })
        XCTAssertTrue(realm.objects(BigSyncPendingMutation.self).isEmpty)
        for object in objects {
            let id = CKRecord.ID(recordName: BigSyncTrackedObject.className() + "." + object.id,
                                 zoneID: adapter.recordZoneID)
            XCTAssertNotNil(database.record(for: id))
        }
    }

    @BigSyncBackgroundActor
    func testReviewOperationLimitsShrinkAndDrainRealJournalDeletions() async throws {
        let (adapter, realm, _) = try await reviewJournalBatch(count: 12, deletion: true)
        let database = FakeCloudKitDatabase()
        database.reviewMaximumMutationCount = 2
        let sync = makeSynchronizer(database: database, recordZoneID: adapter.recordZoneID)
        sync.addModelAdapter(adapter)
        sync.batchSize = 200
        try await sync.synchronizeAdapter(adapter)
        realm.refresh()
        XCTAssertEqual(Array(database.reviewMutationBatchCounts.prefix(4)), [12, 6, 3, 1])
        XCTAssertTrue(realm.objects(BigSyncPendingMutation.self).isEmpty)
        let remaining = try await adapter.preparedRecordDeletions(limit: 20, restrictedToEntityType: nil)
        XCTAssertTrue(remaining.isEmpty)
    }

    @BigSyncBackgroundActor
    func testReviewUnsplittableSingletonStopsAndKeepsGeneration() async throws {
        for deletion in [false, true] {
            let (adapter, realm, _) = try await reviewJournalBatch(count: 1, deletion: deletion)
            let generation = try XCTUnwrap(realm.objects(BigSyncPendingMutation.self).first?.generation)
            let database = FakeCloudKitDatabase()
            database.reviewMaximumMutationCount = 0
            let sync = makeSynchronizer(database: database, recordZoneID: adapter.recordZoneID)
            sync.addModelAdapter(adapter)
            do {
                try await sync.synchronizeAdapter(adapter)
                XCTFail("A singleton size error must remain explicit")
            } catch let error as CKError {
                XCTAssertEqual(error.code, .limitExceeded)
                XCTAssertFalse(sync.shouldRetryUpload(for: error as NSError))
            }
            realm.refresh()
            XCTAssertEqual(database.reviewMutationBatchCounts, [1])
            XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, generation)
        }
    }

    @BigSyncBackgroundActor
    func testReviewPartialSizeRetryKeepsNewerSuccessfulGenerationAndServerDelay() async throws {
        let (adapter, realm, objects) = try await reviewJournalBatch(count: 3)
        let database = FakeCloudKitDatabase()
        let sync = makeSynchronizer(database: database, recordZoneID: adapter.recordZoneID)
        sync.addModelAdapter(adapter)
        func recordID(_ object: BigSyncTrackedObject) -> CKRecord.ID {
            .init(recordName: BigSyncTrackedObject.className() + "." + object.id, zoneID: adapter.recordZoneID)
        }
        database.partialSaveErrorsByRecordID[recordID(objects[1])] = CKError(.limitExceeded) as NSError
        database.partialSaveErrorsByRecordID[recordID(objects[2])] = CKError(.requestRateLimited,
            userInfo: [CKErrorRetryAfterKey: 60.0]) as NSError
        let before = try XCTUnwrap(realm.object(ofType: BigSyncPendingMutation.self,
                                               forPrimaryKey: recordID(objects[0]).recordName)?.generation)
        database.reviewMutationGate = {
            try await { @BigSyncBackgroundActor in
                try await realm.asyncWrite {
                    objects[0].tags.append("newer-local-generation")
                    objects[0].refreshChangeMetadata(explicitlyModified: true)
                }
            }()
        }
        sync.syncing = true
        sync.synchronizationDrainIsActive = true
        sync.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
        sync.activeRunContext = reviewContext(sync)
        var observedError: Error?
        do {
            try await sync.synchronizeAdapter(adapter)
            XCTFail("Mixed transient/limit failures cannot immediately retry")
        } catch { observedError = error }
        let error = try XCTUnwrap(observedError)
        XCTAssertEqual((error as? CKError)?.code, .partialFailure)
        XCTAssertFalse(sync.shouldRetryUpload(for: error as NSError))
        XCTAssertEqual(database.reviewMutationBatchCounts, [3])
        realm.refresh()
        let current = try XCTUnwrap(realm.object(ofType: BigSyncPendingMutation.self,
                                                forPrimaryKey: recordID(objects[0]).recordName)?.generation)
        XCTAssertNotEqual(current, before)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).count, 3)
        XCTAssertEqual(Array(objects[0].tags), ["newer-local-generation"])
        sync.syncing = true
        sync.synchronizationDrainIsActive = true
        sync.activeRunContext = reviewContext(sync)
        let started = Date()
        await sync.failSynchronization(error: error, for: sync.synchronizationAttemptID)
        XCTAssertGreaterThanOrEqual(sync.retrySleepUntil ?? .distantPast,
                                    started.addingTimeInterval(60))
        await sync.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testReviewTokenRecoveryCannotMaskAccountStopOrServerMinimum() async throws {
        for sibling in [CKError.Code.notAuthenticated, .accountTemporarilyUnavailable, .requestRateLimited] {
            let store = DictionaryKeyValueStore()
            let database = FakeCloudKitDatabase()
            let sync = makeSynchronizer(database: database, keyValueStore: store)
            sync.addModelAdapter(FakeModelAdapter(zoneID: sync.recordZoneID, priorities: []))
            sync.syncing = true
            sync.synchronizationDrainIsActive = true
            let context = reviewContext(sync)
            sync.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
            sync.activeRunContext = context
            let error = CKError(.partialFailure, userInfo: [CKPartialErrorsByItemIDKey: [
                "expired": CKError(.changeTokenExpired),
                "constraint": CKError(sibling, userInfo: [CKErrorRetryAfterKey: 60.0]),
            ]])
            XCTAssertFalse(sync.shouldRetryUpload(for: error as NSError))
            let started = Date()
            await sync.failSynchronization(error: error, for: sync.synchronizationAttemptID)
            XCTAssertTrue(store.propertyListEntries.keys.contains { $0.contains("ChangeFeedMigration") })
            if sibling == .requestRateLimited {
                XCTAssertGreaterThanOrEqual(sync.retrySleepUntil ?? .distantPast,
                                            started.addingTimeInterval(60))
                XCTAssertNotNil(sync._test_persistedTransientRetryNotBefore(
                    accountScopeIdentifier: context.accountScopeIdentifier))
            } else {
                XCTAssertFalse(sync.syncing)
                XCTAssertNil(sync.retrySleepUntil)
                let deadline = try XCTUnwrap(sync._test_persistedTransientRetryNotBefore(
                    accountScopeIdentifier: context.accountScopeIdentifier
                ))
                XCTAssertGreaterThanOrEqual(deadline, started.addingTimeInterval(60))
            }
            XCTAssertEqual(database.databaseChangeFetchCount, 0)
            XCTAssertEqual(database.modifyRecordsOperationCount, 0)
            XCTAssertEqual(database.recordZoneFetchCount, 0)
            await sync.cancelSynchronizationAndWait()
        }
    }

    @BigSyncBackgroundActor
    func testReviewForeignErrorCodeAndMixedFatalDoNotBecomeSizeRetry() {
        let sync = makeSynchronizer()
        XCTAssertFalse(sync.isLimitExceededError(NSError(domain: "application", code: CKError.limitExceeded.rawValue)))
        let mixed = CKError(.partialFailure, userInfo: [CKPartialErrorsByItemIDKey: [
            "limit": CKError(.limitExceeded),
            "fatal": NSError(domain: "application", code: 42),
        ]])
        XCTAssertFalse(sync.shouldRetryUpload(for: mixed as NSError))
        XCTAssertFalse(CloudKitRetryConstraints(mixed).containsOnlySizeLimitFailures)
    }

    @BigSyncBackgroundActor
    func testReviewDownloadOnlyKeepsRealJournalAndCannotAuthorizeFullDrain() async throws {
        let (adapter, realm, _) = try await reviewJournalBatch(count: 1)
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let sync = makeSynchronizer(database: database, recordZoneID: adapter.recordZoneID)
        sync.addModelAdapter(adapter)
        sync.syncMode = .downloadOnly
        let result = try await sync.synchronize()
        realm.refresh()
        XCTAssertEqual(result.completionScope, .downloadOnly)
        XCTAssertNil(result.receipt)
        XCTAssertNil(sync.activeReceiptAuthorizationID)
        XCTAssertFalse(sync.synchronizationDrainIsActive)
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).count, 1)
        await sync.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testReviewDownloadOnlyDomainWritesAndModeChangeCannotTurnIntoFullReceipt() async throws {
        let diagnosticPrefix = "MR-UNDO-NATIVE download-only-domain"
        print("\(diagnosticPrefix) body-entered")
        defer { print("\(diagnosticPrefix) body-exited") }
        print("\(diagnosticPrefix) journal-fixture-open-started")
        let (adapter, realm, objects) = try await reviewJournalBatch(count: 1)
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let sync = makeSynchronizer(database: database, recordZoneID: adapter.recordZoneID, progressHandler: {
            print("\(diagnosticPrefix) progress \($0)")
        })
        sync.addModelAdapter(adapter)
        sync.syncMode = .downloadOnly
        let called = AsyncGate()
        let configuration = realm.configuration
        let objectID = objects[0].id
        sync.domainPrepublicationHandler = { _ in
            try await { @BigSyncBackgroundActor in
                try await Task { @RealmBackgroundActor in
                    print("\(diagnosticPrefix) writer-transaction-started")
                    try await RealmBackgroundActor.shared.write(configuration: configuration) { writer in
                        let object = try XCTUnwrap(writer.object(
                            ofType: BigSyncTrackedObject.self, forPrimaryKey: objectID
                        ))
                        object.tags.append("domain-reconciliation")
                        object.refreshChangeMetadata(explicitlyModified: true)
                    }
                }.value
                // Both requests and mode changes during the hook must not
                // change the authority of the captured download-only drain.
                sync.syncMode = .sync
                sync.beginSynchronization()
            }()
            print("\(diagnosticPrefix) domain-hook-completed")
            await called.open()
            return []
        }
        print("\(diagnosticPrefix) synchronization-request-started")
        let result = try await sync.synchronize()
        let hookCalled = await called.hasOpened()
        XCTAssertTrue(hookCalled)
        XCTAssertEqual(result.completionScope, .downloadOnly)
        XCTAssertNil(result.receipt)
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
        // A separate journal wakeup may start a successor after this request
        // completes. It must not leave the returned download-only run active.
        if sync.syncing {
            XCTAssertNotEqual(
                sync.activeRunContext?.runID,
                result.terminalBoundary?.runID
            )
        }
        var currentRealm = try XCTUnwrap(adapter.realmProvider?.targetReaderRealms?.first)
        print("\(diagnosticPrefix) reader-refresh-started")
        await currentRealm.asyncRefresh()
        XCTAssertEqual(currentRealm.objects(BigSyncPendingMutation.self).count, 1)
        sync.domainPrepublicationHandler = nil
        print("\(diagnosticPrefix) synchronization-request-started")
        let full = try await sync.synchronize()
        XCTAssertEqual(full.completionScope, .fullSynchronization)
        XCTAssertNotNil(full.receipt)
        currentRealm = try XCTUnwrap(adapter.realmProvider?.targetReaderRealms?.first)
        print("\(diagnosticPrefix) reader-refresh-started")
        await currentRealm.asyncRefresh()
        XCTAssertTrue(currentRealm.objects(BigSyncPendingMutation.self).isEmpty)
        print("\(diagnosticPrefix) synchronization-cancel-join-started")
        await sync.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testReviewDownloadOnlyCursorDriftRejectsStalePublication() async throws {
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let sync = makeSynchronizer(database: database)
        let adapter = FakeModelAdapter(zoneID: sync.recordZoneID, priorities: [])
        sync.addModelAdapter(adapter)
        sync.syncMode = .downloadOnly
        sync.domainPublicationScopeIdentifierProvider = {
            XCTFail("Download-only must not request full publication evidence")
            return nil
        }
        sync.domainPrepublicationHandler = { _ in
            try await adapter.saveToken(RecordZoneChangeCursor(
                serializedData: Data("changed-during-domain-reconciliation".utf8)
            ))
            return []
        }
        do {
            _ = try await sync.synchronize()
            XCTFail("A result for an obsolete consumed boundary must not publish")
        } catch let error as CloudKitSynchronizer.SyncError {
            XCTAssertEqual(error, .inboundBoundaryChanged)
        }
        XCTAssertNil(sync.activeReceiptAuthorizationID)
        XCTAssertFalse(sync.syncing)
        XCTAssertFalse(sync.synchronizationDrainIsActive)
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
        await sync.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testReviewDownloadOnlyFinalImportWakeupCompletesOnce() async throws {
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let sync = makeSynchronizer(database: database)
        let adapter = FakeModelAdapter(zoneID: sync.recordZoneID, priorities: [])
        sync.addModelAdapter(adapter)
        sync.syncMode = .downloadOnly
        adapter.didFinishImportHandler = {
            await { @BigSyncBackgroundActor in
                adapter.terminalPendingChanges = true
                sync.beginSynchronization()
            }()
        }
        let result = try await sync.synchronize()
        XCTAssertEqual(result.completionScope, .downloadOnly)
        XCTAssertNil(result.receipt)
        XCTAssertFalse(sync.syncing)
        XCTAssertTrue(adapter.terminalPendingChanges)
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
        XCTAssertEqual(database.databaseChangeFetchCount, 1)
        await sync.cancelSynchronizationAndWait()
    }


    func testCloudKitBooleanCodecAcceptsOnlyBooleanOrIntegralZeroAndOne() {
        XCTAssertEqual(BigSyncCloudKitBooleanCodec.decode(false), false)
        XCTAssertEqual(BigSyncCloudKitBooleanCodec.decode(true), true)
        XCTAssertEqual(
            BigSyncCloudKitBooleanCodec.decode(NSNumber(value: Int64(0))),
            false
        )
        XCTAssertEqual(
            BigSyncCloudKitBooleanCodec.decode(NSNumber(value: Int64(1))),
            true
        )

        XCTAssertNil(
            BigSyncCloudKitBooleanCodec.decode(NSNumber(value: Int64(2)))
        )
        XCTAssertNil(
            BigSyncCloudKitBooleanCodec.decode(NSNumber(value: 0.0))
        )
        XCTAssertNil(BigSyncCloudKitBooleanCodec.decode("0"))
    }

    @BigSyncBackgroundActor
    func testInboundSemanticQuarantineInspectionRetainsCommittedBlocker()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let account = "committed-quarantine-account"
        try await fixture.adapter.activateAccountScope(account)
        let tracking = fixture.persistenceRealm
        let quarantine = BigSyncInboundSemanticQuarantine()
        quarantine.lineageID = "committed-quarantine"
        quarantine.recordName = "committed-quarantine-record"
        quarantine.entityType = BigSyncSemanticallyValidatedObject.className()
        quarantine.accountScopeIdentifier = account
        quarantine.containerIdentifier = ""
        quarantine.databaseScopeRawValue = CKDatabase.Scope.private.rawValue
        quarantine.zoneOwnerName = fixture.adapter.recordZoneID.ownerName
        quarantine.zoneName = fixture.adapter.recordZoneID.zoneName
        quarantine.replicaActivationIdentifier = "unbound-replica"
        quarantine.changeFeedEpoch = 0
        quarantine.semanticScopeIdentifier = "committed-scope"
        try tracking.write { tracking.add(quarantine) }

        for removesQuarantine in [false, true] {
            try tracking.beginWrite()
            defer { if tracking.isInWriteTransaction { tracking.cancelWrite() } }
            let currentQuarantine = try XCTUnwrap(tracking.object(
                ofType: BigSyncInboundSemanticQuarantine.self,
                forPrimaryKey: "committed-quarantine"
            ))
            if removesQuarantine {
                tracking.delete(currentQuarantine)
            } else {
                currentQuarantine.semanticScopeIdentifier = "provisional-scope"
                let provenance = RebuildProvenanceState()
                provenance.epoch = 1
                tracking.add(provenance, update: .modified)
            }
            XCTAssertTrue(try fixture.adapter.hasInboundSemanticQuarantine(
                entityType: BigSyncSemanticallyValidatedObject.className(),
                accountScopeIdentifier: account,
                semanticScopeIdentifier: "committed-scope"
            ))
            XCTAssertFalse(try fixture.adapter.hasInboundSemanticQuarantine(
                entityType: BigSyncSemanticallyValidatedObject.className(),
                accountScopeIdentifier: account,
                semanticScopeIdentifier: "provisional-scope"
            ))
            XCTAssertTrue(tracking.isInWriteTransaction)
            tracking.cancelWrite()
        }
    }

    @BigSyncBackgroundActor
    func testInboundSemanticFailureIsQuarantinedWithoutBlockingValidRecord()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let activeAccountScope = "active-transport-account"
        try await fixture.adapter.activateAccountScope(activeAccountScope)
        fixture.adapter.mergePolicy = .server
        let valid = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: "valid-neighbor",
            zoneID: fixture.adapter.recordZoneID
        )
        let timestamp = Date(timeIntervalSinceReferenceDate: 12_345)
        valid["createdAt"] = timestamp as CKRecordValue
        valid["modifiedAt"] = timestamp as CKRecordValue
        valid["isDeleted"] = false as CKRecordValue
        valid["initialCloudKitSyncEligible"] = true as CKRecordValue
        valid["cloudKitAccountScopeIdentifier"] = "" as CKRecordValue

        let malformed = makeRecord(
            type: BigSyncSemanticallyValidatedObject.className(),
            id: "malformed",
            zoneID: fixture.adapter.recordZoneID
        )
        malformed["semanticValue"] = "invalid" as CKRecordValue
        malformed["semanticScope"] = "activation-a" as CKRecordValue
        malformed["createdAt"] = timestamp as CKRecordValue
        malformed["modifiedAt"] = timestamp as CKRecordValue
        malformed["isDeleted"] = false as CKRecordValue

        _ = try await fixture.adapter.saveChanges(
            in: [malformed, valid],
            forceSave: true
        )
        fixture.targetRealm.refresh()
        fixture.persistenceRealm.refresh()

        XCTAssertNotNil(
            fixture.targetRealm.object(
                ofType: BigSyncTrackedObject.self,
                forPrimaryKey: "valid-neighbor"
            )
        )
        XCTAssertNil(
            fixture.targetRealm.object(
                ofType: BigSyncSemanticallyValidatedObject.self,
                forPrimaryKey: "malformed"
            )
        )
        let recordName = BigSyncSemanticallyValidatedObject.className()
            + ".malformed"
        let quarantine = try XCTUnwrap(
            fixture.persistenceRealm.objects(
                BigSyncInboundSemanticQuarantine.self
            ).where { $0.recordName == recordName }.first
        )
        XCTAssertEqual(quarantine.validationCode, "test-semantic-rejection")
        XCTAssertEqual(
            quarantine.accountScopeIdentifier,
            activeAccountScope,
            "Dataset-scoped records must still block readiness for the importing account"
        )
        XCTAssertEqual(
            quarantine.semanticScopeIdentifier,
            "activation-a"
        )
        XCTAssertEqual(quarantine.receivedRecordDigestHex.count, 64)
        XCTAssertTrue(try fixture.adapter.hasInboundSemanticQuarantine(
            entityType: BigSyncSemanticallyValidatedObject.className(),
            accountScopeIdentifier: activeAccountScope,
            semanticScopeIdentifier: "activation-a"
        ))
        XCTAssertFalse(try fixture.adapter.hasInboundSemanticQuarantine(
            entityType: BigSyncSemanticallyValidatedObject.className(),
            accountScopeIdentifier: activeAccountScope,
            semanticScopeIdentifier: "activation-b"
        ))

        let audit = try await fixture.adapter.auditSynchronizationState(
            serverRecords: [malformed, valid]
        )
        XCTAssertTrue(
            audit.issues.contains(
                "inbound-semantic-quarantine:\(recordName):test-semantic-rejection"
            )
        )

        let unknownScope = BigSyncInboundSemanticQuarantine()
        unknownScope.lineageID = "test-unknown-scope"
        unknownScope.recordName = "unknown-scope"
        unknownScope.entityType = BigSyncSemanticallyValidatedObject
            .className()
        unknownScope.accountScopeIdentifier = activeAccountScope
        unknownScope.containerIdentifier = ""
        unknownScope.databaseScopeRawValue = CKDatabase.Scope.private.rawValue
        unknownScope.zoneOwnerName = fixture.adapter.recordZoneID.ownerName
        unknownScope.zoneName = fixture.adapter.recordZoneID.zoneName
        unknownScope.replicaActivationIdentifier = "unbound-replica"
        unknownScope.changeFeedEpoch = 0
        unknownScope.validationCode = "unknown-scope"
        try await fixture.persistenceRealm.asyncWrite {
            fixture.persistenceRealm.add(unknownScope)
        }
        XCTAssertTrue(try fixture.adapter.hasInboundSemanticQuarantine(
            entityType: BigSyncSemanticallyValidatedObject.className(),
            accountScopeIdentifier: activeAccountScope,
            semanticScopeIdentifier: "activation-b"
        ))

        malformed["semanticValue"] = "valid" as CKRecordValue
        _ = try await fixture.adapter.saveChanges(
            in: [malformed],
            forceSave: true
        )
        fixture.targetRealm.refresh()
        fixture.persistenceRealm.refresh()

        XCTAssertEqual(
            fixture.targetRealm.object(
                ofType: BigSyncSemanticallyValidatedObject.self,
                forPrimaryKey: "malformed"
            )?.semanticValue,
            "valid"
        )
        XCTAssertNotNil(
            fixture.persistenceRealm.objects(
                BigSyncInboundSemanticQuarantine.self
            ).where { $0.recordName == recordName }.first
        )
        // Validation alone is not a durable supersession boundary. The
        // quarantine remains until the page receipt and cursor that represent
        // the corrected event commit atomically.
    }

    @BigSyncBackgroundActor
    func testQuarantineFromPriorFeedEpochDoesNotBlockCurrentNamespace()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let account = "quarantine-epoch-account"
        let container = "quarantine-epoch-container"
        let binding = "quarantine-epoch-binding"
        try await fixture.adapter.activateReplicaBinding(
            accountScopeIdentifier: account,
            replicaBindingGenerationIdentifier: binding
        )
        try await fixture.adapter.activateTransportNamespace(
            containerIdentifier: container,
            databaseScope: .private
        )

        let old = BigSyncInboundSemanticQuarantine()
        old.lineageID = "old-feed-quarantine"
        old.recordName = "old-record"
        old.entityType = BigSyncSemanticallyValidatedObject.className()
        old.accountScopeIdentifier = account
        old.semanticScopeIdentifier = "scope"
        old.containerIdentifier = container
        old.databaseScopeRawValue = CKDatabase.Scope.private.rawValue
        old.zoneOwnerName = fixture.adapter.recordZoneID.ownerName
        old.zoneName = fixture.adapter.recordZoneID.zoneName
        old.replicaActivationIdentifier = binding
        old.changeFeedEpoch = 1
        old.validationCode = "old-feed"
        try await fixture.persistenceRealm.asyncWrite {
            fixture.persistenceRealm.add(old)
        }

        XCTAssertFalse(try fixture.adapter.hasInboundSemanticQuarantine(
            entityType: BigSyncSemanticallyValidatedObject.className(),
            accountScopeIdentifier: account,
            semanticScopeIdentifier: "scope"
        ))
        let blockers = try await fixture.adapter.semanticPublicationBlockers()
        XCTAssertFalse(blockers.contains {
            $0.code == "inbound-semantic-quarantine"
        })
        let audit = try await fixture.adapter.auditSynchronizationState(
            serverRecords: []
        )
        XCTAssertTrue(audit.isClean, audit.issues.joined(separator: "\n"))
    }

    @BigSyncBackgroundActor
    func testQuarantineLineageSeparatesTransportNamespaces() async throws {
        let fixture = try await makeRealmAdapterFixture()
        fixture.adapter.mergePolicy = .server
        let timestamp = Date(timeIntervalSinceReferenceDate: 23_456)
        let recordName = BigSyncSemanticallyValidatedObject.className()
            + ".namespace-collision"

        func malformedRecord(zoneID: CKRecordZone.ID) -> CKRecord {
            let record = makeRecord(
                type: BigSyncSemanticallyValidatedObject.className(),
                id: "namespace-collision",
                zoneID: zoneID
            )
            record["semanticValue"] = "invalid" as CKRecordValue
            record["semanticScope"] = "activation-a" as CKRecordValue
            record["createdAt"] = timestamp as CKRecordValue
            record["modifiedAt"] = timestamp as CKRecordValue
            record["isDeleted"] = false as CKRecordValue
            return record
        }

        func importMalformed(
            account: String,
            container: String,
            databaseScope: CKDatabase.Scope,
            zoneID: CKRecordZone.ID
        ) async throws {
            try await fixture.adapter.activateAccountScope(account)
            try await fixture.adapter.activateTransportNamespace(
                containerIdentifier: container,
                databaseScope: databaseScope
            )
            _ = try await fixture.adapter.saveChanges(
                in: [malformedRecord(zoneID: zoneID)],
                forceSave: true
            )
        }

        let baseZone = fixture.adapter.recordZoneID
        try await importMalformed(
            account: "account-a",
            container: "container-a",
            databaseScope: .private,
            zoneID: baseZone
        )
        try await importMalformed(
            account: "account-a",
            container: "container-b",
            databaseScope: .private,
            zoneID: baseZone
        )
        try await importMalformed(
            account: "account-a",
            container: "container-a",
            databaseScope: .public,
            zoneID: baseZone
        )
        try await importMalformed(
            account: "account-b",
            container: "container-a",
            databaseScope: .private,
            zoneID: baseZone
        )
        try await importMalformed(
            account: "account-a",
            container: "container-a",
            databaseScope: .private,
            zoneID: CKRecordZone.ID(
                zoneName: "other-zone",
                ownerName: CKCurrentUserDefaultName
            )
        )
        fixture.persistenceRealm.refresh()

        let quarantines = fixture.persistenceRealm.objects(
            BigSyncInboundSemanticQuarantine.self
        ).where { $0.recordName == recordName }
        XCTAssertEqual(quarantines.count, 5)
        XCTAssertEqual(Set(quarantines.map(\.lineageID)).count, 5)
    }

    @BigSyncBackgroundActor
    func testQuarantineLineageSeparatesEntityTypesSharingARecordID()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        fixture.adapter.mergePolicy = .server
        try await fixture.adapter.activateAccountScope("account-a")
        try await fixture.adapter.activateTransportNamespace(
            containerIdentifier: "container-a",
            databaseScope: .private
        )

        let recordID = CKRecord.ID(
            recordName: "malformed-shared-record-name",
            zoneID: fixture.adapter.recordZoneID
        )
        let first = CKRecord(
            recordType: BigSyncSemanticallyValidatedObject.className(),
            recordID: recordID
        )
        first["semanticValue"] = "invalid" as CKRecordValue
        let second = CKRecord(
            recordType: BigSyncSecondSemanticallyValidatedObject.className(),
            recordID: recordID
        )

        let firstResults = try await fixture.adapter.saveChanges(
            in: [first],
            forceSave: true
        )
        let firstCursor = RecordZoneChangeCursor(
            serializedData: Data("entity-lineage-first".utf8)
        )
        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: nil,
            nextCursor: firstCursor,
            liveResults: firstResults,
            deletionResults: []
        ))

        let secondResults = try await fixture.adapter.saveChanges(
            in: [second],
            forceSave: true
        )
        let secondCursor = RecordZoneChangeCursor(
            serializedData: Data("entity-lineage-second".utf8)
        )
        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: firstCursor,
            nextCursor: secondCursor,
            liveResults: secondResults,
            deletionResults: []
        ))
        fixture.persistenceRealm.refresh()

        var quarantines = fixture.persistenceRealm.objects(
            BigSyncInboundSemanticQuarantine.self
        ).where { $0.recordName == recordID.recordName }
        XCTAssertEqual(quarantines.count, 2)
        XCTAssertEqual(Set(quarantines.map(\.entityType)), Set([
            BigSyncSemanticallyValidatedObject.className(),
            BigSyncSecondSemanticallyValidatedObject.className(),
        ]))
        XCTAssertEqual(Set(quarantines.map(\.lineageID)).count, 2)

        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: secondCursor,
            nextCursor: .init(
                serializedData: Data("entity-lineage-third".utf8)
            ),
            liveResults: [.init(
                event: .init(
                    ordinal: 0,
                    entityType:
                        BigSyncSemanticallyValidatedObject.className(),
                    recordID: recordID
                ),
                disposition: .unchanged
            )],
            deletionResults: []
        ))
        fixture.persistenceRealm.refresh()

        quarantines = fixture.persistenceRealm.objects(
            BigSyncInboundSemanticQuarantine.self
        ).where { $0.recordName == recordID.recordName }
        XCTAssertEqual(quarantines.count, 1)
        XCTAssertEqual(
            quarantines.first?.entityType,
            BigSyncSecondSemanticallyValidatedObject.className()
        )
    }

    @BigSyncBackgroundActor
    func testInboundDispositionValidationRejectsWrongCardinalityAndIdentity()
    throws {
        let synchronizer = makeSynchronizer()
        let zoneID = CKRecordZone.ID(zoneName: "disposition-validation")
        let first = makeRecord(type: "First", id: "first", zoneID: zoneID)
        let second = makeRecord(type: "Second", id: "second", zoneID: zoneID)

        XCTAssertThrowsError(try synchronizer.validateInboundLiveResults(
            [InboundLiveResult(
                event: .init(
                    ordinal: 0,
                    entityType: first.recordType,
                    recordID: first.recordID
                ),
                disposition: .applied
            )],
            records: [first, second]
        )) { error in
            XCTAssertEqual(
                error as? InboundDispositionValidationError,
                .cardinality(expected: 2, actual: 1)
            )
        }
        XCTAssertThrowsError(try synchronizer.validateInboundLiveResults(
            [
                InboundLiveResult(
                    event: .init(
                        ordinal: 0,
                        entityType: second.recordType,
                        recordID: second.recordID
                    ),
                    disposition: .applied
                ),
                InboundLiveResult(
                    event: .init(
                        ordinal: 1,
                        entityType: first.recordType,
                        recordID: first.recordID
                    ),
                    disposition: .unchanged
                ),
            ],
            records: [first, second]
        )) { error in
            XCTAssertEqual(
                error as? InboundDispositionValidationError,
                .identityMismatch(ordinal: 0, expectedRecordName:
                    first.recordID.recordName)
            )
        }

        let foreign = makeRecord(
            type: "Foreign",
            id: "foreign",
            zoneID: CKRecordZone.ID(zoneName: "foreign-zone")
        )
        XCTAssertThrowsError(
            try ChangeRequestProcessor.validateInboundPageIdentities(
                records: [foreign],
                deletedRecordIDs: [],
                expectedZoneID: zoneID
            )
        ) { error in
            XCTAssertEqual(
                error as? InboundDispositionValidationError,
                .eventOutsideExpectedZone(
                    recordName: foreign.recordID.recordName
                )
            )
        }
    }

    @BigSyncBackgroundActor
    func testMalformedChangeFeedPageFailsBeforeAdapterMutation() async throws {
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let zoneID = CKRecordZone.ID(
            zoneName: "malformed-page-preflight",
            ownerName: CKCurrentUserDefaultName
        )
        let record = makeRecord(
            type: "Article",
            id: "duplicate",
            zoneID: zoneID
        )
        database.databaseChangePages = [FakeDatabaseChangePage(
            changedZoneIDs: [zoneID],
            deletions: [],
            moreComing: false
        )]
        database.zoneChangePages = [FakeZoneChangePage(
            zoneID: zoneID,
            records: [record],
            deletedRecordIDs: [record.recordID],
            moreComing: false
        )]
        let adapter = FakeModelAdapter(zoneID: zoneID, priorities: [])
        let synchronizer = makeSynchronizer(
            database: database,
            recordZoneID: zoneID
        )
        synchronizer.addModelAdapter(adapter)

        do {
            _ = try await synchronizer.synchronize()
            XCTFail("Expected a duplicate page identity to fail closed")
        } catch let error as InboundDispositionValidationError {
            XCTAssertEqual(
                error,
                .duplicateInboundEvent(
                    recordName: record.recordID.recordName
                )
            )
        }

        XCTAssertTrue(adapter.savedBatchSizes.isEmpty)
        XCTAssertFalse(adapter.events.contains(where: {
            $0.hasPrefix("deleteRemote:") || $0 == "persist"
        }))
        let cursor = await adapter.serverChangeToken
        XCTAssertNil(cursor)
    }

    @BigSyncBackgroundActor
    func testMixedChangeFeedDurablyQuarantinesMalformedRecordAndAdvancesCursor()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        fixture.adapter.mergePolicy = .server
        let zoneID = fixture.adapter.recordZoneID
        let timestamp = Date(timeIntervalSinceReferenceDate: 12_346)
        let malformed = makeRecord(
            type: BigSyncSemanticallyValidatedObject.className(),
            id: "malformed-change-feed",
            zoneID: zoneID
        )
        malformed["semanticValue"] = "invalid" as CKRecordValue
        malformed["semanticScope"] = "activation-a" as CKRecordValue
        malformed["immutableNonce"] = "malformed-nonce" as CKRecordValue
        malformed["createdAt"] = timestamp as CKRecordValue
        malformed["modifiedAt"] = timestamp as CKRecordValue
        malformed["isDeleted"] = false as CKRecordValue

        let valid = makeRecord(
            type: BigSyncSemanticallyValidatedObject.className(),
            id: "valid-change-feed-neighbor",
            zoneID: zoneID
        )
        valid["semanticValue"] = "valid" as CKRecordValue
        valid["semanticScope"] = "activation-a" as CKRecordValue
        valid["immutableNonce"] = "valid-nonce" as CKRecordValue
        valid["createdAt"] = timestamp as CKRecordValue
        valid["modifiedAt"] = timestamp as CKRecordValue
        valid["isDeleted"] = false as CKRecordValue

        let database = FakeCloudKitDatabase()
        // A fresh Realm adapter performs the normal change-feed bootstrap.
        // After importing this page, the synchronizer makes its required
        // post-upload poll of the same zone; let the fake transport return the
        // terminal empty page instead of deliberately suspending forever.
        database.completesEmptyZoneChangeOperation = true
        database.databaseChangePages = [FakeDatabaseChangePage(
            changedZoneIDs: [zoneID],
            deletions: [],
            moreComing: false
        )]
        database.zoneChangePages = [FakeZoneChangePage(
            zoneID: zoneID,
            records: [malformed, valid],
            deletedRecordIDs: [],
            moreComing: false
        )]
        let synchronizer = makeSynchronizer(
            database: database,
            recordZoneID: zoneID
        )
        synchronizer.addModelAdapter(fixture.adapter)

        let result = try await synchronizer.synchronize()
        fixture.targetRealm.refresh()
        fixture.persistenceRealm.refresh()

        XCTAssertTrue(result.didImportChanges)
        XCTAssertNil(result.receipt)
        XCTAssertEqual(
            result.publicationState,
            .blocked([.init(
                code: "inbound-semantic-quarantine",
                detail: "1"
            )])
        )
        XCTAssertNil(fixture.targetRealm.object(
            ofType: BigSyncSemanticallyValidatedObject.self,
            forPrimaryKey: "malformed-change-feed"
        ))
        XCTAssertEqual(
            fixture.targetRealm.object(
                ofType: BigSyncSemanticallyValidatedObject.self,
                forPrimaryKey: "valid-change-feed-neighbor"
            )?.semanticValue,
            "valid"
        )
        let quarantineRecordName =
            BigSyncSemanticallyValidatedObject.className()
            + ".malformed-change-feed"
        let quarantine = try XCTUnwrap(fixture.persistenceRealm.objects(
            BigSyncInboundSemanticQuarantine.self
        ).where { $0.recordName == quarantineRecordName }.first)
        XCTAssertEqual(quarantine.validationCode, "test-semantic-rejection")
        XCTAssertEqual(quarantine.semanticScopeIdentifier, "activation-a")
        XCTAssertGreaterThan(quarantine.committedPageSequence, 0)
        XCTAssertEqual(
            quarantine.committedPageOutcomeDigestHex.count,
            64
        )

        let pageReceipt = try XCTUnwrap(fixture.persistenceRealm.object(
            ofType: BigSyncInboundPageReceipt.self,
            forPrimaryKey: quarantine.committedPageReceiptID
        ))
        XCTAssertEqual(pageReceipt.acceptedEventCount, 2)
        XCTAssertFalse(pageReceipt.isHead)
        XCTAssertEqual(pageReceipt.outcomeDigestHex.count, 64)
        XCTAssertEqual(
            quarantine.committedPageOutcomeDigestHex,
            pageReceipt.outcomeDigestHex
        )

        let receivedZoneCursor = await fixture.adapter.serverChangeToken
        let zoneCursor = try XCTUnwrap(receivedZoneCursor)
        XCTAssertFalse(zoneCursor.serializedData.isEmpty)
        XCTAssertNotNil(synchronizer.storedDatabaseToken)

        try await fixture.adapter.saveToken(nil)
        fixture.persistenceRealm.refresh()
        XCTAssertEqual(quarantine.committedPageSequence, 0)
        XCTAssertTrue(quarantine.committedPageReceiptID.isEmpty)
        XCTAssertTrue(quarantine.committedPageOutcomeDigestHex.isEmpty)
        XCTAssertTrue(fixture.persistenceRealm.objects(
            BigSyncInboundPageReceipt.self
        ).isEmpty)
        let resetCursor = await fixture.adapter.serverChangeToken
        XCTAssertNil(resetCursor)
    }

    @BigSyncBackgroundActor
    func testResetSyncCachesInvalidatesQuarantinePageProof() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let account = "reset-proof-account"
        let container = "reset-proof-container"
        try await fixture.adapter.activateAccountScope(account)
        try await fixture.adapter.activateTransportNamespace(
            containerIdentifier: container,
            databaseScope: .private
        )

        let recordName = BigSyncSemanticallyValidatedObject.className()
            + ".reset-proof-subject"
        let receiptID = "semantic-reset-proof"
        let quarantine = BigSyncInboundSemanticQuarantine()
        quarantine.lineageID = "reset-proof-lineage"
        quarantine.recordName = recordName
        quarantine.entityType = BigSyncSemanticallyValidatedObject.className()
        quarantine.accountScopeIdentifier = account
        quarantine.semanticScopeIdentifier = "reset-proof-scope"
        quarantine.containerIdentifier = container
        quarantine.databaseScopeRawValue = CKDatabase.Scope.private.rawValue
        quarantine.zoneOwnerName = fixture.adapter.recordZoneID.ownerName
        quarantine.zoneName = fixture.adapter.recordZoneID.zoneName
        quarantine.replicaActivationIdentifier = "unbound-replica"
        quarantine.committedPageSequence = 7
        quarantine.committedPageReceiptID = receiptID
        quarantine.committedPageOutcomeDigestHex = String(repeating: "a", count: 64)

        let receipt = BigSyncInboundPageReceipt()
        receipt.id = receiptID
        receipt.accountScopeIdentifier = account
        receipt.containerIdentifier = container
        receipt.databaseScopeRawValue = CKDatabase.Scope.private.rawValue
        receipt.zoneOwnerName = fixture.adapter.recordZoneID.ownerName
        receipt.zoneName = fixture.adapter.recordZoneID.zoneName
        receipt.replicaActivationIdentifier = "unbound-replica"
        receipt.pageSequence = 7
        receipt.outcomeDigestHex = quarantine.committedPageOutcomeDigestHex

        try await fixture.persistenceRealm.asyncWrite {
            fixture.persistenceRealm.add(quarantine)
            fixture.persistenceRealm.add(receipt)
        }

        try await fixture.adapter.resetSyncCaches()
        fixture.persistenceRealm.refresh()

        let retained = try XCTUnwrap(fixture.persistenceRealm.object(
            ofType: BigSyncInboundSemanticQuarantine.self,
            forPrimaryKey: quarantine.lineageID
        ))
        XCTAssertEqual(retained.committedPageSequence, 0)
        XCTAssertTrue(retained.committedPageReceiptID.isEmpty)
        XCTAssertTrue(retained.committedPageOutcomeDigestHex.isEmpty)
        XCTAssertTrue(fixture.persistenceRealm.objects(
            BigSyncInboundPageReceipt.self
        ).isEmpty)

        // A page committed after the reset must not retire the retained
        // quarantine merely because it names the same record.
        try await fixture.adapter.activateAccountScope(account)
        try await fixture.adapter.activateTransportNamespace(
            containerIdentifier: container,
            databaseScope: .private
        )
        let recordID = CKRecord.ID(
            recordName: recordName,
            zoneID: fixture.adapter.recordZoneID
        )
        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: nil,
            nextCursor: .init(serializedData: Data("after-reset".utf8)),
            liveResults: [InboundLiveResult(
                event: .init(
                    ordinal: 0,
                    entityType: BigSyncSemanticallyValidatedObject.className(),
                    recordID: recordID
                ),
                disposition: .applied
            )],
            deletionResults: []
        ))
        fixture.persistenceRealm.refresh()
        XCTAssertNotNil(fixture.persistenceRealm.object(
            ofType: BigSyncInboundSemanticQuarantine.self,
            forPrimaryKey: quarantine.lineageID
        ))
    }

    @BigSyncBackgroundActor
    func testNilTokenResetPreservesOtherAccountQuarantineProof()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let activeAccount = "active-reset-account"
        let otherAccount = "preserved-reset-account"
        let container = "reset-proof-container"
        try await fixture.adapter.activateAccountScope(activeAccount)
        try await fixture.adapter.activateTransportNamespace(
            containerIdentifier: container,
            databaseScope: .private
        )

        func makeQuarantine(
            account: String,
            lineageID: String,
            receiptID: String
        ) -> BigSyncInboundSemanticQuarantine {
            let quarantine = BigSyncInboundSemanticQuarantine()
            quarantine.lineageID = lineageID
            quarantine.recordName = "record-\(lineageID)"
            quarantine.entityType = BigSyncSemanticallyValidatedObject.className()
            quarantine.accountScopeIdentifier = account
            quarantine.containerIdentifier = container
            quarantine.databaseScopeRawValue = CKDatabase.Scope.private.rawValue
            quarantine.zoneOwnerName = fixture.adapter.recordZoneID.ownerName
            quarantine.zoneName = fixture.adapter.recordZoneID.zoneName
            quarantine.replicaActivationIdentifier = "unbound-replica"
            quarantine.changeFeedEpoch = 0
            quarantine.committedPageSequence = 1
            quarantine.committedPageReceiptID = receiptID
            quarantine.committedPageOutcomeDigestHex = String(
                repeating: account == activeAccount ? "a" : "b",
                count: 64
            )
            return quarantine
        }

        func makeReceipt(
            account: String,
            id: String,
            digest: String
        ) -> BigSyncInboundPageReceipt {
            let receipt = BigSyncInboundPageReceipt()
            receipt.id = id
            receipt.accountScopeIdentifier = account
            receipt.containerIdentifier = container
            receipt.databaseScopeRawValue = CKDatabase.Scope.private.rawValue
            receipt.zoneOwnerName = fixture.adapter.recordZoneID.ownerName
            receipt.zoneName = fixture.adapter.recordZoneID.zoneName
            receipt.replicaActivationIdentifier = "unbound-replica"
            receipt.changeFeedEpoch = 0
            receipt.pageSequence = 1
            receipt.outcomeDigestHex = digest
            return receipt
        }

        let active = makeQuarantine(
            account: activeAccount,
            lineageID: "active-lineage",
            receiptID: "active-receipt"
        )
        let other = makeQuarantine(
            account: otherAccount,
            lineageID: "other-lineage",
            receiptID: "other-receipt"
        )
        let activeReceipt = makeReceipt(
            account: activeAccount,
            id: active.committedPageReceiptID,
            digest: active.committedPageOutcomeDigestHex
        )
        let otherReceipt = makeReceipt(
            account: otherAccount,
            id: other.committedPageReceiptID,
            digest: other.committedPageOutcomeDigestHex
        )
        let activeReceiptID = activeReceipt.id
        let otherReceiptID = otherReceipt.id
        try await fixture.persistenceRealm.asyncWrite {
            fixture.persistenceRealm.add([active, other])
            fixture.persistenceRealm.add([activeReceipt, otherReceipt])
        }

        try await fixture.adapter.saveToken(nil)
        fixture.persistenceRealm.refresh()

        XCTAssertEqual(active.committedPageSequence, 0)
        XCTAssertTrue(active.committedPageReceiptID.isEmpty)
        XCTAssertNil(fixture.persistenceRealm.object(
            ofType: BigSyncInboundPageReceipt.self,
            forPrimaryKey: activeReceiptID
        ))
        XCTAssertEqual(other.committedPageSequence, 1)
        XCTAssertEqual(other.committedPageReceiptID, otherReceiptID)
        XCTAssertNotNil(fixture.persistenceRealm.object(
            ofType: BigSyncInboundPageReceipt.self,
            forPrimaryKey: otherReceiptID
        ))
    }

    @BigSyncBackgroundActor
    func testValidatedOwnUploadEchoRetiresQuarantineWithoutApplyingInbound()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        fixture.adapter.mergePolicy = .server
        let zoneID = fixture.adapter.recordZoneID
        let timestamp = Date(timeIntervalSinceReferenceDate: 12_347)
        let malformed = makeRecord(
            type: BigSyncSemanticallyValidatedObject.className(),
            id: "own-echo-recovery",
            zoneID: zoneID
        )
        malformed["semanticValue"] = "invalid" as CKRecordValue
        malformed["semanticScope"] = "activation-a" as CKRecordValue
        malformed["immutableNonce"] = "own-echo-nonce" as CKRecordValue
        malformed["createdAt"] = timestamp as CKRecordValue
        malformed["modifiedAt"] = timestamp as CKRecordValue
        malformed["isDeleted"] = false as CKRecordValue

        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        database.databaseChangePages = [FakeDatabaseChangePage(
            changedZoneIDs: [zoneID],
            deletions: [],
            moreComing: false
        )]
        database.zoneChangePages = [FakeZoneChangePage(
            zoneID: zoneID,
            records: [malformed],
            deletedRecordIDs: [],
            moreComing: false
        )]
        let synchronizer = makeSynchronizer(
            database: database,
            recordZoneID: zoneID
        )
        synchronizer.addModelAdapter(fixture.adapter)

        let blocked = try await synchronizer.synchronize()
        XCTAssertNil(blocked.receipt)
        fixture.persistenceRealm.refresh()
        let quarantine = try XCTUnwrap(fixture.persistenceRealm.objects(
            BigSyncInboundSemanticQuarantine.self
        ).where {
            $0.recordName == malformed.recordID.recordName
        }.first)
        let quarantinedLineageID = quarantine.lineageID
        let quarantinedPageSequence = quarantine.committedPageSequence
        XCTAssertGreaterThan(quarantinedPageSequence, 0)

        let corrected = makeRecord(
            type: BigSyncSemanticallyValidatedObject.className(),
            id: "own-echo-recovery",
            zoneID: zoneID
        )
        corrected["semanticValue"] = "valid" as CKRecordValue
        corrected["semanticScope"] = "activation-a" as CKRecordValue
        corrected["immutableNonce"] = "own-echo-nonce" as CKRecordValue
        corrected["createdAt"] = timestamp as CKRecordValue
        corrected["modifiedAt"] = timestamp as CKRecordValue
        corrected["isDeleted"] = false as CKRecordValue
        corrected[cloudKitSynchronizerDeviceUUIDKey] =
            synchronizer.deviceIdentifier as CKRecordValue
        database.databaseChangePages = [FakeDatabaseChangePage(
            changedZoneIDs: [zoneID],
            deletions: [],
            moreComing: false
        )]
        database.zoneChangePages = [FakeZoneChangePage(
            zoneID: zoneID,
            records: [corrected],
            deletedRecordIDs: [],
            moreComing: false
        )]

        let recovered = try await synchronizer.synchronize()
        fixture.targetRealm.refresh()
        fixture.persistenceRealm.refresh()

        XCTAssertTrue(recovered.didImportChanges)
        XCTAssertNotNil(recovered.receipt)
        XCTAssertNil(fixture.targetRealm.object(
            ofType: BigSyncSemanticallyValidatedObject.self,
            forPrimaryKey: "own-echo-recovery"
        ))
        XCTAssertNil(fixture.persistenceRealm.object(
            ofType: BigSyncInboundSemanticQuarantine.self,
            forPrimaryKey: quarantinedLineageID
        ))
        XCTAssertTrue(fixture.persistenceRealm.objects(
            BigSyncInboundPageReceipt.self
        ).where { !$0.isHead }.isEmpty)
    }

    @BigSyncBackgroundActor
    func testLaterCommittedPageRetiresOnlyReceiptBoundQuarantine()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let account = "page-receipt-account"
        try await fixture.adapter.activateAccountScope(account)
        try await fixture.adapter.activateTransportNamespace(
            containerIdentifier: "page-receipt-container",
            databaseScope: .private
        )
        let object = BigSyncSemanticallyValidatedObject()
        object.id = "page-receipt-subject"
        object.semanticValue = "valid"
        object.immutableNonce = "stable-nonce"
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }
        let recordName = BigSyncSemanticallyValidatedObject.className()
            + "." + object.id
        let recordID = CKRecord.ID(
            recordName: recordName,
            zoneID: fixture.adapter.recordZoneID
        )

        let deletionResults = try await fixture.adapter.deleteRecords(
            with: [recordID]
        )
        let lineageID: String
        if case let .quarantined(value) = try XCTUnwrap(
            deletionResults.first
        ).disposition {
            lineageID = value
        } else {
            XCTFail("Expected semantic deletion quarantine")
            return
        }
        let firstCursor = RecordZoneChangeCursor(
            serializedData: Data("page-1".utf8)
        )
        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: nil,
            nextCursor: firstCursor,
            liveResults: [],
            deletionResults: deletionResults
        ))
        fixture.persistenceRealm.refresh()
        let committedQuarantine = try XCTUnwrap(
            fixture.persistenceRealm.object(
                ofType: BigSyncInboundSemanticQuarantine.self,
                forPrimaryKey: lineageID
            )
        )
        XCTAssertEqual(committedQuarantine.committedPageSequence, 1)
        let sharedReceiptID = committedQuarantine.committedPageReceiptID
        let sharedOutcomeDigest = committedQuarantine
            .committedPageOutcomeDigestHex
        let siblingLineageID = "page-receipt-sibling-lineage"
        let siblingRecordName = BigSyncSemanticallyValidatedObject.className()
            + ".page-receipt-sibling"
        try await fixture.persistenceRealm.asyncWrite {
            let sibling = BigSyncInboundSemanticQuarantine()
            sibling.lineageID = siblingLineageID
            sibling.recordName = siblingRecordName
            sibling.entityType = BigSyncSemanticallyValidatedObject.className()
            sibling.accountScopeIdentifier = account
            sibling.containerIdentifier = "page-receipt-container"
            sibling.databaseScopeRawValue = CKDatabase.Scope.private.rawValue
            sibling.zoneOwnerName = fixture.adapter.recordZoneID.ownerName
            sibling.zoneName = fixture.adapter.recordZoneID.zoneName
            sibling.replicaActivationIdentifier = "unbound-replica"
            sibling.committedPageSequence = 1
            sibling.committedPageReceiptID = sharedReceiptID
            sibling.committedPageOutcomeDigestHex = sharedOutcomeDigest
            fixture.persistenceRealm.add(sibling)
        }

        let live = makeRecord(
            type: BigSyncSemanticallyValidatedObject.className(),
            id: object.id,
            zoneID: fixture.adapter.recordZoneID
        )
        let timestamp = Date(timeIntervalSinceReferenceDate: 77_777)
        live["semanticValue"] = "valid" as CKRecordValue
        live["semanticScope"] = "activation-a" as CKRecordValue
        live["immutableNonce"] = "stable-nonce" as CKRecordValue
        live["createdAt"] = timestamp as CKRecordValue
        live["modifiedAt"] = timestamp as CKRecordValue
        live["isDeleted"] = false as CKRecordValue
        let liveResults = try await fixture.adapter.saveChanges(
            in: [live],
            forceSave: true
        )
        try await fixture.adapter.persistImportedChanges()
        do {
            try await fixture.adapter.commitInboundPage(.init(
                previousCursor: nil,
                nextCursor: .init(
                    serializedData: Data("wrong-page-2".utf8)
                ),
                liveResults: liveResults,
                deletionResults: []
            ))
            XCTFail("Expected the stale page cursor to fail closed")
        } catch let error as RealmSwiftInboundPageCommitError {
            XCTAssertEqual(error, .previousCursorMismatch)
        }
        fixture.persistenceRealm.refresh()
        XCTAssertNotNil(fixture.persistenceRealm.object(
            ofType: BigSyncInboundSemanticQuarantine.self,
            forPrimaryKey: lineageID
        ))
        let secondCursor = RecordZoneChangeCursor(
            serializedData: Data("page-2".utf8)
        )
        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: firstCursor,
            nextCursor: secondCursor,
            liveResults: liveResults,
            deletionResults: []
        ))
        fixture.persistenceRealm.refresh()

        XCTAssertNil(fixture.persistenceRealm.object(
            ofType: BigSyncInboundSemanticQuarantine.self,
            forPrimaryKey: lineageID
        ))
        let receipt = try XCTUnwrap(fixture.persistenceRealm.object(
            ofType: BigSyncInboundPageReceipt.self,
            forPrimaryKey: BigSyncInboundPageReceipt.canonicalID
        ))
        XCTAssertEqual(receipt.pageSequence, 2)
        XCTAssertEqual(Array(receipt.supersededLineageIDs), [lineageID])
        XCTAssertEqual(receipt.acceptedEventCount, 1)
        XCTAssertNotNil(fixture.persistenceRealm.object(
            ofType: BigSyncInboundPageReceipt.self,
            forPrimaryKey: sharedReceiptID
        ))
        XCTAssertNotNil(fixture.persistenceRealm.object(
            ofType: BigSyncInboundSemanticQuarantine.self,
            forPrimaryKey: siblingLineageID
        ))

        let siblingRecordID = CKRecord.ID(
            recordName: siblingRecordName,
            zoneID: fixture.adapter.recordZoneID
        )
        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: secondCursor,
            nextCursor: .init(serializedData: Data("page-3".utf8)),
            liveResults: [.init(
                event: .init(
                    ordinal: 0,
                    entityType: BigSyncSemanticallyValidatedObject.className(),
                    recordID: siblingRecordID
                ),
                disposition: .unchanged
            )],
            deletionResults: []
        ))
        fixture.persistenceRealm.refresh()

        XCTAssertNil(fixture.persistenceRealm.object(
            ofType: BigSyncInboundSemanticQuarantine.self,
            forPrimaryKey: siblingLineageID
        ))
        XCTAssertNil(fixture.persistenceRealm.object(
            ofType: BigSyncInboundPageReceipt.self,
            forPrimaryKey: sharedReceiptID
        ))
        XCTAssertEqual(
            fixture.persistenceRealm.objects(
                BigSyncInboundPageReceipt.self
            ).count,
            1,
            "Retiring the last quarantine must remove its proof receipt"
        )
    }

    @BigSyncBackgroundActor
    func testInboundPageRejectsQuarantineBoundToAnotherEvent()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        try await fixture.adapter.activateAccountScope(
            "quarantine-event-account"
        )
        try await fixture.adapter.activateTransportNamespace(
            containerIdentifier: "quarantine-event-container",
            databaseScope: .private
        )
        let object = BigSyncSemanticallyValidatedObject()
        object.id = "quarantined-subject"
        object.semanticValue = "valid"
        object.immutableNonce = "stable-nonce"
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }
        let quarantinedRecordID = CKRecord.ID(
            recordName: BigSyncSemanticallyValidatedObject.className()
                + "." + object.id,
            zoneID: fixture.adapter.recordZoneID
        )
        let deletionResults = try await fixture.adapter.deleteRecords(
            with: [quarantinedRecordID]
        )
        let result = try XCTUnwrap(deletionResults.first)
        let lineageID: String
        if case let .quarantined(value) = result.disposition {
            lineageID = value
        } else {
            XCTFail("Expected semantic deletion quarantine")
            return
        }
        let unrelatedRecordID = CKRecord.ID(
            recordName: BigSyncSemanticallyValidatedObject.className()
                + ".another-subject",
            zoneID: fixture.adapter.recordZoneID
        )

        do {
            try await fixture.adapter.commitInboundPage(.init(
                previousCursor: nil,
                nextCursor: .init(
                    serializedData: Data("mismatched-event".utf8)
                ),
                liveResults: [],
                deletionResults: [.init(
                    event: .init(
                        ordinal: 0,
                        entityType: BigSyncSemanticallyValidatedObject.className(),
                        recordID: unrelatedRecordID
                    ),
                    disposition: .quarantined(lineageID: lineageID)
                )]
            ))
            XCTFail("Expected quarantine/event mismatch")
        } catch let error as RealmSwiftInboundPageCommitError {
            XCTAssertEqual(
                error,
                .quarantineEventMismatch(lineageID: lineageID)
            )
        }

        fixture.persistenceRealm.refresh()
        let committedCursor = await fixture.adapter.serverChangeToken
        XCTAssertNil(committedCursor)
        XCTAssertEqual(
            fixture.persistenceRealm.object(
                ofType: BigSyncInboundSemanticQuarantine.self,
                forPrimaryKey: lineageID
            )?.committedPageSequence,
            0
        )
    }

    @BigSyncBackgroundActor
    func testInboundPageRejectsMalformedOrDuplicateEventIdentities()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        try await fixture.adapter.activateAccountScope("page-shape-account")
        try await fixture.adapter.activateTransportNamespace(
            containerIdentifier: "page-shape-container",
            databaseScope: .private
        )
        let recordID = CKRecord.ID(
            recordName: BigSyncSemanticallyValidatedObject.className()
                + ".page-shape-subject",
            zoneID: fixture.adapter.recordZoneID
        )

        do {
            try await fixture.adapter.commitInboundPage(.init(
                previousCursor: nil,
                nextCursor: .init(serializedData: Data("bad-ordinal".utf8)),
                liveResults: [.init(
                    event: .init(
                        ordinal: 1,
                        entityType: BigSyncSemanticallyValidatedObject.className(),
                        recordID: recordID
                    ),
                    disposition: .unchanged
                )],
                deletionResults: []
            ))
            XCTFail("Expected a non-contiguous live ordinal to fail closed")
        } catch let error as RealmSwiftInboundPageCommitError {
            XCTAssertEqual(error, .invalidEventOrdinal(
                eventKind: "live",
                expected: 0,
                actual: 1
            ))
        }

        do {
            try await fixture.adapter.commitInboundPage(.init(
                previousCursor: nil,
                nextCursor: .init(serializedData: Data("duplicate".utf8)),
                liveResults: [.init(
                    event: .init(
                        ordinal: 0,
                        entityType: BigSyncSemanticallyValidatedObject.className(),
                        recordID: recordID
                    ),
                    disposition: .unchanged
                )],
                deletionResults: [.init(
                    event: .init(
                        ordinal: 0,
                        entityType: BigSyncSemanticallyValidatedObject.className(),
                        recordID: recordID
                    ),
                    disposition: .alreadyDeleted
                )]
            ))
            XCTFail("Expected a duplicate page event to fail closed")
        } catch let error as RealmSwiftInboundPageCommitError {
            XCTAssertEqual(
                error,
                .duplicateInboundEvent(recordName: recordID.recordName)
            )
        }

        let committedCursor = await fixture.adapter.serverChangeToken
        XCTAssertNil(committedCursor)
    }

    @BigSyncBackgroundActor
    func testInboundPageRejectsDeferredDispositionWithoutDurableRelationship()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        try await fixture.adapter.activateAccountScope("deferred-proof-account")
        try await fixture.adapter.activateTransportNamespace(
            containerIdentifier: "deferred-proof-container",
            databaseScope: .private
        )
        let recordID = CKRecord.ID(
            recordName: BigSyncSemanticallyValidatedObject.className()
                + ".deferred-proof-subject",
            zoneID: fixture.adapter.recordZoneID
        )

        do {
            try await fixture.adapter.commitInboundPage(.init(
                previousCursor: nil,
                nextCursor: .init(
                    serializedData: Data("forged-deferred".utf8)
                ),
                liveResults: [.init(
                    event: .init(
                        ordinal: 0,
                        entityType: BigSyncSemanticallyValidatedObject.className(),
                        recordID: recordID
                    ),
                    disposition: .deferred(relationshipCount: 1)
                )],
                deletionResults: []
            ))
            XCTFail("Expected unbacked deferred work to fail closed")
        } catch let error as RealmSwiftInboundPageCommitError {
            XCTAssertEqual(
                error,
                .deferredRelationshipBackingMismatch(
                    recordName: recordID.recordName,
                    expectedCount: 1,
                    actualCount: 0
                )
            )
        }

        let committedCursor = await fixture.adapter.serverChangeToken
        XCTAssertNil(committedCursor)
    }

    @BigSyncBackgroundActor
    func testInboundPageCommitsDeferredDispositionWithDurableEmptyRelationship()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        try await fixture.adapter.activateAccountScope("deferred-proof-account")
        try await fixture.adapter.activateTransportNamespace(
            containerIdentifier: "deferred-proof-container",
            databaseScope: .private
        )
        let recordName = BigSyncSemanticallyValidatedObject.className()
            + ".deferred-proof-subject"
        let recordID = CKRecord.ID(
            recordName: recordName,
            zoneID: fixture.adapter.recordZoneID
        )
        try await fixture.persistenceRealm.asyncWrite {
            let entity = SyncedEntity(
                entityType: BigSyncSemanticallyValidatedObject.className(),
                identifier: recordName,
                state: SyncedEntityState.synced.rawValue
            )
            let relationship = PendingRelationship()
            relationship.relationshipName = "children"
            relationship.targetIdentifier = nil
            relationship.forSyncedEntity = entity
            fixture.persistenceRealm.add(entity)
            fixture.persistenceRealm.add(relationship)
        }

        let cursor = RecordZoneChangeCursor(
            serializedData: Data("durable-deferred".utf8)
        )
        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: nil,
            nextCursor: cursor,
            liveResults: [.init(
                event: .init(
                    ordinal: 0,
                    entityType: BigSyncSemanticallyValidatedObject.className(),
                    recordID: recordID
                ),
                disposition: .deferred(relationshipCount: 1)
            )],
            deletionResults: []
        ))

        fixture.persistenceRealm.refresh()
        let committedCursor = await fixture.adapter.serverChangeToken
        XCTAssertEqual(committedCursor, cursor)
        XCTAssertEqual(
            fixture.persistenceRealm.object(
                ofType: BigSyncInboundPageReceipt.self,
                forPrimaryKey: BigSyncInboundPageReceipt.canonicalID
            )?.acceptedEventCount,
            1
        )
    }

    @BigSyncBackgroundActor
    func testDeferredDispositionReportsCompleteDurableRelationshipBacking()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        try await fixture.adapter.activateAccountScope(
            "deferred-complete-account"
        )
        try await fixture.adapter.activateTransportNamespace(
            containerIdentifier: "deferred-complete-container",
            databaseScope: .private
        )
        let parent = BigSyncRelationshipParent()
        parent.id = "deferred-complete-parent"
        let recordName = BigSyncRelationshipParent.className() + "."
            + parent.id
        try await fixture.persistenceRealm.asyncWrite {
            let entity = SyncedEntity(
                entityType: BigSyncRelationshipParent.className(),
                identifier: recordName,
                state: SyncedEntityState.synced.rawValue
            )
            let olderRelationship = PendingRelationship()
            olderRelationship.relationshipName = "olderRelationship"
            olderRelationship.targetIdentifier = "older-target"
            olderRelationship.forSyncedEntity = entity
            fixture.persistenceRealm.add(entity)
            fixture.persistenceRealm.add(olderRelationship)
        }

        let record = makeRecord(
            type: BigSyncRelationshipParent.className(),
            id: parent.id,
            zoneID: fixture.adapter.recordZoneID
        )
        record["children"] = [
            BigSyncRelationshipChild.className() + ".missing"
        ] as CKRecordValue
        let remoteTimestamp = Date().addingTimeInterval(60)
        record["createdAt"] = remoteTimestamp as CKRecordValue
        record["modifiedAt"] = remoteTimestamp as CKRecordValue
        record["explicitlyModifiedAt"] = remoteTimestamp as CKRecordValue
        record["isDeleted"] = false as CKRecordValue
        let results = try await fixture.adapter.saveChanges(
            in: [record],
            forceSave: true
        )
        let durableCount = fixture.persistenceRealm.objects(
            PendingRelationship.self
        ).filter("forSyncedEntity.identifier == %@", recordName).count
        XCTAssertEqual(durableCount, 4)
        XCTAssertEqual(
            results.map(\.disposition),
            [.deferred(relationshipCount: durableCount)]
        )

        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: nil,
            nextCursor: .init(
                serializedData: Data("complete-deferred-proof".utf8)
            ),
            liveResults: results,
            deletionResults: []
        ))
        let committedCursor = await fixture.adapter.serverChangeToken
        XCTAssertNotNil(committedCursor)
    }

    @BigSyncBackgroundActor
    func testLaterPageRequiresExactReceiptProofToRetireQuarantine()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let account = "receipt-proof-account"
        let container = "receipt-proof-container"
        try await fixture.adapter.activateAccountScope(account)
        try await fixture.adapter.activateTransportNamespace(
            containerIdentifier: container,
            databaseScope: .private
        )
        let firstCursor = RecordZoneChangeCursor(
            serializedData: Data("receipt-proof-page-1".utf8)
        )
        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: nil,
            nextCursor: firstCursor,
            liveResults: [],
            deletionResults: []
        ))

        let recordName = BigSyncSemanticallyValidatedObject.className()
            + ".receipt-proof-subject"
        let recordID = CKRecord.ID(
            recordName: recordName,
            zoneID: fixture.adapter.recordZoneID
        )
        let quarantine = BigSyncInboundSemanticQuarantine()
        quarantine.lineageID = "receipt-proof-lineage"
        quarantine.recordName = recordName
        quarantine.entityType = BigSyncSemanticallyValidatedObject.className()
        quarantine.accountScopeIdentifier = account
        quarantine.semanticScopeIdentifier = "receipt-proof-scope"
        quarantine.containerIdentifier = container
        quarantine.databaseScopeRawValue = CKDatabase.Scope.private.rawValue
        quarantine.zoneOwnerName = fixture.adapter.recordZoneID.ownerName
        quarantine.zoneName = fixture.adapter.recordZoneID.zoneName
        quarantine.replicaActivationIdentifier = "unbound-replica"
        quarantine.committedPageSequence = 1
        quarantine.committedPageReceiptID = "missing-semantic-receipt"
        quarantine.committedPageOutcomeDigestHex = String(
            repeating: "a",
            count: 64
        )
        try await fixture.persistenceRealm.asyncWrite {
            fixture.persistenceRealm.add(quarantine)
        }

        let secondCursor = RecordZoneChangeCursor(
            serializedData: Data("receipt-proof-page-2".utf8)
        )
        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: firstCursor,
            nextCursor: secondCursor,
            liveResults: [.init(
                event: .init(
                    ordinal: 0,
                    entityType: BigSyncSemanticallyValidatedObject.className(),
                    recordID: recordID
                ),
                disposition: .unchanged
            )],
            deletionResults: []
        ))
        fixture.persistenceRealm.refresh()
        XCTAssertNotNil(fixture.persistenceRealm.object(
            ofType: BigSyncInboundSemanticQuarantine.self,
            forPrimaryKey: quarantine.lineageID
        ))

        let mismatchedReceipt = BigSyncInboundPageReceipt()
        mismatchedReceipt.id = quarantine.committedPageReceiptID
        mismatchedReceipt.accountScopeIdentifier = account
        mismatchedReceipt.containerIdentifier = container
        mismatchedReceipt.databaseScopeRawValue = CKDatabase.Scope.private.rawValue
        mismatchedReceipt.zoneOwnerName = fixture.adapter.recordZoneID.ownerName
        mismatchedReceipt.zoneName = fixture.adapter.recordZoneID.zoneName
        mismatchedReceipt.replicaActivationIdentifier = "unbound-replica"
        mismatchedReceipt.pageSequence = quarantine.committedPageSequence
        mismatchedReceipt.outcomeDigestHex = String(repeating: "b", count: 64)
        try await fixture.persistenceRealm.asyncWrite {
            fixture.persistenceRealm.add(mismatchedReceipt)
        }

        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: secondCursor,
            nextCursor: .init(
                serializedData: Data("receipt-proof-page-3".utf8)
            ),
            liveResults: [.init(
                event: .init(
                    ordinal: 0,
                    entityType: BigSyncSemanticallyValidatedObject.className(),
                    recordID: recordID
                ),
                disposition: .unchanged
            )],
            deletionResults: []
        ))
        fixture.persistenceRealm.refresh()
        XCTAssertNotNil(fixture.persistenceRealm.object(
            ofType: BigSyncInboundSemanticQuarantine.self,
            forPrimaryKey: quarantine.lineageID
        ))
    }

    @BigSyncBackgroundActor
    func testUnreceiptedQuarantineCannotBeRetiredByLaterPage()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        try await fixture.adapter.activateAccountScope("crash-prefix-account")
        try await fixture.adapter.activateTransportNamespace(
            containerIdentifier: "crash-prefix-container",
            databaseScope: .private
        )
        let object = BigSyncSemanticallyValidatedObject()
        object.id = "crash-prefix-subject"
        object.semanticValue = "valid"
        object.immutableNonce = "stable-nonce"
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }
        let recordName = BigSyncSemanticallyValidatedObject.className()
            + "." + object.id
        let recordID = CKRecord.ID(
            recordName: recordName,
            zoneID: fixture.adapter.recordZoneID
        )
        let deletionResults = try await fixture.adapter.deleteRecords(
            with: [recordID]
        )
        let lineageID: String
        if case let .quarantined(value) = try XCTUnwrap(
            deletionResults.first
        ).disposition {
            lineageID = value
        } else {
            XCTFail("Expected semantic deletion quarantine")
            return
        }

        let live = makeRecord(
            type: BigSyncSemanticallyValidatedObject.className(),
            id: object.id,
            zoneID: fixture.adapter.recordZoneID
        )
        let timestamp = Date(timeIntervalSinceReferenceDate: 88_888)
        live["semanticValue"] = "valid" as CKRecordValue
        live["semanticScope"] = "activation-a" as CKRecordValue
        live["immutableNonce"] = "stable-nonce" as CKRecordValue
        live["createdAt"] = timestamp as CKRecordValue
        live["modifiedAt"] = timestamp as CKRecordValue
        live["isDeleted"] = false as CKRecordValue
        let liveResults = try await fixture.adapter.saveChanges(
            in: [live],
            forceSave: true
        )
        try await fixture.adapter.persistImportedChanges()
        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: nil,
            nextCursor: .init(serializedData: Data("first-receipt".utf8)),
            liveResults: liveResults,
            deletionResults: []
        ))
        fixture.persistenceRealm.refresh()

        let retained = try XCTUnwrap(fixture.persistenceRealm.object(
            ofType: BigSyncInboundSemanticQuarantine.self,
            forPrimaryKey: lineageID
        ))
        XCTAssertEqual(retained.committedPageSequence, 0)
        XCTAssertTrue(retained.committedPageOutcomeDigestHex.isEmpty)
        XCTAssertTrue(try fixture.adapter.hasInboundSemanticQuarantine(
            entityType: BigSyncSemanticallyValidatedObject.className(),
            accountScopeIdentifier: "crash-prefix-account",
            semanticScopeIdentifier: "stable-nonce"
        ))
    }

    @BigSyncBackgroundActor
    func testInboundImmutableCollisionIsQuarantinedWithoutOverwritingLocalFact()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        fixture.adapter.mergePolicy = .server
        let local = BigSyncSemanticallyValidatedObject()
        local.id = "immutable"
        local.semanticValue = "valid"
        local.immutableNonce = "original"
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(local)
        }

        let incoming = makeRecord(
            type: BigSyncSemanticallyValidatedObject.className(),
            id: local.id,
            zoneID: fixture.adapter.recordZoneID
        )
        let timestamp = Date(timeIntervalSinceReferenceDate: 99)
        incoming["semanticValue"] = "valid" as CKRecordValue
        incoming["immutableNonce"] = "different" as CKRecordValue
        incoming["createdAt"] = timestamp as CKRecordValue
        incoming["modifiedAt"] = timestamp as CKRecordValue
        incoming["isDeleted"] = false as CKRecordValue

        _ = try await fixture.adapter.saveChanges(
            in: [incoming],
            forceSave: true
        )
        fixture.targetRealm.refresh()
        fixture.persistenceRealm.refresh()

        XCTAssertEqual(
            fixture.targetRealm.object(
                ofType: BigSyncSemanticallyValidatedObject.self,
                forPrimaryKey: local.id
            )?.immutableNonce,
            "original"
        )
        let recordName = BigSyncSemanticallyValidatedObject.className()
            + "." + local.id
        XCTAssertNotNil(fixture.persistenceRealm.objects(
            BigSyncInboundSemanticQuarantine.self
        ).where { $0.recordName == recordName }.first)
    }

    @BigSyncBackgroundActor
    func testInboundImmutableRetryPreservesTargetAndAdvancesTrackingRecord()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        fixture.adapter.mergePolicy = .server
        let localTimestamp = Date(timeIntervalSinceReferenceDate: 100)
        let serverTimestamp = Date(timeIntervalSinceReferenceDate: 200)
        let local = BigSyncSemanticallyValidatedObject()
        local.id = "immutable-retry"
        local.semanticValue = "valid"
        local.immutableNonce = "same-semantic-fact"
        local.createdAt = localTimestamp
        local.modifiedAt = localTimestamp
        local.explicitlyModifiedAt = localTimestamp
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(local)
        }

        let incoming = makeRecord(
            type: BigSyncSemanticallyValidatedObject.className(),
            id: local.id,
            zoneID: fixture.adapter.recordZoneID
        )
        incoming["semanticValue"] = "valid" as CKRecordValue
        incoming["immutableNonce"] = "same-semantic-fact" as CKRecordValue
        incoming["createdAt"] = serverTimestamp as CKRecordValue
        incoming["modifiedAt"] = serverTimestamp as CKRecordValue
        incoming["explicitlyModifiedAt"] = serverTimestamp as CKRecordValue
        incoming["isDeleted"] = false as CKRecordValue

        _ = try await fixture.adapter.saveChanges(
            in: [incoming],
            forceSave: true
        )
        fixture.targetRealm.refresh()
        fixture.persistenceRealm.refresh()

        let preserved = try XCTUnwrap(fixture.targetRealm.object(
            ofType: BigSyncSemanticallyValidatedObject.self,
            forPrimaryKey: local.id
        ))
        XCTAssertEqual(preserved.createdAt, localTimestamp)
        XCTAssertEqual(preserved.modifiedAt, localTimestamp)
        XCTAssertEqual(preserved.explicitlyModifiedAt, localTimestamp)

        let recordName = BigSyncSemanticallyValidatedObject.className()
            + "." + local.id
        let tracking = try XCTUnwrap(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: recordName
        ))
        let trackedRecord = try XCTUnwrap(
            fixture.adapter.getRecord(for: tracking)
        )
        XCTAssertEqual(
            trackedRecord.recordID,
            incoming.recordID
        )
        XCTAssertNotNil(tracking.encodedRecord)
        XCTAssertNil(fixture.persistenceRealm.objects(
            BigSyncInboundSemanticQuarantine.self
        ).where { $0.recordName == recordName }.first)
    }

    @BigSyncBackgroundActor
    func testInboundSemanticDeletionIsQuarantinedWithoutBlockingNeighbors()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let accountScope = "active-transport-account"
        try await fixture.adapter.activateAccountScope(accountScope)

        let immutable = BigSyncSemanticallyValidatedObject()
        immutable.id = "immutable-delete"
        immutable.semanticValue = "valid"
        immutable.immutableNonce = "activation-a"
        let ordinary = BigSyncTrackedObject(
            id: "ordinary-delete",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(immutable)
            fixture.targetRealm.add(ordinary)
        }

        let immutableRecordName = BigSyncSemanticallyValidatedObject
            .className() + "." + immutable.id
        let unknownRecordName = BigSyncSemanticallyValidatedObject
            .className() + ".unknown-delete"
        let ordinaryRecordName = BigSyncTrackedObject.className()
            + "." + ordinary.id
        let immutableRecordID = CKRecord.ID(
            recordName: immutableRecordName,
            zoneID: fixture.adapter.recordZoneID
        )
        _ = try await fixture.adapter.deleteRecords(with: [
            immutableRecordID,
            CKRecord.ID(
                recordName: unknownRecordName,
                zoneID: fixture.adapter.recordZoneID
            ),
            CKRecord.ID(
                recordName: ordinaryRecordName,
                zoneID: fixture.adapter.recordZoneID
            ),
        ])
        fixture.targetRealm.refresh()
        fixture.persistenceRealm.refresh()

        XCTAssertFalse(immutable.isDeleted)
        XCTAssertTrue(ordinary.isDeleted)
        XCTAssertNil(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: immutableRecordName
        ))
        XCTAssertEqual(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: ordinaryRecordName
            )?.entityState,
            .deletedRemotely
        )

        let quarantine = try XCTUnwrap(
            fixture.persistenceRealm.objects(
                BigSyncInboundSemanticQuarantine.self
            ).where { $0.recordName == immutableRecordName }.first
        )
        XCTAssertEqual(quarantine.entityType,
                       BigSyncSemanticallyValidatedObject.className())
        XCTAssertEqual(quarantine.accountScopeIdentifier, accountScope)
        XCTAssertEqual(quarantine.semanticScopeIdentifier, "activation-a")
        XCTAssertNil(quarantine.recordChangeTag)
        XCTAssertEqual(quarantine.validationCode,
                       "test-semantic-rejection")
        XCTAssertEqual(quarantine.receivedRecordDigestHex.count, 64)
        let firstDeletionDigest = quarantine.receivedRecordDigestHex

        let unknownQuarantine = try XCTUnwrap(
            fixture.persistenceRealm.objects(
                BigSyncInboundSemanticQuarantine.self
            ).where { $0.recordName == unknownRecordName }.first
        )
        XCTAssertNil(unknownQuarantine.semanticScopeIdentifier)
        XCTAssertTrue(try fixture.adapter.hasInboundSemanticQuarantine(
            entityType: BigSyncSemanticallyValidatedObject.className(),
            accountScopeIdentifier: accountScope,
            semanticScopeIdentifier: "activation-b"
        ))

        // Replayed deletion evidence is deterministic even though its local
        // import-run receipt and detection time are refreshed.
        _ = try await fixture.adapter.deleteRecords(with: [immutableRecordID])
        fixture.persistenceRealm.refresh()
        XCTAssertEqual(
            fixture.persistenceRealm.objects(
                BigSyncInboundSemanticQuarantine.self
            ).where {
                $0.recordName == immutableRecordName
            }.first?.receivedRecordDigestHex,
            firstDeletionDigest
        )
        XCTAssertFalse(immutable.isDeleted)
    }

    @BigSyncBackgroundActor
    func testDeletionQuarantineLineageUsesPreviousCursorAndIsReplayStable()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        try await fixture.adapter.activateAccountScope(
            "deletion-lineage-account"
        )
        try await fixture.adapter.activateTransportNamespace(
            containerIdentifier: "deletion-lineage-container",
            databaseScope: .private
        )

        let immutable = BigSyncSemanticallyValidatedObject()
        immutable.id = "deletion-lineage-subject"
        immutable.semanticValue = "valid"
        immutable.immutableNonce = "deletion-lineage-nonce"
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(immutable)
        }
        let recordID = CKRecord.ID(
            recordName: BigSyncSemanticallyValidatedObject.className()
                + "." + immutable.id,
            zoneID: fixture.adapter.recordZoneID
        )

        let firstResults = try await fixture.adapter.deleteRecords(
            with: [recordID]
        )
        let firstResult = try XCTUnwrap(firstResults.first)
        let firstLineageID: String
        if case let .quarantined(lineageID) = firstResult.disposition {
            firstLineageID = lineageID
        } else {
            XCTFail("Expected the first deletion to be quarantined")
            return
        }

        let firstCursor = RecordZoneChangeCursor(
            serializedData: Data("deletion-page-1".utf8)
        )
        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: nil,
            nextCursor: firstCursor,
            liveResults: [],
            deletionResults: [firstResult]
        ))

        let secondResults = try await fixture.adapter.deleteRecords(
            with: [recordID]
        )
        let secondResult = try XCTUnwrap(secondResults.first)
        let secondLineageID: String
        if case let .quarantined(lineageID) = secondResult.disposition {
            secondLineageID = lineageID
        } else {
            XCTFail("Expected the second deletion to be quarantined")
            return
        }
        XCTAssertNotEqual(
            firstLineageID,
            secondLineageID,
            "A later deletion feed page must have distinct lineage"
        )

        let replayResults = try await fixture.adapter.deleteRecords(
            with: [recordID]
        )
        let replayResult = try XCTUnwrap(replayResults.first)
        guard case let .quarantined(replayLineageID) = replayResult.disposition
        else {
            XCTFail("Expected the replayed deletion to be quarantined")
            return
        }
        XCTAssertEqual(
            replayLineageID,
            secondLineageID,
            "Replaying the same page must retain deletion lineage"
        )

        fixture.persistenceRealm.refresh()
        XCTAssertEqual(
            fixture.persistenceRealm.objects(
                BigSyncInboundSemanticQuarantine.self
            ).where {
                $0.recordName == recordID.recordName
            }.count,
            2
        )
    }

    @BigSyncBackgroundActor
    func testTaglessLiveQuarantineLineageUsesCursorAndRecordDigest()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        try await fixture.adapter.activateAccountScope(
            "tagless-live-lineage-account"
        )
        try await fixture.adapter.activateTransportNamespace(
            containerIdentifier: "tagless-live-lineage-container",
            databaseScope: .private
        )

        func malformedRecord(value: String) -> CKRecord {
            let record = makeRecord(
                type: BigSyncSemanticallyValidatedObject.className(),
                id: "tagless-live-lineage-subject",
                zoneID: fixture.adapter.recordZoneID
            )
            record["semanticValue"] = value as CKRecordValue
            record["semanticScope"] = "tagless-live-scope" as CKRecordValue
            record["immutableNonce"] = "tagless-live-nonce" as CKRecordValue
            record["createdAt"] = Date(timeIntervalSinceReferenceDate: 1)
                as CKRecordValue
            record["modifiedAt"] = Date(timeIntervalSinceReferenceDate: 1)
                as CKRecordValue
            record["isDeleted"] = false as CKRecordValue
            return record
        }

        let firstRecord = malformedRecord(value: "invalid-first")
        XCTAssertNil(firstRecord.recordChangeTag)
        let firstResults = try await fixture.adapter.saveChanges(
            in: [firstRecord],
            forceSave: true
        )
        let firstResult = try XCTUnwrap(firstResults.first)
        let firstLineageID: String
        if case let .quarantined(lineageID) = firstResult.disposition {
            firstLineageID = lineageID
        } else {
            XCTFail("Expected the first live record to be quarantined")
            return
        }

        let firstCursor = RecordZoneChangeCursor(
            serializedData: Data("tagless-live-page-1".utf8)
        )
        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: nil,
            nextCursor: firstCursor,
            liveResults: [firstResult],
            deletionResults: []
        ))

        let secondRecord = malformedRecord(value: "invalid-second")
        let secondResults = try await fixture.adapter.saveChanges(
            in: [secondRecord],
            forceSave: true
        )
        let secondResult = try XCTUnwrap(secondResults.first)
        let secondLineageID: String
        if case let .quarantined(lineageID) = secondResult.disposition {
            secondLineageID = lineageID
        } else {
            XCTFail("Expected the second live record to be quarantined")
            return
        }
        XCTAssertNotEqual(
            firstLineageID,
            secondLineageID,
            "A changed tagless payload on a later page must not overwrite prior evidence"
        )

        let replayResults = try await fixture.adapter.saveChanges(
            in: [secondRecord],
            forceSave: true
        )
        let replayResult = try XCTUnwrap(replayResults.first)
        guard case let .quarantined(replayLineageID) = replayResult.disposition
        else {
            XCTFail("Expected the replayed live record to be quarantined")
            return
        }
        XCTAssertEqual(
            replayLineageID,
            secondLineageID,
            "Replaying the same tagless page must retain lineage"
        )

        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: firstCursor,
            nextCursor: .init(
                serializedData: Data("tagless-live-page-2".utf8)
            ),
            liveResults: [secondResult],
            deletionResults: []
        ))

        fixture.persistenceRealm.refresh()
        XCTAssertNil(fixture.persistenceRealm.object(
            ofType: BigSyncInboundSemanticQuarantine.self,
            forPrimaryKey: firstLineageID
        ))
        XCTAssertEqual(
            fixture.persistenceRealm.object(
                ofType: BigSyncInboundSemanticQuarantine.self,
                forPrimaryKey: secondLineageID
            )?.committedPageSequence,
            2
        )
        XCTAssertEqual(
            fixture.persistenceRealm.objects(
                BigSyncInboundSemanticQuarantine.self
            ).where {
                $0.recordName == firstRecord.recordID.recordName
            }.count,
            1,
            "A committed newer malformed revision replaces older proof"
        )
    }

    @BigSyncBackgroundActor
    func testMutationPolicyCapturesAccountScopeInDurableJournal()
    async throws {
        let identifier = UUID().uuidString
        var configuration = Realm.Configuration()
        configuration.inMemoryIdentifier =
            "account-scoped-journal-\(identifier)"
        configuration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        let policy = BigSyncMutationPolicy(
            excludedClassNames: [],
            accountScopePropertyByClassName: [
                BigSyncTrackedObject.className():
                    "cloudKitAccountScopeIdentifier",
            ]
        )
        policy.install(configurations: [configuration])
        let realm = try await Realm(
            configuration: configuration,
            actor: BigSyncBackgroundActor.shared
        )
        let object = BigSyncTrackedObject(
            id: "scoped-object",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        object.cloudKitAccountScopeIdentifier = "account-scope-a"

        try await realm.asyncWrite {
            realm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }

        let recordName = BigSyncTrackedObject.className()
            + ".scoped-object"
        let mutation = try XCTUnwrap(realm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        ))
        XCTAssertEqual(
            mutation.accountScopeIdentifier,
            "account-scope-a"
        )
        XCTAssertFalse(mutation.generation.isEmpty)

        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration:
                RealmSwiftAdapter.defaultPersistenceConfiguration(),
            targetRealmConfigurations: [configuration],
            excludedClassNames: [],
            accountScopePropertyByClassName:
                policy.accountScopePropertyByClassName,
            recordZoneID: CKRecordZone.ID(
                zoneName: "account-scope-policy-symmetry"
            ),
            logger: Logger(label: "BigSyncKitTests"),
            startSetupTask: false
        )
        XCTAssertEqual(
            adapter.accountScopePropertyByClassName,
            policy.accountScopePropertyByClassName
        )
    }

    @BigSyncBackgroundActor
    func testForeignAccountMutationRemainsDurableAndCannotBeAcknowledged()
    async throws {
        let scopePropertyByClassName = [
            BigSyncTrackedObject.className():
                "cloudKitAccountScopeIdentifier",
        ]
        let fixture = try await makeRealmAdapterFixture(
            accountScopePropertyByClassName: scopePropertyByClassName
        )
        try await fixture.adapter.activateAccountScope("account-a")
        let accountAObject = BigSyncTrackedObject(
            id: "account-a-object",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        accountAObject.cloudKitAccountScopeIdentifier = "account-a"
        let accountBObject = BigSyncTrackedObject(
            id: "account-b-object",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        accountBObject.cloudKitAccountScopeIdentifier = "account-b"
        try await fixture.targetRealm.asyncWrite {
            for object in [accountAObject, accountBObject] {
                fixture.targetRealm.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }

        _ = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )
        let accountARecordName = BigSyncTrackedObject.className()
            + ".account-a-object"
        let accountBRecordName = BigSyncTrackedObject.className()
            + ".account-b-object"
        XCTAssertNotNil(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: accountARecordName
        ))
        XCTAssertNil(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: accountBRecordName
        ))
        XCTAssertNotNil(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: accountBRecordName
        ))

        let accountABatch = try await fixture.adapter
            .preparedRecordsToUpload(
                limit: 100,
                restrictedToEntityType: nil
            )
        XCTAssertEqual(
            accountABatch.map(\.record.recordID.recordName),
            [accountARecordName]
        )
        let accountAGeneration = try XCTUnwrap(
            accountABatch.first?.generation
        )

        try await fixture.adapter.activateAccountScope("account-b")
        try await fixture.adapter.didUpload(
            savedRecords: accountABatch.map(\.record),
            matchingGenerations: [
                accountARecordName: accountAGeneration,
            ]
        )
        XCTAssertEqual(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: accountARecordName
            )?.pendingGeneration,
            accountAGeneration
        )
        XCTAssertNotNil(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: accountARecordName
        ))

        _ = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )
        let accountBBatch = try await fixture.adapter
            .preparedRecordsToUpload(
                limit: 100,
                restrictedToEntityType: nil
            )
        XCTAssertEqual(
            accountBBatch.map(\.record.recordID.recordName),
            [accountBRecordName]
        )

        try await fixture.adapter.activateAccountScope("account-a")
        let resumedAccountABatch = try await fixture.adapter
            .preparedRecordsToUpload(
                limit: 100,
                restrictedToEntityType: nil
            )
        XCTAssertEqual(
            resumedAccountABatch.map(\.record.recordID.recordName),
            [accountARecordName]
        )
    }

    @BigSyncBackgroundActor
    func testReplicaBindingRotationReplacesTrackingGenerationAndFencesOldAck()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let bindingA = String(repeating: "a", count: 64)
        let bindingB = String(repeating: "b", count: 64)
        let policy = BigSyncMutationPolicy(excludedClassNames: [])
        policy.install(
            configurations: [fixture.targetRealm.configuration],
            mutationJournalIdentityProvider: {
                BigSyncMutationJournalIdentity(
                    installationIdentifier: "binding-test-installation",
                    replicaBindingGenerationIdentifier: bindingA
                )
            }
        )
        let transportAdapter: any ModelAdapter = fixture.adapter
        try await transportAdapter.activateReplicaBinding(
            accountScopeIdentifier: "transport-account",
            replicaBindingGenerationIdentifier: bindingA
        )

        let object = BigSyncTrackedObject(
            id: "binding-rotation",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let recordName = BigSyncTrackedObject.className()
            + ".binding-rotation"
        let firstMutation = try XCTUnwrap(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        ))
        XCTAssertEqual(
            firstMutation.replicaBindingGenerationIdentifier,
            bindingA
        )
        XCTAssertTrue(firstMutation.generation.contains(":binding:\(bindingA):"))

        _ = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )
        let firstGeneration = firstMutation.generation
        XCTAssertEqual(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )?.pendingReplicaBindingGenerationIdentifier,
            bindingA
        )
        let firstBatch = try await fixture.adapter.preparedRecordsToUpload(
            limit: 10,
            restrictedToEntityType: nil
        )
        XCTAssertEqual(firstBatch.map(\.generation), [firstGeneration])

        policy.install(
            configurations: [fixture.targetRealm.configuration],
            mutationJournalIdentityProvider: {
                BigSyncMutationJournalIdentity(
                    installationIdentifier: "binding-test-installation",
                    replicaBindingGenerationIdentifier: bindingB
                )
            }
        )
        try await transportAdapter.activateReplicaBinding(
            accountScopeIdentifier: "transport-account",
            replicaBindingGenerationIdentifier: bindingB
        )
        XCTAssertFalse(
            try fixture.adapter.hasPendingChangesAtTerminalBoundary()
        )
        let staleBindingUploads = try await fixture.adapter
            .preparedRecordsToUpload(
                limit: 10,
                restrictedToEntityType: nil
            )
        XCTAssertTrue(staleBindingUploads.isEmpty)
        let rotatedBindingAudit = try await fixture.adapter
            .auditSynchronizationState(serverRecords: [])
        XCTAssertEqual(rotatedBindingAudit.pendingMutationCount, 0)
        XCTAssertFalse(rotatedBindingAudit.issues.contains {
            $0.hasPrefix("pending-mutations:")
        })

        try await fixture.targetRealm.asyncWrite {
            object.tags.append("new-binding")
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let secondMutation = try XCTUnwrap(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        ))
        let secondGeneration = secondMutation.generation
        XCTAssertNotEqual(secondGeneration, firstGeneration)
        XCTAssertEqual(
            secondMutation.replicaBindingGenerationIdentifier,
            bindingB
        )
        _ = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )
        XCTAssertEqual(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )?.pendingReplicaBindingGenerationIdentifier,
            bindingB
        )

        try await fixture.adapter.didUpload(
            savedRecords: firstBatch.map(\.record),
            matchingGenerations: [recordName: firstGeneration]
        )
        XCTAssertEqual(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )?.generation,
            secondGeneration
        )

        let secondBatch = try await fixture.adapter.preparedRecordsToUpload(
            limit: 10,
            restrictedToEntityType: nil
        )
        XCTAssertEqual(secondBatch.map(\.generation), [secondGeneration])
        try await fixture.adapter.didUpload(
            savedRecords: secondBatch.map(\.record),
            matchingGenerations: [recordName: secondGeneration]
        )
        XCTAssertNil(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        ))
        let acknowledgedTracking = try XCTUnwrap(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )
        )
        XCTAssertNil(acknowledgedTracking.pendingGeneration)
        XCTAssertNil(
            acknowledgedTracking
                .pendingReplicaBindingGenerationIdentifier
        )
    }

    @BigSyncBackgroundActor
    func testCombinedMutationJournalIdentityIsSampledOncePerMutation()
    async throws {
        let bindingA = String(repeating: "a", count: 64)
        let bindingB = String(repeating: "b", count: 64)
        let identities = MutationJournalIdentitySequence([
            BigSyncMutationJournalIdentity(
                installationIdentifier: "installation-a",
                replicaBindingGenerationIdentifier: bindingA
            ),
            BigSyncMutationJournalIdentity(
                installationIdentifier: "installation-b",
                replicaBindingGenerationIdentifier: bindingB
            ),
        ])
        var configuration = Realm.Configuration()
        configuration.inMemoryIdentifier =
            "combined-journal-identity-\(UUID().uuidString)"
        configuration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        BigSyncMutationPolicy(excludedClassNames: []).install(
            configurations: [configuration],
            mutationJournalIdentityProvider: { identities.next() }
        )
        let realm = try await Realm(
            configuration: configuration,
            actor: BigSyncBackgroundActor.shared
        )
        let object = BigSyncTrackedObject(
            id: "combined-journal-identity",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )

        try await realm.asyncWrite {
            realm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let recordName = BigSyncTrackedObject.className()
            + ".combined-journal-identity"
        let firstMutation = try XCTUnwrap(realm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        ))
        XCTAssertEqual(identities.invocationCount, 1)
        XCTAssertEqual(
            firstMutation.replicaBindingGenerationIdentifier,
            bindingA
        )
        XCTAssertTrue(firstMutation.generation.hasPrefix(
            "installation:installation-a:binding:\(bindingA):"
        ))

        try await realm.asyncWrite {
            object.tags.append("second-mutation")
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let secondMutation = try XCTUnwrap(realm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        ))
        XCTAssertEqual(identities.invocationCount, 2)
        XCTAssertEqual(
            secondMutation.replicaBindingGenerationIdentifier,
            bindingB
        )
        XCTAssertTrue(secondMutation.generation.hasPrefix(
            "installation:installation-b:binding:\(bindingB):"
        ))
    }

    @BigSyncBackgroundActor
    func testCurrentJournalIdentityRequiresExactAutomaticMutationBindingsAndDoesNotRewriteOnRotation()
    async throws {
        let bindingA = String(repeating: "a", count: 64)
        let bindingB = String(repeating: "b", count: 64)
        let installation = "receipt-verification-installation"
        let identityA = BigSyncMutationJournalIdentity(
            installationIdentifier: installation,
            replicaBindingGenerationIdentifier: bindingA
        )
        let identityB = BigSyncMutationJournalIdentity(
            installationIdentifier: installation,
            replicaBindingGenerationIdentifier: bindingB
        )
        let currentIdentity = MutableMutationJournalIdentity(identityA)
        var configuration = Realm.Configuration()
        configuration.inMemoryIdentifier =
            "receipt-journal-verification-\(UUID().uuidString)"
        configuration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        BigSyncMutationPolicy(excludedClassNames: []).install(
            configurations: [configuration],
            mutationJournalIdentityProvider: { currentIdentity.load() }
        )
        let realm = try await Realm(
            configuration: configuration,
            actor: BigSyncBackgroundActor.shared
        )
        let first = BigSyncTrackedObject(
            id: "receipt-verification-first",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        let second = BigSyncTrackedObject(
            id: "receipt-verification-second",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )

        var verifiedIdentity: BigSyncMutationJournalIdentity?
        try realm.write {
            realm.add([first, second])
            first.refreshChangeMetadata(explicitlyModified: true)
            second.refreshChangeMetadata(explicitlyModified: true)
            verifiedIdentity = try BigSyncMutationTracking.currentJournalIdentity(
                verifyingPendingMutationsFor: [first, second],
                in: realm
            )
        }
        XCTAssertEqual(verifiedIdentity, identityA)
        let rowsBeforeRotation = Dictionary(uniqueKeysWithValues:
            realm.objects(BigSyncPendingMutation.self).map {
                ($0.recordName, ($0.generation,
                    $0.replicaBindingGenerationIdentifier))
            }
        )
        XCTAssertEqual(rowsBeforeRotation.count, 2)
        XCTAssertTrue(rowsBeforeRotation.values.allSatisfy {
            $0.1 == bindingA
        })

        currentIdentity.store(identityB)
        var rotatedVerification: BigSyncMutationJournalIdentity?
        try realm.write {
            rotatedVerification = try BigSyncMutationTracking
                .currentJournalIdentity(
                    verifyingPendingMutationsFor: [first, second],
                    in: realm
                )
        }
        XCTAssertNil(rotatedVerification)
        let rowsAfterRotation = Dictionary(uniqueKeysWithValues:
            realm.objects(BigSyncPendingMutation.self).map {
                ($0.recordName, ($0.generation,
                    $0.replicaBindingGenerationIdentifier))
            }
        )
        XCTAssertEqual(rowsAfterRotation.count, rowsBeforeRotation.count)
        for (recordName, before) in rowsBeforeRotation {
            let after = try XCTUnwrap(rowsAfterRotation[recordName])
            XCTAssertEqual(after.0, before.0)
            XCTAssertEqual(after.1, before.1)
        }
    }

    @BigSyncBackgroundActor
    func testCurrentJournalIdentityRejectsSameRecordNameFromForeignRealm()
    async throws {
        let binding = String(repeating: "c", count: 64)
        let identity = BigSyncMutationJournalIdentity(
            installationIdentifier: "realm-identity-verification",
            replicaBindingGenerationIdentifier: binding
        )
        var configuration = Realm.Configuration()
        configuration.inMemoryIdentifier = "journal-target-\(UUID().uuidString)"
        configuration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        BigSyncMutationPolicy(excludedClassNames: []).install(
            configurations: [configuration],
            mutationJournalIdentityProvider: { identity }
        )
        let realm = try await Realm(
            configuration: configuration,
            actor: BigSyncBackgroundActor.shared
        )

        var foreignConfiguration = configuration
        foreignConfiguration.inMemoryIdentifier =
            "journal-foreign-\(UUID().uuidString)"
        let foreignRealm = try await Realm(
            configuration: foreignConfiguration,
            actor: BigSyncBackgroundActor.shared
        )
        let recordName = "same-primary-key"
        let foreign = BigSyncTrackedObject(
            id: recordName,
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        try foreignRealm.write { foreignRealm.add(foreign) }

        let owned = BigSyncTrackedObject(
            id: recordName,
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        try realm.write {
            realm.add(owned)
            owned.refreshChangeMetadata(explicitlyModified: true)
            XCTAssertEqual(
                try BigSyncMutationTracking.currentJournalIdentity(
                    verifyingPendingMutationsFor: [owned], in: realm
                ),
                identity
            )
            XCTAssertNil(
                try BigSyncMutationTracking.currentJournalIdentity(
                    verifyingPendingMutationsFor: [foreign], in: realm
                )
            )
        }
    }

    @BigSyncBackgroundActor
    func testBoundUploadAcknowledgesPreparedGenerationAndForwardsNewerEdit()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let binding = String(repeating: "f", count: 64)
        BigSyncMutationPolicy(excludedClassNames: []).install(
            configurations: [fixture.targetRealm.configuration],
            mutationJournalIdentityProvider: {
                BigSyncMutationJournalIdentity(
                    installationIdentifier: "same-binding-installation",
                    replicaBindingGenerationIdentifier: binding
                )
            }
        )
        try await fixture.adapter.activateReplicaBinding(
            accountScopeIdentifier: "transport-account",
            replicaBindingGenerationIdentifier: binding
        )
        let object = BigSyncTrackedObject(
            id: "same-binding-newer-edit",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let recordName = BigSyncTrackedObject.className()
            + ".same-binding-newer-edit"
        _ = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )
        let firstBatch = try await fixture.adapter.preparedRecordsToUpload(
            limit: 1,
            restrictedToEntityType: nil
        )
        let first = try XCTUnwrap(firstBatch.first)
        let firstGeneration = try XCTUnwrap(first.generation)

        try await fixture.targetRealm.asyncWrite {
            object.tags.append("newer-edit")
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let secondGeneration = try XCTUnwrap(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        )?.generation)
        XCTAssertNotEqual(secondGeneration, firstGeneration)

        try await fixture.adapter.didUpload(
            savedRecords: [first.record],
            matchingGenerations: [recordName: firstGeneration]
        )

        XCTAssertEqual(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        )?.generation, secondGeneration)
        let tracking = try XCTUnwrap(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: recordName
        ))
        XCTAssertEqual(tracking.pendingGeneration, secondGeneration)
        XCTAssertEqual(
            tracking.pendingReplicaBindingGenerationIdentifier,
            binding
        )
        let secondBatch = try await fixture.adapter.preparedRecordsToUpload(
            limit: 1,
            restrictedToEntityType: nil
        )
        XCTAssertEqual(secondBatch.map(\.generation), [secondGeneration])
    }

    @BigSyncBackgroundActor
    func testReplicaBindingRotationFencesDeletionPreparationAndOldAck()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let bindingA = String(repeating: "1", count: 64)
        let bindingB = String(repeating: "2", count: 64)
        let policy = BigSyncMutationPolicy(excludedClassNames: [])
        policy.install(
            configurations: [fixture.targetRealm.configuration],
            mutationJournalIdentityProvider: {
                BigSyncMutationJournalIdentity(
                    installationIdentifier:
                        "deletion-binding-installation",
                    replicaBindingGenerationIdentifier: bindingA
                )
            }
        )
        try await fixture.adapter.activateReplicaBinding(
            accountScopeIdentifier: "transport-account",
            replicaBindingGenerationIdentifier: bindingA
        )

        let object = BigSyncTrackedObject(
            id: "binding-deletion",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        object.isDeleted = true
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let recordName = BigSyncTrackedObject.className()
            + ".binding-deletion"
        _ = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )
        let firstGeneration = try XCTUnwrap(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        )?.generation)
        let firstDeletions = try await fixture.adapter
            .preparedRecordDeletions(
                limit: 10,
                restrictedToEntityType: nil
            )
        XCTAssertEqual(firstDeletions.map(\.generation), [firstGeneration])

        policy.install(
            configurations: [fixture.targetRealm.configuration],
            mutationJournalIdentityProvider: {
                BigSyncMutationJournalIdentity(
                    installationIdentifier:
                        "deletion-binding-installation",
                    replicaBindingGenerationIdentifier: bindingB
                )
            }
        )
        try await fixture.adapter.activateReplicaBinding(
            accountScopeIdentifier: "transport-account",
            replicaBindingGenerationIdentifier: bindingB
        )
        let staleBindingDeletions = try await fixture.adapter
            .preparedRecordDeletions(
                limit: 10,
                restrictedToEntityType: nil
            )
        XCTAssertTrue(staleBindingDeletions.isEmpty)

        try await fixture.targetRealm.asyncWrite {
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let secondGeneration = try XCTUnwrap(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        )?.generation)
        XCTAssertNotEqual(secondGeneration, firstGeneration)
        _ = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )

        try await fixture.adapter.didDelete(
            recordIDs: firstDeletions.map(\.recordID),
            matchingGenerations: [recordName: firstGeneration]
        )
        XCTAssertEqual(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        )?.generation, secondGeneration)

        let secondDeletions = try await fixture.adapter
            .preparedRecordDeletions(
                limit: 10,
                restrictedToEntityType: nil
            )
        XCTAssertEqual(secondDeletions.map(\.generation), [secondGeneration])
        try await fixture.adapter.didDelete(
            recordIDs: secondDeletions.map(\.recordID),
            matchingGenerations: [recordName: secondGeneration]
        )
        XCTAssertNil(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        ))
        let tracking = try XCTUnwrap(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: recordName
        ))
        XCTAssertNil(tracking.pendingGeneration)
        XCTAssertNil(
            tracking.pendingReplicaBindingGenerationIdentifier
        )
    }

    @BigSyncBackgroundActor
    func testFinalOrdinaryUploadValidationRechecksUnforwardedGenerationAndTarget() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let row = BigSyncTrackedObject(id: "final-cut", createdAt: Date(), modifiedAt: Date(), explicitlyModifiedAt: nil)
        try fixture.targetRealm.write {
            fixture.targetRealm.add(row)
            row.refreshChangeMetadata(explicitlyModified: true)
        }
        try await fixture.adapter.didFinishImport()
        let prepared = try await fixture.adapter.preparedRecordsToUpload(limit: 1, restrictedToEntityType: nil)
        XCTAssertEqual(prepared.count, 1)
        XCTAssertNoThrow(try fixture.adapter.validateCurrentUploadTargets(prepared))
        fixture.targetRealm.beginWrite()
        row.isDeleted = true
        row.refreshChangeMetadata(explicitlyModified: true)
        XCTAssertNoThrow(try fixture.adapter.validateCurrentUploadTargets(prepared))
        fixture.targetRealm.cancelWrite()
        try fixture.targetRealm.write {
            row.tags.append("newer")
            row.refreshChangeMetadata(explicitlyModified: true)
        }
        XCTAssertThrowsError(try fixture.adapter.validateCurrentUploadTargets(prepared))
        try await fixture.adapter.didFinishImport()
        let current = try await fixture.adapter.preparedRecordsToUpload(limit: 1, restrictedToEntityType: nil)
        XCTAssertEqual(current.count, 1)
        XCTAssertNoThrow(try fixture.adapter.validateCurrentUploadTargets(current))
        try fixture.targetRealm.write {
            row.isDeleted = true
            row.refreshChangeMetadata(explicitlyModified: true)
        }
        XCTAssertThrowsError(try fixture.adapter.validateCurrentUploadTargets(current))
        try await fixture.adapter.didFinishImport()
        let deletions = try await fixture.adapter.preparedRecordDeletions(limit: 1, restrictedToEntityType: nil)
        XCTAssertEqual(deletions.first?.recordID, current.first?.record.recordID)
    }

    @BigSyncBackgroundActor
    func testSameBindingForeignPriorityCannotStarveEligibleWork() async throws {
        let type = BigSyncTrackedObject.className()
        let f = try await makeRealmAdapterFixture(
            accountScopePropertyByClassName: [type: "cloudKitAccountScopeIdentifier"],
            priorityEntityTypeNames: [type])
        try await f.adapter.activateAccountScope("account-a")
        let current = BigSyncIntegerKeyedObject()
        current.id = 42
        let stale = BigSyncTrackedObject(id: "foreign", createdAt: Date(), modifiedAt: Date(), explicitlyModifiedAt: nil)
        stale.cloudKitAccountScopeIdentifier = "account-b"
        try f.targetRealm.write {
            f.targetRealm.add(stale)
            f.targetRealm.add(current)
            current.refreshChangeMetadata(explicitlyModified: true)
        }
        try await f.adapter.didFinishImport()
        let row = SyncedEntity(entityType: type, identifier: type + ".foreign", state: SyncedEntityState.changed.rawValue)
        row.setPendingMutation(generation: "foreign", replicaBindingGenerationIdentifier: nil)
        try f.persistenceRealm.write { f.persistenceRealm.add(row) }
        let records = try await f.adapter.preparedRecordsToUpload(limit: 1, restrictedToEntityType: nil)
        XCTAssertEqual(records.map(\.record.recordType), [BigSyncIntegerKeyedObject.className()])
    }

    @BigSyncBackgroundActor
    func testCleanupPagesDoNotSkipRowsAndRetainUnrelatedIntent() async throws {
        let f = try await makeRealmAdapterFixture()
        let type = BigSyncTrackedObject.className()
        try f.persistenceRealm.write {
            for index in 0...520 {
                let row = SyncedEntity(entityType: type, identifier: type + ".\(index)",
                    state: (index == 520 ? SyncedEntityState.synced : .deletedRemotely).rawValue)
                f.persistenceRealm.add(row)
                let relationship = PendingRelationship()
                relationship.forSyncedEntity = row
                relationship.relationshipName = "link"
                f.persistenceRealm.add(relationship)
            }
        }
        try await f.adapter.cleanUp()
        XCTAssertEqual(f.persistenceRealm.objects(SyncedEntity.self).count, 1)
        let pending = f.persistenceRealm.objects(PendingRelationship.self)
        XCTAssertEqual(pending.count, 1)
        XCTAssertEqual(pending.first?.forSyncedEntity?.identifier, type + ".520")
    }

    @BigSyncBackgroundActor
    func testAbsentAndRepeatedDeletionsDoNotReportNewData() async throws {
        let f = try await makeRealmAdapterFixture()
        let type = BigSyncTrackedObject.className()
        let absent = makeRecord(type: type, id: "absent", zoneID: f.adapter.recordZoneID)
        let missing = try await f.adapter.deleteRecords(with: [absent.recordID])
        XCTAssertFalse(InboundProcessingOutcomes(deletionResults: missing).appliedModelChanges)
        let row = BigSyncTrackedObject(id: "present", createdAt: Date(), modifiedAt: Date(), explicitlyModifiedAt: nil)
        try f.targetRealm.write { f.targetRealm.add(row) }
        let id = makeRecord(type: type, id: row.id, zoneID: f.adapter.recordZoneID).recordID
        let first = try await f.adapter.deleteRecords(with: [id])
        XCTAssertTrue(InboundProcessingOutcomes(deletionResults: first).appliedModelChanges)
        let replay = try await f.adapter.deleteRecords(with: [id])
        XCTAssertFalse(InboundProcessingOutcomes(deletionResults: replay).appliedModelChanges)
        f.targetRealm.refresh()
        XCTAssertTrue(row.isDeleted)
    }

    func testPushResultDistinguishesServerEventsFromModelApplication() {
        let id = CKRecord.ID(recordName: "Test.row")
        let event = InboundEventIdentity(ordinal: 0, entityType: "Test", recordID: id)
        var outcomes = InboundProcessingOutcomes()
        for disposition in [InboundLiveDisposition.unchanged, .preservedImmutable, .ignoredExplicitAuthority,
                            .preservedPendingLocal(generation: "g"), .validatedAuthoritativeOwnUpload,
                            .quarantined(lineageID: "q")] {
            outcomes.liveResults.append(.init(event: event, disposition: disposition))
        }
        outcomes.deletionResults.append(.init(event: event, disposition: .alreadyDeleted))
        XCTAssertFalse(outcomes.appliedModelChanges)
        outcomes.liveResults.append(.init(event: event, disposition: .applied))
        XCTAssertTrue(outcomes.appliedModelChanges)
        outcomes.liveResults = []
        outcomes.deletionResults.append(.init(event: event, disposition: .appliedTombstone))
        XCTAssertTrue(outcomes.appliedModelChanges)
    }

    @BigSyncBackgroundActor
    func testAssetDirectoryCreationCanRecoverOnSameManager() async throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        let owner = RealmAdapterFixtureOwner(testCase: self)
        owner.ownDirectory(root)
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
        let collision = root.appendingPathComponent("assets")
        try Data([0]).write(to: collision)
        let manager = PersistentAssetManager(identifier: "assets", rootDirectoryURL: root)
        XCTAssertThrowsError(try manager.store(data: Data([1]), forRecordID: "row", propertyName: "data"))
        try FileManager.default.moveItem(at: collision, to: root.appendingPathComponent("previous"))
        let url = try manager.store(data: Data([1]), forRecordID: "row", propertyName: "data")
        XCTAssertEqual(try Data(contentsOf: url), Data([1]))
    }

    @BigSyncBackgroundActor
    func testStalePriorityBindingDoesNotStarveCurrentUnprioritizedWork()
    async throws {
        let priorityType = BigSyncTrackedObject.className()
        let fixture = try await makeRealmAdapterFixture(
            priorityEntityTypeNames: [priorityType]
        )
        let activeBinding = String(repeating: "c", count: 64)
        BigSyncMutationPolicy(excludedClassNames: []).install(
            configurations: [fixture.targetRealm.configuration],
            mutationJournalIdentityProvider: {
                BigSyncMutationJournalIdentity(
                    installationIdentifier: "priority-binding-installation",
                    replicaBindingGenerationIdentifier: activeBinding
                )
            }
        )
        try await fixture.adapter.activateReplicaBinding(
            accountScopeIdentifier: "transport-account",
            replicaBindingGenerationIdentifier: activeBinding
        )

        let current = BigSyncSemanticallyValidatedObject()
        current.id = "current-unprioritized"
        current.semanticValue = "valid"
        current.immutableNonce = "nonce"
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(current)
            current.refreshChangeMetadata(explicitlyModified: true)
        }
        _ = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )

        let stale = SyncedEntity(
            entityType: priorityType,
            identifier: priorityType + ".stale-priority",
            state: SyncedEntityState.new.rawValue
        )
        stale.setPendingMutation(
            generation: "stale-generation",
            replicaBindingGenerationIdentifier:
                String(repeating: "d", count: 64)
        )
        try await fixture.persistenceRealm.asyncWrite {
            fixture.persistenceRealm.add(stale)
        }
        fixture.adapter.updateHasChanges(realm: fixture.persistenceRealm)

        XCTAssertEqual(fixture.adapter.hasChangesCount, 1)
        let prepared = try await fixture.adapter.preparedRecordsToUpload(
            limit: 10,
            restrictedToEntityType: nil
        )
        XCTAssertEqual(
            prepared.map(\.record.recordID.recordName),
            [
                BigSyncSemanticallyValidatedObject.className()
                    + ".current-unprioritized",
            ]
        )
    }

    @BigSyncBackgroundActor
    func testUnattributedMutationIsRejectedWhenReplicaBindingIsActive()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let activeBinding = String(repeating: "e", count: 64)
        try await fixture.adapter.activateReplicaBinding(
            accountScopeIdentifier: "transport-account",
            replicaBindingGenerationIdentifier: activeBinding
        )
        let object = BigSyncTrackedObject(
            id: "unattributed",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let recordName = BigSyncTrackedObject.className()
            + ".unattributed"
        XCTAssertNil(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        )?.replicaBindingGenerationIdentifier)
        _ = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )
        let uploads = try await fixture.adapter
            .preparedRecordsToUpload(
                limit: 10,
                restrictedToEntityType: nil
            )
        XCTAssertTrue(uploads.isEmpty)
        XCTAssertFalse(
            try fixture.adapter.hasPendingChangesAtTerminalBoundary()
        )
        XCTAssertNotNil(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        ))
    }

    @BigSyncBackgroundActor
    func testPendingPortGenerationOwnsSubsequentLocalMutations()
    async throws {
        let store = DictionaryKeyValueStore()
        let key = "pending-port-local-mutations"
        let installation = "pending-port-installation"
        let initial = try BigSyncReplicaBindingStateStore.prepare(
            store: store,
            key: key,
            installationIdentifier: installation
        )
        _ = try BigSyncReplicaBindingStateStore.bindInitialAccount(
            "account-a",
            store: store,
            key: key
        )
        var configuration = Realm.Configuration()
        configuration.inMemoryIdentifier =
            "pending-port-local-mutations-\(UUID().uuidString)"
        configuration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        BigSyncMutationPolicy(excludedClassNames: []).install(
            configurations: [configuration],
            mutationJournalIdentityProvider: {
                guard let binding = try? BigSyncReplicaBindingStateStore.load(
                    store: store,
                    key: key
                ) else { return nil }
                return BigSyncMutationJournalIdentity(
                    installationIdentifier: installation,
                    replicaBindingGenerationIdentifier:
                        binding.mutationGenerationIdentifier
                )
            }
        )
        let realm = try await Realm(
            configuration: configuration,
            actor: BigSyncBackgroundActor.shared
        )
        let object = BigSyncTrackedObject(
            id: "pending-port-local-mutations",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        try await realm.asyncWrite {
            realm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let recordName = BigSyncTrackedObject.className()
            + ".pending-port-local-mutations"
        let prePortGeneration = try XCTUnwrap(realm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        ))
        let prePortGenerationID = prePortGeneration.generation
        XCTAssertEqual(
            prePortGeneration.replicaBindingGenerationIdentifier,
            initial.activeGenerationIdentifier
        )

        let port = try BigSyncReplicaBindingStateStore.requirePort(
            sourceAccountScopeIdentifier: "account-a",
            destinationAccountScopeIdentifier: "account-b",
            store: store,
            key: key
        )
        try await realm.asyncWrite {
            object.tags.append("written-while-port-is-pending")
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let pendingPortGeneration = try XCTUnwrap(realm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        ))

        XCTAssertNotEqual(
            pendingPortGeneration.generation,
            prePortGenerationID
        )
        XCTAssertEqual(
            pendingPortGeneration.replicaBindingGenerationIdentifier,
            port.bindingGenerationIdentifier
        )
        XCTAssertTrue(pendingPortGeneration.generation.contains(
            ":binding:\(port.bindingGenerationIdentifier):"
        ))
    }

    func testPendingPortRejectsSemanticallyAlteredBindingGeneration()
    throws {
        let store = DictionaryKeyValueStore()
        let key = "pending-port-corrupt-generation"
        _ = try BigSyncReplicaBindingStateStore.prepare(
            store: store,
            key: key,
            installationIdentifier: "pending-port-installation"
        )
        _ = try BigSyncReplicaBindingStateStore.bindInitialAccount(
            "account-a",
            store: store,
            key: key
        )
        _ = try BigSyncReplicaBindingStateStore.requirePort(
            sourceAccountScopeIdentifier: "account-a",
            destinationAccountScopeIdentifier: "account-b",
            store: store,
            key: key
        )

        var persisted = try XCTUnwrap(
            store.object(forKey: key) as? [String: Any]
        )
        persisted["pendingBindingGenerationIdentifier"] =
            String(repeating: "0", count: 64)
        store.set(value: persisted, forKey: key)

        XCTAssertThrowsError(
            try BigSyncReplicaBindingStateStore.load(
                store: store,
                key: key
            )
        ) { error in
            XCTAssertEqual(
                error as? BigSyncReplicaBindingError,
                .corrupt
            )
        }
    }

    @BigSyncBackgroundActor
    func testRestoreRotatesReplicaBindingAndNewMutationUsesIt()
    async throws {
        let store = DictionaryKeyValueStore()
        let key = "replica-binding-restore"
        let first = try BigSyncReplicaBindingStateStore.prepare(
            store: store,
            key: key,
            installationIdentifier: "installation-before-restore"
        )
        _ = try BigSyncReplicaBindingStateStore.bindInitialAccount(
            "account-before-restore",
            store: store,
            key: key
        )
        let restored = try BigSyncReplicaBindingStateStore.prepare(
            store: store,
            key: key,
            installationIdentifier: "installation-after-restore"
        )
        XCTAssertNotEqual(
            restored.activeGenerationIdentifier,
            first.activeGenerationIdentifier
        )
        XCTAssertNil(restored.activeAccountScopeIdentifier)
        XCTAssertEqual(
            restored.restoredDatasetOwnerAccountScopeIdentifier,
            "account-before-restore"
        )
        XCTAssertNil(restored.pendingPort)

        var configuration = Realm.Configuration()
        configuration.inMemoryIdentifier =
            "restored-binding-journal-\(UUID().uuidString)"
        configuration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        BigSyncMutationPolicy(excludedClassNames: []).install(
            configurations: [configuration],
            mutationJournalIdentityProvider: {
                BigSyncMutationJournalIdentity(
                    installationIdentifier: "installation-after-restore",
                    replicaBindingGenerationIdentifier:
                        restored.activeGenerationIdentifier
                )
            }
        )
        let realm = try await Realm(
            configuration: configuration,
            actor: BigSyncBackgroundActor.shared
        )
        let object = BigSyncTrackedObject(
            id: "post-restore-mutation",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        try await realm.asyncWrite {
            realm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let mutation = try XCTUnwrap(realm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: BigSyncTrackedObject.className()
                + ".post-restore-mutation"
        ))
        XCTAssertEqual(
            mutation.replicaBindingGenerationIdentifier,
            restored.activeGenerationIdentifier
        )
    }

    @BigSyncBackgroundActor
    func testScopedUploadRequiresJournalEntityTypeToMatchPreparedRecord() async throws {
        let entityType = BigSyncTrackedObject.className()
        let fixture = try await makeRealmAdapterFixture(
            accountScopePropertyByClassName: [entityType: "cloudKitAccountScopeIdentifier"]
        )
        try await fixture.adapter.activateAccountScope("account-a")
        let object = BigSyncTrackedObject(
            id: "scoped-upload",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        object.cloudKitAccountScopeIdentifier = "account-a"
        try fixture.targetRealm.write {
            fixture.targetRealm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        _ = try await fixture.adapter._test_forwardPendingMutations(in: fixture.targetRealm)
        let recordName = entityType + "." + object.id
        let tracked = try XCTUnwrap(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self, forPrimaryKey: recordName
        ))
        let pending = try XCTUnwrap(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: recordName
        ))
        XCTAssertEqual(tracked.pendingGeneration, pending.generation)

        let healthy = try await fixture.adapter.prepareUploadBatch(limit: 1)
        XCTAssertEqual(healthy.records.map(\.recordID.recordName), [recordName])

        try fixture.targetRealm.write {
            pending.entityType = "UnknownUnscopedEntity"
            pending.accountScopeIdentifier = "account-b"
        }
        let rejected = try await fixture.adapter.prepareUploadBatch(limit: 1)
        XCTAssertTrue(rejected.records.isEmpty)
        XCTAssertEqual(tracked.pendingGeneration, pending.generation)
    }

    @BigSyncBackgroundActor
    func testInboundRecordWithForeignAccountScopeIsRejected()
    async throws {
        let fixture = try await makeRealmAdapterFixture(
            accountScopePropertyByClassName: [
                BigSyncTrackedObject.className():
                    "cloudKitAccountScopeIdentifier",
            ]
        )
        try await fixture.adapter.activateAccountScope("account-a")
        let recordName = BigSyncTrackedObject.className()
            + ".foreign-inbound"
        let record = CKRecord(
            recordType: BigSyncTrackedObject.className(),
            recordID: CKRecord.ID(
                recordName: recordName,
                zoneID: fixture.adapter.recordZoneID
            )
        )
        record["cloudKitAccountScopeIdentifier"] =
            "account-b" as CKRecordValue

        do {
            _ = try await fixture.adapter.saveChanges(
                in: [record],
                forceSave: false
            )
            XCTFail("Expected foreign account scope to be rejected")
        } catch let error as RealmSwiftAdapterError {
            guard case let .accountScopeMismatch(
                entityType,
                expected,
                actual
            ) = error else {
                XCTFail("Unexpected adapter error: \(error)")
                return
            }
            XCTAssertEqual(entityType, BigSyncTrackedObject.className())
            XCTAssertEqual(expected, "account-a")
            XCTAssertEqual(actual, "account-b")
        }

        XCTAssertNil(fixture.targetRealm.object(
            ofType: BigSyncTrackedObject.self,
            forPrimaryKey: "foreign-inbound"
        ))
        XCTAssertNil(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: recordName
        ))
    }

    @BigSyncBackgroundActor
    func testSyncHealthPersistsAcrossSynchronizerRecreation() async throws {
        let identifier = "sync-health-\(UUID().uuidString)"
        let fileURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("\(identifier).plist")
        let first = makeSynchronizer(
            keyValueStore: FileKeyValueStore(fileURL: fileURL),
            identifier: identifier,
            accountIdentifierProvider: { "health-account" }
        )
        let successAt = Date(timeIntervalSinceReferenceDate: 123_456)
        first.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
        try first._test_recordSyncHealth(
            .succeeded,
            accountIdentifier: "health-account",
            now: successAt
        )

        let reopened = CloudKitSynchronizer(
            identifier: identifier,
            containerIdentifier: "iCloud.test",
            database: FakeCloudKitDatabase(),
            recordZoneID: first.recordZoneID,
            keyValueStore: FileKeyValueStore(fileURL: fileURL),
            accountIdentifierProvider: { "health-account" },
            logger: Logger(label: "BigSyncKitTests")
        )
        let snapshot = try await reopened.syncHealthSnapshot()
        XCTAssertEqual(snapshot?.category, .succeeded)
        XCTAssertEqual(snapshot?.lastSuccessAt, successAt)
        XCTAssertNil(snapshot?.lastFailureAt)
    }

    @BigSyncBackgroundActor
    func testSyncHealthDoesNotCrossAccountScopes() async throws {
        let store = DictionaryKeyValueStore()
        let identifier = "sync-health-\(UUID().uuidString)"
        let synchronizer = makeSynchronizer(
            keyValueStore: store,
            identifier: identifier,
            accountIdentifierProvider: { "first-account" }
        )
        synchronizer.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
        try synchronizer._test_recordSyncHealth(
            .failed,
            accountIdentifier: "first-account",
            now: Date(timeIntervalSinceReferenceDate: 100)
        )
        let differentAccount = makeSynchronizer(
            keyValueStore: store,
            identifier: identifier,
            accountIdentifierProvider: { "second-account" }
        )
        let snapshot = try await differentAccount.syncHealthSnapshot()
        XCTAssertNil(snapshot)
    }

    @BigSyncBackgroundActor
    func testSyncHealthMapsTerminalCategoriesAndPreservesRetryDate() async throws {
        let synchronizer = makeSynchronizer()
        XCTAssertEqual(
            synchronizer.syncHealthCategory(for: CloudKitSynchronizer.SyncError.notAuthenticated),
            .notAuthenticated
        )
        XCTAssertEqual(
            synchronizer.syncHealthCategory(for: CloudKitSynchronizer.SyncError.higherModelVersionFound),
            .higherModelVersion
        )
        XCTAssertEqual(
            synchronizer.syncHealthCategory(
                for: ChangeFeedMigrationError.establishedZoneUnavailable(
                    CKRecordZone.ID(zoneName: "health-terminal"),
                    .unknown
                )
            ),
            .terminalZoneUnavailable
        )
        XCTAssertEqual(
            synchronizer.syncHealthCategory(for: TestSynchronizationError.initialSetupFailed),
            .failed
        )
        XCTAssertEqual(
            synchronizer.syncHealthCategory(for: CancellationError()),
            .idle
        )

        let retryNotBefore = Date(timeIntervalSinceReferenceDate: 456_789)
        synchronizer.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
        try synchronizer._test_recordSyncHealth(
            .transientRetry,
            accountIdentifier: "test-account",
            retryNotBefore: retryNotBefore,
            now: Date(timeIntervalSinceReferenceDate: 456_700)
        )
        let snapshot = try await synchronizer.syncHealthSnapshot()
        XCTAssertEqual(snapshot?.retryNotBefore, retryNotBefore)
    }
    func testFileKeyValueStorePersistsPropertyListValuesAndRemovals() throws {
        let fileURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
            .appendingPathComponent("state.plist")
        let firstStore = FileKeyValueStore(fileURL: fileURL)
        firstStore.set(value: "value", forKey: "string")
        firstStore.set(value: Data([1, 2, 3]), forKey: "data")
        firstStore.set(value: ["key": "value"], forKey: "dictionary")
        firstStore.set(boolValue: true, forKey: "flag")
        XCTAssertTrue(firstStore.synchronize())

        let reopenedStore = FileKeyValueStore(fileURL: fileURL)
        XCTAssertEqual(reopenedStore.object(forKey: "string") as? String, "value")
        XCTAssertEqual(reopenedStore.object(forKey: "data") as? Data, Data([1, 2, 3]))
        XCTAssertEqual(
            reopenedStore.object(forKey: "dictionary") as? [String: String],
            ["key": "value"]
        )
        XCTAssertTrue(reopenedStore.bool(forKey: "flag"))

        reopenedStore.removeObject(forKey: "string")
        XCTAssertNil(FileKeyValueStore(fileURL: fileURL).object(forKey: "string"))
    }

    func testFileKeyValueStoreDoesNotShareStateAcrossFileURLs() {
        let rootURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
        let firstStore = FileKeyValueStore(
            fileURL: rootURL.appendingPathComponent("first.plist")
        )
        let secondStore = FileKeyValueStore(
            fileURL: rootURL.appendingPathComponent("second.plist")
        )

        firstStore.set(value: "first", forKey: "client")

        XCTAssertEqual(firstStore.object(forKey: "client") as? String, "first")
        XCTAssertNil(secondStore.object(forKey: "client"))
    }

    func testFileKeyValueStoreCanPersistWithoutAtomicReplacement() {
        let fileURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
            .appendingPathComponent("state.plist")
        let firstStore = FileKeyValueStore(
            fileURL: fileURL,
            writesAtomically: false
        )
        firstStore.set(value: "value", forKey: "key")

        XCTAssertFalse(firstStore.writesAtomically)
        XCTAssertEqual(
            FileKeyValueStore(fileURL: fileURL).object(forKey: "key") as? String,
            "value"
        )
    }

    func testInterruptedDurableOperationRetriesWrappedPOSIXError() throws {
        var attempts = 0
        let value: String = try bigSyncRetryingInterruptedOperation {
            attempts += 1
            if attempts < 3 {
                throw NSError(
                    domain: NSCocoaErrorDomain,
                    code: CocoaError.fileWriteUnknown.rawValue,
                    userInfo: [
                        NSUnderlyingErrorKey: NSError(
                            domain: NSPOSIXErrorDomain,
                            code: Int(EINTR)
                        )
                    ]
                )
            }
            return "durable"
        }

        XCTAssertEqual(value, "durable")
        XCTAssertEqual(attempts, 3)
    }

    func testInterruptedDurableOperationDoesNotRetryOtherFailures() {
        var attempts = 0
        XCTAssertThrowsError(
            try bigSyncRetryingInterruptedOperation {
                attempts += 1
                throw POSIXError(.EIO)
            }
        )
        XCTAssertEqual(attempts, 1)
    }

    func testFileKeyValueStoreReloadsPeerWritesAndMergesIndependentMutations() {
        let fileURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
            .appendingPathComponent("state.plist")
        let firstStore = FileKeyValueStore(fileURL: fileURL)
        let secondStore = FileKeyValueStore(fileURL: fileURL)

        firstStore.set(value: "first", forKey: "first")
        XCTAssertEqual(secondStore.object(forKey: "first") as? String, "first")

        secondStore.set(value: "second", forKey: "second")
        XCTAssertEqual(firstStore.object(forKey: "second") as? String, "second")

        DispatchQueue.concurrentPerform(iterations: 32) { index in
            let store = index.isMultiple(of: 2) ? firstStore : secondStore
            store.set(value: index, forKey: "concurrent-\(index)")
        }
        let reopenedStore = FileKeyValueStore(fileURL: fileURL)
        XCTAssertEqual(reopenedStore.object(forKey: "first") as? String, "first")
        XCTAssertEqual(reopenedStore.object(forKey: "second") as? String, "second")
        for index in 0..<32 {
            XCTAssertEqual(
                reopenedStore.object(forKey: "concurrent-\(index)") as? Int,
                index
            )
        }
    }

    func testFileKeyValueStoreRejoinsLockDomainAfterExternalReplacement()
    throws {
        let rootURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
        let fileURL = rootURL.appendingPathComponent("state.plist")
        let firstStore = FileKeyValueStore(fileURL: fileURL)
        let secondStore = FileKeyValueStore(fileURL: fileURL)
        firstStore.set(value: "initial", forKey: "initial")

        let lockURL = fileURL.appendingPathExtension("lock")
        let displacedLockURL = rootURL.appendingPathComponent(
            "displaced-state.plist.lock"
        )
        try FileManager.default.moveItem(
            at: lockURL,
            to: displacedLockURL
        )
        try Data().write(to: lockURL)

        // Both live stores still hold the displaced inode. Each must detect
        // the path replacement after flock, reopen the current lock file, and
        // preserve the peer's independent mutation.
        firstStore.set(value: "first", forKey: "first")
        secondStore.set(value: "second", forKey: "second")

        let reopenedStore = FileKeyValueStore(fileURL: fileURL)
        XCTAssertEqual(
            reopenedStore.object(forKey: "initial") as? String,
            "initial"
        )
        XCTAssertEqual(
            reopenedStore.object(forKey: "first") as? String,
            "first"
        )
        XCTAssertEqual(
            reopenedStore.object(forKey: "second") as? String,
            "second"
        )
    }

    func testFileKeyValueStoreFailsClosedForMalformedExistingPlist() throws {
        let fileURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
            .appendingPathComponent("state.plist")
        try FileManager.default.createDirectory(
            at: fileURL.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )
        try Data("not a property list".utf8).write(to: fileURL)

        let store = FileKeyValueStore(fileURL: fileURL)
        XCTAssertNotNil(store.object(forKey: "missing"))
        XCTAssertFalse(store.synchronize())
        XCTAssertNotNil(store.lastPersistenceError)

        store.set(value: "must not overwrite corrupt state", forKey: "new")
        XCTAssertEqual(try Data(contentsOf: fileURL), Data("not a property list".utf8))
        XCTAssertFalse(store.synchronize())
    }

    func testFileKeyValueStoreRecoversAfterMalformedPlistIsRepairedExternally() throws {
        let fileURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
            .appendingPathComponent("state.plist")
        try FileManager.default.createDirectory(
            at: fileURL.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )
        try Data("not a property list".utf8).write(to: fileURL)
        let store = FileKeyValueStore(fileURL: fileURL)
        XCTAssertFalse(store.synchronize())

        let repaired = try PropertyListSerialization.data(
            fromPropertyList: ["key": "value"],
            format: .binary,
            options: 0
        )
        try repaired.write(to: fileURL, options: .atomic)

        XCTAssertTrue(store.synchronize())
        XCTAssertNil(store.lastPersistenceError)
        XCTAssertEqual(store.object(forKey: "key") as? String, "value")
    }

    func testFileKeyValueStoreSurfacesWriteFailureInsteadOfOnlyAsserting() throws {
        let parentFile = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
        try Data().write(to: parentFile)
        let store = FileKeyValueStore(
            fileURL: parentFile.appendingPathComponent("state.plist")
        )

        store.set(value: "value", forKey: "key")

        XCTAssertFalse(store.synchronize())
        XCTAssertNotNil(store.lastPersistenceError)
    }

    func testFileKeyValueStorePrepareForUseProvesMissingNamespaceWritable() throws {
        let fileURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
            .appendingPathComponent("state.plist")
        let store = FileKeyValueStore(fileURL: fileURL)

        try store.prepareForUse()

        XCTAssertTrue(FileManager.default.fileExists(atPath: fileURL.path))
        XCTAssertNoThrow(try store.validateDurability())
        XCTAssertNotNil(
            try PropertyListSerialization.propertyList(
                from: Data(contentsOf: fileURL),
                options: [],
                format: nil
            ) as? [String: Any]
        )
    }

    func testFileKeyValueStorePrepareForUseCannotEraseFailedMutation() throws {
        let fileURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
            .appendingPathComponent("state.plist")
        let initial = FileKeyValueStore(fileURL: fileURL)
        try initial.setDurably(value: "old", forKey: "value")
        let store = FileKeyValueStore(
            fileURL: fileURL,
            beforeAtomicReplace: {
                throw NSError(domain: "BigSyncKitTests.AtomicReplace", code: 9)
            }
        )
        XCTAssertThrowsError(
            try store.setDurably(value: "new", forKey: "value")
        )

        XCTAssertThrowsError(try store.prepareForUse())
        XCTAssertThrowsError(try store.validateDurability())
        XCTAssertEqual(
            try FileKeyValueStore(fileURL: fileURL)
                .durableObject(forKey: "value") as? String,
            "old"
        )
    }

    func testFileKeyValueStoreAtomicFailurePreservesOldSnapshotAndCleansTemporaryFile()
    throws {
        let rootURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
        let fileURL = rootURL.appendingPathComponent("state.plist")
        let initialStore = FileKeyValueStore(fileURL: fileURL)
        try initialStore.setDurably(value: "old", forKey: "value")
        let expectedFailure = NSError(
            domain: "BigSyncKitTests.AtomicReplace",
            code: 1
        )
        let failingStore = FileKeyValueStore(
            fileURL: fileURL,
            beforeAtomicReplace: { throw expectedFailure }
        )

        XCTAssertThrowsError(
            try failingStore.setDurably(value: "new", forKey: "value")
        )
        XCTAssertEqual(
            try FileKeyValueStore(fileURL: fileURL)
                .durableObject(forKey: "value") as? String,
            "old"
        )
        XCTAssertFalse(failingStore.synchronize())
        XCTAssertFalse(
            try FileManager.default.contentsOfDirectory(atPath: rootURL.path)
                .contains { $0.hasPrefix(".state.plist.") && $0.hasSuffix(".tmp") }
        )
    }

    func testFileKeyValueStoreExternalRepairDoesNotMaskFailedMutation() throws {
        let fileURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
            .appendingPathComponent("state.plist")
        let store = FileKeyValueStore(
            fileURL: fileURL,
            beforeAtomicReplace: {
                throw NSError(domain: "BigSyncKitTests.AtomicReplace", code: 2)
            }
        )
        XCTAssertThrowsError(
            try store.setDurably(value: "uncommitted", forKey: "value")
        )
        let repairedData = try PropertyListSerialization.data(
            fromPropertyList: ["value": "external-repair"],
            format: .binary,
            options: 0
        )
        try FileManager.default.createDirectory(
            at: fileURL.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )
        try repairedData.write(to: fileURL, options: .atomic)

        XCTAssertEqual(store.object(forKey: "value") as? String, "external-repair")
        XCTAssertFalse(store.synchronize())
        XCTAssertThrowsError(try store.validateDurability())
    }

    func testCanonicalDurableNamespaceDrivesTrackingAndFileStatePaths() {
        let zoneID = CKRecordZone.ID(
            zoneName: "canonical-zone",
            ownerName: CKCurrentUserDefaultName
        )
        let namespace = CloudKitSynchronizer.makeDurableStateNamespace(
            identifier: "canonical-client",
            containerIdentifier: "iCloud.canonical",
            databaseScope: .private,
            recordZoneID: zoneID
        )
        let trackingPath = DefaultRealmSwiftAdapterProvider.realmPath(
            appGroup: nil,
            zoneID: zoneID,
            persistenceNamespace: namespace
        )
        let expectedTrackingDigest = SHA256.hash(data: Data(namespace.utf8))
            .map { String(format: "%02x", $0) }
            .joined()
        let applicationSupportURL = URL(fileURLWithPath: "/ApplicationSupport")
        let stateDirectory = CloudKitSynchronizer
            .productionLocalStateDirectoryURL(
                applicationSupportURL: applicationSupportURL,
                durableStateNamespace: namespace
            )

        XCTAssertTrue(trackingPath.hasSuffix(
            "/\(expectedTrackingDigest)-\(zoneID.zoneName).realm"
        ))
        XCTAssertEqual(
            stateDirectory.deletingLastPathComponent().lastPathComponent,
            "LocalState"
        )
        XCTAssertEqual(stateDirectory.lastPathComponent, namespace)
    }

    @BigSyncBackgroundActor
    func testDurableAccountCommitFailureStopsBeforeCloudKitTransport() async throws {
        let fileURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
            .appendingPathComponent("state.plist")
        try FileKeyValueStore(fileURL: fileURL).prepareForUse()
        let failingStore = FileKeyValueStore(
            fileURL: fileURL,
            beforeAtomicReplace: {
                throw NSError(domain: "BigSyncKitTests.AtomicReplace", code: 3)
            }
        )
        let database = FakeCloudKitDatabase()
        let synchronizer = makeSynchronizer(
            database: database,
            keyValueStore: failingStore
        )
        synchronizer.addModelAdapter(FakeModelAdapter(
            zoneID: synchronizer.recordZoneID,
            priorities: []
        ))

        do {
            _ = try await synchronizer.synchronize()
            XCTFail("Expected the durable account publication to fail")
        } catch {
            XCTAssertEqual(
                (error as NSError).domain,
                "BigSyncKitTests.AtomicReplace"
            )
        }

        XCTAssertEqual(database.subscriptionFetchCount, 0)
        XCTAssertEqual(database.databaseChangeFetchCount, 0)
        XCTAssertEqual(database.recordZoneChangeFetchCount, 0)
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
        XCTAssertFalse(failingStore.synchronize())
    }

    func testServerComparisonTreatsOmittedEmptyCollectionsAsEqual() {
        let adapter = makeRelationshipComparisonAdapter()
        let parent = BigSyncRelationshipParent()
        parent.id = "parent"
        parent.createdAt = Date(timeIntervalSinceReferenceDate: 1_000)
        parent.modifiedAt = Date(timeIntervalSinceReferenceDate: 2_000)
        let record = makeRelationshipParentRecord(
            parent: parent,
            zoneID: adapter.recordZoneID
        )

        XCTAssertFalse(adapter.hasChanges(record: record, object: parent))
    }

    func testRelationshipComparisonPreservesByteDistinctUnicodeKeys() {
        let adapter = makeRelationshipComparisonAdapter()
        let child = BigSyncRelationshipChild()
        child.id = "\u{00e9}"
        let parent = BigSyncRelationshipParent()
        parent.id = "unicode"
        parent.children.append(child)
        parent.relatedChildren.insert(child)
        parent.favoriteChild = child
        let prefix = BigSyncRelationshipChild.className() + "."
        let replacement = prefix + "e\u{0301}"
        for property in ["children", "relatedChildren", "favoriteChild"] {
            let record = makeRelationshipParentRecord(parent: parent, zoneID: adapter.recordZoneID,
                childRecordNames: [prefix + child.id])
            XCTAssertFalse(adapter.hasChanges(record: record, object: parent))
            if property == "favoriteChild" {
                record[property] = replacement as CKRecordValue
            } else {
                record[property] = [replacement] as CKRecordValue
            }
            XCTAssertTrue(adapter.hasChanges(record: record, object: parent), property)
        }
    }

    func testServerComparisonAcceptsRecordNameRelationships() {
        let adapter = makeRelationshipComparisonAdapter()
        let child = BigSyncRelationshipChild()
        child.id = "child"
        let parent = BigSyncRelationshipParent()
        parent.id = "parent"
        parent.createdAt = Date(timeIntervalSinceReferenceDate: 1_000)
        parent.modifiedAt = Date(timeIntervalSinceReferenceDate: 2_000)
        parent.children.append(child)
        parent.relatedChildren.insert(child)
        parent.favoriteChild = child
        let record = makeRelationshipParentRecord(
            parent: parent,
            zoneID: adapter.recordZoneID,
            childRecordNames: [BigSyncRelationshipChild.className() + ".child"]
        )

        XCTAssertFalse(adapter.hasChanges(record: record, object: parent))
        record["favoriteChild"] = BigSyncRelationshipChild.className()
            + ".different" as CKRecordValue
        XCTAssertTrue(adapter.hasChanges(record: record, object: parent))
    }

    @BigSyncBackgroundActor
    func testAdapterProviderUsesExplicitTrackingDirectory() {
        let identifier = UUID().uuidString
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKit-isolation-\(identifier)")
        var targetConfiguration = Realm.Configuration()
        targetConfiguration.inMemoryIdentifier = "target-\(identifier)"
        targetConfiguration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        let provider = DefaultRealmSwiftAdapterProvider(
            targetConfigurations: [targetConfiguration],
            excludedClassNames: [],
            zoneID: CKRecordZone.ID(zoneName: "isolated-zone"),
            persistenceNamespace: "isolated-client",
            persistenceDirectoryURL: directory,
            assetDirectoryURL: directory.appendingPathComponent("assets"),
            logger: Logger(label: "BigSyncKitTests")
        )

        realmFixtureOwner.ownDirectory(directory)
        realmFixtureOwner.own(provider.adapter)

        XCTAssertEqual(
            provider.persistenceConfiguration.fileURL?
                .deletingLastPathComponent().standardizedFileURL,
            directory.standardizedFileURL
        )
        XCTAssertEqual(
            provider.adapter.persistenceRealmConfiguration.fileURL,
            provider.persistenceConfiguration.fileURL
        )
    }

    @BigSyncBackgroundActor
    func testSynchronizationAuditAcceptsCleanImportedRecord() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let record = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: "audited",
            zoneID: fixture.adapter.recordZoneID
        )
        let date = Date(timeIntervalSinceReferenceDate: 9_000)
        record["createdAt"] = date as CKRecordValue
        record["modifiedAt"] = date as CKRecordValue
        record["explicitlyModifiedAt"] = date as CKRecordValue
        record["isDeleted"] = false as CKRecordValue
        record["initialCloudKitSyncEligible"] = true as CKRecordValue
        record["cloudKitAccountScopeIdentifier"] = "" as CKRecordValue
        record["ordinaryScalarInteger"] = NSNumber(value: Int64(0))
        record["scalarInteger"] = BigSyncStringEncodedIntegerCodec.encode(0)
            as CKRecordValue

        _ = try await fixture.adapter.saveChanges(in: [record], forceSave: true)
        let audit = try await fixture.adapter.auditSynchronizationState(
            serverRecords: [record]
        )

        XCTAssertTrue(audit.isClean, audit.issues.joined(separator: "\n"))
        XCTAssertEqual(audit.ownedServerRecordCount, 1)
        XCTAssertEqual(audit.localObjectCount, 1)
        XCTAssertEqual(audit.trackingRecordCount, 1)
    }

    @BigSyncBackgroundActor
    func testSynchronizationAuditFlagsServerRecordWithoutTracking() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let record = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: "untracked-server-record",
            zoneID: fixture.adapter.recordZoneID
        )

        let audit = try await fixture.adapter.auditSynchronizationState(
            serverRecords: [record]
        )
        let recordName = BigSyncTrackedObject.className() + ".untracked-server-record"

        XCTAssertFalse(audit.isClean)
        XCTAssertTrue(audit.issues.contains("server-record-missing-locally:\(recordName)"))
        XCTAssertTrue(audit.issues.contains("server-record-missing-tracking:\(recordName)"))
    }

    @BigSyncBackgroundActor
    func testSynchronizationAuditFlagsSurplusTrackingRecord() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let recordName = BigSyncTrackedObject.className() + ".surplus-tracking"
        try await fixture.persistenceRealm.asyncWrite {
            fixture.persistenceRealm.add(
                SyncedEntity(
                    entityType: BigSyncTrackedObject.className(),
                    identifier: recordName,
                    state: SyncedEntityState.synced.rawValue
                )
            )
        }
        let record = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: "surplus-tracking",
            zoneID: fixture.adapter.recordZoneID
        )

        let audit = try await fixture.adapter.auditSynchronizationState(
            serverRecords: [record]
        )

        XCTAssertFalse(audit.isClean)
        XCTAssertTrue(audit.issues.contains("server-record-missing-locally:\(recordName)"))
        XCTAssertTrue(audit.issues.contains("tracking-record-missing-locally:\(recordName)"))

        let trackingOnlyAudit = try await fixture.adapter
            .auditSynchronizationState(serverRecords: [])
        XCTAssertEqual(trackingOnlyAudit.trackingRecordCount, 1)
        XCTAssertTrue(
            trackingOnlyAudit.issues.contains(
                "tracking-record-missing-locally:\(recordName)"
            )
        )
        XCTAssertTrue(
            trackingOnlyAudit.issues.contains(
                "tracking-record-missing-on-server:\(recordName)"
            )
        )
    }

    @BigSyncBackgroundActor
    func testSynchronizationAuditIgnoresInactiveAccountObjectsAndJournal()
    async throws {
        let fixture = try await makeRealmAdapterFixture(
            accountScopePropertyByClassName: [
                BigSyncTrackedObject.className():
                    "cloudKitAccountScopeIdentifier",
            ]
        )
        try await fixture.adapter.activateAccountScope("account-a")
        let inactiveObject = BigSyncTrackedObject(
            id: "inactive-account",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        inactiveObject.cloudKitAccountScopeIdentifier = "account-b"
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(inactiveObject)
            inactiveObject.refreshChangeMetadata(explicitlyModified: true)
        }

        let audit = try await fixture.adapter.auditSynchronizationState(
            serverRecords: []
        )

        XCTAssertTrue(audit.isClean, audit.issues.joined(separator: "\n"))
        XCTAssertEqual(audit.localObjectCount, 0)
        XCTAssertEqual(audit.pendingMutationCount, 0)
        XCTAssertEqual(
            fixture.targetRealm.objects(BigSyncPendingMutation.self).count,
            1,
            "The audit must filter inactive work without mutating its journal"
        )
    }

    func testRefreshChangeMetadataUsesSuppliedTimestampForJournalAndMetadata() throws {
        var configuration = Realm.Configuration()
        configuration.inMemoryIdentifier = "timestamped-tracking-\(UUID().uuidString)"
        configuration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        BigSyncMutationTracking.install(
            configurations: [configuration],
            excludedClassNames: []
        )
        let realm = try Realm(configuration: configuration)
        let object = BigSyncTrackedObject(
            id: "timestamped",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        let timestamp = Date(timeIntervalSinceReferenceDate: 42_000)

        try realm.write {
            realm.add(object)
            object.refreshChangeMetadata(
                explicitlyModified: true,
                at: timestamp
            )
        }

        XCTAssertEqual(object.modifiedAt, timestamp)
        XCTAssertEqual(object.explicitlyModifiedAt, timestamp)
        XCTAssertEqual(
            realm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: BigSyncTrackedObject.className() + ".timestamped"
            )?.changedAt,
            timestamp
        )
    }

    func testEarlyMutationTrackingInstallationJournalsBeforeAdapterSetup() throws {
        var configuration = Realm.Configuration()
        configuration.inMemoryIdentifier = "early-tracking-\(UUID().uuidString)"
        configuration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        BigSyncMutationTracking.install(
            configurations: [configuration],
            excludedClassNames: []
        )
        let realm = try Realm(configuration: configuration)
        let object = BigSyncTrackedObject(
            id: "created-before-adapter",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )

        try realm.write {
            realm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }

        let recordName = BigSyncTrackedObject.className()
            + ".created-before-adapter"
        XCTAssertNotNil(
            realm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )
        )
    }

    func testCloudKitRecordNameValidationRejectsInvalidIdentifiers() throws {
        XCTAssertNoThrow(
            try RealmSwiftAdapter.validateCloudKitRecordName(
                String(repeating: "a", count: 255)
            )
        )
        XCTAssertThrowsError(
            try RealmSwiftAdapter.validateCloudKitRecordName("")
        ) {
            XCTAssertEqual($0 as? BigSyncCloudKitRecordNameError, .empty)
        }
        XCTAssertThrowsError(
            try RealmSwiftAdapter.validateCloudKitRecordName("_reserved")
        ) {
            XCTAssertEqual(
                $0 as? BigSyncCloudKitRecordNameError,
                .reservedPrefix
            )
        }
        XCTAssertThrowsError(
            try RealmSwiftAdapter.validateCloudKitRecordName("日本語")
        )
        XCTAssertThrowsError(
            try RealmSwiftAdapter.validateCloudKitRecordName(
                String(repeating: "a", count: 256)
            )
        )
    }

    @BigSyncBackgroundActor
    func testMalformedInboundRecordIdentifierFailsWithoutPublishingTrackingState() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let malformedRecordName = "WrongType.remote-object"
        let record = CKRecord(
            recordType: BigSyncTrackedObject.className(),
            recordID: CKRecord.ID(
                recordName: malformedRecordName,
                zoneID: fixture.adapter.recordZoneID
            )
        )

        do {
            _ = try await fixture.adapter.saveChanges(
                in: [record],
                forceSave: true
            )
            XCTFail("Expected the malformed record identifier to fail")
        } catch RealmSwiftAdapterError.malformedRecordIdentifier(
            let recordName,
            let entityType
        ) {
            XCTAssertEqual(recordName, malformedRecordName)
            XCTAssertEqual(entityType, BigSyncTrackedObject.className())
        }

        XCTAssertNil(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: malformedRecordName
            )
        )
        XCTAssertTrue(
            fixture.targetRealm.objects(BigSyncTrackedObject.self).isEmpty
        )
    }

    @BigSyncBackgroundActor
    func testMalformedInboundDeletionPrimaryKeyFailsWithoutPublishingTrackingState()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let entityType = BigSyncIntegerKeyedObject.className()
        let malformedRecordName = entityType + ".not-an-integer"
        let recordID = CKRecord.ID(
            recordName: malformedRecordName,
            zoneID: fixture.adapter.recordZoneID
        )

        do {
            _ = try await fixture.adapter.deleteRecords(with: [recordID])
            XCTFail("Expected the malformed deletion identifier to fail")
        } catch RealmSwiftAdapterError.malformedRecordIdentifier(
            let recordName,
            let reportedEntityType
        ) {
            XCTAssertEqual(recordName, malformedRecordName)
            XCTAssertEqual(reportedEntityType, entityType)
        }

        XCTAssertNil(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: malformedRecordName
        ))
        XCTAssertTrue(
            fixture.targetRealm.objects(BigSyncIntegerKeyedObject.self).isEmpty
        )
    }

    @BigSyncBackgroundActor
    func testExcludedRecordTypeIsNotImportedFromCloudKit() async throws {
        let identifier = UUID().uuidString
        var persistenceConfiguration = RealmSwiftAdapter
            .defaultPersistenceConfiguration()
        persistenceConfiguration.inMemoryIdentifier =
            "excluded-import-persistence-\(identifier)"
        var targetConfiguration = Realm.Configuration()
        targetConfiguration.inMemoryIdentifier =
            "excluded-import-target-\(identifier)"
        targetConfiguration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistenceConfiguration,
            targetRealmConfigurations: [targetConfiguration],
            excludedClassNames: [BigSyncTrackedObject.className()],
            recordZoneID: CKRecordZone.ID(zoneName: "excluded-import"),
            logger: Logger(label: "BigSyncKitTests"),
            startSetupTask: false
        )
        realmFixtureOwner.own(adapter)
        try await adapter.resetSyncCaches()
        let record = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: "remote",
            zoneID: adapter.recordZoneID
        )

        _ = try await adapter.saveChanges(in: [record], forceSave: true)

        let targetRealm = try XCTUnwrap(
            adapter.realmProvider?.targetReaderRealms?.first
        )
        let persistenceRealm = try XCTUnwrap(
            adapter.realmProvider?.persistenceRealm
        )
        XCTAssertTrue(targetRealm.objects(BigSyncTrackedObject.self).isEmpty)
        XCTAssertNil(
            persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: record.recordID.recordName
            )
        )
    }

    @BigSyncBackgroundActor
    func testSetupRetiresTrackingForNewlyExcludedTypeAndFailsClosed()
    async throws {
        let identifier = UUID().uuidString
        var persistenceConfiguration = RealmSwiftAdapter
            .defaultPersistenceConfiguration()
        persistenceConfiguration.inMemoryIdentifier =
            "excluded-transition-persistence-\(identifier)"
        var targetConfiguration = Realm.Configuration()
        targetConfiguration.inMemoryIdentifier =
            "excluded-transition-target-\(identifier)"
        targetConfiguration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]

        let persistenceRealm = try await Realm(
            configuration: persistenceConfiguration,
            actor: BigSyncBackgroundActor.shared
        )
        let targetRealm = try await Realm(
            configuration: targetConfiguration,
            actor: BigSyncBackgroundActor.shared
        )
        let recordName = BigSyncTrackedObject.className() + ".excluded"
        let trackedObject = BigSyncTrackedObject(
            id: "excluded",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        try await targetRealm.asyncWrite {
            targetRealm.add(trackedObject)
            targetRealm.add(
                BigSyncPendingMutation(
                    recordName: recordName,
                    entityType: BigSyncTrackedObject.className(),
                    objectIdentifier: trackedObject.id
                )
            )
        }
        try await persistenceRealm.asyncWrite {
            let staleEntities = (0..<3).map { index in
                let entity = SyncedEntity(
                    entityType: BigSyncTrackedObject.className(),
                    identifier: index == 0
                        ? recordName
                        : recordName + "-\(index)",
                    state: SyncedEntityState.changed.rawValue
                )
                entity.pendingGeneration = UUID().uuidString
                persistenceRealm.add(entity)
                return entity
            }
            let relationship = PendingRelationship()
            relationship.relationshipName = "favoriteChild"
            relationship.targetIdentifier = "unused"
            relationship.forSyncedEntity = staleEntities[0]
            persistenceRealm.add(relationship)
        }
        XCTAssertEqual(persistenceRealm.objects(SyncedEntity.self).count, 3)
        XCTAssertEqual(
            persistenceRealm.objects(PendingRelationship.self).count,
            1
        )

        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistenceConfiguration,
            targetRealmConfigurations: [targetConfiguration],
            excludedClassNames: [BigSyncTrackedObject.className()],
            recordZoneID: CKRecordZone.ID(
                zoneName: "excluded-transition"
            ),
            logger: Logger(label: "BigSyncKitTests"),
            startSetupTask: false
        )
        realmFixtureOwner.own(adapter)
        try await adapter.unsetCancellation()
        persistenceRealm.refresh()
        targetRealm.refresh()

        XCTAssertNil(
            persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )
        )
        XCTAssertTrue(persistenceRealm.objects(SyncedEntity.self).isEmpty)
        XCTAssertTrue(
            persistenceRealm.objects(PendingRelationship.self).isEmpty
        )
        XCTAssertNil(
            targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )
        )

        // Preparation also fails closed if corrupt or externally authored
        // tracking rows appear after the versioned setup reconciliation.
        try await persistenceRealm.asyncWrite {
            let upload = SyncedEntity(
                entityType: BigSyncTrackedObject.className(),
                identifier: recordName + "-upload",
                state: SyncedEntityState.changed.rawValue
            )
            upload.pendingGeneration = UUID().uuidString
            persistenceRealm.add(upload)
            let deletion = SyncedEntity(
                entityType: BigSyncTrackedObject.className(),
                identifier: recordName + "-deletion",
                state: SyncedEntityState.deletedLocally.rawValue
            )
            deletion.pendingGeneration = UUID().uuidString
            persistenceRealm.add(deletion)
        }

        let preparedUploads = try await adapter.preparedRecordsToUpload(
            limit: 100,
            restrictedToEntityType: nil
        )
        let preparedDeletions = try await adapter.preparedRecordDeletions(
            limit: 100,
            restrictedToEntityType: nil
        )
        XCTAssertTrue(preparedUploads.isEmpty)
        XCTAssertTrue(preparedDeletions.isEmpty)
        XCTAssertFalse(try adapter.hasPendingChangesAtTerminalBoundary())
    }

    @BigSyncBackgroundActor
    func testSetupRetiresRemovedTypeBeforeDeterminingInitialState()
    async throws {
        let identifier = UUID().uuidString
        var persistenceConfiguration = RealmSwiftAdapter
            .defaultPersistenceConfiguration()
        persistenceConfiguration.inMemoryIdentifier =
            "removed-transition-persistence-\(identifier)"
        var targetConfiguration = Realm.Configuration()
        targetConfiguration.inMemoryIdentifier =
            "removed-transition-target-\(identifier)"
        targetConfiguration.objectTypes = [BigSyncPendingMutation.self]

        let persistenceRealm = try await Realm(
            configuration: persistenceConfiguration,
            actor: BigSyncBackgroundActor.shared
        )
        let targetRealm = try await Realm(
            configuration: targetConfiguration,
            actor: BigSyncBackgroundActor.shared
        )
        let recordName = BigSyncTrackedObject.className() + ".removed"
        try await targetRealm.asyncWrite {
            targetRealm.add(
                BigSyncPendingMutation(
                    recordName: recordName,
                    entityType: BigSyncTrackedObject.className(),
                    objectIdentifier: "removed"
                )
            )
        }
        try await persistenceRealm.asyncWrite {
            let staleEntity = SyncedEntity(
                entityType: BigSyncTrackedObject.className(),
                identifier: recordName,
                state: SyncedEntityState.changed.rawValue
            )
            staleEntity.pendingGeneration = UUID().uuidString
            persistenceRealm.add(staleEntity)
            let relationship = PendingRelationship()
            relationship.relationshipName = "children"
            relationship.targetIdentifier = "unused"
            relationship.forSyncedEntity = staleEntity
            persistenceRealm.add(relationship)
        }
        XCTAssertEqual(persistenceRealm.objects(SyncedEntity.self).count, 1)
        XCTAssertEqual(
            persistenceRealm.objects(PendingRelationship.self).count,
            1
        )

        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistenceConfiguration,
            targetRealmConfigurations: [targetConfiguration],
            excludedClassNames: [],
            recordZoneID: CKRecordZone.ID(zoneName: "removed-transition"),
            logger: Logger(label: "BigSyncKitTests"),
            startSetupTask: false
        )
        realmFixtureOwner.own(adapter)
        let delegate = FakeModelAdapterDelegate()
        adapter.modelAdapterDelegate = delegate
        try await adapter.unsetCancellation()
        persistenceRealm.refresh()
        targetRealm.refresh()

        XCTAssertEqual(delegate.initialSetupCount, 1)
        XCTAssertTrue(persistenceRealm.objects(SyncedEntity.self).isEmpty)
        XCTAssertTrue(
            persistenceRealm.objects(PendingRelationship.self).isEmpty
        )
        XCTAssertTrue(
            targetRealm.objects(BigSyncPendingMutation.self).isEmpty
        )
        XCTAssertFalse(try adapter.hasPendingChangesAtTerminalBoundary())
    }

    func testPersistentAssetFilePrefixDoesNotExposeRecordNameAsAPath() {
        let recordName = "MediaTranscript.https://example.com/a/b?x=1"
        let prefix = PersistentAssetManager.fileNamePrefix(
            forRecordID: recordName
        )

        XCTAssertTrue(prefix.hasPrefix("record-"))
        XCTAssertFalse(prefix.contains(recordName))
        XCTAssertFalse(prefix.contains("/"))
        XCTAssertEqual(prefix.count, "record-".count + 64)
    }

    func testTerminalAssetCleanupRemovesSupersededPendingRecordVersions()
    throws {
        let manager = PersistentAssetManager(identifier: UUID().uuidString)
        let firstURL = try manager.store(
            data: Data("first".utf8),
            forRecordID: "AssetRecord.pending",
            propertyName: "payload"
        )
        let secondURL = try manager.store(
            data: Data("second".utf8),
            forRecordID: "AssetRecord.pending",
            propertyName: "payload"
        )
        XCTAssertTrue(FileManager.default.fileExists(atPath: firstURL.path))
        XCTAssertTrue(FileManager.default.fileExists(atPath: secondURL.path))

        manager.clearAssetFiles()

        XCTAssertFalse(FileManager.default.fileExists(atPath: firstURL.path))
        XCTAssertFalse(FileManager.default.fileExists(atPath: secondURL.path))
    }

    @BigSyncBackgroundActor
    func testPendingAssetRematerializesAfterTerminalAttemptCleanup()
    async throws {
        let diagnosticPrefix = "MR-UNDO-NATIVE asset-retry"
        print("\(diagnosticPrefix) body-entered")
        defer { print("\(diagnosticPrefix) body-exited") }
        print("\(diagnosticPrefix) fixture-open-started")
        let fixture = try await makeRealmAdapterFixture()
        fixture.adapter._testJournalForwardingTrace = { print("\($0) fixture=asset-retry") }
        defer { fixture.adapter._testJournalForwardingTrace = nil }
        print("\(diagnosticPrefix) fixture-open-completed")
        print("\(diagnosticPrefix) forced-setup-started")
        try await fixture.adapter._test_setup()
        let expectedData = Data("durable-asset-payload".utf8)
        let objectID = "asset-retry"
        let configuration = fixture.targetRealm.configuration
        try await Task { @RealmBackgroundActor in
            print("\(diagnosticPrefix) writer-transaction-started")
            try await RealmBackgroundActor.shared.write(configuration: configuration) { writer in
                let object = BigSyncTrackedObject(
                    id: objectID, createdAt: Date(), modifiedAt: Date(), explicitlyModifiedAt: nil
                )
                object.payload = expectedData
                writer.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }.value
        let targetRealm = try XCTUnwrap(fixture.adapter.realmProvider?.targetReaderRealms?.first)
        print("\(diagnosticPrefix) reader-refresh-started")
        await targetRealm.asyncRefresh()
        // The live journal observer may already have forwarded this generation;
        // explicitly drain once more so the assertion is insensitive to that
        // scheduling race while still exercising the production boundary.
        print("\(diagnosticPrefix) journal-forward-started")
        _ = try await fixture.adapter._test_forwardPendingMutations(
            in: targetRealm
        )
        let recordName = BigSyncTrackedObject.className() + "." + objectID
        XCTAssertNotNil(
            targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )
        )
        let persistenceRealm = try XCTUnwrap(fixture.adapter.realmProvider?.persistenceRealm)
        persistenceRealm.refresh()
        XCTAssertNotNil(
            persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )
        )

        print("\(diagnosticPrefix) asset-materialization-started")
        let firstPreparedRecords = try await fixture.adapter.preparedRecordsToUpload(
            limit: 1,
            restrictedToEntityType: nil
        )
        let first = try XCTUnwrap(firstPreparedRecords.first)
        let firstGeneration = first.generation
        let firstAsset = try XCTUnwrap(first.record["payload"] as? CKAsset)
        let firstURL = try XCTUnwrap(firstAsset.fileURL)
        XCTAssertEqual(try Data(contentsOf: firstURL), expectedData)

        print("\(diagnosticPrefix) import-finalization-started")
        try await fixture.adapter.didFinishImport(progress: {
            print("\(diagnosticPrefix) progress \($0)")
        })
        print("\(diagnosticPrefix) import-finalization-completed")
        XCTAssertFalse(FileManager.default.fileExists(atPath: firstURL.path))

        print("\(diagnosticPrefix) asset-materialization-started")
        let retryPreparedRecords = try await fixture.adapter.preparedRecordsToUpload(
            limit: 1,
            restrictedToEntityType: nil
        )
        let retry = try XCTUnwrap(retryPreparedRecords.first)
        let retryAsset = try XCTUnwrap(retry.record["payload"] as? CKAsset)
        let retryURL = try XCTUnwrap(retryAsset.fileURL)
        XCTAssertEqual(retry.generation, firstGeneration)
        XCTAssertEqual(try Data(contentsOf: retryURL), expectedData)
    }

    @BigSyncBackgroundActor
    func testUnreadableInboundAssetRejectsChunkWithoutLocalMutation()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let localData = Data("local-value".utf8)
        let object = BigSyncTrackedObject(
            id: "missing-inbound-asset",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        object.payload = localData
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }

        let record = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: object.id,
            zoneID: fixture.adapter.recordZoneID
        )
        let remoteDate = Date().addingTimeInterval(60)
        record["modifiedAt"] = remoteDate as CKRecordValue
        record["explicitlyModifiedAt"] = remoteDate as CKRecordValue
        let missingURL = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString)
        record["payload"] = CKAsset(fileURL: missingURL)

        do {
            _ = try await fixture.adapter.saveChanges(
                in: [record],
                forceSave: true
            )
            XCTFail("Expected unreadable CKAsset rejection")
        } catch is RealmSwiftRemoteRecordDecodingError {
            // Expected.
        }

        XCTAssertEqual(object.payload, localData)
        XCTAssertNil(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: record.recordID.recordName
            )
        )
    }

    func testTrackingRealmPathIsNamespacedBeyondTheZoneName() {
        let zoneID = CKRecordZone.ID(
            zoneName: "shared-zone-name",
            ownerName: CKCurrentUserDefaultName
        )
        let first = DefaultRealmSwiftAdapterProvider.realmPath(
            appGroup: nil,
            zoneID: zoneID,
            persistenceNamespace: "container-a|sync-a|private"
        )
        let second = DefaultRealmSwiftAdapterProvider.realmPath(
            appGroup: nil,
            zoneID: zoneID,
            persistenceNamespace: "container-b|sync-a|private"
        )

        XCTAssertNotEqual(first, second)
        XCTAssertTrue(first.hasSuffix("-shared-zone-name.realm"))
        XCTAssertFalse(first.contains("container-a"))
    }

    @BigSyncBackgroundActor
    func testSynchronizationRequestDuringActiveRunSchedulesOneTailRun()
    async {
        let synchronizer = makeSynchronizer()
        synchronizer.addModelAdapter(FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "tail-run"),
            priorities: []
        ))
        synchronizer.syncing = true
        synchronizer.synchronizationDrainIsActive = true
        let firstAttemptID = synchronizer.synchronizationAttemptID

        synchronizer.beginSynchronization()
        synchronizer.beginSynchronization()
        XCTAssertTrue(synchronizer.synchronizationRequestedWhileRunning)

        await synchronizer.changesFinishedSynchronizing()

        XCTAssertTrue(synchronizer.syncing)
        XCTAssertFalse(synchronizer.synchronizationRequestedWhileRunning)
        XCTAssertNotEqual(
            synchronizer.synchronizationAttemptID,
            firstAttemptID
        )
        await synchronizer.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testAwaitableSynchronizationReturnsOnlyAtTerminalBoundary() async
    throws {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "awaitable-terminal"),
            priorities: []
        ))
        let synchronization = Task { @BigSyncBackgroundActor in
            try await synchronizer.synchronize()
        }
        for _ in 0..<1_000 where synchronizer.activeRunContext == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        XCTAssertNotNil(synchronizer.activeRunContext)
        synchronizer.synchronizationDrainDidImportChanges = true

        await synchronizer.changesFinishedSynchronizing()
        let result = try await synchronization.value
        let expectedAccountScope =
            try await synchronizer.cloudKitAccountScopeIdentifier()

        XCTAssertTrue(result.didImportChanges)
        XCTAssertNotNil(result.receipt)
        XCTAssertEqual(
            result.receipt?.accountScopeIdentifier,
            expectedAccountScope
        )
        XCTAssertFalse(synchronizer.syncing)
        await synchronizer.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testBlockedDomainPublicationWithholdsTerminalReceipt() async throws {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "blocked-publication"),
            priorities: []
        ))
        synchronizer.domainPrepublicationHandler = { context in
            XCTAssertTrue(synchronizer.syncing)
            XCTAssertTrue(synchronizer.synchronizationDrainIsActive)
            XCTAssertNotNil(synchronizer.activeRunContext)
            XCTAssertNil(synchronizer.activeReceiptAuthorizationID)
            return [.init(code: "test-blocker")]
        }
        let synchronization = Task { @BigSyncBackgroundActor in
            try await synchronizer.synchronize()
        }
        for _ in 0..<1_000 where synchronizer.activeRunContext == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        await synchronizer.changesFinishedSynchronizing()
        let result = try await synchronization.value

        XCTAssertNil(result.receipt)
        XCTAssertEqual(
            result.publicationState,
            .blocked([.init(code: "test-blocker")])
        )
        XCTAssertFalse(synchronizer.syncing)
        XCTAssertFalse(synchronizer.synchronizationDrainIsActive)
    }

    @BigSyncBackgroundActor
    func testPrepublicationMutationDrainsBeforeBlockedPublication()
    async throws {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        let adapter = FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "blocked-after-tail-drain"),
            priorities: []
        )
        synchronizer.addModelAdapter(adapter)
        synchronizer.domainPrepublicationHandler = { _ in
            adapter.domainHookInvocationCount += 1
            if adapter.domainHookInvocationCount == 1 {
                adapter.terminalPendingChanges = true
            }
            return [.init(code: "domain-blocker")]
        }
        let synchronization = Task { @BigSyncBackgroundActor in
            try await synchronizer.synchronize()
        }
        for _ in 0..<1_000 where synchronizer.activeRunContext == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        let firstAttemptID = synchronizer.synchronizationAttemptID

        await synchronizer.changesFinishedSynchronizing()

        XCTAssertTrue(synchronizer.syncing)
        XCTAssertTrue(synchronizer.synchronizationDrainIsActive)
        XCTAssertNotEqual(
            synchronizer.synchronizationAttemptID,
            firstAttemptID
        )
        XCTAssertNil(synchronizer.activeReceiptAuthorizationID)

        for _ in 0..<1_000 where synchronizer.activeRunContext?.attemptID
                != synchronizer.synchronizationAttemptID {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        XCTAssertEqual(
            synchronizer.activeRunContext?.attemptID,
            synchronizer.synchronizationAttemptID
        )

        adapter.terminalPendingChanges = false
        await synchronizer.changesFinishedSynchronizing()
        let result = try await synchronization.value

        XCTAssertEqual(adapter.domainHookInvocationCount, 2)
        XCTAssertNil(result.receipt)
        XCTAssertEqual(
            result.publicationState,
            .blocked([.init(code: "domain-blocker")])
        )
        XCTAssertFalse(synchronizer.syncing)
    }

    @BigSyncBackgroundActor
    func testPublicationCombinesDomainAndAdapterBlockers() async throws {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        let adapter = FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "combined-blockers"),
            priorities: []
        )
        adapter.semanticBlockers = [.init(code: "adapter-blocker")]
        synchronizer.addModelAdapter(adapter)
        synchronizer.domainPrepublicationHandler = { _ in
            [.init(code: "domain-blocker")]
        }
        let synchronization = Task { @BigSyncBackgroundActor in
            try await synchronizer.synchronize()
        }
        for _ in 0..<1_000 where synchronizer.activeRunContext == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }

        await synchronizer.changesFinishedSynchronizing()
        let result = try await synchronization.value

        XCTAssertNil(result.receipt)
        XCTAssertEqual(
            result.publicationState,
            .blocked([
                .init(code: "domain-blocker"),
                .init(code: "adapter-blocker"),
            ])
        )
    }

    @BigSyncBackgroundActor
    func testTerminalNotificationReentrancyStartsAnIndependentDrain() async
    throws {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "terminal-reentrancy"),
            priorities: []
        ))
        synchronizer.beginSynchronization()
        for _ in 0..<1_000 where synchronizer.activeRunContext == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        XCTAssertNotNil(synchronizer.activeRunContext)
        let firstAttemptID = synchronizer.synchronizationAttemptID
        let observation = TerminalCallbackObservation(synchronizer: synchronizer)
        NotificationCenter.default.addObserver(
            observation,
            selector: #selector(observation.synchronizerDidSynchronize(_:)),
            name: .SynchronizerDidSynchronize,
            object: synchronizer
        )
        defer { NotificationCenter.default.removeObserver(observation) }

        await synchronizer.changesFinishedSynchronizing()

        XCTAssertTrue(observation.sawCompletedDrain)
        XCTAssertTrue(synchronizer.syncing)
        XCTAssertTrue(synchronizer.synchronizationDrainIsActive)
        XCTAssertNotEqual(synchronizer.synchronizationAttemptID, firstAttemptID)
        await synchronizer.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testTerminalForwardingFailureWithholdsSynchronizationReceipt() async {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        let adapter = FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "terminal-forwarding-failure"),
            priorities: []
        )
        adapter.didFinishImportHandler = {
            throw TestSynchronizationError.terminalForwardingFailed
        }
        synchronizer.addModelAdapter(adapter)

        let synchronization = Task { @BigSyncBackgroundActor in
            try await synchronizer.synchronize()
        }
        for _ in 0..<1_000 where synchronizer.activeRunContext == nil {
            try? await Task.sleep(nanoseconds: 1_000_000)
        }

        await synchronizer.changesFinishedSynchronizing()

        do {
            _ = try await synchronization.value
            XCTFail("Expected final journal forwarding failure")
        } catch TestSynchronizationError.terminalForwardingFailed {
        } catch {
            XCTFail("Unexpected error: \(error)")
        }
        XCTAssertNil(synchronizer.activeReceiptAuthorizationID)
        XCTAssertFalse(synchronizer.syncing)
    }

    @BigSyncBackgroundActor
    func testPostCleanupJournalForwardingFailureWithholdsReceipt() async {
        // Review finding 2: the second forwarding boundary is the only call that
        // sees a mutation committed while cleanup was running.
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        let adapter = FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "post-cleanup-forwarding"),
            priorities: []
        )
        adapter.didFinishImportHandler = { [weak adapter] in
            if adapter?.didFinishImportCount == 2 {
                throw TestSynchronizationError.terminalForwardingFailed
            }
        }
        synchronizer.addModelAdapter(adapter)

        let synchronization = Task { @BigSyncBackgroundActor in
            try await synchronizer.synchronize()
        }
        for _ in 0..<1_000 where synchronizer.activeRunContext == nil {
            try? await Task.sleep(nanoseconds: 1_000_000)
        }

        await synchronizer.changesFinishedSynchronizing()

        do {
            _ = try await synchronization.value
            XCTFail("Expected post-cleanup journal forwarding failure")
        } catch TestSynchronizationError.terminalForwardingFailed {
        } catch {
            XCTFail("Unexpected error: \(error)")
        }
        XCTAssertGreaterThanOrEqual(adapter.didFinishImportCount, 2)
        XCTAssertTrue(adapter.events.contains("cleanUp"))
        XCTAssertNil(synchronizer.activeReceiptAuthorizationID)
        XCTAssertFalse(synchronizer.syncing)
    }

    @BigSyncBackgroundActor
    func testLocalWorkForwardedDuringTerminalFailureStartsOneTailDrain() async {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        let adapter = FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "failure-tail-local-work"),
            priorities: []
        )
        synchronizer.addModelAdapter(adapter)
        adapter.didFinishImportHandler = { [weak adapter] in
            await adapter?.modelAdapterDelegate?.hasChangesToUpload()
        }
        synchronizer.syncing = true
        synchronizer.synchronizationDrainIsActive = true
        let failedAttemptID = synchronizer.synchronizationAttemptID

        await synchronizer.failSynchronization(
            error: TestSynchronizationError.terminalForwardingFailed,
            for: failedAttemptID
        )

        XCTAssertNotEqual(synchronizer.synchronizationAttemptID, failedAttemptID)
        XCTAssertTrue(synchronizer.syncing)
        XCTAssertFalse(synchronizer.synchronizationRequestedWhileRunning)
        await synchronizer.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testPendingDatasetPortDoesNotStartDoomedTailDrain() async {
        let synchronizer = makeSynchronizer()
        let adapter = FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "pending-port-tail"),
            priorities: []
        )
        synchronizer.addModelAdapter(adapter)
        adapter.didFinishImportHandler = { [weak adapter] in
            await adapter?.modelAdapterDelegate?.hasChangesToUpload()
        }
        synchronizer.syncing = true
        synchronizer.synchronizationDrainIsActive = true
        let failedAttemptID = synchronizer.synchronizationAttemptID
        let requirement = BigSyncCloudAccountPortRequirement(
            transitionID: UUID(),
            bindingGenerationIdentifier: String(repeating: "f", count: 64),
            sourceAccountScopeIdentifier: "account-a",
            destinationAccountScopeIdentifier: "account-b",
            detectedAt: Date()
        )

        await synchronizer.failSynchronization(
            error: BigSyncCloudAccountPortError.required(requirement),
            for: failedAttemptID
        )

        XCTAssertEqual(synchronizer.synchronizationAttemptID, failedAttemptID)
        XCTAssertFalse(synchronizer.syncing)
        XCTAssertFalse(synchronizer.synchronizationRequestedWhileRunning)
    }

    func testCloudKitRetryBackoffNeverUndercutsServerRetryAfter() {
        XCTAssertEqual(
            CloudKitRetryBackoff.delay(
                serverMinimum: 120,
                consecutiveFailures: 1,
                randomUnit: 0
            ),
            120
        )
        XCTAssertGreaterThanOrEqual(
            CloudKitRetryBackoff.delay(
                serverMinimum: 120,
                consecutiveFailures: 20,
                randomUnit: 1
            ),
            120
        )
    }

    func testRetrySleepChunksHugeFiniteServerDelayWithoutOverflow() {
        let directConversionLimit = Double(UInt64.max) / 1_000_000_000
        let hugeDelay = max(
            directConversionLimit * 2,
            Double.greatestFiniteMagnitude
        )

        XCTAssertEqual(
            BigSyncRetrySleep.nextChunkNanoseconds(
                remainingSeconds: hugeDelay
            ),
            3_600_000_000_000
        )
    }

    func testRetrySleepChunksInfiniteDelayConservatively() {
        XCTAssertEqual(
            BigSyncRetrySleep.nextChunkNanoseconds(
                remainingSeconds: .infinity
            ),
            3_600_000_000_000
        )
    }

    func testRetrySleepPreservesOrdinaryAndFractionalMinimums() {
        XCTAssertEqual(
            BigSyncRetrySleep.nextChunkNanoseconds(
                remainingSeconds: 1
            ),
            1_000_000_000
        )
        XCTAssertEqual(
            BigSyncRetrySleep.nextChunkNanoseconds(
                remainingSeconds: 0.000_000_000_1
            ),
            1,
            "Fractional nanoseconds must round upward, never shorten the retry minimum"
        )
        XCTAssertEqual(
            BigSyncRetrySleep.nextChunkNanoseconds(
                remainingSeconds: BigSyncRetrySleep.maximumChunkSeconds
            ),
            3_600_000_000_000
        )
    }

    func testRetrySleepRejectsNonpositiveOrNaNChunks() {
        XCTAssertNil(
            BigSyncRetrySleep.nextChunkNanoseconds(
                remainingSeconds: 0
            )
        )
        XCTAssertNil(
            BigSyncRetrySleep.nextChunkNanoseconds(
                remainingSeconds: -1
            )
        )
        XCTAssertNil(
            BigSyncRetrySleep.nextChunkNanoseconds(
                remainingSeconds: .nan
            )
        )
    }

    func testHugeRetrySleepSuspendsAndRemainsCancellable() async {
        let task = Task {
            try await BigSyncRetrySleep.sleep(
                for: Double.greatestFiniteMagnitude
            )
        }
        await Task.yield()
        task.cancel()

        do {
            try await task.value
            XCTFail("Cancelling a huge retry sleep must terminate it")
        } catch is CancellationError {
            // Expected: huge finite delays are chunked, not overflow-converted.
        } catch {
            XCTFail("Unexpected retry sleep error: \(error)")
        }
    }

    @BigSyncBackgroundActor
    func testHugePersistedRetryDeadlineIsCancellableWithoutOverflow() async {
        let store = DictionaryKeyValueStore()
        let database = FakeCloudKitDatabase()
        let sync = CloudKitSynchronizer(
            identifier: "huge-retry-" + UUID().uuidString,
            containerIdentifier: "iCloud.test",
            database: database,
            recordZoneID: CloudKitSynchronizer.defaultCustomZoneID,
            keyValueStore: store,
            accountIdentifierProvider: { database.accountIdentifier },
            logger: Logger(label: "BigSyncKitTests")
        )
        let context = CloudKitSynchronizer.RunContext(
            attemptID: sync.synchronizationAttemptID,
            runID: sync.synchronizationRunID,
            accountIdentifier: "test-account",
            accountScopeIdentifier: "test-account-scope"
        )
        sync.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
        sync.activeRunContext = context
        sync.persistTransientRetryState(
            context: context,
            notBefore: Date().addingTimeInterval(
                Double.greatestFiniteMagnitude
            ),
            consecutiveFailures: 1
        )

        let task = Task { @BigSyncBackgroundActor in
            try await sync.waitForPersistedTransientRetryIfNeeded(
                context: context
            )
        }
        await Task.yield()
        task.cancel()

        do {
            try await task.value
            XCTFail("Cancelling a restored huge retry sleep must terminate it")
        } catch is CancellationError {
            // Expected.
        } catch {
            XCTFail("Unexpected restored retry error: \(error)")
        }
    }

    func testCloudKitRetryBackoffGrowsAndCapsWithoutServerDirection() {
        XCTAssertEqual(
            CloudKitRetryBackoff.delay(
                serverMinimum: nil,
                consecutiveFailures: 1
            ),
            5
        )
        XCTAssertEqual(
            CloudKitRetryBackoff.delay(
                serverMinimum: nil,
                consecutiveFailures: 2
            ),
            10
        )
        XCTAssertEqual(
            CloudKitRetryBackoff.delay(
                serverMinimum: nil,
                consecutiveFailures: 99
            ),
            300
        )
    }

    @BigSyncBackgroundActor
    func testTransientRetryDeadlinePersistsAndIsAccountScoped() async throws {
        let store = DictionaryKeyValueStore()
        let database = FakeCloudKitDatabase()
        let identifier = "retry-state-\(UUID().uuidString)"
        func make() -> CloudKitSynchronizer {
            CloudKitSynchronizer(
                identifier: identifier,
                containerIdentifier: "iCloud.test",
                database: database,
                recordZoneID: CloudKitSynchronizer.defaultCustomZoneID,
                keyValueStore: store,
                accountIdentifierProvider: { database.accountIdentifier },
                logger: Logger(label: "BigSyncKitTests")
            )
        }
        let first = make()
        let notBefore = Date().addingTimeInterval(600)
        let context = CloudKitSynchronizer.RunContext(
            attemptID: UUID(),
            runID: UUID(),
            accountIdentifier: "test-account",
            accountScopeIdentifier: "scope-a"
        )
        first.persistTransientRetryState(
            context: context,
            notBefore: notBefore,
            consecutiveFailures: 3
        )

        let relaunched = make()
        let persistedNotBefore = try XCTUnwrap(
            relaunched._test_persistedTransientRetryNotBefore(
                accountScopeIdentifier: "scope-a"
            )
        )
        XCTAssertEqual(
            persistedNotBefore.timeIntervalSince1970,
            notBefore.timeIntervalSince1970,
            accuracy: 0.001
        )

        let otherAccount = CloudKitSynchronizer.RunContext(
            attemptID: relaunched.synchronizationAttemptID,
            runID: relaunched.synchronizationRunID,
            accountIdentifier: "other-account",
            accountScopeIdentifier: "scope-b"
        )
        relaunched.accountScopeAuthorityFence.clear()
        relaunched.activeRunContext = otherAccount
        try await relaunched.waitForPersistedTransientRetryIfNeeded(
            context: otherAccount
        )
        XCTAssertNil(
            relaunched._test_persistedTransientRetryNotBefore(
                accountScopeIdentifier: "scope-a"
            )
        )
    }

    @BigSyncBackgroundActor
    func testCompletedSynchronizationResetsTransientRetryBackoff() async {
        let synchronizer = makeSynchronizer()
        synchronizer.syncing = true
        synchronizer.synchronizationDrainIsActive = true
        synchronizer.consecutiveTransientCloudKitFailures = 4
        synchronizer.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
        synchronizer.activeRunContext = CloudKitSynchronizer.RunContext(
            attemptID: synchronizer.synchronizationAttemptID,
            runID: synchronizer.synchronizationRunID,
            accountIdentifier: "test-account",
            accountScopeIdentifier: "test-account-scope"
        )

        await synchronizer.changesFinishedSynchronizing()

        XCTAssertEqual(synchronizer.consecutiveTransientCloudKitFailures, 0)
    }

    @BigSyncBackgroundActor
    func testServerDirectedRetryIsScheduledNoEarlierThanCloudKitMinimumAndCancellationClearsIt() async {
        let synchronizer = makeSynchronizer()
        synchronizer.syncing = true
        let startedAt = Date()
        await synchronizer.failSynchronization(
            error: CKError(
                .requestRateLimited,
                userInfo: [CKErrorRetryAfterKey: 1.0]
            ),
            for: synchronizer.synchronizationAttemptID
        )

        XCTAssertGreaterThanOrEqual(
            synchronizer.retrySleepUntil ?? .distantPast,
            startedAt.addingTimeInterval(1)
        )
        XCTAssertEqual(synchronizer.consecutiveTransientCloudKitFailures, 1)

        await synchronizer.cancelSynchronizationAndWait()

        XCTAssertNil(synchronizer.retrySleepUntil)
        XCTAssertEqual(synchronizer.consecutiveTransientCloudKitFailures, 0)
    }

    @BigSyncBackgroundActor
    func testTerminalPendingStateSchedulesTailRunAndWithholdsReceipt() async {
        // Zero newly-forwarded journal rows do not prove the adapter is empty.
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        let adapter = FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "terminal-pending-state"),
            priorities: []
        )
        adapter.didFinishImportHandler = { [weak adapter] in
            if adapter?.didFinishImportCount == 2 {
                adapter?.terminalPendingChanges = true
            }
        }
        synchronizer.addModelAdapter(adapter)
        synchronizer.syncing = true
        synchronizer.synchronizationDrainIsActive = true
        let firstAttemptID = synchronizer.synchronizationAttemptID

        await synchronizer.changesFinishedSynchronizing()

        XCTAssertEqual(adapter.didFinishImportCount, 2)
        XCTAssertTrue(adapter.events.contains("terminalPendingState"))
        XCTAssertTrue(synchronizer.syncing)
        XCTAssertNotEqual(synchronizer.synchronizationAttemptID, firstAttemptID)
        XCTAssertNil(synchronizer.activeReceiptAuthorizationID)
        await synchronizer.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testDeletedZoneIsTerminalBeforeProviderCanResetTracking() async {
        let database = FakeCloudKitDatabase()
        database.databaseDeletedZoneIDs = [
            CKRecordZone.ID(zoneName: "deleted-zone")
        ]
        let deletedZoneID = CKRecordZone.ID(zoneName: "deleted-zone")
        let synchronizer = CloudKitSynchronizer(
            identifier: "deleted-zone-reset-failure",
            containerIdentifier: "iCloud.test",
            database: database,
            recordZoneID: deletedZoneID,
            keyValueStore: DictionaryKeyValueStore(),
            accountIdentifierProvider: { "test-account" },
            accountStatusProvider: { .available },
            logger: Logger(label: "BigSyncKitTests")
        )
#if DEBUG
        synchronizer._allowRecordZoneRebindingForTesting()
#endif
        synchronizer.addModelAdapter(FakeModelAdapter(
            zoneID: deletedZoneID,
            priorities: []
        ))

        do {
            _ = try await synchronizer.synchronize()
            XCTFail("Expected deleted zone to become terminal")
        } catch ChangeFeedMigrationError.establishedZoneUnavailable(
            let zoneID,
            let kind
        ) {
            XCTAssertEqual(zoneID.zoneName, "deleted-zone")
            XCTAssertEqual(kind, .deleted)
        } catch {
            XCTFail("Unexpected error: \(error)")
        }
        XCTAssertNil(synchronizer.storedDatabaseToken)
    }

    @BigSyncBackgroundActor
    func testUnrelatedDatabaseZoneDeletionNeverAffectsSoleAdapter()
    async throws {
        let configuredZoneID = CKRecordZone.ID(
            zoneName: "configured-private-zone"
        )
        let unrelatedZoneID = CKRecordZone.ID(
            zoneName: "unrelated-private-zone"
        )
        let database = FakeCloudKitDatabase()
        database.databaseDeletedZoneIDs = [unrelatedZoneID]
        database.completesEmptyZoneChangeOperation = true
        let synchronizer = CloudKitSynchronizer(
            identifier: UUID().uuidString,
            containerIdentifier: "iCloud.test",
            database: database,
            recordZoneID: configuredZoneID,
            keyValueStore: DictionaryKeyValueStore(),
            accountIdentifierProvider: { "test-account" },
            accountStatusProvider: { .available },
            logger: Logger(label: "BigSyncKitTests")
        )
#if DEBUG
        synchronizer._allowRecordZoneRebindingForTesting()
#endif
        synchronizer.addModelAdapter(FakeModelAdapter(
            zoneID: configuredZoneID,
            priorities: []
        ))

        let result = try await synchronizer.synchronize()

        XCTAssertNotNil(result.receipt)
        XCTAssertFalse(try synchronizer.configuredZoneIsTerminal(configuredZoneID))
    }

    @BigSyncBackgroundActor
    func testAccountSwitchDuringCleanupPreventsSuccessfulReceipt() async
    throws {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(
            database: database,
            accountIdentifierProvider: { database.accountIdentifier }
        )
        let adapter = FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "cleanup-zone"),
            priorities: []
        )
        adapter.cleanUpHandler = {
            database.accountIdentifier = "different-account"
        }
        synchronizer.addModelAdapter(adapter)
        let synchronization = Task { @BigSyncBackgroundActor in
            try await synchronizer.synchronize()
        }
        for _ in 0..<1_000 where synchronizer.activeRunContext == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        XCTAssertNotNil(synchronizer.activeRunContext)

        await synchronizer.changesFinishedSynchronizing()

        do {
            _ = try await synchronization.value
            XCTFail("Expected account switch to fail terminal cleanup")
        } catch OneOffRecordZoneResetError.cloudKitAccountChanged {
        } catch {
            XCTFail("Unexpected error: \(error)")
        }
        XCTAssertTrue(adapter.events.contains("cleanUp"))
        XCTAssertFalse(synchronizer.syncing)
    }

    @BigSyncBackgroundActor
    func testAccountSwitchBeforeDeletedZonePublicationSkipsDelegateNotification()
    async {
        final class RecordingDelegate: CloudKitSynchronizerDelegate {
            private(set) var deletedZoneCount = 0
            func synchronizerWillFetchChanges(
                _ synchronizer: CloudKitSynchronizer,
                in recordZone: CKRecordZone.ID
            ) {}
            func synchronizerWillUploadChanges(
                _ synchronizer: CloudKitSynchronizer,
                to recordZone: CKRecordZone.ID
            ) {}
            func synchronizerDidSync(_ synchronizer: CloudKitSynchronizer) {}
            func synchronizerDidfailToSync(
                _ synchronizer: CloudKitSynchronizer,
                error: Error
            ) {}
            func synchronizer(
                _ synchronizer: CloudKitSynchronizer,
                zoneIDWasDeleted zoneID: CKRecordZone.ID
            ) {
                deletedZoneCount += 1
            }
        }

        let database = FakeCloudKitDatabase()
        database.databaseDeletedZoneIDs = [
            CKRecordZone.ID(zoneName: "stale-deleted-zone")
        ]
        database.accountIdentifierAfterNextDatabaseChangesFetch = "account-b"
        let delegate = RecordingDelegate()
        let staleDeletedZoneID = CKRecordZone.ID(
            zoneName: "stale-deleted-zone"
        )
        let synchronizer = CloudKitSynchronizer(
            identifier: UUID().uuidString,
            containerIdentifier: "iCloud.test",
            database: database,
            recordZoneID: staleDeletedZoneID,
            keyValueStore: DictionaryKeyValueStore(),
            accountIdentifierProvider: { database.accountIdentifier },
            accountStatusProvider: { .available },
            logger: Logger(label: "BigSyncKitTests")
        )
#if DEBUG
        synchronizer._allowRecordZoneRebindingForTesting()
#endif
        synchronizer.delegate = delegate
        synchronizer.addModelAdapter(FakeModelAdapter(
            zoneID: staleDeletedZoneID,
            priorities: []
        ))

        // Review finding 4: the account check runs inside a callback-owned Task.
        // Bound the assertion so a discarded thrown error is reported as a hang.
        let finished = expectation(description: "stale callback failed the run")
        var didComplete = false
        var observedError: Error?
        let synchronization = Task { @BigSyncBackgroundActor in
            defer {
                didComplete = true
                finished.fulfill()
            }
            do {
                _ = try await synchronizer.synchronize()
            } catch {
                observedError = error
            }
        }
        await fulfillment(of: [finished], timeout: 5)
        guard didComplete else {
            synchronization.cancel()
            await synchronizer.cancelSynchronizationAndWait()
            XCTFail("Stale database callback abandoned the synchronization run")
            return
        }
        guard let resetError = observedError as? OneOffRecordZoneResetError else {
            if let observedError {
                XCTFail("Unexpected error: \(observedError)")
            } else {
                XCTFail("Expected account replacement to fail the stale callback")
            }
            return
        }
        guard case .cloudKitAccountChanged = resetError else {
            XCTFail("Unexpected reset error: \(resetError)")
            return
        }
        XCTAssertEqual(delegate.deletedZoneCount, 0)
    }

    @BigSyncBackgroundActor
    func testAccountSwitchDuringUploadPreparationSkipsCloudKitMutation()
    async {
        // Review finding 3: adapter preparation can suspend after the run's last
        // account check. The mutating CloudKit operation must perform its own
        // final preflight.
        let database = FakeCloudKitDatabase()
        let zoneID = CKRecordZone.ID(
            zoneName: "upload-account-preflight",
            ownerName: CKCurrentUserDefaultName
        )
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: [],
            uploadedByEntity: [
                "Item": [makeRecord(type: "Item", id: "1", zoneID: zoneID)]
            ]
        )
        adapter.recordsToUploadHandler = {
            database.accountIdentifier = "account-b"
        }
        let synchronizer = makeSynchronizer(
            database: database,
            accountIdentifierProvider: { database.accountIdentifier }
        )
        synchronizer.addModelAdapter(adapter)

        do {
            _ = try await synchronizer.synchronize()
            XCTFail("Expected account replacement before upload")
        } catch {
            XCTAssertTrue(isAccountReplacementFailure(error), "Unexpected error: \(error)")
        }
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
    }

    @BigSyncBackgroundActor
    func testAccountSwitchInUploadCallbackFailsRunInsteadOfHanging() async {
        // Review finding 4: CloudKit can complete after the account changes. The
        // callback's final validation must resolve the awaiting upload bridge.
        let database = FakeCloudKitDatabase()
        database.accountIdentifierAfterNextModifyRecords = "account-b"
        let zoneID = CKRecordZone.ID(
            zoneName: "upload-callback-account-switch",
            ownerName: CKCurrentUserDefaultName
        )
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: [],
            uploadedByEntity: [
                "Item": [makeRecord(type: "Item", id: "1", zoneID: zoneID)]
            ]
        )
        let synchronizer = makeSynchronizer(
            database: database,
            accountIdentifierProvider: { database.accountIdentifier }
        )
        synchronizer.addModelAdapter(adapter)

        let finished = expectation(description: "upload callback failed the run")
        var didComplete = false
        var observedError: Error?
        let synchronization = Task { @BigSyncBackgroundActor in
            defer {
                didComplete = true
                finished.fulfill()
            }
            do {
                _ = try await synchronizer.synchronize()
            } catch {
                observedError = error
            }
        }
        await fulfillment(of: [finished], timeout: 5)
        guard didComplete else {
            synchronization.cancel()
            await synchronizer.cancelSynchronizationAndWait()
            XCTFail("Upload callback abandoned the synchronization run")
            return
        }
        guard let observedError else { return XCTFail("Expected account replacement during callback") }
        XCTAssertTrue(isAccountReplacementFailure(observedError), "Unexpected error: \(observedError)")
        XCTAssertEqual(database.modifyRecordsOperationCount, 1)
        XCTAssertFalse(adapter.events.contains { $0.hasPrefix("didUpload:") },
            "A callback for the replaced account cannot acknowledge an upload")
        XCTAssertFalse(synchronizer.synchronizationDrainIsActive)
        XCTAssertFalse(synchronizer.syncing)
    }

    @BigSyncBackgroundActor
    func testCancellingStalledAsyncRecordMutationReleasesSynchronization()
    async {
        let database = FakeCloudKitDatabase()
        database.completesModifyOperations = false
        let zoneID = CKRecordZone.ID(
            zoneName: "stalled-async-record-mutation",
            ownerName: CKCurrentUserDefaultName
        )
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: [],
            uploadedByEntity: [
                "Item": [makeRecord(type: "Item", id: "1", zoneID: zoneID)]
            ]
        )
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(adapter)

        let synchronization = Task { @BigSyncBackgroundActor in
            try await synchronizer.synchronize()
        }
        for _ in 0..<5_000 where database.modifyRecordsOperationCount == 0 {
            try? await Task.sleep(nanoseconds: 1_000_000)
        }
        XCTAssertEqual(database.modifyRecordsOperationCount, 1)

        await synchronizer.cancelSynchronizationAndWait()
        do {
            _ = try await synchronization.value
            XCTFail("Expected cancellation while the record mutation was stalled")
        } catch is CancellationError {
            // Expected: the async CloudKit mutation belongs to the cancelled
            // synchronization task and cannot publish a stale acknowledgement.
        } catch {
            XCTFail("Unexpected error: \(error)")
        }

        XCTAssertFalse(
            adapter.events.contains(where: { $0.hasPrefix("didUpload:") })
        )
        XCTAssertFalse(synchronizer.syncing)
    }

    @BigSyncBackgroundActor
    func testAccountSwitchInDeletionCallbackFailsRunInsteadOfHanging() async {
        // Review finding 4: the deletion callback has the same unstructured-task
        // boundary as uploads and must resolve its awaiting attempt on failure.
        let database = FakeCloudKitDatabase()
        database.accountIdentifierAfterNextModifyRecords = "account-b"
        let zoneID = CKRecordZone.ID(
            zoneName: "deletion-callback-account-switch",
            ownerName: CKCurrentUserDefaultName
        )
        let recordID = CKRecord.ID(
            recordName: "Item.1",
            zoneID: zoneID
        )
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: [],
            deletedByEntity: ["Item": [recordID]]
        )
        let synchronizer = makeSynchronizer(
            database: database,
            accountIdentifierProvider: { database.accountIdentifier }
        )
        synchronizer.addModelAdapter(adapter)

        let finished = expectation(
            description: "deletion callback failed the run"
        )
        var didComplete = false
        var observedError: Error?
        let synchronization = Task { @BigSyncBackgroundActor in
            defer {
                didComplete = true
                finished.fulfill()
            }
            do {
                _ = try await synchronizer.synchronize()
            } catch {
                observedError = error
            }
        }
        await fulfillment(of: [finished], timeout: 5)
        guard didComplete else {
            synchronization.cancel()
            await synchronizer.cancelSynchronizationAndWait()
            XCTFail("Deletion callback abandoned the synchronization run")
            return
        }
        guard let observedError else { return XCTFail("Expected account replacement during callback") }
        XCTAssertTrue(isAccountReplacementFailure(observedError), "Unexpected error: \(observedError)")
        XCTAssertEqual(database.modifyRecordsOperationCount, 1)
        XCTAssertFalse(adapter.events.contains { $0.hasPrefix("didDelete:") },
            "A callback for the replaced account cannot acknowledge a deletion")
        XCTAssertFalse(synchronizer.synchronizationDrainIsActive)
        XCTAssertFalse(synchronizer.syncing)
    }

    @BigSyncBackgroundActor
    func testCancellationBarrierResumesAwaitingSynchronization() async {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "cancellation-barrier"),
            priorities: []
        ))
        let synchronization = Task { @BigSyncBackgroundActor in
            try await synchronizer.synchronize()
        }
        for _ in 0..<1_000 where !synchronizer.syncing {
            try? await Task.sleep(nanoseconds: 1_000_000)
        }

        await synchronizer.cancelSynchronizationAndWait()

        do {
            _ = try await synchronization.value
            XCTFail("Expected synchronization cancellation")
        } catch is CancellationError {
        } catch {
            XCTFail("Unexpected error: \(error)")
        }
        XCTAssertFalse(synchronizer.syncing)
    }

    @BigSyncBackgroundActor
    func testPublicCacheResetCannotBypassCancellationBarrier() async throws {
        let database = FakeCloudKitDatabase()
        // This scenario needs synchronization to reach the terminal import
        // barrier before reset is requested.  The fake database deliberately
        // leaves an empty zone-change operation open unless a test opts into
        // its completion, so the barrier test must close that operation here.
        database.completesEmptyZoneChangeOperation = true
        let synchronizer = makeSynchronizer(database: database)
        let gate = AsyncGate()
        let enteredTerminalImport = expectation(
            description: "terminal import entered"
        )
        let adapter = FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "public-reset-barrier"),
            priorities: []
        )
        adapter.didFinishImportHandler = {
            enteredTerminalImport.fulfill()
            await gate.wait()
        }
        synchronizer.addModelAdapter(adapter)
        let synchronization = Task { @BigSyncBackgroundActor in
            try await synchronizer.synchronize()
        }
        await fulfillment(of: [enteredTerminalImport], timeout: 5)

        let reset = Task { @BigSyncBackgroundActor in
            try await synchronizer.resetSyncCaches(
                cancelSynchronization: false,
                includingAdapters: true
            )
        }
        try await Task.sleep(nanoseconds: 100_000_000)
        XCTAssertFalse(adapter.events.contains("resetSyncCaches"))

        await gate.open()
        try await reset.value
        XCTAssertTrue(adapter.events.contains("resetSyncCaches"))
        do {
            _ = try await synchronization.value
            XCTFail("Expected synchronization cancellation")
        } catch is CancellationError {
        } catch {
            XCTFail("Unexpected error: \(error)")
        }
    }

    @BigSyncBackgroundActor
    func testRestoredBackupUsesProvenanceMigrationAndDoesNotResurrectMissingServerRecord()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let store = DictionaryKeyValueStore()
        let identifier = "restore-provenance-\(UUID().uuidString)"
        let installedBase = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let restoredBase = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let targetObject = BigSyncTrackedObject(
            id: "server-deleted-after-backup",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        let recordName = BigSyncTrackedObject.className() + "." + targetObject.id
        let copiedOutboxObject = BigSyncTrackedObject(
            id: "acknowledged-after-backup",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        copiedOutboxObject.tags.append("historical-edit")
        let copiedOutboxRecordName = BigSyncTrackedObject.className()
            + "." + copiedOutboxObject.id
        let copiedGeneration = "copied-backup-generation"
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(targetObject)
            fixture.targetRealm.add(copiedOutboxObject)
            fixture.targetRealm.add(BigSyncPendingMutation(
                recordName: copiedOutboxRecordName,
                entityType: BigSyncTrackedObject.className(),
                objectIdentifier: copiedOutboxObject.id,
                generation: copiedGeneration,
                changedAt: .distantFuture
            ))
        }
        try await fixture.persistenceRealm.asyncWrite {
            fixture.persistenceRealm.add(SyncedEntity(
                entityType: BigSyncTrackedObject.className(),
                identifier: recordName,
                state: SyncedEntityState.synced.rawValue
            ))
            let copiedTracking = SyncedEntity(
                entityType: BigSyncTrackedObject.className(),
                identifier: copiedOutboxRecordName,
                state: SyncedEntityState.changed.rawValue
            )
            copiedTracking.pendingGeneration = copiedGeneration
            fixture.persistenceRealm.add(copiedTracking)
        }

        // The installed client writes the backed-up marker and an excluded
        // sentinel. The restored client sees the marker in the same store but
        // no sentinel in its restored filesystem root.
        let installed = makeSynchronizer(
            database: database,
            keyValueStore: store,
            identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID,
            backupDetectionBaseURL: installedBase
        )
        let installedSentinel = BackupDetection.defaultSentinelURL(
            namespace: installed.durableStateNamespace,
            sharedBaseURL: installedBase
        )
        let restoredSentinel = BackupDetection.defaultSentinelURL(
            namespace: installed.durableStateNamespace,
            sharedBaseURL: restoredBase
        )
        let restoredMarker = BackupDetection.markerURL(
            sentinelURL: restoredSentinel
        )
        try FileManager.default.createDirectory(
            at: restoredMarker.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )
        try FileManager.default.copyItem(
            at: BackupDetection.markerURL(sentinelURL: installedSentinel),
            to: restoredMarker
        )
        let restored = makeSynchronizer(
            database: database,
            keyValueStore: store,
            identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID,
            backupDetectionBaseURL: restoredBase
        )
        let scope = CloudKitSynchronizer.accountScopeIdentifier(
            for: database.accountIdentifier
        )
        try restored.markConfiguredZoneTerminal(
            fixture.adapter.recordZoneID,
            kind: .purged,
            accountScopeIdentifier: scope
        )
        restored.persistTransientRetryState(
            context: .init(
                attemptID: UUID(),
                runID: UUID(),
                accountIdentifier: database.accountIdentifier,
                accountScopeIdentifier: scope
            ),
            notBefore: Date().addingTimeInterval(600),
            consecutiveFailures: 2
        )
        restored.addModelAdapter(fixture.adapter)

        let result = try await restored.synchronize()

        XCTAssertNotNil(result.receipt)
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
        XCTAssertNotNil(fixture.targetRealm.object(
            ofType: BigSyncTrackedObject.self,
            forPrimaryKey: targetObject.id
        ))
        XCTAssertNotNil(fixture.targetRealm.object(
            ofType: BigSyncTrackedObject.self,
            forPrimaryKey: copiedOutboxObject.id
        ))
        XCTAssertNil(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: copiedOutboxRecordName
        ))
        XCTAssertNil(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: recordName
        ))
        XCTAssertNil(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: copiedOutboxRecordName
        ))
        XCTAssertNil(restored._test_persistedTransientRetryNotBefore(
            accountScopeIdentifier: scope
        ))
        XCTAssertFalse(BackupDetection.restoreResetIsRequired(
            namespace: restored.durableStateNamespace,
            sharedSentinelBaseURL: restoredBase
        ))
    }

    @BigSyncBackgroundActor
    func testBackupDetectionRetryInvalidatesAuthorityBeforeCloudKitWork()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let store = DictionaryKeyValueStore()
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let identifier = "restore-retry-authority-\(UUID().uuidString)"
        let installedBase = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let restoredBase = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)

        let installed = makeSynchronizer(
            database: database,
            keyValueStore: store,
            identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID,
            backupDetectionBaseURL: installedBase
        )
        try await installed._test_validateSynchronizationAccount()
        let copiedLease = try XCTUnwrap(installed.accountScopeLease())
        let installedSentinel = BackupDetection.defaultSentinelURL(
            namespace: installed.durableStateNamespace,
            sharedBaseURL: installedBase
        )
        let restoredSentinel = BackupDetection.defaultSentinelURL(
            namespace: installed.durableStateNamespace,
            sharedBaseURL: restoredBase
        )
        let restoredMarker = BackupDetection.markerURL(
            sentinelURL: restoredSentinel
        )
        try FileManager.default.createDirectory(
            at: restoredMarker.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )
        try FileManager.default.copyItem(
            at: BackupDetection.markerURL(sentinelURL: installedSentinel),
            to: restoredMarker
        )

        let restored = makeSynchronizer(
            database: database,
            keyValueStore: store,
            identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID,
            backupDetectionBaseURL: restoredBase
        )
        // Construction-time restore detection now revokes the copied lease
        // immediately. A later retry must keep authority unavailable before
        // entering the application-domain invalidation handler.
        XCTAssertNil(try restored.accountScopeLease())
        restored._test_requireBackupDetectionRetry(
            TestSynchronizationError.backupDetectionFailed
        )
        let barrierRecorder = RestoreAuthorityBarrierRecorder(
            failuresRemaining: 1
        )
        restored.accountScopeInvalidationHandler = { reason in
            let leaseWasInvalidated: Bool
            do {
                leaseWasInvalidated = try restored.accountScopeLease() == nil
            } catch {
                leaseWasInvalidated = false
            }
            let operationCount = database.databaseChangeFetchCount
                + database.recordZoneChangeFetchCount
                + database.modifyRecordsOperationCount
                + database.recordZoneFetchCount
                + database.savedZoneCount
                + database.subscriptionFetchCount
                + database.modifySubscriptionOperationCount
            try await barrierRecorder.record(
                reason: reason,
                leaseWasInvalidated: leaseWasInvalidated,
                cloudKitOperationCount: operationCount
            )
        }
        restored.addModelAdapter(fixture.adapter)

        do {
            _ = try await restored.synchronize()
            XCTFail("Expected restore-domain invalidation to fail closed")
        } catch TestSynchronizationError.accountScopeInvalidationFailed {
        }
        XCTAssertNil(try restored.accountScopeLease())
        XCTAssertEqual(database.databaseChangeFetchCount, 0)
        XCTAssertEqual(database.recordZoneChangeFetchCount, 0)
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
        XCTAssertEqual(database.recordZoneFetchCount, 0)
        XCTAssertEqual(database.savedZoneCount, 0)
        XCTAssertEqual(database.subscriptionFetchCount, 0)
        XCTAssertEqual(database.modifySubscriptionOperationCount, 0)
        XCTAssertTrue(BackupDetection.restoreResetIsRequired(
            namespace: restored.durableStateNamespace,
            sharedSentinelBaseURL: restoredBase
        ))

        let result = try await restored.synchronize()

        XCTAssertNotNil(result.receipt)
        let barrierEvents = await barrierRecorder.snapshot()
        XCTAssertEqual(
            barrierEvents,
            Array(repeating: .init(
                reason: .restoreDetected,
                leaseWasInvalidated: true,
                cloudKitOperationCount: 0
            ), count: 2)
        )
        let freshLease = try XCTUnwrap(restored.accountScopeLease())
        XCTAssertEqual(
            freshLease.invalidationGeneration,
            copiedLease.invalidationGeneration + 1
        )
        XCTAssertNoThrow(try restored.validateAccountScopeLease(freshLease))
        XCTAssertThrowsError(
            try restored.validateAccountScopeLease(copiedLease)
        ) { error in
            XCTAssertEqual(
                error as? BigSyncAccountScopeLeaseError,
                .stale
            )
        }
    }

    @BigSyncBackgroundActor
    func testRestoredBackupKeepsAndUploadsMutationCreatedByCurrentProcess()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let store = DictionaryKeyValueStore()
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let identifier = "restore-current-mutation-\(UUID().uuidString)"
        let installedBase = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let restoredBase = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)

        let installed = makeSynchronizer(
            database: database,
            keyValueStore: store,
            identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID,
            backupDetectionBaseURL: installedBase
        )
        let installedSentinel = BackupDetection.defaultSentinelURL(
            namespace: installed.durableStateNamespace,
            sharedBaseURL: installedBase
        )
        let restoredSentinel = BackupDetection.defaultSentinelURL(
            namespace: installed.durableStateNamespace,
            sharedBaseURL: restoredBase
        )
        let restoredMarker = BackupDetection.markerURL(
            sentinelURL: restoredSentinel
        )
        try FileManager.default.createDirectory(
            at: restoredMarker.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )
        try FileManager.default.copyItem(
            at: BackupDetection.markerURL(sentinelURL: installedSentinel),
            to: restoredMarker
        )

        // This edit happened after the restored process launched. Its opaque
        // generation carries the current process identity and must not be
        // mistaken for an outbox entry copied from the old installation.
        let object = BigSyncTrackedObject(
            id: "edited-after-restore-launch",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        object.tags.append("current-process-edit")
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let recordName = BigSyncTrackedObject.className() + "." + object.id
        let currentGeneration = try XCTUnwrap(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )?.generation
        )
        XCTAssertTrue(
            BigSyncPendingMutation.wasCreatedInCurrentProcess(
                currentGeneration
            )
        )

        let restored = makeSynchronizer(
            database: database,
            keyValueStore: store,
            identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID,
            backupDetectionBaseURL: restoredBase
        )
        restored.addModelAdapter(fixture.adapter)

        let result = try await restored.synchronize()

        XCTAssertNotNil(result.receipt)
        XCTAssertGreaterThanOrEqual(database.modifyRecordsOperationCount, 1)
        XCTAssertEqual(
            database.record(for: CKRecord.ID(
                recordName: recordName,
                zoneID: fixture.adapter.recordZoneID
            ))?["tags"] as? [String],
            ["current-process-edit"]
        )
        XCTAssertNil(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        ))
        XCTAssertFalse(BackupDetection.restoreResetIsRequired(
            namespace: restored.durableStateNamespace,
            sharedSentinelBaseURL: restoredBase
        ))
    }

    @BigSyncBackgroundActor
    func testRestoredBackupKeepsPostDetectionMutationFromAnotherProcessSession()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let store = DictionaryKeyValueStore()
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let identifier = "restore-shared-host-mutation-\(UUID().uuidString)"
        let installedBase = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let restoredBase = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let installed = makeSynchronizer(
            database: database,
            keyValueStore: store,
            identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID,
            backupDetectionBaseURL: installedBase
        )
        let installedSentinel = BackupDetection.defaultSentinelURL(
            namespace: installed.durableStateNamespace,
            sharedBaseURL: installedBase
        )
        let restoredSentinel = BackupDetection.defaultSentinelURL(
            namespace: installed.durableStateNamespace,
            sharedBaseURL: restoredBase
        )
        let restoredMarker = BackupDetection.markerURL(
            sentinelURL: restoredSentinel
        )
        try FileManager.default.createDirectory(
            at: restoredMarker.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )
        try FileManager.default.copyItem(
            at: BackupDetection.markerURL(sentinelURL: installedSentinel),
            to: restoredMarker
        )

        // Constructing the restored synchronizer publishes the restore event
        // and a fresh backup-excluded installation identity. Model a mutation
        // written afterwards by another process in the same app group: its
        // process differs, but its installation identity is shared.
        let restored = makeSynchronizer(
            database: database,
            keyValueStore: store,
            identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID,
            backupDetectionBaseURL: restoredBase
        )
        let restoredInstallationIdentifier = try XCTUnwrap(
            BackupDetection.installationIdentifier(
            namespace: restored.durableStateNamespace,
            sharedSentinelBaseURL: restoredBase
            )
        )
        BigSyncMutationTracking.install(
            configurations: [fixture.targetRealm.configuration],
            excludedClassNames: [],
            installationIdentifier: restoredInstallationIdentifier
        )
        let object = BigSyncTrackedObject(
            id: "shared-host-post-restore-edit",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        object.tags.append("shared-host-edit")
        let recordName = BigSyncTrackedObject.className() + "." + object.id
        let generation = BigSyncPendingMutation.makeGeneration(
            installationIdentifier: restoredInstallationIdentifier
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
            fixture.targetRealm.add(BigSyncPendingMutation(
                recordName: recordName,
                entityType: BigSyncTrackedObject.className(),
                objectIdentifier: object.id,
                generation: generation,
                changedAt: .distantPast
            ))
        }
        restored.addModelAdapter(fixture.adapter)

        let result = try await restored.synchronize()

        XCTAssertNotNil(result.receipt)
        XCTAssertGreaterThanOrEqual(database.modifyRecordsOperationCount, 1)
        XCTAssertEqual(
            database.record(for: CKRecord.ID(
                recordName: recordName,
                zoneID: fixture.adapter.recordZoneID
            ))?["tags"] as? [String],
            ["shared-host-edit"]
        )
        XCTAssertNil(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        ))
    }

    @BigSyncBackgroundActor
    func testInitialImportDiscoversPreexistingUnjournaledObjectOnce()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "preexisting-before-bigsync",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        object.tags.append("initial-import")
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }
        let recordName = BigSyncTrackedObject.className() + "." + object.id
        XCTAssertNil(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        ))

        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let synchronizer = makeSynchronizer(
            database: database,
            recordZoneID: fixture.adapter.recordZoneID
        )
        synchronizer.addModelAdapter(fixture.adapter)

        let result = try await synchronizer.synchronize()

        XCTAssertNotNil(result.receipt)
        XCTAssertGreaterThanOrEqual(database.modifyRecordsOperationCount, 1)
        XCTAssertEqual(
            database.record(for: CKRecord.ID(
                recordName: recordName,
                zoneID: fixture.adapter.recordZoneID
            ))?["tags"] as? [String],
            ["initial-import"]
        )
    }

    @BigSyncBackgroundActor
    func testDeviceIdentifierIsProcessSessionScopedNotRestoredMetadata()
    async throws {
        let store = DictionaryKeyValueStore()
        let identifier = "device-session-\(UUID().uuidString)"
        let first = makeSynchronizer(
            keyValueStore: store,
            identifier: identifier
        )
        let firstIdentifier = first.deviceIdentifier
        // Model a pre-cutover backup containing the old persisted optimization
        // tag. A fresh synchronizer must not adopt it and suppress records
        // written by the original installation.
        first.deviceUUID = firstIdentifier

        let restored = makeSynchronizer(
            keyValueStore: store,
            identifier: identifier
        )

        XCTAssertNotEqual(restored.deviceIdentifier, firstIdentifier)
        XCTAssertEqual(first.deviceUUID, firstIdentifier)
    }

    @BigSyncBackgroundActor
    func testFreshRestoreEventSupersedesCopiedPendingRestoreEnvelope()
    throws {
        let store = DictionaryKeyValueStore()
        let synchronizer = makeSynchronizer(keyValueStore: store)
        let context = CloudKitSynchronizer.RunContext(
            attemptID: UUID(),
            runID: UUID(),
            accountIdentifier: "restore-account",
            accountScopeIdentifier: CloudKitSynchronizer
                .accountScopeIdentifier(for: "restore-account")
        )
        let firstEventIdentifier = UUID().uuidString
        let secondEventIdentifier = UUID().uuidString
        try synchronizer.requestChangeFeedRecovery(
            context: context,
            mode: .backupRestore,
            backupRestoreEventIdentifier: firstEventIdentifier
        )
        let first = try XCTUnwrap(store.propertyListEntries.first(where: {
            $0.key.contains("ChangeFeedMigration.v3")
        })?.value)
        let firstEpoch = try XCTUnwrap(
            (first["epoch"] as? NSNumber)?.intValue
        )

        try synchronizer.requestChangeFeedRecovery(
            context: context,
            mode: .backupRestore,
            backupRestoreEventIdentifier: secondEventIdentifier
        )
        let replaced = try XCTUnwrap(store.propertyListEntries.first(where: {
            $0.key.contains("ChangeFeedMigration.v3")
        })?.value)

        XCTAssertEqual(
            replaced["backupRestoreEventIdentifier"] as? String,
            secondEventIdentifier
        )
        XCTAssertEqual(
            (replaced["epoch"] as? NSNumber)?.intValue,
            firstEpoch + 1
        )
        XCTAssertEqual(replaced["phase"] as? String, "requested")
    }

    @BigSyncBackgroundActor
    func testRestoredBackupRetainsEventAndTerminalFenceWhenRecoveryEnvelopeIsNotDurable()
    async throws {
        let store = DictionaryKeyValueStore()
        let database = FakeCloudKitDatabase()
        let identifier = "restore-undurable-\(UUID().uuidString)"
        let zoneID = CKRecordZone.ID(
            zoneName: "restore-undurable-zone",
            ownerName: CKCurrentUserDefaultName
        )
        let installedBase = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let restoredBase = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let installed = makeSynchronizer(
            database: database,
            keyValueStore: store,
            identifier: identifier,
            recordZoneID: zoneID,
            backupDetectionBaseURL: installedBase
        )
        let installedSentinel = BackupDetection.defaultSentinelURL(
            namespace: installed.durableStateNamespace,
            sharedBaseURL: installedBase
        )
        let restoredSentinel = BackupDetection.defaultSentinelURL(
            namespace: installed.durableStateNamespace,
            sharedBaseURL: restoredBase
        )
        let restoredMarker = BackupDetection.markerURL(
            sentinelURL: restoredSentinel
        )
        try FileManager.default.createDirectory(
            at: restoredMarker.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )
        try FileManager.default.copyItem(
            at: BackupDetection.markerURL(sentinelURL: installedSentinel),
            to: restoredMarker
        )
        let restored = makeSynchronizer(
            database: database,
            keyValueStore: store,
            identifier: identifier,
            recordZoneID: zoneID,
            backupDetectionBaseURL: restoredBase
        )
        restored.addModelAdapter(FakeModelAdapter(
            zoneID: zoneID,
            priorities: []
        ))
        let scope = CloudKitSynchronizer.accountScopeIdentifier(
            for: database.accountIdentifier
        )
        try restored.markConfiguredZoneTerminal(
            zoneID,
            kind: .purged,
            accountScopeIdentifier: scope
        )
        store.synchronizesDurably = false

        do {
            _ = try await restored.synchronize()
            XCTFail("Expected restore recovery durability failure")
        } catch let error as ChangeFeedMigrationPersistenceError {
            XCTAssertEqual(error, .stateNotDurable)
        } catch let error as DurableKeyValueStoreError {
            guard case .unavailable = error else {
                return XCTFail("Expected an unavailable durable store, got \(error)")
            }
        }

        XCTAssertTrue(BackupDetection.restoreResetIsRequired(
            namespace: restored.durableStateNamespace,
            sharedSentinelBaseURL: restoredBase
        ))
        restored.activeRunContext = CloudKitSynchronizer.RunContext(
            attemptID: restored.synchronizationAttemptID,
            runID: restored.synchronizationRunID,
            accountIdentifier: database.accountIdentifier,
            accountScopeIdentifier: scope
        )
        XCTAssertThrowsError(try restored.configuredZoneIsTerminal(zoneID))
        store.synchronizesDurably = true
        XCTAssertTrue(try restored.configuredZoneIsTerminal(zoneID))
        XCTAssertEqual(database.subscriptionFetchCount, 0)
        XCTAssertEqual(database.databaseChangeFetchCount, 0)
        XCTAssertEqual(database.recordZoneChangeFetchCount, 0)
        XCTAssertEqual(database.recordZoneFetchCount, 0)
        XCTAssertEqual(database.savedZoneCount, 0)
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
    }

    @BigSyncBackgroundActor
    func testAccountReplacementReconcilesPriorServerProofWithoutUploadingIt()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let store = DictionaryKeyValueStore()
        let database = FakeCloudKitDatabase()
        database.accountIdentifier = "account-b"
        database.completesEmptyZoneChangeOperation = true
        let object = BigSyncTrackedObject(
            id: "account-a-server-object",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        let recordName = BigSyncTrackedObject.className() + "." + object.id
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }
        try await fixture.persistenceRealm.asyncWrite {
            fixture.persistenceRealm.add(SyncedEntity(
                entityType: BigSyncTrackedObject.className(),
                identifier: recordName,
                state: SyncedEntityState.synced.rawValue
            ))
        }
        let synchronizer = makeSynchronizer(
            database: database,
            keyValueStore: store,
            recordZoneID: fixture.adapter.recordZoneID,
            accountIdentifierProvider: { database.accountIdentifier }
        )
        store.set(
            value: "account-a",
            forKey: synchronizer.durableStateKey(
                "CloudKitAccountIdentifier"
            )
        )
        synchronizer.addModelAdapter(fixture.adapter)

        let result = try await synchronizer.synchronize()

        XCTAssertNotNil(result.receipt)
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
        XCTAssertNotNil(fixture.targetRealm.object(
            ofType: BigSyncTrackedObject.self,
            forPrimaryKey: object.id
        ))
        XCTAssertNil(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: recordName
        ))
    }

    @BigSyncBackgroundActor
    func testAccountReplacementFollowedBySchemaRevisionDoesNotRediscoverPriorAccountObject()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let store = DictionaryKeyValueStore()
        let database = FakeCloudKitDatabase()
        database.accountIdentifier = "account-b"
        database.completesEmptyZoneChangeOperation = true
        let object = BigSyncTrackedObject(
            id: "account-a-retained-across-schema-revision",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        let recordName = BigSyncTrackedObject.className() + "." + object.id
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }
        try await fixture.persistenceRealm.asyncWrite {
            fixture.persistenceRealm.add(SyncedEntity(
                entityType: BigSyncTrackedObject.className(),
                identifier: recordName,
                state: SyncedEntityState.synced.rawValue
            ))
        }
        let synchronizer = makeSynchronizer(
            database: database,
            keyValueStore: store,
            recordZoneID: fixture.adapter.recordZoneID,
            accountIdentifierProvider: { database.accountIdentifier }
        )
        store.set(
            value: "account-a",
            forKey: synchronizer.durableStateKey(
                "CloudKitAccountIdentifier"
            )
        )
        synchronizer.addModelAdapter(fixture.adapter)
        _ = try await synchronizer.synchronize()
        XCTAssertNil(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: recordName
        ))

        var revisedTargetConfiguration = fixture.targetRealm.configuration
        revisedTargetConfiguration.schemaVersion += 1
        let replacement = RealmSwiftAdapter(
            persistenceRealmConfiguration:
                fixture.persistenceRealm.configuration,
            targetRealmConfigurations: [revisedTargetConfiguration],
            excludedClassNames: [],
            recordZoneID: fixture.adapter.recordZoneID,
            logger: Logger(label: "BigSyncKitTests"),
            startSetupTask: false
        )
        realmFixtureOwner.own(replacement)
        try await replacement._test_setup()
        let reopenedPersistenceRealm = try XCTUnwrap(
            replacement.realmProvider?.persistenceRealm
        )

        XCTAssertNotNil(fixture.targetRealm.object(
            ofType: BigSyncTrackedObject.self,
            forPrimaryKey: object.id
        ))
        XCTAssertNil(reopenedPersistenceRealm.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: recordName
        ))
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
    }

    @BigSyncBackgroundActor
    func testCancellationBarrierDoesNotWaitForSubscriptionCallback() async {
        let database = FakeCloudKitDatabase()
        database.completesSubscriptionFetches = false
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "subscription-cancellation"),
            priorities: []
        ))
        let synchronization = Task { @BigSyncBackgroundActor in
            try await synchronizer.synchronize()
        }
        for _ in 0..<1_000 where database.subscriptionFetchCount == 0 {
            try? await Task.sleep(nanoseconds: 1_000_000)
        }
        XCTAssertEqual(database.subscriptionFetchCount, 1)

        await synchronizer.cancelSynchronizationAndWait()

        do {
            _ = try await synchronization.value
            XCTFail("Expected synchronization cancellation")
        } catch is CancellationError {
        } catch {
            XCTFail("Unexpected error: \(error)")
        }
        XCTAssertFalse(synchronizer.syncing)
    }

    @BigSyncBackgroundActor
    func testFinishingAnOldAttemptCannotEndANewerAttemptAfterActorReentry() async {
        let synchronizer = makeSynchronizer()
        let adapter = FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "finish-race-zone"),
            priorities: []
        )
        let gate = AsyncGate()
        let enteredFinish = expectation(description: "old attempt entered finish")
        adapter.didFinishImportHandler = {
            enteredFinish.fulfill()
            await gate.wait()
        }
        synchronizer.addModelAdapter(adapter)
        synchronizer.syncing = true

        let oldFinish = Task { @BigSyncBackgroundActor in
            await synchronizer.changesFinishedSynchronizing()
        }
        await fulfillment(of: [enteredFinish], timeout: 1)

        synchronizer.synchronizationAttemptID = UUID()
        synchronizer.syncing = true
        await gate.open()
        await oldFinish.value

        XCTAssertTrue(synchronizer.syncing)
        synchronizer.cancelSynchronization()
    }

    @BigSyncBackgroundActor
    func testDatabaseSubscriptionIsSavedExactlyOnce() async {
        let database = FakeCloudKitDatabase()
        let synchronizer = makeSynchronizer(database: database)

        await withCheckedContinuation { continuation in
            synchronizer.subscribeForChangesInDatabase { error in
                XCTAssertNil(error)
                continuation.resume()
            }
        }
        // The broad fake keeps lookup results separate from save bookkeeping.
        // After cache revalidation became mandatory, make the successful save
        // visible to the next exact server lookup just as CloudKit would.
        database.fetchedSubscriptions = database.savedSubscriptions
        await withCheckedContinuation { continuation in
            synchronizer.subscribeForChangesInDatabase { error in
                XCTAssertNil(error)
                continuation.resume()
            }
        }

        XCTAssertEqual(database.savedSubscriptionCount, 1)
        XCTAssertEqual(database.modifySubscriptionOperationCount, 0)
    }

    @BigSyncBackgroundActor
    func testSubscriptionSaveFailureDoesNotPublishLocalIdentifier() async {
        let database = FakeCloudKitDatabase()
        database.subscriptionSaveError =
            TestSynchronizationError.subscriptionMutationFailed
        let synchronizer = makeSynchronizer(database: database)

        do {
            try await synchronizer.subscribeForChangesInDatabase()
            XCTFail("Expected subscription save failure")
        } catch TestSynchronizationError.subscriptionMutationFailed {
        } catch {
            XCTFail("Unexpected error: \(error)")
        }

        XCTAssertNil(synchronizer.subscriptionIDForDatabaseSubscription())
        XCTAssertEqual(database.savedSubscriptionCount, 1)
    }

    @BigSyncBackgroundActor
    func testSubscriptionDeleteFailureRetainsLocalIdentifier() async throws {
        let database = FakeCloudKitDatabase()
        let synchronizer = makeSynchronizer(database: database)
        try await synchronizer.subscribeForChangesInDatabase()
        let identifier = try XCTUnwrap(
            synchronizer.subscriptionIDForDatabaseSubscription()
        )
        // Cancellation now proves exact deterministic-ID ownership with a
        // server lookup before deleting. Model the subscription that the
        // preceding successful save actually created on CloudKit.
        database.fetchedSubscriptions = database.savedSubscriptions
        database.subscriptionDeleteError =
            TestSynchronizationError.subscriptionMutationFailed

        do {
            try await synchronizer.cancelSubscriptionForChangesInDatabase()
            XCTFail("Expected subscription deletion failure")
        } catch TestSynchronizationError.subscriptionMutationFailed {
        } catch {
            XCTFail("Unexpected error: \(error)")
        }

        XCTAssertEqual(
            synchronizer.subscriptionIDForDatabaseSubscription(),
            identifier
        )
        XCTAssertEqual(database.deletedSubscriptionIDs, [identifier])
    }

    @BigSyncBackgroundActor
    func testAccountReplacementAfterSubscriptionLookupPreventsDeletion()
    async throws {
        let database = FakeCloudKitDatabase()
        let synchronizer = makeSynchronizer(
            database: database,
            accountIdentifierProvider: { database.accountIdentifier }
        )
        try await synchronizer.subscribeForChangesInDatabase()
        database.fetchedSubscriptions = database.savedSubscriptions
        synchronizer.databaseSubscriptionID = nil
        database.accountIdentifierAfterNextSubscriptionLookup = "account-b"

        do {
            try await synchronizer.cancelSubscriptionForChangesInDatabase()
            XCTFail("Expected account replacement after subscription lookup")
        } catch OneOffRecordZoneResetError.cloudKitAccountChanged {
        } catch {
            XCTFail("Unexpected error: \(error)")
        }

        XCTAssertTrue(database.deletedSubscriptionIDs.isEmpty)
        XCTAssertNil(synchronizer.subscriptionIDForDatabaseSubscription())
    }

    @BigSyncBackgroundActor
    func testAccountReplacementAfterSubscriptionDeletionRetainsLocalFence()
    async throws {
        let database = FakeCloudKitDatabase()
        let zoneID = CKRecordZone.ID(zoneName: "subscription-delete-fence")
        let synchronizer = makeSynchronizer(
            database: database,
            accountIdentifierProvider: { database.accountIdentifier }
        )
        try await synchronizer.subscribeForChanges(in: zoneID)
        let identifier = try XCTUnwrap(
            synchronizer.subscriptionID(forRecordZoneID: zoneID)
        )
        // The cancellation path now resolves the deterministic server object
        // before delete. Keep this broad fake coherent with the successful
        // zone-subscription save performed immediately above.
        database.fetchedSubscriptions = database.savedSubscriptions
        database.accountIdentifierAfterNextSubscriptionDelete = "account-b"

        do {
            try await synchronizer.cancelSubscriptionForChanges(in: zoneID)
            XCTFail("Expected account replacement after subscription deletion")
        } catch OneOffRecordZoneResetError.cloudKitAccountChanged {
        } catch {
            XCTFail("Unexpected error: \(error)")
        }

        XCTAssertEqual(database.deletedSubscriptionIDs, [identifier])
        XCTAssertEqual(
            synchronizer.subscriptionID(forRecordZoneID: zoneID),
            identifier
        )
    }

    @BigSyncBackgroundActor
    func testAccountReplacementAfterSubscriptionSaveDoesNotPublishIdentifier()
    async {
        let database = FakeCloudKitDatabase()
        database.accountIdentifierAfterNextSubscriptionSave = "replacement-account"
        let synchronizer = makeSynchronizer(
            database: database,
            accountIdentifierProvider: { database.accountIdentifier }
        )
        synchronizer.addModelAdapter(FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "subscription-account-replacement"),
            priorities: []
        ))

        do {
            _ = try await synchronizer.synchronize()
            XCTFail("Expected account replacement to fail synchronization")
        } catch OneOffRecordZoneResetError.cloudKitAccountChanged {
        } catch {
            XCTFail("Unexpected error: \(error)")
        }

        XCTAssertEqual(database.savedSubscriptionCount, 1)
        XCTAssertNil(synchronizer.subscriptionIDForDatabaseSubscription())
    }

    @BigSyncBackgroundActor
    func testDatabaseSubscriptionDoesNotAdoptAnUnrelatedSubscription() async throws {
        let database = FakeCloudKitDatabase()
        database.fetchedSubscriptions = [
            CKDatabaseSubscription(subscriptionID: "foreign-database-subscription")
        ]
        let synchronizer = makeSynchronizer(database: database)

        try await synchronizer.subscribeForChangesInDatabase()

        let saved = try XCTUnwrap(
            database.savedSubscriptions.first as? CKDatabaseSubscription
        )
        XCTAssertEqual(database.savedSubscriptionCount, 1)
        XCTAssertNotEqual(saved.subscriptionID, "foreign-database-subscription")
        XCTAssertEqual(
            synchronizer.subscriptionIDForDatabaseSubscription(),
            saved.subscriptionID
        )
        XCTAssertTrue(saved.notificationInfo?.shouldSendContentAvailable ?? false)
    }

    @BigSyncBackgroundActor
    func testZoneSubscriptionDoesNotAdoptAnUnrelatedZoneSubscription()
    async throws {
        let database = FakeCloudKitDatabase()
        let zoneID = CKRecordZone.ID(zoneName: "subscription-ownership-zone")
        database.fetchedSubscriptions = [
            CKRecordZoneSubscription(
                zoneID: zoneID,
                subscriptionID: "foreign-zone-subscription"
            )
        ]
        let synchronizer = makeSynchronizer(database: database)

        try await synchronizer.subscribeForChanges(in: zoneID)

        let saved = try XCTUnwrap(
            database.savedSubscriptions.first as? CKRecordZoneSubscription
        )
        XCTAssertEqual(database.savedSubscriptionCount, 1)
        XCTAssertEqual(saved.zoneID, zoneID)
        XCTAssertNotEqual(saved.subscriptionID, "foreign-zone-subscription")
        XCTAssertEqual(
            synchronizer.subscriptionID(forRecordZoneID: zoneID),
            saved.subscriptionID
        )
        XCTAssertTrue(saved.notificationInfo?.shouldSendContentAvailable ?? false)
    }

    @BigSyncBackgroundActor
    func testSubscriptionUpgradeRejectsStoredArbitraryIDAndNeverDeletesForeignSubscription()
    async throws {
        let database = FakeCloudKitDatabase()
        database.fetchedSubscriptions = [
            CKDatabaseSubscription(subscriptionID: "foreign-database-subscription")
        ]
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.databaseSubscriptionID = "old-arbitrary-subscription-id"

        try await synchronizer.subscribeForChangesInDatabase()

        let saved = try XCTUnwrap(
            database.savedSubscriptions.first as? CKDatabaseSubscription
        )
        XCTAssertNotEqual(saved.subscriptionID, "old-arbitrary-subscription-id")
        XCTAssertEqual(
            synchronizer.subscriptionIDForDatabaseSubscription(),
            saved.subscriptionID
        )

        let unrelatedOnlyDatabase = FakeCloudKitDatabase()
        unrelatedOnlyDatabase.fetchedSubscriptions = [
            CKDatabaseSubscription(subscriptionID: "foreign-only-subscription")
        ]
        let unrelatedOnlySynchronizer = makeSynchronizer(
            database: unrelatedOnlyDatabase
        )
        unrelatedOnlySynchronizer.databaseSubscriptionID =
            "foreign-only-subscription"
        try await unrelatedOnlySynchronizer.cancelSubscriptionForChangesInDatabase()
        XCTAssertTrue(unrelatedOnlyDatabase.deletedSubscriptionIDs.isEmpty)

        let zoneID = CKRecordZone.ID(zoneName: "foreign-cancel-zone")
        let foreignZoneID = "foreign-zone-subscription"
        let zoneDatabase = FakeCloudKitDatabase()
        zoneDatabase.fetchedSubscriptions = [
            CKRecordZoneSubscription(
                zoneID: zoneID,
                subscriptionID: foreignZoneID
            )
        ]
        let zoneSynchronizer = makeSynchronizer(database: zoneDatabase)
        zoneSynchronizer.storeSubscriptionID(foreignZoneID, for: zoneID)
        try await zoneSynchronizer.cancelSubscriptionForChanges(in: zoneID)
        XCTAssertTrue(zoneDatabase.deletedSubscriptionIDs.isEmpty)
    }

    func testCorruptDatabaseAndZoneCursorsDoNotDowngradeToNil() {
        let corruptData = Data("not-a-keyed-archive".utf8)

        XCTAssertThrowsError(
            try DatabaseChangeCursor(serializedData: corruptData).token()
        ) { error in
            XCTAssertEqual(error as? CloudKitChangeFeedError, .corruptCursor)
        }
        XCTAssertThrowsError(
            try RecordZoneChangeCursor(serializedData: corruptData).token()
        ) { error in
            XCTAssertEqual(error as? CloudKitChangeFeedError, .corruptCursor)
        }
    }

    @BigSyncBackgroundActor
    func testDisposableClientDeletesItsSingleActiveZoneUsingReceipt() async throws {
        let database = FakeCloudKitDatabase()
        let synchronizer = makeSynchronizer(
            database: database,
            accountIdentifierProvider: { database.accountIdentifier }
        )
        let activeZoneID = CKRecordZone.ID(zoneName: "disposable-active-zone")
        synchronizer.addModelAdapter(
            FakeModelAdapter(zoneID: activeZoneID, priorities: [])
        )
        let authorizationID = UUID()
        synchronizer.activeReceiptAuthorizationID = authorizationID
        let receipt = CloudKitSynchronizer.SynchronizationReceipt(
            context: .init(
                attemptID: UUID(),
                runID: UUID(),
                accountIdentifier: database.accountIdentifier,
                accountScopeIdentifier:
                    try await synchronizer.cloudKitAccountScopeIdentifier()
            ),
            issuerID: synchronizer.synchronizationReceiptIssuerID,
            authorizationID: authorizationID
        )

        try await synchronizer.deleteActiveRecordZoneForDisposableClient(
            using: receipt
        )
        XCTAssertEqual(database.deletedZoneIDs, [activeZoneID])
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
    }

    @BigSyncBackgroundActor
    func testDisposableClientTreatsAlreadyMissingZoneAsCompletedCleanup()
    async throws {
        for errorCode in [CKError.zoneNotFound, CKError.userDeletedZone] {
            let database = FakeCloudKitDatabase()
            database.deleteZoneError = CKError(errorCode)
            let synchronizer = makeSynchronizer(
                database: database,
                accountIdentifierProvider: { database.accountIdentifier }
            )
            let activeZoneID = CKRecordZone.ID(
                zoneName: "disposable-already-missing-\(errorCode.rawValue)"
            )
            synchronizer.addModelAdapter(
                FakeModelAdapter(zoneID: activeZoneID, priorities: [])
            )
            let authorizationID = UUID()
            synchronizer.activeReceiptAuthorizationID = authorizationID
            let receipt = CloudKitSynchronizer.SynchronizationReceipt(
                context: .init(
                    attemptID: UUID(),
                    runID: UUID(),
                    accountIdentifier: database.accountIdentifier,
                    accountScopeIdentifier:
                        try await synchronizer
                            .cloudKitAccountScopeIdentifier()
                ),
                issuerID: synchronizer.synchronizationReceiptIssuerID,
                authorizationID: authorizationID
            )

            try await synchronizer
                .deleteActiveRecordZoneForDisposableClient(using: receipt)

            XCTAssertEqual(database.deletedZoneIDs, [activeZoneID])
            XCTAssertEqual(database.modifyRecordsOperationCount, 0)
            XCTAssertNil(synchronizer.activeReceiptAuthorizationID)
        }
    }

    @BigSyncBackgroundActor
    func testDisposableClientRetainsAuthorizationAfterTransientZoneFailure()
    async throws {
        let database = FakeCloudKitDatabase()
        database.deleteZoneError = CKError(.networkFailure)
        let synchronizer = makeSynchronizer(
            database: database,
            accountIdentifierProvider: { database.accountIdentifier }
        )
        let activeZoneID = CKRecordZone.ID(
            zoneName: "disposable-transient-zone-failure"
        )
        synchronizer.addModelAdapter(
            FakeModelAdapter(zoneID: activeZoneID, priorities: [])
        )
        let authorizationID = UUID()
        synchronizer.activeReceiptAuthorizationID = authorizationID
        let receipt = CloudKitSynchronizer.SynchronizationReceipt(
            context: .init(
                attemptID: UUID(),
                runID: UUID(),
                accountIdentifier: database.accountIdentifier,
                accountScopeIdentifier:
                    try await synchronizer.cloudKitAccountScopeIdentifier()
            ),
            issuerID: synchronizer.synchronizationReceiptIssuerID,
            authorizationID: authorizationID
        )

        do {
            try await synchronizer
                .deleteActiveRecordZoneForDisposableClient(using: receipt)
            XCTFail("Expected transient zone deletion failure")
        } catch let error as CKError {
            XCTAssertEqual(error.code, .networkFailure)
        }
        XCTAssertEqual(
            synchronizer.activeReceiptAuthorizationID,
            authorizationID
        )

        database.deleteZoneError = nil
        try await synchronizer
            .deleteActiveRecordZoneForDisposableClient(using: receipt)
        XCTAssertEqual(
            database.deletedZoneIDs,
            [activeZoneID, activeZoneID]
        )
        XCTAssertNil(synchronizer.activeReceiptAuthorizationID)
    }

    @BigSyncBackgroundActor
    func testDisposableClientRejectsAccountChangeAfterZoneDeletion()
    async throws {
        let database = FakeCloudKitDatabase()
        let synchronizer = makeSynchronizer(
            database: database,
            accountIdentifierProvider: { database.accountIdentifier }
        )
        let activeZoneID = CKRecordZone.ID(
            zoneName: "disposable-account-change-zone"
        )
        synchronizer.addModelAdapter(
            FakeModelAdapter(zoneID: activeZoneID, priorities: [])
        )
        let authorizationID = UUID()
        synchronizer.activeReceiptAuthorizationID = authorizationID
        let receipt = CloudKitSynchronizer.SynchronizationReceipt(
            context: .init(
                attemptID: UUID(),
                runID: UUID(),
                accountIdentifier: database.accountIdentifier,
                accountScopeIdentifier:
                    try await synchronizer.cloudKitAccountScopeIdentifier()
            ),
            issuerID: synchronizer.synchronizationReceiptIssuerID,
            authorizationID: authorizationID
        )
        database.accountIdentifierAfterNextZoneDeletion = "different-account"

        do {
            try await synchronizer
                .deleteActiveRecordZoneForDisposableClient(using: receipt)
            XCTFail("Expected post-delete account replacement rejection")
        } catch OneOffRecordZoneResetError.cloudKitAccountChanged {
        }

        XCTAssertEqual(database.deletedZoneIDs, [activeZoneID])
        XCTAssertEqual(
            synchronizer.activeReceiptAuthorizationID,
            authorizationID
        )

        // Returning to the receipt's exact account must make the same
        // authorization retryable. Success proves the failed attempt released
        // its in-flight reservation without exposing that private state to the
        // test target.
        database.accountIdentifier = receipt.accountIdentifier
        try await synchronizer
            .deleteActiveRecordZoneForDisposableClient(using: receipt)
        XCTAssertEqual(
            database.deletedZoneIDs,
            [activeZoneID, activeZoneID]
        )
        XCTAssertNil(synchronizer.activeReceiptAuthorizationID)
    }

    @BigSyncBackgroundActor
    func testDisposableClientZoneDeletionRejectsWrongReceiptAndAccount() async throws {
        let database = FakeCloudKitDatabase()
        let synchronizer = makeSynchronizer(
            database: database,
            accountIdentifierProvider: { database.accountIdentifier }
        )
        synchronizer.addModelAdapter(
            FakeModelAdapter(
                zoneID: CKRecordZone.ID(zoneName: "disposable-receipt-zone"),
                priorities: []
            )
        )
        let authorizationID = UUID()
        synchronizer.activeReceiptAuthorizationID = authorizationID
        let accountScopeIdentifier =
            try await synchronizer.cloudKitAccountScopeIdentifier()
        let receipt = CloudKitSynchronizer.SynchronizationReceipt(
            context: .init(
                attemptID: UUID(),
                runID: UUID(),
                accountIdentifier: database.accountIdentifier,
                accountScopeIdentifier: accountScopeIdentifier
            ),
            issuerID: synchronizer.synchronizationReceiptIssuerID,
            authorizationID: authorizationID
        )
        let wrongReceipt = CloudKitSynchronizer.SynchronizationReceipt(
            context: .init(
                attemptID: UUID(),
                runID: UUID(),
                accountIdentifier: database.accountIdentifier,
                accountScopeIdentifier: accountScopeIdentifier
            ),
            issuerID: UUID(),
            authorizationID: authorizationID
        )

        do {
            try await synchronizer.deleteActiveRecordZoneForDisposableClient(
                using: wrongReceipt
            )
            XCTFail("Expected foreign receipt rejection")
        } catch OneOffRecordZoneResetError.cloudKitAccountChanged {
        }
        XCTAssertTrue(database.deletedZoneIDs.isEmpty)

        database.accountIdentifier = "different-account"
        do {
            try await synchronizer.deleteActiveRecordZoneForDisposableClient(
                using: receipt
            )
            XCTFail("Expected account replacement rejection")
        } catch OneOffRecordZoneResetError.cloudKitAccountChanged {
        }
        XCTAssertTrue(database.deletedZoneIDs.isEmpty)
    }

    @BigSyncBackgroundActor
    func testSynchronizerRefusesASecondActiveZoneAtRegistration() async throws {
        let database = FakeCloudKitDatabase()
        let synchronizer = makeSynchronizer(database: database)
        let first = FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "disposable-first-zone"),
            priorities: []
        )
        let second = FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "disposable-second-zone"),
            priorities: []
        )
        synchronizer.addModelAdapter(first)
        XCTAssertTrue(synchronizer.canAddModelAdapter(first))
        XCTAssertFalse(synchronizer.canAddModelAdapter(second))
        XCTAssertEqual(synchronizer.modelAdapters.count, 1)
        XCTAssertTrue(database.deletedZoneIDs.isEmpty)
    }

    @BigSyncBackgroundActor
    func testSuspendedUploadPreparationCannotJoinANewerAttempt() async throws {
        let database = FakeCloudKitDatabase()
        let zoneID = CKRecordZone.ID(zoneName: "stale-upload-preparation")
        let record = CKRecord(
            recordType: "Item",
            recordID: CKRecord.ID(
                recordName: "Item.stale",
                zoneID: zoneID
            )
        )
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: [],
            uploadedByEntity: ["Item": [record]]
        )
        let gate = AsyncGate()
        let enteredPreparation = expectation(
            description: "old upload preparation suspended"
        )
        adapter.recordsToUploadHandler = {
            enteredPreparation.fulfill()
            await gate.wait()
        }
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(adapter)

        let oldUpload = Task { @BigSyncBackgroundActor in
            try await synchronizer.uploadRecordsIfNeeded(
                adapter: adapter,
                restrictedToEntityType: nil
            )
        }
        await fulfillment(of: [enteredPreparation], timeout: 1)

        synchronizer.cancelSynchronization()
        synchronizer.cancelSync = false
        await gate.open()

        do {
            try await oldUpload.value
            XCTFail("Expected the stale upload attempt to be rejected")
        } catch is CancellationError {
        } catch {
            XCTFail("Unexpected error: \(error)")
        }
        XCTAssertTrue(database.modifyRecordsAtomicValues.isEmpty)
    }

    @BigSyncBackgroundActor
    func testSynchronizationAccountSwitchDurablyRequestsAdapterReconciliation()
    async throws {
        let database = FakeCloudKitDatabase()
        database.accountIdentifier = "account-a"
        let store = DictionaryKeyValueStore()
        let synchronizer = makeSynchronizer(
            database: database,
            keyValueStore: store,
            accountIdentifierProvider: { database.accountIdentifier }
        )
        let adapter = FakeModelAdapter(
            zoneID: CKRecordZone.ID(
                zoneName: "account-adoption",
                ownerName: CKCurrentUserDefaultName
            ),
            priorities: []
        )
        synchronizer.addModelAdapter(adapter)

        try await synchronizer._test_validateSynchronizationAccount()
        database.accountIdentifier = "account-b"
        // Exercise account replacement directly. Posting a notification here
        // would also start an automatic drain competing with this validation.
        // The subscription test below covers the observer-owned restart.
        try await synchronizer._test_validateSynchronizationAccount()

        // Account validation must not erase tracking outside the provenance
        // migration. It durably requests server-first reconciliation; the
        // next synchronization attempt performs the adapter reset/capture.
        XCTAssertFalse(adapter.events.contains("resetSyncCaches"))
        let migration = try XCTUnwrap(store.propertyListEntries.first(where: {
            $0.key.contains("ChangeFeedMigration.v3")
        })?.value)
        XCTAssertEqual(migration["phase"] as? String, "requested")
        XCTAssertEqual(migration["mode"] as? String, "serverReconciliation")
        XCTAssertFalse(synchronizer.cancelledDueToUnauthentication)
    }

    @BigSyncBackgroundActor
    func testAccountChangeDuringReplacementConfirmationLeavesValidationRequired()
    async throws {
        let database = FakeCloudKitDatabase()
        let enteredConfirmation = expectation(description: "replacement confirmation entered")
        let observerFinished = expectation(description: "account-change observer finished")
        let validationFinished = expectation(description: "superseded validation finished")
        let releaseConfirmation = AsyncGate()
        let identifiers = GatedAccountIdentifierSequence(
            ["account-a", "account-b", "account-b", "account-c"],
            gatedCall: 3,
            enteredConfirmation: enteredConfirmation,
            releaseGate: releaseConfirmation
        )
        let synchronizer = makeSynchronizer(
            database: database,
            accountIdentifierProvider: { await identifiers.next() }
        )
        // This unit test owns validation explicitly. With an adapter attached,
        // the notification observer also starts a drain: its cancel and begin
        // each rotate the attempt ID, so observing one rotation is not a
        // completion barrier. Test that restart separately below.
        XCTAssertTrue(synchronizer.modelAdapters.isEmpty)
        synchronizer._testAccountChangeObserverDidFinishHandler = {
            observerFinished.fulfill()
        }
        try await synchronizer._test_validateSynchronizationAccount()
        XCTAssertFalse(synchronizer.accountValidationRequired)

        let validation = Task { @BigSyncBackgroundActor in
            defer { validationFinished.fulfill() }
            do {
                try await synchronizer._test_validateSynchronizationAccount()
                XCTFail("Expected the superseded validation to be cancelled")
            } catch is CancellationError {
                XCTAssertFalse(Task.isCancelled, "Authority supersession must reject an uncancelled task")
            } catch {
                XCTFail("Unexpected validation error: \(error)")
            }
        }
        addTeardownBlock {
            validation.cancel()
            await releaseConfirmation.open()
            await validation.value
        }
        await fulfillment(of: [enteredConfirmation], timeout: 2)

        NotificationCenter.default.post(name: .CKAccountChanged, object: nil)
        await fulfillment(of: [observerFinished], timeout: 2)
        await releaseConfirmation.open()
        await fulfillment(of: [validationFinished], timeout: 2)

        // A stale confirmation must neither publish account-b nor clear the
        // requirement for a fresh validation of the newly reported account.
        XCTAssertTrue(synchronizer.accountValidationRequired)
        XCTAssertEqual(
            synchronizer.keyValueStore.object(
                forKey: synchronizer.durableStateKey("CloudKitAccountIdentifier")
            ) as? String,
            "account-a"
        )
        try await synchronizer._test_validateSynchronizationAccount()
        XCTAssertFalse(synchronizer.accountValidationRequired)
        XCTAssertEqual(
            synchronizer.keyValueStore.object(
                forKey: synchronizer.durableStateKey("CloudKitAccountIdentifier")
            ) as? String,
            "account-c"
        )
        XCTAssertEqual(database.subscriptionFetchCount, 0)
        XCTAssertEqual(database.databaseChangeFetchCount, 0)
    }

    @BigSyncBackgroundActor
    func testReplacementConfirmationRejectsSynchronousPoisonWithoutAttemptRotation()
    async throws {
        let entered = expectation(description: "replacement confirmation suspended")
        let finished = expectation(description: "poisoned validation finished")
        let release = AsyncGate()
        let identifiers = GatedAccountIdentifierSequence(
            ["account-a", "account-b", "account-b", "account-c"],
            gatedCall: 3,
            enteredConfirmation: entered,
            releaseGate: release
        )
        let synchronizer = makeSynchronizer(
            accountIdentifierProvider: { await identifiers.next() }
        )
        try await synchronizer._test_validateSynchronizationAccount()
        let attemptID = synchronizer.synchronizationAttemptID
        let validation = Task { @BigSyncBackgroundActor in
            defer { finished.fulfill() }
            do {
                try await synchronizer._test_validateSynchronizationAccount()
                XCTFail("Synchronous poison must reject the suspended confirmation")
            } catch is CancellationError {
                XCTAssertFalse(Task.isCancelled)
            } catch {
                XCTFail("Unexpected validation error: \(error)")
            }
        }
        addTeardownBlock {
            validation.cancel()
            await release.open()
            await validation.value
        }
        await fulfillment(of: [entered], timeout: 2)
        // Exercise the synchronous half of notification delivery in isolation.
        // No cancel/begin call rotates the attempt ID and masks the fence check.
        synchronizer.accountScopeAuthorityFence.poison()
        XCTAssertEqual(synchronizer.synchronizationAttemptID, attemptID)
        await release.open()
        await fulfillment(of: [finished], timeout: 2)
        XCTAssertEqual(synchronizer.synchronizationAttemptID, attemptID)
        XCTAssertNil(try synchronizer.accountScopeLease())
        XCTAssertEqual(
            synchronizer.keyValueStore.object(
                forKey: synchronizer.durableStateKey("CloudKitAccountIdentifier")
            ) as? String,
            "account-a",
            "A stale confirmation must not publish its durable account marker"
        )
        try await synchronizer._test_validateSynchronizationAccount()
        XCTAssertFalse(synchronizer.accountValidationRequired)
        XCTAssertEqual(
            synchronizer.keyValueStore.object(
                forKey: synchronizer.durableStateKey("CloudKitAccountIdentifier")
            ) as? String,
            "account-c"
        )
    }

    @BigSyncBackgroundActor
    func testAccountChangeRestartRejectsIntermediateValidationAttempt()
    async throws {
        let enteredInvalidation = expectation(description: "observer invalidation suspended")
        let enteredValidation = expectation(description: "intermediate validation suspended")
        let observerFinished = expectation(description: "account-change observer finished")
        let validationFinished = expectation(description: "intermediate validation rejected")
        let releaseInvalidation = AsyncGate()
        let releaseValidation = AsyncGate()
        let identifiers = GatedAccountIdentifierSequence(
            ["account-a", "account-b", "account-b"],
            gatedCall: 2,
            enteredConfirmation: enteredValidation,
            releaseGate: releaseValidation
        )
        let synchronizer = makeSynchronizer(
            accountIdentifierProvider: { await identifiers.next() }
        )
        synchronizer.addModelAdapter(FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "account-change-restart-race"),
            priorities: []
        ))
        synchronizer.accountScopeInvalidationHandler = { reason in
            if reason == .accountChanged {
                enteredInvalidation.fulfill()
                await releaseInvalidation.wait()
            }
        }
        synchronizer._testAccountChangeObserverDidFinishHandler = {
            observerFinished.fulfill()
        }
        addTeardownBlock { @BigSyncBackgroundActor in
            // Prevent a still-suspended observer from starting work after a
            // timeout, then release every gate and retire any active drain.
            synchronizer.cancelSynchronization()
            synchronizer.modelAdapterDictionary.removeAll()
            await releaseInvalidation.open()
            await releaseValidation.open()
            await synchronizer.cancelSynchronizationAndWait()
        }
        try await synchronizer._test_validateSynchronizationAccount()
        let originalAttemptID = synchronizer.synchronizationAttemptID

        NotificationCenter.default.post(name: .CKAccountChanged, object: nil)
        await fulfillment(of: [enteredInvalidation], timeout: 2)
        let intermediateAttemptID = synchronizer.synchronizationAttemptID
        XCTAssertNotEqual(intermediateAttemptID, originalAttemptID)
        XCTAssertFalse(synchronizer.syncing)

        let validation = Task { @BigSyncBackgroundActor in
            defer { validationFinished.fulfill() }
            do {
                try await synchronizer._test_validateSynchronizationAccount()
                XCTFail("An intermediate attempt must not survive the observer restart")
            } catch is CancellationError {
                XCTAssertFalse(Task.isCancelled, "Authority supersession must reject an uncancelled task")
            } catch {
                XCTFail("Unexpected validation error: \(error)")
            }
        }
        addTeardownBlock {
            validation.cancel()
            // Teardown blocks run in reverse order. Release this task's gate
            // here before joining it, rather than relying on the earlier
            // observer cleanup block to release the gate later.
            await releaseValidation.open()
            await validation.value
        }
        await fulfillment(of: [enteredValidation], timeout: 2)

        // Force the precise formerly flaky ordering: the probe captured the
        // cancellation ID before the observer resumed and called begin.
        await releaseInvalidation.open()
        await fulfillment(of: [observerFinished], timeout: 2)
        XCTAssertNotEqual(synchronizer.synchronizationAttemptID, intermediateAttemptID)
        await releaseValidation.open()
        await fulfillment(of: [validationFinished], timeout: 2)
    }

    @BigSyncBackgroundActor
    func testSynchronizationAccountSwitchRecreatesDatabaseSubscription()
    async throws {
        let database = FakeCloudKitDatabase()
        database.accountIdentifier = "account-a"
        let synchronizer = makeSynchronizer(
            database: database,
            accountIdentifierProvider: { database.accountIdentifier }
        )
        synchronizer.addModelAdapter(FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "account-subscription-rebuild"),
            priorities: []
        ))

        try await synchronizer._test_validateSynchronizationAccount()
        try await synchronizer.subscribeForChangesInDatabase()
        XCTAssertEqual(database.savedSubscriptionCount, 1)

        let replacementSubscriptionSaved = expectation(
            description: "replacement account subscription saved"
        )
        database.subscriptionSaveHandler = { saveCount in
            if saveCount == 2 {
                replacementSubscriptionSaved.fulfill()
            }
        }
        database.accountIdentifier = "account-b"
        NotificationCenter.default.post(name: .CKAccountChanged, object: nil)
        await fulfillment(of: [replacementSubscriptionSaved], timeout: 2)

        XCTAssertEqual(database.savedSubscriptionCount, 2)
        database.subscriptionSaveHandler = nil
        await synchronizer.cancelSynchronizationAndWait()
    }

    func testCloudKitAccountAvailabilityGateStartsImmediatelyWhenAvailable() async {
        let gate = CloudKitAccountAvailabilityGate { identifier in
            XCTAssertEqual(identifier, "iCloud.test")
            return .available
        }

        let availability = await gate.availability(for: "iCloud.test")
        XCTAssertEqual(availability, .available)
    }

    func testHandledMutationRetryBudgetIsExactPerPreparedGeneration() throws {
        let zoneID = CKRecordZone.ID(zoneName: "retry-generation-zone")
        let recordID = CKRecord.ID(
            recordName: "Bookmark.retry-generation",
            zoneID: zoneID
        )
        let first = PreparedMutationRetryKey(
            recordID: recordID,
            generation: "generation-1"
        )
        let second = PreparedMutationRetryKey(
            recordID: recordID,
            generation: "generation-2"
        )
        var budget = HandledMutationRetryBudget()

        try budget.register(
            first,
            maximumPerGeneration: 1,
            maximumPerDrain: 2
        )
        XCTAssertThrowsError(try budget.register(
            first,
            maximumPerGeneration: 1,
            maximumPerDrain: 2
        )) { error in
            XCTAssertEqual(
                error as? BigSyncHandledMutationRetryError,
                .generationBudgetExceeded(first)
            )
        }

        try budget.register(
            second,
            maximumPerGeneration: 1,
            maximumPerDrain: 2
        )
        XCTAssertEqual(budget.totalAttempts, 2)
    }

    func testHandledMutationRetryBudgetCapsSuccessiveGenerationsPerDrain()
    throws {
        let zoneID = CKRecordZone.ID(zoneName: "retry-drain-zone")
        let recordID = CKRecord.ID(
            recordName: "Bookmark.retry-drain",
            zoneID: zoneID
        )
        var budget = HandledMutationRetryBudget()

        for generation in 0..<3 {
            let key = PreparedMutationRetryKey(
                recordID: recordID,
                generation: "generation-\(generation)"
            )
            if generation < 2 {
                try budget.register(
                    key,
                    maximumPerGeneration: 1,
                    maximumPerDrain: 2
                )
            } else {
                XCTAssertThrowsError(try budget.register(
                    key,
                    maximumPerGeneration: 1,
                    maximumPerDrain: 2
                )) { error in
                    XCTAssertEqual(
                        error as? BigSyncHandledMutationRetryError,
                        .drainBudgetExceeded
                    )
                }
            }
        }
    }

    @BigSyncBackgroundActor
    func testDeletingUnknownCloudKitItemIsAcknowledgedAsAlreadyDeleted() async throws {
        let database = FakeCloudKitDatabase()
        database.reportsDeletedRecordsAsUnknownItems = true
        let zoneID = CKRecordZone.ID(
            zoneName: "unknown-deletion-zone",
            ownerName: CKCurrentUserDefaultName
        )
        let recordID = CKRecord.ID(
            recordName: "Bookmark.missing",
            zoneID: zoneID
        )
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: ["Bookmark"],
            deletedByEntity: ["Bookmark": [recordID]]
        )
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(adapter)

        try await synchronizer.synchronizeAdapter(adapter)

        XCTAssertTrue(adapter.events.contains("didDelete:Bookmark.missing"))
    }

    @BigSyncBackgroundActor
    func testDeleteServerConflictImportsServerRecordThenRetriesTombstone() async throws {
        let database = FakeCloudKitDatabase()
        let zoneID = CKRecordZone.ID(zoneName: "delete-conflict-zone")
        let recordID = CKRecord.ID(recordName: "Bookmark.conflict", zoneID: zoneID)
        let serverRecord = CKRecord(recordType: "Bookmark", recordID: recordID)
        database.partialDeleteErrorsOnceByRecordID[recordID] = NSError(
            domain: CKErrorDomain,
            code: CKError.serverRecordChanged.rawValue,
            userInfo: [CKRecordChangedErrorServerRecordKey: serverRecord]
        )
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: ["Bookmark"],
            deletedByEntity: ["Bookmark": [recordID]]
        )
        adapter.repeatsPreparedDeletions = true
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(adapter)

        try await synchronizer.synchronizeAdapter(adapter)

        XCTAssertTrue(adapter.events.contains("save:Bookmark"))
        XCTAssertTrue(adapter.events.contains("persist"))
        XCTAssertTrue(adapter.events.contains("didDelete:Bookmark.conflict"))
        XCTAssertEqual(database.modifyRecordsOperationCount, 2)
        XCTAssertEqual(database.modifyRecordsAtomicValues, [false, false])
        XCTAssertEqual(
            database.modifyRecordsSavePolicies,
            [.ifServerRecordUnchanged, .ifServerRecordUnchanged]
        )
    }

    @BigSyncBackgroundActor
    func testRepeatedDeleteServerConflictStopsAfterBoundedRetries() async {
        let database = FakeCloudKitDatabase()
        let zoneID = CKRecordZone.ID(zoneName: "bounded-delete-conflict-zone")
        let recordID = CKRecord.ID(recordName: "Bookmark.conflict", zoneID: zoneID)
        let serverRecord = CKRecord(recordType: "Bookmark", recordID: recordID)
        database.partialDeleteErrorsByRecordID[recordID] = NSError(
            domain: CKErrorDomain,
            code: CKError.serverRecordChanged.rawValue,
            userInfo: [CKRecordChangedErrorServerRecordKey: serverRecord]
        )
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: [],
            deletedByEntity: ["Bookmark": [recordID]]
        )
        adapter.repeatsPreparedDeletions = true
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(adapter)

        do {
            try await synchronizer.synchronizeAdapter(adapter)
            XCTFail("Expected the repeated deletion conflict retry ceiling")
        } catch let error as CKError {
            XCTAssertEqual(error.code, .partialFailure)
        } catch {
            XCTFail("Unexpected error: \(error)")
        }

        XCTAssertEqual(database.modifyRecordsOperationCount, 6)
        XCTAssertEqual(adapter.events.filter { $0 == "save:Bookmark" }.count, 5)
        XCTAssertFalse(adapter.events.contains(where: { $0.hasPrefix("didDelete:") }))
    }

    @BigSyncBackgroundActor
    func testMixedPartialUploadFailureDoesNotDiscardTheUnresolvedError() async throws {
        let database = FakeCloudKitDatabase()
        let zoneID = CKRecordZone.ID(
            zoneName: "mixed-partial-zone",
            ownerName: CKCurrentUserDefaultName
        )
        let missing = makeRecord(type: "Bookmark", id: "missing", zoneID: zoneID)
        let unavailable = makeRecord(type: "Bookmark", id: "unavailable", zoneID: zoneID)
        database.partialSaveErrorsByRecordID = [
            missing.recordID: NSError(
                domain: CKErrorDomain,
                code: CKError.unknownItem.rawValue
            ),
            unavailable.recordID: NSError(
                domain: CKErrorDomain,
                code: CKError.networkFailure.rawValue
            ),
        ]
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: ["Bookmark"],
            uploadedByEntity: ["Bookmark": [missing, unavailable]]
        )
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(adapter)

        do {
            try await synchronizer.synchronizeAdapter(adapter)
            XCTFail("Expected the unresolved per-record failure to propagate")
        } catch {
            XCTAssertTrue(
                adapter.events.contains("deleteTracking:Bookmark.missing")
            )
            XCTAssertFalse(
                adapter.events.contains(where: { $0.hasPrefix("didUpload:") })
            )
        }
    }

    @BigSyncBackgroundActor
    func testServerConflictIsImportedBeforeUploadRetry() async throws {
        let database = FakeCloudKitDatabase()
        // Pin the per-record result contract: successful records must be
        // acknowledged independently from failures in the same batch.
        let zoneID = CKRecordZone.ID(
            zoneName: "conflict-zone",
            ownerName: CKCurrentUserDefaultName
        )
        let clientRecord = makeRecord(type: "Bookmark", id: "conflict", zoneID: zoneID)
        let serverRecord = makeRecord(type: "Bookmark", id: "conflict", zoneID: zoneID)
        let successfulRecord = makeRecord(
            type: "Bookmark",
            id: "successful",
            zoneID: zoneID
        )
        database.partialSaveErrorsByRecordID = [
            clientRecord.recordID: NSError(
                domain: CKErrorDomain,
                code: CKError.serverRecordChanged.rawValue,
                userInfo: [CKRecordChangedErrorServerRecordKey: serverRecord]
            )
        ]
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: ["Bookmark"],
            uploadedByEntity: [
                "Bookmark": [clientRecord, successfulRecord]
            ]
        )
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(adapter)

        try await synchronizer.synchronizeAdapter(adapter)

        XCTAssertTrue(adapter.events.contains("save:Bookmark"))
        XCTAssertTrue(adapter.events.contains("persist"))
        XCTAssertTrue(
            adapter.events.contains("didUpload:Bookmark.successful")
        )
        XCTAssertEqual(database.modifyRecordsAtomicValues, [false])
        XCTAssertEqual(
            database.modifyRecordsSavePolicies,
            [.ifServerRecordUnchanged]
        )
    }

    @BigSyncBackgroundActor
    func testRepeatedServerConflictStopsAfterBoundedRetries() async {
        let database = FakeCloudKitDatabase()
        let zoneID = CKRecordZone.ID(zoneName: "bounded-conflict-zone")
        let clientRecord = makeRecord(
            type: "Bookmark",
            id: "conflict",
            zoneID: zoneID
        )
        let serverRecord = makeRecord(
            type: "Bookmark",
            id: "conflict",
            zoneID: zoneID
        )
        database.partialSaveErrorsByRecordID[clientRecord.recordID] = NSError(
            domain: CKErrorDomain,
            code: CKError.serverRecordChanged.rawValue,
            userInfo: [CKRecordChangedErrorServerRecordKey: serverRecord]
        )
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: [],
            uploadedByEntity: ["Bookmark": [clientRecord]]
        )
        adapter.repeatsPreparedUploads = true
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(adapter)

        do {
            try await synchronizer.synchronizeAdapter(adapter)
            XCTFail("Expected the repeated conflict retry ceiling")
        } catch let error as CKError {
            XCTAssertEqual(error.code, .partialFailure)
        } catch {
            XCTFail("Unexpected error: \(error)")
        }

        XCTAssertEqual(database.modifyRecordsOperationCount, 6)
        XCTAssertEqual(
            adapter.events.filter { $0 == "save:Bookmark" }.count,
            5
        )
    }

    @BigSyncBackgroundActor
    func testRepeatedServerConflictCannotRestartAnOuterUploadLoop() async {
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let zoneID = CKRecordZone.ID(zoneName: "bounded-full-sync-conflict")
        let clientRecord = makeRecord(
            type: "Bookmark",
            id: "conflict",
            zoneID: zoneID
        )
        let serverRecord = makeRecord(
            type: "Bookmark",
            id: "conflict",
            zoneID: zoneID
        )
        database.partialSaveErrorsByRecordID[clientRecord.recordID] = NSError(
            domain: CKErrorDomain,
            code: CKError.serverRecordChanged.rawValue,
            userInfo: [CKRecordChangedErrorServerRecordKey: serverRecord]
        )
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: [],
            uploadedByEntity: ["Bookmark": [clientRecord]]
        )
        adapter.repeatsPreparedUploads = true
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(adapter)

        do {
            _ = try await synchronizer.synchronize()
            XCTFail("Expected the bounded conflict to fail the run")
        } catch let error as CKError {
            XCTAssertEqual(error.code, .partialFailure)
        } catch {
            XCTFail("Unexpected error: \(error)")
        }

        XCTAssertEqual(database.modifyRecordsOperationCount, 6)
        XCTAssertFalse(synchronizer.syncing)
    }

    @BigSyncBackgroundActor
    func testRepeatedConflictPreservesDurableJournalGeneration() async throws {
        let fixture = try await makeJournaledZoneFixture(
            id: "bounded-real-journal-conflict"
        )
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let recordID = CKRecord.ID(
            recordName: fixture.recordName,
            zoneID: fixture.adapter.recordZoneID
        )
        let serverRecord = CKRecord(
            recordType: BigSyncTrackedObject.className(),
            recordID: recordID
        )
        let now = Date()
        serverRecord["createdAt"] = now as CKRecordValue
        serverRecord["modifiedAt"] = now as CKRecordValue
        serverRecord["explicitlyModifiedAt"] = now as CKRecordValue
        serverRecord["isDeleted"] = false as CKRecordValue
        serverRecord["tags"] = ["stale-server"] as CKRecordValue
        database.partialSaveErrorsByRecordID[recordID] = NSError(
            domain: CKErrorDomain,
            code: CKError.serverRecordChanged.rawValue,
            userInfo: [CKRecordChangedErrorServerRecordKey: serverRecord]
        )
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(fixture.adapter)

        do {
            _ = try await synchronizer.synchronize()
            XCTFail("Expected bounded conflict failure")
        } catch let error as CKError {
            XCTAssertEqual(error.code, .partialFailure)
        } catch {
            XCTFail("Unexpected error: \(error)")
        }

        await fixture.targetRealm.asyncRefresh()
        XCTAssertEqual(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: fixture.recordName
            )?.generation,
            fixture.generation
        )
        XCTAssertEqual(database.modifyRecordsOperationCount, 6)
    }

    @BigSyncBackgroundActor
    func testRepeatedDeleteConflictPreservesJournaledTombstoneGeneration() async throws {
        let fixture = try await makeJournaledZoneFixture(
            id: "bounded-journaled-delete-conflict"
        )
        let objectID = "bounded-journaled-delete-conflict"
        try await fixture.targetRealm.asyncWrite {
            let object = try XCTUnwrap(
                fixture.targetRealm.object(
                    ofType: BigSyncTrackedObject.self,
                    forPrimaryKey: objectID
                )
            )
            object.isDeleted = true
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let tombstoneGeneration = try XCTUnwrap(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: fixture.recordName
            )?.generation
        )
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let recordID = CKRecord.ID(
            recordName: fixture.recordName,
            zoneID: fixture.adapter.recordZoneID
        )
        let serverRecord = CKRecord(
            recordType: BigSyncTrackedObject.className(),
            recordID: recordID
        )
        let now = Date()
        serverRecord["createdAt"] = now as CKRecordValue
        serverRecord["modifiedAt"] = now as CKRecordValue
        serverRecord["explicitlyModifiedAt"] = now as CKRecordValue
        serverRecord["isDeleted"] = false as CKRecordValue
        database.partialDeleteErrorsByRecordID[recordID] = NSError(
            domain: CKErrorDomain,
            code: CKError.serverRecordChanged.rawValue,
            userInfo: [CKRecordChangedErrorServerRecordKey: serverRecord]
        )
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(fixture.adapter)

        do {
            _ = try await synchronizer.synchronize()
            XCTFail("Expected bounded deletion conflict failure")
        } catch let error as CKError {
            XCTAssertEqual(error.code, .partialFailure)
        } catch {
            XCTFail("Unexpected error: \(error)")
        }

        await fixture.targetRealm.asyncRefresh()
        XCTAssertTrue(
            fixture.targetRealm.object(
                ofType: BigSyncTrackedObject.self,
                forPrimaryKey: objectID
            )?.isDeleted == true
        )
        XCTAssertEqual(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: fixture.recordName
            )?.generation,
            tombstoneGeneration
        )
        XCTAssertEqual(database.modifyRecordsOperationCount, 6)
    }

    @BigSyncBackgroundActor
    func testDeleteConflictRebasesOnlyTombstoneSystemMetadata() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "delete-conflict-metadata-rebase",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        _ = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )
        let initialUpload = try await fixture.adapter.preparedRecordsToUpload(
            limit: 1,
            restrictedToEntityType: nil
        )
        let uploaded = try XCTUnwrap(initialUpload.first)
        try await fixture.adapter.didUpload(
            savedRecords: [uploaded.record],
            matchingGenerations: [
                uploaded.record.recordID.recordName:
                    try XCTUnwrap(uploaded.generation),
            ]
        )

        try await fixture.targetRealm.asyncWrite {
            object.isDeleted = true
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        _ = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )
        let preparedDeletions = try await fixture.adapter
            .preparedRecordDeletions(
                limit: 1,
                restrictedToEntityType: nil
            )
        let deletion = try XCTUnwrap(preparedDeletions.first)
        let generation = try XCTUnwrap(deletion.generation)
        let persistenceRealm = try XCTUnwrap(
            fixture.adapter.realmProvider?.persistenceRealm
        )
        try await persistenceRealm.asyncWrite {
            let tracked = try XCTUnwrap(persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: deletion.recordID.recordName
            ))
            tracked.encodedRecord = nil
        }
        let serverRecord = CKRecord(
            recordType: BigSyncTrackedObject.className(),
            recordID: deletion.recordID
        )

        try await fixture.adapter.rebasePendingDeletionMetadata(
            using: [serverRecord],
            matchingPreparedGenerations: [
                deletion.recordID.recordName: generation,
            ]
        )

        persistenceRealm.refresh()
        await fixture.targetRealm.asyncRefresh()
        let tracked = try XCTUnwrap(persistenceRealm.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: deletion.recordID.recordName
        ))
        XCTAssertNotNil(tracked.encodedRecord)
        XCTAssertEqual(tracked.entityState, .deletedLocally)
        XCTAssertEqual(tracked.pendingGeneration, generation)
        XCTAssertTrue(object.isDeleted)
        XCTAssertEqual(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: deletion.recordID.recordName
            )?.generation,
            generation
        )
    }

    @BigSyncBackgroundActor
    func testSuccessfulFullBatchGrowsOnlyOncePerDrain() async throws {
        let database = FakeCloudKitDatabase()
        let zoneID = CKRecordZone.ID(zoneName: "single-batch-growth-zone")
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: [],
            uploadedByEntity: [
                "Bookmark": [
                    makeRecord(type: "Bookmark", id: "one", zoneID: zoneID)
                ]
            ]
        )
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.batchSize = 1
        synchronizer.addModelAdapter(adapter)

        try await synchronizer.synchronizeAdapter(adapter)

        XCTAssertEqual(synchronizer.batchSize, 2)
        XCTAssertEqual(database.modifyRecordsOperationCount, 1)
    }

    @BigSyncBackgroundActor
    func testExplicitSynchronizationCancelsDelayedStartupSynchronization() async {
        let backgroundActor = BigSyncBackgroundActor()
        backgroundActor._test_scheduleDormantInitialSynchronization()

        XCTAssertTrue(
            backgroundActor._test_hasScheduledInitialSynchronization
        )
        let result = await backgroundActor.synchronizeCloudKit()
        XCTAssertNil(result)
        XCTAssertFalse(
            backgroundActor._test_hasScheduledInitialSynchronization
        )
    }

    @BigSyncBackgroundActor
    func testSuccessfulSynchronizationRunsConfiguredCompletionHandler()
    async {
        let recorder = SynchronizationResultRecorder()
        let actor = BigSyncBackgroundActor()
        let synchronizer = makeSynchronizer()
        synchronizer.addModelAdapter(FakeModelAdapter(
            zoneID: synchronizer.recordZoneID,
            priorities: []
        ))
        actor._test_installSynchronizer(
            synchronizer,
            performsAccountAvailabilityPreflight: false,
            synchronizationCompletionHandler: { result in
                await recorder.record(result)
            }
        )

        let result = await actor.synchronizeCloudKit()
        let receivedResult = await recorder.value()

        XCTAssertNotNil(result)
        XCTAssertEqual(receivedResult, result)
    }

    func testCloudKitAccountAvailabilityGateDefersUnavailableAndFailedStatuses() async {
        let unavailableGate = CloudKitAccountAvailabilityGate { _ in .unavailable(.noAccount) }
        let failedGate = CloudKitAccountAvailabilityGate { _ in .failed }

        let unavailable = await unavailableGate.availability(for: "iCloud.test")
        let failed = await failedGate.availability(for: "iCloud.test")
        XCTAssertEqual(unavailable, .unavailable(.noAccount))
        XCTAssertEqual(failed, .failed)
    }

    @BigSyncBackgroundActor
    func testFailedAccountPreflightSchedulesADeferredRetry() async {
        let gate = CloudKitAccountAvailabilityGate { _ in .failed }
        let actor = BigSyncBackgroundActor(accountAvailabilityGate: gate)
        actor._test_installSynchronizer(makeSynchronizer())

        let result = await actor.synchronizeCloudKit()

        XCTAssertNil(result)
        XCTAssertTrue(actor._test_hasScheduledAccountAvailabilityRetry)

        await actor.cancelSynchronization()
        XCTAssertFalse(actor._test_hasScheduledAccountAvailabilityRetry)
    }

    @BigSyncBackgroundActor
    func testTemporarilyUnavailableAccountWaitsForAccountChangeWithoutPolling()
    async {
        let gate = CloudKitAccountAvailabilityGate { _ in
            .unavailable(.temporarilyUnavailable)
        }
        let actor = BigSyncBackgroundActor(accountAvailabilityGate: gate)
        actor._test_installSynchronizer(makeSynchronizer())

        let result = await actor.synchronizeCloudKit()

        XCTAssertNil(result)
        XCTAssertFalse(actor._test_hasScheduledAccountAvailabilityRetry)
        await actor.cancelSynchronization()
    }

    @BigSyncBackgroundActor
    func testLifecycleSynchronizationReturnsAtHardDeadline() async {
        let gate = CloudKitAccountAvailabilityGate { _ in
            try? await Task.sleep(nanoseconds: 60_000_000_000)
            return .available
        }
        let actor = BigSyncBackgroundActor(accountAvailabilityGate: gate)
        actor._test_installSynchronizer(makeSynchronizer())

        let startedAt = ContinuousClock.now
        let result = await actor.synchronizeCloudKit(
            deadlineNanoseconds: 1_000_000
        )

        XCTAssertNil(result)
        XCTAssertLessThan(startedAt.duration(to: .now), .seconds(1))
    }

    func testCloudKitAccountAvailabilityGateReevaluatesEveryRequest() async {
        actor StatusSequence {
            var statuses: [CloudKitAccountAvailability] = [.unavailable(.couldNotDetermine), .available]

            func next() -> CloudKitAccountAvailability {
                statuses.removeFirst()
            }
        }

        let statuses = StatusSequence()
        let gate = CloudKitAccountAvailabilityGate { _ in await statuses.next() }

        let initiallyUnavailable = await gate.availability(for: "iCloud.test")
        let subsequentlyAvailable = await gate.availability(for: "iCloud.test")
        XCTAssertEqual(initiallyUnavailable, .unavailable(.couldNotDetermine))
        XCTAssertEqual(subsequentlyAvailable, .available)
    }

    @BigSyncBackgroundActor
    func testPrioritizedRemoteChangesAreProcessedInConfiguredOrderBeforeUnprioritized() async throws {
        let zoneID = CKRecordZone.ID(zoneName: "priority-zone", ownerName: CKCurrentUserDefaultName)
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: ["Bookmark", "HistoryRecord"]
        )
        let synchronizer = makeSynchronizer()
        synchronizer.addModelAdapter(adapter)

        let processor = synchronizer.changeRequestProcessor
        processor.clearErrors()
        processor.addFetchedChangeRequest(ChangeRequest(downloadedRecord: makeRecord(type: "Article", id: "1", zoneID: zoneID), deletedRecordID: nil, adapter: adapter))
        processor.addFetchedChangeRequest(ChangeRequest(downloadedRecord: nil, deletedRecordID: CKRecord.ID(recordName: "HistoryRecord.2", zoneID: zoneID), adapter: adapter))
        processor.addFetchedChangeRequest(ChangeRequest(downloadedRecord: makeRecord(type: "Bookmark", id: "3", zoneID: zoneID), deletedRecordID: nil, adapter: adapter))

        try await synchronizer.synchronizeAdapter(adapter)

        XCTAssertEqual(
            adapter.events.filter { $0.hasPrefix("save:") || $0.hasPrefix("deleteRemote:") },
            ["save:Bookmark", "deleteRemote:HistoryRecord.2", "save:Article"]
        )
    }

    @BigSyncBackgroundActor
    func testPriorityRemoteDeletionWinsBeforeLowerPriorityUploadAndUnprioritizedWork() async throws {
        let zoneID = CKRecordZone.ID(zoneName: "deletion-zone", ownerName: CKCurrentUserDefaultName)
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: ["Bookmark", "HistoryRecord"],
            uploadedByEntity: [
                "HistoryRecord": [makeRecord(type: "HistoryRecord", id: "10", zoneID: zoneID)],
                "Article": [makeRecord(type: "Article", id: "20", zoneID: zoneID)],
            ]
        )
        let synchronizer = makeSynchronizer()
        synchronizer.addModelAdapter(adapter)

        let processor = synchronizer.changeRequestProcessor
        processor.clearErrors()
        processor.addFetchedChangeRequest(ChangeRequest(downloadedRecord: nil, deletedRecordID: CKRecord.ID(recordName: "Bookmark.1", zoneID: zoneID), adapter: adapter))

        try await synchronizer.synchronizeAdapter(adapter)

        let deleteIndex = try XCTUnwrap(adapter.events.firstIndex(of: "deleteRemote:Bookmark.1"))
        let lowerPriorityUploadIndex = try XCTUnwrap(adapter.events.firstIndex(of: "recordsToUpload:HistoryRecord"))
        let unrestrictedUploadIndex = try XCTUnwrap(adapter.events.firstIndex(of: "recordsToUpload:Article"))
        XCTAssertLessThan(deleteIndex, lowerPriorityUploadIndex)
        XCTAssertLessThan(deleteIndex, unrestrictedUploadIndex)
    }

    @BigSyncBackgroundActor
    func testPrioritizedUploadsDrainOneEntityBeforeAdvancing() async throws {
        let zoneID = CKRecordZone.ID(zoneName: "upload-zone", ownerName: CKCurrentUserDefaultName)
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: ["Bookmark", "HistoryRecord"],
            uploadedByEntity: [
                "Bookmark": [
                    makeRecord(type: "Bookmark", id: "1", zoneID: zoneID),
                    makeRecord(type: "Bookmark", id: "2", zoneID: zoneID),
                ],
                "HistoryRecord": [
                    makeRecord(type: "HistoryRecord", id: "3", zoneID: zoneID),
                    makeRecord(type: "HistoryRecord", id: "4", zoneID: zoneID),
                ],
            ]
        )
        let synchronizer = makeSynchronizer()
        synchronizer.batchSize = 1
        synchronizer.addModelAdapter(adapter)

        try await synchronizer.synchronizeAdapter(adapter)

        let uploads = adapter.events.filter { $0.hasPrefix("didUpload:") }
        XCTAssertEqual(uploads, [
            "didUpload:Bookmark.1",
            "didUpload:Bookmark.2",
            "didUpload:HistoryRecord.3,HistoryRecord.4",
        ])
    }

    @BigSyncBackgroundActor
    func testPrioritizedDeletionsDrainOneEntityBeforeAdvancing() async throws {
        let zoneID = CKRecordZone.ID(zoneName: "delete-zone", ownerName: CKCurrentUserDefaultName)
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: ["Bookmark", "HistoryRecord"],
            deletedByEntity: [
                "Bookmark": [
                    CKRecord.ID(recordName: "Bookmark.1", zoneID: zoneID),
                    CKRecord.ID(recordName: "Bookmark.2", zoneID: zoneID),
                ],
                "HistoryRecord": [
                    CKRecord.ID(recordName: "HistoryRecord.3", zoneID: zoneID),
                    CKRecord.ID(recordName: "HistoryRecord.4", zoneID: zoneID),
                ],
            ]
        )
        let synchronizer = makeSynchronizer()
        synchronizer.batchSize = 1
        synchronizer.addModelAdapter(adapter)

        try await synchronizer.synchronizeAdapter(adapter)

        let deletions = adapter.events.filter { $0.hasPrefix("didDelete:") }
        XCTAssertEqual(deletions, [
            "didDelete:Bookmark.1",
            "didDelete:Bookmark.2",
            "didDelete:HistoryRecord.3,HistoryRecord.4",
        ])
    }

    @BigSyncBackgroundActor
    func testSkipsEmptyPriorityTypeAndProcessesNextAvailablePriority() async throws {
        let zoneID = CKRecordZone.ID(zoneName: "next-priority-zone", ownerName: CKCurrentUserDefaultName)
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: ["Bookmark", "HistoryRecord"]
        )
        let synchronizer = makeSynchronizer()
        synchronizer.addModelAdapter(adapter)

        let processor = synchronizer.changeRequestProcessor
        processor.clearErrors()
        processor.addFetchedChangeRequest(ChangeRequest(downloadedRecord: makeRecord(type: "HistoryRecord", id: "1", zoneID: zoneID), deletedRecordID: nil, adapter: adapter))

        try await synchronizer.synchronizeAdapter(adapter)

        XCTAssertFalse(adapter.events.contains("save:Bookmark"))
        XCTAssertTrue(adapter.events.contains("save:HistoryRecord"))
    }

    @BigSyncBackgroundActor
    func testPreparedUploadsUseUnrestrictedBehaviorAfterPriorityWorkIsExhausted() async throws {
        let zoneID = CKRecordZone.ID(zoneName: "wrapper-upload-zone", ownerName: CKCurrentUserDefaultName)
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: ["Bookmark"],
            uploadedByEntity: [
                "Article": [makeRecord(type: "Article", id: "1", zoneID: zoneID)],
            ]
        )
        let prepared = try await adapter.preparedRecordsToUpload(
            limit: 10,
            restrictedToEntityType: nil
        )
        XCTAssertEqual(prepared.map(\.record.recordType), ["Article"])
        XCTAssertEqual(prepared.map(\.record.recordID.recordName), ["Article.1"])
    }

    @BigSyncBackgroundActor
    func testPreparedDeletionsUseUnrestrictedBehaviorAfterPriorityWorkIsExhausted() async throws {
        let zoneID = CKRecordZone.ID(zoneName: "wrapper-delete-zone", ownerName: CKCurrentUserDefaultName)
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: ["Bookmark"],
            deletedByEntity: [
                "Article": [CKRecord.ID(recordName: "Article.1", zoneID: zoneID)],
            ]
        )
        let prepared = try await adapter.preparedRecordDeletions(
            limit: 10,
            restrictedToEntityType: nil
        )
        XCTAssertEqual(prepared.map(\.recordID.recordName), ["Article.1"])
    }

    @BigSyncBackgroundActor
    func testFetchedChangeProcessorUsesLargerBatchWithoutRepeatedHundredRecordSplits() async throws {
        let zoneID = CKRecordZone.ID(zoneName: "batch-zone", ownerName: CKCurrentUserDefaultName)
        let adapter = FakeModelAdapter(zoneID: zoneID, priorities: [])
        let synchronizer = makeSynchronizer()
        synchronizer.addModelAdapter(adapter)

        let processor = synchronizer.changeRequestProcessor
        processor.clearErrors()
        processor.fetchedChangeBatchSize = 300

        for index in 0..<250 {
            processor.addFetchedChangeRequest(
                ChangeRequest(
                    downloadedRecord: makeRecord(type: "Article", id: "\(index)", zoneID: zoneID),
                    deletedRecordID: nil,
                    adapter: adapter
                )
            )
        }

        try await synchronizer.synchronizeAdapter(adapter)

        XCTAssertEqual(adapter.savedBatchSizes, [250])
        XCTAssertEqual(adapter.events.filter { $0 == "persist" }.count, 1)
    }

    @BigSyncBackgroundActor
    func testFetchedChangeProcessorsDoNotShareQueues() async throws {
        let zoneID = CKRecordZone.ID(
            zoneName: "isolated-queue",
            ownerName: CKCurrentUserDefaultName
        )
        let adapter = FakeModelAdapter(zoneID: zoneID, priorities: [])
        let first = ChangeRequestProcessor()
        let second = ChangeRequestProcessor()
        first.addFetchedChangeRequest(
            ChangeRequest(
                downloadedRecord: makeRecord(type: "Article", id: "1", zoneID: zoneID),
                deletedRecordID: nil,
                adapter: adapter
            )
        )

        try await second.finishProcessing(for: adapter)
        XCTAssertTrue(adapter.savedBatchSizes.isEmpty)

        try await first.finishProcessing(for: adapter)
        XCTAssertEqual(adapter.savedBatchSizes, [1])
    }

    @BigSyncBackgroundActor
    func testCancelledFetchedBatchCannotReenterNewRun() async throws {
        let zoneID = CKRecordZone.ID(
            zoneName: "cancelled-batch",
            ownerName: CKCurrentUserDefaultName
        )
        let adapter = FakeModelAdapter(zoneID: zoneID, priorities: [])
        let processor = ChangeRequestProcessor()
        let oldRunID = await processor.beginRun()
        let enteredSave = expectation(description: "old run entered save")
        let gate = AsyncGate()
        adapter.saveChangesHandler = {
            enteredSave.fulfill()
            await gate.wait()
            try Task.checkCancellation()
        }
        processor.addFetchedChangeRequest(
            ChangeRequest(
                downloadedRecord: makeRecord(
                    type: "OldAccountRecord",
                    id: "old",
                    zoneID: zoneID
                ),
                deletedRecordID: nil,
                adapter: adapter,
                runID: oldRunID
            )
        )

        let oldProcessing = Task { @BigSyncBackgroundActor in
            try await processor.finishProcessing(for: adapter)
        }
        await fulfillment(of: [enteredSave], timeout: 1)

        let newRun = Task { @BigSyncBackgroundActor in
            await processor.beginRun()
        }
        await Task.yield()
        await gate.open()
        let newRunID = await newRun.value
        processor.addFetchedChangeRequest(
            ChangeRequest(
                downloadedRecord: makeRecord(
                    type: "NewAccountRecord",
                    id: "new",
                    zoneID: zoneID
                ),
                deletedRecordID: nil,
                adapter: adapter,
                runID: newRunID
            )
        )
        _ = try? await oldProcessing.value
        adapter.saveChangesHandler = nil

        try await processor.finishProcessing(for: adapter)
        XCTAssertEqual(
            adapter.events.filter { $0 == "save:OldAccountRecord" }.count,
            1
        )
        XCTAssertEqual(
            adapter.events.filter { $0 == "save:NewAccountRecord" }.count,
            1
        )
        XCTAssertFalse(processor.hasPendingChangeRequests(for: adapter))
    }

    @BigSyncBackgroundActor
    func testEnqueuedLocalChangeAdvancesLastTrackedChangesAtFromProjectedTupleTimestamp() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let explicitDate = Date(timeIntervalSinceReferenceDate: 10_000)
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(BigSyncTrackedObject(
                id: "local",
                createdAt: explicitDate,
                modifiedAt: explicitDate,
                explicitlyModifiedAt: explicitDate
            ))
        }

        try await fixture.adapter._test_enqueueCreatedAndModifiedAndProcess(in: fixture.targetRealm)

        let syncedEntityType = try XCTUnwrap(
            fixture.persistenceRealm.object(ofType: SyncedEntityType.self, forPrimaryKey: BigSyncTrackedObject.className())
        )
        XCTAssertEqual(syncedEntityType.lastTrackedChangesAt, explicitDate)
        XCTAssertNotNil(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: BigSyncTrackedObject.className() + ".local"
            )
        )
    }

    @BigSyncBackgroundActor
    func testRemoteFetchedChangeStillAdvancesLastTrackedChangesAtWhenFilteredFromUploadQueue() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let explicitDate = Date(timeIntervalSinceReferenceDate: 20_000)
        let modifiedDate = Date(timeIntervalSinceReferenceDate: 20_001)
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(BigSyncTrackedObject(
                id: "remote",
                createdAt: explicitDate,
                modifiedAt: modifiedDate,
                explicitlyModifiedAt: explicitDate
            ))
        }
        let storedModifiedDate = try XCTUnwrap(
            fixture.targetRealm.object(ofType: BigSyncTrackedObject.self, forPrimaryKey: "remote")?["modifiedAt"] as? Date
        )
        fixture.adapter._test_markRecentlyFetchedRecord(
            entityType: BigSyncTrackedObject.className(),
            identifier: "remote",
            modifiedAt: storedModifiedDate
        )

        try await fixture.adapter._test_enqueueCreatedAndModifiedAndProcess(in: fixture.targetRealm)

        let syncedEntityType = try XCTUnwrap(
            fixture.persistenceRealm.object(ofType: SyncedEntityType.self, forPrimaryKey: BigSyncTrackedObject.className())
        )
        XCTAssertEqual(syncedEntityType.lastTrackedChangesAt, explicitDate)
        XCTAssertNil(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: BigSyncTrackedObject.className() + ".remote"
            )
        )
    }

    @BigSyncBackgroundActor
    func testEmptyRealmCollectionsUseAbsentCloudKitFields() async throws {
        let fixture = try await makeRealmAdapterFixture()
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(BigSyncTrackedObject(
                id: "empty-collections",
                createdAt: Date(),
                modifiedAt: Date(),
                explicitlyModifiedAt: Date()
            ))
        }
        try await fixture.adapter._test_enqueueCreatedAndModifiedAndProcess(in: fixture.targetRealm)

        let batch = try await fixture.adapter.prepareUploadBatch(limit: 10)
        let record = try XCTUnwrap(batch.records.first {
            $0.recordID.recordName == BigSyncTrackedObject.className() + ".empty-collections"
        })

        XCTAssertNil(record["tags"])
        XCTAssertNil(record["scores"])
        XCTAssertNil(record["attributes"])
        XCTAssertFalse(record.allKeys().contains("tags"))
        XCTAssertFalse(record.allKeys().contains("scores"))
        XCTAssertFalse(record.allKeys().contains("attributes"))

        let object = try XCTUnwrap(
            fixture.targetRealm.object(
                ofType: BigSyncTrackedObject.self,
                forPrimaryKey: "empty-collections"
            )
        )
        XCTAssertFalse(fixture.adapter.hasChanges(record: record, object: object))

        record["attributes"] = try PropertyListSerialization.data(
            fromPropertyList: [String: String](),
            format: .binary,
            options: 0
        ) as CKRecordValue
        XCTAssertFalse(fixture.adapter.hasChanges(record: record, object: object))
    }

    @BigSyncBackgroundActor
    func testRealmMapEncodingUsesCloudKitCompatibleBinaryPropertyList() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "map",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        object.attributes["z"] = "last"
        object.attributes["a"] = "first"
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }
        try await fixture.adapter._test_enqueueCreatedAndModifiedAndProcess(in: fixture.targetRealm)

        let batch = try await fixture.adapter.prepareUploadBatch(limit: 10)
        let record = try XCTUnwrap(batch.records.first {
            $0.recordID.recordName == BigSyncTrackedObject.className() + ".map"
        })
        let encodedMap = try XCTUnwrap(record["attributes"] as? Data)
        let decodedMap = try XCTUnwrap(
            PropertyListSerialization.propertyList(
                from: encodedMap,
                options: [],
                format: nil
            ) as? [String: String]
        )
        XCTAssertEqual(decodedMap, ["a": "first", "z": "last"])
    }

    @BigSyncBackgroundActor
    func testExactScalarIntegersUploadAsCanonicalDecimalStrings() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let zero = BigSyncTrackedObject(
            id: "integer-zero",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        zero.scalarInteger = 0
        zero.optionalScalarInteger = 0
        zero.ordinaryScalarInteger = 0
        let one = BigSyncTrackedObject(
            id: "integer-one",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        one.scalarInteger = 1
        one.optionalScalarInteger = 1
        one.ordinaryScalarInteger = 1
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add([zero, one])
        }
        try await fixture.adapter._test_enqueueCreatedAndModifiedAndProcess(
            in: fixture.targetRealm
        )

        let batch = try await fixture.adapter.prepareUploadBatch(limit: 10)
        for expected in [zero.id: Int64(0), one.id: Int64(1)] {
            let recordName = BigSyncTrackedObject.className() + "." + expected.key
            let record = try XCTUnwrap(batch.records.first {
                $0.recordID.recordName == recordName
            })
            XCTAssertEqual(
                record["scalarInteger"] as? String,
                String(expected.value)
            )
            XCTAssertEqual(
                record["optionalScalarInteger"] as? String,
                String(expected.value)
            )
            let ordinaryNumber = try XCTUnwrap(
                record["ordinaryScalarInteger"] as? NSNumber
            )
            XCTAssertEqual(ordinaryNumber.int64Value, expected.value)
            XCTAssertNotEqual(
                CFGetTypeID(ordinaryNumber),
                CFBooleanGetTypeID()
            )
        }
    }

    @BigSyncBackgroundActor
    func testExactScalarIntegerDownloadRequiresCanonicalDecimalStrings()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "integer-download",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }
        let scalarProperty = try XCTUnwrap(
            object.objectSchema.properties.first {
                $0.name == "scalarInteger"
            }
        )
        let optionalProperty = try XCTUnwrap(
            object.objectSchema.properties.first {
                $0.name == "optionalScalarInteger"
            }
        )
        let record = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: object.id,
            zoneID: fixture.adapter.recordZoneID
        )
        record["scalarInteger"] = "-7" as CKRecordValue
        record["optionalScalarInteger"] = "1" as CKRecordValue

        try await fixture.targetRealm.asyncWrite {
            try fixture.adapter.applyChange(
                property: scalarProperty,
                record: record,
                object: object,
                syncedEntityIdentifier: record.recordID.recordName
            )
            try fixture.adapter.applyChange(
                property: optionalProperty,
                record: record,
                object: object,
                syncedEntityIdentifier: record.recordID.recordName
            )
        }
        XCTAssertEqual(object.scalarInteger, -7)
        XCTAssertEqual(object.optionalScalarInteger, 1)

        for malformed in ["01", "+1", "-0", " 1", "1 "] {
            record["scalarInteger"] = malformed as CKRecordValue
            do {
                try await fixture.targetRealm.asyncWrite {
                    try fixture.adapter.applyChange(
                        property: scalarProperty,
                        record: record,
                        object: object,
                        syncedEntityIdentifier: record.recordID.recordName
                    )
                }
                XCTFail("Expected \(malformed) to be rejected")
            } catch is RealmSwiftRemoteRecordDecodingError {
                // Expected.
            }
            XCTAssertEqual(object.scalarInteger, -7)
        }

        record["scalarInteger"] = 1 as CKRecordValue
        do {
            try await fixture.targetRealm.asyncWrite {
                try fixture.adapter.applyChange(
                    property: scalarProperty,
                    record: record,
                    object: object,
                    syncedEntityIdentifier: record.recordID.recordName
                )
            }
            XCTFail("Expected a numeric CloudKit field to be rejected")
        } catch is RealmSwiftRemoteRecordDecodingError {
            // Expected.
        }
        XCTAssertEqual(object.scalarInteger, -7)
    }

    @BigSyncBackgroundActor
    func testRemoteMapRequiresACompleteValidPayload() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "remote-map-validation",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        object.attributes["local"] = "value"
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }
        let property = try XCTUnwrap(
            object.objectSchema.properties.first { $0.name == "attributes" }
        )
        let record = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: object.id,
            zoneID: fixture.adapter.recordZoneID
        )
        record["attributes"] = Data([0, 1, 2]) as CKRecordValue

        do {
            try await fixture.targetRealm.asyncWrite {
                try fixture.adapter.applyChange(
                    property: property,
                    record: record,
                    object: object,
                    syncedEntityIdentifier: record.recordID.recordName
                )
            }
            XCTFail("Expected malformed map decoding to fail")
        } catch is RealmSwiftRemoteRecordDecodingError {
            // Expected.
        }
        XCTAssertEqual(object.attributes["local"], "value")

        record["attributes"] = try PropertyListSerialization.data(
            fromPropertyList: ["remote": "accepted"],
            format: .binary,
            options: 0
        ) as CKRecordValue
        try await fixture.targetRealm.asyncWrite {
            try fixture.adapter.applyChange(
                property: property,
                record: record,
                object: object,
                syncedEntityIdentifier: record.recordID.recordName
            )
        }
        XCTAssertEqual(
            object.attributes.reduce(into: [String: String]()) {
                $0[$1.key] = $1.value
            },
            ["remote": "accepted"]
        )
    }

    @BigSyncBackgroundActor
    func testMalformedRemoteChunkDoesNotPublishPersistenceCacheBeforeCorrectedRedelivery() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let malformedObject = BigSyncTrackedObject(
            id: "malformed-chunk",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        malformedObject.attributes["local"] = "malformed"
        let validObject = BigSyncTrackedObject(
            id: "valid-chunk",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        validObject.attributes["local"] = "valid"
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(malformedObject)
            fixture.targetRealm.add(validObject)
        }

        func remoteRecord(id: String, attributes: CKRecordValue) -> CKRecord {
            let record = makeRecord(
                type: BigSyncTrackedObject.className(),
                id: id,
                zoneID: fixture.adapter.recordZoneID
            )
            let remoteDate = Date().addingTimeInterval(60)
            record["modifiedAt"] = remoteDate as CKRecordValue
            record["explicitlyModifiedAt"] = remoteDate as CKRecordValue
            record["attributes"] = attributes
            return record
        }
        let malformedRecord = remoteRecord(
            id: malformedObject.id,
            attributes: Data([0, 1, 2]) as CKRecordValue
        )
        let validMap = try PropertyListSerialization.data(
            fromPropertyList: ["remote": "valid"],
            format: .binary,
            options: 0
        )
        let validRecord = remoteRecord(
            id: validObject.id,
            attributes: validMap as CKRecordValue
        )

        do {
            _ = try await fixture.adapter.saveChanges(
                in: [validRecord, malformedRecord],
                forceSave: true
            )
            XCTFail("Expected the malformed record to reject the complete chunk")
        } catch is RealmSwiftRemoteRecordDecodingError {
            // Expected.
        }

        XCTAssertEqual(malformedObject.attributes["local"], "malformed")
        XCTAssertEqual(validObject.attributes["local"], "valid")
        for record in [malformedRecord, validRecord] {
            XCTAssertNil(
                fixture.persistenceRealm.object(
                    ofType: SyncedEntity.self,
                    forPrimaryKey: record.recordID.recordName
                ),
                "A failed target chunk published system-field cache state"
            )
        }

        malformedRecord["attributes"] = try PropertyListSerialization.data(
            fromPropertyList: ["remote": "corrected"],
            format: .binary,
            options: 0
        ) as CKRecordValue
        _ = try await fixture.adapter.saveChanges(
            in: [validRecord, malformedRecord],
            forceSave: true
        )

        XCTAssertEqual(malformedObject.attributes["remote"], "corrected")
        XCTAssertEqual(validObject.attributes["remote"], "valid")
        for record in [malformedRecord, validRecord] {
            XCTAssertNotNil(
                fixture.persistenceRealm.object(
                    ofType: SyncedEntity.self,
                    forPrimaryKey: record.recordID.recordName
                )?.encodedRecord
            )
        }
    }

    @BigSyncBackgroundActor
    func testRedeliveryFinalizesPersistenceAfterTargetCommitInterruption() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "interrupted-finalization",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        object.attributes["local"] = "value"
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }
        let record = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: object.id,
            zoneID: fixture.adapter.recordZoneID
        )
        let remoteDate = Date().addingTimeInterval(60)
        record["modifiedAt"] = remoteDate as CKRecordValue
        record["explicitlyModifiedAt"] = remoteDate as CKRecordValue
        record["attributes"] = try PropertyListSerialization.data(
            fromPropertyList: ["remote": "value"],
            format: .binary,
            options: 0
        ) as CKRecordValue
        fixture.adapter._testBeforeImportedRecordPersistenceWrite = {
            throw CancellationError()
        }

        do {
            _ = try await fixture.adapter.saveChanges(in: [record], forceSave: true)
            XCTFail("Expected interruption after target publication")
        } catch is CancellationError {
            // Expected.
        }
        fixture.adapter._testBeforeImportedRecordPersistenceWrite = nil

        XCTAssertEqual(object.attributes["remote"], "value")
        XCTAssertNil(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: record.recordID.recordName
            )
        )

        // The committed inbound target write must retain its suppression
        // marker instead of being re-journaled as a local upload.
        try await fixture.adapter._test_enqueueCreatedAndModifiedAndProcess(
            in: fixture.targetRealm
        )
        XCTAssertNil(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: record.recordID.recordName
            )
        )

        // CloudKit has not advanced its token, so the same record is
        // redelivered. Even though the target now matches, cache finalization
        // must run and publish the system fields.
        _ = try await fixture.adapter.saveChanges(in: [record], forceSave: false)
        XCTAssertNotNil(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: record.recordID.recordName
            )?.encodedRecord
        )
    }

    @BigSyncBackgroundActor
    func testMissingRemoteCollectionFieldClearsLocalCollection() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "existing",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        object.tags.append("keep")
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }
        let property = try XCTUnwrap(object.objectSchema.properties.first { $0.name == "tags" })
        let record = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: "existing",
            zoneID: fixture.adapter.recordZoneID
        )

        try await fixture.targetRealm.asyncWrite {
            try fixture.adapter.applyChange(
                property: property,
                record: record,
                object: object,
                syncedEntityIdentifier: record.recordID.recordName
            )
        }

        XCTAssertTrue(object.tags.isEmpty)
    }

    @BigSyncBackgroundActor
    func testMalformedPresentCollectionRollsBackWholeRemoteRecord() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let originalDate = Date(timeIntervalSinceReferenceDate: 12_000)
        let object = BigSyncTrackedObject(
            id: "malformed-collection",
            createdAt: originalDate,
            modifiedAt: originalDate,
            explicitlyModifiedAt: originalDate
        )
        object.tags.append("local")
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }

        let record = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: object.id,
            zoneID: fixture.adapter.recordZoneID
        )
        let remoteDate = originalDate.addingTimeInterval(60)
        record["createdAt"] = originalDate as CKRecordValue
        record["modifiedAt"] = remoteDate as CKRecordValue
        record["explicitlyModifiedAt"] = remoteDate as CKRecordValue
        record["isDeleted"] = false as CKRecordValue
        record["tags"] = [42] as CKRecordValue

        do {
            _ = try await fixture.adapter.saveChanges(in: [record], forceSave: true)
            XCTFail("Expected malformed collection decoding to fail")
        } catch is RealmSwiftRemoteRecordDecodingError {
            // Expected.
        }
        await fixture.targetRealm.asyncRefresh()

        XCTAssertEqual(object.modifiedAt, originalDate)
        XCTAssertEqual(Array(object.tags), ["local"])
    }

    @BigSyncBackgroundActor
    func testMalformedPresentScalarRollsBackWholeRemoteRecord() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let originalDate = Date(timeIntervalSinceReferenceDate: 12_500)
        let object = BigSyncTrackedObject(
            id: "malformed-scalar",
            createdAt: originalDate,
            modifiedAt: originalDate,
            explicitlyModifiedAt: originalDate
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }

        let record = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: object.id,
            zoneID: fixture.adapter.recordZoneID
        )
        let remoteDate = originalDate.addingTimeInterval(60)
        record["createdAt"] = originalDate as CKRecordValue
        record["modifiedAt"] = remoteDate as CKRecordValue
        record["explicitlyModifiedAt"] = remoteDate as CKRecordValue
        record["isDeleted"] = false as CKRecordValue
        record["initialCloudKitSyncEligible"] = "not-a-boolean" as CKRecordValue

        do {
            _ = try await fixture.adapter.saveChanges(in: [record], forceSave: true)
            XCTFail("Expected malformed scalar decoding to fail")
        } catch is RealmSwiftRemoteRecordDecodingError {
            // Expected.
        }
        await fixture.targetRealm.asyncRefresh()

        XCTAssertEqual(object.modifiedAt, originalDate)
        XCTAssertTrue(object.initialCloudKitSyncEligible)
    }

    @BigSyncBackgroundActor
    func testMalformedRelationshipDoesNotClearExistingTargets() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let child = BigSyncRelationshipChild()
        child.id = "existing-child"
        let parent = BigSyncRelationshipParent()
        parent.id = "malformed-relationship-parent"
        parent.children.append(child)
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add([child, parent], update: .modified)
        }

        let record = makeRecord(
            type: BigSyncRelationshipParent.className(),
            id: parent.id,
            zoneID: fixture.adapter.recordZoneID
        )
        let remoteDate = Date().addingTimeInterval(60)
        record["createdAt"] = parent.createdAt as CKRecordValue
        record["modifiedAt"] = remoteDate as CKRecordValue
        record["explicitlyModifiedAt"] = remoteDate as CKRecordValue
        record["isDeleted"] = false as CKRecordValue
        record["children"] = ["not-a-cloudkit-record-name"] as CKRecordValue

        do {
            _ = try await fixture.adapter.saveChanges(in: [record], forceSave: true)
            XCTFail("Expected malformed relationship decoding to fail")
        } catch is RealmSwiftRemoteRecordDecodingError {
            // Expected.
        }
        try await fixture.adapter.persistImportedChanges()
        await fixture.targetRealm.asyncRefresh()

        XCTAssertEqual(parent.children.map(\.id), [child.id])
    }

    @BigSyncBackgroundActor
    func testTypedRelationshipAliasesAreRejectedBeforeDeferral() async throws {
        let f = try await makeRealmAdapterFixture()
        let row = BigSyncTypedLinkFixture()
        let record = CKRecord(recordType: BigSyncTypedLinkFixture.className())
        let child = BigSyncIntegerKeyedObject.className()
        for key in ["child", "children"] {
            let property = try XCTUnwrap(row.objectSchema.properties.first { $0.name == key })
            for suffix in ["001", "1"] {
                let value = child + "." + suffix
                if key == "child" { record[key] = value as CKRecordValue }
                else { record[key] = [value] as CKRecordValue }
                var pending = [PendingRelationshipRequest]()
                if suffix == "001" {
                    XCTAssertThrowsError(try f.adapter.applyChange(property: property, record: record, object: row,
                        syncedEntityIdentifier: "parent", pendingRelationships: &pending))
                    XCTAssertTrue(pending.isEmpty)
                } else {
                    try f.adapter.applyChange(property: property, record: record, object: row,
                        syncedEntityIdentifier: "parent", pendingRelationships: &pending)
                    XCTAssertEqual(pending.count, 1)
                }
            }
        }
    }

    @BigSyncBackgroundActor
    func testRelationshipListRejectsWrongEntityType() async throws {
        try await assertMalformedRelationshipDoesNotApply(
            field: "children",
            value: ["UnexpectedType.existing-child"] as CKRecordValue
        )
    }

    @BigSyncBackgroundActor
    func testRelationshipSetRejectsWrongEntityType() async throws {
        try await assertMalformedRelationshipDoesNotApply(
            field: "relatedChildren",
            value: ["UnexpectedType.existing-child"] as CKRecordValue
        )
    }

    @BigSyncBackgroundActor
    func testToOneRelationshipRejectsWrongEntityType() async throws {
        try await assertMalformedRelationshipDoesNotApply(
            field: "favoriteChild",
            value: "UnexpectedType.existing-child" as CKRecordValue
        )
    }

    @BigSyncBackgroundActor
    func testRelationshipReferenceRejectsAnotherZone() async throws {
        let otherZone = CKRecordZone.ID(
            zoneName: "another-zone",
            ownerName: CKCurrentUserDefaultName
        )
        let reference = CKRecord.Reference(
            recordID: CKRecord.ID(
                recordName: BigSyncRelationshipChild.className() + ".existing-child",
                zoneID: otherZone
            ),
            action: .none
        )
        try await assertMalformedRelationshipDoesNotApply(
            field: "favoriteChild",
            value: reference
        )
    }

    @BigSyncBackgroundActor
    func testRelationshipReferenceRejectsMalformedRecordName() async throws {
        let reference = CKRecord.Reference(
            recordID: CKRecord.ID(
                recordName: "missing-type-prefix",
                zoneID: CKRecordZone.ID(
                    zoneName: "realm-adapter-zone",
                    ownerName: CKCurrentUserDefaultName
                )
            ),
            action: .none
        )
        try await assertMalformedRelationshipDoesNotApply(
            field: "favoriteChild",
            value: reference
        )
    }

    @BigSyncBackgroundActor
    func testRelationshipReferenceCollectionsRejectAnotherZone() async throws {
        let otherZone = CKRecordZone.ID(
            zoneName: "another-collection-zone",
            ownerName: CKCurrentUserDefaultName
        )
        let reference = CKRecord.Reference(
            recordID: CKRecord.ID(
                recordName: BigSyncRelationshipChild.className() + ".existing-child",
                zoneID: otherZone
            ),
            action: .none
        )

        try await assertMalformedRelationshipDoesNotApply(
            field: "children",
            value: [reference] as CKRecordValue
        )
        try await assertMalformedRelationshipDoesNotApply(
            field: "relatedChildren",
            value: [reference] as CKRecordValue
        )
    }

    @BigSyncBackgroundActor
    private func assertMalformedRelationshipDoesNotApply(
        field: String,
        value: CKRecordValue
    ) async throws {
        let fixture = try await makeRealmAdapterFixture()
        let child = BigSyncRelationshipChild()
        child.id = "existing-child"
        let parent = BigSyncRelationshipParent()
        parent.id = "wrong-relationship-type-\(field)"
        parent.children.append(child)
        parent.relatedChildren.insert(child)
        parent.favoriteChild = child
        let originalDate = parent.modifiedAt
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add([child, parent], update: .modified)
        }

        let record = makeRecord(
            type: BigSyncRelationshipParent.className(),
            id: parent.id,
            zoneID: fixture.adapter.recordZoneID
        )
        let remoteDate = originalDate.addingTimeInterval(60)
        record["createdAt"] = parent.createdAt as CKRecordValue
        record["modifiedAt"] = remoteDate as CKRecordValue
        record["explicitlyModifiedAt"] = remoteDate as CKRecordValue
        record["isDeleted"] = false as CKRecordValue
        record[field] = value

        do {
            _ = try await fixture.adapter.saveChanges(in: [record], forceSave: true)
            XCTFail("Expected invalid relationship reference to fail")
        } catch is RealmSwiftRemoteRecordDecodingError {
            // Expected.
        }
        await fixture.targetRealm.asyncRefresh()

        XCTAssertEqual(parent.children.map(\.id), [child.id])
        XCTAssertEqual(Set(parent.relatedChildren.map(\.id)), Set([child.id]))
        XCTAssertEqual(parent.favoriteChild?.id, child.id)
        XCTAssertEqual(parent.modifiedAt, originalDate)
        XCTAssertTrue(fixture.persistenceRealm.objects(PendingRelationship.self).isEmpty)
    }

    @BigSyncBackgroundActor
    func testURLListRoundTripsThroughCloudKitStrings() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "url-list",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        object.urls.append(
            objectsIn: [
                URL(string: "https://example.com/first")!,
                URL(string: "file:///tmp/offline%20item")!,
            ]
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }
        try await fixture.adapter._test_enqueueCreatedAndModifiedAndProcess(
            in: fixture.targetRealm
        )

        let uploadBatch = try await fixture.adapter.prepareUploadBatch(
            limit: 10
        )
        let record = try XCTUnwrap(
            uploadBatch.records.first {
                $0.recordID.recordName
                    == BigSyncTrackedObject.className() + ".url-list"
            }
        )
        XCTAssertEqual(
            record["urls"] as? [String],
            object.urls.map(\.absoluteString)
        )

        record["urls"] = [
            "https://example.com/replaced",
            "file:///tmp/second",
        ] as CKRecordValue
        let property = try XCTUnwrap(
            object.objectSchema.properties.first { $0.name == "urls" }
        )
        try await fixture.targetRealm.asyncWrite {
            try fixture.adapter.applyChange(
                property: property,
                record: record,
                object: object,
                syncedEntityIdentifier: record.recordID.recordName
            )
        }
        XCTAssertEqual(
            object.urls.map(\.absoluteString),
            [
                "https://example.com/replaced",
                "file:///tmp/second",
            ]
        )
    }

    @BigSyncBackgroundActor
    func testRemoteNilClearsOptionalToOneRelationship() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let child = BigSyncRelationshipChild()
        child.id = "favorite"
        let parent = BigSyncRelationshipParent()
        parent.id = "parent-with-favorite"
        parent.favoriteChild = child
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add([child, parent], update: .modified)
        }

        let record = makeRecord(
            type: BigSyncRelationshipParent.className(),
            id: parent.id,
            zoneID: fixture.adapter.recordZoneID
        )
        record["modifiedAt"] = Date().addingTimeInterval(60) as CKRecordValue
        record["explicitlyModifiedAt"] =
            Date().addingTimeInterval(60) as CKRecordValue

        _ = try await fixture.adapter.saveChanges(in: [record], forceSave: true)
        try await fixture.adapter.persistImportedChanges()
        await fixture.targetRealm.asyncRefresh()

        XCTAssertNil(
            fixture.targetRealm.object(
                ofType: BigSyncRelationshipParent.self,
                forPrimaryKey: parent.id
            )?.favoriteChild
        )
    }

    @BigSyncBackgroundActor
    func testUnknownCloudKitItemWithMatchingGenerationIsRequeuedAsNew() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "missing-on-server",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }
        try await fixture.adapter._test_enqueueCreatedAndModifiedAndProcess(in: fixture.targetRealm)
        let recordName = BigSyncTrackedObject.className() + ".missing-on-server"
        let tracked = try XCTUnwrap(
            fixture.persistenceRealm.object(ofType: SyncedEntity.self, forPrimaryKey: recordName)
        )
        let preparedGeneration = try XCTUnwrap(tracked.pendingGeneration)
        try await fixture.persistenceRealm.asyncWrite {
            tracked.entityState = .changed
            tracked.encodedRecord = Data([1, 2, 3])
        }

        try await fixture.adapter.requeueMissingServerRecords(
            [CKRecord.ID(recordName: recordName, zoneID: fixture.adapter.recordZoneID)],
            matchingPreparedGenerations: [recordName: preparedGeneration]
        )

        let requeued = try XCTUnwrap(
            fixture.persistenceRealm.object(ofType: SyncedEntity.self, forPrimaryKey: recordName)
        )
        XCTAssertEqual(requeued.entityState, .new)
        XCTAssertNil(requeued.encodedRecord)
        XCTAssertEqual(requeued.pendingGeneration, preparedGeneration)
    }

    @BigSyncBackgroundActor
    func testUploadAcknowledgesOnlyTheGenerationThatWasPrepared() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "generation",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }
        try await fixture.adapter._test_enqueueCreatedAndModifiedAndProcess(in: fixture.targetRealm)
        let initialPrepared = try await fixture.adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
        let initial = try XCTUnwrap(initialPrepared.first)
        let initialRecord = initial.record
        try await fixture.adapter.didUpload(savedRecords: [initialRecord], matchingGenerations: [initialRecord.recordID.recordName: try XCTUnwrap(initial.generation)])

        try await fixture.targetRealm.asyncWrite {
            object.tags.append("first-edit")
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let firstMutation = try XCTUnwrap(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: BigSyncTrackedObject.className() + ".generation"
            )
        )
        let firstGeneration = firstMutation.generation
        let forwardedCount = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )
        XCTAssertEqual(forwardedCount, 1)

        let inFlightTracking = try XCTUnwrap(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: initialRecord.recordID.recordName
            )
        )
        XCTAssertEqual(inFlightTracking.pendingGeneration, firstGeneration)

        try await fixture.targetRealm.asyncWrite {
            object.tags.append("second-edit")
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let secondGeneration = try XCTUnwrap(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: initialRecord.recordID.recordName
            )?.generation
        )
        XCTAssertNotEqual(secondGeneration, firstGeneration)
        let forwardedMutationCount = try await fixture.adapter
            ._test_forwardPendingMutations(in: fixture.targetRealm)
        XCTAssertEqual(forwardedMutationCount, 1)

        try await fixture.adapter.requeueMissingServerRecords(
            [initialRecord.recordID],
            matchingPreparedGenerations: [initialRecord.recordID.recordName: firstGeneration]
        )
        let afterMissingServerRecovery = try XCTUnwrap(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: initialRecord.recordID.recordName
            )
        )
        XCTAssertEqual(afterMissingServerRecovery.entityState, .changed)
        XCTAssertEqual(afterMissingServerRecovery.pendingGeneration, secondGeneration)

        try await fixture.adapter.didUpload(
            savedRecords: [initialRecord],
            matchingGenerations: [initialRecord.recordID.recordName: firstGeneration]
        )

        let tracking = try XCTUnwrap(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: initialRecord.recordID.recordName
            )
        )
        XCTAssertEqual(tracking.entityState, .changed)
        XCTAssertEqual(tracking.pendingGeneration, secondGeneration)
        XCTAssertNotNil(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: initialRecord.recordID.recordName
            )
        )
    }

    @BigSyncBackgroundActor
    func testDeletionAcknowledgesOnlyTheGenerationThatWasPrepared() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "deletion-generation",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }
        try await fixture.adapter._test_enqueueCreatedAndModifiedAndProcess(
            in: fixture.targetRealm
        )
        let initialPrepared = try await fixture.adapter.preparedRecordsToUpload(
            limit: 1,
            restrictedToEntityType: nil
        )
        let initial = try XCTUnwrap(initialPrepared.first)
        let initialRecord = initial.record
        try await fixture.adapter.didUpload(savedRecords: [initialRecord], matchingGenerations: [initialRecord.recordID.recordName: try XCTUnwrap(initial.generation)])

        let recordName = initialRecord.recordID.recordName
        let deletionGeneration = UUID().uuidString
        try await fixture.persistenceRealm.asyncWrite {
            let tracking = try XCTUnwrap(
                fixture.persistenceRealm.object(
                    ofType: SyncedEntity.self,
                    forPrimaryKey: recordName
                )
            )
            tracking.entityState = .deletedLocally
            tracking.pendingGeneration = deletionGeneration
        }

        let newerGeneration = UUID().uuidString
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(
                BigSyncPendingMutation(
                    recordName: recordName,
                    entityType: BigSyncTrackedObject.className(),
                    objectIdentifier: object.id,
                    generation: newerGeneration
                ),
                update: .modified
            )
        }

        try await fixture.adapter.didDelete(
            recordIDs: [initialRecord.recordID],
            matchingGenerations: [recordName: deletionGeneration]
        )

        let tracking = try XCTUnwrap(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )
        )
        XCTAssertEqual(tracking.entityState, .new)
        XCTAssertEqual(tracking.pendingGeneration, newerGeneration)
        XCTAssertNotNil(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )
        )
    }

    @BigSyncBackgroundActor
    func testOpaquePreparedUploadBatchSupportsPartialAcknowledgement() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "partial-upload",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }
        try await fixture.adapter._test_enqueueCreatedAndModifiedAndProcess(
            in: fixture.targetRealm
        )
        _ = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )

        let batch = try await fixture.adapter.prepareUploadBatch(limit: 10)
        XCTAssertEqual(batch.records.count, 1)
        let acknowledged = try XCTUnwrap(batch.records.first)

        try await fixture.adapter.acknowledgeUploadedRecords([], from: batch)
        XCTAssertNotEqual(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: acknowledged.recordID.recordName
            )?.entityState,
            .synced
        )

        try await fixture.adapter.acknowledgeUploadedRecords(
            [acknowledged],
            from: batch
        )

        XCTAssertEqual(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: acknowledged.recordID.recordName
            )?.entityState,
            .synced
        )
    }

    @BigSyncBackgroundActor
    func testOpaquePreparedUploadBatchRejectsAnotherAdapter() async throws {
        let firstFixture = try await makeRealmAdapterFixture()
        let secondFixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "wrong-adapter-batch",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        try await firstFixture.targetRealm.asyncWrite {
            firstFixture.targetRealm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        _ = try await firstFixture.adapter._test_forwardPendingMutations(
            in: firstFixture.targetRealm
        )
        let batch = try await firstFixture.adapter.prepareUploadBatch(limit: 1)

        do {
            try await secondFixture.adapter.acknowledgeUploadedRecords(
                batch.records,
                from: batch
            )
            XCTFail("Expected an adapter ownership error")
        } catch RealmSwiftAdapterAcknowledgementError.batchBelongsToAnotherAdapter {
            // Expected.
        }

        let preparedRecord = try XCTUnwrap(batch.records.first)
        let foreignRecord = CKRecord(
            recordType: preparedRecord.recordType,
            recordID: CKRecord.ID(
                recordName: preparedRecord.recordID.recordName,
                zoneID: CKRecordZone.ID(zoneName: "other-zone")
            )
        )
        do {
            try await firstFixture.adapter.acknowledgeUploadedRecords(
                [foreignRecord],
                from: batch
            )
            XCTFail("Expected an unprepared-record error")
        } catch RealmSwiftAdapterAcknowledgementError.recordWasNotPrepared {
            // Expected.
        }
    }

    @BigSyncBackgroundActor
    func testOpaqueUploadBatchReplayDoesNotOverwriteNewerGeneration() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "replayed-upload",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        _ = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )
        let batch = try await fixture.adapter.prepareUploadBatch(limit: 1)
        let record = try XCTUnwrap(batch.records.first)
        try await fixture.adapter.acknowledgeUploadedRecords([record], from: batch)

        try await fixture.targetRealm.asyncWrite {
            object.tags.append("newer-edit")
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        _ = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )
        let tracking = try XCTUnwrap(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: record.recordID.recordName
            )
        )
        let newerGeneration = try XCTUnwrap(tracking.pendingGeneration)
        let encodedBeforeReplay = tracking.encodedRecord
        record["tags"] = ["stale-response"] as CKRecordValue

        try await fixture.adapter.acknowledgeUploadedRecords([record], from: batch)

        XCTAssertEqual(tracking.entityState, .changed)
        XCTAssertEqual(tracking.pendingGeneration, newerGeneration)
        XCTAssertEqual(tracking.encodedRecord, encodedBeforeReplay)
    }

    @BigSyncBackgroundActor
    func testOpaqueDeletionBatchValidatesFullIDAndFailsClosed() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "opaque-deletion",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        _ = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )
        let uploadBatch = try await fixture.adapter.prepareUploadBatch(limit: 1)
        let uploaded = try XCTUnwrap(uploadBatch.records.first)
        try await fixture.adapter.acknowledgeUploadedRecords(
            [uploaded],
            from: uploadBatch
        )
        try await fixture.targetRealm.asyncWrite {
            object.isDeleted = true
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let forwardedCount = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )
        XCTAssertEqual(forwardedCount, 1)
        let tracking = try XCTUnwrap(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: uploaded.recordID.recordName
            )
        )
        let deletionGeneration = try XCTUnwrap(tracking.pendingGeneration)
        XCTAssertEqual(tracking.entityState, .deletedLocally)
        let deletionBatch = try await fixture.adapter.prepareDeletionBatch(limit: 1)
        let preparedID = try XCTUnwrap(deletionBatch.recordIDs.first)
        let foreignID = CKRecord.ID(
            recordName: preparedID.recordName,
            zoneID: CKRecordZone.ID(zoneName: "other-zone")
        )

        do {
            try await fixture.adapter.acknowledgeDeletedRecordIDs(
                [foreignID],
                from: deletionBatch
            )
            XCTFail("Expected an unprepared-record error")
        } catch RealmSwiftAdapterAcknowledgementError.recordWasNotPrepared {
            // Expected.
        }
        XCTAssertEqual(tracking.entityState, .deletedLocally)
        XCTAssertEqual(tracking.pendingGeneration, deletionGeneration)

        try await fixture.adapter.acknowledgeDeletedRecordIDs(
            [preparedID],
            from: deletionBatch
        )
        XCTAssertEqual(tracking.entityState, .deletedRemotely)
        XCTAssertNil(tracking.pendingGeneration)
    }

    @BigSyncBackgroundActor
    func testMutationIsDurablyJournaledWhenRefreshFollowsAddInSameWrite() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "unmanaged",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }

        let forwardedCount = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )
        XCTAssertEqual(forwardedCount, 1)
        let recordName = BigSyncTrackedObject.className() + ".unmanaged"
        XCTAssertNotNil(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )
        )
        XCTAssertEqual(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )?.entityState,
            .new
        )
    }

    @BigSyncBackgroundActor
    func testCreateThenDeleteBeforeFirstForwardProducesDurableTombstone() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "deleted-before-first-forward",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
            object.isDeleted = true
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let recordName = BigSyncTrackedObject.className() + "." + object.id
        let mutation = try XCTUnwrap(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )
        )
        XCTAssertNil(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )
        )

        let forwarded = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )

        XCTAssertEqual(forwarded, 1)
        let tracking = try XCTUnwrap(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )
        )
        XCTAssertEqual(tracking.entityState, .deletedLocally)
        XCTAssertEqual(tracking.pendingGeneration, mutation.generation)
        let deletionIDs = try await fixture.adapter
            .prepareDeletionBatch(limit: 10).recordIDs
        XCTAssertEqual(
            deletionIDs,
            [CKRecord.ID(recordName: recordName, zoneID: fixture.adapter.recordZoneID)]
        )
    }

    @BigSyncBackgroundActor
    func testPendingLocalEditWinsOverConcurrentRemoteDeletion() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "locally-edited",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }
        try await fixture.adapter._test_enqueueCreatedAndModifiedAndProcess(
            in: fixture.targetRealm
        )
        let uploadBatch = try await fixture.adapter.prepareUploadBatch(limit: 1)
        let uploaded = try XCTUnwrap(uploadBatch.records.first)
        try await fixture.adapter.acknowledgeUploadedRecords(
            [uploaded],
            from: uploadBatch
        )

        try await fixture.targetRealm.asyncWrite {
            object.tags.append("offline-edit")
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        _ = try await fixture.adapter.deleteRecords(with: [uploaded.recordID])
        await fixture.targetRealm.asyncRefresh()

        XCTAssertFalse(object.isDeleted)
        XCTAssertEqual(Array(object.tags), ["offline-edit"])
        XCTAssertNotNil(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: uploaded.recordID.recordName
            )
        )
        let tracking = try XCTUnwrap(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: uploaded.recordID.recordName
            )
        )
        XCTAssertEqual(tracking.entityState, .new)
        XCTAssertNil(tracking.encodedRecord)
        XCTAssertNotNil(tracking.pendingGeneration)
    }

    @BigSyncBackgroundActor
    func testPendingLocalTombstoneRemainsADeletionAfterConcurrentRemoteDeletion()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "locally-deleted",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }
        try await fixture.adapter._test_enqueueCreatedAndModifiedAndProcess(
            in: fixture.targetRealm
        )
        let uploadBatch = try await fixture.adapter.prepareUploadBatch(limit: 1)
        let uploaded = try XCTUnwrap(uploadBatch.records.first)
        try await fixture.adapter.acknowledgeUploadedRecords(
            [uploaded], from: uploadBatch
        )

        try await fixture.targetRealm.asyncWrite {
            object.isDeleted = true
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let mutation = try XCTUnwrap(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: uploaded.recordID.recordName
            )
        )

        _ = try await fixture.adapter.deleteRecords(with: [uploaded.recordID])

        let tracking = try XCTUnwrap(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: uploaded.recordID.recordName
            )
        )
        XCTAssertEqual(tracking.entityState, .deletedLocally)
        XCTAssertEqual(tracking.pendingGeneration, mutation.generation)
        let deletionBatch = try await fixture.adapter.prepareDeletionBatch(limit: 1)
        XCTAssertEqual(deletionBatch.recordIDs, [uploaded.recordID])
        try await fixture.adapter.acknowledgeDeletedRecordIDs(
            [uploaded.recordID], from: deletionBatch
        )
        XCTAssertNil(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: uploaded.recordID.recordName
            )
        )
    }

    @BigSyncBackgroundActor
    func testLocalEditCommittedAtRemoteImportBoundaryWins() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let baselineDate = Date(timeIntervalSinceReferenceDate: 10_000)
        let object = BigSyncTrackedObject(
            id: "import-boundary-edit",
            createdAt: baselineDate,
            modifiedAt: baselineDate,
            explicitlyModifiedAt: baselineDate
        )
        object.tags.append("baseline")
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }

        let remoteDate = baselineDate.addingTimeInterval(120)
        let remoteRecord = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: object.id,
            zoneID: fixture.adapter.recordZoneID
        )
        remoteRecord["createdAt"] = baselineDate as CKRecordValue
        remoteRecord["modifiedAt"] = remoteDate as CKRecordValue
        remoteRecord["explicitlyModifiedAt"] = remoteDate as CKRecordValue
        remoteRecord["isDeleted"] = false as CKRecordValue
        remoteRecord["tags"] = ["remote"] as CKRecordValue

        let localDate = baselineDate.addingTimeInterval(60)
        fixture.adapter._testBeforeImportedRecordTargetWrite = {
            try await fixture.targetRealm.asyncWrite {
                object.tags.removeAll()
                object.tags.append("local")
                object.refreshChangeMetadata(
                    explicitlyModified: true,
                    at: localDate
                )
            }
        }

        let results = try await fixture.adapter.saveChanges(
            in: [remoteRecord],
            forceSave: true
        )
        await fixture.targetRealm.asyncRefresh()

        XCTAssertEqual(Array(object.tags), ["local"])
        XCTAssertEqual(object.modifiedAt, localDate)
        let recordName = BigSyncTrackedObject.className() + "." + object.id
        let mutation = try XCTUnwrap(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )
        )
        XCTAssertEqual(
            results.map(\.disposition),
            [.preservedPendingLocal(generation: mutation.generation)]
        )
        _ = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )
        let tracking = try XCTUnwrap(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )
        )
        XCTAssertEqual(tracking.entityState, .changed)
        XCTAssertEqual(tracking.pendingGeneration, mutation.generation)
    }

    @BigSyncBackgroundActor
    func testForwardedLocalMutationAtRemoteImportBoundaryKeepsItsTrackingGeneration()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let baselineDate = Date(timeIntervalSinceReferenceDate: 11_000)
        let localDate = baselineDate.addingTimeInterval(60)
        let object = BigSyncTrackedObject(
            id: "import-forwarded-boundary-edit",
            createdAt: baselineDate,
            modifiedAt: baselineDate,
            explicitlyModifiedAt: baselineDate
        )
        object.tags.append("baseline")
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }

        let remoteRecord = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: object.id,
            zoneID: fixture.adapter.recordZoneID
        )
        let remoteDate = baselineDate.addingTimeInterval(120)
        remoteRecord["createdAt"] = baselineDate as CKRecordValue
        remoteRecord["modifiedAt"] = remoteDate as CKRecordValue
        remoteRecord["explicitlyModifiedAt"] = remoteDate as CKRecordValue
        remoteRecord["isDeleted"] = false as CKRecordValue
        remoteRecord["tags"] = ["remote"] as CKRecordValue

        fixture.adapter._testBeforeImportedRecordTargetWrite = {
            try await fixture.targetRealm.asyncWrite {
                object.tags.removeAll()
                object.tags.append("local")
                object.refreshChangeMetadata(
                    explicitlyModified: true,
                    at: localDate
                )
            }
            _ = try await fixture.adapter._test_forwardPendingMutations(
                in: fixture.targetRealm
            )
        }

        let results = try await fixture.adapter.saveChanges(
            in: [remoteRecord],
            forceSave: true
        )

        let recordName = BigSyncTrackedObject.className() + "." + object.id
        let mutation = try XCTUnwrap(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )
        )
        XCTAssertEqual(
            results.map(\.disposition),
            [.preservedPendingLocal(generation: mutation.generation)]
        )
        let tracking = try XCTUnwrap(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )
        )
        XCTAssertEqual(tracking.entityState, .new)
        XCTAssertEqual(tracking.pendingGeneration, mutation.generation)
        let upload = try await fixture.adapter.prepareUploadBatch(limit: 1)
        XCTAssertEqual(upload.records.map(\.recordID), [remoteRecord.recordID])
    }

    @BigSyncBackgroundActor
    func testNormalRedeliveryRepairsSystemFieldsAfterImportedPersistenceFailure()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let date = Date(timeIntervalSinceReferenceDate: 12_000)
        let object = BigSyncTrackedObject(
            id: "import-persistence-retry",
            createdAt: date,
            modifiedAt: date,
            explicitlyModifiedAt: date
        )
        object.tags.append("remote")
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }

        let record = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: object.id,
            zoneID: fixture.adapter.recordZoneID
        )
        record["createdAt"] = date as CKRecordValue
        record["modifiedAt"] = date as CKRecordValue
        record["explicitlyModifiedAt"] = date as CKRecordValue
        record["isDeleted"] = false as CKRecordValue
        record["tags"] = ["remote"] as CKRecordValue

        fixture.adapter._testBeforeImportedRecordPersistenceWrite = {
            throw TestSynchronizationError.importedPersistenceCacheFailed
        }
        do {
            _ = try await fixture.adapter.saveChanges(in: [record], forceSave: true)
            XCTFail("Expected persistence-cache publication to fail")
        } catch TestSynchronizationError.importedPersistenceCacheFailed {
            // Expected. The target Realm has already committed, but no
            // tracking/system-field cache publication is allowed.
        }
        fixture.adapter._testBeforeImportedRecordPersistenceWrite = nil

        let recordName = record.recordID.recordName
        XCTAssertNil(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )
        )

        _ = try await fixture.adapter.saveChanges(in: [record], forceSave: false)

        let tracking = try XCTUnwrap(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )
        )
        XCTAssertNotNil(tracking.encodedRecord)
        XCTAssertEqual(Array(object.tags), ["remote"])
    }

    @BigSyncBackgroundActor
    func testLocalEditCommittedAtRemoteDeletionBoundaryWins() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "deletion-boundary-edit",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }
        try await fixture.adapter._test_enqueueCreatedAndModifiedAndProcess(
            in: fixture.targetRealm
        )
        let uploadBatch = try await fixture.adapter.prepareUploadBatch(limit: 1)
        let uploaded = try XCTUnwrap(uploadBatch.records.first)
        try await fixture.adapter.acknowledgeUploadedRecords(
            [uploaded],
            from: uploadBatch
        )

        fixture.adapter._testBeforeRemoteDeletionTargetWrite = {
            try await fixture.targetRealm.asyncWrite {
                object.tags.append("committed-at-boundary")
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }
        let results = try await fixture.adapter.deleteRecords(
            with: [uploaded.recordID]
        )
        await fixture.targetRealm.asyncRefresh()

        XCTAssertFalse(object.isDeleted)
        XCTAssertEqual(Array(object.tags), ["committed-at-boundary"])
        let mutation = try XCTUnwrap(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: uploaded.recordID.recordName
            )
        )
        XCTAssertEqual(
            results.map(\.disposition),
            [.preservedNewerLive(generation: mutation.generation)]
        )
        let tracking = try XCTUnwrap(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: uploaded.recordID.recordName
            )
        )
        XCTAssertEqual(tracking.entityState, .new)
        XCTAssertEqual(tracking.pendingGeneration, mutation.generation)
    }

    @BigSyncBackgroundActor
    func testLocalEditCommittedAtCleanupBoundaryPreventsHardDeletion()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "cleanup-boundary-edit",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }
        try await fixture.adapter._test_enqueueCreatedAndModifiedAndProcess(
            in: fixture.targetRealm
        )
        let uploadBatch = try await fixture.adapter.prepareUploadBatch(limit: 1)
        let uploaded = try XCTUnwrap(uploadBatch.records.first)
        try await fixture.adapter.acknowledgeUploadedRecords(
            [uploaded],
            from: uploadBatch
        )
        _ = try await fixture.adapter.deleteRecords(with: [uploaded.recordID])
        XCTAssertTrue(object.isDeleted)

        fixture.adapter._testBeforeCleanupTargetWrite = {
            try await fixture.targetRealm.asyncWrite {
                object.isDeleted = false
                object.tags.append("resurrected-at-boundary")
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }
        try await fixture.adapter.cleanUp()
        await fixture.targetRealm.asyncRefresh()

        XCTAssertNotNil(
            fixture.targetRealm.object(
                ofType: BigSyncTrackedObject.self,
                forPrimaryKey: object.id
            )
        )
        XCTAssertFalse(object.isDeleted)
        XCTAssertEqual(Array(object.tags), ["resurrected-at-boundary"])
        XCTAssertNotNil(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: uploaded.recordID.recordName
            )
        )
        _ = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )
        XCTAssertEqual(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: uploaded.recordID.recordName
            )?.entityState,
            .new
        )
    }

    @BigSyncBackgroundActor
    func testRemoteDeletionWithoutExistingTrackingStillDeletesLocalObject() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "unknown-tracking",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }
        let recordName = BigSyncTrackedObject.className() + ".unknown-tracking"
        XCTAssertNil(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )
        )

        _ = try await fixture.adapter.deleteRecords(
            with: [
                CKRecord.ID(
                    recordName: recordName,
                    zoneID: fixture.adapter.recordZoneID
                )
            ]
        )

        await fixture.targetRealm.asyncRefresh()
        XCTAssertTrue(
            fixture.targetRealm.object(
                ofType: BigSyncTrackedObject.self,
                forPrimaryKey: "unknown-tracking"
            )?.isDeleted == true
        )
        XCTAssertEqual(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )?.entityState,
            .deletedRemotely
        )
    }

    @BigSyncBackgroundActor
    func testLiveRecordAfterDurableRemoteDeletionCancelsCleanupAndRecreatesTarget()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let originalDate = Date(timeIntervalSinceReferenceDate: 15_000)
        let object = BigSyncTrackedObject(
            id: "remote-recreation",
            createdAt: originalDate,
            modifiedAt: originalDate,
            explicitlyModifiedAt: originalDate
        )
        object.tags.append("original")
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }
        try await fixture.adapter._test_enqueueCreatedAndModifiedAndProcess(
            in: fixture.targetRealm
        )
        let upload = try await fixture.adapter.prepareUploadBatch(limit: 1)
        let uploaded = try XCTUnwrap(upload.records.first)
        try await fixture.adapter.acknowledgeUploadedRecords(
            [uploaded],
            from: upload
        )

        // The deletion and recreation are deliberately separate adapter calls:
        // the first call represents a committed change-feed page and the
        // durable `.deletedRemotely` state that survives process death.
        _ = try await fixture.adapter.deleteRecords(with: [uploaded.recordID])
        XCTAssertTrue(object.isDeleted)
        XCTAssertEqual(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: uploaded.recordID.recordName
            )?.entityState,
            .deletedRemotely
        )

        let recreatedDate = originalDate.addingTimeInterval(60)
        let recreated = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: object.id,
            zoneID: fixture.adapter.recordZoneID
        )
        recreated["createdAt"] = recreatedDate as CKRecordValue
        recreated["modifiedAt"] = recreatedDate as CKRecordValue
        recreated["explicitlyModifiedAt"] = recreatedDate as CKRecordValue
        recreated["isDeleted"] = false as CKRecordValue
        recreated["tags"] = ["recreated"] as CKRecordValue

        _ = try await fixture.adapter.saveChanges(in: [recreated], forceSave: true)
        try await fixture.adapter.cleanUp()
        await fixture.targetRealm.asyncRefresh()

        let restored = try XCTUnwrap(
            fixture.targetRealm.object(
                ofType: BigSyncTrackedObject.self,
                forPrimaryKey: object.id
            )
        )
        XCTAssertFalse(restored.isDeleted)
        XCTAssertEqual(Array(restored.tags), ["recreated"])
        XCTAssertEqual(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recreated.recordID.recordName
            )?.entityState,
            .synced
        )
    }

    @BigSyncBackgroundActor
    func testRemoteRelationshipCollectionsReplaceAtomicallyAndPreserveListOrder()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let staleChild = BigSyncRelationshipChild()
        staleChild.id = "stale"
        let firstChild = BigSyncRelationshipChild()
        firstChild.id = "first"
        let secondChild = BigSyncRelationshipChild()
        secondChild.id = "second"
        let parent = BigSyncRelationshipParent()
        parent.id = "parent"
        parent.children.append(staleChild)
        parent.relatedChildren.insert(staleChild)
        parent.favoriteChild = staleChild
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(
                [staleChild, firstChild, secondChild, parent],
                update: .modified
            )
        }

        let record = makeRecord(
            type: BigSyncRelationshipParent.className(),
            id: parent.id,
            zoneID: fixture.adapter.recordZoneID
        )
        record["children"] = [
            "\(BigSyncRelationshipChild.className()).second",
            "\(BigSyncRelationshipChild.className()).first",
        ] as CKRecordValue
        record["relatedChildren"] = [
            "\(BigSyncRelationshipChild.className()).first",
            "\(BigSyncRelationshipChild.className()).second",
        ] as CKRecordValue
        record["favoriteChild"] =
            "\(BigSyncRelationshipChild.className()).first" as CKRecordValue
        record["modifiedAt"] = Date().addingTimeInterval(60) as CKRecordValue
        record["explicitlyModifiedAt"] =
            Date().addingTimeInterval(60) as CKRecordValue

        _ = try await fixture.adapter.saveChanges(in: [record], forceSave: true)
        try await fixture.adapter.persistImportedChanges()
        await fixture.targetRealm.asyncRefresh()

        let refreshedParent = try XCTUnwrap(
            fixture.targetRealm.object(
                ofType: BigSyncRelationshipParent.self,
                forPrimaryKey: parent.id
            )
        )
        XCTAssertEqual(refreshedParent.children.map(\.id), ["second", "first"])
        XCTAssertEqual(
            Set(refreshedParent.relatedChildren.map(\.id)),
            Set(["first", "second"])
        )
        XCTAssertEqual(refreshedParent.favoriteChild?.id, "first")
        XCTAssertEqual(
            fixture.persistenceRealm.objects(PendingRelationship.self).count,
            0
        )
    }

    @BigSyncBackgroundActor
    func testRemoteRelationshipCollectionWaitsForEveryTargetBeforeReplacement()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let staleChild = BigSyncRelationshipChild()
        staleChild.id = "stale"
        let availableChild = BigSyncRelationshipChild()
        availableChild.id = "available"
        let parent = BigSyncRelationshipParent()
        parent.id = "parent"
        parent.children.append(staleChild)
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(
                [staleChild, availableChild, parent],
                update: .modified
            )
        }

        let record = makeRecord(
            type: BigSyncRelationshipParent.className(),
            id: parent.id,
            zoneID: fixture.adapter.recordZoneID
        )
        record["children"] = [
            "\(BigSyncRelationshipChild.className()).available",
            "\(BigSyncRelationshipChild.className()).late",
        ] as CKRecordValue
        record["modifiedAt"] = Date().addingTimeInterval(60) as CKRecordValue
        record["explicitlyModifiedAt"] =
            Date().addingTimeInterval(60) as CKRecordValue

        _ = try await fixture.adapter.saveChanges(in: [record], forceSave: true)
        try await fixture.adapter.persistImportedChanges()
        await fixture.targetRealm.asyncRefresh()
        XCTAssertEqual(
            fixture.targetRealm.object(
                ofType: BigSyncRelationshipParent.self,
                forPrimaryKey: parent.id
            )?.children.map(\.id),
            ["stale"]
        )
        XCTAssertEqual(
            fixture.persistenceRealm.objects(PendingRelationship.self).count,
            2
        )

        let lateChild = BigSyncRelationshipChild()
        lateChild.id = "late"
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(lateChild)
        }
        try await fixture.adapter.persistImportedChanges()
        await fixture.targetRealm.asyncRefresh()

        XCTAssertEqual(
            fixture.targetRealm.object(
                ofType: BigSyncRelationshipParent.self,
                forPrimaryKey: parent.id
            )?.children.map(\.id),
            ["available", "late"]
        )
        XCTAssertEqual(
            fixture.persistenceRealm.objects(PendingRelationship.self).count,
            0
        )
    }

    @BigSyncBackgroundActor
    func testRetryReportsDeferredRelationshipAppliedAfterPageCommit() async throws {
        for retryFetchesEmptyZonePage in [true, false] {
            let fixture = try await makeRealmAdapterFixture()
            fixture.adapter.mergePolicy = .server
            let zoneID = fixture.adapter.recordZoneID
            let database = FakeCloudKitDatabase()
            database.completesEmptyZoneChangeOperation = true
            let synchronizer = makeSynchronizer(database: database, recordZoneID: zoneID)
            synchronizer.addModelAdapter(fixture.adapter)
            let initial = try await synchronizer.synchronize()
            XCTAssertNotNil(initial.receipt)
            synchronizer.syncMode = .downloadOnly

            let original = BigSyncRelationshipChild()
            original.id = "original"
            let replacement = BigSyncRelationshipChild()
            replacement.id = "replacement"
            let parent = BigSyncRelationshipParent()
            parent.id = "deferred-import-retry"
            parent.children.append(original)
            try await fixture.targetRealm.asyncWrite {
                fixture.targetRealm.add([original, replacement, parent])
            }
            let record = makeRecord(type: BigSyncRelationshipParent.className(), id: parent.id, zoneID: zoneID)
            record["children"] = ["\(BigSyncRelationshipChild.className()).\(replacement.id)"] as CKRecordValue
            let modifiedAt = Date().addingTimeInterval(60)
            record["createdAt"] = modifiedAt as CKRecordValue
            record["modifiedAt"] = modifiedAt as CKRecordValue
            record["explicitlyModifiedAt"] = modifiedAt as CKRecordValue
            record["isDeleted"] = false as CKRecordValue
            database.databaseChangePages = [.init(changedZoneIDs: [zoneID], deletions: [], moreComing: false)]
            database.zoneChangePages = [.init(zoneID: zoneID, records: [record], deletedRecordIDs: [], moreComing: false)]
            let priorZoneCursor = await fixture.adapter.serverChangeToken
            let priorDatabaseCursor = synchronizer.storedDatabaseToken
            let rejection = NSError(domain: "DeferredRelationshipWriteFailure", code: 1)
            fixture.adapter._testBeforePendingRelationshipTargetWrite = { throw rejection }
            defer { fixture.adapter._testBeforePendingRelationshipTargetWrite = nil }

            do {
                _ = try await synchronizer.synchronize()
                XCTFail("Expected the deferred relationship application to fail")
            } catch {
                XCTAssertEqual((error as NSError).domain, rejection.domain)
                XCTAssertEqual((error as NSError).code, rejection.code)
            }
            let failedZoneCursor = await fixture.adapter.serverChangeToken
            let committedZoneCursor = try XCTUnwrap(failedZoneCursor)
            XCTAssertNotEqual(committedZoneCursor, priorZoneCursor)
            XCTAssertEqual(synchronizer.storedDatabaseToken, priorDatabaseCursor)
            fixture.persistenceRealm.refresh()
            XCTAssertEqual(fixture.persistenceRealm.objects(PendingRelationship.self)
                .filter("relationshipName == %@", "children").count, 1)
            fixture.targetRealm.refresh()
            XCTAssertEqual(parent.children.map(\.id), [original.id])

            fixture.adapter._testBeforePendingRelationshipTargetWrite = nil
            let zoneFetches = database.recordZoneChangeFetchCount
            if retryFetchesEmptyZonePage {
                database.databaseChangePages = [.init(changedZoneIDs: [zoneID], deletions: [], moreComing: false)]
            }
            let retried = try await synchronizer.synchronize()
            XCTAssertTrue(retried.didImportChanges)
            XCTAssertEqual(retried.publicationState, .complete)
            XCTAssertEqual(database.recordZoneChangeFetchCount, zoneFetches + (retryFetchesEmptyZonePage ? 1 : 0))
            if retryFetchesEmptyZonePage {
                XCTAssertEqual(database.lastRecordZoneChangeCursor, committedZoneCursor)
            }
            fixture.targetRealm.refresh()
            XCTAssertEqual(parent.children.map(\.id), [replacement.id])
            fixture.persistenceRealm.refresh()
            XCTAssertTrue(fixture.persistenceRealm.objects(PendingRelationship.self).isEmpty)
            let idle = try await synchronizer.synchronize()
            XCTAssertFalse(idle.didImportChanges)
            await synchronizer.cancelSynchronizationAndWait()
        }
    }

    @BigSyncBackgroundActor
    func testDeferredRemoteRelationshipCannotOverwriteNewerLocalEdit()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let originalChild = BigSyncRelationshipChild()
        originalChild.id = "original"
        let availableRemoteChild = BigSyncRelationshipChild()
        availableRemoteChild.id = "available"
        let localChild = BigSyncRelationshipChild()
        localChild.id = "local"
        let parent = BigSyncRelationshipParent()
        parent.id = "parent"
        parent.children.append(originalChild)
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(
                [originalChild, availableRemoteChild, localChild, parent],
                update: .modified
            )
        }

        let remoteDate = Date(timeIntervalSinceReferenceDate: 30_000)
        let record = makeRecord(
            type: BigSyncRelationshipParent.className(),
            id: parent.id,
            zoneID: fixture.adapter.recordZoneID
        )
        record["children"] = [
            "\(BigSyncRelationshipChild.className()).available",
            "\(BigSyncRelationshipChild.className()).late",
        ] as CKRecordValue
        record["modifiedAt"] = remoteDate as CKRecordValue
        record["explicitlyModifiedAt"] = remoteDate as CKRecordValue

        _ = try await fixture.adapter.saveChanges(in: [record], forceSave: true)
        try await fixture.adapter.persistImportedChanges()
        XCTAssertEqual(
            fixture.persistenceRealm.objects(PendingRelationship.self).count,
            2
        )

        let localEditDate = remoteDate.addingTimeInterval(60)
        try await fixture.targetRealm.asyncWrite {
            parent.children.removeAll()
            parent.children.append(localChild)
            parent.refreshChangeMetadata(
                explicitlyModified: true,
                at: localEditDate
            )
        }
        let lateRemoteChild = BigSyncRelationshipChild()
        lateRemoteChild.id = "late"
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(lateRemoteChild)
        }

        try await fixture.adapter.persistImportedChanges()
        await fixture.targetRealm.asyncRefresh()

        XCTAssertEqual(parent.children.map(\.id), ["local"])
        XCTAssertEqual(parent.modifiedAt, localEditDate)
        XCTAssertEqual(
            fixture.persistenceRealm.objects(PendingRelationship.self).count,
            0
        )
    }

    @BigSyncBackgroundActor
    func testNewerRemoteEmptyRelationshipReplacesMissingTargetIntent()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let parent = BigSyncRelationshipParent()
        parent.id = "parent"
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(parent)
        }
        let remoteDate = Date(timeIntervalSinceReferenceDate: 31_000)
        let relationshipRecord = makeRecord(
            type: BigSyncRelationshipParent.className(),
            id: parent.id,
            zoneID: fixture.adapter.recordZoneID
        )
        relationshipRecord["children"] = [
            "\(BigSyncRelationshipChild.className()).late"
        ] as CKRecordValue
        relationshipRecord["modifiedAt"] = remoteDate as CKRecordValue
        relationshipRecord["explicitlyModifiedAt"] = remoteDate as CKRecordValue

        _ = try await fixture.adapter.saveChanges(
            in: [relationshipRecord],
            forceSave: true
        )
        try await fixture.adapter.persistImportedChanges()
        XCTAssertEqual(
            fixture.persistenceRealm.objects(PendingRelationship.self)
                .where { $0.relationshipName == "children" }.count,
            1
        )

        // CloudKit omits empty relationship collections. Keep identical
        // metadata to prove correctness does not depend on timestamp ordering.
        let clearedRecord = makeRecord(
            type: BigSyncRelationshipParent.className(),
            id: parent.id,
            zoneID: fixture.adapter.recordZoneID
        )
        clearedRecord["modifiedAt"] = remoteDate as CKRecordValue
        clearedRecord["explicitlyModifiedAt"] = remoteDate as CKRecordValue
        let clearedResults = try await fixture.adapter.saveChanges(
            in: [clearedRecord],
            forceSave: true
        )
        XCTAssertEqual(
            clearedResults.map(\.disposition),
            [.deferred(relationshipCount: 3)]
        )
        XCTAssertEqual(
            fixture.persistenceRealm.objects(PendingRelationship.self).count,
            3
        )
        try await fixture.adapter.persistImportedChanges()
        XCTAssertTrue(parent.children.isEmpty)
        XCTAssertTrue(
            fixture.persistenceRealm.objects(PendingRelationship.self)
                .where { $0.relationshipName == "children" }.isEmpty
        )

        let lateChild = BigSyncRelationshipChild()
        lateChild.id = "late"
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(lateChild)
        }
        try await fixture.adapter.persistImportedChanges()

        XCTAssertTrue(parent.children.isEmpty)
        XCTAssertTrue(
            fixture.persistenceRealm.objects(PendingRelationship.self).isEmpty
        )
    }

    @BigSyncBackgroundActor
    func testDeferredLinksKeepUnicodeParentIdentitiesSeparate() async throws {
        let f = try await makeRealmAdapterFixture()
        let parents = [BigSyncRelationshipParent(), BigSyncRelationshipParent()]
        let children = [BigSyncRelationshipChild(), BigSyncRelationshipChild()]
        parents[0].id = "\u{00e9}"
        parents[1].id = "e\u{0301}"
        children[0].id = "first"
        children[1].id = "second"
        try f.targetRealm.write {
            f.targetRealm.add(parents)
            f.targetRealm.add(children)
        }
        let type = BigSyncRelationshipParent.className()
        try f.persistenceRealm.write {
            for (parent, child) in zip(parents, children) {
                let entity = SyncedEntity(entityType: type, identifier: type + "." + parent.id,
                                          state: SyncedEntityState.synced.rawValue)
                f.persistenceRealm.add(entity)
                let intent = PendingRelationship()
                intent.forSyncedEntity = entity
                intent.relationshipName = "favoriteChild"
                intent.targetIdentifier = child.id
                f.persistenceRealm.add(intent)
            }
        }
        try await f.adapter.persistImportedChanges()
        f.targetRealm.refresh()
        XCTAssertEqual(parents.compactMap { $0.favoriteChild?.id }, ["first", "second"])
        XCTAssertTrue(f.persistenceRealm.objects(PendingRelationship.self).isEmpty)
    }

    @BigSyncBackgroundActor
    func testReplayedLinksRetireWithoutReportingAnotherModelChange() async throws {
        let f = try await makeRealmAdapterFixture()
        let parent = BigSyncRelationshipParent()
        parent.id = "replayed"
        let first = BigSyncRelationshipChild(), second = BigSyncRelationshipChild()
        first.id = "first"
        second.id = "second"
        parent.favoriteChild = first
        parent.children.append(objectsIn: [first, second, first])
        parent.relatedChildren.insert(first)
        parent.relatedChildren.insert(second)
        try f.targetRealm.write { f.targetRealm.add(parent) }
        let type = BigSyncRelationshipParent.className()
        let name = type + "." + parent.id
        try f.persistenceRealm.write {
            f.persistenceRealm.add(SyncedEntity(entityType: type, identifier: name,
                state: SyncedEntityState.synced.rawValue))
        }
        func request(_ field: String, _ ids: [String]) -> PendingRelationshipRequest {
            .init(name: field, syncedEntityID: name, targetIdentifiers: ids,
                  sourceRecordChangeTag: nil, expectedModifiedAt: parent.modifiedAt, expectedExplicitlyModifiedAt: nil)
        }
        try await f.adapter.persistPendingRelationships([
            request("children", [first.id, second.id, first.id]),
            request("relatedChildren", [second.id, first.id, second.id]),
            request("favoriteChild", [first.id])
        ])
        let replay = try await f.adapter.persistImportedChangesReportingMutation()
        XCTAssertFalse(replay)
        XCTAssertTrue(f.persistenceRealm.objects(PendingRelationship.self).isEmpty)
        try await f.adapter.persistPendingRelationships([
            request("children", [first.id, first.id, second.id]),
            request("relatedChildren", [second.id, second.id]),
            request("favoriteChild", [])
        ])
        let changed = try await f.adapter.persistImportedChangesReportingMutation()
        XCTAssertTrue(changed)
        f.targetRealm.refresh()
        XCTAssertEqual(Array(parent.children.map(\.id)), ["first", "first", "second"])
        XCTAssertEqual(Array(parent.relatedChildren.map(\.id)), ["second"])
        XCTAssertNil(parent.favoriteChild)
        XCTAssertTrue(f.persistenceRealm.objects(PendingRelationship.self).isEmpty)
    }

#if DEBUG
    @BigSyncBackgroundActor
    func testReplacementWithCanonicallyEquivalentTargetSurvivesTrackingCleanup() async throws {
        let f = try await makeRealmAdapterFixture()
        let parent = BigSyncRelationshipParent()
        parent.id = "replacement"
        let first = BigSyncRelationshipChild(), second = BigSyncRelationshipChild()
        first.id = "\u{00e9}"
        second.id = "e\u{0301}"
        try f.targetRealm.write { f.targetRealm.add([first, second, parent]) }
        let type = BigSyncRelationshipParent.className()
        let name = type + "." + parent.id
        try f.persistenceRealm.write {
            f.persistenceRealm.add(SyncedEntity(entityType: type, identifier: name,
                state: SyncedEntityState.synced.rawValue))
        }
        let requests = [first.id, second.id].map { id in
            PendingRelationshipRequest(name: "favoriteChild", syncedEntityID: name,
                targetIdentifiers: [id], sourceRecordChangeTag: nil,
                expectedModifiedAt: parent.modifiedAt, expectedExplicitlyModifiedAt: nil)
        }
        try await f.adapter.persistPendingRelationships([requests[0]])
        f.adapter._testAfterPendingRelationshipTargetWrite = {
            try await f.adapter.persistPendingRelationships([requests[1]])
        }
        defer { f.adapter._testAfterPendingRelationshipTargetWrite = nil }
        try await f.adapter.persistImportedChanges()
        f.adapter._testAfterPendingRelationshipTargetWrite = nil
        XCTAssertEqual(f.persistenceRealm.objects(PendingRelationship.self).count, 1)
        try await f.adapter.persistImportedChanges()
        f.targetRealm.refresh()
        XCTAssertTrue(try XCTUnwrap(parent.favoriteChild).isSameObject(as: second))
        XCTAssertTrue(f.persistenceRealm.objects(PendingRelationship.self).isEmpty)
    }
#endif

    private enum DeferredRelationshipProvisionalTrackingChange: Sendable {
        case deletedLocally
        case deletedRemotely
        case pendingGeneration
        case replaceIntent
        case insertIntent
    }

    /// The adapter may share its tracking handle with an independently owned
    /// transaction. Neither provisional parent state nor provisional intent is
    /// proof that a durable deferred edge is stale or ready to apply.
    @BigSyncBackgroundActor
    private func assertDeferredRelationshipUsesCommittedTracking(
        _ change: DeferredRelationshipProvisionalTrackingChange
    ) async throws {
        let fixture = try await makeRealmAdapterFixture()
        let originalChild = BigSyncRelationshipChild()
        originalChild.id = "committed-original"
        let remoteChild = BigSyncRelationshipChild()
        remoteChild.id = "committed-remote"
        let provisionalChild = BigSyncRelationshipChild()
        provisionalChild.id = "provisional-intent"
        let parent = BigSyncRelationshipParent()
        parent.id = "committed-tracking-parent"
        parent.children.append(originalChild)
        try await fixture.targetRealm.asyncWritePreservingOwnership {
            fixture.targetRealm.add([
                originalChild, remoteChild, provisionalChild, parent,
            ])
        }

        let recordName = BigSyncRelationshipParent.className() + "." + parent.id
        // The inbound decoder strips the CloudKit record type prefix before
        // persisting deferred targets; application resolves the raw primary key.
        let remoteTarget = remoteChild.id
        let provisionalTarget = provisionalChild.id
        let hasDurableIntent: Bool
        if case .insertIntent = change {
            hasDurableIntent = false
        } else {
            hasDurableIntent = true
        }
        // Stage exactly one collection group. Downloading a complete parent
        // also stages absent set/scalar properties, whose unspecified grouping
        // order would make rollback after the first target phase ambiguous.
        try await fixture.persistenceRealm.asyncWritePreservingOwnership {
            let entity = SyncedEntity(
                entityType: BigSyncRelationshipParent.className(),
                identifier: recordName,
                state: SyncedEntityState.synced.rawValue
            )
            fixture.persistenceRealm.add(entity)
            if hasDurableIntent {
                let relationship = PendingRelationship()
                relationship.relationshipName = "children"
                relationship.forSyncedEntity = entity
                relationship.targetIdentifier = remoteTarget
                relationship.position = 0
                relationship.expectedModifiedAt = parent.modifiedAt
                relationship.expectedExplicitlyModifiedAt = parent.explicitlyModifiedAt
                fixture.persistenceRealm.add(relationship)
            }
        }
        XCTAssertEqual(
            fixture.persistenceRealm.objects(PendingRelationship.self).count,
            hasDurableIntent ? 1 : 0
        )

        let entered = AsyncGate()
        let release = AsyncGate()
        let targetPhaseReached = AsyncGate()
        let trackingRealm = fixture.persistenceRealm
        let owner = Task { @BigSyncBackgroundActor in
            do {
                try trackingRealm.beginWrite()
                // This task alone owns this transaction and never commits it.
                // Roll it back before returning, including on fixture failure.
                defer { trackingRealm.cancelWrite() }
                let entity = try XCTUnwrap(trackingRealm.object(
                    ofType: SyncedEntity.self, forPrimaryKey: recordName
                ))
                switch change {
                case .deletedLocally:
                    entity.entityState = .deletedLocally
                case .deletedRemotely:
                    entity.entityState = .deletedRemotely
                case .pendingGeneration:
                    entity.setPendingMutation(
                        generation: "provisional-generation",
                        replicaBindingGenerationIdentifier: "provisional-binding"
                    )
                case .replaceIntent:
                    let relationship = try XCTUnwrap(
                        trackingRealm.objects(PendingRelationship.self).first
                    )
                    relationship.targetIdentifier = provisionalTarget
                case .insertIntent:
                    let relationship = PendingRelationship()
                    relationship.relationshipName = "children"
                    relationship.forSyncedEntity = entity
                    relationship.targetIdentifier = provisionalTarget
                    relationship.position = 0
                    relationship.expectedModifiedAt = parent.modifiedAt
                    relationship.expectedExplicitlyModifiedAt = parent.explicitlyModifiedAt
                    trackingRealm.add(relationship)
                }
                await entered.open()
                await release.wait()
            } catch {
                // A failed begin or setup must wake the caller instead of
                // leaving it waiting for an owner which will never enter.
                await entered.open()
                throw error
            }
        }
        await entered.wait()
        do {
            guard trackingRealm.isInWriteTransaction else {
                try await owner.value
                throw NSError(
                    domain: "BigSyncKitTests.DeferredRelationshipOwner",
                    code: 1,
                    userInfo: [NSLocalizedDescriptionKey:
                        "Tracking owner did not enter its transaction"]
                )
            }
            // Rollback between target classification and tracking cleanup.
            // The original implementation called provisional deletion/pending
            // state stale, then deleted this unchanged durable edge after the
            // provisional parent mutation had already disappeared.
            fixture.adapter._testAfterPendingRelationshipTargetWrite = {
                await targetPhaseReached.open()
                await release.open()
                try await owner.value
            }
            try await fixture.adapter.persistImportedChanges()
            fixture.adapter._testAfterPendingRelationshipTargetWrite = nil
            // The committed store is empty for insertIntent, so the fixed
            // reader returns before a target phase can release the owner.
            await release.open()
            try await owner.value
        } catch {
            fixture.adapter._testAfterPendingRelationshipTargetWrite = nil
            owner.cancel()
            await release.open()
            _ = await owner.result
            throw error
        }

        XCTAssertFalse(trackingRealm.isInWriteTransaction)
        let reachedTargetPhase = await targetPhaseReached.hasOpened()
        XCTAssertEqual(reachedTargetPhase, hasDurableIntent)
        let committedEntity = try XCTUnwrap(trackingRealm.object(
            ofType: SyncedEntity.self, forPrimaryKey: recordName
        ))
        XCTAssertEqual(committedEntity.entityState, .synced)
        XCTAssertNil(committedEntity.pendingGeneration)
        XCTAssertNil(committedEntity.pendingReplicaBindingGenerationIdentifier)
        XCTAssertEqual(
            parent.children.map(\.id),
            hasDurableIntent ? ["committed-remote"] : ["committed-original"]
        )
        XCTAssertTrue(trackingRealm.objects(PendingRelationship.self).isEmpty)
        // A later import cannot recover a discarded durable edge or legitimize
        // an edge whose only staging transaction rolled back.
        try await fixture.adapter.persistImportedChanges()
        XCTAssertEqual(
            parent.children.map(\.id),
            hasDurableIntent ? ["committed-remote"] : ["committed-original"]
        )
    }

    @BigSyncBackgroundActor
    func testDeferredRelationshipIgnoresProvisionalLocalDeletion() async throws {
        try await assertDeferredRelationshipUsesCommittedTracking(.deletedLocally)
    }

    @BigSyncBackgroundActor
    func testDeferredRelationshipIgnoresProvisionalRemoteDeletion() async throws {
        try await assertDeferredRelationshipUsesCommittedTracking(.deletedRemotely)
    }

    @BigSyncBackgroundActor
    func testDeferredRelationshipIgnoresProvisionalPendingGeneration() async throws {
        try await assertDeferredRelationshipUsesCommittedTracking(.pendingGeneration)
    }

    @BigSyncBackgroundActor
    func testDeferredRelationshipUsesCommittedIntentDuringProvisionalReplacement() async throws {
        try await assertDeferredRelationshipUsesCommittedTracking(.replaceIntent)
    }

    @BigSyncBackgroundActor
    func testDeferredRelationshipDoesNotApplyProvisionalOnlyIntent() async throws {
        try await assertDeferredRelationshipUsesCommittedTracking(.insertIntent)
    }

    @BigSyncBackgroundActor
    private final class RelationshipReentryCapture {
        var callbackCount = 0
        var sawOwningWrite = false
    }

    @BigSyncBackgroundActor
    private func assertDeferredRelationshipRejectsSynchronousReentry(
        duringCleanup: Bool, revokesProvider: Bool
    ) async throws {
        let fixture = try await makeRealmAdapterFixture()
        let parent = BigSyncRelationshipParent()
        parent.id = "reentrant-parent"
        let original = BigSyncRelationshipChild()
        original.id = "original-child"
        let imported = BigSyncRelationshipChild()
        imported.id = "imported-child"
        parent.favoriteChild = original
        try fixture.targetRealm.write { fixture.targetRealm.add([original, imported, parent]) }
        let name = BigSyncRelationshipParent.className() + "." + parent.id
        let intent = PendingRelationship()
        try fixture.persistenceRealm.write {
            let entity = SyncedEntity(entityType: BigSyncRelationshipParent.className(),
                identifier: name, state: SyncedEntityState.synced.rawValue)
            fixture.persistenceRealm.add(entity)
            intent.relationshipName = "favoriteChild"
            intent.forSyncedEntity = entity
            intent.targetIdentifier = imported.id
            intent.position = 0
            intent.expectedModifiedAt = parent.modifiedAt
            intent.expectedExplicitlyModifiedAt = parent.explicitlyModifiedAt
            fixture.persistenceRealm.add(intent)
        }
        let provider = fixture.adapter.realmProvider
        defer { fixture.adapter.realmProvider = provider }
        let capture = RelationshipReentryCapture()
        let reenter: @BigSyncBackgroundActor @Sendable () -> Void = {
            // Rollback may emit another KVO event. Retire the owner only once.
            guard capture.callbackCount == 0 else { return }
            capture.callbackCount += 1
            capture.sawOwningWrite = duringCleanup
                ? fixture.persistenceRealm.isInWriteTransaction
                : fixture.targetRealm.isInWriteTransaction
            if revokesProvider { fixture.adapter.realmProvider = nil }
            else { fixture.adapter.cancelSynchronization() }
        }
        let invoke: @Sendable () -> Void = {
            // Realm emits this KVO synchronously from this actor's mutation;
            // preserve that call stack instead of scheduling a later Task.
            BigSyncBackgroundActor.shared.assumeIsolated { _ in
                let callback = unsafeBitCast(reenter, to: (@Sendable () -> Void).self)
                callback()
            }
        }
        let invalidateObservation: () -> Void
        if duringCleanup {
            let observation = intent.observe(\.isInvalidated, options: [.new]) { _, change in
                if change.newValue == true { invoke() }
            }
            invalidateObservation = { observation.invalidate() }
        } else {
            let observation = RelationshipColumnObservation(
                object: parent, keyPath: "favoriteChild", onChange: invoke)
            invalidateObservation = { observation.invalidate() }
        }
        defer { invalidateObservation() }
        do {
            try await fixture.adapter.persistImportedChanges()
            XCTFail("Synchronous KVO retired the relationship writer")
        } catch {
            XCTAssertTrue(error is CancellationError, "Unexpected error: \(error)")
        }
        invalidateObservation()
        XCTAssertEqual(capture.callbackCount, 1, "The real mutation must invoke synchronous KVO")
        XCTAssertTrue(capture.sawOwningWrite)
        XCTAssertFalse(fixture.targetRealm.isInWriteTransaction)
        XCTAssertFalse(fixture.persistenceRealm.isInWriteTransaction)
        XCTAssertEqual(parent.favoriteChild?.id, duringCleanup ? imported.id : original.id)
        XCTAssertEqual(fixture.persistenceRealm.objects(PendingRelationship.self).count, 1,
                       "A retired cleanup must roll back its intent deletion")
        fixture.adapter.realmProvider = provider
        try await fixture.adapter.unsetCancellation()
        try await fixture.adapter.persistImportedChanges()
        XCTAssertEqual(parent.favoriteChild?.id, imported.id)
        XCTAssertTrue(fixture.persistenceRealm.objects(PendingRelationship.self).isEmpty)
    }

    @BigSyncBackgroundActor
    func testDeferredRelationshipAssignmentRejectsSynchronousKVOReentry() async throws {
        for revokesProvider in [false, true] {
            try await assertDeferredRelationshipRejectsSynchronousReentry(
                duringCleanup: false, revokesProvider: revokesProvider)
        }
    }

    @BigSyncBackgroundActor
    func testDeferredRelationshipCleanupRejectsSynchronousInvalidationReentry() async throws {
        for revokesProvider in [false, true] {
            try await assertDeferredRelationshipRejectsSynchronousReentry(
                duringCleanup: true, revokesProvider: revokesProvider)
        }
    }

    private enum DeferredRelationshipOwnerChange: CaseIterable, Equatable, Sendable {
        case unchanged, cancelUnset, account, binding, namespace, provider
    }

    @BigSyncBackgroundActor
    private func assertDeferredRelationshipRejectsSuccessorOwner(waitingForTracking: Bool) async throws {
        for change in DeferredRelationshipOwnerChange.allCases {
            let fixture = try await makeRealmAdapterFixture()
            let parent = BigSyncRelationshipParent()
            parent.id = "fenced-parent"
            let original = BigSyncRelationshipChild()
            original.id = "original-child"
            let imported = BigSyncRelationshipChild()
            imported.id = "imported-child"
            parent.children.append(original)
            try fixture.targetRealm.write { fixture.targetRealm.add([original, imported, parent]) }
            let name = BigSyncRelationshipParent.className() + "." + parent.id
            try fixture.persistenceRealm.write {
                let entity = SyncedEntity(entityType: BigSyncRelationshipParent.className(),
                    identifier: name, state: SyncedEntityState.synced.rawValue)
                fixture.persistenceRealm.add(entity)
                let intent = PendingRelationship()
                intent.relationshipName = "children"
                intent.forSyncedEntity = entity
                intent.targetIdentifier = imported.id
                intent.position = 0
                intent.expectedModifiedAt = parent.modifiedAt
                intent.expectedExplicitlyModifiedAt = parent.explicitlyModifiedAt
                fixture.persistenceRealm.add(intent)
            }
            let entered = AsyncGate()
            let owner = waitingForTracking ? fixture.persistenceRealm : fixture.targetRealm
            let provider = fixture.adapter.realmProvider
            let admissionHook: @BigSyncBackgroundActor @Sendable () async throws -> Void = {
                // Start an independent owner after refresh, before the writer
                // seeks admission. The operation must wait for this owner.
                owner.beginWrite()
                await entered.open()
            }
            if waitingForTracking {
                fixture.adapter._testBeforePendingRelationshipTrackingWrite = admissionHook
            } else {
                fixture.adapter._testBeforePendingRelationshipTargetWrite = admissionHook
            }
            defer {
                fixture.adapter._testBeforePendingRelationshipTargetWrite = nil
                fixture.adapter._testBeforePendingRelationshipTrackingWrite = nil
                fixture.adapter.realmProvider = provider
                if owner.isInWriteTransaction { owner.cancelWrite() }
            }
            let operation = Task { @BigSyncBackgroundActor in
                // Always wake the caller, even if setup fails before admission.
                do { try await fixture.adapter.persistImportedChanges() }
                catch { await entered.open(); throw error }
            }
            await entered.wait()
            guard owner.isInWriteTransaction else {
                try await operation.value
                XCTFail("The independent writer did not enter")
                continue
            }
            switch change {
            case .unchanged: break
            case .cancelUnset:
                fixture.adapter.cancelSynchronization()
                try await fixture.adapter.unsetCancellation()
            case .account:
                try await fixture.adapter.activateAccountScope("successor-account")
            case .binding:
                try await fixture.adapter.activateReplicaBinding(accountScopeIdentifier: "successor-account",
                    replicaBindingGenerationIdentifier: "successor-binding")
            case .namespace:
                try await fixture.adapter.activateTransportNamespace(containerIdentifier: "iCloud.successor",
                    databaseScope: .public)
            case .provider:
                fixture.adapter.realmProvider = nil
            }
            owner.cancelWrite()
            let outcome = await operation.result
            fixture.adapter._testBeforePendingRelationshipTargetWrite = nil
            fixture.adapter._testBeforePendingRelationshipTrackingWrite = nil
            fixture.adapter.realmProvider = provider
            switch outcome {
            case .success:
                XCTAssertEqual(change, .unchanged)
            case .failure(let error):
                XCTAssertNotEqual(change, .unchanged)
                XCTAssertTrue(error is CancellationError, "Unexpected failure: \(error)")
            }
            XCTAssertEqual(parent.children.map(\.id),
                waitingForTracking || change == .unchanged ? [imported.id] : [original.id])
            XCTAssertEqual(fixture.persistenceRealm.objects(PendingRelationship.self).count,
                change == .unchanged ? 0 : 1,
                "Obsolete cleanup must retain the committed deferred intent")
            if change != .unchanged {
                // A fresh call belongs to the successor and can recover a target
                // phase that committed before the obsolete cleanup was rejected.
                try await fixture.adapter.persistImportedChanges()
                XCTAssertEqual(parent.children.map(\.id), [imported.id])
                XCTAssertTrue(fixture.persistenceRealm.objects(PendingRelationship.self).isEmpty)
            }
        }
    }

    @BigSyncBackgroundActor
    func testDeferredRelationshipTargetAdmissionRejectsSuccessorOwner() async throws {
        try await assertDeferredRelationshipRejectsSuccessorOwner(waitingForTracking: false)
    }

    @BigSyncBackgroundActor
    func testDeferredRelationshipTrackingAdmissionRejectsSuccessorOwner() async throws {
        try await assertDeferredRelationshipRejectsSuccessorOwner(waitingForTracking: true)
    }

    @BigSyncBackgroundActor
    func testCleanupRemovesDeferredRelationshipsWithRetiredRemoteDeletion()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let parent = BigSyncRelationshipParent()
        parent.id = "remotely-deleted-parent"
        let parentID = parent.id
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(parent)
        }

        let record = makeRecord(
            type: BigSyncRelationshipParent.className(),
            id: parent.id,
            zoneID: fixture.adapter.recordZoneID
        )
        record["children"] = [
            "\(BigSyncRelationshipChild.className()).missing"
        ] as CKRecordValue
        record["modifiedAt"] = Date().addingTimeInterval(60) as CKRecordValue
        record["explicitlyModifiedAt"] =
            Date().addingTimeInterval(60) as CKRecordValue

        _ = try await fixture.adapter.saveChanges(in: [record], forceSave: true)
        try await fixture.adapter.persistImportedChanges()
        try await fixture.persistenceRealm.asyncWrite {
            let alreadyOrphaned = PendingRelationship()
            alreadyOrphaned.relationshipName = "favoriteChild"
            alreadyOrphaned.targetIdentifier =
                BigSyncRelationshipChild.className() + ".also-missing"
            fixture.persistenceRealm.add(alreadyOrphaned)
        }
        XCTAssertEqual(
            fixture.persistenceRealm.objects(PendingRelationship.self).count,
            2
        )

        _ = try await fixture.adapter.deleteRecords(with: [record.recordID])
        try await fixture.adapter.cleanUp()
        await fixture.targetRealm.asyncRefresh()

        XCTAssertNil(
            fixture.targetRealm.object(
                ofType: BigSyncRelationshipParent.self,
                forPrimaryKey: parentID
            )
        )
        XCTAssertNil(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: record.recordID.recordName
            )
        )
        XCTAssertTrue(
            fixture.persistenceRealm.objects(PendingRelationship.self).isEmpty
        )
    }

    @BigSyncBackgroundActor
    func testRealmTerminalBoundaryDetectsDurablePendingMutation() async throws {
        // The receipt cut must see the durable target journal before its
        // debounced observer becomes the upload wakeup.
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "terminal-boundary-journal",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }

        XCTAssertTrue(
            try fixture.adapter.hasPendingChangesAtTerminalBoundary()
        )
    }

    @BigSyncBackgroundActor
    func testTerminalImportUsesCompletedSetupAndWakesForNewJournalEntry()
    async throws {
        // Review finding 1: rerunning setup here forwards with notifyDelegate=false
        // and suppresses the only wakeup for this durable mutation.
        let fixture = try await makeRealmAdapterFixture()
        let delegate = FakeModelAdapterDelegate()
        fixture.adapter.modelAdapterDelegate = delegate
        let object = BigSyncTrackedObject(
            id: "terminal-ready-journal",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let recordName = BigSyncTrackedObject.className()
            + ".terminal-ready-journal"
        let generation = try XCTUnwrap(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )?.generation
        )

        try await fixture.adapter.didFinishImport()

        XCTAssertEqual(delegate.uploadWakeupCount, 1)
        XCTAssertEqual(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )?.pendingGeneration,
            generation
        )
    }

    @BigSyncBackgroundActor
    func testJournalForwardingPreservesEveryGenerationAcrossPages() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let recordCount = 1_001
        let objects = (0..<recordCount).map { index in
            BigSyncTrackedObject(
                id: "paged-journal-\(index)",
                createdAt: Date(),
                modifiedAt: Date(),
                explicitlyModifiedAt: nil
            )
        }
        try await fixture.targetRealm.asyncWrite {
            for object in objects {
                fixture.targetRealm.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }

        let forwardedCount = try await fixture.adapter
            ._test_forwardPendingMutations(in: fixture.targetRealm)

        XCTAssertEqual(forwardedCount, recordCount)
        XCTAssertEqual(
            fixture.persistenceRealm.objects(SyncedEntity.self).where {
                $0.pendingGeneration != nil
            }.count,
            recordCount
        )
    }

    @BigSyncBackgroundActor
    func testFileBackedObservedJournalAndImportForwardingRetainGeneration()
    async throws {
        let fixture = try await makeRealmAdapterFixture(fileBacked: true)
        let object = BigSyncTrackedObject(
            id: "file-backed-terminal-forwarding",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let recordName = BigSyncTrackedObject.className() + "." + object.id
        let generation = try XCTUnwrap(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )?.generation
        )

        let enteredForwarding = AsyncGate()
        let releaseForwarding = AsyncGate()
        fixture.adapter._testBeforePendingMutationTrackingWrite = {
            guard !(await enteredForwarding.hasOpened()) else { return }
            await enteredForwarding.open()
            await releaseForwarding.wait()
        }
        fixture.adapter._test_enqueueObservedJournalRecordNames([recordName])
        fixture.adapter._test_startObservedRealmChangesTaskIfNeeded()
        await enteredForwarding.wait()

        let progress = ReevaluationProgressRecorder()
        let terminal = Task { @BigSyncBackgroundActor in
            try await fixture.adapter.didFinishImport(progress: { progress.append($0) })
        }
        await releaseForwarding.open()
        try await terminal.value
        XCTAssertTrue(progress.checkpoints.contains("adapter-import-setup-completed"))
        XCTAssertTrue(progress.checkpoints.contains("adapter-import-journal-snapshot-completed"))
        XCTAssertTrue(progress.checkpoints.contains("adapter-import-forwarding-completed"))
        XCTAssertTrue(progress.checkpoints.contains("adapter-import-status-completed"))
        fixture.adapter._testBeforePendingMutationTrackingWrite = nil
        fixture.persistenceRealm.refresh()
        let tracking = try XCTUnwrap(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: recordName
        ))
        XCTAssertEqual(tracking.pendingGeneration, generation)
        XCTAssertEqual(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        )?.generation, generation)
    }

    @BigSyncBackgroundActor
    func testJournalForwardingRechecksGenerationAfterPageSuspension()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "reentrant-journal-generation",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let recordName = BigSyncTrackedObject.className() + "." + object.id
        let firstGeneration = try XCTUnwrap(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )?.generation
        )
        let enteredFirstForward = AsyncGate()
        let releaseFirstForward = AsyncGate()
        fixture.adapter._testBeforePendingMutationTrackingWrite = {
            guard !(await enteredFirstForward.hasOpened()) else { return }
            await enteredFirstForward.open()
            await releaseFirstForward.wait()
        }

        let firstForward = Task { @BigSyncBackgroundActor in
            try await fixture.adapter._test_forwardPendingMutations(
                in: fixture.targetRealm
            )
        }
        await enteredFirstForward.wait()

        try await fixture.targetRealm.asyncWrite {
            object.tags.append("newer")
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let secondGeneration = try XCTUnwrap(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )?.generation
        )
        XCTAssertNotEqual(firstGeneration, secondGeneration)

        _ = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )
        XCTAssertEqual(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )?.pendingGeneration,
            secondGeneration
        )

        await releaseFirstForward.open()
        _ = try await firstForward.value
        fixture.adapter._testBeforePendingMutationTrackingWrite = nil

        XCTAssertEqual(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )?.pendingGeneration,
            secondGeneration
        )
    }

    @BigSyncBackgroundActor
    func testJournalForwardingRechecksAccountAfterSuspension() async throws {
        let scopeProperty = "cloudKitAccountScopeIdentifier"
        let fixture = try await makeRealmAdapterFixture(
            accountScopePropertyByClassName: [
                BigSyncTrackedObject.className(): scopeProperty,
            ]
        )
        try await fixture.adapter.activateAccountScope("account-a")
        let object = BigSyncTrackedObject(
            id: "reentrant-journal-account",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        object.cloudKitAccountScopeIdentifier = "account-a"
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let recordName = BigSyncTrackedObject.className() + "." + object.id
        fixture.adapter._testBeforePendingMutationTrackingWrite = {
            try await fixture.adapter.activateAccountScope("account-b")
        }

        defer { fixture.adapter._testBeforePendingMutationTrackingWrite = nil }
        do {
            _ = try await fixture.adapter
                ._test_forwardPendingMutations(in: fixture.targetRealm)
            XCTFail("A retired account must reject the old journal operation")
        } catch is CancellationError { }
        fixture.adapter._testBeforePendingMutationTrackingWrite = nil
        XCTAssertNil(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: recordName
        ))
        XCTAssertNotNil(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        ))
    }

    @BigSyncBackgroundActor
    func testPendingMutationInventoryIsReadOnlyAndPreservesAccountScope()
    async throws {
        let fixture = try await makeRealmAdapterFixture(
            accountScopePropertyByClassName: [
                BigSyncTrackedObject.className():
                    "cloudKitAccountScopeIdentifier",
            ]
        )
        for (id, scope) in [("a", "account-a"), ("b", "account-b")] {
            let object = BigSyncTrackedObject(
                id: id,
                createdAt: Date(),
                modifiedAt: Date(),
                explicitlyModifiedAt: nil
            )
            object.cloudKitAccountScopeIdentifier = scope
            try await fixture.targetRealm.asyncWrite {
                fixture.targetRealm.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }

        let inventory = try fixture.adapter.pendingMutationInventory(
            entityTypes: [BigSyncTrackedObject.className()]
        )

        XCTAssertEqual(inventory.map(\.recordName), [
            BigSyncTrackedObject.className() + ".a",
            BigSyncTrackedObject.className() + ".b",
        ])
        XCTAssertEqual(
            inventory.map(\.accountScopeIdentifier),
            ["account-a", "account-b"]
        )
        XCTAssertEqual(
            fixture.targetRealm.objects(BigSyncPendingMutation.self).count,
            2
        )
        XCTAssertTrue(fixture.persistenceRealm.objects(SyncedEntity.self)
            .isEmpty)
    }

    @BigSyncBackgroundActor
    func testInitialSetupFailureRemainsRetryable() async throws {
        // Review finding 1: a setup callback failure must not leave a non-nil
        // provider that later passes readiness checks as an empty adapter.
        let identifier = UUID().uuidString
        var persistenceConfiguration = RealmSwiftAdapter
            .defaultPersistenceConfiguration()
        persistenceConfiguration.inMemoryIdentifier =
            "retryable-setup-persistence-\(identifier)"
        var targetConfiguration = Realm.Configuration()
        targetConfiguration.inMemoryIdentifier =
            "retryable-setup-target-\(identifier)"
        targetConfiguration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistenceConfiguration,
            targetRealmConfigurations: [targetConfiguration],
            excludedClassNames: [],
            recordZoneID: CKRecordZone.ID(zoneName: "retryable-setup"),
            logger: Logger(label: "BigSyncKitTests"),
            startSetupTask: false
        )
        realmFixtureOwner.own(adapter)
        let delegate = FakeModelAdapterDelegate()
        delegate.initialSetupHandler = {
            throw TestSynchronizationError.initialSetupFailed
        }
        adapter.modelAdapterDelegate = delegate

        do {
            try await adapter.unsetCancellation()
            XCTFail("Expected initial setup failure")
        } catch TestSynchronizationError.initialSetupFailed {
        }
        XCTAssertEqual(delegate.initialSetupCount, 1)

        delegate.initialSetupHandler = nil
        try await adapter.unsetCancellation()

        XCTAssertEqual(delegate.initialSetupCount, 2)
        XCTAssertNotNil(adapter.realmProvider?.persistenceRealm)
    }

    @BigSyncBackgroundActor
    func testSetupRejectsOneTrackedTypeOwnedByMultipleTargetRealms()
    async throws {
        let identifier = UUID().uuidString
        var persistenceConfiguration = RealmSwiftAdapter
            .defaultPersistenceConfiguration()
        persistenceConfiguration.inMemoryIdentifier =
            "duplicate-owner-persistence-\(identifier)"
        var firstTarget = Realm.Configuration()
        firstTarget.inMemoryIdentifier = "duplicate-owner-first-\(identifier)"
        firstTarget.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        var secondTarget = Realm.Configuration()
        secondTarget.inMemoryIdentifier = "duplicate-owner-second-\(identifier)"
        secondTarget.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistenceConfiguration,
            targetRealmConfigurations: [firstTarget, secondTarget],
            excludedClassNames: [],
            recordZoneID: CKRecordZone.ID(zoneName: "duplicate-owner"),
            logger: Logger(label: "BigSyncKitTests"),
            startSetupTask: false
        )

        do {
            try await adapter.unsetCancellation()
            XCTFail("Expected duplicate target-Realm ownership to fail setup")
        } catch let error as RealmSwiftAdapterError {
            guard case let .duplicateTrackedEntityType(entityType) = error else {
                XCTFail("Unexpected adapter error: \(error)")
                return
            }
            XCTAssertEqual(entityType, BigSyncTrackedObject.className())
        }
        XCTAssertNil(adapter.realmProvider)
    }

    @BigSyncBackgroundActor
    func testSetupAssignsEveryMissingGenerationWithoutMutatingLiveResults()
    async throws {
        let identifier = UUID().uuidString
        var persistenceConfiguration = RealmSwiftAdapter
            .defaultPersistenceConfiguration()
        persistenceConfiguration.inMemoryIdentifier =
            "missing-generation-persistence-\(identifier)"
        var targetConfiguration = Realm.Configuration()
        targetConfiguration.inMemoryIdentifier =
            "missing-generation-target-\(identifier)"
        targetConfiguration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]

        let persistenceRealm = try await Realm(
            configuration: persistenceConfiguration,
            actor: BigSyncBackgroundActor.shared
        )
        let recordCount = 1_001
        try await persistenceRealm.asyncWrite {
            for index in 0..<recordCount {
                persistenceRealm.add(
                    SyncedEntity(
                        entityType: BigSyncTrackedObject.className(),
                        identifier: "\(BigSyncTrackedObject.className()).unattributed-\(index)",
                        state: SyncedEntityState.changed.rawValue
                    )
                )
            }
        }

        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistenceConfiguration,
            targetRealmConfigurations: [targetConfiguration],
            excludedClassNames: [],
            recordZoneID: CKRecordZone.ID(zoneName: "missing-generations"),
            logger: Logger(label: "BigSyncKitTests"),
            startSetupTask: false
        )
        realmFixtureOwner.own(adapter)

        try await adapter.unsetCancellation()
        persistenceRealm.refresh()

        XCTAssertEqual(
            persistenceRealm.objects(SyncedEntity.self).where {
                $0.state == SyncedEntityState.changed.rawValue
                    && $0.pendingGeneration != nil
            }.count,
            recordCount
        )
    }

    @BigSyncBackgroundActor
    func testSaveTokenWaitsForCompletedRealmSetupAndPropagatesFailure()
    async throws {
        let identifier = UUID().uuidString
        var persistenceConfiguration = RealmSwiftAdapter
            .defaultPersistenceConfiguration()
        persistenceConfiguration.inMemoryIdentifier =
            "token-readiness-persistence-\(identifier)"
        var targetConfiguration = Realm.Configuration()
        targetConfiguration.inMemoryIdentifier =
            "token-readiness-target-\(identifier)"
        targetConfiguration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistenceConfiguration,
            targetRealmConfigurations: [targetConfiguration],
            excludedClassNames: [],
            recordZoneID: CKRecordZone.ID(zoneName: "token-readiness"),
            logger: Logger(label: "BigSyncKitTests"),
            startSetupTask: false
        )
        realmFixtureOwner.own(adapter)
        let delegate = FakeModelAdapterDelegate()
        delegate.initialSetupHandler = {
            throw TestSynchronizationError.initialSetupFailed
        }
        adapter.modelAdapterDelegate = delegate

        do {
            try await adapter.saveToken(nil)
            XCTFail("Expected setup failure before token publication")
        } catch TestSynchronizationError.initialSetupFailed {
        }
        XCTAssertEqual(delegate.initialSetupCount, 1)
        XCTAssertEqual(
            adapter.realmProvider?.persistenceRealm?
                .objects(ServerToken.self).count,
            0
        )

        delegate.initialSetupHandler = nil
        try await adapter.saveToken(nil)

        XCTAssertEqual(delegate.initialSetupCount, 2)
        XCTAssertEqual(
            adapter.realmProvider?.persistenceRealm?
                .objects(ServerToken.self).count,
            1
        )
    }

    @BigSyncBackgroundActor
    func testRealmAdapterPersistsOpaqueRecordZoneCursorBytes() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let cursor = RecordZoneChangeCursor(
            serializedData: Data([0, 255, 17, 42])
        )

        try await fixture.adapter.saveToken(cursor)

        let persistedCursor = await fixture.adapter.serverChangeToken
        XCTAssertEqual(persistedCursor, cursor)
        XCTAssertEqual(
            fixture.persistenceRealm.objects(ServerToken.self).first?.token,
            cursor.serializedData
        )
    }

    @BigSyncBackgroundActor
    func testSetupDrainsJournalWithoutStartingSynchronization() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let delegate = FakeModelAdapterDelegate()
        fixture.adapter.modelAdapterDelegate = delegate
        let configuration = fixture.targetRealm.configuration
        try await Task { @RealmBackgroundActor in
            try await RealmBackgroundActor.shared.write(configuration: configuration) { writer in
                let object = BigSyncTrackedObject(
                    id: "setup-journal", createdAt: Date(), modifiedAt: Date(), explicitlyModifiedAt: nil
                )
                writer.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }.value

        try await fixture.adapter._test_setup()

        let persistenceRealm = try XCTUnwrap(fixture.adapter.realmProvider?.persistenceRealm)
        persistenceRealm.refresh()
        XCTAssertEqual(delegate.uploadWakeupCount, 0)
        XCTAssertNotNil(
            persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: BigSyncTrackedObject.className() + ".setup-journal"
            )
        )
    }

    @BigSyncBackgroundActor
    func testCancelledDebouncedJournalForwardingRetainsDurableWakeup()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let objectID = "cancelled-journal-forward"
        let configuration = fixture.targetRealm.configuration
        try await Task { @RealmBackgroundActor in
            try await RealmBackgroundActor.shared.write(configuration: configuration) { writer in
                let object = BigSyncTrackedObject(
                    id: objectID, createdAt: Date(), modifiedAt: Date(), explicitlyModifiedAt: nil
                )
                writer.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }.value
        let targetRealm = try XCTUnwrap(fixture.adapter.realmProvider?.targetReaderRealms?.first)
        await targetRealm.asyncRefresh()
        let recordName = BigSyncTrackedObject.className() + "." + objectID
        let expectedGeneration = try XCTUnwrap(targetRealm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: recordName
        )?.generation)

        fixture.adapter.cancelSynchronization()
        fixture.adapter._test_enqueueObservedJournalRecordNames([recordName])
        do {
            try await fixture.adapter._test_processObservedRealmChanges()
            XCTFail("Expected forwarding cancellation")
        } catch is CancellationError {
        }
        XCTAssertTrue(
            fixture.adapter._test_hasPendingObservedRealmChanges()
        )
        let cancelledPersistenceRealm = try XCTUnwrap(fixture.adapter.realmProvider?.persistenceRealm)
        cancelledPersistenceRealm.refresh()
        XCTAssertNil(
            cancelledPersistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )
        )

        try await fixture.adapter.unsetCancellation()
        try await fixture.adapter._test_processObservedRealmChanges()

        let persistenceRealm = try XCTUnwrap(fixture.adapter.realmProvider?.persistenceRealm)
        persistenceRealm.refresh()
        let tracking = try XCTUnwrap(
            persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )
        )
        XCTAssertEqual(tracking.pendingGeneration, expectedGeneration)
        XCTAssertFalse(
            fixture.adapter._test_hasPendingObservedRealmChanges()
        )
    }

    @BigSyncBackgroundActor
    func testBeginBarrierRestartsQueuedInitialSetup() async throws {
        let identifier = UUID().uuidString
        var persistenceConfiguration = RealmSwiftAdapter
            .defaultPersistenceConfiguration()
        persistenceConfiguration.inMemoryIdentifier =
            "queued-setup-persistence-\(identifier)"
        var targetConfiguration = Realm.Configuration()
        targetConfiguration.inMemoryIdentifier =
            "queued-setup-target-\(identifier)"
        targetConfiguration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistenceConfiguration,
            targetRealmConfigurations: [targetConfiguration],
            excludedClassNames: [],
            recordZoneID: CKRecordZone.ID(
                zoneName: "queued-setup-zone",
                ownerName: CKCurrentUserDefaultName
            ),
            logger: Logger(label: "BigSyncKitTests")
        )
        realmFixtureOwner.own(adapter)

        // The actor cannot start the queued bootstrap task until this test
        // suspends, so cancellation deterministically precedes setup entry.
        // This mirrors the normal begin-synchronization barrier: it owns the
        // queued bootstrap task even though the adapter was not first marked
        // cancelled by a destructive reset.
        await adapter.waitForCancellation()
        for _ in 0..<20 {
            await Task.yield()
        }

        XCTAssertNil(adapter.realmProvider)

        try await adapter.unsetCancellation()
        XCTAssertNotNil(adapter.realmProvider)
    }

    @BigSyncBackgroundActor
    func testPreSetupCacheResetClearsTrackingAndPreservesTargetJournal()
    async throws {
        let identifier = UUID().uuidString
        var persistenceConfiguration = RealmSwiftAdapter
            .defaultPersistenceConfiguration()
        persistenceConfiguration.inMemoryIdentifier =
            "pre-setup-reset-persistence-\(identifier)"
        var targetConfiguration = Realm.Configuration()
        targetConfiguration.inMemoryIdentifier =
            "pre-setup-reset-target-\(identifier)"
        targetConfiguration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]

        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistenceConfiguration,
            targetRealmConfigurations: [targetConfiguration],
            excludedClassNames: [],
            recordZoneID: CKRecordZone.ID(zoneName: "pre-setup-reset"),
            logger: Logger(label: "BigSyncKitTests"),
            startSetupTask: false
        )
        realmFixtureOwner.own(adapter)

        let persistenceRealm = try await Realm(
            configuration: persistenceConfiguration,
            actor: BigSyncBackgroundActor.shared
        )
        let targetRealm = try await Realm(
            configuration: targetConfiguration,
            actor: BigSyncBackgroundActor.shared
        )
        let objectID = "journal-survives-reset"
        let recordName = BigSyncTrackedObject.className() + "." + objectID
        let writerConfiguration = targetConfiguration
        try await Task { @RealmBackgroundActor in
            try await RealmBackgroundActor.shared.write(configuration: writerConfiguration) { writer in
                let object = BigSyncTrackedObject(
                    id: objectID, createdAt: Date(), modifiedAt: Date(), explicitlyModifiedAt: nil
                )
                writer.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }.value
        await targetRealm.asyncRefresh()
        let expectedGeneration = try XCTUnwrap(
            targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )?.generation
        )
        try await persistenceRealm.asyncWrite {
            let staleEntity = SyncedEntity(
                entityType: BigSyncTrackedObject.className(),
                identifier: "BigSyncTrackedObject.stale-account",
                state: SyncedEntityState.changed.rawValue
            )
            staleEntity.pendingGeneration = UUID().uuidString
            persistenceRealm.add(staleEntity)
            persistenceRealm.add(
                SyncedEntityType(
                    entityType: BigSyncTrackedObject.className(),
                    lastTrackedChangesAt: Date()
                )
            )
            let pendingRelationship = PendingRelationship()
            pendingRelationship.relationshipName = "favoriteChild"
            pendingRelationship.targetIdentifier = "stale-target"
            pendingRelationship.forSyncedEntity = staleEntity
            persistenceRealm.add(pendingRelationship)
            persistenceRealm.add(ServerToken())
        }
        adapter.cancelSynchronization()
        try await adapter.resetSyncCaches()
        persistenceRealm.refresh()
        targetRealm.refresh()

        XCTAssertNil(adapter.realmProvider)
        XCTAssertTrue(persistenceRealm.objects(SyncedEntity.self).isEmpty)
        XCTAssertTrue(
            persistenceRealm.objects(SyncedEntityType.self).isEmpty
        )
        XCTAssertTrue(
            persistenceRealm.objects(PendingRelationship.self).isEmpty
        )
        XCTAssertTrue(persistenceRealm.objects(ServerToken.self).isEmpty)
        XCTAssertEqual(
            targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )?.generation,
            expectedGeneration
        )
        XCTAssertNotNil(
            targetRealm.object(
                ofType: BigSyncTrackedObject.self,
                forPrimaryKey: objectID
            )
        )

        try await adapter.unsetCancellation()
        let resumedPersistenceRealm = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        resumedPersistenceRealm.refresh()
        let resumedTargetRealm = try XCTUnwrap(adapter.realmProvider?.targetReaderRealms?.first)
        await resumedTargetRealm.asyncRefresh()

        XCTAssertEqual(
            resumedPersistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )?.pendingGeneration,
            expectedGeneration
        )
        XCTAssertEqual(
            resumedTargetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )?.generation,
            expectedGeneration
        )
    }

    @BigSyncBackgroundActor
    func testChangeFeedRebuildKeepsJournalAuthorityAndDoesNotUploadUnjournaledTombstone()
    async throws {
        let diagnosticPrefix = "MR-UNDO-NATIVE change-feed-rebuild"
        print("\(diagnosticPrefix) body-entered")
        defer { print("\(diagnosticPrefix) body-exited") }
        let identifier = UUID().uuidString
        var persistenceConfiguration = RealmSwiftAdapter.defaultPersistenceConfiguration()
        persistenceConfiguration.inMemoryIdentifier = "change-feed-rebuild-persistence-\(identifier)"
        var targetConfiguration = Realm.Configuration()
        targetConfiguration.inMemoryIdentifier = "change-feed-rebuild-target-\(identifier)"
        targetConfiguration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistenceConfiguration,
            targetRealmConfigurations: [targetConfiguration],
            excludedClassNames: [],
            recordZoneID: CKRecordZone.ID(zoneName: "change-feed-rebuild-zone"),
            logger: Logger(label: "BigSyncKitTests"),
            startSetupTask: false
        )
        realmFixtureOwner.own(adapter)
        print("\(diagnosticPrefix) initial-reader-open-started")
        var targetRealm = try await Realm(
            configuration: targetConfiguration,
            actor: BigSyncBackgroundActor.shared
        )
        print("\(diagnosticPrefix) initial-reader-open-completed")
        let localOnlyID = "local-only"
        let tombstoneID = "acknowledged-tombstone"
        let journaledID = "journal-wins"
        let priorServerObjectID = "await-server-evidence"
        let writerConfiguration = targetConfiguration
        print("\(diagnosticPrefix) initial-writer-transaction-started")
        try await Task { @RealmBackgroundActor in
            try await RealmBackgroundActor.shared.write(configuration: writerConfiguration) { writer in
                // Deliberately unjournaled retained cache and acknowledged tombstone.
                writer.add(BigSyncTrackedObject(
                    id: localOnlyID, createdAt: Date(), modifiedAt: Date(), explicitlyModifiedAt: nil
                ))
                let tombstone = BigSyncTrackedObject(
                    id: tombstoneID, createdAt: Date(), modifiedAt: Date(), explicitlyModifiedAt: nil
                )
                tombstone.isDeleted = true
                writer.add(tombstone)
                writer.add(BigSyncTrackedObject(
                    id: priorServerObjectID, createdAt: Date(), modifiedAt: Date(), explicitlyModifiedAt: nil
                ))
                let journaled = BigSyncTrackedObject(
                    id: journaledID, createdAt: Date(), modifiedAt: Date(), explicitlyModifiedAt: nil
                )
                writer.add(journaled)
                journaled.refreshChangeMetadata(explicitlyModified: true)
            }
        }.value
        print("\(diagnosticPrefix) initial-writer-transaction-completed")
        print("\(diagnosticPrefix) initial-reader-refresh-started")
        await targetRealm.asyncRefresh()
        print("\(diagnosticPrefix) initial-reader-refresh-completed")
        let journalRecordName = BigSyncTrackedObject.className() + "." + journaledID
        let expectedGeneration = try XCTUnwrap(targetRealm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: journalRecordName
        )?.generation)

        print("\(diagnosticPrefix) namespace-activation-started")
        try await activateChangeFeedNamespace(adapter, account: "account-a")
        print("\(diagnosticPrefix) namespace-activation-completed")
        print("\(diagnosticPrefix) reset-preparation-started")
        try await adapter.prepareChangeFeedReset(
            accountScopeIdentifier: "account-a", epoch: 1, mode: .initialImport
        )
        print("\(diagnosticPrefix) reset-preparation-completed")
        print("\(diagnosticPrefix) server-bootstrap-started")
        try await adapter.beginChangeFeedServerBootstrap(
            accountScopeIdentifier: "account-a", epoch: 1, mode: .initialImport
        )
        print("\(diagnosticPrefix) server-bootstrap-completed")
        let provenanceRealm = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        let priorServerRecordName = BigSyncTrackedObject.className() + "." + priorServerObjectID
        // This row represents the valid prior server proof captured before a
        // real reset. It must suppress resurrection when the nil-token fetch
        // supplies neither a record nor an explicit deletion.
        print("\(diagnosticPrefix) provenance-write-started")
        try await provenanceRealm.asyncWrite {
            let provenance = RebuildProvenance()
            provenance.identifier = priorServerRecordName
            provenance.entityType = BigSyncTrackedObject.className()
            provenance.hadValidServerRecord = true
            provenance.accountScopeIdentifier = "account-a"
            provenance.epoch = 1
            provenanceRealm.add(provenance, update: .modified)
        }
        print("\(diagnosticPrefix) provenance-write-completed")
        // No remote pages are applied: this exercises exactly the post-nil-
        // token reconciliation boundary.
        print("\(diagnosticPrefix) reconciliation-started")
        try await adapter.reconcileAfterChangeFeedServerBootstrap(
            accountScopeIdentifier: "account-a", epoch: 1, mode: .initialImport
        )
        print("\(diagnosticPrefix) reconciliation-completed")
        var persistenceRealm = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        persistenceRealm.refresh()
        let localOnlyRecordName = BigSyncTrackedObject.className() + "." + localOnlyID
        let tombstoneRecordName = BigSyncTrackedObject.className() + "." + tombstoneID
        print("\(diagnosticPrefix) reconciliation-assertions-started")
        XCTAssertEqual(
            persistenceRealm.object(ofType: SyncedEntity.self, forPrimaryKey: localOnlyRecordName)?.entityState,
            .new
        )
        XCTAssertNil(persistenceRealm.object(ofType: SyncedEntity.self, forPrimaryKey: tombstoneRecordName))
        XCTAssertEqual(
            persistenceRealm.object(ofType: SyncedEntity.self, forPrimaryKey: journalRecordName)?.pendingGeneration,
            expectedGeneration
        )
        XCTAssertEqual(
            persistenceRealm.object(ofType: SyncedEntity.self, forPrimaryKey: priorServerRecordName)?.entityState,
            .awaitingServerEvidence
        )
        print("\(diagnosticPrefix) reconciliation-assertions-completed")
        print("\(diagnosticPrefix) reset-finish-started")
        try await adapter.finishChangeFeedReset(
            accountScopeIdentifier: "account-a", epoch: 1, mode: .initialImport
        )
        print("\(diagnosticPrefix) reset-finish-completed")
        persistenceRealm = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        persistenceRealm.refresh()
        print("\(diagnosticPrefix) post-finish-reader-refresh-started")
        targetRealm = try XCTUnwrap(adapter.realmProvider?.targetReaderRealms?.first)
        await targetRealm.asyncRefresh()
        print("\(diagnosticPrefix) post-finish-reader-refresh-completed")
        XCTAssertNil(persistenceRealm.object(ofType: SyncedEntity.self, forPrimaryKey: priorServerRecordName))
        XCTAssertNotNil(targetRealm.object(ofType: BigSyncTrackedObject.self, forPrimaryKey: priorServerObjectID))

        // A later explicit local edit is authoritative and recreates normal
        // upload tracking; completed rebuild state must not rediscover the
        // stale object before that journal boundary.
        print("\(diagnosticPrefix) later-writer-transaction-started")
        try await Task { @RealmBackgroundActor in
            try await RealmBackgroundActor.shared.write(configuration: writerConfiguration) { writer in
                let priorServerObject = try XCTUnwrap(writer.object(
                    ofType: BigSyncTrackedObject.self, forPrimaryKey: priorServerObjectID
                ))
                priorServerObject.modifiedAt = Date()
                priorServerObject.refreshChangeMetadata(explicitlyModified: true)
            }
        }.value
        print("\(diagnosticPrefix) later-writer-transaction-completed")
        print("\(diagnosticPrefix) later-reader-refresh-started")
        targetRealm = try XCTUnwrap(adapter.realmProvider?.targetReaderRealms?.first)
        await targetRealm.asyncRefresh()
        print("\(diagnosticPrefix) later-reader-refresh-completed")
        let laterGeneration = try XCTUnwrap(targetRealm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: priorServerRecordName
        )?.generation)
        print("\(diagnosticPrefix) cache-reset-started")
        try await adapter.resetSyncCaches()
        print("\(diagnosticPrefix) cache-reset-completed")
        let resumedPersistenceRealm = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        resumedPersistenceRealm.refresh()
        print("\(diagnosticPrefix) final-reader-refresh-started")
        targetRealm = try XCTUnwrap(adapter.realmProvider?.targetReaderRealms?.first)
        await targetRealm.asyncRefresh()
        print("\(diagnosticPrefix) final-reader-refresh-completed")
        print("\(diagnosticPrefix) final-assertions-started")
        XCTAssertEqual(
            resumedPersistenceRealm.object(
                ofType: SyncedEntity.self, forPrimaryKey: priorServerRecordName
            )?.pendingGeneration,
            laterGeneration
        )
        XCTAssertNotNil(targetRealm.object(ofType: BigSyncTrackedObject.self, forPrimaryKey: tombstoneID))
        print("\(diagnosticPrefix) final-assertions-completed")
    }

    @BigSyncBackgroundActor
    func testChangeFeedEstablishedEvidenceSurvivesMissingCachedSystemFields()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let established = SyncedEntity(
            entityType: BigSyncTrackedObject.className(),
            identifier: "established-without-system-fields",
            state: SyncedEntityState.synced.rawValue
        )
        established.encodedRecord = Data("corrupt-system-fields".utf8)
        try await fixture.persistenceRealm.asyncWrite {
            fixture.persistenceRealm.add(established)
        }

        let hasEstablishedEvidence = try await fixture.adapter
            .hasChangeFeedEstablishedServerEvidence()
        XCTAssertTrue(hasEstablishedEvidence)
    }

    @BigSyncBackgroundActor
    func testAsyncChangeFeedConsumesEveryDatabaseAndZonePageBeforeReceipt()
    async throws {
        let database = FakeCloudKitDatabase()
        let zoneID = CKRecordZone.ID(zoneName: "multipage-change-feed")
        let firstRecord = makeRecord(type: "FirstPage", id: "one", zoneID: zoneID)
        let secondRecord = makeRecord(type: "SecondPage", id: "two", zoneID: zoneID)
        database.databaseChangePages = [
            FakeDatabaseChangePage(
                changedZoneIDs: [zoneID], deletions: [], moreComing: true
            ),
            FakeDatabaseChangePage(
                changedZoneIDs: [], deletions: [], moreComing: false
            ),
        ]
        database.zoneChangePages = [
            FakeZoneChangePage(
                zoneID: zoneID, records: [firstRecord], deletedRecordIDs: [],
                moreComing: true
            ),
            FakeZoneChangePage(
                zoneID: zoneID, records: [secondRecord], deletedRecordIDs: [],
                moreComing: false
            ),
        ]
        let adapter = FakeModelAdapter(zoneID: zoneID, priorities: [])
        let synchronizer = makeSynchronizer(database: database)
        let boundaryEvents = SynchronizationBoundaryEventRecorder()
        synchronizer.synchronizationWillConsumeServerChangesHandler = {
            context in
            await boundaryEvents.recordWillConsume(context)
        }
        adapter.saveChangesHandler = {
            await boundaryEvents.recordImport()
        }
        synchronizer.addModelAdapter(adapter)

        let result = try await synchronizer.synchronize()

        let receipt = try XCTUnwrap(result.receipt)
        // The terminal post-upload poll is a third, empty database page. The
        // receipt therefore cannot be issued at the first terminal page of
        // the original database listing.
        XCTAssertEqual(database.databaseChangeFetchCount, 3)
        XCTAssertEqual(database.recordZoneChangeFetchCount, 2)
        XCTAssertEqual(
            synchronizer.storedDatabaseToken?.serializedData,
            Data("database-3".utf8)
        )
        let storedZoneCursor = await adapter.serverChangeToken
        XCTAssertEqual(storedZoneCursor?.serializedData, Data("zone-2".utf8))
        let recordedBoundary = await boundaryEvents.snapshot()
        XCTAssertEqual(recordedBoundary.events.first, "will-consume")
        XCTAssertEqual(
            recordedBoundary.events.filter { $0 == "import" }.count,
            2
        )
        XCTAssertEqual(
            recordedBoundary.context?.accountScopeIdentifier,
            receipt.accountScopeIdentifier
        )
        XCTAssertEqual(recordedBoundary.context?.runID, receipt.runID)
        let expectedBoundary = CloudKitSynchronizer
            .makeConsumedServerBoundaryIdentifier(
                containerIdentifier: synchronizer.containerIdentifier,
                databaseScope: database.databaseScope,
                accountScopeIdentifier: receipt.accountScopeIdentifier,
                replicaBindingGenerationIdentifier:
                    receipt.replicaBindingGenerationIdentifier,
                recordZoneID: zoneID,
                cursorData: Data("zone-2".utf8)
            )
        XCTAssertEqual(
            receipt.consumedServerBoundaryIdentifier,
            expectedBoundary
        )
        XCTAssertEqual(
            adapter.events.filter { $0 == "saveToken" }.count,
            2
        )
        XCTAssertEqual(
            adapter.events.filter { $0.hasPrefix("save:") },
            ["save:FirstPage", "save:SecondPage"]
        )
    }

    @BigSyncBackgroundActor
    func testRateLimitedMultiPageRelationshipImportConvergesAfterReopening() async throws {
        let fixture = try await makeRealmAdapterFixture(fileBacked: true)
        let adapter = fixture.adapter
        let zoneID = adapter.recordZoneID
        let trackingConfiguration = fixture.persistenceRealm.configuration
        let targetConfiguration = fixture.targetRealm.configuration
        let directory = try XCTUnwrap(trackingConfiguration.fileURL).deletingLastPathComponent()
        let storeURL = directory.appendingPathComponent("sync.plist")
        let backupURL = directory.appendingPathComponent("backup", isDirectory: true)
        let identifier = "paged-relationship-recovery-\(UUID().uuidString)"
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true

        func makeSync(store: FileKeyValueStore, adapter: RealmSwiftAdapter) -> CloudKitSynchronizer {
            let sync = makeSynchronizer(
                database: database, keyValueStore: store, identifier: identifier,
                recordZoneID: zoneID, backupDetectionBaseURL: backupURL
            )
            adapter.mergePolicy = .server
            sync.addModelAdapter(adapter)
            return sync
        }

        let first = makeSync(store: FileKeyValueStore(fileURL: storeURL), adapter: adapter)
        let initial = try await first.synchronize()
        XCTAssertNotNil(initial.receipt)
        first.syncMode = .downloadOnly
        let databaseCursor = try XCTUnwrap(try first.readStoredDatabaseTokenDurably())
        let initialZoneToken = await adapter.serverChangeToken
        let initialZoneCursor = try XCTUnwrap(initialZoneToken)
        let initialZoneFetches = database.recordZoneChangeFetchCount
        let initialRequestCount = database.recordZoneChangeRequests.count

        let pageSize = 200
        let parentIDs = (0..<pageSize).map { "parent-\($0)" }
        let earlyChildIDs = (0..<pageSize).map { "early-child-\($0)" }
        let lateChildIDs = (0..<pageSize).map { "late-child-\($0)" }
        let unrelatedIDs = (0..<17).map { "unrelated-\($0)" }
        let childType = BigSyncRelationshipChild.className()
        let timestamp = Date(timeIntervalSince1970: 1_700_000_000)
        func record(type: String, id: String) -> CKRecord {
            let record = makeRecord(type: type, id: id, zoneID: zoneID)
            record["createdAt"] = timestamp as CKRecordValue
            record["modifiedAt"] = timestamp as CKRecordValue
            record["explicitlyModifiedAt"] = timestamp as CKRecordValue
            record["isDeleted"] = false as CKRecordValue
            return record
        }
        let parents = parentIDs.enumerated().map { index, id in
            let parent = record(type: BigSyncRelationshipParent.className(), id: id)
            let early = "\(childType).\(earlyChildIDs[index])"
            let late = "\(childType).\(lateChildIDs[index])"
            parent["children"] = [late, early] as CKRecordValue
            parent["relatedChildren"] = [early, late] as CKRecordValue
            parent["favoriteChild"] = late as CKRecordValue
            return parent
        }
        let earlyChildren = earlyChildIDs.map { record(type: childType, id: $0) }
        let lateChildren = lateChildIDs.map { record(type: childType, id: $0) }
        let unrelated = unrelatedIDs.map { record(type: BigSyncTrackedObject.className(), id: $0) }
        let pages = [parents, earlyChildren, lateChildren, unrelated]
        database.databaseChangePages = [.init(changedZoneIDs: [zoneID], deletions: [], moreComing: false)]
        database.zoneChangePages = pages.enumerated().map { index, records in
            .init(zoneID: zoneID, records: records, deletedRecordIDs: [], moreComing: index < pages.count - 1)
        }

        // Fail the next page after the parents commit. The failed page and all
        // later pages stay available from the last committed cursor.
        let retryAfter: TimeInterval = 3
        let limitedPageRecordID = earlyChildren[0].recordID
        database.reviewZoneGate = { [weak database] in
            guard let database, database.recordZoneChangeFetchCount == initialZoneFetches + 1 else { return }
            database.reviewZoneGate = nil
            throw CKError(.partialFailure, userInfo: [CKPartialErrorsByItemIDKey: [
                limitedPageRecordID: CKError(.requestRateLimited, userInfo: [CKErrorRetryAfterKey: retryAfter]),
            ]])
        }
        let interrupted = Task { @BigSyncBackgroundActor in try await first.synchronize() }
        let watchdog = ProcessInfo.processInfo.systemUptime + 30
        while first.retrySleepUntil == nil, ProcessInfo.processInfo.systemUptime < watchdog {
            try? await Task.sleep(nanoseconds: 10_000_000)
        }
        let scheduledRetry = first.retrySleepUntil
        await first.cancelSynchronizationAndWait()
        do {
            _ = try await interrupted.value
            XCTFail("Expected cancellation during CloudKit backoff")
        } catch is CancellationError {}

        XCTAssertNotNil(scheduledRetry)
        XCTAssertEqual(try first.readStoredDatabaseTokenDurably(), databaseCursor)
        let committedZoneToken = await adapter.serverChangeToken
        let committedZoneCursor = try XCTUnwrap(committedZoneToken)
        XCTAssertNotEqual(committedZoneCursor, initialZoneCursor)
        let interruptedRequests = Array(database.recordZoneChangeRequests.dropFirst(initialRequestCount))
        XCTAssertEqual(interruptedRequests.map { $0.cursor }, [initialZoneCursor, committedZoneCursor])
        let failedRequest = try XCTUnwrap(interruptedRequests.last)
        await fixture.targetRealm.asyncRefresh()
        XCTAssertEqual(Set(fixture.targetRealm.objects(BigSyncRelationshipParent.self).map(\.id)), Set(parentIDs))
        XCTAssertTrue(fixture.targetRealm.objects(BigSyncRelationshipChild.self).isEmpty)
        fixture.persistenceRealm.refresh()
        XCTAssertEqual(fixture.persistenceRealm.objects(PendingRelationship.self).count, pageSize * 5)

        // Close the interrupted adapter's Realm readers and evict its cached
        // writer before opening both files under a new adapter and synchronizer.
        adapter.invalidateTokens()
        adapter.realmProvider = nil
        fixture.persistenceRealm.invalidate()
        fixture.targetRealm.invalidate()
        let evicted = await Task { @RealmBackgroundActor in
            await RealmBackgroundActor.shared.removeCachedRealm(for: targetConfiguration)
        }.value
        XCTAssertTrue(evicted)
        let reopenedAdapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: trackingConfiguration,
            targetRealmConfigurations: [targetConfiguration], excludedClassNames: [], recordZoneID: zoneID,
            logger: Logger(label: "BigSyncKitTests"), startSetupTask: false,
            assetDirectoryURL: directory.appendingPathComponent("reopened-assets", isDirectory: true)
        )
        let reopenedOwner = RealmAdapterFixtureOwner(testCase: self)
        reopenedOwner.own(reopenedAdapter)
        try await reopenedAdapter.ensureSetup()
        let reopenedStore = FileKeyValueStore(fileURL: storeURL)
        let resumed = makeSync(store: reopenedStore, adapter: reopenedAdapter)
        resumed.syncMode = .downloadOnly
        let retryKey = resumed.durableStateKey("TransientRetryState.v2")
        let retryState = try XCTUnwrap(try reopenedStore.durableObject(forKey: retryKey) as? [String: Any])
        let retryDeadline = try XCTUnwrap(retryState["notBefore"] as? Date)
        XCTAssertGreaterThanOrEqual(retryDeadline, failedRequest.requestedAt.addingTimeInterval(retryAfter))

        // The database page was uncommitted, so CloudKit announces the zone again.
        database.databaseChangePages = [.init(changedZoneIDs: [zoneID], deletions: [], moreComing: false)]
        let result = try await resumed.synchronize()
        XCTAssertTrue(result.didImportChanges)
        XCTAssertEqual(result.publicationState, .complete)
        XCTAssertEqual(database.lastDatabaseChangeCursor, databaseCursor)
        XCTAssertNotEqual(try resumed.readStoredDatabaseTokenDurably(), databaseCursor)
        let allRequests = Array(database.recordZoneChangeRequests.dropFirst(initialRequestCount))
        XCTAssertEqual(allRequests.map { $0.cursor }, [
            initialZoneCursor, committedZoneCursor, committedZoneCursor,
            .init(serializedData: Data("zone-\(initialZoneFetches + 2)".utf8)),
            .init(serializedData: Data("zone-\(initialZoneFetches + 3)".utf8)),
        ])
        XCTAssertEqual(allRequests.compactMap { $0.limit }, Array(repeating: pageSize, count: 5))
        let firstResumedRequest = try XCTUnwrap(allRequests.dropFirst(2).first)
        XCTAssertGreaterThanOrEqual(firstResumedRequest.requestedAt, retryDeadline)
        XCTAssertTrue(database.zoneChangePages.isEmpty)
        XCTAssertNil(try reopenedStore.durableObject(forKey: retryKey))
        let finalZoneCursor = await reopenedAdapter.serverChangeToken
        XCTAssertEqual(finalZoneCursor, .init(serializedData: Data("zone-\(initialZoneFetches + 4)".utf8)))

        let reopenedTarget = try XCTUnwrap(reopenedAdapter.realmProvider?.targetReaderRealms?.first)
        await reopenedTarget.asyncRefresh()
        let recoveredParents = reopenedTarget.objects(BigSyncRelationshipParent.self)
        XCTAssertEqual(Set(recoveredParents.map(\.id)), Set(parentIDs))
        XCTAssertEqual(Set(reopenedTarget.objects(BigSyncRelationshipChild.self).map(\.id)), Set(earlyChildIDs + lateChildIDs))
        XCTAssertEqual(Set(reopenedTarget.objects(BigSyncTrackedObject.self).map(\.id)), Set(unrelatedIDs))
        for (index, id) in parentIDs.enumerated() {
            let parent = try XCTUnwrap(reopenedTarget.object(ofType: BigSyncRelationshipParent.self, forPrimaryKey: id))
            let early = earlyChildIDs[index]
            let late = lateChildIDs[index]
            XCTAssertEqual(parent.children.map(\.id), [late, early], id)
            XCTAssertEqual(Set(parent.relatedChildren.map(\.id)), [early, late], id)
            XCTAssertEqual(parent.favoriteChild?.id, late, id)
        }
        let reopenedTracking = try XCTUnwrap(reopenedAdapter.realmProvider?.persistenceRealm)
        reopenedTracking.refresh()
        XCTAssertEqual(Set(reopenedTracking.objects(SyncedEntity.self).map(\.identifier)),
                       Set(pages.flatMap { $0 }.map { $0.recordID.recordName }))
        XCTAssertTrue(reopenedTracking.objects(PendingRelationship.self).isEmpty)
        XCTAssertTrue(reopenedTarget.objects(BigSyncPendingMutation.self).isEmpty)
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
        await resumed.cancelSynchronizationAndWait()
    }

#if DEBUG
    @BigSyncBackgroundActor
    func testProcessKillCheckpointHooksBracketConfirmationAndCompletion()
    async throws {
        let database = FakeCloudKitDatabase()
        let zoneID = CKRecordZone.ID(zoneName: "process-kill-boundaries")
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: [],
            uploadedByEntity: [
                "Bookmark": [makeRecord(type: "Bookmark", id: "one", zoneID: zoneID)]
            ]
        )
        let synchronizer = makeSynchronizer(
            database: database,
            recordZoneID: zoneID
        )
        let events = SynchronizationBoundaryEventRecorder()
        let completionDelegate = ProcessKillCompletionDelegate()
        synchronizer.delegate = completionDelegate
        synchronizer.domainPublicationScopeIdentifierProvider = {
            "process-kill-test-scope"
        }
        synchronizer.processKillCheckpointHandler = { checkpoint in
            let didUpload = adapter.events.contains {
                $0.hasPrefix("didUpload:")
            }
            let hasDurableEvidence = try synchronizer
                .cloudKitE2EDurablePublicationEvidence() != nil
            await events.record(
                "\(checkpoint.rawValue):fetches=\(database.databaseChangeFetchCount):didUpload=\(didUpload):evidence=\(hasDurableEvidence):completed=\(completionDelegate.didSync)"
            )
        }
        synchronizer.addModelAdapter(adapter)

        let result = try await synchronizer.synchronize()
        let checkpointEvents = await events.snapshot().events

        XCTAssertNotNil(result.receipt)
        XCTAssertEqual(
            checkpointEvents,
            [
                "localAcknowledgementBeforeTerminalPublication:fetches=1:didUpload=true:evidence=false:completed=false",
                "terminalEvidenceBeforeCompletionDelivery:fetches=2:didUpload=true:evidence=false:completed=false",
            ]
        )
        XCTAssertTrue(
            adapter.events.contains(where: { $0.hasPrefix("didUpload:") })
        )
        XCTAssertGreaterThanOrEqual(database.databaseChangeFetchCount, 2)
        XCTAssertTrue(completionDelegate.didSync)
        XCTAssertFalse(completionDelegate.didFail)
    }

    @BigSyncBackgroundActor
    func testProcessKillCheckpointFailureCannotPublishSuccess() async throws {
        let database = FakeCloudKitDatabase()
        let zoneID = CKRecordZone.ID(zoneName: "process-kill-failure")
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: [],
            uploadedByEntity: [
                "Bookmark": [
                    makeRecord(type: "Bookmark", id: "one", zoneID: zoneID)
                ]
            ]
        )
        let synchronizer = makeSynchronizer(
            database: database,
            recordZoneID: zoneID
        )
        let completionDelegate = ProcessKillCompletionDelegate()
        synchronizer.delegate = completionDelegate
        synchronizer.processKillCheckpointHandler = { checkpoint in
            if checkpoint == .localAcknowledgementBeforeTerminalPublication {
                throw TestSynchronizationError.terminalForwardingFailed
            }
        }
        synchronizer.addModelAdapter(adapter)

        do {
            _ = try await synchronizer.synchronize()
            XCTFail("Expected checkpoint failure")
        } catch TestSynchronizationError.terminalForwardingFailed {
        } catch {
            XCTFail("Unexpected error: \(error)")
        }
        XCTAssertFalse(completionDelegate.didSync)
        XCTAssertTrue(completionDelegate.didFail)
        XCTAssertNil(try synchronizer.cloudKitE2EDurablePublicationEvidence())
    }
#endif

    @BigSyncBackgroundActor
    func testNoChangeDrainReceiptsTheExistingConsumedZoneBoundary()
    async throws {
        let database = FakeCloudKitDatabase()
        let zoneID = CKRecordZone.ID(zoneName: "no-change-boundary")
        let adapter = FakeModelAdapter(zoneID: zoneID, priorities: [])
        try await adapter.saveToken(RecordZoneChangeCursor(
            serializedData: Data("existing-zone-cursor".utf8)
        ))
        let synchronizer = makeSynchronizer(
            database: database,
            recordZoneID: zoneID
        )
        synchronizer.storedDatabaseToken = DatabaseChangeCursor(
            serializedData: Data("existing-database-cursor".utf8)
        )
        let boundaryEvents = SynchronizationBoundaryEventRecorder()
        synchronizer.synchronizationWillConsumeServerChangesHandler = {
            context in
            await boundaryEvents.recordWillConsume(context)
        }
        synchronizer.addModelAdapter(adapter)

        let result = try await synchronizer.synchronize()

        XCTAssertFalse(result.didImportChanges)
        let receipt = try XCTUnwrap(result.receipt)
        let recordedBoundary = await boundaryEvents.snapshot()
        XCTAssertEqual(recordedBoundary.events, ["will-consume"])
        XCTAssertEqual(recordedBoundary.context?.runID, receipt.runID)
        XCTAssertEqual(
            receipt.consumedServerBoundaryIdentifier,
            CloudKitSynchronizer.makeConsumedServerBoundaryIdentifier(
                containerIdentifier: synchronizer.containerIdentifier,
                databaseScope: database.databaseScope,
                accountScopeIdentifier: receipt.accountScopeIdentifier,
                replicaBindingGenerationIdentifier:
                    receipt.replicaBindingGenerationIdentifier,
                recordZoneID: zoneID,
                cursorData: Data("existing-zone-cursor".utf8)
            )
        )
    }

    func testConsumedServerBoundaryIdentityFencesEveryReplicaNamespace()
    throws {
        let zone = CKRecordZone.ID(
            zoneName: "zone-a",
            ownerName: CKCurrentUserDefaultName
        )
        func boundary(
            container: String = "container-a",
            databaseScope: CKDatabase.Scope = .private,
            account: String = "account-a",
            binding: String? = "binding-a",
            zoneID: CKRecordZone.ID = zone,
            cursor: Data = Data("cursor-a".utf8)
        ) -> String? {
            CloudKitSynchronizer.makeConsumedServerBoundaryIdentifier(
                containerIdentifier: container,
                databaseScope: databaseScope,
                accountScopeIdentifier: account,
                replicaBindingGenerationIdentifier: binding,
                recordZoneID: zoneID,
                cursorData: cursor
            )
        }

        let baseline = try XCTUnwrap(boundary())
        XCTAssertEqual(baseline.count, 64)
        XCTAssertNotEqual(baseline, boundary(container: "container-b"))
        XCTAssertNotEqual(baseline, boundary(databaseScope: .shared))
        XCTAssertNotEqual(baseline, boundary(account: "account-b"))
        XCTAssertNotEqual(baseline, boundary(binding: "binding-b"))
        XCTAssertNotEqual(baseline, boundary(binding: nil))
        XCTAssertNotEqual(
            baseline,
            boundary(zoneID: CKRecordZone.ID(
                zoneName: "zone-b",
                ownerName: CKCurrentUserDefaultName
            ))
        )
        XCTAssertNotEqual(
            baseline,
            boundary(zoneID: CKRecordZone.ID(
                zoneName: "zone-a",
                ownerName: "owner-b"
            ))
        )
        XCTAssertNotEqual(
            baseline,
            boundary(cursor: Data("cursor-b".utf8))
        )
    }

    @BigSyncBackgroundActor
    func testRejectedWillConsumeHookPreventsDownloadedTargetVisibility()
    async throws {
        let database = FakeCloudKitDatabase()
        let zoneID = CKRecordZone.ID(zoneName: "rejected-boundary-hook")
        database.databaseChangePages = [
            FakeDatabaseChangePage(
                changedZoneIDs: [zoneID],
                deletions: [],
                moreComing: false
            ),
        ]
        database.zoneChangePages = [
            FakeZoneChangePage(
                zoneID: zoneID,
                records: [makeRecord(
                    type: "MustRemainInvisible",
                    id: "one",
                    zoneID: zoneID
                )],
                deletedRecordIDs: [],
                moreComing: false
            ),
        ]
        let adapter = FakeModelAdapter(zoneID: zoneID, priorities: [])
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.synchronizationWillConsumeServerChangesHandler = { _ in
            throw TestSynchronizationError.importedPersistenceCacheFailed
        }
        synchronizer.addModelAdapter(adapter)

        do {
            _ = try await synchronizer.synchronize()
            XCTFail("Expected the pre-consumption hook to reject the run")
        } catch TestSynchronizationError.importedPersistenceCacheFailed {
        }

        XCTAssertEqual(database.databaseChangeFetchCount, 0)
        XCTAssertEqual(database.recordZoneChangeFetchCount, 0)
        XCTAssertFalse(adapter.events.contains {
            $0.hasPrefix("save:")
        })
    }

    @BigSyncBackgroundActor
    func testAsyncChangeFeedImportFailureDoesNotAdvanceZoneOrDatabaseCursor()
    async throws {
        let database = FakeCloudKitDatabase()
        let zoneID = CKRecordZone.ID(zoneName: "token-last-import-failure")
        let record = makeRecord(type: "FailsToImport", id: "one", zoneID: zoneID)
        database.databaseChangePages = [
            FakeDatabaseChangePage(
                changedZoneIDs: [zoneID], deletions: [], moreComing: false
            )
        ]
        database.zoneChangePages = [
            FakeZoneChangePage(
                zoneID: zoneID, records: [record], deletedRecordIDs: [],
                moreComing: false
            )
        ]
        let adapter = FakeModelAdapter(zoneID: zoneID, priorities: [])
        adapter.saveChangesHandler = {
            throw TestSynchronizationError.importedPersistenceCacheFailed
        }
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(adapter)

        do {
            _ = try await synchronizer.synchronize()
            XCTFail("Expected import failure")
        } catch TestSynchronizationError.importedPersistenceCacheFailed {
        }

        XCTAssertEqual(database.databaseChangeFetchCount, 1)
        XCTAssertEqual(database.recordZoneChangeFetchCount, 1)
        XCTAssertNil(synchronizer.storedDatabaseToken)
        let storedZoneCursor = await adapter.serverChangeToken
        XCTAssertNil(storedZoneCursor)
        XCTAssertFalse(adapter.events.contains("saveToken"))
    }

    @BigSyncBackgroundActor
    func testPagePersistenceFailureKeepsBothCursorsAndRetryRefetchesPage() async throws {
        let zone = CKRecordZone.ID(zoneName: "persist-before-cursor")
        let database = FakeCloudKitDatabase()
        let synchronizer = makeSynchronizer(database: database, recordZoneID: zone)
        synchronizer.syncMode = .downloadOnly
        let adapter = FakeModelAdapter(zoneID: zone, priorities: [])
        synchronizer.addModelAdapter(adapter)
        let previousDatabaseCursor = DatabaseChangeCursor(serializedData: Data("database-before-page".utf8))
        let previousZoneCursor = RecordZoneChangeCursor(serializedData: Data("zone-before-page".utf8))
        synchronizer.storedDatabaseToken = previousDatabaseCursor
        try await adapter.saveToken(previousZoneCursor)

        let databasePage = FakeDatabaseChangePage(changedZoneIDs: [zone], deletions: [], moreComing: false)
        let record = makeRecord(type: "PersistedInbound", id: "replay", zoneID: zone)
        let zonePage = FakeZoneChangePage(zoneID: zone, records: [record], deletedRecordIDs: [], moreComing: false)
        database.databaseChangePages = [databasePage, databasePage]
        database.zoneChangePages = [zonePage, zonePage]
        adapter.persistImportedChangesError = TestSynchronizationError.importedPersistenceCacheFailed

        do {
            _ = try await synchronizer.synchronize()
            XCTFail("A failed persistence call must fail the inbound page")
        } catch TestSynchronizationError.importedPersistenceCacheFailed {}
        let zoneCursorAfterFailure = await adapter.serverChangeToken
        XCTAssertEqual(zoneCursorAfterFailure, previousZoneCursor)
        XCTAssertEqual(synchronizer.storedDatabaseToken, previousDatabaseCursor)
        XCTAssertEqual(adapter.events.filter { $0 == "saveToken" }.count, 1)
        XCTAssertEqual(database.recordZoneChangeFetchCount, 1)

        adapter.persistImportedChangesError = nil
        let retried = try await synchronizer.synchronize()
        XCTAssertTrue(retried.didImportChanges)
        XCTAssertEqual(database.lastDatabaseChangeCursor, previousDatabaseCursor)
        XCTAssertEqual(database.lastRecordZoneChangeCursor, previousZoneCursor)
        XCTAssertEqual(database.recordZoneChangeFetchCount, 2)
        XCTAssertEqual(adapter.events.filter { $0 == "save:PersistedInbound" }.count, 2)
        XCTAssertEqual(adapter.events.filter { $0 == "saveToken" }.count, 2)
        let zoneCursorAfterRetry = await adapter.serverChangeToken
        XCTAssertEqual(zoneCursorAfterRetry?.serializedData, Data("zone-2".utf8))
        XCTAssertEqual(synchronizer.storedDatabaseToken?.serializedData, Data("database-2".utf8))
        await synchronizer.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testTokenRecoveryBudgetSurvivesSuccessfulBootstrap() async throws {
        let fixture = try await makeJournaledZoneFixture(id: "token-recovery-budget")
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        // Expire each freshly obtained cursor, while allowing nil-token
        // bootstrap to complete. The sentinel settles even a broken retry loop.
        database.databaseCursorErrors = Array(repeating: .changeTokenExpired, count: 4)
            + [.permissionFailure]
        let synchronizer = makeSynchronizer(
            database: database, recordZoneID: fixture.adapter.recordZoneID
        )
        synchronizer.addModelAdapter(fixture.adapter)

        do {
            _ = try await synchronizer.synchronize()
            XCTFail("Expected the logical drain to exhaust its recovery budget")
        } catch let error as CKError {
            XCTAssertEqual(error.code, .changeTokenExpired)
        }
        XCTAssertEqual(database.databaseChangeFetchCount, 4)
        XCTAssertEqual(database.databaseCursorErrors, [.permissionFailure])
    }

    @BigSyncBackgroundActor
    func testChangeFeedResetPrepareIsIdempotentAfterCrash() async throws {
        let identifier = UUID().uuidString
        var persistenceConfiguration = RealmSwiftAdapter.defaultPersistenceConfiguration()
        persistenceConfiguration.inMemoryIdentifier = "change-feed-resume-persistence-\(identifier)"
        var targetConfiguration = Realm.Configuration()
        targetConfiguration.inMemoryIdentifier = "change-feed-resume-target-\(identifier)"
        targetConfiguration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        let zoneID = CKRecordZone.ID(zoneName: "change-feed-resume-zone")
        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistenceConfiguration,
            targetRealmConfigurations: [targetConfiguration],
            excludedClassNames: [],
            recordZoneID: zoneID,
            logger: Logger(label: "BigSyncKitTests"),
            startSetupTask: false
        )
        realmFixtureOwner.own(adapter)
        let persistenceRealm = try await Realm(
            configuration: persistenceConfiguration,
            actor: BigSyncBackgroundActor.shared
        )
        let objectID = "previously-on-server"
        let recordName = BigSyncTrackedObject.className() + "." + objectID
        let writerConfiguration = targetConfiguration
        try await Task { @RealmBackgroundActor in
            try await RealmBackgroundActor.shared.write(configuration: writerConfiguration) { writer in
                // Deliberately unjournaled: this represents an acknowledged local
                // cache of a record previously known to CloudKit.
                writer.add(BigSyncTrackedObject(
                    id: objectID, createdAt: Date(), modifiedAt: Date(), explicitlyModifiedAt: nil
                ))
            }
        }.value
        try await persistenceRealm.asyncWrite {
            persistenceRealm.add(SyncedEntity(
                entityType: BigSyncTrackedObject.className(),
                identifier: recordName,
                state: SyncedEntityState.synced.rawValue
            ))
        }

        try await activateChangeFeedNamespace(
            adapter,
            account: "resume-account"
        )

        try await adapter.prepareChangeFeedReset(
            accountScopeIdentifier: "resume-account", epoch: 7
        )
        let currentPersistenceRealm = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        currentPersistenceRealm.refresh()
        XCTAssertTrue(currentPersistenceRealm.objects(SyncedEntity.self).isEmpty)
        let captured = try XCTUnwrap(
            currentPersistenceRealm.object(
                ofType: RebuildProvenance.self,
                forPrimaryKey: recordName
            )
        )
        // A synced state remains prior-server evidence even when the optional
        // cached system fields are unavailable or corrupt.
        XCTAssertTrue(captured.hadValidServerRecord)
        let expectedAccount = captured.accountScopeIdentifier
        let expectedEpoch = captured.epoch
        let expectedState = captured.priorState

        // Simulate relaunch: the synchronizer repeats prepare for the same
        // durable migration. Original proof must survive unchanged.
        try await adapter.prepareChangeFeedReset(
            accountScopeIdentifier: "resume-account", epoch: 7
        )
        let resumedPersistenceRealm = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        resumedPersistenceRealm.refresh()
        XCTAssertTrue(resumedPersistenceRealm.objects(SyncedEntity.self).isEmpty)
        let resumed = try XCTUnwrap(
            resumedPersistenceRealm.object(
                ofType: RebuildProvenance.self,
                forPrimaryKey: recordName
            )
        )
        XCTAssertTrue(resumed.hadValidServerRecord)
        XCTAssertEqual(resumed.accountScopeIdentifier, expectedAccount)
        XCTAssertEqual(resumed.epoch, expectedEpoch)
        XCTAssertEqual(resumed.priorState, expectedState)

        try await adapter.beginChangeFeedServerBootstrap(
            accountScopeIdentifier: "resume-account", epoch: 7
        )
        try await adapter.reconcileAfterChangeFeedServerBootstrap(
            accountScopeIdentifier: "resume-account", epoch: 7
        )
        let reconciledPersistenceRealm = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        reconciledPersistenceRealm.refresh()
        XCTAssertEqual(
            reconciledPersistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )?.entityState,
            .awaitingServerEvidence
        )
        XCTAssertFalse(adapter.hasChanges)
    }

    @BigSyncBackgroundActor
    func testChangeFeedBootstrapTreatsNeverCreatedZoneAsEmptyAndUploadsJournal() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let objectID = "never-created-zone-local-edit"
        let configuration = fixture.targetRealm.configuration
        try await Task { @RealmBackgroundActor in
            try await RealmBackgroundActor.shared.write(configuration: configuration) { writer in
                let object = BigSyncTrackedObject(
                    id: objectID, createdAt: Date(), modifiedAt: Date(), explicitlyModifiedAt: nil
                )
                object.tags.append("local")
                writer.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }.value
        var targetRealm = try XCTUnwrap(fixture.adapter.realmProvider?.targetReaderRealms?.first)
        await targetRealm.asyncRefresh()
        let recordName = BigSyncTrackedObject.className() + "." + objectID
        let generation = try XCTUnwrap(targetRealm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: recordName
        )?.generation)

        let database = FakeCloudKitDatabase()
        database.zoneExists = false
        database.completesEmptyZoneChangeOperation = true
        let synchronizer = makeSynchronizer(database: database)
        // A database cursor proves only that this client has seen database
        // history. It must not falsely establish every newly configured zone.
        synchronizer.storedDatabaseToken = DatabaseChangeCursor(
            serializedData: Data("unrelated-database-history".utf8)
        )
        synchronizer.addModelAdapter(fixture.adapter)

        let result = try await synchronizer.synchronize()

        targetRealm = try XCTUnwrap(fixture.adapter.realmProvider?.targetReaderRealms?.first)
        await targetRealm.asyncRefresh()
        XCTAssertNotNil(result.receipt)
        XCTAssertEqual(database.savedZoneCount, 1)
        XCTAssertGreaterThanOrEqual(database.modifyRecordsOperationCount, 1)
        XCTAssertTrue(database.deletedZoneIDs.isEmpty)
        XCTAssertFalse(try synchronizer.configuredZoneIsTerminal(fixture.adapter.recordZoneID))
        XCTAssertNil(
            targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )
        )
        XCTAssertEqual(
            database.record(for: CKRecord.ID(
                recordName: recordName,
                zoneID: fixture.adapter.recordZoneID
            ))?["tags"] as? [String],
            ["local"]
        )
        XCTAssertNotEqual(generation, "")
    }

    @BigSyncBackgroundActor
    func testExpiredOrCorruptCursorRebuildsTrackingWithoutLosingJournal()
    async throws {
        let diagnosticPrefix = "MR-UNDO-NATIVE cursor-recovery"
        print("\(diagnosticPrefix) body-entered")
        defer { print("\(diagnosticPrefix) body-exited") }
        let recoveryErrors: [Error] = [
            CKError(.changeTokenExpired),
            CloudKitChangeFeedError.corruptCursor,
        ]

        for (index, recoveryError) in recoveryErrors.enumerated() {
            print("\(diagnosticPrefix) fixture-open-started")
            let fixture = try await makeRealmAdapterFixture()
            let database = FakeCloudKitDatabase()
            database.completesEmptyZoneChangeOperation = true
            let synchronizer = makeSynchronizer(database: database, progressHandler: {
                print("\(diagnosticPrefix) progress \($0)")
            })
            synchronizer.addModelAdapter(fixture.adapter)

            // Complete the one-time transport migration first. The injected
            // cursor failure below must request a *new* server-first epoch,
            // not rely on first-install behavior.
            print("\(diagnosticPrefix) synchronization-request-started")
            _ = try await synchronizer.synchronize()

            let objectID = "cursor-recovery-\(index)"
            let configuration = fixture.targetRealm.configuration
            try await Task { @RealmBackgroundActor in
                print("\(diagnosticPrefix) writer-transaction-started")
                try await RealmBackgroundActor.shared.write(configuration: configuration) { realm in
                    let object = BigSyncTrackedObject(
                        id: objectID,
                        createdAt: Date(),
                        modifiedAt: Date(),
                        explicitlyModifiedAt: nil
                    )
                    object.tags.append("durable-local")
                    realm.add(object)
                    object.refreshChangeMetadata(explicitlyModified: true)
                }
            }.value
            var targetRealm = try XCTUnwrap(fixture.adapter.realmProvider?.targetReaderRealms?.first)
            print("\(diagnosticPrefix) reader-refresh-started")
            await targetRealm.asyncRefresh()
            let recordName = BigSyncTrackedObject.className() + "." + objectID
            let generation = try XCTUnwrap(
                targetRealm.object(
                    ofType: BigSyncPendingMutation.self,
                    forPrimaryKey: recordName
                )?.generation
            )
            database.nextDatabaseChangesError = recoveryError

            print("\(diagnosticPrefix) synchronization-request-started")
            let result = try await synchronizer.synchronize()

            targetRealm = try XCTUnwrap(fixture.adapter.realmProvider?.targetReaderRealms?.first)
            print("\(diagnosticPrefix) reader-refresh-started")
            await targetRealm.asyncRefresh()
            XCTAssertNotNil(result.receipt)
            XCTAssertNil(
                targetRealm.object(
                    ofType: BigSyncPendingMutation.self,
                    forPrimaryKey: recordName
                )
            )
            XCTAssertEqual(
                database.record(
                    for: CKRecord.ID(
                        recordName: recordName,
                        zoneID: fixture.adapter.recordZoneID
                    )
                )?["tags"] as? [String],
                ["durable-local"]
            )
            XCTAssertFalse(generation.isEmpty)
        }
    }

    @BigSyncBackgroundActor
    func testCancellingAStalledAsyncZoneLookupReleasesSynchronization()
    async throws {
        let fixture = try await makeJournaledZoneFixture(
            id: "stalled-zone-lookup"
        )
        let database = FakeCloudKitDatabase()
        database.zoneExists = false
        database.completesEmptyZoneChangeOperation = true
        database.completesRecordZoneFetches = false
        let enteredLookup = AsyncGate()
        database.recordZoneFetchHandler = {
            Task { await enteredLookup.open() }
        }
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(fixture.adapter)

        let synchronization = Task { @BigSyncBackgroundActor in
            try await synchronizer.synchronize()
        }
        await enteredLookup.wait()
        await synchronizer.cancelSynchronizationAndWait()

        do {
            _ = try await synchronization.value
            XCTFail("Expected cancellation")
        } catch is CancellationError {
            // Expected: the caller is released even if CloudKit was suspended.
        }
        XCTAssertEqual(database.savedZoneCount, 0)
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
        XCTAssertEqual(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: fixture.recordName
            )?.generation,
            fixture.generation
        )
    }

    @BigSyncBackgroundActor
    func testZoneLifecycleAccountReplacementNeverPublishesUpload()
    async throws {
        for boundary in ["fetch", "save"] {
            let fixture = try await makeJournaledZoneFixture(
                id: "zone-account-switch-\(boundary)"
            )
            let database = FakeCloudKitDatabase()
            database.completesEmptyZoneChangeOperation = true
            if boundary == "fetch" {
                database.zoneExists = true
                database.accountIdentifierAfterNextZoneFetch = "other-account"
            } else {
                database.zoneExists = false
                database.accountIdentifierAfterNextZoneSave = "other-account"
            }
            let synchronizer = makeSynchronizer(
                database: database,
                accountIdentifierProvider: { database.accountIdentifier }
            )
            synchronizer.addModelAdapter(fixture.adapter)

            // A normal fresh fetch persists its first zone cursor before the
            // upload phase, so an already-existing zone does not subsequently
            // require lifecycle setup. Exercise the lifecycle boundary itself
            // with the same active account context the synchronization run
            // installs before any CloudKit work.
            let attemptID = synchronizer.synchronizationAttemptID
            synchronizer.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
            synchronizer.activeRunContext = CloudKitSynchronizer.RunContext(
                attemptID: attemptID,
                runID: synchronizer.synchronizationRunID,
                accountIdentifier: "test-account",
                accountScopeIdentifier: "test-account-scope"
            )

            do {
                try await synchronizer.setupRecordZoneID(
                    fixture.adapter.recordZoneID,
                    attemptID: attemptID
                ) { error in
                    if let error {
                        throw error
                    }
                }
                XCTFail("Expected account replacement at \(boundary)")
            } catch {
                XCTAssertTrue(isAccountReplacementFailure(error), "Unexpected error: \(error)")
            }

            XCTAssertEqual(database.modifyRecordsOperationCount, 0)
            XCTAssertEqual(
                fixture.targetRealm.object(
                    ofType: BigSyncPendingMutation.self,
                    forPrimaryKey: fixture.recordName
                )?.generation,
                fixture.generation
            )
        }
    }

    @BigSyncBackgroundActor
    func testChangeFeedBootstrapNeverRecreatesAnEstablishedMissingZone() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let objectID = "established-zone-local-edit"
        let configuration = fixture.targetRealm.configuration
        try await Task { @RealmBackgroundActor in
            try await RealmBackgroundActor.shared.write(configuration: configuration) { writer in
                let object = BigSyncTrackedObject(
                    id: objectID, createdAt: Date(), modifiedAt: Date(), explicitlyModifiedAt: nil
                )
                object.tags.append("preserve-me")
                writer.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }.value
        var targetRealm = try XCTUnwrap(fixture.adapter.realmProvider?.targetReaderRealms?.first)
        await targetRealm.asyncRefresh()
        let recordName = BigSyncTrackedObject.className() + "." + objectID
        let generation = try XCTUnwrap(targetRealm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: recordName
        )?.generation)

        let database = FakeCloudKitDatabase()
        database.zoneExists = false
        let synchronizer = makeSynchronizer(
            database: database,
            recordZoneID: fixture.adapter.recordZoneID
        )
        try synchronizer.markConfiguredZoneEstablished(
            fixture.adapter.recordZoneID,
            accountScopeIdentifier:
                CloudKitSynchronizer.accountScopeIdentifier(
                    for: database.accountIdentifier
                )
        )
        synchronizer.addModelAdapter(fixture.adapter)

        for _ in 0..<2 {
            do {
                _ = try await synchronizer.synchronize()
                XCTFail("Expected the established missing zone to block sync")
            } catch ChangeFeedMigrationError.establishedZoneUnavailable(
                let zoneID,
                _
            ) {
                XCTAssertEqual(zoneID, fixture.adapter.recordZoneID)
            } catch {
                XCTFail("Unexpected error: \(error)")
            }
        }

        targetRealm = try XCTUnwrap(fixture.adapter.realmProvider?.targetReaderRealms?.first)
        await targetRealm.asyncRefresh()
        let object = try XCTUnwrap(targetRealm.object(
            ofType: BigSyncTrackedObject.self, forPrimaryKey: objectID
        ))
        XCTAssertEqual(Array(object.tags), ["preserve-me"])
        XCTAssertEqual(
            targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )?.generation,
            generation
        )
        XCTAssertEqual(database.savedZoneCount, 0)
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
    }

    @BigSyncBackgroundActor
    func testChangeFeedBootstrapTreatsDatabaseZoneDeletionAsTerminalEvidence()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let objectID = "database-deleted-zone-local-edit"
        let configuration = fixture.targetRealm.configuration
        try await Task { @RealmBackgroundActor in
            try await RealmBackgroundActor.shared.write(configuration: configuration) { writer in
                let object = BigSyncTrackedObject(
                    id: objectID, createdAt: Date(), modifiedAt: Date(), explicitlyModifiedAt: nil
                )
                object.tags.append("preserve-me")
                writer.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }.value
        var targetRealm = try XCTUnwrap(fixture.adapter.realmProvider?.targetReaderRealms?.first)
        await targetRealm.asyncRefresh()
        let recordName = BigSyncTrackedObject.className() + "." + objectID
        let generation = try XCTUnwrap(targetRealm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: recordName
        )?.generation)

        let database = FakeCloudKitDatabase()
        database.zoneExists = false
        database.databaseDeletedZoneIDs = [fixture.adapter.recordZoneID]
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(fixture.adapter)

        do {
            _ = try await synchronizer.synchronize()
            XCTFail("Expected server deletion history to block zone recreation")
        } catch ChangeFeedMigrationError.establishedZoneUnavailable(
            let zoneID,
            _
        ) {
            XCTAssertEqual(zoneID, fixture.adapter.recordZoneID)
        } catch {
            XCTFail("Unexpected error: \(error)")
        }

        targetRealm = try XCTUnwrap(fixture.adapter.realmProvider?.targetReaderRealms?.first)
        await targetRealm.asyncRefresh()
        let object = try XCTUnwrap(targetRealm.object(
            ofType: BigSyncTrackedObject.self, forPrimaryKey: objectID
        ))
        XCTAssertTrue(
            try synchronizer.configuredZoneIsEstablished(
                fixture.adapter.recordZoneID
            )
        )
        XCTAssertTrue(
            try synchronizer.configuredZoneIsTerminal(
                fixture.adapter.recordZoneID
            )
        )
        XCTAssertEqual(Array(object.tags), ["preserve-me"])
        XCTAssertEqual(
            targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )?.generation,
            generation
        )
        XCTAssertEqual(database.savedZoneCount, 0)
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
    }

    @BigSyncBackgroundActor
    func testPurgedZoneNeverReuploadsAndSurfacesDurableReason()
    async throws {
        let fixture = try await makeJournaledZoneFixture(
            id: "purged-zone-local-edit"
        )
        let database = FakeCloudKitDatabase()
        database.zoneExists = false
        database.databaseChangePages = [FakeDatabaseChangePage(
            changedZoneIDs: [],
            deletions: [CloudKitZoneDeletion(
                zoneID: fixture.adapter.recordZoneID,
                kind: .purged
            )],
            moreComing: false
        )]
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(fixture.adapter)

        do {
            _ = try await synchronizer.synchronize()
            XCTFail("Expected purged CloudKit zone to stop synchronization")
        } catch ChangeFeedMigrationError.establishedZoneUnavailable(
            let zoneID,
            let kind
        ) {
            XCTAssertEqual(zoneID, fixture.adapter.recordZoneID)
            XCTAssertEqual(kind, .purged)
        }

        await fixture.targetRealm.asyncRefresh()
        XCTAssertEqual(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: fixture.recordName
            )?.generation,
            fixture.generation
        )
        XCTAssertEqual(database.savedZoneCount, 0)
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
        XCTAssertEqual(
            try synchronizer.configuredZoneTerminalState(
                fixture.adapter.recordZoneID
            )?.deletionKind,
            .purged
        )
        let health = try await synchronizer.syncHealthSnapshot()
        XCTAssertEqual(health?.category, .terminalZoneUnavailable)
        XCTAssertEqual(health?.terminalZoneDeletionKind, .purged)

        // A later caller must receive the durable terminal reason immediately;
        // it must not enqueue a waiter behind the deliberately quiescent zone.
        do {
            _ = try await synchronizer.synchronize()
            XCTFail("Expected the purged zone to remain terminal")
        } catch ChangeFeedMigrationError.establishedZoneUnavailable(
            let zoneID,
            let kind
        ) {
            XCTAssertEqual(zoneID, fixture.adapter.recordZoneID)
            XCTAssertEqual(kind, .purged)
        }
        XCTAssertEqual(database.savedZoneCount, 0)
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
    }

    @BigSyncBackgroundActor
    func testEncryptedDataResetRebuildsJournalAndPreservesTargetRealm()
    async throws {
        let diagnosticPrefix = "MR-UNDO-NATIVE encrypted-reset"
        print("\(diagnosticPrefix) body-entered")
        defer { print("\(diagnosticPrefix) body-exited") }
        print("\(diagnosticPrefix) fixture-open-started")
        let fixture = try await makeRealmAdapterFixture()
        let now = Date()
        let liveID = "encrypted-reset-live"
        let tombstoneID = "encrypted-reset-tombstone"
        let configuration = fixture.targetRealm.configuration
        try await Task { @RealmBackgroundActor in
            print("\(diagnosticPrefix) writer-transaction-started")
            try await RealmBackgroundActor.shared.write(configuration: configuration) { realm in
                // Retained pre-journal live data is intentional reset coverage.
                let live = BigSyncTrackedObject(
                    id: liveID, createdAt: now, modifiedAt: now,
                    explicitlyModifiedAt: now
                )
                live.tags.append("local-live")
                let tombstone = BigSyncTrackedObject(
                    id: tombstoneID, createdAt: now, modifiedAt: now,
                    explicitlyModifiedAt: nil
                )
                tombstone.tags.append("local-tombstone")
                realm.add(live)
                realm.add(tombstone)
                tombstone.isDeleted = true
                tombstone.refreshChangeMetadata(explicitlyModified: true, at: now)
            }
        }.value
        var targetRealm = try XCTUnwrap(fixture.adapter.realmProvider?.targetReaderRealms?.first)
        print("\(diagnosticPrefix) reader-refresh-started")
        await targetRealm.asyncRefresh()
        let liveRecordName = BigSyncTrackedObject.className() + "." + liveID
        let tombstoneRecordName = BigSyncTrackedObject.className() + "." + tombstoneID
        XCTAssertNil(targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: liveRecordName
        ))
        XCTAssertNotNil(targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: tombstoneRecordName
        ))

        let database = FakeCloudKitDatabase()
        database.zoneExists = false
        database.completesEmptyZoneChangeOperation = true
        database.databaseChangePages = [FakeDatabaseChangePage(
            changedZoneIDs: [],
            deletions: [CloudKitZoneDeletion(
                zoneID: fixture.adapter.recordZoneID,
                kind: .encryptedDataReset
            )],
            moreComing: false
        )]
        let synchronizer = makeSynchronizer(database: database, progressHandler: {
            print("\(diagnosticPrefix) progress \($0)")
        })
        synchronizer.addModelAdapter(fixture.adapter)

        print("\(diagnosticPrefix) synchronization-request-started")
        let result = try await synchronizer.synchronize()

        XCTAssertNotNil(result.receipt)
        XCTAssertEqual(database.savedZoneCount, 1)
        XCTAssertEqual(
            database.record(for: CKRecord.ID(
                recordName: liveRecordName,
                zoneID: fixture.adapter.recordZoneID
            ))?["tags"] as? [String],
            ["local-live"]
        )
        XCTAssertNil(database.record(for: CKRecord.ID(
            recordName: tombstoneRecordName,
            zoneID: fixture.adapter.recordZoneID
        )))
        targetRealm = try XCTUnwrap(fixture.adapter.realmProvider?.targetReaderRealms?.first)
        print("\(diagnosticPrefix) reader-refresh-started")
        await targetRealm.asyncRefresh()
        let live = try XCTUnwrap(targetRealm.object(
            ofType: BigSyncTrackedObject.self, forPrimaryKey: liveID
        ))
        XCTAssertEqual(Array(live.tags), ["local-live"])
        // The reset never deletes target data. After the recovered upload is
        // acknowledged, ordinary tombstone cleanup may physically remove an
        // object the user had already deleted.
        XCTAssertNil(targetRealm.object(
            ofType: BigSyncTrackedObject.self,
            forPrimaryKey: tombstoneID
        ))
        XCTAssertNil(targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: liveRecordName
        ))
        XCTAssertNil(targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: tombstoneRecordName
        ))
        XCTAssertFalse(
            try synchronizer.configuredZoneIsTerminal(
                fixture.adapter.recordZoneID
            )
        )
        let health = try await synchronizer.syncHealthSnapshot()
        XCTAssertEqual(health?.category, .succeeded)
        XCTAssertNil(health?.terminalZoneDeletionKind)
    }

    @BigSyncBackgroundActor
    func testRejectedRemoteConflictCreatesDurableJournalGeneration()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let localDate = Date()
        let remoteDate = localDate.addingTimeInterval(-60)
        let object = BigSyncTrackedObject(
            id: "rejected-remote-conflict",
            createdAt: localDate,
            modifiedAt: localDate,
            explicitlyModifiedAt: localDate
        )
        object.tags.append("local")
        try await fixture.targetRealm.asyncWrite {
            // Deliberately model pre-journal local state. The conflict decision
            // below must durably claim it before retaining local values.
            fixture.targetRealm.add(object)
        }
        let recordName = BigSyncTrackedObject.className() + "." + object.id
        XCTAssertNil(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        ))

        let remoteRecord = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: object.id,
            zoneID: fixture.adapter.recordZoneID
        )
        remoteRecord["createdAt"] = remoteDate as CKRecordValue
        remoteRecord["modifiedAt"] = remoteDate as CKRecordValue
        remoteRecord["explicitlyModifiedAt"] = remoteDate as CKRecordValue
        remoteRecord["isDeleted"] = false as CKRecordValue
        remoteRecord["tags"] = ["remote"] as CKRecordValue

        fixture.adapter.mergePolicy = .custom
        _ = try await fixture.adapter.saveChanges(
            in: [remoteRecord],
            forceSave: true
        )
        try await fixture.adapter.persistImportedChanges()
        await fixture.targetRealm.asyncRefresh()

        XCTAssertEqual(Array(object.tags), ["local"])
        let mutationGeneration = try XCTUnwrap(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )?.generation
        )
        try await fixture.adapter.didFinishImport()
        let prepared = try await fixture.adapter.preparedRecordsToUpload(
            limit: 10,
            restrictedToEntityType: nil
        )
        XCTAssertEqual(prepared.count, 1)
        XCTAssertEqual(prepared.first?.record.recordID.recordName, recordName)
        XCTAssertEqual(prepared.first?.generation, mutationGeneration)
        XCTAssertEqual(
            prepared.first?.record["tags"] as? [String],
            ["local"]
        )
    }

    @BigSyncBackgroundActor
    func testRejectsRealmAdaptersForDifferentZonesThatShareTrackingRealm() async throws {
        let nonce = UUID().uuidString
        var sharedPersistence = RealmSwiftAdapter.defaultPersistenceConfiguration()
        sharedPersistence.inMemoryIdentifier = "shared-tracking-\(nonce)"

        func makeAdapter(
            persistence: Realm.Configuration,
            zoneName: String,
            targetIdentifier: String
        ) -> RealmSwiftAdapter {
            var target = Realm.Configuration()
            target.inMemoryIdentifier = targetIdentifier
            target.objectTypes = [
                BigSyncTrackedObject.self,
                BigSyncPendingMutation.self,
            ]
            return RealmSwiftAdapter(
                persistenceRealmConfiguration: persistence,
                targetRealmConfigurations: [target],
                excludedClassNames: [],
                recordZoneID: CKRecordZone.ID(zoneName: zoneName),
                logger: Logger(label: "BigSyncKitTests"),
                startSetupTask: false
            )
        }

        let first = makeAdapter(
            persistence: sharedPersistence,
            zoneName: "shared-tracking-first-\(nonce)",
            targetIdentifier: "shared-tracking-target-first-\(nonce)"
        )
        let conflicting = makeAdapter(
            persistence: sharedPersistence,
            zoneName: "shared-tracking-second-\(nonce)",
            targetIdentifier: "shared-tracking-target-second-\(nonce)"
        )
        var distinctPersistence = RealmSwiftAdapter.defaultPersistenceConfiguration()
        distinctPersistence.inMemoryIdentifier = "distinct-tracking-\(nonce)"
        let distinct = makeAdapter(
            persistence: distinctPersistence,
            zoneName: "distinct-tracking-\(nonce)",
            targetIdentifier: "distinct-tracking-target-\(nonce)"
        )

        let synchronizer = makeSynchronizer()
        XCTAssertTrue(synchronizer.canAddModelAdapter(first))
        synchronizer.addModelAdapter(first)
        XCTAssertTrue(synchronizer.canAddModelAdapter(first))
        XCTAssertFalse(synchronizer.canAddModelAdapter(conflicting))
        let replacement = makeAdapter(
            persistence: distinctPersistence,
            zoneName: first.recordZoneID.zoneName,
            targetIdentifier: "replacement-target-\(nonce)"
        )
        XCTAssertFalse(synchronizer.canAddModelAdapter(replacement))
        XCTAssertFalse(synchronizer.canAddModelAdapter(distinct))
        XCTAssertEqual(synchronizer.modelAdapters.count, 1)
    }

    @BigSyncBackgroundActor
    func testChangeFeedBootstrapSameDeviceRecordPreservesJournaledPayloadAndGeneration()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let baseline = Date(timeIntervalSinceReferenceDate: 40_000)
        let object = BigSyncTrackedObject(
            id: "bootstrap-local-wins",
            createdAt: baseline,
            modifiedAt: baseline,
            explicitlyModifiedAt: baseline
        )
        object.tags.append("local")
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let recordName = BigSyncTrackedObject.className() + "." + object.id
        let generation = try XCTUnwrap(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )?.generation
        )

        try await activateChangeFeedNamespace(
            fixture.adapter,
            account: "bootstrap-account"
        )

        try await fixture.adapter.prepareChangeFeedReset(
            accountScopeIdentifier: "bootstrap-account", epoch: 1
        )
        try await fixture.adapter.beginChangeFeedServerBootstrap(
            accountScopeIdentifier: "bootstrap-account", epoch: 1
        )
        let olderSameDeviceRecord = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: object.id,
            zoneID: fixture.adapter.recordZoneID
        )
        olderSameDeviceRecord["createdAt"] = baseline as CKRecordValue
        olderSameDeviceRecord["modifiedAt"] = baseline.addingTimeInterval(-60) as CKRecordValue
        olderSameDeviceRecord["explicitlyModifiedAt"] = baseline.addingTimeInterval(-60) as CKRecordValue
        olderSameDeviceRecord["isDeleted"] = false as CKRecordValue
        olderSameDeviceRecord["tags"] = ["server"] as CKRecordValue
        olderSameDeviceRecord[cloudKitSynchronizerDeviceUUIDKey] = "this-device" as CKRecordValue

        _ = try await fixture.adapter.saveChanges(
            in: [olderSameDeviceRecord], forceSave: true
        )
        try await fixture.adapter.reconcileAfterChangeFeedServerBootstrap(
            accountScopeIdentifier: "bootstrap-account", epoch: 1
        )
        await fixture.targetRealm.asyncRefresh()

        XCTAssertEqual(Array(object.tags), ["local"])
        XCTAssertEqual(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )?.generation,
            generation
        )
        let prepared = try await fixture.adapter.preparedRecordsToUpload(
            limit: 1, restrictedToEntityType: nil
        )
        let upload = try XCTUnwrap(prepared.first)
        XCTAssertEqual(upload.generation, generation)
        XCTAssertEqual(upload.record.recordID.recordName, recordName)
        XCTAssertEqual(upload.record["tags"] as? [String], ["local"])
    }

    @BigSyncBackgroundActor
    func testPreSetupCacheResetPropagatesTrackingRealmOpenFailure()
    async throws {
        let identifier = UUID().uuidString
        var persistenceConfiguration = RealmSwiftAdapter
            .defaultPersistenceConfiguration()
        persistenceConfiguration.fileURL = URL(
            fileURLWithPath: NSTemporaryDirectory(),
            isDirectory: true
        ).appendingPathComponent(
            "missing-read-only-reset-\(identifier).realm"
        )
        persistenceConfiguration.shouldCompactOnLaunch = nil
        persistenceConfiguration.readOnly = true
        var targetConfiguration = Realm.Configuration()
        targetConfiguration.inMemoryIdentifier =
            "failed-pre-setup-reset-target-\(identifier)"
        targetConfiguration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistenceConfiguration,
            targetRealmConfigurations: [targetConfiguration],
            excludedClassNames: [],
            recordZoneID: CKRecordZone.ID(zoneName: "failed-pre-setup-reset"),
            logger: Logger(label: "BigSyncKitTests"),
            startSetupTask: false
        )
        let targetRealm = try await Realm(
            configuration: targetConfiguration,
            actor: BigSyncBackgroundActor.shared
        )
        let mutation = BigSyncPendingMutation(
            recordName: "\(BigSyncTrackedObject.className()).durable",
            entityType: BigSyncTrackedObject.className(),
            objectIdentifier: "durable"
        )
        try await targetRealm.asyncWrite {
            targetRealm.add(mutation)
        }
        adapter.cancelSynchronization()

        do {
            try await adapter.resetSyncCaches()
            XCTFail("Expected the tracking Realm open to fail")
        } catch {
            XCTAssertNil(adapter.realmProvider)
        }

        targetRealm.refresh()
        XCTAssertEqual(
            targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: mutation.recordName
            )?.generation,
            mutation.generation
        )
    }

    @BigSyncBackgroundActor
    func testAccountSwitchDefersTrackingResetUntilProvenancePreparation()
    async throws {
        let identifier = UUID().uuidString
        var persistenceConfiguration = RealmSwiftAdapter
            .defaultPersistenceConfiguration()
        persistenceConfiguration.inMemoryIdentifier =
            "pre-setup-account-reset-persistence-\(identifier)"
        var targetConfiguration = Realm.Configuration()
        targetConfiguration.inMemoryIdentifier =
            "pre-setup-account-reset-target-\(identifier)"
        targetConfiguration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        let persistenceRealm = try await Realm(
            configuration: persistenceConfiguration,
            actor: BigSyncBackgroundActor.shared
        )
        let staleRecordName = "\(BigSyncTrackedObject.className()).account-a"
        try await persistenceRealm.asyncWrite {
            let staleEntity = SyncedEntity(
                entityType: BigSyncTrackedObject.className(),
                identifier: staleRecordName,
                state: SyncedEntityState.synced.rawValue
            )
            persistenceRealm.add(staleEntity)
            let pendingRelationship = PendingRelationship()
            pendingRelationship.relationshipName = "children"
            pendingRelationship.targetIdentifier = "account-a-target"
            pendingRelationship.forSyncedEntity = staleEntity
            persistenceRealm.add(pendingRelationship)
            persistenceRealm.add(ServerToken())
        }

        let database = FakeCloudKitDatabase()
        database.accountIdentifier = "account-a"
        database.completesEmptyZoneChangeOperation = true
        let synchronizer = makeSynchronizer(
            database: database,
            accountIdentifierProvider: { database.accountIdentifier }
        )
        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistenceConfiguration,
            targetRealmConfigurations: [targetConfiguration],
            excludedClassNames: [],
            recordZoneID: CKRecordZone.ID(zoneName: "pre-setup-account-reset"),
            logger: Logger(label: "BigSyncKitTests"),
            startSetupTask: false
        )
        realmFixtureOwner.own(adapter)
        synchronizer.addModelAdapter(adapter)

        try await synchronizer._test_validateSynchronizationAccount()
        XCTAssertNil(adapter.realmProvider)

        database.accountIdentifier = "account-b"
        try await synchronizer._test_validateSynchronizationAccount()
        persistenceRealm.refresh()

        // Validation only publishes a durable server-first recovery request.
        // Tracking must remain untouched until the adapter is set up and can
        // capture provenance transactionally.
        XCTAssertNotNil(
            persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: staleRecordName
            )
        )
        XCTAssertFalse(persistenceRealm.objects(PendingRelationship.self).isEmpty)
        XCTAssertFalse(persistenceRealm.objects(ServerToken.self).isEmpty)
        XCTAssertNil(adapter.realmProvider)

        let migration = try XCTUnwrap(
            (synchronizer.keyValueStore as? DictionaryKeyValueStore)?
                .propertyListEntries.first(where: {
                    $0.key.contains("ChangeFeedMigration.v3")
                })?.value
        )
        let epoch = try XCTUnwrap(
            (migration["epoch"] as? NSNumber)?.intValue
        )
        let destinationAccountScope = CloudKitSynchronizer
            .accountScopeIdentifier(for: "account-b")
        try await activateChangeFeedNamespace(
            adapter,
            account: destinationAccountScope
        )
        try await adapter.prepareChangeFeedReset(
            accountScopeIdentifier: destinationAccountScope,
            epoch: epoch,
            mode: .serverReconciliation
        )
        persistenceRealm.refresh()

        XCTAssertNil(persistenceRealm.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: staleRecordName
        ))
        XCTAssertTrue(persistenceRealm.objects(PendingRelationship.self).isEmpty)
        XCTAssertTrue(persistenceRealm.objects(ServerToken.self).isEmpty)
        let provenance = try XCTUnwrap(persistenceRealm.object(
            ofType: RebuildProvenance.self,
            forPrimaryKey: staleRecordName
        ))
        XCTAssertTrue(provenance.hadValidServerRecord)
        XCTAssertNotNil(adapter.realmProvider)
    }

    @BigSyncBackgroundActor
    func testCacheResetWaitsForObservedJournalForwardingCancellation()
    async throws {
        let diagnosticPrefix = "MR-UNDO-NATIVE cache-reset-barrier"
        print("\(diagnosticPrefix) body-entered")
        defer { print("\(diagnosticPrefix) body-exited") }
        print("\(diagnosticPrefix) fixture-open-started")
        let fixture = try await makeRealmAdapterFixture()
        fixture.adapter._testJournalForwardingTrace = { print("\($0) fixture=cache-reset-barrier") }
        defer { fixture.adapter._testJournalForwardingTrace = nil }
        print("\(diagnosticPrefix) fixture-open-completed")
        let objectID = "reset-journal-barrier"
        let configuration = fixture.targetRealm.configuration
        print("\(diagnosticPrefix) writer-transaction-started")
        try await Task { @RealmBackgroundActor in
            try await RealmBackgroundActor.shared.write(configuration: configuration) { realm in
                let object = BigSyncTrackedObject(
                    id: objectID, createdAt: Date(), modifiedAt: Date(),
                    explicitlyModifiedAt: nil
                )
                realm.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }.value
        print("\(diagnosticPrefix) writer-transaction-completed")
        print("\(diagnosticPrefix) reader-refresh-started")
        await fixture.targetRealm.asyncRefresh()
        print("\(diagnosticPrefix) reader-refresh-completed")
        let recordName = BigSyncTrackedObject.className() + "." + objectID
        let expectedGeneration = try XCTUnwrap(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )?.generation
        )
        print("\(diagnosticPrefix) generation-unwrapped")
        let enteredForwarding = AsyncGate()
        let releaseForwarding = AsyncGate()
        let finishedReset = AsyncGate()
        // XCTest teardown is LIFO: release before the earlier fixture-owner join.
        // Register before any hook can deliberately suspend forwarding.
        let adapter = fixture.adapter
        addTeardownBlock { @BigSyncBackgroundActor in
            await releaseForwarding.open()
            adapter._testBeforePendingMutationTrackingWrite = nil
        }
        fixture.adapter._testBeforePendingMutationTrackingWrite = {
            print("\(diagnosticPrefix) before-write-hook-entered")
            await enteredForwarding.open()
            print("\(diagnosticPrefix) release-wait-started")
            await releaseForwarding.wait()
            print("\(diagnosticPrefix) release-wait-completed")
        }
        print("\(diagnosticPrefix) hook-installed")
        fixture.adapter._test_enqueueObservedJournalRecordNames([recordName])
        print("\(diagnosticPrefix) observed-enqueued")
        fixture.adapter._test_startObservedRealmChangesTaskIfNeeded()
        print("\(diagnosticPrefix) observed-start-requested")
        print("\(diagnosticPrefix) entry-wait-started")
        await enteredForwarding.wait()
        print("\(diagnosticPrefix) entry-wait-completed")

        let reset = Task { @BigSyncBackgroundActor in
            fixture.adapter.cancelSynchronization()
            print("\(diagnosticPrefix) cancellation-join-started")
            await fixture.adapter.waitForCancellation()
            print("\(diagnosticPrefix) cancellation-join-completed")
            print("\(diagnosticPrefix) cache-reset-started")
            try await fixture.adapter.resetSyncCaches()
            print("\(diagnosticPrefix) cache-reset-completed")
            await finishedReset.open()
        }
        for _ in 0..<20 {
            await Task.yield()
        }
        let resetCompletedBeforeRelease = await finishedReset.hasOpened()
        XCTAssertFalse(resetCompletedBeforeRelease)

        print("\(diagnosticPrefix) release-started")
        await releaseForwarding.open()
        print("\(diagnosticPrefix) reset-task-join-started")
        try await reset.value
        print("\(diagnosticPrefix) reset-task-join-completed")
        fixture.persistenceRealm.refresh()
        XCTAssertNil(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )
        )

        try await fixture.adapter.unsetCancellation()
        let persistenceRealm = try XCTUnwrap(fixture.adapter.realmProvider?.persistenceRealm)
        persistenceRealm.refresh()
        let tracking = try XCTUnwrap(
            persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )
        )
        XCTAssertEqual(tracking.pendingGeneration, expectedGeneration)
    }

    @BigSyncBackgroundActor
    func testResetRecoversJournalForwardedBeforeCancellationFromDurableState()
    async throws {
        let diagnosticPrefix = "MR-UNDO-NATIVE post-write-reset"
        print("\(diagnosticPrefix) body-entered")
        defer { print("\(diagnosticPrefix) body-exited") }
        print("\(diagnosticPrefix) fixture-open-started")
        let fixture = try await makeRealmAdapterFixture()
        fixture.adapter._testJournalForwardingTrace = { print("\($0) fixture=post-write-reset") }
        defer { fixture.adapter._testJournalForwardingTrace = nil }
        print("\(diagnosticPrefix) fixture-open-completed")
        let objectID = "reset-after-forward-journal"
        let configuration = fixture.targetRealm.configuration
        try await Task { @RealmBackgroundActor in
            print("\(diagnosticPrefix) writer-transaction-started")
            try await RealmBackgroundActor.shared.write(configuration: configuration) { writer in
                let object = BigSyncTrackedObject(
                    id: objectID, createdAt: Date(), modifiedAt: Date(), explicitlyModifiedAt: nil
                )
                writer.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }.value
        let targetRealm = try XCTUnwrap(fixture.adapter.realmProvider?.targetReaderRealms?.first)
        print("\(diagnosticPrefix) reader-refresh-started")
        await targetRealm.asyncRefresh()
        let recordName = BigSyncTrackedObject.className() + "." + objectID
        let expectedGeneration = try XCTUnwrap(targetRealm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: recordName
        )?.generation)
        print("\(diagnosticPrefix) generation-unwrapped")
        let enteredPostWrite = AsyncGate()
        let releasePostWrite = AsyncGate()
        let admissionPriority = TaskPriority.userInitiated
        // Teardown runs LIFO: release this barrier before fixture disposal joins forwarding.
        let adapter = fixture.adapter
        addTeardownBlock { @BigSyncBackgroundActor in
            print("\(diagnosticPrefix) post-write-release-started")
            await releasePostWrite.open()
            adapter._testAfterPendingMutationTrackingWrite = nil
        }
        fixture.adapter._testAfterPendingMutationTrackingWrite = {
            print("\(diagnosticPrefix) post-write-entered")
            XCTAssertGreaterThanOrEqual(Task.currentPriority, admissionPriority)
            await enteredPostWrite.open()
            print("\(diagnosticPrefix) post-write-release-wait-started")
            await releasePostWrite.wait()
        }
        print("\(diagnosticPrefix) hook-installed")
        fixture.adapter._test_enqueueObservedJournalRecordNames([recordName])
        print("\(diagnosticPrefix) observed-enqueued")
        await Task(priority: admissionPriority) { @BigSyncBackgroundActor in
            fixture.adapter._test_startObservedRealmChangesTaskIfNeeded()
        }.value
        print("\(diagnosticPrefix) observed-start-requested")
        print("\(diagnosticPrefix) post-write-entry-wait-started")
        await enteredPostWrite.wait()

        let cancellationRequested = AsyncGate()
        let reset = Task { @BigSyncBackgroundActor in
            fixture.adapter.cancelSynchronization()
            await cancellationRequested.open()
            print("\(diagnosticPrefix) cancellation-join-started")
            await fixture.adapter.waitForCancellation()
            print("\(diagnosticPrefix) cache-reset-started")
            try await fixture.adapter.resetSyncCaches()
        }
        await cancellationRequested.wait()
        print("\(diagnosticPrefix) post-write-release-started")
        await releasePostWrite.open()
        print("\(diagnosticPrefix) reset-task-join-started")
        try await reset.value
        fixture.adapter._testAfterPendingMutationTrackingWrite = nil

        // Cache reset deliberately discards transient observer work. The
        // target-Realm journal remains authoritative and setup must recover it
        // without relying on an account-agnostic in-memory queue.
        XCTAssertFalse(fixture.adapter._test_hasPendingObservedRealmChanges())
        print("\(diagnosticPrefix) setup-resumption-started")
        try await fixture.adapter.unsetCancellation()

        let persistenceRealm = try XCTUnwrap(fixture.adapter.realmProvider?.persistenceRealm)
        persistenceRealm.refresh()
        let tracking = try XCTUnwrap(
            persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )
        )
        XCTAssertEqual(tracking.pendingGeneration, expectedGeneration)
        XCTAssertFalse(fixture.adapter._test_hasPendingObservedRealmChanges())
    }

    @BigSyncBackgroundActor
    func testJournalDropsMutationsForUntrackedEntityTypes() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let recordName = "ExcludedThing.id"
        let mutation = BigSyncPendingMutation(
            recordName: recordName,
            entityType: "ExcludedThing",
            objectIdentifier: "id"
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(mutation)
        }

        let forwarded = try await fixture.adapter
            ._test_forwardPendingMutations(in: fixture.targetRealm)

        XCTAssertEqual(forwarded, 0)
        XCTAssertNil(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )
        )
        XCTAssertNil(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )
        )
    }

    @BigSyncBackgroundActor
    func testVersionedRecoveryDoesNotRediscoverUnjournaledObjects() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let date = Date(timeIntervalSinceReferenceDate: 20_000)
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(
                BigSyncTrackedObject(
                    id: "pre-journal",
                    createdAt: date,
                    modifiedAt: date,
                    explicitlyModifiedAt: date
                )
            )
        }
        try await fixture.persistenceRealm.asyncWrite {
            for recovery in fixture.persistenceRealm.objects(SyncedEntityType.self)
            where recovery.entityType.hasPrefix(
                "__BigSyncKitMutationJournalRecovery.v2."
            ) {
                recovery.recoveryVersion = 0
            }
        }

        try await fixture.adapter._test_setup()

        XCTAssertNil(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: BigSyncTrackedObject.className() + ".pre-journal"
            )
        )
        XCTAssertEqual(
            fixture.persistenceRealm.objects(SyncedEntityType.self)
                .first(where: {
                    $0.entityType.hasPrefix(
                        "__BigSyncKitMutationJournalRecovery.v2."
                    )
                })?.recoveryVersion,
            2
        )
    }

    @BigSyncBackgroundActor
    func testCompletedResetAtomicallyMarksRecoveryWithoutRediscoveringOnNewSignature()
    async throws {
        let identifier = UUID().uuidString
        var persistenceConfiguration = RealmSwiftAdapter
            .defaultPersistenceConfiguration()
        persistenceConfiguration.inMemoryIdentifier =
            "completed-reset-signature-persistence-\(identifier)"
        var targetConfiguration = Realm.Configuration()
        targetConfiguration.inMemoryIdentifier =
            "completed-reset-signature-target-\(identifier)"
        targetConfiguration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        let zoneID = CKRecordZone.ID(
            zoneName: "completed-reset-signature-zone",
            ownerName: CKCurrentUserDefaultName
        )
        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistenceConfiguration,
            targetRealmConfigurations: [targetConfiguration],
            excludedClassNames: [],
            recordZoneID: zoneID,
            logger: Logger(label: "BigSyncKitTests"),
            startSetupTask: false
        )
        realmFixtureOwner.own(adapter)

        try await activateChangeFeedNamespace(
            adapter,
            account: "signature-account"
        )

        try await adapter.prepareChangeFeedReset(
            accountScopeIdentifier: "signature-account",
            epoch: 31
        )
        try await adapter.beginChangeFeedServerBootstrap(
            accountScopeIdentifier: "signature-account",
            epoch: 31
        )
        try await adapter.reconcileAfterChangeFeedServerBootstrap(
            accountScopeIdentifier: "signature-account",
            epoch: 31
        )
        let persistenceRealm = try XCTUnwrap(
            adapter.realmProvider?.persistenceRealm
        )
        let recoveryMarkerPrefix =
            "__BigSyncKitMutationJournalRecovery.v2."

        adapter._testBeforeChangeFeedResetCompletionMarkerWrite = {
            throw NSError(
                domain: "BigSyncKitTests.ChangeFeedCompletion",
                code: 1
            )
        }
        do {
            try await adapter.finishChangeFeedReset(
                accountScopeIdentifier: "signature-account",
                epoch: 31
            )
            XCTFail("Expected the completion transaction to roll back")
        } catch {
            persistenceRealm.refresh()
            let state = try XCTUnwrap(persistenceRealm.object(
                ofType: RebuildProvenanceState.self,
                forPrimaryKey: RebuildProvenanceState.primaryKeyValue
            ))
            XCTAssertTrue(state.isActive)
            XCTAssertNotEqual(state.phase, "complete")
            XCTAssertFalse(
                persistenceRealm.objects(SyncedEntityType.self).contains {
                    $0.entityType.hasPrefix(recoveryMarkerPrefix)
                }
            )
        }

        adapter._testBeforeChangeFeedResetCompletionMarkerWrite = nil
        try await adapter.finishChangeFeedReset(
            accountScopeIdentifier: "signature-account",
            epoch: 31
        )
        persistenceRealm.refresh()
        let completedState = try XCTUnwrap(persistenceRealm.object(
            ofType: RebuildProvenanceState.self,
            forPrimaryKey: RebuildProvenanceState.primaryKeyValue
        ))
        XCTAssertFalse(completedState.isActive)
        XCTAssertEqual(completedState.phase, "complete")
        let completedMarkerIDs = Set(
            persistenceRealm.objects(SyncedEntityType.self)
                .filter { $0.entityType.hasPrefix(recoveryMarkerPrefix) }
                .map(\.entityType)
        )
        XCTAssertEqual(completedMarkerIDs.count, 1)
        XCTAssertTrue(
            persistenceRealm.objects(SyncedEntityType.self)
                .filter { completedMarkerIDs.contains($0.entityType) }
                .allSatisfy { $0.recoveryVersion == 2 }
        )

        let targetRealm = try XCTUnwrap(
            adapter.realmProvider?.targetReaderRealms?.first
        )
        let unjournaled = BigSyncTrackedObject(
            id: "discovered-by-new-signature",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        try await targetRealm.asyncWrite {
            targetRealm.add(unjournaled)
        }

        // The target schema is unchanged, but its configured schema version
        // is part of the recovery signature. This models a later configuration
        // revision without relying on source-shape assertions.
        var revisedTargetConfiguration = targetConfiguration
        revisedTargetConfiguration.schemaVersion += 1
        let replacement = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistenceConfiguration,
            targetRealmConfigurations: [revisedTargetConfiguration],
            excludedClassNames: [],
            recordZoneID: zoneID,
            logger: Logger(label: "BigSyncKitTests"),
            startSetupTask: false
        )
        realmFixtureOwner.own(replacement)
        try await replacement._test_setup()
        let reopenedPersistenceRealm = try XCTUnwrap(
            replacement.realmProvider?.persistenceRealm
        )
        XCTAssertNil(reopenedPersistenceRealm.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: BigSyncTrackedObject.className()
                + ".discovered-by-new-signature"
        ))
        let revisedMarkerIDs = Set(
            reopenedPersistenceRealm.objects(SyncedEntityType.self)
                .filter { $0.entityType.hasPrefix(recoveryMarkerPrefix) }
                .map(\.entityType)
        )
        XCTAssertEqual(revisedMarkerIDs.subtracting(completedMarkerIDs).count, 1)
        XCTAssertEqual(
            reopenedPersistenceRealm.object(
                ofType: RebuildProvenanceState.self,
                forPrimaryKey: RebuildProvenanceState.primaryKeyValue
            )?.phase,
            "complete"
        )
    }

    @BigSyncBackgroundActor
    func testInitialSetupSkipsObjectsThatOptOutOfInitialCloudKitSync() async throws {
        let identifier = UUID().uuidString
        var persistenceConfiguration = RealmSwiftAdapter
            .defaultPersistenceConfiguration()
        persistenceConfiguration.inMemoryIdentifier = "persistence-\(identifier)"
        var targetConfiguration = Realm.Configuration()
        targetConfiguration.inMemoryIdentifier = "target-\(identifier)"
        targetConfiguration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncRelationshipChild.self,
            BigSyncRelationshipParent.self,
            BigSyncPendingMutation.self,
        ]
        let targetRealm = try await Realm(
            configuration: targetConfiguration,
            actor: BigSyncBackgroundActor.shared
        )
        let date = Date(timeIntervalSinceReferenceDate: 25_000)
        let eligible = BigSyncTrackedObject(
            id: "eligible",
            createdAt: date,
            modifiedAt: date,
            explicitlyModifiedAt: date
        )
        let cacheOnly = BigSyncTrackedObject(
            id: "cache-only",
            createdAt: date,
            modifiedAt: date,
            explicitlyModifiedAt: date
        )
        cacheOnly.initialCloudKitSyncEligible = false
        try await targetRealm.asyncWrite {
            targetRealm.add(eligible)
            targetRealm.add(cacheOnly)
        }
        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistenceConfiguration,
            targetRealmConfigurations: [targetConfiguration],
            excludedClassNames: [],
            recordZoneID: CKRecordZone.ID(
                zoneName: "initial-eligibility-zone",
                ownerName: CKCurrentUserDefaultName
            ),
            logger: Logger(label: "BigSyncKitTests"),
            startSetupTask: false
        )
        realmFixtureOwner.own(adapter)

        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let synchronizer = makeSynchronizer(
            database: database,
            recordZoneID: adapter.recordZoneID
        )
        synchronizer.addModelAdapter(adapter)
        _ = try await synchronizer.synchronize()
        let persistenceRealm = try XCTUnwrap(
            adapter.realmProvider?.persistenceRealm
        )

        XCTAssertNotNil(
            persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: BigSyncTrackedObject.className() + ".eligible"
            )
        )
        XCTAssertNil(
            persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: BigSyncTrackedObject.className() + ".cache-only"
            )
        )
        XCTAssertNotNil(database.record(for: CKRecord.ID(
            recordName: BigSyncTrackedObject.className() + ".eligible",
            zoneID: adapter.recordZoneID
        )))
        XCTAssertNil(database.record(for: CKRecord.ID(
            recordName: BigSyncTrackedObject.className() + ".cache-only",
            zoneID: adapter.recordZoneID
        )))
    }

    @BigSyncBackgroundActor
    func testRecoveryScanSkipsObjectsThatOptOutOfInitialCloudKitSync() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let date = Date(timeIntervalSinceReferenceDate: 26_000)
        let cacheOnly = BigSyncTrackedObject(
            id: "recovery-cache-only",
            createdAt: date,
            modifiedAt: date,
            explicitlyModifiedAt: date
        )
        cacheOnly.initialCloudKitSyncEligible = false
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(cacheOnly)
        }
        try await fixture.persistenceRealm.asyncWrite {
            fixture.persistenceRealm.add(
                SyncedEntity(
                    entityType: "Existing",
                    identifier: "Existing.anchor",
                    state: SyncedEntityState.synced.rawValue
                ),
                update: .modified
            )
            let recovery = fixture.persistenceRealm.object(
                ofType: SyncedEntityType.self,
                forPrimaryKey: "__BigSyncKitMutationJournalRecovery"
            )
            recovery?.recoveryVersion = 0
        }

        try await fixture.adapter._test_setup()

        XCTAssertNil(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: BigSyncTrackedObject.className() + ".recovery-cache-only"
            )
        )
    }

    @BigSyncBackgroundActor
    func testJournaledMutationIsNotFilteredByInitialSyncEligibility() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "edited-cache-row",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        object.initialCloudKitSyncEligible = false
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }

        try await fixture.adapter._test_setup()

        XCTAssertNotNil(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: BigSyncTrackedObject.className()
                    + ".edited-cache-row"
            )
        )
    }

    @BigSyncBackgroundActor
    func testNormalSetupDrainsJournalWithoutRepeatingBroadTimestampRecovery() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let date = Date(timeIntervalSinceReferenceDate: 30_000)
        let journaled = BigSyncTrackedObject(
            id: "journaled",
            createdAt: date,
            modifiedAt: date,
            explicitlyModifiedAt: nil
        )
        let unjournaled = BigSyncTrackedObject(
            id: "unjournaled",
            createdAt: date,
            modifiedAt: date,
            explicitlyModifiedAt: date
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(journaled)
            journaled.refreshChangeMetadata(explicitlyModified: true)
            fixture.targetRealm.add(unjournaled)
        }

        try await fixture.adapter._test_setup()

        XCTAssertNotNil(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: BigSyncTrackedObject.className() + ".journaled"
            )
        )
        XCTAssertNil(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: BigSyncTrackedObject.className() + ".unjournaled"
            )
        )
    }

    @BigSyncBackgroundActor
    func testReevaluationNonJournaledImportCollisionRetainsPageForReplay() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let base = Date(timeIntervalSinceReferenceDate: 10000)
        let object = BigSyncTrackedObject(id: "derived-collision", createdAt: base,
                                          modifiedAt: base, explicitlyModifiedAt: base)
        object.tags.append("baseline")
        try await fixture.targetRealm.asyncWrite { fixture.targetRealm.add(object) }
        let remote = makeRecord(type: BigSyncTrackedObject.className(), id: object.id,
                                zoneID: fixture.adapter.recordZoneID)
        remote["createdAt"] = base as CKRecordValue
        remote["modifiedAt"] = base.addingTimeInterval(120) as CKRecordValue
        remote["explicitlyModifiedAt"] = base.addingTimeInterval(120) as CKRecordValue
        remote["isDeleted"] = false as CKRecordValue
        remote["tags"] = ["remote"] as CKRecordValue
        fixture.adapter._testBeforeImportedRecordTargetWrite = {
            try await fixture.targetRealm.asyncWrite {
                object.refreshChangeMetadata(explicitlyModified: false,
                                             at: base.addingTimeInterval(60))
            }
        }
        do {
            _ = try await fixture.adapter.saveChanges(in: [remote], forceSave: true)
            XCTFail("A stale, unjournaled target must not be acknowledged as unchanged")
        } catch let error as RealmSwiftInboundTargetChangedError {
            XCTAssertEqual(error.recordName, remote.recordID.recordName)
        }
        fixture.targetRealm.refresh()
        fixture.persistenceRealm.refresh()
        XCTAssertEqual(Array(object.tags), ["baseline"])
        XCTAssertTrue(fixture.targetRealm.objects(BigSyncPendingMutation.self).isEmpty)
        XCTAssertNil(fixture.persistenceRealm.objects(ServerToken.self).first?.token)
        XCTAssertNil(fixture.persistenceRealm.object(ofType: SyncedEntity.self,
                                                    forPrimaryKey: remote.recordID.recordName))
        fixture.adapter._testBeforeImportedRecordTargetWrite = nil
        let replay = try await fixture.adapter.saveChanges(in: [remote], forceSave: true)
        fixture.targetRealm.refresh()
        XCTAssertEqual(replay.first?.disposition, .applied)
        XCTAssertEqual(Array(object.tags), ["remote"])
        XCTAssertTrue(fixture.targetRealm.objects(BigSyncPendingMutation.self).isEmpty)
    }

    @BigSyncBackgroundActor
    func testReevaluationObjectCollectionsEncodeAndRoundTrip() async throws {
        let source = try await makeRealmAdapterFixture()
        let receiver = try await makeRealmAdapterFixture()
        receiver.adapter.mergePolicy = .server
        let first = BigSyncRelationshipChild()
        first.id = "first"
        let second = BigSyncRelationshipChild()
        second.id = "second"
        let parent = BigSyncRelationshipParent()
        parent.id = "parent"
        parent.children.append(objectsIn: [second, first])
        parent.relatedChildren.insert(objectsIn: [first, second])
        parent.favoriteChild = first
        try await source.targetRealm.asyncWrite {
            source.targetRealm.add([first, second, parent])
            first.refreshChangeMetadata(explicitlyModified: true)
            second.refreshChangeMetadata(explicitlyModified: true)
            parent.refreshChangeMetadata(explicitlyModified: true)
        }
        // Preparation consumes tracking state. Exercise the real journal
        // forwarder first rather than depending on a debounced observer.
        try await source.adapter.didFinishImport()
        let batch = try await source.adapter.prepareUploadBatch(limit: 100)
        let record = try XCTUnwrap(batch.records.first { $0.recordType == BigSyncRelationshipParent.className() })
        let firstID = BigSyncRelationshipChild.className() + ".first"
        let secondID = BigSyncRelationshipChild.className() + ".second"
        XCTAssertEqual(record["children"] as? [String], [secondID, firstID])
        XCTAssertEqual(Set(record["relatedChildren"] as? [String] ?? []), Set([firstID, secondID]))
        XCTAssertEqual(record["favoriteChild"] as? String, firstID)
        _ = try await receiver.adapter.saveChanges(in: batch.records, forceSave: true)
        try await receiver.adapter.persistImportedChanges()
        receiver.targetRealm.refresh()
        let received = try XCTUnwrap(receiver.targetRealm.object(ofType: BigSyncRelationshipParent.self,
                                                                forPrimaryKey: parent.id))
        XCTAssertEqual(received.children.map(\.id), ["second", "first"])
        XCTAssertEqual(Set(received.relatedChildren.map(\.id)), Set(["first", "second"]))
        XCTAssertEqual(received.favoriteChild?.id, "first")
        try await source.adapter.acknowledgeUploadedRecords(batch.records, from: batch)
        try await source.targetRealm.asyncWrite {
            parent.children.removeAll()
            parent.relatedChildren.removeAll()
            parent.favoriteChild = nil
            parent.refreshChangeMetadata(explicitlyModified: true)
        }
        try await source.adapter.didFinishImport()
        let empty = try await source.adapter.prepareUploadBatch(limit: 100)
        let cleared = try XCTUnwrap(empty.records.first { $0.recordType == BigSyncRelationshipParent.className() })
        XCTAssertNil(cleared["children"])
        XCTAssertNil(cleared["relatedChildren"])
        XCTAssertNil(cleared["favoriteChild"])
        _ = try await receiver.adapter.saveChanges(in: empty.records, forceSave: true)
        try await receiver.adapter.persistImportedChanges()
        receiver.targetRealm.refresh()
        XCTAssertTrue(received.children.isEmpty)
        XCTAssertTrue(received.relatedChildren.isEmpty)
        XCTAssertNil(received.favoriteChild)
    }

    @BigSyncBackgroundActor
    func testReevaluationJournalOnlyDrainDeliversCompletionWithoutWaiter() async throws {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        let adapter = FakeModelAdapter(zoneID: CKRecordZone.ID(zoneName: "journal-completion"), priorities: [])
        synchronizer.addModelAdapter(adapter)
        let recorder = ReevaluationTerminalRecorder()
        synchronizer.synchronizationCompletionHandler = { result in await recorder.append(result) }
        await synchronizer.hasChangesToUpload()
        for _ in 0..<1000 where synchronizer.activeRunContext == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        XCTAssertNotNil(synchronizer.activeRunContext)
        await synchronizer.changesFinishedSynchronizing()
        let results = await recorder.results()
        XCTAssertEqual(results.count, 1)
        XCTAssertNotNil(results.first?.receipt)
        XCTAssertEqual(results.first?.terminalBoundary?.runID, results.first?.receipt?.runID)
        XCTAssertFalse(synchronizer.syncing)
        await synchronizer.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testReevaluationCancelledWaiterDoesNotCancelDomainDelivery() async throws {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(FakeModelAdapter(zoneID: CKRecordZone.ID(zoneName: "cancelled-waiter"), priorities: []))
        let recorder = ReevaluationTerminalRecorder()
        synchronizer.synchronizationCompletionHandler = { result in await recorder.append(result) }
        let request = Task { @BigSyncBackgroundActor in try await synchronizer.synchronize() }
        for _ in 0..<1000 where synchronizer.activeRunContext == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        request.cancel()
        do { _ = try await request.value; XCTFail("The waiter should cancel") }
        catch is CancellationError { }
        XCTAssertTrue(synchronizer.syncing)
        await synchronizer.changesFinishedSynchronizing()
        let results = await recorder.results()
        XCTAssertEqual(results.count, 1)
        XCTAssertFalse(synchronizer.syncing)
        await synchronizer.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testReevaluationCoalescedWorkerWaitersDeliverDomainCompletionOnce() async throws {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(FakeModelAdapter(zoneID: CKRecordZone.ID(zoneName: "coalesced-delivery"), priorities: []))
        let recorder = ReevaluationTerminalRecorder()
        let worker = BigSyncBackgroundActor()
        worker._test_installSynchronizer(synchronizer, performsAccountAvailabilityPreflight: false,
                                        synchronizationCompletionHandler: { result in await recorder.append(result) })
        let first = Task { await worker.synchronizeCloudKit() }
        for _ in 0..<1000 where synchronizer.activeRunContext == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        let second = Task { await worker.synchronizeCloudKit() }
        for _ in 0..<1000 where !synchronizer.synchronizationRequestedWhileRunning {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        // The second request legitimately asks for one tail pass.
        await synchronizer.changesFinishedSynchronizing()
        for _ in 0..<1000 where synchronizer.activeRunContext == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        await synchronizer.changesFinishedSynchronizing()
        let firstResult = await first.value
        let secondResult = await second.value
        XCTAssertEqual(firstResult, secondResult)
        let results = await recorder.results()
        XCTAssertEqual(results.count, 1)
        await synchronizer.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testTerminalTailTraceSeparatesAccountCleanupAndRestartFromReceipt() async throws {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let progress = ReevaluationProgressRecorder()
        let synchronizer = makeSynchronizer(
            database: database,
            progressHandler: { progress.append($0) }
        )
        let adapter = FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "terminal-trace-restart"),
            priorities: []
        )
        adapter.didFinishImportHandler = { [weak adapter] in
            if adapter?.didFinishImportCount == 1 {
                await adapter?.modelAdapterDelegate?.hasChangesToUpload()
            }
        }
        synchronizer.addModelAdapter(adapter)
        synchronizer.beginSynchronization()
        for _ in 0..<1_000 where synchronizer.activeRunContext == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        XCTAssertNotNil(synchronizer.activeRunContext)

        await synchronizer.changesFinishedSynchronizing()
        let firstPass = progress.checkpoints
        let expected = [
            "terminal-tail-start",
            "terminal-tail-account-revalidated",
            "terminal-tail-adapters-cleaned",
            "terminal-tail-pending-checked",
            "terminal-tail-restarting",
        ]
        XCTAssertEqual(firstPass.filter { $0.hasPrefix("terminal-tail-") }, expected)
        XCTAssertFalse(firstPass.contains("terminal-receipt"))
        XCTAssertTrue(synchronizer.syncing)

        for _ in 0..<1_000 where synchronizer.activeRunContext == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        await synchronizer.changesFinishedSynchronizing()
        let secondPass = Array(progress.checkpoints.dropFirst(firstPass.count))
        XCTAssertTrue(secondPass.contains("terminal-tail-prepublication-completed"))
        XCTAssertTrue(secondPass.contains("terminal-receipt"))
        XCTAssertFalse(synchronizer.syncing)
        await synchronizer.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testTerminalTailTraceLocatesHeldAdapterCleanupBeforeReceipt() async throws {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let progress = ReevaluationProgressRecorder()
        let synchronizer = makeSynchronizer(
            database: database,
            progressHandler: { progress.append($0) }
        )
        let hold = ReevaluationTerminalPhaseHold()
        let adapter = FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "terminal-trace-held-cleanup"),
            priorities: []
        )
        adapter.cleanUpHandler = { await hold.wait() }
        synchronizer.addModelAdapter(adapter)
        synchronizer.beginSynchronization()
        for _ in 0..<1_000 where synchronizer.activeRunContext == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        XCTAssertNotNil(synchronizer.activeRunContext)

        let terminal = Task { @BigSyncBackgroundActor in
            await synchronizer.changesFinishedSynchronizing()
        }
        for _ in 0..<1_000 {
            if await hold.isWaiting() { break }
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        let cleanupIsHeld = await hold.isWaiting()
        XCTAssertTrue(cleanupIsHeld)
        XCTAssertEqual(
            progress.checkpoints.filter { $0.hasPrefix("terminal-tail-") },
            ["terminal-tail-start", "terminal-tail-account-revalidated"]
        )
        XCTAssertFalse(progress.checkpoints.contains("terminal-receipt"))

        await hold.release()
        await terminal.value
        XCTAssertTrue(progress.checkpoints.contains("terminal-tail-adapters-cleaned"))
        XCTAssertTrue(progress.checkpoints.contains("terminal-receipt"))
        await synchronizer.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testTerminalTailTraceLocatesHeldImportForwardingBeforeReceipt() async throws {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let progress = ReevaluationProgressRecorder()
        let synchronizer = makeSynchronizer(
            database: database,
            progressHandler: { progress.append($0) }
        )
        let hold = ReevaluationTerminalPhaseHold()
        let adapter = FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "terminal-trace-held-forwarding"),
            priorities: []
        )
        adapter.didFinishImportHandler = {
            if await progress.contains(
                "terminal-tail-domain-context-revalidated"
            ) {
                await hold.wait()
            }
        }
        synchronizer.addModelAdapter(adapter)
        synchronizer.domainPrepublicationHandler = { _ in [] }
        synchronizer.beginSynchronization()
        for _ in 0..<1_000 where synchronizer.activeRunContext == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        XCTAssertNotNil(synchronizer.activeRunContext)

        let terminal = Task { @BigSyncBackgroundActor in
            await synchronizer.changesFinishedSynchronizing()
        }
        for _ in 0..<1_000 {
            if await hold.isWaiting() { break }
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        let forwardingIsHeld = await hold.isWaiting()
        XCTAssertTrue(forwardingIsHeld)
        let heldTrace = progress.checkpoints
        XCTAssertTrue(heldTrace.contains("terminal-tail-domain-handler-completed"))
        XCTAssertTrue(heldTrace.contains("terminal-tail-domain-context-revalidated"))
        XCTAssertTrue(heldTrace.contains("terminal-tail-import-forwarding-started"))
        XCTAssertFalse(heldTrace.contains("terminal-tail-import-forwarding-completed"))
        XCTAssertFalse(heldTrace.contains("terminal-receipt"))

        await hold.release()
        await terminal.value
        let completedTrace = progress.checkpoints
        XCTAssertTrue(completedTrace.contains("terminal-tail-import-forwarding-completed"))
        XCTAssertTrue(completedTrace.contains("terminal-tail-import-forwarding-revalidated"))
        XCTAssertTrue(completedTrace.contains("terminal-receipt"))
        await synchronizer.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testReevaluationBlockedOutcomeCarriesIdentityWithoutReceipt() async throws {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(FakeModelAdapter(zoneID: CKRecordZone.ID(zoneName: "blocked-identity"), priorities: []))
        synchronizer.domainPrepublicationHandler = { _ in [.init(code: "blocked")] }
        let recorder = ReevaluationTerminalRecorder()
        synchronizer.synchronizationCompletionHandler = { result in await recorder.append(result) }
        synchronizer.beginSynchronization()
        for _ in 0..<1000 where synchronizer.activeRunContext == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        let context = try XCTUnwrap(synchronizer.activeRunContext)
        await synchronizer.changesFinishedSynchronizing()
        let results = await recorder.results()
        let result = try XCTUnwrap(results.first)
        XCTAssertNil(result.receipt)
        XCTAssertEqual(result.terminalBoundary?.runID, context.runID)
        XCTAssertEqual(result.terminalBoundary?.accountScopeIdentifier, context.accountScopeIdentifier)
        XCTAssertEqual(result.publicationState, .blocked([.init(code: "blocked")]))
        await synchronizer.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testReevaluationColdRestorationInspectionDoesNotRunSetup() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let token = Data("saved-terminal-zone-cursor".utf8)
        let scope = "saved-account"
        try await fixture.persistenceRealm.asyncWrite {
            let value = ServerToken()
            value.token = token
            fixture.persistenceRealm.add(value)
        }
        let cold = RealmSwiftAdapter(
            persistenceRealmConfiguration: fixture.persistenceRealm.configuration,
            targetRealmConfigurations: [fixture.targetRealm.configuration],
            excludedClassNames: [], recordZoneID: fixture.adapter.recordZoneID,
            logger: Logger(label: "ColdRestorationTest"), startSetupTask: false
        )
        let evidence = BigSyncDurablePublicationEvidence(
            domainScopeIdentifier: "unchanged-domain", accountScopeIdentifier: scope,
            replicaBindingGenerationIdentifier: nil,
            zoneOwnerName: cold.recordZoneID.ownerName, zoneName: cold.recordZoneID.zoneName,
            changeFeedEpoch: 0,
            consumedServerBoundaryIdentifier: try XCTUnwrap(CloudKitSynchronizer.makeConsumedServerBoundaryIdentifier(
                containerIdentifier: "iCloud.test", databaseScope: .private,
                accountScopeIdentifier: scope, replicaBindingGenerationIdentifier: nil,
                recordZoneID: cold.recordZoneID, changeFeedEpoch: 0, cursorData: token
            )), runID: UUID(), publishedAt: Date()
        )
        let beforeMarkers = fixture.persistenceRealm.objects(SyncedEntityType.self).count
        let opened = try await cold.preparePublicationRestorationInspection()
        let inspection = try XCTUnwrap(opened)
        XCTAssertTrue(try inspection.matches(evidence, containerIdentifier: "iCloud.test", databaseScope: .private))
        XCTAssertNil(cold.realmProvider, "Inspection must not mark normal setup complete")
        XCTAssertNil(cold.activeAccountScopeIdentifier, "Inspection must not activate a transport")
        XCTAssertEqual(fixture.persistenceRealm.objects(SyncedEntityType.self).count, beforeMarkers)
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(BigSyncPendingMutation(
                recordName: BigSyncTrackedObject.className() + ".new-work",
                entityType: BigSyncTrackedObject.className(), objectIdentifier: "new-work"
            ))
        }
        XCTAssertFalse(try inspection.matches(evidence, containerIdentifier: "iCloud.test", databaseScope: .private))
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.delete(fixture.targetRealm.objects(BigSyncPendingMutation.self))
        }
        XCTAssertFalse(try inspection.matches(evidence, containerIdentifier: "iCloud.other", databaseScope: .private))
        try await fixture.persistenceRealm.asyncWrite {
            fixture.persistenceRealm.objects(ServerToken.self).first?.token = Data("new-cursor".utf8)
        }
        XCTAssertFalse(try inspection.matches(evidence, containerIdentifier: "iCloud.test", databaseScope: .private))
        XCTAssertNil(cold.realmProvider)
    }

    @BigSyncBackgroundActor
    func testReevaluationFinalAccountAwaitPrecedesLocalCutoff() async throws {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let adapter = FakeModelAdapter(zoneID: CKRecordZone.ID(zoneName: "cutoff"), priorities: [])
        let account = ReevaluationCutoffAccountProbe()
        let synchronizer = makeSynchronizer(database: database, accountIdentifierProvider: {
            await account.next(adapter: adapter)
        })
        synchronizer.addModelAdapter(adapter)
        synchronizer.domainPublicationScopeIdentifierProvider = {
            await account.arm()
            return "scope-before-final-account-await"
        }
        let recorder = ReevaluationTerminalRecorder()
        synchronizer.synchronizationCompletionHandler = { result in await recorder.append(result) }
        synchronizer.beginSynchronization()
        for _ in 0..<1000 where synchronizer.activeRunContext == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        let attempt = synchronizer.synchronizationAttemptID
        await synchronizer.changesFinishedSynchronizing()
        let results = await recorder.results()
        XCTAssertTrue(results.isEmpty, "Work visible before the final cutoff must drain first")
        XCTAssertNotEqual(attempt, synchronizer.synchronizationAttemptID)
        XCTAssertTrue(synchronizer.syncing)
        await synchronizer.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testReevaluationColdDiskInspectionPreservesDataAndCoexistsWithWriter() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let token = Data("disk-terminal-cursor".utf8)
        let originalDate = Date(timeIntervalSinceReferenceDate: 40_000)
        try await fixture.targetRealm.asyncWrite {
            let retained = BigSyncTrackedObject(id: "retained-without-intent", createdAt: originalDate,
                                               modifiedAt: originalDate, explicitlyModifiedAt: nil)
            retained.tags.append(objectsIn: ["retained", "content"])
            retained.payload = Data([1, 2, 3])
            // Old/local data without mutation intent must not be discovered
            // as an upload by a saved-publication inspection.
            fixture.targetRealm.add(retained)
        }
        try await fixture.persistenceRealm.asyncWrite {
            let value = ServerToken()
            value.token = token
            fixture.persistenceRealm.add(value)
        }
        let originalTrackingCount = fixture.persistenceRealm.objects(SyncedEntity.self).count
        let originalRebuildCount = fixture.persistenceRealm.objects(RebuildProvenanceState.self).count
        let originalMarkers = Dictionary(uniqueKeysWithValues:
            fixture.persistenceRealm.objects(SyncedEntityType.self).map { ($0.entityType, $0.recoveryVersion) })
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: directory) }
        var target = fixture.targetRealm.configuration
        target.inMemoryIdentifier = nil
        target.fileURL = directory.appendingPathComponent("target.realm")
        var persistence = fixture.persistenceRealm.configuration
        persistence.inMemoryIdentifier = nil
        persistence.fileURL = directory.appendingPathComponent("tracking.realm")
        try fixture.targetRealm.writeCopy(configuration: target)
        try fixture.persistenceRealm.writeCopy(configuration: persistence)
        let cold = RealmSwiftAdapter(persistenceRealmConfiguration: persistence,
                                    targetRealmConfigurations: [target], excludedClassNames: [],
                                    recordZoneID: fixture.adapter.recordZoneID,
                                    logger: Logger(label: "ColdDiskInspection"), startSetupTask: false)
        let evidence = BigSyncDurablePublicationEvidence(
            domainScopeIdentifier: "disk-scope", accountScopeIdentifier: "disk-account",
            replicaBindingGenerationIdentifier: nil, zoneOwnerName: cold.recordZoneID.ownerName,
            zoneName: cold.recordZoneID.zoneName, changeFeedEpoch: 0,
            consumedServerBoundaryIdentifier: try XCTUnwrap(CloudKitSynchronizer.makeConsumedServerBoundaryIdentifier(
                containerIdentifier: "iCloud.test", databaseScope: .private,
                accountScopeIdentifier: "disk-account", replicaBindingGenerationIdentifier: nil,
                recordZoneID: cold.recordZoneID, changeFeedEpoch: 0, cursorData: token
            )), runID: UUID(), publishedAt: Date()
        )
        let opened = try await cold.preparePublicationRestorationInspection()
        let inspection = try XCTUnwrap(opened)
        XCTAssertTrue(try inspection.matches(evidence, containerIdentifier: "iCloud.test", databaseScope: .private))
        XCTAssertNil(cold.realmProvider)
        XCTAssertNil(cold.activeAccountScopeIdentifier)
        // Realm may grow/reorganize a compact writeCopy file on a coordinated
        // open. Prove persisted logical state, not byte-identical file layout.
        try autoreleasepool {
            let writer = try Realm(configuration: target)
            let tracking = try Realm(configuration: persistence)
            let retained = try XCTUnwrap(writer.object(ofType: BigSyncTrackedObject.self,
                                                       forPrimaryKey: "retained-without-intent"))
            XCTAssertEqual(writer.objects(BigSyncTrackedObject.self).count, 1)
            XCTAssertEqual(retained.createdAt, originalDate)
            XCTAssertEqual(retained.modifiedAt, originalDate)
            XCTAssertNil(retained.explicitlyModifiedAt)
            XCTAssertFalse(retained.isDeleted)
            XCTAssertEqual(Array(retained.tags), ["retained", "content"])
            XCTAssertEqual(retained.payload, Data([1, 2, 3]))
            XCTAssertTrue(writer.objects(BigSyncPendingMutation.self).isEmpty)
            XCTAssertEqual(tracking.objects(SyncedEntity.self).count, originalTrackingCount)
            XCTAssertEqual(tracking.objects(RebuildProvenanceState.self).count, originalRebuildCount)
            XCTAssertEqual(Dictionary(uniqueKeysWithValues:
                tracking.objects(SyncedEntityType.self).map { ($0.entityType, $0.recoveryVersion) }), originalMarkers)
            XCTAssertEqual(tracking.objects(ServerToken.self).first?.token, token)
            XCTAssertTrue(try inspection.matches(evidence, containerIdentifier: "iCloud.test", databaseScope: .private))
            try writer.write {
                let object = BigSyncTrackedObject(id: "after-inspection", createdAt: Date(),
                                                  modifiedAt: Date(), explicitlyModifiedAt: nil)
                writer.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
            XCTAssertFalse(try inspection.matches(evidence, containerIdentifier: "iCloud.test", databaseScope: .private))
        }
        XCTAssertFalse(try inspection.matches(evidence, containerIdentifier: "iCloud.test", databaseScope: .private))
        XCTAssertNil(cold.realmProvider)

        var requiresMigration = target
        requiresMigration.schemaVersion += 1
        let mismatched = RealmSwiftAdapter(persistenceRealmConfiguration: persistence,
            targetRealmConfigurations: [requiresMigration], excludedClassNames: [],
            recordZoneID: cold.recordZoneID, logger: Logger(label: "ColdVersionMismatch"), startSetupTask: false)
        let rejected = try await mismatched.preparePublicationRestorationInspection()
        XCTAssertNil(rejected)
        XCTAssertEqual(try schemaVersionAtURL(target.fileURL!), target.schemaVersion)
        XCTAssertNil(mismatched.realmProvider)
    }

    func testReevaluationInitialInspectionDoesNotGrantWriterAuthority() throws {
        let fence = AccountScopeAuthorityFence()
        let initial = try XCTUnwrap(fence.publicationInspectionGeneration)
        XCTAssertTrue(fence.rejectsAuthority)
        fence.poison(requiresGenerationRotation: false)
        XCTAssertNil(fence.publicationInspectionGeneration)
        fence.clear()
        let validated = try XCTUnwrap(fence.publicationInspectionGeneration)
        XCTAssertNotEqual(initial, validated)
        XCTAssertFalse(fence.rejectsAuthority)
        fence.poison()
        XCTAssertNil(fence.publicationInspectionGeneration)
        fence.clear()
        XCTAssertNotEqual(validated, fence.publicationInspectionGeneration)
    }

    @BigSyncBackgroundActor
    func testReevaluationCanceledCallbackRetainsBarrierUntilQuiescent() async throws {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "held-completion"), priorities: []
        ))
        let held = ReevaluationHeldCompletion()
        synchronizer.synchronizationCompletionHandler = { await held.receive($0) }
        synchronizer.beginSynchronization()
        for _ in 0..<1000 where synchronizer.activeRunContext == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        let firstContext = try XCTUnwrap(synchronizer.activeRunContext)
        let firstDelivery = Task { @BigSyncBackgroundActor in
            await synchronizer.changesFinishedSynchronizing()
        }
        for _ in 0..<1000 {
            if await held.isHolding() { break }
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        let isHolding = await held.isHolding()
        XCTAssertTrue(isHolding)
        guard isHolding else {
            firstDelivery.cancel()
            await held.release()
            await synchronizer.cancelSynchronizationAndWait()
            return
        }
        synchronizer.cancelSynchronization()
        synchronizer.beginSynchronization()
        let replacementAttempt = synchronizer.synchronizationAttemptID
        XCTAssertNotEqual(replacementAttempt, firstContext.attemptID)
        // The production callback may mutate domain state across
        // awaits. Its replacement must wait for that work to leave.
        try await Task.sleep(nanoseconds: 10_000_000)
        XCTAssertNil(synchronizer.activeRunContext)
        let heldCount = await held.count()
        XCTAssertEqual(heldCount, 1)
        await held.release()
        await firstDelivery.value
        for _ in 0..<1000 where synchronizer.activeRunContext == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        guard let replacementContext = synchronizer.activeRunContext else {
            XCTFail("Replacement must start after the old callback is quiescent")
            await synchronizer.cancelSynchronizationAndWait()
            return
        }
        XCTAssertEqual(replacementContext.attemptID, replacementAttempt)
        XCTAssertTrue(synchronizer.synchronizationDrainIsActive)
        await synchronizer.changesFinishedSynchronizing()
        let deliveredCount = await held.count()
        XCTAssertEqual(deliveredCount, 2)
        XCTAssertFalse(synchronizer.synchronizationDrainIsActive)
        XCTAssertFalse(synchronizer.syncing)
        await synchronizer.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    private func makeSynchronizer(
        database: CloudKitDatabaseAdapter = FakeCloudKitDatabase(),
        keyValueStore: KeyValueStore = DictionaryKeyValueStore(),
        identifier: String = UUID().uuidString,
        recordZoneID: CKRecordZone.ID = CKRecordZone.ID(
            zoneName: "BigSyncKit",
            ownerName: CKCurrentUserDefaultName
        ),
        backupDetectionBaseURL: URL? = nil,
        accountIdentifierProvider: @escaping CloudKitSynchronizer.AccountIdentifierProvider = {
            "test-account"
        },
        progressHandler: CloudKitSynchronizer.ProgressHandler? = nil
    ) -> CloudKitSynchronizer {
        let synchronizer = CloudKitSynchronizer(
            identifier: identifier,
            containerIdentifier: "iCloud.test",
            database: database,
            recordZoneID: recordZoneID,
            keyValueStore: keyValueStore,
            accountIdentifierProvider: accountIdentifierProvider,
            accountStatusProvider: { .available },
            progressHandler: progressHandler,
            backupDetectionBaseURL: backupDetectionBaseURL,
            logger: Logger(label: "BigSyncKitTests")
        )
#if DEBUG
        synchronizer._enableDisposableZoneDeletionForTesting()
        synchronizer._allowRecordZoneRebindingForTesting()
#endif
        return synchronizer
    }

    @BigSyncBackgroundActor
    private func activateChangeFeedNamespace(
        _ adapter: RealmSwiftAdapter,
        account: String,
        replicaBindingGenerationIdentifier: String? = nil
    ) async throws {
        try await adapter.activateTransportNamespace(
            containerIdentifier: "iCloud.test",
            databaseScope: .private
        )
        try await adapter.activateReplicaBinding(
            accountScopeIdentifier: account,
            replicaBindingGenerationIdentifier:
                replicaBindingGenerationIdentifier
        )
    }

    private func makeRecord(type: String, id: String, zoneID: CKRecordZone.ID) -> CKRecord {
        CKRecord(recordType: type, recordID: CKRecord.ID(recordName: "\(type).\(id)", zoneID: zoneID))
    }

    private func makeRelationshipComparisonAdapter() -> RealmSwiftAdapter {
        var persistenceConfiguration = RealmSwiftAdapter
            .defaultPersistenceConfiguration()
        persistenceConfiguration.inMemoryIdentifier = "comparison-persistence-\(UUID().uuidString)"
        var targetConfiguration = Realm.Configuration()
        targetConfiguration.inMemoryIdentifier = "comparison-target-\(UUID().uuidString)"
        targetConfiguration.objectTypes = [
            BigSyncRelationshipChild.self,
            BigSyncRelationshipParent.self,
            BigSyncPendingMutation.self,
        ]
        return RealmSwiftAdapter(
            persistenceRealmConfiguration: persistenceConfiguration,
            targetRealmConfigurations: [targetConfiguration],
            excludedClassNames: [],
            recordZoneID: CKRecordZone.ID(zoneName: "comparison-zone"),
            logger: Logger(label: "BigSyncKitTests"),
            startSetupTask: false
        )
    }

    private func makeRelationshipParentRecord(
        parent: BigSyncRelationshipParent,
        zoneID: CKRecordZone.ID,
        childRecordNames: [String] = []
    ) -> CKRecord {
        let record = CKRecord(
            recordType: BigSyncRelationshipParent.className(),
            recordID: CKRecord.ID(
                recordName: BigSyncRelationshipParent.className() + "." + parent.id,
                zoneID: zoneID
            )
        )
        record["createdAt"] = parent.createdAt as CKRecordValue
        record["modifiedAt"] = parent.modifiedAt as CKRecordValue
        record["isDeleted"] = parent.isDeleted as CKRecordValue
        if !childRecordNames.isEmpty {
            record["children"] = childRecordNames as CKRecordValue
            record["relatedChildren"] = childRecordNames as CKRecordValue
            record["favoriteChild"] = childRecordNames[0] as CKRecordValue
        }
        return record
    }

    @BigSyncBackgroundActor
    func testInboundIdentityDeliveryIgnoresProvisionalInsert() async throws {
        let fixture = try await makeRealmAdapterFixture(
            committedInboundIdentityDeliveryEnabled: true
        )
        let tracking = fixture.persistenceRealm
        try tracking.beginWrite()
        defer { if tracking.isInWriteTransaction { tracking.cancelWrite() } }
        let delivery = BigSyncPendingInboundIdentityDelivery()
        delivery.deliveryID = "uncommitted-delivery"
        delivery.encodedIdentityPageBatches.append(try JSONEncoder().encode([
            CommittedInboundIdentity(
                entityType: BigSyncTrackedObject.className(),
                recordName: BigSyncTrackedObject.className() + ".provisional",
                disposition: .upsert
            ),
        ]))
        tracking.add(delivery)

        XCTAssertNil(try fixture.adapter.pendingCommittedInboundIdentityBatch())
        XCTAssertTrue(tracking.isInWriteTransaction,
                      "Inspection must not settle another owner's transaction")
        tracking.cancelWrite()
        XCTAssertNil(try fixture.adapter.pendingCommittedInboundIdentityBatch())
    }

    @BigSyncBackgroundActor
    func testInboundIdentityDeliveryRetainsCommittedBatchDuringProvisionalChanges()
    async throws {
        let fixture = try await makeRealmAdapterFixture(
            committedInboundIdentityDeliveryEnabled: true
        )
        let tracking = fixture.persistenceRealm
        let committedIdentity = CommittedInboundIdentity(
            entityType: BigSyncTrackedObject.className(),
            recordName: BigSyncTrackedObject.className() + ".committed",
            disposition: .upsert
        )
        try tracking.write {
            let delivery = BigSyncPendingInboundIdentityDelivery()
            delivery.deliveryID = "committed-delivery"
            delivery.encodedIdentityPageBatches.append(
                try JSONEncoder().encode([committedIdentity])
            )
            tracking.add(delivery)
        }
        for removesDelivery in [false, true] {
            try tracking.beginWrite()
            defer { if tracking.isInWriteTransaction { tracking.cancelWrite() } }
            let delivery = try XCTUnwrap(tracking.object(
                ofType: BigSyncPendingInboundIdentityDelivery.self,
                forPrimaryKey: BigSyncPendingInboundIdentityDelivery.canonicalID
            ))
            if removesDelivery {
                tracking.delete(delivery)
            } else {
                delivery.deliveryID = "provisional-successor"
                delivery.encodedIdentityPageBatches.append(
                    try JSONEncoder().encode([CommittedInboundIdentity(
                        entityType: committedIdentity.entityType,
                        recordName: committedIdentity.recordName,
                        disposition: .delete
                    )])
                )
            }
            let batch = try XCTUnwrap(
                try fixture.adapter.pendingCommittedInboundIdentityBatch()
            )
            XCTAssertEqual(batch.deliveryID, "committed-delivery")
            XCTAssertEqual(batch.identities, [committedIdentity])
            XCTAssertTrue(tracking.isInWriteTransaction,
                          "Inspection must not settle another owner's transaction")
            tracking.cancelWrite()
            XCTAssertEqual(
                try fixture.adapter.pendingCommittedInboundIdentityBatch()?.identities,
                [committedIdentity]
            )
        }
    }

    @BigSyncBackgroundActor
    func testInboundPageCursorAndCrashRecoveryIdentitiesCommitTogether()
    async throws {
        let fixture = try await makeRealmAdapterFixture(
            committedInboundIdentityDeliveryEnabled: true
        )
        try await fixture.adapter.activateAccountScope("identity-account")
        try await fixture.adapter.activateTransportNamespace(
            containerIdentifier: "identity-container",
            databaseScope: .private
        )
        let live = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: "identity-unchanged-redelivery",
            zoneID: fixture.adapter.recordZoneID
        )
        let deleted = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: "identity-already-deleted-redelivery",
            zoneID: fixture.adapter.recordZoneID
        )
        let invalidCursor = RecordZoneChangeCursor(
            serializedData: Data("identity-invalid-previous".utf8)
        )
        do {
            try await fixture.adapter.commitInboundPage(.init(
                previousCursor: invalidCursor,
                nextCursor: .init(
                    serializedData: Data("identity-rejected".utf8)
                ),
                liveResults: [.init(
                    event: .init(
                        ordinal: 0,
                        entityType: live.recordType,
                        recordID: live.recordID
                    ),
                    disposition: .unchanged
                )],
                deletionResults: []
            ))
            XCTFail("Expected stale cursor rejection")
        } catch RealmSwiftInboundPageCommitError.previousCursorMismatch {}
        XCTAssertNil(try fixture.adapter.pendingCommittedInboundIdentityBatch())
        let rejectedToken = await fixture.adapter.serverChangeToken
        XCTAssertNil(rejectedToken)

        let committedCursor = RecordZoneChangeCursor(
            serializedData: Data("identity-committed".utf8)
        )
        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: nil,
            nextCursor: committedCursor,
            liveResults: [.init(
                event: .init(
                    ordinal: 0,
                    entityType: live.recordType,
                    recordID: live.recordID
                ),
                disposition: .unchanged
            )],
            deletionResults: [.init(
                event: .init(
                    ordinal: 0,
                    entityType: deleted.recordType,
                    recordID: deleted.recordID
                ),
                disposition: .alreadyDeleted
            )]
        ))

        let batch = try XCTUnwrap(
            try fixture.adapter.pendingCommittedInboundIdentityBatch()
        )
        XCTAssertEqual(Set(batch.identities), Set([
            .init(
                entityType: live.recordType,
                recordName: live.recordID.recordName,
                disposition: .upsert
            ),
            .init(
                entityType: deleted.recordType,
                recordName: deleted.recordID.recordName,
                disposition: .delete
            ),
        ]))
        let storedToken = await fixture.adapter.serverChangeToken
        XCTAssertEqual(storedToken, committedCursor)

        try await fixture.adapter.saveToken(nil)
        XCTAssertEqual(
            try fixture.adapter.pendingCommittedInboundIdentityBatch()?
                .deliveryID,
            batch.deliveryID
        )
        try await fixture.adapter.acknowledgeCommittedInboundIdentityBatch(
            deliveryID: "stale-delivery"
        )
        XCTAssertNotNil(try fixture.adapter.pendingCommittedInboundIdentityBatch())
        try await fixture.adapter.acknowledgeCommittedInboundIdentityBatch(
            deliveryID: batch.deliveryID
        )
        XCTAssertNil(try fixture.adapter.pendingCommittedInboundIdentityBatch())
    }

    @BigSyncBackgroundActor
    func testPrepublicationFailureReopensAndReplaysCommittedIdentityDelivery()
    async throws {
        let fixture = try await makeRealmAdapterFixture(
            committedInboundIdentityDeliveryEnabled: true,
            fileBacked: true
        )
        let adapter = fixture.adapter
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let durableAccountState = DictionaryKeyValueStore()
        let synchronizerIdentifier = "inbound-reopen-\(UUID().uuidString)"
        let failedSync = makeSynchronizer(
            database: database,
            keyValueStore: durableAccountState,
            identifier: synchronizerIdentifier,
            recordZoneID: adapter.recordZoneID
        )
        failedSync.addModelAdapter(adapter)
        // Let the SDK validate its account and activate the adapter's exact
        // account/transport namespace before committing the inbound page.
        _ = try await failedSync.synchronize()
        let establishedCursor = await adapter.serverChangeToken
        XCTAssertNotNil(establishedCursor)
        let live = makeRecord(
            type: BigSyncTrackedObject.className(), id: "reopen-upsert",
            zoneID: adapter.recordZoneID
        )
        let deleted = makeRecord(
            type: BigSyncTrackedObject.className(), id: "reopen-hard-delete",
            zoneID: adapter.recordZoneID
        )
        try await adapter.commitInboundPage(.init(
            previousCursor: establishedCursor,
            nextCursor: .init(serializedData: Data("reopen-cursor".utf8)),
            liveResults: [.init(
                event: .init(ordinal: 0, entityType: live.recordType,
                             recordID: live.recordID),
                disposition: .applied
            )],
            deletionResults: [.init(
                event: .init(ordinal: 0, entityType: deleted.recordType,
                             recordID: deleted.recordID),
                disposition: .appliedTombstone
            )]
        ))
        let expectedIdentities: Set<CommittedInboundIdentity> = [
            .init(entityType: live.recordType, recordName: live.recordID.recordName,
                  disposition: .upsert),
            .init(entityType: deleted.recordType, recordName: deleted.recordID.recordName,
                  disposition: .delete),
        ]
        let firstBatch = try XCTUnwrap(
            try adapter.pendingCommittedInboundIdentityBatch()
        )
        XCTAssertEqual(Set(firstBatch.identities), expectedIdentities)
        let persistenceRealm = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        let persistenceConfiguration = persistenceRealm.configuration
        let targetConfiguration = fixture.targetRealm.configuration
        let trackingURL = try XCTUnwrap(persistenceConfiguration.fileURL)
        XCTAssertTrue(FileManager.default.fileExists(atPath: trackingURL.path))

        var observedFailureBoundary: Set<CommittedInboundIdentity>?
        failedSync.domainPrepublicationHandler = { context in
            observedFailureBoundary = Set(context.committedInboundIdentities)
            throw TestSynchronizationError.terminalForwardingFailed
        }
        do {
            _ = try await failedSync.synchronize()
            XCTFail("A failed real prepublication boundary must not acknowledge delivery")
        } catch TestSynchronizationError.terminalForwardingFailed {}
        XCTAssertEqual(observedFailureBoundary, expectedIdentities)
        XCTAssertEqual(
            try adapter.pendingCommittedInboundIdentityBatch()?.deliveryID,
            firstBatch.deliveryID
        )
        await failedSync.cancelSynchronizationAndWait()

        // Release the first adapter's file-backed Realm handles before opening
        // a new adapter over the same tracking file.
        adapter.cancelSynchronization()
        await adapter.waitForCancellation()
        adapter.invalidateTokens()
        adapter.realmProvider = nil
        fixture.persistenceRealm.invalidate()
        fixture.targetRealm.invalidate()
        XCTAssertTrue(FileManager.default.fileExists(atPath: trackingURL.path))
        let reopenedAdapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistenceConfiguration,
            targetRealmConfigurations: [targetConfiguration],
            excludedClassNames: [],
            committedInboundIdentityDeliveryEnabled: true,
            recordZoneID: adapter.recordZoneID,
            logger: Logger(label: "BigSyncKitTests"),
            startSetupTask: false
        )
        try await reopenedAdapter.ensureSetup()
        addTeardownBlock { @BigSyncBackgroundActor in
            reopenedAdapter.cancelSynchronization()
            await reopenedAdapter.waitForCancellation()
            reopenedAdapter.invalidateTokens()
            reopenedAdapter.realmProvider = nil
        }
        let reopenedBatch = try XCTUnwrap(
            try reopenedAdapter.pendingCommittedInboundIdentityBatch()
        )
        XCTAssertEqual(reopenedBatch.deliveryID, firstBatch.deliveryID)
        XCTAssertEqual(Set(reopenedBatch.identities), expectedIdentities)

        let successfulSync = makeSynchronizer(
            database: database,
            keyValueStore: durableAccountState,
            identifier: synchronizerIdentifier,
            recordZoneID: reopenedAdapter.recordZoneID
        )
        successfulSync.addModelAdapter(reopenedAdapter)
        var observedReplay: Set<CommittedInboundIdentity>?
        successfulSync.domainPrepublicationHandler = { context in
            observedReplay = Set(context.committedInboundIdentities)
            return []
        }
        _ = try await successfulSync.synchronize()
        XCTAssertEqual(observedReplay, expectedIdentities)
        XCTAssertNil(try reopenedAdapter.pendingCommittedInboundIdentityBatch())
        await successfulSync.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testLocalDatasetRebootstrapRetiresPendingInboundIdentityDelivery() async throws {
        let fixture = try await makeRealmAdapterFixture(
            committedInboundIdentityDeliveryEnabled: true,
            fileBacked: true
        )
        _ = try await commitUnacknowledgedInboundDeletion(on: fixture.adapter)

        try await activateChangeFeedNamespace(
            fixture.adapter, account: "destination-account",
            replicaBindingGenerationIdentifier: "destination-binding"
        )
        try await fixture.adapter.prepareChangeFeedReset(
            accountScopeIdentifier: "destination-account", epoch: 1,
            mode: .localDatasetRebootstrap
        )

        let tracking = try XCTUnwrap(fixture.adapter.realmProvider?.persistenceRealm)
        XCTAssertTrue(tracking.objects(BigSyncPendingInboundIdentityDelivery.self).isEmpty)
        XCTAssertNil(try fixture.adapter.pendingCommittedInboundIdentityBatch())
        let resetCursor = await fixture.adapter.serverChangeToken
        XCTAssertNil(resetCursor)
    }

    @BigSyncBackgroundActor
    func testServerReconciliationPreservesPendingInboundIdentityDelivery() async throws {
        let fixture = try await makeRealmAdapterFixture(
            committedInboundIdentityDeliveryEnabled: true,
            fileBacked: true
        )
        let committedBatch = try await commitUnacknowledgedInboundDeletion(on: fixture.adapter)

        try await fixture.adapter.prepareChangeFeedReset(
            accountScopeIdentifier: "source-account", epoch: 1,
            mode: .serverReconciliation
        )

        let resetCursor = await fixture.adapter.serverChangeToken
        XCTAssertNil(resetCursor)
        XCTAssertEqual(try fixture.adapter.pendingCommittedInboundIdentityBatch(), committedBatch)
    }

    @BigSyncBackgroundActor
    private func commitUnacknowledgedInboundDeletion(on adapter: RealmSwiftAdapter) async throws
        -> CommittedInboundIdentityBatch {
        try await activateChangeFeedNamespace(
            adapter, account: "source-account",
            replicaBindingGenerationIdentifier: "source-binding"
        )
        let deleted = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: "unacknowledged-deletion",
            zoneID: adapter.recordZoneID
        )
        let cursor = RecordZoneChangeCursor(serializedData: Data("deletion-cursor".utf8))
        try await adapter.commitInboundPage(.init(
            previousCursor: nil,
            nextCursor: cursor,
            liveResults: [],
            deletionResults: [.init(
                event: .init(
                    ordinal: 0,
                    entityType: deleted.recordType,
                    recordID: deleted.recordID
                ),
                disposition: .alreadyDeleted
            )]
        ))
        let committedCursor = await adapter.serverChangeToken
        XCTAssertEqual(committedCursor, cursor)
        let batch = try XCTUnwrap(try adapter.pendingCommittedInboundIdentityBatch())
        XCTAssertEqual(batch.identities, [.init(
            entityType: deleted.recordType,
            recordName: deleted.recordID.recordName,
            disposition: .delete
        )])
        return batch
    }

    @BigSyncBackgroundActor
    func testInboundIdentityDeliveryAppendsPageChunksAndLastDispositionWins()
    async throws {
        let fixture = try await makeRealmAdapterFixture(
            committedInboundIdentityDeliveryEnabled: true
        )
        try await fixture.adapter.activateAccountScope("chunked-identity-account")
        try await fixture.adapter.activateTransportNamespace(
            containerIdentifier: "chunked-identity-container",
            databaseScope: .private
        )
        let changing = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: "chunked-changing",
            zoneID: fixture.adapter.recordZoneID
        )
        let retained = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: "chunked-retained",
            zoneID: fixture.adapter.recordZoneID
        )
        let firstCursor = RecordZoneChangeCursor(
            serializedData: Data("chunked-first".utf8)
        )
        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: nil,
            nextCursor: firstCursor,
            liveResults: [changing, retained].enumerated().map { ordinal, record in
                .init(
                    event: .init(
                        ordinal: ordinal,
                        entityType: record.recordType,
                        recordID: record.recordID
                    ),
                    disposition: .unchanged
                )
            },
            deletionResults: []
        ))
        let firstDeliveryID = try XCTUnwrap(
            try fixture.adapter.pendingCommittedInboundIdentityBatch()?.deliveryID
        )

        let secondCursor = RecordZoneChangeCursor(
            serializedData: Data("chunked-second".utf8)
        )
        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: firstCursor,
            nextCursor: secondCursor,
            liveResults: [],
            deletionResults: [.init(
                event: .init(
                    ordinal: 0,
                    entityType: changing.recordType,
                    recordID: changing.recordID
                ),
                disposition: .alreadyDeleted
            )]
        ))

        let delivery = try XCTUnwrap(fixture.persistenceRealm.object(
            ofType: BigSyncPendingInboundIdentityDelivery.self,
            forPrimaryKey: BigSyncPendingInboundIdentityDelivery.canonicalID
        ))
        XCTAssertTrue(delivery.encodedIdentities.isEmpty)
        XCTAssertEqual(delivery.encodedIdentityPageBatches.count, 2)
        XCTAssertEqual(
            try JSONDecoder().decode(
                [CommittedInboundIdentity].self,
                from: delivery.encodedIdentityPageBatches[0]
            ).count,
            2
        )
        XCTAssertEqual(
            try JSONDecoder().decode(
                [CommittedInboundIdentity].self,
                from: delivery.encodedIdentityPageBatches[1]
            ).count,
            1
        )
        XCTAssertNotEqual(delivery.deliveryID, firstDeliveryID)

        try await fixture.adapter.acknowledgeCommittedInboundIdentityBatch(
            deliveryID: firstDeliveryID
        )
        let batch = try XCTUnwrap(
            try fixture.adapter.pendingCommittedInboundIdentityBatch()
        )
        XCTAssertEqual(Set(batch.identities), Set([
            .init(
                entityType: changing.recordType,
                recordName: changing.recordID.recordName,
                disposition: .delete
            ),
            .init(
                entityType: retained.recordType,
                recordName: retained.recordID.recordName,
                disposition: .upsert
            ),
        ]))
        try await fixture.adapter.acknowledgeCommittedInboundIdentityBatch(
            deliveryID: batch.deliveryID
        )
        XCTAssertNil(try fixture.adapter.pendingCommittedInboundIdentityBatch())
    }

    @BigSyncBackgroundActor
    func testInboundIdentityDeliveryMergesLegacyAggregateBeforePageChunks()
    async throws {
        XCTAssertEqual(
            RealmSwiftAdapter.defaultPersistenceConfiguration().schemaVersion,
            20
        )
        let fixture = try await makeRealmAdapterFixture(
            committedInboundIdentityDeliveryEnabled: true
        )
        try await fixture.adapter.activateAccountScope("legacy-identity-account")
        try await fixture.adapter.activateTransportNamespace(
            containerIdentifier: "legacy-identity-container",
            databaseScope: .private
        )
        let record = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: "legacy-then-page",
            zoneID: fixture.adapter.recordZoneID
        )
        let legacyIdentity = CommittedInboundIdentity(
            entityType: record.recordType,
            recordName: record.recordID.recordName,
            disposition: .upsert
        )
        let legacyData = try JSONEncoder().encode([legacyIdentity])
        try fixture.persistenceRealm.write {
            let delivery = BigSyncPendingInboundIdentityDelivery()
            delivery.deliveryID = "legacy-delivery"
            delivery.encodedIdentities = legacyData
            fixture.persistenceRealm.add(delivery)
        }
        let legacyBatch = try XCTUnwrap(
            try fixture.adapter.pendingCommittedInboundIdentityBatch()
        )
        XCTAssertEqual(legacyBatch.identities, [legacyIdentity])

        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: nil,
            nextCursor: .init(serializedData: Data("legacy-page".utf8)),
            liveResults: [],
            deletionResults: [.init(
                event: .init(
                    ordinal: 0,
                    entityType: record.recordType,
                    recordID: record.recordID
                ),
                disposition: .alreadyDeleted
            )]
        ))

        let stored = try XCTUnwrap(fixture.persistenceRealm.object(
            ofType: BigSyncPendingInboundIdentityDelivery.self,
            forPrimaryKey: BigSyncPendingInboundIdentityDelivery.canonicalID
        ))
        XCTAssertEqual(stored.encodedIdentities, legacyData)
        XCTAssertEqual(stored.encodedIdentityPageBatches.count, 1)
        XCTAssertNotEqual(stored.deliveryID, "legacy-delivery")
        let mergedBatch = try XCTUnwrap(
            try fixture.adapter.pendingCommittedInboundIdentityBatch()
        )
        XCTAssertEqual(
            mergedBatch.identities,
            [CommittedInboundIdentity(
                entityType: record.recordType,
                recordName: record.recordID.recordName,
                disposition: .delete
            )]
        )
        try await fixture.adapter.acknowledgeCommittedInboundIdentityBatch(
            deliveryID: "legacy-delivery"
        )
        XCTAssertNotNil(
            try fixture.adapter.pendingCommittedInboundIdentityBatch()
        )
        try await fixture.adapter.acknowledgeCommittedInboundIdentityBatch(
            deliveryID: mergedBatch.deliveryID
        )
        XCTAssertNil(try fixture.adapter.pendingCommittedInboundIdentityBatch())
    }

    @BigSyncBackgroundActor
    func testAdapterWithoutIdentityConsumerCommitsNoDeliveryDebt() async throws {
        let fixture = try await makeRealmAdapterFixture()
        try await fixture.adapter.activateAccountScope("no-consumer-account")
        try await fixture.adapter.activateTransportNamespace(
            containerIdentifier: "no-consumer-container",
            databaseScope: .private
        )
        let record = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: "no-consumer",
            zoneID: fixture.adapter.recordZoneID
        )
        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: nil,
            nextCursor: .init(serializedData: Data("no-consumer".utf8)),
            liveResults: [.init(
                event: .init(
                    ordinal: 0,
                    entityType: record.recordType,
                    recordID: record.recordID
                ),
                disposition: .applied
            )],
            deletionResults: []
        ))

        XCTAssertNil(try fixture.adapter.pendingCommittedInboundIdentityBatch())
    }

    @BigSyncBackgroundActor
    func testFixtureOwnerReleasesEveryAdapterIncarnationAndPreservesUnrelatedWriter() async throws {
        let owner = RealmAdapterFixtureOwner(testCase: self)
        let identifier = UUID().uuidString
        var target = Realm.Configuration()
        target.inMemoryIdentifier = "fixture-owner-target-" + identifier
        target.objectTypes = [BigSyncTrackedObject.self, BigSyncPendingMutation.self]
        var tracking = RealmSwiftAdapter.defaultPersistenceConfiguration()
        tracking.inMemoryIdentifier = "fixture-owner-tracking-" + identifier
        let configuration = target
        var sentinel = target
        sentinel.inMemoryIdentifier = "fixture-owner-sentinel-" + identifier
        let sentinelConfiguration = sentinel
        addTeardownBlock {
            await Task { @RealmBackgroundActor in
                _ = await RealmBackgroundActor.shared.removeCachedRealm(for: sentinelConfiguration)
            }.value
        }
        try await Task { @RealmBackgroundActor in
            try await RealmBackgroundActor.shared.write(configuration: sentinelConfiguration) { realm in
                realm.add(BigSyncTrackedObject(id: "unrelated-sentinel", createdAt: Date(),
                                              modifiedAt: Date(), explicitlyModifiedAt: nil))
            }
        }.value

        let first = RealmSwiftAdapter(persistenceRealmConfiguration: tracking,
            targetRealmConfigurations: [configuration], excludedClassNames: [],
            recordZoneID: .init(zoneName: "fixture-owner"),
            logger: Logger(label: "FixtureOwnerTests"), startSetupTask: false)
        owner.own(first)
        try await first.ensureSetup()
        let reopened = RealmSwiftAdapter(persistenceRealmConfiguration: tracking,
            targetRealmConfigurations: [configuration], excludedClassNames: [],
            recordZoneID: first.recordZoneID,
            logger: Logger(label: "FixtureOwnerReopenTests"), startSetupTask: false)
        owner.own(reopened)
        try await reopened.ensureSetup()
        try await Task { @RealmBackgroundActor in
            try await RealmBackgroundActor.shared.write(configuration: configuration) { realm in
                realm.add(BigSyncTrackedObject(id: "owned-fixture", createdAt: Date(),
                                              modifiedAt: Date(), explicitlyModifiedAt: nil))
            }
        }.value

        await owner.dispose()
        XCTAssertNil(first.realmProvider)
        XCTAssertNil(reopened.realmProvider)
        try await assertFixtureWriterReleased(configuration, preserving: sentinelConfiguration)
        // XCTest invokes the registered owner again; disposal remains harmless.
        await owner.dispose()
        try await assertFixtureWriterReleased(configuration, preserving: sentinelConfiguration)
    }

    @BigSyncBackgroundActor
    func testFixtureOwnerSetupFailureReleasesWriterBeforeRemovingOwnedDirectory() async throws {
        let owner = RealmAdapterFixtureOwner(testCase: self)
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("fixture-owner-failure-" + UUID().uuidString, isDirectory: true)
        owner.ownDirectory(directory)
        let assetDirectory = directory.appendingPathComponent("assets", isDirectory: true)
        try FileManager.default.createDirectory(at: assetDirectory, withIntermediateDirectories: true)
        var target = Realm.Configuration()
        target.fileURL = directory.appendingPathComponent("target.realm")
        target.objectTypes = [BigSyncTrackedObject.self, BigSyncPendingMutation.self]
        let configuration = target
        var tracking = RealmSwiftAdapter.defaultPersistenceConfiguration()
        tracking.fileURL = directory.appendingPathComponent("tracking.realm")
        let adapter = RealmSwiftAdapter(persistenceRealmConfiguration: tracking,
            targetRealmConfigurations: [configuration], excludedClassNames: [],
            recordZoneID: .init(zoneName: "fixture-owner-failure"),
            logger: Logger(label: "FixtureOwnerFailureTests"), startSetupTask: false,
            assetDirectoryURL: assetDirectory)
        owner.own(adapter)
        let delegate = FakeModelAdapterDelegate()
        delegate.initialSetupHandler = { throw TestSynchronizationError.initialSetupFailed }
        adapter.modelAdapterDelegate = delegate
        do {
            try await adapter.ensureSetup()
            XCTFail("Expected setup to fail after opening the fixture writer")
        } catch TestSynchronizationError.initialSetupFailed { }
        XCTAssertEqual(delegate.initialSetupCount, 1)
        let writerWasOpened = await Task { @RealmBackgroundActor in
            await RealmBackgroundActor.shared.existingCachedRealm(for: configuration) != nil
        }.value
        XCTAssertTrue(writerWasOpened)
        XCTAssertTrue(FileManager.default.fileExists(atPath: assetDirectory.path))

        await owner.dispose()
        XCTAssertNil(adapter.realmProvider)
        let writerWasReleased = await Task { @RealmBackgroundActor in
            await RealmBackgroundActor.shared.existingCachedRealm(for: configuration) == nil
        }.value
        XCTAssertTrue(writerWasReleased)
        XCTAssertFalse(FileManager.default.fileExists(atPath: directory.path))
    }

    @BigSyncBackgroundActor
    func testFixtureOwnerWaitsForForwardingBeforeWriterReleaseAndDirectoryRemoval() async throws {
        let owner = RealmAdapterFixtureOwner(testCase: self)
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("fixture-owner-await-" + UUID().uuidString, isDirectory: true)
        owner.ownDirectory(directory)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        var target = Realm.Configuration()
        target.fileURL = directory.appendingPathComponent("target.realm")
        target.objectTypes = [BigSyncTrackedObject.self, BigSyncPendingMutation.self]
        let configuration = target
        var tracking = RealmSwiftAdapter.defaultPersistenceConfiguration()
        tracking.fileURL = directory.appendingPathComponent("tracking.realm")
        let adapter = RealmSwiftAdapter(persistenceRealmConfiguration: tracking,
            targetRealmConfigurations: [configuration], excludedClassNames: [],
            recordZoneID: .init(zoneName: "fixture-owner-await"),
            logger: Logger(label: "FixtureOwnerAwaitTests"), startSetupTask: false)
        owner.own(adapter)
        try await adapter.ensureSetup()
        adapter.invalidateTokens()
        let enteredForwarding = AsyncGate()
        let releaseForwarding = AsyncGate()
        let enteredDisposal = AsyncGate()
        let finishedDisposal = AsyncGate()
        addTeardownBlock { await releaseForwarding.open() }
        adapter._testBeforePendingMutationTrackingWrite = {
            await enteredForwarding.open()
            await releaseForwarding.wait()
        }
        try await Task { @RealmBackgroundActor in
            try await RealmBackgroundActor.shared.write(configuration: configuration) { realm in
                let object = BigSyncTrackedObject(id: "owned-fixture", createdAt: Date(),
                                                  modifiedAt: Date(), explicitlyModifiedAt: nil)
                realm.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }.value
        adapter.realmProvider?.targetReaderRealms?.first?.refresh()
        adapter._test_enqueueObservedJournalRecordNames([BigSyncTrackedObject.className() + ".owned-fixture"])
        adapter._test_startObservedRealmChangesTaskIfNeeded()
        await enteredForwarding.wait()
        let disposal = Task { @BigSyncBackgroundActor in
            await enteredDisposal.open()
            await owner.dispose()
            await finishedDisposal.open()
        }
        await enteredDisposal.wait()
        for _ in 0..<20 { await Task.yield() }
        let disposedBeforeForwardingJoined = await finishedDisposal.hasOpened()
        XCTAssertFalse(disposedBeforeForwardingJoined)
        let writerIsStillOwned = await Task { @RealmBackgroundActor in
            await RealmBackgroundActor.shared.existingCachedRealm(for: configuration) != nil
        }.value
        XCTAssertTrue(writerIsStillOwned)
        XCTAssertTrue(FileManager.default.fileExists(atPath: directory.path))

        await releaseForwarding.open()
        await disposal.value
        XCTAssertNil(adapter.realmProvider)
        let writerWasReleased = await Task { @RealmBackgroundActor in
            await RealmBackgroundActor.shared.existingCachedRealm(for: configuration) == nil
        }.value
        XCTAssertTrue(writerWasReleased)
        XCTAssertFalse(FileManager.default.fileExists(atPath: directory.path))
    }

    @BigSyncBackgroundActor
    func testRealmAdapterFixtureDisposalEvictsOnlyOwnedWriterRealms() async throws {
        var sentinelConfiguration = Realm.Configuration()
        sentinelConfiguration.inMemoryIdentifier = "fixture-disposal-sentinel-" + UUID().uuidString
        sentinelConfiguration.objectTypes = [BigSyncTrackedObject.self, BigSyncPendingMutation.self]
        let sentinel = sentinelConfiguration
        addTeardownBlock {
            await Task { @RealmBackgroundActor in
                _ = await RealmBackgroundActor.shared.removeCachedRealm(for: sentinel)
            }.value
        }
        try await Task { @RealmBackgroundActor in
            try await RealmBackgroundActor.shared.write(configuration: sentinel) { realm in
                realm.add(BigSyncTrackedObject(id: "unrelated-sentinel", createdAt: Date(),
                                              modifiedAt: Date(), explicitlyModifiedAt: nil))
            }
        }.value

        for _ in 0..<24 {
            let cleanup = try await makeSeededDisposableRealmAdapterFixture()
            let writerIsCached = await Task { @RealmBackgroundActor in
                await RealmBackgroundActor.shared.existingCachedRealm(for: cleanup.configuration) != nil
            }.value
            XCTAssertTrue(writerIsCached)
            await cleanup.dispose()
            try await assertFixtureWriterReleased(cleanup.configuration, preserving: sentinel)
        }
    }

    @BigSyncBackgroundActor
    private func makeSeededDisposableRealmAdapterFixture() async throws -> RealmAdapterFixtureCleanup {
        var registeredCleanup: RealmAdapterFixtureCleanup?
        let fixture = try await makeRealmAdapterFixture(cleanupRegistered: { registeredCleanup = $0 })
        let configuration = try XCTUnwrap(registeredCleanup).configuration
        try await Task { @RealmBackgroundActor in
            try await RealmBackgroundActor.shared.write(configuration: configuration) { realm in
                realm.add(BigSyncTrackedObject(id: "owned-fixture", createdAt: Date(),
                                              modifiedAt: Date(), explicitlyModifiedAt: nil))
            }
        }.value
        fixture.targetRealm.refresh()
        XCTAssertNotNil(fixture.targetRealm.object(ofType: BigSyncTrackedObject.self,
                                                  forPrimaryKey: "owned-fixture"))
        // Return only the cleanup handle so independently held reader Realms
        // leave scope before disposal and the in-memory release assertion.
        return try XCTUnwrap(registeredCleanup)
    }

    @BigSyncBackgroundActor
    func testRealmAdapterFixtureSetupFailureStillRegistersWriterCleanup() async throws {
        let delegate = FakeModelAdapterDelegate()
        delegate.initialSetupHandler = { throw TestSynchronizationError.initialSetupFailed }
        var registeredCleanup: RealmAdapterFixtureCleanup?
        do {
            _ = try await makeRealmAdapterFixture(
                setupDelegate: delegate, cleanupRegistered: { registeredCleanup = $0 }
            )
            XCTFail("Expected the initial setup delegate to fail after opening the writer")
        } catch TestSynchronizationError.initialSetupFailed {
            // Provider setup opened the writer before the delegate rejected readiness.
        }
        XCTAssertEqual(delegate.initialSetupCount, 1)
        let cleanup = try XCTUnwrap(registeredCleanup)
        let writerIsCached = await Task { @RealmBackgroundActor in
            await RealmBackgroundActor.shared.existingCachedRealm(for: cleanup.configuration) != nil
        }.value
        XCTAssertTrue(writerIsCached)
        await cleanup.dispose()
        let writerWasReleased = await Task { @RealmBackgroundActor in
            await RealmBackgroundActor.shared.existingCachedRealm(for: cleanup.configuration) == nil
        }.value
        XCTAssertTrue(writerWasReleased)
    }

    private func assertFixtureWriterReleased(
        _ configuration: Realm.Configuration, preserving sentinel: Realm.Configuration
    ) async throws {
        try await Task { @RealmBackgroundActor in
            let actor = RealmBackgroundActor.shared
            let ownedWriter = await actor.existingCachedRealm(for: configuration)
            XCTAssertNil(ownedWriter)
            let unrelatedWriter = await actor.existingCachedRealm(for: sentinel)
            XCTAssertNotNil(unrelatedWriter?.object(ofType: BigSyncTrackedObject.self,
                                                    forPrimaryKey: "unrelated-sentinel"))
            // Reopening the same in-memory identifier starts empty only after
            // all of the fixture's reader and writer Realm owners were released.
            let reopened = try await Realm(configuration: configuration, actor: actor)
            XCTAssertNil(reopened.object(ofType: BigSyncTrackedObject.self, forPrimaryKey: "owned-fixture"))
        }.value
    }

    @BigSyncBackgroundActor
    private func makeRealmAdapterFixture(
        accountScopePropertyByClassName: [String: String] = [:],
        priorityEntityTypeNames: [String] = [],
        committedInboundIdentityDeliveryEnabled: Bool = false,
        fileBacked: Bool = false,
        setupDelegate: ModelAdapterDelegate? = nil,
        cleanupRegistered: ((RealmAdapterFixtureCleanup) -> Void)? = nil
    ) async throws -> (
        adapter: RealmSwiftAdapter,
        persistenceRealm: Realm,
        targetRealm: Realm
    ) {
        let identifier = UUID().uuidString
        var persistenceConfiguration = RealmSwiftAdapter.defaultPersistenceConfiguration()
        var targetConfiguration = Realm.Configuration()
        let fixtureOwner = RealmAdapterFixtureOwner(testCase: self)
        let assetDirectory = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-assets-\(identifier)", isDirectory: true)
        fixtureOwner.ownDirectory(assetDirectory)
        if fileBacked {
            let directory = FileManager.default.temporaryDirectory
                .appendingPathComponent("BigSyncKitTests-file-backed-\(identifier)",
                                    isDirectory: true)
            try FileManager.default.createDirectory(
                at: directory, withIntermediateDirectories: true
            )
            fixtureOwner.ownDirectory(directory)
            persistenceConfiguration.fileURL = directory
                .appendingPathComponent("tracking.realm")
            targetConfiguration.fileURL = directory
                .appendingPathComponent("target.realm")
        } else {
            persistenceConfiguration.inMemoryIdentifier = "persistence-\(identifier)"
            targetConfiguration.inMemoryIdentifier = "target-\(identifier)"
        }
        targetConfiguration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncIntegerKeyedObject.self,
            BigSyncSemanticallyValidatedObject.self,
            BigSyncSecondSemanticallyValidatedObject.self,
            BigSyncRelationshipChild.self,
            BigSyncRelationshipParent.self,
            BigSyncPendingMutation.self,
        ]

        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistenceConfiguration,
            targetRealmConfigurations: [targetConfiguration],
            excludedClassNames: [],
            accountScopePropertyByClassName:
                accountScopePropertyByClassName,
            priorityEntityTypeNames: priorityEntityTypeNames,
            committedInboundIdentityDeliveryEnabled:
                committedInboundIdentityDeliveryEnabled,
            recordZoneID: CKRecordZone.ID(zoneName: "realm-adapter-zone", ownerName: CKCurrentUserDefaultName),
            logger: Logger(label: "BigSyncKitTests"),
            startSetupTask: false,
            assetDirectoryURL: assetDirectory
        )
        fixtureOwner.own(adapter)
        let cleanup = RealmAdapterFixtureCleanup(configuration: targetConfiguration, dispose: { [adapter] in
            // Keep this fixture alive until explicit disposal, including the
            // seeded in-memory lifetime assertions below.
            await fixtureOwner.dispose()
            _ = adapter
        })
        cleanupRegistered?(cleanup)
        adapter.modelAdapterDelegate = setupDelegate
        try await adapter.resetSyncCaches()
        adapter.invalidateTokens()

        guard let persistenceRealm = adapter.realmProvider?.persistenceRealm,
              let targetRealm = adapter.realmProvider?.targetReaderRealms?.first else {
            throw NSError(
                domain: "BigSyncKitTests",
                code: 1,
                userInfo: [NSLocalizedDescriptionKey: "Adapter Realm provider was not initialized"]
            )
        }
        return (adapter, persistenceRealm, targetRealm)
    }

    @BigSyncBackgroundActor
    private func makeJournaledZoneFixture(id: String) async throws -> (
        adapter: RealmSwiftAdapter,
        targetRealm: Realm,
        recordName: String,
        generation: String
    ) {
        let fixture = try await makeRealmAdapterFixture()
        let configuration = fixture.targetRealm.configuration
        try await Task { @RealmBackgroundActor in
            try await RealmBackgroundActor.shared.write(configuration: configuration) { writer in
                let object = BigSyncTrackedObject(
                    id: id, createdAt: Date(), modifiedAt: Date(), explicitlyModifiedAt: nil
                )
                object.tags.append("local")
                writer.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }.value
        let targetRealm = try XCTUnwrap(fixture.adapter.realmProvider?.targetReaderRealms?.first)
        await targetRealm.asyncRefresh()
        let recordName = BigSyncTrackedObject.className() + "." + id
        let generation = try XCTUnwrap(targetRealm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: recordName
        )?.generation)
        return (fixture.adapter, targetRealm, recordName, generation)
    }

    @BigSyncBackgroundActor
    func testLocalDatasetRebootstrapRebasesRetainedRowsToDestinationBinding()
    async throws {
        let diagnosticPrefix = "MR-UNDO-NATIVE destination-rebootstrap"
        print("\(diagnosticPrefix) body-entered")
        defer { print("\(diagnosticPrefix) body-exited") }
        print("\(diagnosticPrefix) fixture-open-started")
        let fixture = try await makeRealmAdapterFixture()
        let targetConfiguration = fixture.targetRealm.configuration
        BigSyncMutationPolicy(excludedClassNames: []).install(
            configurations: [targetConfiguration],
            mutationJournalIdentityProvider: {
                BigSyncMutationJournalIdentity(
                    installationIdentifier: "current-installation",
                    replicaBindingGenerationIdentifier: "destination-binding"
                )
            }
        )
        let objectID = "retained-for-destination"
        let recordName = BigSyncTrackedObject.className() + "." + objectID
        try await Task { @RealmBackgroundActor in
            print("\(diagnosticPrefix) writer-transaction-started")
            try await RealmBackgroundActor.shared.write(configuration: targetConfiguration) { writer in
                let object = BigSyncTrackedObject(
                    id: objectID, createdAt: Date(), modifiedAt: Date(), explicitlyModifiedAt: nil
                )
                writer.add(object)
                // Deliberately retain the old binding/generation to exercise rebootstrap.
                writer.add(BigSyncPendingMutation(
                    recordName: recordName,
                    entityType: BigSyncTrackedObject.className(),
                    objectIdentifier: objectID,
                    replicaBindingGenerationIdentifier: "source-binding",
                    generation: "source-generation"
                ))
            }
        }.value

        let scope = "destination-account"
        let epoch = 4_000_000_001
        print("\(diagnosticPrefix) transport-activation-started")
        try await fixture.adapter.activateTransportNamespace(
            containerIdentifier: "iCloud.test",
            databaseScope: .private
        )
        print("\(diagnosticPrefix) binding-activation-started")
        try await fixture.adapter.activateReplicaBinding(
            accountScopeIdentifier: scope,
            replicaBindingGenerationIdentifier: "destination-binding"
        )
        print("\(diagnosticPrefix) reset-preparation-started")
        try await fixture.adapter.prepareChangeFeedReset(
            accountScopeIdentifier: scope,
            epoch: epoch,
            mode: .localDatasetRebootstrap
        )
        print("\(diagnosticPrefix) server-bootstrap-started")
        try await fixture.adapter.beginChangeFeedServerBootstrap(
            accountScopeIdentifier: scope,
            epoch: epoch,
            mode: .localDatasetRebootstrap
        )
        print("\(diagnosticPrefix) retained-row-reconciliation-started")
        try await fixture.adapter.reconcileAfterChangeFeedServerBootstrap(
            accountScopeIdentifier: scope,
            epoch: epoch,
            mode: .localDatasetRebootstrap
        )

        let targetRealm = try XCTUnwrap(fixture.adapter.realmProvider?.targetReaderRealms?.first)
        print("\(diagnosticPrefix) reader-refresh-started")
        await targetRealm.asyncRefresh()
        let pending = try XCTUnwrap(targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        ))
        XCTAssertEqual(
            pending.replicaBindingGenerationIdentifier,
            "destination-binding"
        )
        XCTAssertNotEqual(pending.generation, "source-generation")
        let pendingGeneration = pending.generation
        let pendingBinding = pending.replicaBindingGenerationIdentifier
        let persistenceRealm = try XCTUnwrap(fixture.adapter.realmProvider?.persistenceRealm)
        persistenceRealm.refresh()
        let tracking = try XCTUnwrap(persistenceRealm.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: recordName
        ))
        XCTAssertEqual(tracking.entityState, .new)
        XCTAssertEqual(tracking.pendingGeneration, pendingGeneration)
        XCTAssertEqual(
            tracking.pendingReplicaBindingGenerationIdentifier,
            pendingBinding
        )
    }

    func testRecordZoneChangePagePreservesAccountStopAndZoneLossByRecordID() {
        let zoneID = CKRecordZone.ID(zoneName: "zone", ownerName: "owner")
        let accountID = CKRecord.ID(recordName: "account", zoneID: zoneID)
        let missingID = CKRecord.ID(recordName: "missing", zoneID: zoneID)
        let successID = CKRecord.ID(recordName: "success", zoneID: zoneID)
        let deletedID = CKRecord.ID(recordName: "deleted", zoneID: zoneID)
        let record = CKRecord(recordType: "Bookmark", recordID: successID)

        XCTAssertThrowsError(try CloudKitRecordZoneChangePage(
            modificationResultsByID: [
                accountID: .failure(CKError(.accountTemporarilyUnavailable)),
                missingID: .failure(CKError(.zoneNotFound)),
                successID: .success(record),
            ],
            changeToken: nil,
            deletedRecordIDs: [deletedID],
            moreComing: true,
            recordForModification: \.self
        )) { error in
            guard let cloudError = error as? CKError,
                  let failures = cloudError.userInfo[CKPartialErrorsByItemIDKey]
                    as? [CKRecord.ID: NSError] else {
                return XCTFail("Expected CloudKit item errors, got \(error)")
            }
            XCTAssertEqual(cloudError.code, .partialFailure)
            XCTAssertEqual(Set(failures.keys), [accountID, missingID])
            XCTAssertEqual((failures[accountID] as? CKError)?.code, .accountTemporarilyUnavailable)
            XCTAssertEqual((failures[missingID] as? CKError)?.code, .zoneNotFound)
            XCTAssertTrue(CloudKitRetryConstraints(error).blocksAccountOperations)
            let loss = CloudKitLossClassifier.classify(error: error)
            XCTAssertEqual(loss.zoneDispositions[zoneID], .missing)
            XCTAssertEqual(loss.affectedRecordIDs, [accountID, missingID])
        }
    }

    func testRecordZoneChangePagePreservesRetryDeadlineAndTokenRecovery() {
        let zoneID = CKRecordZone.ID(zoneName: "zone", ownerName: "owner")
        let rateLimitedID = CKRecord.ID(recordName: "limited", zoneID: zoneID)
        let expiredID = CKRecord.ID(recordName: "expired", zoneID: zoneID)
        let rateLimit = CKError(.requestRateLimited, userInfo: [CKErrorRetryAfterKey: 91])
        let results: [CKRecord.ID: Result<CKRecord, Error>] = [
            rateLimitedID: .failure(rateLimit),
            expiredID: .failure(CKError(.changeTokenExpired)),
        ]

        XCTAssertThrowsError(try CloudKitRecordZoneChangePage(
            modificationResultsByID: results,
            changeToken: nil,
            deletedRecordIDs: [],
            moreComing: false,
            recordForModification: \.self
        )) { error in
            let constraints = CloudKitRetryConstraints(error)
            XCTAssertTrue(constraints.requiresDeferredRetry)
            XCTAssertEqual(constraints.serverMinimum, 91)
            XCTAssertTrue(constraints.requestsTokenRecovery)
        }
    }

    func testRecordZoneChangePageRethrowsSingleModificationFailure() {
        let recordID = CKRecord.ID(recordName: "expired")
        let results: [CKRecord.ID: Result<CKRecord, Error>] = [
            recordID: .failure(CKError(.changeTokenExpired)),
        ]

        XCTAssertThrowsError(try CloudKitRecordZoneChangePage(
            modificationResultsByID: results,
            changeToken: nil,
            deletedRecordIDs: [],
            moreComing: false,
            recordForModification: \.self
        )) { error in
            XCTAssertEqual((error as? CKError)?.code, .changeTokenExpired)
        }
    }

    func testRecordZoneChangePageKeepsRecordScopeForSingleZoneLoss() {
        let zoneID = CKRecordZone.ID(zoneName: "zone", ownerName: "owner")
        let failedID = CKRecord.ID(recordName: "failed", zoneID: zoneID)
        let successID = CKRecord.ID(recordName: "success", zoneID: zoneID)
        let success = CKRecord(recordType: "Bookmark", recordID: successID)
        let failures: [(CKError, CloudKitLossClassifier.ZoneDisposition)] = [
            (CKError(.zoneNotFound), .missing),
            (CKError(.zoneNotFound, userInfo: [CKErrorUserDidResetEncryptedDataKey: true]), .encryptedDataReset),
            (CKError(.userDeletedZone), .terminal(.deleted)),
        ]

        for (failure, expectedDisposition) in failures {
            XCTAssertThrowsError(try CloudKitRecordZoneChangePage(
                modificationResultsByID: [failedID: .failure(failure), successID: .success(success)],
                changeToken: nil,
                deletedRecordIDs: [],
                moreComing: true,
                recordForModification: \.self
            )) { error in
                XCTAssertEqual((error as? CKError)?.code, .partialFailure)
                let loss = CloudKitLossClassifier.classify(error: error)
                XCTAssertEqual(loss.affectedRecordIDs, [failedID])
                XCTAssertEqual(loss.zoneDispositions, [zoneID: expectedDisposition])
            }
        }
    }

    func testRecordZoneChangePageRethrowsSingleCancellation() {
        let recordID = CKRecord.ID(recordName: "cancelled")
        let results: [CKRecord.ID: Result<CKRecord, Error>] = [
            recordID: .failure(CancellationError()),
        ]

        XCTAssertThrowsError(try CloudKitRecordZoneChangePage(
            modificationResultsByID: results,
            changeToken: nil,
            deletedRecordIDs: [],
            moreComing: false,
            recordForModification: \.self
        )) { error in
            XCTAssertTrue(error is CancellationError)
        }
    }

    func testRecordZoneChangePageReturnsAllSuccessfulModificationsAndDeletions() throws {
        let zoneID = CKRecordZone.ID(zoneName: "zone", ownerName: "owner")
        let firstID = CKRecord.ID(recordName: "first", zoneID: zoneID)
        let secondID = CKRecord.ID(recordName: "second", zoneID: zoneID)
        let deletedID = CKRecord.ID(recordName: "deleted", zoneID: zoneID)

        let page = try CloudKitRecordZoneChangePage(
            modificationResultsByID: [
                firstID: .success(CKRecord(recordType: "Bookmark", recordID: firstID)),
                secondID: .success(CKRecord(recordType: "Bookmark", recordID: secondID)),
            ],
            changeToken: nil,
            deletedRecordIDs: [deletedID],
            moreComing: true,
            recordForModification: \.self
        )

        XCTAssertEqual(Set(page.records.map(\.recordID)), [firstID, secondID])
        XCTAssertEqual(page.deletedRecordIDs, [deletedID])
        XCTAssertTrue(page.moreComing)
        XCTAssertEqual(page.cursor.serializedData, Data())
    }

    func testCloudKitLossClassifierRecognizesTopLevelEncryptedDataReset() {
        let zoneID = CKRecordZone.ID(zoneName: "encrypted-reset", ownerName: CKCurrentUserDefaultName)
        let error = CKError(
            .zoneNotFound,
            userInfo: [CKErrorUserDidResetEncryptedDataKey: true]
        )

        let classification = CloudKitLossClassifier.classify(
            error: error,
            defaultZoneID: zoneID
        )

        XCTAssertTrue(classification.hasEncryptedDataReset)
        XCTAssertEqual(
            classification.zoneDispositions[zoneID],
            .encryptedDataReset
        )
    }

    func testCloudKitLossClassifierFindsNestedPartialEncryptedDataResetAndRecordID() {
        let zoneID = CKRecordZone.ID(zoneName: "nested-reset", ownerName: CKCurrentUserDefaultName)
        let recordID = CKRecord.ID(recordName: "record", zoneID: zoneID)
        let reset = CKError(
            .zoneNotFound,
            userInfo: [CKErrorUserDidResetEncryptedDataKey: true]
        )
        let nested = CKError(
            .partialFailure,
            userInfo: [CKPartialErrorsByItemIDKey: [recordID: reset as NSError]]
        )
        let outer = CKError(
            .partialFailure,
            userInfo: [CKPartialErrorsByItemIDKey: [recordID: nested as NSError]]
        )

        let classification = CloudKitLossClassifier.classify(error: outer)

        XCTAssertEqual(classification.zoneDispositions[zoneID], .encryptedDataReset)
        XCTAssertEqual(classification.affectedRecordIDs, [recordID])
    }

    func testCloudKitLossClassifierTerminalDeletionWinsOverEncryptedReset() {
        let zoneID = CKRecordZone.ID(zoneName: "terminal-wins", ownerName: CKCurrentUserDefaultName)
        let resetRecordID = CKRecord.ID(recordName: "reset", zoneID: zoneID)
        let deletedRecordID = CKRecord.ID(recordName: "deleted", zoneID: zoneID)
        let reset = CKError(
            .zoneNotFound,
            userInfo: [CKErrorUserDidResetEncryptedDataKey: true]
        )
        let terminal = CKError(.userDeletedZone)
        let partial = CKError(
            .partialFailure,
            userInfo: [
                CKPartialErrorsByItemIDKey: [
                    resetRecordID: reset as NSError,
                    deletedRecordID: terminal as NSError,
                ],
            ]
        )

        var classification = CloudKitLossClassifier.classify(error: partial)
        classification.merge(
            CloudKitLossClassifier.classify(
                deletions: [CloudKitZoneDeletion(zoneID: zoneID, kind: .purged)]
            )
        )

        XCTAssertEqual(classification.zoneDispositions[zoneID], .terminal(.purged))
        XCTAssertFalse(classification.hasEncryptedDataReset)
    }

    @BigSyncBackgroundActor
    func testEncryptedResetDoesNotPublishTerminalFenceWhenRecoveryEnvelopeIsNotDurable()
    async throws {
        let store = DictionaryKeyValueStore()
        let database = FakeCloudKitDatabase()
        let zoneID = CKRecordZone.ID(
            zoneName: "undurable-encrypted-reset",
            ownerName: CKCurrentUserDefaultName
        )
        let synchronizer = makeSynchronizer(
            database: database,
            keyValueStore: store,
            recordZoneID: zoneID
        )
        let accountScope = CloudKitSynchronizer.accountScopeIdentifier(
            for: database.accountIdentifier
        )
        let context = CloudKitSynchronizer.RunContext(
            attemptID: synchronizer.synchronizationAttemptID,
            runID: synchronizer.synchronizationRunID,
            accountIdentifier: database.accountIdentifier,
            accountScopeIdentifier: accountScope
        )
        synchronizer.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
        synchronizer.activeRunContext = context
        store.synchronizesDurably = false

        let error = synchronizer.applyCloudKitLoss(
            .encryptedDataReset,
            zoneID: zoneID,
            context: context
        )

        guard let persistenceError = error as? DurableKeyValueStoreError,
              case .unavailable = persistenceError else {
            return XCTFail("Unavailable recovery state must stop before publication: \(String(describing: error))")
        }
        XCTAssertThrowsError(try synchronizer.configuredZoneIsTerminal(zoneID))
        store.synchronizesDurably = true
        XCTAssertFalse(try synchronizer.configuredZoneIsTerminal(zoneID))
        XCTAssertTrue(store.propertyListEntries.keys.allSatisfy {
            !$0.contains("ChangeFeedMigration.v3")
        })
    }

    @BigSyncBackgroundActor
    func testEncryptedResetRecordMutationFailuresResumeAndReuploadDurableJournal()
    async throws {
        for failureKind in ["top-level", "partial"] {
            let fixture = try await makeJournaledZoneFixture(
                id: "mutation-reset-\(failureKind)"
            )
            let database = FakeCloudKitDatabase()
            database.completesEmptyZoneChangeOperation = true
            let reset = CKError(
                .zoneNotFound,
                userInfo: [CKErrorUserDidResetEncryptedDataKey: true]
            )
            let recordID = CKRecord.ID(
                recordName: fixture.recordName,
                zoneID: fixture.adapter.recordZoneID
            )
            if failureKind == "top-level" {
                database.recordMutationTopLevelErrorOnce = reset
            } else {
                database.partialSaveErrorsOnceByRecordID[recordID] = reset as NSError
            }
            let synchronizer = makeSynchronizer(database: database)
            synchronizer.addModelAdapter(fixture.adapter)

            let result = try await synchronizer.synchronize()

            XCTAssertNotNil(result.receipt, failureKind)
            XCTAssertGreaterThanOrEqual(
                database.modifyRecordsOperationCount,
                2,
                failureKind
            )
            XCTAssertEqual(
                database.record(for: recordID)?["tags"] as? [String],
                ["local"],
                failureKind
            )
            await fixture.targetRealm.asyncRefresh()
            XCTAssertNil(
                fixture.targetRealm.object(
                    ofType: BigSyncPendingMutation.self,
                    forPrimaryKey: fixture.recordName
                ),
                failureKind
            )
            XCTAssertFalse(
                try synchronizer.configuredZoneIsTerminal(
                    fixture.adapter.recordZoneID
                ),
                failureKind
            )
        }
    }

    @BigSyncBackgroundActor
    func testEncryptedResetZoneFetchFailureResumesAndReuploadsDurableJournal()
    async throws {
        let fixture = try await makeJournaledZoneFixture(
            id: "zone-fetch-encrypted-reset"
        )
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        // The reset signal is one-shot. On the recovery attempt CloudKit may
        // report only an ordinary missing zone; the fenced encrypted reset is
        // what authorizes creating it again.
        database.zoneExists = false
        database.nextRecordZoneChangesError = CKError(
            .zoneNotFound,
            userInfo: [CKErrorUserDidResetEncryptedDataKey: true]
        )
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(fixture.adapter)

        let result = try await synchronizer.synchronize()

        XCTAssertNotNil(result.receipt)
        XCTAssertGreaterThanOrEqual(database.recordZoneChangeFetchCount, 1)
        XCTAssertGreaterThanOrEqual(database.modifyRecordsOperationCount, 1)
        XCTAssertFalse(
            try synchronizer.configuredZoneIsTerminal(
                fixture.adapter.recordZoneID
            )
        )
        XCTAssertNil(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: fixture.recordName
            )
        )
    }

    @BigSyncBackgroundActor
    func testEncryptedTerminalWithPersistedEnvelopeResumesAfterReopen()
    async throws {
        let fixture = try await makeJournaledZoneFixture(
            id: "encrypted-terminal-reopen"
        )
        let store = DictionaryKeyValueStore()
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let identifier = "encrypted-terminal-reopen-\(UUID().uuidString)"
        let first = makeSynchronizer(
            database: database,
            keyValueStore: store,
            identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID
        )
        first.addModelAdapter(fixture.adapter)
        let accountScope = CloudKitSynchronizer.accountScopeIdentifier(
            for: database.accountIdentifier
        )
        let context = CloudKitSynchronizer.RunContext(
            attemptID: UUID(),
            runID: UUID(),
            accountIdentifier: database.accountIdentifier,
            accountScopeIdentifier: accountScope
        )

        // This is the process-death prefix that used to wedge: recovery
        // intent is durable first, then the terminal marker is observed.
        try first.requestChangeFeedRecovery(
            context: context,
            mode: .encryptedDataReset
        )
        try first.markConfiguredZoneTerminal(
            fixture.adapter.recordZoneID,
            kind: .encryptedDataReset,
            accountScopeIdentifier: accountScope
        )
        let envelopes = store.propertyListEntries.filter {
            $0.key.contains("ChangeFeedMigration.v3")
        }
        XCTAssertEqual(envelopes.count, 1)
        let envelope = try XCTUnwrap(envelopes.values.first)
        XCTAssertEqual(envelope["mode"] as? String, "encryptedDataReset")
        XCTAssertEqual(envelope["phase"] as? String, "requested")
        XCTAssertNotNil(envelope["epoch"])

        // A fresh synchronizer instance models process relaunch. The envelope
        // authorizes the terminal fence, rebuilds tracking from the durable
        // journal, and completes the re-upload rather than throwing terminal.
        let reopened = makeSynchronizer(
            database: database,
            keyValueStore: store,
            identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID
        )
        reopened.addModelAdapter(fixture.adapter)
        let result = try await reopened.synchronize()

        XCTAssertNotNil(result.receipt)
        XCTAssertFalse(
            try reopened.configuredZoneIsTerminal(fixture.adapter.recordZoneID)
        )
        XCTAssertTrue(
            try reopened.configuredZoneIsEstablished(fixture.adapter.recordZoneID)
        )
        XCTAssertNil(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: fixture.recordName
            )
        )

        let savesBeforeLoss = database.savedZoneCount
        database.zoneExists = false
        database.recordMutationTopLevelErrorOnce = CKError(.zoneNotFound)
        let configuration = fixture.targetRealm.configuration
        try await Task { @RealmBackgroundActor in
            try await RealmBackgroundActor.shared.write(configuration: configuration) { writer in
                let object = BigSyncTrackedObject(
                    id: "replacement-zone-local-edit",
                    createdAt: Date(), modifiedAt: Date(), explicitlyModifiedAt: nil
                )
                writer.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }.value
        do {
            _ = try await reopened.synchronize()
            XCTFail("Loss of the established replacement zone must stop upload")
        } catch let error as ChangeFeedMigrationError {
            XCTAssertEqual(error.deletionKind, .unknown)
        }
        XCTAssertEqual(database.savedZoneCount, savesBeforeLoss)
    }

    @BigSyncBackgroundActor
    func testOrphanEncryptedTerminalRepairsRecoveryEnvelopeAfterReopen()
    async throws {
        let fixture = try await makeJournaledZoneFixture(
            id: "orphan-encrypted-terminal"
        )
        let store = DictionaryKeyValueStore()
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let identifier = "orphan-terminal-reopen-\(UUID().uuidString)"
        let first = makeSynchronizer(
            database: database,
            keyValueStore: store,
            identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID
        )
        first.addModelAdapter(fixture.adapter)
        let accountScope = CloudKitSynchronizer.accountScopeIdentifier(
            for: database.accountIdentifier
        )

        // Model the historical/crash prefix in which the terminal marker was
        // durable but recovery intent was not. A fresh process must repair the
        // encrypted-reset envelope rather than failing behind the fence.
        try first.markConfiguredZoneTerminal(
            fixture.adapter.recordZoneID,
            kind: .encryptedDataReset,
            accountScopeIdentifier: accountScope
        )
        XCTAssertTrue(store.propertyListEntries.keys.allSatisfy {
            !$0.contains("ChangeFeedMigration.v3")
        })

        let reopened = makeSynchronizer(
            database: database,
            keyValueStore: store,
            identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID
        )
        reopened.addModelAdapter(fixture.adapter)
        let result = try await reopened.synchronize()

        XCTAssertNotNil(result.receipt)
        XCTAssertFalse(
            try reopened.configuredZoneIsTerminal(fixture.adapter.recordZoneID)
        )
        XCTAssertNil(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: fixture.recordName
            )
        )
    }

    @BigSyncBackgroundActor
    func testEncryptedRecoveryEnvelopeResumesFromEveryPersistedPhaseAfterReopen()
    async throws {
        for phase in ["requested", "prepared", "serverBootstrap", "finishing"] {
            let fixture = try await makeJournaledZoneFixture(
                id: "encrypted-phase-reopen-\(phase)"
            )
            let store = DictionaryKeyValueStore()
            let database = FakeCloudKitDatabase()
            database.completesEmptyZoneChangeOperation = true
            let identifier = "encrypted-phase-reopen-\(phase)-\(UUID().uuidString)"
            let first = makeSynchronizer(
                database: database,
                keyValueStore: store,
                identifier: identifier,
                recordZoneID: fixture.adapter.recordZoneID
            )
            first.addModelAdapter(fixture.adapter)
            let accountScope = CloudKitSynchronizer.accountScopeIdentifier(
                for: database.accountIdentifier
            )
            let context = CloudKitSynchronizer.RunContext(
                attemptID: UUID(),
                runID: UUID(),
                accountIdentifier: database.accountIdentifier,
                accountScopeIdentifier: accountScope
            )

            try await activateChangeFeedNamespace(
                fixture.adapter,
                account: accountScope
            )

            try first.requestChangeFeedRecovery(
                context: context,
                mode: .encryptedDataReset
            )
            let entry = try XCTUnwrap(store.propertyListEntries.first(where: {
                $0.key.contains("ChangeFeedMigration.v3")
            }))
            var envelope = entry.value
            let epoch = try XCTUnwrap((envelope["epoch"] as? NSNumber)?.intValue)

            // Make the adapter's durable provenance match the envelope prefix
            // a process could have observed before it died. `finishing` is
            // post-upload, so its adapter has already completed independently.
            switch phase {
            case "prepared":
                try await fixture.adapter.prepareChangeFeedReset(
                    accountScopeIdentifier: accountScope,
                    epoch: epoch,
                    mode: .encryptedDataReset
                )
            case "serverBootstrap":
                try await fixture.adapter.prepareChangeFeedReset(
                    accountScopeIdentifier: accountScope,
                    epoch: epoch,
                    mode: .encryptedDataReset
                )
                try await fixture.adapter.beginChangeFeedServerBootstrap(
                    accountScopeIdentifier: accountScope,
                    epoch: epoch,
                    mode: .encryptedDataReset
                )
            case "finishing":
                try await fixture.adapter.prepareChangeFeedReset(
                    accountScopeIdentifier: accountScope,
                    epoch: epoch,
                    mode: .encryptedDataReset
                )
                try await fixture.adapter.beginChangeFeedServerBootstrap(
                    accountScopeIdentifier: accountScope,
                    epoch: epoch,
                    mode: .encryptedDataReset
                )
                try await fixture.adapter.reconcileAfterChangeFeedServerBootstrap(
                    accountScopeIdentifier: accountScope,
                    epoch: epoch,
                    mode: .encryptedDataReset
                )
                try await fixture.adapter.finishChangeFeedReset(
                    accountScopeIdentifier: accountScope,
                    epoch: epoch,
                    mode: .encryptedDataReset
                )
            default:
                break
            }
            envelope["phase"] = phase
            store.set(value: envelope, forKey: entry.key)
            try first.markConfiguredZoneTerminal(
                fixture.adapter.recordZoneID,
                kind: .encryptedDataReset,
                accountScopeIdentifier: accountScope
            )

            let reopened = makeSynchronizer(
                database: database,
                keyValueStore: store,
                identifier: identifier,
                recordZoneID: fixture.adapter.recordZoneID
            )
            reopened.addModelAdapter(fixture.adapter)
            let result = try await reopened.synchronize()

            XCTAssertNotNil(result.receipt, phase)
            XCTAssertFalse(
                try reopened.configuredZoneIsTerminal(fixture.adapter.recordZoneID),
                phase
            )
            XCTAssertTrue(
                try reopened.configuredZoneIsEstablished(fixture.adapter.recordZoneID),
                phase
            )
            let finalEnvelope = try XCTUnwrap(store.object(forKey: entry.key) as? [String: Any])
            XCTAssertEqual(finalEnvelope["phase"] as? String, "completed", phase)
        }
    }

    @BigSyncBackgroundActor
    func testRepeatedEncryptedResetAfterCompletionUsesFreshEpoch()
    async throws {
        let diagnosticPrefix = "MR-UNDO-NATIVE fresh-epoch"
        print("\(diagnosticPrefix) body-entered")
        defer { print("\(diagnosticPrefix) body-exited") }
        print("\(diagnosticPrefix) journaled-fixture-open-started")
        let fixture = try await makeJournaledZoneFixture(id: "encrypted-fresh-epoch")
        let store = DictionaryKeyValueStore()
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let synchronizer = makeSynchronizer(database: database, keyValueStore: store, progressHandler: {
            print("\(diagnosticPrefix) progress \($0)")
        })
        synchronizer.addModelAdapter(fixture.adapter)
        let accountScope = CloudKitSynchronizer.accountScopeIdentifier(
            for: database.accountIdentifier
        )

        for resetIndex in 1...2 {
            // An encrypted-data reset removes the server zone. Keep the fake
            // server faithful to that contract so each recovery validates a
            // true empty-zone rebuild rather than conflicting with an
            // impossible record retained across the reset.
            database.removeAllRecords()
            let context = CloudKitSynchronizer.RunContext(
                attemptID: UUID(),
                runID: UUID(),
                accountIdentifier: database.accountIdentifier,
                accountScopeIdentifier: accountScope
            )
            try synchronizer.requestChangeFeedRecovery(
                context: context,
                mode: .encryptedDataReset
            )
            try synchronizer.markConfiguredZoneTerminal(
                fixture.adapter.recordZoneID,
                kind: .encryptedDataReset,
                accountScopeIdentifier: accountScope
            )
            print("\(diagnosticPrefix) synchronization-request-started")
            let result = try await synchronizer.synchronize()
            XCTAssertNotNil(result.receipt, "reset \(resetIndex)")
            XCTAssertFalse(
                try synchronizer.configuredZoneIsTerminal(fixture.adapter.recordZoneID),
                "reset \(resetIndex)"
            )
        }

        let envelope = try XCTUnwrap(store.propertyListEntries.first(where: {
            $0.key.contains("ChangeFeedMigration.v3")
        })?.value)
        XCTAssertEqual(envelope["phase"] as? String, "completed")
        XCTAssertEqual(
            (envelope["epoch"] as? NSNumber)?.intValue,
            3_000_000_002
        )
    }

    @BigSyncBackgroundActor
    func testServerReconciliationReopensFromPersistedReconciledPhaseWithoutResurrection()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let store = DictionaryKeyValueStore()
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let identifier = "reconciled-reopen-\(UUID().uuidString)"
        let object = BigSyncTrackedObject(
            id: "previous-server-object",
            createdAt: Date(), modifiedAt: Date(), explicitlyModifiedAt: nil
        )
        let recordName = BigSyncTrackedObject.className() + "." + object.id
        try await fixture.targetRealm.asyncWrite { fixture.targetRealm.add(object) }
        try await fixture.persistenceRealm.asyncWrite {
            fixture.persistenceRealm.add(SyncedEntity(
                entityType: BigSyncTrackedObject.className(),
                identifier: recordName,
                state: SyncedEntityState.synced.rawValue
            ))
        }
        let first = makeSynchronizer(
            database: database, keyValueStore: store, identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID
        )
        let scope = CloudKitSynchronizer.accountScopeIdentifier(for: database.accountIdentifier)
        let context = CloudKitSynchronizer.RunContext(
            attemptID: UUID(), runID: UUID(),
            accountIdentifier: database.accountIdentifier,
            accountScopeIdentifier: scope
        )
        try first.requestChangeFeedRecovery(context: context)
        let entry = try XCTUnwrap(store.propertyListEntries.first(where: {
            $0.key.contains("ChangeFeedMigration.v3")
        }))
        let epoch = try XCTUnwrap((entry.value["epoch"] as? NSNumber)?.intValue)
        try await activateChangeFeedNamespace(
            fixture.adapter,
            account: scope
        )
        try await fixture.adapter.prepareChangeFeedReset(
            accountScopeIdentifier: scope, epoch: epoch, mode: .serverReconciliation
        )
        try await fixture.adapter.beginChangeFeedServerBootstrap(
            accountScopeIdentifier: scope, epoch: epoch, mode: .serverReconciliation
        )
        try await fixture.adapter.reconcileAfterChangeFeedServerBootstrap(
            accountScopeIdentifier: scope, epoch: epoch, mode: .serverReconciliation
        )
        var reconciledEnvelope = entry.value
        reconciledEnvelope["phase"] = "reconciled"
        store.set(value: reconciledEnvelope, forKey: entry.key)

        let reopened = makeSynchronizer(
            database: database, keyValueStore: store, identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID
        )
        reopened.addModelAdapter(fixture.adapter)
        let result = try await reopened.synchronize()

        XCTAssertNotNil(result.receipt)
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
        XCTAssertNotNil(fixture.targetRealm.object(
            ofType: BigSyncTrackedObject.self, forPrimaryKey: object.id
        ))
        XCTAssertNil(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self, forPrimaryKey: recordName
        ))
    }

    @BigSyncBackgroundActor
    func testRestoreRecoveryRequestSurvivesReopenBeforeCompletion() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let store = DictionaryKeyValueStore()
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let identifier = "restore-request-reopen-\(UUID().uuidString)"
        let installedBase = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let restoredBase = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let object = BigSyncTrackedObject(
            id: "restore-stale-server-object",
            createdAt: Date(), modifiedAt: Date(), explicitlyModifiedAt: nil
        )
        let recordName = BigSyncTrackedObject.className() + "." + object.id
        try await fixture.targetRealm.asyncWrite { fixture.targetRealm.add(object) }
        try await fixture.persistenceRealm.asyncWrite {
            fixture.persistenceRealm.add(SyncedEntity(
                entityType: BigSyncTrackedObject.className(), identifier: recordName,
                state: SyncedEntityState.synced.rawValue
            ))
        }
        let installed = makeSynchronizer(
            database: database, keyValueStore: store, identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID, backupDetectionBaseURL: installedBase
        )
        let installedSentinel = BackupDetection.defaultSentinelURL(
            namespace: installed.durableStateNamespace, sharedBaseURL: installedBase
        )
        let restoredSentinel = BackupDetection.defaultSentinelURL(
            namespace: installed.durableStateNamespace, sharedBaseURL: restoredBase
        )
        let marker = BackupDetection.markerURL(sentinelURL: restoredSentinel)
        try FileManager.default.createDirectory(
            at: marker.deletingLastPathComponent(), withIntermediateDirectories: true
        )
        try FileManager.default.copyItem(
            at: BackupDetection.markerURL(sentinelURL: installedSentinel), to: marker
        )
        let first = makeSynchronizer(
            database: database, keyValueStore: store, identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID, backupDetectionBaseURL: restoredBase
        )
        let scope = CloudKitSynchronizer.accountScopeIdentifier(for: database.accountIdentifier)
        try first.requestChangeFeedRecovery(context: .init(
            attemptID: UUID(), runID: UUID(), accountIdentifier: database.accountIdentifier,
            accountScopeIdentifier: scope
        ))
        XCTAssertTrue(BackupDetection.restoreResetIsRequired(
            namespace: first.durableStateNamespace, sharedSentinelBaseURL: restoredBase
        ))

        let reopened = makeSynchronizer(
            database: database, keyValueStore: store, identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID, backupDetectionBaseURL: restoredBase
        )
        reopened.addModelAdapter(fixture.adapter)
        let result = try await reopened.synchronize()

        XCTAssertNotNil(result.receipt)
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
        XCTAssertNil(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self, forPrimaryKey: recordName
        ))
        XCTAssertFalse(BackupDetection.restoreResetIsRequired(
            namespace: reopened.durableStateNamespace, sharedSentinelBaseURL: restoredBase
        ))
    }

    @BigSyncBackgroundActor
    func testAccountReplacementRecoveryRequestSurvivesReopenBeforeAccountPublication()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let store = DictionaryKeyValueStore()
        let database = FakeCloudKitDatabase()
        database.accountIdentifier = "account-b"
        database.completesEmptyZoneChangeOperation = true
        let identifier = "account-request-reopen-\(UUID().uuidString)"
        let object = BigSyncTrackedObject(
            id: "account-a-stale-server-object",
            createdAt: Date(), modifiedAt: Date(), explicitlyModifiedAt: nil
        )
        let recordName = BigSyncTrackedObject.className() + "." + object.id
        try await fixture.targetRealm.asyncWrite { fixture.targetRealm.add(object) }
        try await fixture.persistenceRealm.asyncWrite {
            fixture.persistenceRealm.add(SyncedEntity(
                entityType: BigSyncTrackedObject.className(), identifier: recordName,
                state: SyncedEntityState.synced.rawValue
            ))
        }
        let first = makeSynchronizer(
            database: database, keyValueStore: store, identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID,
            accountIdentifierProvider: { database.accountIdentifier }
        )
        store.set(value: "account-a", forKey: first.durableStateKey("CloudKitAccountIdentifier"))
        let scope = CloudKitSynchronizer.accountScopeIdentifier(for: "account-b")
        try first.requestChangeFeedRecovery(context: .init(
            attemptID: UUID(), runID: UUID(), accountIdentifier: "account-b",
            accountScopeIdentifier: scope
        ))

        let reopened = makeSynchronizer(
            database: database, keyValueStore: store, identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID,
            accountIdentifierProvider: { database.accountIdentifier }
        )
        reopened.addModelAdapter(fixture.adapter)
        let result = try await reopened.synchronize()

        XCTAssertNotNil(result.receipt)
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
        XCTAssertEqual(
            store.object(forKey: reopened.durableStateKey("CloudKitAccountIdentifier")) as? String,
            "account-b"
        )
        XCTAssertNil(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self, forPrimaryKey: recordName
        ))
    }

    @BigSyncBackgroundActor
    func testMixedDeletePartialFailureAcknowledgesOnlySuccessfulGeneration()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let first = BigSyncTrackedObject(
            id: "delete-partial-success", createdAt: Date(),
            modifiedAt: Date(), explicitlyModifiedAt: Date()
        )
        let second = BigSyncTrackedObject(
            id: "delete-partial-unresolved", createdAt: Date(),
            modifiedAt: Date(), explicitlyModifiedAt: Date()
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(first)
            fixture.targetRealm.add(second)
        }
        try await fixture.adapter._test_enqueueCreatedAndModifiedAndProcess(
            in: fixture.targetRealm
        )
        let initial = try await fixture.adapter.preparedRecordsToUpload(
            limit: 10, restrictedToEntityType: nil
        )
        let initialGenerations = Dictionary(uniqueKeysWithValues: initial.compactMap { prepared in
            prepared.generation.map { generation in
                (prepared.record.recordID.recordName, generation)
            }
        })
        try await fixture.adapter.didUpload(
            savedRecords: initial.map(\.record), matchingGenerations: initialGenerations
        )
        try await fixture.targetRealm.asyncWrite {
            first.isDeleted = true
            first.refreshChangeMetadata(explicitlyModified: true)
            second.isDeleted = true
            second.refreshChangeMetadata(explicitlyModified: true)
        }
        _ = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )
        let successfulName = BigSyncTrackedObject.className() + "." + first.id
        let unresolvedName = BigSyncTrackedObject.className() + "." + second.id
        let unresolvedGeneration = try XCTUnwrap(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self, forPrimaryKey: unresolvedName
            )?.pendingGeneration
        )
        let database = FakeCloudKitDatabase()
        let unresolvedID = CKRecord.ID(
            recordName: unresolvedName, zoneID: fixture.adapter.recordZoneID
        )
        database.partialDeleteErrorsByRecordID[unresolvedID] = CKError(.networkFailure) as NSError
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(fixture.adapter)

        do {
            try await synchronizer.synchronizeAdapter(fixture.adapter)
            XCTFail("Expected unresolved per-record delete failure")
        } catch let error as CKError {
            XCTAssertEqual(error.code, .partialFailure)
        }

        let successful = try XCTUnwrap(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self, forPrimaryKey: successfulName
        ))
        XCTAssertEqual(successful.entityState, .deletedRemotely)
        XCTAssertNil(successful.pendingGeneration)
        XCTAssertNil(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: successfulName
        ))
        let unresolved = try XCTUnwrap(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self, forPrimaryKey: unresolvedName
        ))
        XCTAssertEqual(unresolved.entityState, .deletedLocally)
        XCTAssertEqual(unresolved.pendingGeneration, unresolvedGeneration)
        XCTAssertNotNil(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: unresolvedName
        ))
    }

    @BigSyncBackgroundActor
    func testPreparedSameTransactionWritesKeepIndependentJournalGenerations()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let first = BigSyncTrackedObject(
            id: "prepared-first", createdAt: Date(),
            modifiedAt: Date(), explicitlyModifiedAt: nil
        )
        let second = BigSyncTrackedObject(
            id: "prepared-second", createdAt: Date(),
            modifiedAt: Date(), explicitlyModifiedAt: nil
        )
        let timestamp = Date(timeIntervalSinceReferenceDate: 5_000)
        try await fixture.targetRealm.asyncWrite {
            let expired = BigSyncMutationTracking.withPreparedWrite(
                of: BigSyncTrackedObject.self, in: fixture.targetRealm
            ) { prepared in
                fixture.targetRealm.add([first, second])
                first.refreshChangeMetadata(
                    explicitlyModified: true, at: timestamp,
                    preparedWrite: prepared
                )
                second.refreshChangeMetadata(
                    explicitlyModified: true, at: timestamp,
                    preparedWrite: prepared
                )
                return prepared
            }
            XCTAssertFalse(expired.lifetime.isActive)
        }
        let firstName = BigSyncTrackedObject.className() + "." + first.id
        let secondName = BigSyncTrackedObject.className() + "." + second.id
        let firstGeneration = try XCTUnwrap(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: firstName
        )?.generation)
        let secondGeneration = try XCTUnwrap(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: secondName
        )?.generation)
        XCTAssertNotEqual(firstGeneration, secondGeneration)
        XCTAssertEqual(first.explicitlyModifiedAt, timestamp)
        XCTAssertEqual(second.explicitlyModifiedAt, timestamp)

        try await fixture.targetRealm.asyncWrite {
            BigSyncMutationTracking.withPreparedWrite(
                of: BigSyncTrackedObject.self, in: fixture.targetRealm
            ) { prepared in
                first.ordinaryScalarInteger = 1
                first.refreshChangeMetadata(
                    explicitlyModified: true,
                    at: timestamp.addingTimeInterval(1),
                    preparedWrite: prepared
                )
            }
        }
        XCTAssertNotEqual(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: firstName
        )?.generation, firstGeneration)
        XCTAssertEqual(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: secondName
        )?.generation, secondGeneration)
    }
}


extension BigSyncKitTests {
    @BigSyncBackgroundActor
    private func assertSemanticQuarantinePreservesSiblingFailure(
        _ code: CKError.Code?, retryAfter: TimeInterval? = nil
    ) async throws {
        let database = FakeCloudKitDatabase()
        let zone = CKRecordZone.ID(zoneName: "mixed-semantic-errors")
        let conflict = makeRecord(type: "Bookmark", id: "quarantined", zoneID: zone)
        let sibling = makeRecord(type: "Bookmark", id: "failed", zoneID: zone)
        let success = makeRecord(type: "Bookmark", id: "saved", zoneID: zone)
        let server = makeRecord(type: "Bookmark", id: "quarantined", zoneID: zone)
        database.partialSaveErrorsByRecordID[conflict.recordID] = CKError(
            .serverRecordChanged,
            userInfo: [CKRecordChangedErrorServerRecordKey: server]
        ) as NSError
        var batch = [conflict, success]
        if let code {
            var info: [String: Any] = [:]
            if let retryAfter { info[CKErrorRetryAfterKey] = retryAfter }
            database.partialSaveErrorsByRecordID[sibling.recordID] =
                CKError(code, userInfo: info) as NSError
            batch.append(sibling)
        }
        let adapter = FakeModelAdapter(
            zoneID: zone, priorities: [], uploadedByEntity: ["Bookmark": batch]
        )
        adapter.quarantinedRecordNames.insert(conflict.recordID.recordName)
        adapter.repeatsPreparedUploads = true
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(adapter)
        do {
            try await synchronizer.synchronizeAdapter(adapter)
            XCTFail("A semantic quarantine is not a successful rebase")
        } catch {
            if let code {
                guard let cloudError = error as? CKError, cloudError.code == .partialFailure,
                      let failures = cloudError.userInfo[CKPartialErrorsByItemIDKey]
                        as? [CKRecord.ID: NSError] else {
                    return XCTFail("Quarantine hid the sibling CloudKit failure: \(error)")
                }
                XCTAssertEqual((failures[sibling.recordID] as? CKError)?.code, code)
                XCTAssertNotNil(failures[conflict.recordID])
                XCTAssertNil(failures[success.recordID])
                let constraints = CloudKitRetryConstraints(error)
                XCTAssertEqual(constraints.serverMinimum, retryAfter)
                XCTAssertEqual(constraints.blocksAccountOperations,
                    code == .notAuthenticated || code == .accountTemporarilyUnavailable)
                XCTAssertFalse(constraints.containsOnlySizeLimitFailures,
                               "A quarantine is not a reducible size failure")
                XCTAssertFalse(synchronizer.shouldRetryUpload(for: error as NSError))
            } else {
                XCTAssertEqual((error as? BigSyncSemanticUploadConflictError)?.recordNames,
                               [conflict.recordID.recordName])
            }
        }
        XCTAssertEqual(database.modifyRecordsOperationCount, 1,
                       "Neither a quarantine nor an account/backoff stop permits immediate retries")
        XCTAssertTrue(adapter.events.contains("didUpload:Bookmark.saved"))
        XCTAssertFalse(adapter.events.contains("didUpload:Bookmark.quarantined"))
        XCTAssertFalse(adapter.events.contains("didUpload:Bookmark.failed"))
    }

    @BigSyncBackgroundActor
    func testSemanticQuarantinePreservesNotAuthenticatedSibling() async throws {
        try await assertSemanticQuarantinePreservesSiblingFailure(.notAuthenticated)
    }

    @BigSyncBackgroundActor
    func testSemanticQuarantinePreservesTemporaryAccountFailureSibling() async throws {
        try await assertSemanticQuarantinePreservesSiblingFailure(.accountTemporarilyUnavailable)
    }

    @BigSyncBackgroundActor
    func testSemanticQuarantinePreservesRateLimitAndRetryDeadline() async throws {
        try await assertSemanticQuarantinePreservesSiblingFailure(.requestRateLimited, retryAfter: 91)
    }

    @BigSyncBackgroundActor
    func testSemanticQuarantinePreservesNetworkFailureSibling() async throws {
        try await assertSemanticQuarantinePreservesSiblingFailure(.networkFailure)
    }

    @BigSyncBackgroundActor
    func testSemanticQuarantineDoesNotBecomeASizeRetry() async throws {
        try await assertSemanticQuarantinePreservesSiblingFailure(.limitExceeded)
    }

    @BigSyncBackgroundActor
    func testSemanticQuarantineAloneStopsAfterAcknowledgingSuccessfulSibling() async throws {
        try await assertSemanticQuarantinePreservesSiblingFailure(nil)
    }
}

/// One XCTest case owns all adapter incarnations for its unique target Realms.
/// Registration precedes fallible setup, so a partially opened fixture is also
/// cleaned up. Weak adapter handles preserve the fixture's ordinary lifetimes.
@BigSyncBackgroundActor
final class RealmAdapterFixtureOwner {
    private final class AdapterHandle {
        weak var adapter: RealmSwiftAdapter?

        init(_ adapter: RealmSwiftAdapter) {
            self.adapter = adapter
        }
    }

    private var adapters: [AdapterHandle] = []
    private var targetConfigurations: [Realm.Configuration] = []
    private var directories: [URL] = []

    init(testCase: XCTestCase) {
        testCase.addTeardownBlock { [self] in
            await dispose()
        }
    }

    func own(_ adapter: RealmSwiftAdapter) {
        adapters.append(AdapterHandle(adapter))
        targetConfigurations.append(contentsOf: adapter.targetRealmConfigurations)
    }

    func ownDirectory(_ directory: URL) {
        directories.append(directory)
    }

    func dispose() async {
        print("MR-UNDO-NATIVE fixture-disposal-started")
        defer { print("MR-UNDO-NATIVE fixture-disposal-finished") }
        // A restarted fixture can have several adapters for the same target.
        // Stop every surviving owner before evicting even the first writer.
        let liveAdapters = adapters.compactMap(\.adapter)
        for adapter in liveAdapters {
            adapter.cancelSynchronization()
        }
        for adapter in liveAdapters {
            print("MR-UNDO-NATIVE fixture-disposal-cancellation-join-started")
            await adapter.waitForCancellation()
            print("MR-UNDO-NATIVE fixture-disposal-cancellation-join-finished")
            adapter.invalidateTokens()
            // The provider owns the uncached tracking Realm, target readers,
            // and references to the cached target writers.
            adapter.realmProvider = nil
        }
        adapters.removeAll()

        var releasedAllWriters = true
        for configuration in targetConfigurations {
            print("MR-UNDO-NATIVE fixture-disposal-writer-eviction-started")
            let released = await Task { @RealmBackgroundActor in
                await RealmBackgroundActor.shared.releaseOwnedBigSyncFixture(configuration)
            }.value
            print("MR-UNDO-NATIVE fixture-disposal-writer-eviction-finished")
            releasedAllWriters = releasedAllWriters && released
        }
        // The eviction assertion reports an unjoined writer. Preserve both
        // its files and configuration so a repeated disposal checks it again.
        guard releasedAllWriters else { return }
        targetConfigurations.removeAll()
        // Never remove an open fixture's files ahead of its awaited cleanup.
        for directory in directories.reversed() {
            try? FileManager.default.removeItem(at: directory)
        }
        directories.removeAll()
    }
}

private extension RealmBackgroundActor {
    @discardableResult
    func releaseOwnedBigSyncFixture(_ configuration: Realm.Configuration) -> Bool {
        // The fixture may already have moved its file. Match its unique
        // configuration rather than recomputing the file-resource key.
        var releasedAllWriters = true
        let keys = cachedRealms.compactMap { key, realm -> String? in
            let current = realm.configuration
            let matches = configuration.inMemoryIdentifier.map {
                current.inMemoryIdentifier == $0
            } ?? (current.inMemoryIdentifier == nil
                && current.fileURL?.standardizedFileURL == configuration.fileURL?.standardizedFileURL)
            guard matches else { return nil }
            XCTAssertFalse(realm.isInWriteTransaction, "Fixture teardown must join its writer first")
            if realm.isInWriteTransaction {
                releasedAllWriters = false
                return nil
            }
            return key
        }
        for key in keys { cachedRealms.removeValue(forKey: key) }
        return releasedAllWriters
    }
}

#if DEBUG
final class BigSyncDebugDiagnosticsStoreTests: XCTestCase {
    func testAppendPersistsSynchronouslyWithinBoundedCurrentAndPreviousLogs() throws {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        defer { try? FileManager.default.removeItem(at: directory) }
        let url = directory.appendingPathComponent("sync.log")
        let correlationID = UUID()

        let previousSession = BigSyncDebugDiagnosticsStore(fileURL: url, maximumBytes: 512)
        previousSession.append(
            event: .uploadAckChunkRequested,
            correlationID: correlationID,
            count: 500,
            elapsedMilliseconds: nil
        )
        XCTAssertTrue(try String(contentsOf: url, encoding: .utf8).contains("event=uploadAckChunkRequested"))

        let currentSession = BigSyncDebugDiagnosticsStore(
            fileURL: url,
            maximumBytes: 512,
            retainPreviousSession: true
        )
        currentSession.append(
            event: .appForeground,
            correlationID: UUID(),
            count: nil,
            elapsedMilliseconds: nil
        )
        let export = currentSession.snapshot()
        XCTAssertTrue(export.contains("event=uploadAckChunkRequested"))
        XCTAssertTrue(export.contains("event=appForeground"))
        for count in 0..<100 {
            currentSession.append(
                event: .uploadAckChunkSettled,
                correlationID: correlationID,
                count: count,
                elapsedMilliseconds: 1
            )
        }
        XCTAssertTrue(try String(contentsOf: url, encoding: .utf8).contains("count=99"))
        XCTAssertTrue(try String(contentsOf: url.appendingPathExtension("previous"), encoding: .utf8).contains("event=uploadAckChunkRequested"))
        XCTAssertLessThanOrEqual(try Data(contentsOf: url).count, 512)
        XCTAssertLessThanOrEqual(try Data(contentsOf: url.appendingPathExtension("previous")).count, 512)
    }
}
#endif
