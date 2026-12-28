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
func isAccountReplacementFailure(_ error: Error) -> Bool {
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
final class RelationshipColumnObservation: NSObject {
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

final class DictionaryKeyValueStore: NSObject, KeyValueStore {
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

struct RealmAdapterFixtureCleanup {
    let configuration: Realm.Configuration
    let dispose: @Sendable () async -> Void
}

enum TestSynchronizationError: Error {
    case initialSetupFailed
    case backupDetectionFailed
    case accountScopeInvalidationFailed
    case terminalForwardingFailed
    case importedPersistenceCacheFailed
    case subscriptionMutationFailed
}

@BigSyncBackgroundActor
final class TerminalCallbackObservation: NSObject {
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
final class ProcessKillCompletionDelegate:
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

struct FakeZoneChangePage {
    let zoneID: CKRecordZone.ID
    let records: [CKRecord]
    let deletedRecordIDs: [CKRecord.ID]
    let moreComing: Bool
}

struct FakeDatabaseChangePage {
    let changedZoneIDs: [CKRecordZone.ID]
    let deletions: [CloudKitZoneDeletion]
    let moreComing: Bool
}

final class FakeCloudKitDatabase: NSObject, CloudKitDatabaseAdapter, @unchecked Sendable {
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

final class FakeModelAdapterDelegate: ModelAdapterDelegate {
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

actor AsyncGate {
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

actor AccountIdentifierSequence {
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

actor GatedAccountIdentifierSequence {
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

final class FakeModelAdapter:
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
final class BigSyncTrackedObject: Object, ChangeMetadataRecordable,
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
final class BigSyncTypedLinkFixture: Object {
    override class func shouldIncludeInDefaultSchema() -> Bool { false }
    @Persisted(primaryKey: true) var id = "parent"
    @Persisted var child: BigSyncIntegerKeyedObject?
    @Persisted var children: List<BigSyncIntegerKeyedObject>
}

@objc(BigSyncIntegerKeyedObject)
final class BigSyncIntegerKeyedObject: Object,
    ChangeMetadataRecordable {
    @Persisted(primaryKey: true) var id = 0
    @Persisted var createdAt = Date()
    @Persisted var modifiedAt = Date()
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false
}

enum TestInboundSemanticFailure: Error,
    BigSyncInboundSemanticValidationFailure {
    case rejected

    var bigSyncValidationCode: String { "test-semantic-rejection" }
}

@objc(BigSyncSemanticallyValidatedObject)
final class BigSyncSemanticallyValidatedObject: Object,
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
final class BigSyncSecondSemanticallyValidatedObject: Object,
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
final class BigSyncRelationshipChild: Object, ChangeMetadataRecordable,
SoftDeletable {
    @Persisted(primaryKey: true) var id = ""
    @Persisted var createdAt = Date()
    @Persisted var modifiedAt = Date()
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false
}

@objc(BigSyncRelationshipParent)
final class BigSyncRelationshipParent: Object, ChangeMetadataRecordable,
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

actor SynchronizationResultRecorder {
    private var result: CloudKitSynchronizer.SynchronizationResult?

    func record(_ result: CloudKitSynchronizer.SynchronizationResult) {
        self.result = result
    }

    func value() -> CloudKitSynchronizer.SynchronizationResult? {
        result
    }
}

actor SynchronizationBoundaryEventRecorder {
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

actor RestoreAuthorityBarrierRecorder {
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

final class MutationJournalIdentitySequence: @unchecked Sendable {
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

final class MutableMutationJournalIdentity: @unchecked Sendable {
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

actor ReevaluationCutoffAccountProbe {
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

actor ReevaluationTerminalRecorder {
    private var values = [CloudKitSynchronizer.SynchronizationResult]()
    func append(_ value: CloudKitSynchronizer.SynchronizationResult) { values.append(value) }
    func results() -> [CloudKitSynchronizer.SynchronizationResult] { values }
}

@BigSyncBackgroundActor
final class ReevaluationProgressRecorder {
    private(set) var checkpoints = [String]()

    func append(_ checkpoint: String) {
        checkpoints.append(checkpoint)
    }

    func contains(_ checkpoint: String) -> Bool {
        checkpoints.contains(checkpoint)
    }
}

actor ReevaluationTerminalPhaseHold {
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

actor ReevaluationHeldCompletion {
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

    @BigSyncBackgroundActor
    lazy var realmFixtureOwner = RealmAdapterFixtureOwner(testCase: self)

    @BigSyncBackgroundActor
    func closureCancellationCase(scopeProvider: Bool,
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
    func reviewContext(_ synchronizer: CloudKitSynchronizer,
                               account: String = "test-account") -> CloudKitSynchronizer.RunContext {
        .init(attemptID: synchronizer.synchronizationAttemptID,
              runID: synchronizer.synchronizationRunID,
              accountIdentifier: account,
              accountScopeIdentifier: CloudKitSynchronizer.accountScopeIdentifier(for: account))
    }

    @BigSyncBackgroundActor
    func reviewLateFailure(operation: String, changesAccountOnly: Bool) async throws {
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
    func reviewJournalBatch(count: Int, deletion: Bool = false) async throws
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
    func assertMalformedRelationshipDoesNotApply(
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

    enum DeferredRelationshipProvisionalTrackingChange: Sendable {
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
    func assertDeferredRelationshipUsesCommittedTracking(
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
    final class RelationshipReentryCapture {
        var callbackCount = 0
        var sawOwningWrite = false
    }

    @BigSyncBackgroundActor
    func assertDeferredRelationshipRejectsSynchronousReentry(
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

    enum DeferredRelationshipOwnerChange: CaseIterable, Equatable, Sendable {
        case unchanged, cancelUnset, account, binding, namespace, provider
    }

    @BigSyncBackgroundActor
    func assertDeferredRelationshipRejectsSuccessorOwner(waitingForTracking: Bool) async throws {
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
    func makeSynchronizer(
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
    func activateChangeFeedNamespace(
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

    func makeRecord(type: String, id: String, zoneID: CKRecordZone.ID) -> CKRecord {
        CKRecord(recordType: type, recordID: CKRecord.ID(recordName: "\(type).\(id)", zoneID: zoneID))
    }

    func makeRelationshipComparisonAdapter() -> RealmSwiftAdapter {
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

    func makeRelationshipParentRecord(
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
    func commitUnacknowledgedInboundDeletion(on adapter: RealmSwiftAdapter) async throws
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
    func makeSeededDisposableRealmAdapterFixture() async throws -> RealmAdapterFixtureCleanup {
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

    func assertFixtureWriterReleased(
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
    func makeRealmAdapterFixture(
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
    func makeJournaledZoneFixture(id: String) async throws -> (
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
