import CloudKit
import Foundation
import Logging
import RealmSwift
import XCTest
@_spi(CloudKitE2E) @testable import BigSyncKit

private actor SyncPhaseGate {
    private var opened = false
    private var waiters = [CheckedContinuation<Void, Never>]()
    func wait() async {
        guard !opened else { return }
        await withCheckedContinuation { waiters.append($0) }
    }
    func hasOpened() -> Bool { opened }
    func open() {
        opened = true
        let captured = waiters
        waiters.removeAll()
        captured.forEach { $0.resume() }
    }
}

@BigSyncBackgroundActor
private final class SyncPhaseProbe {
    let accountGate = SyncPhaseGate()
    var currentAccount = "sync-phase-account"
    var currentAccountStatus: CKAccountStatus = .available
    var uploadsPending = false
    var deletionsPending = false
    var accountEntered: XCTestExpectation?
    var blockAccount = false
    var accountIdentifierCalls = 0
    var accountStatusCalls = 0
    var accountCallsAtTransportFailure: Int?
    var phaseFinished = false
    var terminalBoundaryEntries = 0
    var importCount = 0
    var liveImportCount = 0
    var cleanupCount = 0
    var persistenceCount = 0
    var uploadPreparationCount = 0
    var deletionPreparationCount = 0
    var savedTokens = [RecordZoneChangeCursor?]()
    var recordError: Error?
    var capturedAccountFailures = [BigSyncSynchronizationFailure]()
    var accountSuccessorAttempt: UUID?
    var accountSuccessorTask: Task<Void, Never>?
    var onProgress: (@BigSyncBackgroundActor (String) -> Void)?
    var onPersist: (@BigSyncBackgroundActor () async throws -> Void)?
    var onSave: (@BigSyncBackgroundActor () async throws -> Void)?
    var onReadEstablishedServerEvidence: (@BigSyncBackgroundActor () async -> Bool)?
    func accountIdentifier() async -> String {
        accountIdentifierCalls += 1
        if blockAccount { accountEntered?.fulfill(); await accountGate.wait() }
        return currentAccount
    }
    func accountStatus() -> CKAccountStatus {
        accountStatusCalls += 1
        return currentAccountStatus
    }
    func noteCleanup() { cleanupCount += 1 }
    func noteImport() { importCount += 1 }
    func noteLiveImport() { liveImportCount += 1 }
    func persist() async throws {
        persistenceCount += 1
        try await onPersist?()
    }
    func save(_ token: RecordZoneChangeCursor?) async throws {
        savedTokens.append(token)
        try await onSave?()
    }
}

// No Realm model is added to the process-wide default schema. Adapter state is
// isolated by the existing sync actor; these are controlled transport effects,
// not real CloudKit or Realm-durability acceptance.
private class SyncPhaseAdapter: NSObject, ModelAdapter, @unchecked Sendable {
    let recordZoneID: CKRecordZone.ID
    let priorityEntityTypeNames: [String]
    let probe: SyncPhaseProbe
    weak var modelAdapterDelegate: ModelAdapterDelegate?
    var mergePolicy: MergePolicy = .server
    var pendingStateRead: (@Sendable () -> Bool)?
    var hasChanges: Bool { pendingStateRead?() ?? false }
    init(zoneID: CKRecordZone.ID, probe: SyncPhaseProbe, priorities: [String] = []) {
        recordZoneID = zoneID
        self.probe = probe
        priorityEntityTypeNames = priorities
    }
    func cleanUp() async throws { await probe.noteCleanup() }
    func resetSyncCaches() async throws {}
    func hasChanges(record: CKRecord, object: Object) -> Bool { false }
    func saveChanges(in records: [CKRecord], forceSave: Bool) async throws -> [InboundLiveResult] {
        await probe.noteLiveImport()
        if let error = await probe.recordError { throw error }
        return records.enumerated().map {
            .init(event: .init(ordinal: $0.offset, entityType: $0.element.recordType,
                               recordID: $0.element.recordID), disposition: .applied)
        }
    }
    func deleteRecords(with recordIDs: [CKRecord.ID]) async throws -> [InboundDeletionResult] {
        recordIDs.enumerated().map {
            .init(event: .init(ordinal: $0.offset, entityType: "SyncPhaseFixture",
                               recordID: $0.element), disposition: .appliedTombstone)
        }
    }
    func persistImportedChanges() async throws { try await probe.persist() }
    func didFinishImport() async throws { await probe.noteImport() }
    @BigSyncBackgroundActor
    func preparedRecordsToUpload(limit: Int, restrictedToEntityType: String?) async throws -> [PreparedRecordUpload] {
        probe.uploadPreparationCount += 1
        guard probe.uploadsPending else { return [] }
        return [.init(record: CKRecord(recordType: "SyncPhaseFixture",
            recordID: .init(recordName: "pending", zoneID: recordZoneID)),
            generation: "pending-generation", comparisonBase: nil, requiresAcceptanceCheck: false)]
    }
    @BigSyncBackgroundActor
    func preparedRecordDeletions(limit: Int, restrictedToEntityType: String?) async throws -> [PreparedRecordDeletion] {
        probe.deletionPreparationCount += 1
        guard probe.deletionsPending else { return [] }
        return [.init(recordID: .init(recordName: "pending", zoneID: recordZoneID),
                      generation: "pending-generation")]
    }
    @BigSyncBackgroundActor
    func didUpload(savedRecords: [CKRecord], matchingGenerations: [String: String]) async throws {}
    @BigSyncBackgroundActor
    func didDelete(recordIDs: [CKRecord.ID], matchingGenerations: [String: String]) async throws {}
    @BigSyncBackgroundActor
    func requeueMissingServerRecords(_ ids: [CKRecord.ID], matchingPreparedGenerations: [String: String]) async throws {}
    var serverChangeToken: RecordZoneChangeCursor? {
        get async { RecordZoneChangeCursor(serializedData: Data("existing-zone".utf8)) }
    }
    func saveToken(_ token: RecordZoneChangeCursor?) async throws { try await probe.save(token) }
    func cancelSynchronization() {}
    func unsetCancellation() async throws {}
}

// Only the constrained bootstrap histories opt into the existing reset adapter
// protocol; ordinary phase fixtures retain their original migration behavior.
private final class LossBootstrapAdapter: SyncPhaseAdapter, ChangeFeedResetMigrating, @unchecked Sendable {
    private var bootstrapping = false
    @BigSyncBackgroundActor
    func hasChangeFeedEstablishedServerEvidence() async throws -> Bool {
        await probe.onReadEstablishedServerEvidence?() ?? false
    }
    func prepareChangeFeedReset(accountScopeIdentifier: String, epoch: Int, mode: ChangeFeedResetMode) async throws {}
    func beginChangeFeedServerBootstrap(accountScopeIdentifier: String, epoch: Int, mode: ChangeFeedResetMode) async throws { bootstrapping = true }
    func isChangeFeedServerBootstrapActive() async -> Bool { bootstrapping }
    func changeFeedResetCompletionIsDurable(accountScopeIdentifier: String, epoch: Int, mode: ChangeFeedResetMode) async throws -> Bool { false }
    func reconcileAfterChangeFeedServerBootstrap(accountScopeIdentifier: String, epoch: Int, mode: ChangeFeedResetMode) async throws {}
    func finishChangeFeedReset(accountScopeIdentifier: String, epoch: Int, mode: ChangeFeedResetMode) async throws { bootstrapping = false }
}

private final class SyncPhaseStore: NSObject, DurableKeyValueStore {
    private var values = [String: Any]()
    var rejectedReadKey: String?
    var rejectedWriteKey: String?
    var onDatabaseTokenWrite: (@Sendable () -> Void)?
    var onZoneLifecycleRead: (@Sendable () -> Void)?
    var onZoneLifecycleWrite: (@Sendable () -> Void)?
    private(set) var databaseTokenWrites = 0
    var persistedPropertyLists: [[String: Any]] {
        values.values.compactMap { $0 as? [String: Any] }
    }
    func object(forKey key: String) -> Any? { values[key] }
    func bool(forKey key: String) -> Bool { values[key] as? Bool ?? false }
    func set(value: Any?, forKey key: String) {
        values[key] = value
        if key.contains("ZoneLifecycle.v3."), let callback = onZoneLifecycleWrite {
            onZoneLifecycleWrite = nil
            callback()
        }
        if key.contains("QSDatabaseServerChangeTokenKey") {
            databaseTokenWrites += 1
            let callback = onDatabaseTokenWrite
            onDatabaseTokenWrite = nil
            callback?()
        }
    }
    func set(boolValue: Bool, forKey key: String) { values[key] = boolValue }
    func removeObject(forKey key: String) { values.removeValue(forKey: key) }
    func synchronize() -> Bool { true }
    func prepareForUse() throws {}
    func validateDurability() throws {}
    func durableObject(forKey key: String) throws -> Any? {
        if key == rejectedReadKey { throw DurableKeyValueStoreError.unavailable }
        if key.contains("ZoneLifecycle.v3."), let callback = onZoneLifecycleRead {
            onZoneLifecycleRead = nil
            callback()
        }
        return object(forKey: key)
    }
    func setDurably(value: Any?, forKey key: String) throws {
        if key == rejectedWriteKey { throw DurableKeyValueStoreError.mutationNotDurable }
        set(value: value, forKey: key)
    }
    func removeDurably(forKey key: String) throws { removeObject(forKey: key) }
}
private final class SyncPhaseDatabase: NSObject, CloudKitDatabaseAdapter {
    var databaseScope: CKDatabase.Scope { .private }
}
private actor SyncPhaseTransport: CloudKitChangeFeed, CloudKitSubscriptionStore,
    CloudKitZoneStore, CloudKitRecordStore {
    private(set) var databaseFetchCount = 0
    private(set) var recordMutationCount = 0
    private(set) var zoneSaveCount = 0
    private(set) var zoneFetchCount = 0
    private(set) var zoneDeleteCount = 0
    private var zoneFailure: NSError?
    private var fetchedZoneID: CKRecordZone.ID?
    private var zoneSaveFailure: NSError?
    private var zonePageFailure: NSError?
    private var zonePageModifications: [CKRecord.ID: Result<CKRecord, Error>]?
    private var databaseFailure: NSError?
    private var databasePages = [CloudKitDatabaseChangePage]()
    private var zonePages = [CloudKitRecordZoneChangePage]()
    private(set) var zonePageCount = 0
    private var observeTransportFailure: (@Sendable () async -> Void)?
    func observeFailures(_ callback: @escaping @Sendable () async -> Void) {
        observeTransportFailure = callback
    }
    func failMutation(_ error: NSError) { mutationFailure = error }
    func failDatabase(_ error: NSError) { databaseFailure = error }
    func failZonePage(_ error: NSError) { zonePageFailure = error }
    func returnDatabasePages(_ pages: [CloudKitDatabaseChangePage]) { databasePages = pages }
    func returnZonePages(_ pages: [CloudKitRecordZoneChangePage]) { zonePages = pages }
    func returnZonePageModifications(_ results: [CKRecord.ID: Result<CKRecord, Error>]) {
        zonePageModifications = results
    }
    func failZoneSave(_ error: NSError) { zoneSaveFailure = error }
    private var mutationFailure: NSError?
    private var mutationEntered: XCTestExpectation?
    private var mutationGate: SyncPhaseGate?
    func failZoneFetch(_ error: NSError) { zoneFailure = error }
    func returnZone(_ zoneID: CKRecordZone.ID) { fetchedZoneID = zoneID }
    func holdMutationFailure(_ error: NSError, entered: XCTestExpectation, gate: SyncPhaseGate) {
        mutationFailure = error; mutationEntered = entered; mutationGate = gate
    }
    private var deletions = [CloudKitZoneDeletion]()
    private var heldFailure: NSError?
    private var failureEntered: XCTestExpectation?
    private var failureGate: SyncPhaseGate?
    func holdDatabaseFailure(_ error: NSError, entered: XCTestExpectation,
                             gate: SyncPhaseGate) {
        heldFailure = error
        failureEntered = entered
        failureGate = gate
    }
    func returnDeletion(in zone: CKRecordZone.ID) { deletions = [.init(zoneID: zone, kind: .deleted)] }
    func databaseChanges(since: DatabaseChangeCursor?, resultsLimit: Int?) async throws -> CloudKitDatabaseChangePage {
        databaseFetchCount += 1
        if let databaseFailure { await observeTransportFailure?(); throw databaseFailure }
        if let heldFailure {
            failureEntered?.fulfill()
            await failureGate?.wait()
            throw heldFailure
        }
        if !databasePages.isEmpty { return databasePages.removeFirst() }
        return .init(cursor: .init(serializedData: Data("phase-db".utf8)),
                     changedZoneIDs: [], deletions: deletions, moreComing: false)
    }
    func recordZoneChanges(in: CKRecordZone.ID, since: RecordZoneChangeCursor?, desiredKeys: [CKRecord.FieldKey]?, resultsLimit: Int?) async throws -> CloudKitRecordZoneChangePage {
        zonePageCount += 1
        if let zonePageFailure { await observeTransportFailure?(); throw zonePageFailure }
        if !zonePages.isEmpty { return zonePages.removeFirst() }
        if let zonePageModifications {
            return try CloudKitRecordZoneChangePage(
                modificationResultsByID: zonePageModifications,
                changeToken: nil,
                deletedRecordIDs: [],
                moreComing: false,
                recordForModification: { $0 }
            )
        }
        XCTFail("No phase-ownership test should request a zone page")
        throw NSError(domain: "UnexpectedPhaseTransport", code: 1)
    }
    func subscription(withID: CKSubscription.ID) async throws -> CKSubscription? { nil }
    func save(subscription: CKSubscription) async throws -> CKSubscription { subscription }
    func deleteSubscription(withID: CKSubscription.ID) async throws {}
    func recordZone(withID id: CKRecordZone.ID) async throws -> CKRecordZone {
        zoneFetchCount += 1
        if let zoneFailure { await observeTransportFailure?(); throw zoneFailure }
        return CKRecordZone(zoneID: fetchedZoneID ?? id)
    }
    func save(recordZone: CKRecordZone) async throws -> CKRecordZone {
        zoneSaveCount += 1
        if let zoneSaveFailure { await observeTransportFailure?(); throw zoneSaveFailure }
        return recordZone
    }
    func deleteRecordZone(withID: CKRecordZone.ID) async throws {
        zoneDeleteCount += 1
        XCTFail("No phase-ownership test may delete a zone")
        throw NSError(domain: "UnexpectedPhaseTransport", code: 2)
    }
    func modifyRecords(saving: [CKRecord], deleting: [CKRecord.ID], savePolicy: CKModifyRecordsOperation.RecordSavePolicy, atomically: Bool) async throws -> CloudKitRecordMutationResults {
        recordMutationCount += 1
        if let mutationFailure {
            mutationEntered?.fulfill()
            await mutationGate?.wait()
            await observeTransportFailure?()
            throw mutationFailure
        }
        XCTFail("Empty fixture preparations must not issue a record mutation")
        throw NSError(domain: "UnexpectedPhaseTransport", code: 3)
    }
}

// A selector observer executes synchronously on the posting sync actor. It
// must not dispatch an unstructured Task, which would miss the tested reentry.
@BigSyncBackgroundActor
private final class SyncPhaseNotificationObserver: NSObject {
    private let body: @BigSyncBackgroundActor () -> Void
    private(set) var deliveries = 0
    init(name: Notification.Name, sync: CloudKitSynchronizer,
         body: @escaping @BigSyncBackgroundActor () -> Void) {
        self.body = body
        super.init()
        NotificationCenter.default.addObserver(self, selector: #selector(receive(_:)), name: name, object: sync)
    }
    @objc private func receive(_ notification: Notification) {
        deliveries += 1
        if deliveries == 1 { body() }
    }
    func stop() { NotificationCenter.default.removeObserver(self) }
}


private enum SyncPhaseSwiftFailure: Error { case rejected }
private final class SyncPhaseFailureDelegate: NSObject, CloudKitSynchronizerDelegate, @unchecked Sendable {
    private let lock = NSLock()
    private var failure: Error?
    var captured: Error? { lock.withLock { failure } }
    func synchronizerWillFetchChanges(_ sync: CloudKitSynchronizer, in: CKRecordZone.ID) {}
    func synchronizerWillUploadChanges(_ sync: CloudKitSynchronizer, to: CKRecordZone.ID) {}
    func synchronizerDidSync(_ sync: CloudKitSynchronizer) {}
    func synchronizerDidfailToSync(_ sync: CloudKitSynchronizer, error: Error) { lock.withLock { failure = error } }
    func synchronizer(_ sync: CloudKitSynchronizer, zoneIDWasDeleted: CKRecordZone.ID) {}
}

final class SyncPhaseAttemptOwnershipTests: XCTestCase {
    @BigSyncBackgroundActor
    private func withFixture(priorities: [String] = [], migrating: Bool = false, store: SyncPhaseStore? = nil,
        beforeAtomicReplace: (() throws -> Void)? = nil,
        _ body: @BigSyncBackgroundActor (CloudKitSynchronizer, SyncPhaseAdapter, SyncPhaseProbe, SyncPhaseTransport) async throws -> Void
    ) async throws {
        let probe = SyncPhaseProbe()
        let transport = SyncPhaseTransport()
        let zone = CKRecordZone.ID(zoneName: "sync-phase-" + UUID().uuidString)
        let adapter: SyncPhaseAdapter = migrating
            ? LossBootstrapAdapter(zoneID: zone, probe: probe, priorities: priorities)
            : SyncPhaseAdapter(zoneID: zone, probe: probe, priorities: priorities)
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        defer { try? FileManager.default.removeItem(at: directory) }
        let storage: any DurableKeyValueStore
        if let beforeAtomicReplace {
            storage = FileKeyValueStore(fileURL: directory.appendingPathComponent("sync.plist"),
                                        beforeAtomicReplace: beforeAtomicReplace)
        } else {
            storage = store ?? SyncPhaseStore()
        }
        let sync = CloudKitSynchronizer(identifier: UUID().uuidString,
            containerIdentifier: "iCloud.test.phase-ownership", database: SyncPhaseDatabase(),
            recordZoneID: zone, keyValueStore: storage,
            accountIdentifierProvider: { await probe.accountIdentifier() }, accountStatusProvider: { await probe.accountStatus() },
            progressHandler: { probe.onProgress?($0) },
            changeFeed: transport, subscriptionStore: transport, zoneStore: transport,
            recordStore: transport, backupDetectionBaseURL: directory, logger: Logger(label: "SyncPhaseOwnership"))
        // Controlled transport fixtures do not implement Realm reset migration.
        // Admit the fake through the existing Debug seam before testing ownership.
        sync._allowRecordZoneRebindingForTesting()
        sync.addModelAdapter(adapter)
        sync.synchronizationRunID = await sync.changeRequestProcessor.beginRun()
        sync.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
        sync.activeRunContext = .init(attemptID: sync.synchronizationAttemptID,
            runID: sync.synchronizationRunID, accountIdentifier: "sync-phase-account",
            accountScopeIdentifier: CloudKitSynchronizer.accountScopeIdentifier(for: "sync-phase-account"))
        sync.activeZoneTokens[zone] = .init(serializedData: Data("original-zone".utf8))
        do {
            try await body(sync, adapter, probe, transport)
        } catch {
            sync.cancelSynchronization()
            await probe.accountGate.open()
            await sync.cancelSynchronizationAndWait()
            probe.onPersist = nil; probe.onSave = nil; probe.onProgress = nil
            probe.accountSuccessorTask = nil
            throw error
        }
        sync.cancelSynchronization()
        await probe.accountGate.open()
        await sync.cancelSynchronizationAndWait()
        probe.onPersist = nil; probe.onSave = nil; probe.onProgress = nil
        probe.accountSuccessorTask = nil
    }

    @BigSyncBackgroundActor
    private static func expectCancellation(_ operation: () async throws -> Void) async throws {
        do { try await operation() }
        catch is CancellationError { return }
        catch { XCTFail("Expected cancellation, got \(error)"); throw error }
        XCTFail("An obsolete phase reported success")
        throw NSError(domain: "ExpectedPhaseCancellation", code: 1)
    }

    @BigSyncBackgroundActor
    private func completeBeforeReleasingAccountGate(
        _ probe: SyncPhaseProbe,
        operation: @escaping @BigSyncBackgroundActor @Sendable () async throws -> Void
    ) async throws {
        let finished = expectation(description: "original phase stopped before replacement account work")
        let caller = Task { @BigSyncBackgroundActor in
            defer { probe.phaseFinished = true; finished.fulfill() }
            try await operation()
        }
        // An original-source regression may enter the blocked provider. Fail
        // within the watchdog, then release and join every task we started.
        await fulfillment(of: [finished], timeout: 5)
        let returnedBeforeRelease = probe.phaseFinished
        if !returnedBeforeRelease { caller.cancel(); await probe.accountGate.open() }
        let outcome = await caller.result
        guard returnedBeforeRelease else {
            throw NSError(domain: "RetiredPhaseEnteredReplacementAccount", code: 1)
        }
        try outcome.get()
    }

    @BigSyncBackgroundActor
    private static func replaceAndSeedError(_ sync: CloudKitSynchronizer,
        _ adapter: SyncPhaseAdapter, _ probe: SyncPhaseProbe, error: NSError
    ) async throws {
        // Controlled lifecycle replacement, without a new background account
        // request. These are the real processor's admission/error APIs.
        sync.synchronizationAttemptID = UUID()
        sync.synchronizationRunID = await sync.changeRequestProcessor.beginRun()
        sync.activeRunContext = nil
        probe.recordError = error
        let record = CKRecord(recordType: "SyncPhaseFixture",
            recordID: .init(recordName: "SyncPhaseFixture.error", zoneID: adapter.recordZoneID))
        sync.changeRequestProcessor.addFetchedChangeRequest(.init(downloadedRecord: record,
            deletedRecordID: nil, adapter: adapter, runID: sync.synchronizationRunID))
        _ = try await sync.changeRequestProcessor.finishProcessing(for: adapter)
        probe.recordError = nil
        XCTAssertEqual(sync.changeRequestProcessor.getErrors().count, 1)
        XCTAssertTrue((sync.changeRequestProcessor.getErrors().first as NSError?) === error)
    }

    @BigSyncBackgroundActor
    func testSyncStartObserverCannotOverwriteReplacementAttemptState() async throws {
        try await withFixture { sync, _, probe, transport in
            let successorToken = DatabaseChangeCursor(serializedData: Data("successor-db".utf8))
            let observer = SyncPhaseNotificationObserver(name: .SynchronizerWillSynchronize, sync: sync) {
                probe.blockAccount = true
                sync.cancelSynchronization()
                sync.beginSynchronization()
                sync.serverChangeToken = successorToken
                sync.uploadRetries = 7
                sync.didNotifyUpload = [sync.recordZoneID]
            }
            defer { observer.stop() }
            try await completeBeforeReleasingAccountGate(probe) { await sync.performSynchronization() }
            XCTAssertEqual(observer.deliveries, 1)
            XCTAssertEqual(sync.serverChangeToken, successorToken)
            XCTAssertEqual(sync.uploadRetries, 7)
            XCTAssertEqual(sync.didNotifyUpload, [sync.recordZoneID])
            let fetches = await transport.databaseFetchCount
            XCTAssertEqual(fetches, 0)
        }
    }

    @BigSyncBackgroundActor
    func testFetchStartObserverCannotEnterReplacementTransport() async throws {
        try await withFixture { sync, _, probe, transport in
            let observer = SyncPhaseNotificationObserver(name: .SynchronizerWillFetchChanges, sync: sync) {
                probe.blockAccount = true
                sync.cancelSynchronization()
                sync.beginSynchronization()
            }
            defer { observer.stop() }
            try await completeBeforeReleasingAccountGate(probe) { await sync.fetchChanges() }
            XCTAssertEqual(observer.deliveries, 1)
            let fetches = await transport.databaseFetchCount
            XCTAssertEqual(fetches, 0)
        }
    }

    @BigSyncBackgroundActor
    func testUploadStartObserverCannotEnterReplacementAdapter() async throws {
        try await withFixture { sync, _, probe, _ in
            let observer = SyncPhaseNotificationObserver(name: .SynchronizerWillUploadChanges, sync: sync) {
                probe.blockAccount = true
                sync.cancelSynchronization()
                sync.beginSynchronization()
            }
            defer { observer.stop() }
            try await completeBeforeReleasingAccountGate(probe) {
                try await Self.expectCancellation { try await sync.uploadChanges() }
            }
            XCTAssertEqual(observer.deliveries, 1)
            XCTAssertEqual(probe.persistenceCount, 0)
            XCTAssertEqual(probe.uploadPreparationCount, 0)
        }
    }

    @BigSyncBackgroundActor
    func testRetiredSuccessfulPersistenceCannotClearSuccessorProcessorError() async throws {
        try await withFixture { sync, adapter, probe, _ in
            let error = NSError(domain: "successor-processor", code: 1)
            probe.onPersist = { try await Self.replaceAndSeedError(sync, adapter, probe, error: error) }
            try await Self.expectCancellation { try await sync.runFetchedChangesPhase(for: adapter, restrictedToEntityType: nil) }
            XCTAssertTrue((sync.changeRequestProcessor.getErrors().first as NSError?) === error)
        }
    }

    @BigSyncBackgroundActor
    func testRetiredFailingPersistenceCannotClearSuccessorProcessorError() async throws {
        try await withFixture { sync, adapter, probe, _ in
            let successor = NSError(domain: "successor-processor", code: 2)
            probe.onPersist = {
                try await Self.replaceAndSeedError(sync, adapter, probe, error: successor)
                throw NSError(domain: "retired-persistence", code: 3)
            }
            try await Self.expectCancellation { try await sync.runFetchedChangesPhase(for: adapter, restrictedToEntityType: nil) }
            XCTAssertTrue((sync.changeRequestProcessor.getErrors().first as NSError?) === successor)
        }
    }

    @BigSyncBackgroundActor
    func testTaskCancellationAfterPersistenceRejectsContinuation() async throws {
        try await withFixture { sync, adapter, probe, _ in
            probe.onPersist = { withUnsafeCurrentTask { $0?.cancel() } }
            let caller = Task { @BigSyncBackgroundActor in
                try await Self.expectCancellation { try await sync.runFetchedChangesPhase(for: adapter, restrictedToEntityType: nil) }
            }
            try await caller.value
            XCTAssertEqual(probe.persistenceCount, 1)
        }
    }

    @BigSyncBackgroundActor
    func testCompletedTokenSaveCannotStartReplacementUploadPhase() async throws {
        try await withFixture { sync, adapter, probe, _ in
            let expected = sync.activeZoneTokens[adapter.recordZoneID]
            probe.onSave = { sync.synchronizationAttemptID = UUID() }
            try await Self.expectCancellation { try await sync.synchronizeAdapter(adapter) }
            XCTAssertEqual(probe.savedTokens.count, 1)
            let saved = try XCTUnwrap(probe.savedTokens.first)
            XCTAssertEqual(saved, expected)
            XCTAssertEqual(probe.uploadPreparationCount, 0)
            XCTAssertEqual(probe.deletionPreparationCount, 0)
        }
    }

    @BigSyncBackgroundActor
    func testNilTokenFastPathStillRejectsCancelledAttempt() async throws {
        try await withFixture { sync, adapter, probe, _ in
            sync.activeZoneTokens.removeAll()
            sync.cancelSync = true
            try await Self.expectCancellation { try await sync.saveActiveTokenIfNeeded(for: adapter) }
            XCTAssertTrue(probe.savedTokens.isEmpty)
        }
    }

    @BigSyncBackgroundActor
    func testEmptyUploadDeliversCancellationExactlyOnce() async throws {
        try await withFixture { sync, _, _, _ in
            sync.modelAdapterDictionary.removeAll()
            sync.cancelSync = true
            var callbacks = 0
            try await sync.uploadChanges { error in
                callbacks += 1
                XCTAssertTrue(error is CancellationError)
            }
            XCTAssertEqual(callbacks, 1)
        }
    }

    @BigSyncBackgroundActor
    func testCurrentPersistenceErrorRetainsOriginalIdentity() async throws {
        try await withFixture { sync, adapter, probe, _ in
            let expected = NSError(domain: "current-persistence", code: 4)
            probe.onPersist = { throw expected }
            do { try await sync.runFetchedChangesPhase(for: adapter, restrictedToEntityType: nil); XCTFail("Expected original error") }
            catch { XCTAssertTrue((error as NSError) === expected) }
            XCTAssertTrue(sync.changeRequestProcessor.getErrors().isEmpty)
        }
    }

    @BigSyncBackgroundActor
    func testCurrentProcessorErrorIsClearedWithoutStartingPersistence() async throws {
        try await withFixture { sync, adapter, probe, _ in
            let expected = NSError(domain: "current-processor", code: 5)
            try await Self.replaceAndSeedError(sync, adapter, probe, error: expected)
            do { try await sync.runFetchedChangesPhase(for: adapter, restrictedToEntityType: nil); XCTFail("Expected processor error") }
            catch { XCTAssertTrue((error as NSError) === expected) }
            XCTAssertEqual(probe.persistenceCount, 0)
            XCTAssertTrue(sync.changeRequestProcessor.getErrors().isEmpty)
        }
    }

    @BigSyncBackgroundActor
    func testThrowingUploadCompletionIsNeverRedelivered() async throws {
        try await withFixture { sync, _, _, _ in
            sync.modelAdapterDictionary.removeAll()
            var callbacks = 0
            let deliveryError = NSError(domain: "caller-delivery", code: 6)
            do {
                try await sync.uploadChanges { error in
                    callbacks += 1
                    XCTAssertNil(error)
                    throw deliveryError
                }
                XCTFail("Expected delivery error")
            } catch { XCTAssertTrue((error as NSError) === deliveryError) }
            XCTAssertEqual(callbacks, 1)
        }
    }

    @BigSyncBackgroundActor
    func testValidPriorityAndDefaultPhasesRemainOrdered() async throws {
        try await withFixture(priorities: ["Priority"]) { sync, adapter, probe, transport in
            try await sync.synchronizeAdapter(adapter)
            XCTAssertEqual(probe.persistenceCount, 2)
            XCTAssertEqual(probe.uploadPreparationCount, 2)
            XCTAssertEqual(probe.deletionPreparationCount, 2)
            XCTAssertEqual(probe.savedTokens.count, 1)
            let mutations = await transport.recordMutationCount
            XCTAssertEqual(mutations, 0)
        }
    }

    @BigSyncBackgroundActor
    func testCompletedDatabasePageCannotMarkReplacementAccountZoneDeleted() async throws {
        try await withFixture { sync, _, probe, transport in
            await transport.returnDeletion(in: sync.recordZoneID)
            var observed = false
            probe.onProgress = { checkpoint in
                guard checkpoint == "database-fetch-completion", !observed else { return }
                observed = true
                sync.synchronizationAttemptID = UUID()
                sync.activeRunContext = .init(attemptID: sync.synchronizationAttemptID,
                    runID: sync.synchronizationRunID, accountIdentifier: "replacement-account",
                    accountScopeIdentifier: CloudKitSynchronizer.accountScopeIdentifier(for: "replacement-account"))
            }
            try await Self.expectCancellation { _ = try await sync.fetchDatabaseChanges() }
            XCTAssertTrue(observed)
            XCTAssertNil(try sync.configuredZoneTerminalState(sync.recordZoneID))
        }
    }

    @BigSyncBackgroundActor
    func testCurrentDatabaseDeletionStillRecordsTerminalZone() async throws {
        try await withFixture { sync, _, _, transport in
            await transport.returnDeletion(in: sync.recordZoneID)
            do { _ = try await sync.fetchDatabaseChanges(); XCTFail("Expected current zone deletion") }
            catch let error as ChangeFeedMigrationError { XCTAssertEqual(error.deletionKind, .deleted) }
            XCTAssertEqual(try sync.configuredZoneTerminalState(sync.recordZoneID)?.deletionKind, .deleted)
        }
    }

    @BigSyncBackgroundActor
    func testPureSwiftUploadFailureCannotEnterSuccessfulRefetch() async throws {
        try await withFixture { sync, _, probe, transport in
            let observer = SyncPhaseFailureDelegate()
            sync.delegate = observer
            probe.onPersist = { throw SyncPhaseSwiftFailure.rejected }
            try await sync.uploadChanges()
            XCTAssertEqual(observer.captured as? SyncPhaseSwiftFailure, .rejected)
            let fetches = await transport.databaseFetchCount
            XCTAssertEqual(fetches, 0)
            XCTAssertEqual(probe.uploadPreparationCount, 0)
            XCTAssertTrue(probe.savedTokens.isEmpty)
        }
    }


    @BigSyncBackgroundActor
    func testSuspendedPersistenceCannotClearSuccessorErrorOnReturn() async throws {
        try await withFixture { sync, adapter, probe, _ in
            let entered = SyncPhaseGate(), release = SyncPhaseGate()
            let arrived = expectation(description: "persistence entered")
            probe.onPersist = { await entered.open(); arrived.fulfill(); await release.wait() }
            let task = Task { @BigSyncBackgroundActor in
                try await sync.runFetchedChangesPhase(for: adapter, restrictedToEntityType: nil)
            }
            addTeardownBlock { @BigSyncBackgroundActor in
                task.cancel(); await release.open(); _ = await task.result
            }
            // The timeout is a failure watchdog, not how the interleaving is ordered.
            await fulfillment(of: [arrived], timeout: 5)
            guard await entered.hasOpened() else {
                task.cancel(); await release.open(); _ = await task.result
                throw NSError(domain: "SyncPhaseFixtureDidNotEnterPersistence", code: 1)
            }
            // Seed a real current-run processor error while this older caller
            // is actually suspended in a noncooperative adapter operation.
            let successor = NSError(domain: "SuspendedSuccessor", code: 1)
            try await Self.replaceAndSeedError(sync, adapter, probe, error: successor)
            await release.open()
            try await Self.expectCancellation { try await task.value }
            XCTAssertTrue((sync.changeRequestProcessor.getErrors().first as NSError?) === successor)
        }
    }

    @BigSyncBackgroundActor
    func testTerminalProgressReplacementCannotClearOrPublishSuccessorState() async throws {
        for checkpoint in ["terminal-tail-account-revalidated", "terminal-tail-adapters-cleaned",
                           "terminal-tail-pending-checked", "terminal-tail-prepublication-completed",
                           "terminal-receipt", "download-only-completed"] {
            try await withFixture { sync, adapter, probe, _ in
                sync.synchronizationDrainIsActive = true
                if checkpoint == "download-only-completed" { sync.synchronizationDrainMode = .downloadOnly }
                var completions = 0
                sync.synchronizationCompletionHandler = { _ in completions += 1 }
                let expectedAuthorization = UUID()
                let token = RecordZoneChangeCursor(serializedData: Data("replacement-terminal".utf8))
                var reached = false
                probe.onProgress = { value in
                    guard value == checkpoint, !reached else { return }
                    reached = true
                    probe.blockAccount = true
                    sync.synchronizationAttemptID = UUID()
                    sync.synchronizationRunID = UUID()
                    sync.activeRunContext = .init(attemptID: sync.synchronizationAttemptID,
                        runID: sync.synchronizationRunID, accountIdentifier: "sync-phase-account",
                        accountScopeIdentifier: CloudKitSynchronizer.accountScopeIdentifier(for: "sync-phase-account"))
                    sync.activeZoneTokens[adapter.recordZoneID] = token
                    sync.uploadRetries = 19
                    sync.activeReceiptAuthorizationID = expectedAuthorization
                    sync.synchronizationRequestedWhileRunning = true
                    sync.syncing = true
                }
                try await completeBeforeReleasingAccountGate(probe) { await sync.changesFinishedSynchronizing() }
                XCTAssertTrue(reached, "The tested checkpoint did not execute: \(checkpoint)")
                XCTAssertEqual(sync.activeZoneTokens[adapter.recordZoneID], token, checkpoint)
                XCTAssertEqual(sync.uploadRetries, 19, checkpoint)
                XCTAssertEqual(sync.activeReceiptAuthorizationID, expectedAuthorization, checkpoint)
                XCTAssertEqual(completions, 0, "Old terminal completion entered the application handler")
#if DEBUG
                XCTAssertEqual(sync._testActiveRunCallbackCount, 0)
#endif
                if checkpoint == "terminal-tail-account-revalidated" {
                    XCTAssertEqual(probe.importCount, 0)
                    XCTAssertEqual(probe.cleanupCount, 0)
                }
                sync.synchronizationCompletionHandler = nil
            }
        }
    }

    @BigSyncBackgroundActor
    func testBlockedHealthObserverCannotClearReplacementReceiptAuthorization() async throws {
        try await withFixture { sync, _, probe, _ in
            sync.synchronizationDrainIsActive = true
            sync.domainPrepublicationHandler = { _ in [.init(code: "fixture-semantic-block")] }
            var completions = 0
            sync.synchronizationCompletionHandler = { _ in completions += 1 }
            let authorization = UUID()
            let observer = SyncPhaseNotificationObserver(name: .SynchronizerSyncHealthDidChange, sync: sync) {
                probe.blockAccount = true
                sync.synchronizationAttemptID = UUID()
                sync.synchronizationRunID = UUID()
                sync.activeRunContext = .init(attemptID: sync.synchronizationAttemptID,
                    runID: sync.synchronizationRunID, accountIdentifier: "sync-phase-account",
                    accountScopeIdentifier: CloudKitSynchronizer.accountScopeIdentifier(for: "sync-phase-account"))
                sync.activeReceiptAuthorizationID = authorization
            }
            defer { observer.stop(); sync.synchronizationCompletionHandler = nil; sync.domainPrepublicationHandler = nil }
            try await completeBeforeReleasingAccountGate(probe) { await sync.changesFinishedSynchronizing() }
            XCTAssertEqual(observer.deliveries, 1)
            XCTAssertEqual(sync.activeReceiptAuthorizationID, authorization)
            XCTAssertEqual(completions, 0)
        }
    }

}

// Append to the existing registered source; these helpers are file-private.
// Actual synchronizer/NotificationCenter, controlled protocol transports.
extension SyncPhaseAttemptOwnershipTests {
    @BigSyncBackgroundActor
    func testFailureNotificationCannotDeliverOldErrorToSuccessorDelegate() async throws {
        try await withFixture { sync, adapter, _, transport in
            let originalDelegate = SyncPhaseFailureDelegate()
            let replacementDelegate = SyncPhaseFailureDelegate()
            sync.delegate = originalDelegate
            let attempt = sync.synchronizationAttemptID
            let successor = UUID()
            let token = RecordZoneChangeCursor(serializedData: Data("successor-failure-token".utf8))
            let observer = SyncPhaseNotificationObserver(
                name: .SynchronizerDidFailToSynchronize, sync: sync
            ) {
                sync.synchronizationAttemptID = successor
                sync.activeRunContext = nil
                sync.uploadRetries = 91
                sync.syncing = true
                sync.activeZoneTokens[adapter.recordZoneID] = token
                sync.delegate = replacementDelegate
            }
            defer { observer.stop() }
            await sync.failSynchronization(error: SyncPhaseSwiftFailure.rejected, for: attempt)
            XCTAssertEqual(observer.deliveries, 1)
            XCTAssertNil(originalDelegate.captured)
            XCTAssertNil(replacementDelegate.captured)
            XCTAssertEqual(sync.synchronizationAttemptID, successor)
            XCTAssertEqual(sync.uploadRetries, 91)
            XCTAssertEqual(sync.activeZoneTokens[adapter.recordZoneID], token)
            XCTAssertTrue(sync.syncing)
            let calls = await transport.databaseFetchCount
            XCTAssertEqual(calls, 0)
        }
    }

    @BigSyncBackgroundActor
    func testFailureNotificationDelegateSwapRetainsOriginalDeliveryRecipient() async throws {
        try await withFixture { sync, _, _, _ in
            let originalDelegate = SyncPhaseFailureDelegate()
            let replacementDelegate = SyncPhaseFailureDelegate()
            let error = NSError(domain: "OriginalFailureRecipient", code: 17)
            sync.delegate = originalDelegate
            let observer = SyncPhaseNotificationObserver(
                name: .SynchronizerDidFailToSynchronize, sync: sync
            ) { sync.delegate = replacementDelegate }
            defer { observer.stop() }
            await sync.failSynchronization(error: error, for: sync.synchronizationAttemptID)
            XCTAssertEqual(observer.deliveries, 1)
            XCTAssertTrue((originalDelegate.captured as NSError?) === error)
            XCTAssertNil(replacementDelegate.captured)
        }
    }

    @BigSyncBackgroundActor
    func testAlreadyCancelledFailureCallerDoesNotForwardOrNotify() async throws {
        try await withFixture { sync, _, probe, _ in
            sync.synchronizationDrainIsActive = true
            let attempt = sync.synchronizationAttemptID
            let observer = SyncPhaseNotificationObserver(
                name: .SynchronizerDidFailToSynchronize, sync: sync
            ) {}
            defer { observer.stop() }
            let caller = Task { @BigSyncBackgroundActor in
                withUnsafeCurrentTask { $0?.cancel() }
                await sync.failSynchronization(error: SyncPhaseSwiftFailure.rejected, for: attempt)
            }
            await caller.value
            XCTAssertEqual(observer.deliveries, 0)
            XCTAssertEqual(probe.importCount, 0)
            XCTAssertNotEqual(sync.synchronizationAttemptID, attempt)
        }
    }

    // Both callers use the real waiter API. The transport gate holds the first
    // drain while the second registers; the coalesced-request flag is the join
    // signal, with a watchdog only to report a broken fixture without hanging.
    private enum AccountStopInterruption { case none, externalPoison, cancellation, callerCancellation }

    @BigSyncBackgroundActor
    private func checkAccountStopSettlement(
        code: CKError.Code, wrapped: Bool,
        interruption: AccountStopInterruption = .none,
        admitsSuccessor: Bool = false, includesTokenExpiry: Bool = false
    ) async throws {
        try await withFixture { sync, _, probe, transport in
            let accountError = NSError(domain: CKErrorDomain, code: code.rawValue)
            let underlying = includesTokenExpiry
                ? NSError(domain: CKErrorDomain, code: CKError.Code.partialFailure.rawValue,
                          userInfo: [CKPartialErrorsByItemIDKey: [
                            "account": accountError,
                            "cursor": NSError(domain: CKErrorDomain,
                                              code: CKError.Code.changeTokenExpired.rawValue),
                          ]])
                : accountError
            let original = wrapped
                ? NSError(domain: "AccountStopEnvelope", code: 61,
                          userInfo: [NSUnderlyingErrorKey: underlying])
                : underlying
            let entered = self.expectation(description: "first caller reached controlled feed")
            let release = SyncPhaseGate()
            await transport.holdDatabaseFailure(original, entered: entered, gate: release)
            let delegate = SyncPhaseFailureDelegate()
            sync.delegate = delegate
            let handler: BigSyncSynchronizationFailureHandler = { failure in
                probe.capturedAccountFailures.append(failure)
                if admitsSuccessor, probe.accountSuccessorAttempt == nil {
                    probe.blockAccount = true
                    sync.beginSynchronization()
                    probe.accountSuccessorAttempt = sync.synchronizationAttemptID
                    probe.accountSuccessorTask = sync.synchronizationTask
                }
            }
            let first = Task { @BigSyncBackgroundActor in
                try await sync.synchronize(failureHandler: handler)
            }
            await self.fulfillment(of: [entered], timeout: 3)
            guard let context = sync.activeRunContext else {
                sync.cancelSynchronization()
                await release.open()
                _ = await first.result
                XCTFail("Fixture did not publish a run before feed admission")
                return
            }
            let identifierCallsBeforeStop = probe.accountIdentifierCalls
            let statusCallsBeforeStop = probe.accountStatusCalls
            sync.synchronizationRequestedWhileRunning = false
            let second = Task { @BigSyncBackgroundActor in
                try await sync.synchronize(failureHandler: handler)
            }
            let deadline = ProcessInfo.processInfo.systemUptime + 3
            while !sync.synchronizationRequestedWhileRunning,
                  ProcessInfo.processInfo.systemUptime < deadline {
                await Task.yield()
            }
            guard sync.synchronizationRequestedWhileRunning else {
                sync.cancelSynchronization()
                await release.open()
                _ = await first.result
                _ = await second.result
                XCTFail("Second real waiter did not coalesce into held drain")
                return
            }
            // Install after startup's .syncing notification. This exercises the
            // terminal health callout, before the classified stop owns poison.
            let observer = SyncPhaseNotificationObserver(
                name: .SynchronizerSyncHealthDidChange, sync: sync
            ) {
                switch interruption {
                case .none, .callerCancellation: break
                case .externalPoison: sync.accountScopeAuthorityFence.poison()
                case .cancellation: sync.cancelSynchronization()
                }
            }
            defer { observer.stop() }
            if interruption == .callerCancellation {
                first.cancel()
                let cancellationDeadline = ProcessInfo.processInfo.systemUptime + 3
                while probe.capturedAccountFailures.isEmpty,
                      ProcessInfo.processInfo.systemUptime < cancellationDeadline {
                    await Task.yield()
                }
                XCTAssertEqual(probe.capturedAccountFailures.first?.category, .requestCancellation)
            }
            await release.open()
            let results = [await first.result, await second.result]
            for (index, result) in results.enumerated() {
                switch result {
                case .success: XCTFail("Account stop published a receipt success")
                case .failure(let error):
                    if interruption == .none
                        || (interruption == .callerCancellation && index == 1) {
                        // Darwin's throwing continuation may copy the NSError
                        // wrapper. Preserve the entire error value and cause,
                        // rather than requiring that wrapper's object address.
                        let delivered = error as NSError
                        XCTAssertEqual(delivered.domain, original.domain)
                        XCTAssertEqual(delivered.code, original.code)
                        XCTAssertTrue(NSDictionary(dictionary: delivered.userInfo)
                            .isEqual(to: original.userInfo))
                        if let cause = original.userInfo[NSUnderlyingErrorKey] as? NSError {
                            XCTAssertTrue((delivered.userInfo[NSUnderlyingErrorKey] as? NSError) === cause)
                        }
                    } else {
                        XCTAssertTrue(error is CancellationError)
                    }
                }
            }
            let failures = probe.capturedAccountFailures
            XCTAssertEqual(failures.count, 2)
            XCTAssertEqual(Set(failures.map(\.requestIdentifier)).count, 2)
            for failure in failures {
                XCTAssertEqual(failure.attemptIdentifier, context.attemptID)
                XCTAssertEqual(failure.runIdentifier, context.runID)
                if interruption == .none
                    || (interruption == .callerCancellation && failure.category == .failed) {
                    XCTAssertEqual(failure.category, .failed)
                    XCTAssertEqual(failure.errorDomain, original.domain)
                    XCTAssertEqual(failure.errorCode, original.code)
                } else {
                    XCTAssertNotEqual(failure.category, .failed)
                    XCTAssertEqual(failure.errorType, String(reflecting: CancellationError.self))
                }
            }
            if interruption == .callerCancellation {
                XCTAssertEqual(failures.filter { $0.category == .requestCancellation }.count, 1)
                XCTAssertEqual(failures.filter { $0.category == .failed }.count, 1)
            }
            XCTAssertTrue((delegate.captured as NSError?) === original)
            XCTAssertEqual(observer.deliveries, 1)
            XCTAssertThrowsError(try sync.checkSynchronizationAttempt(context.attemptID)) {
                XCTAssertTrue($0 is CancellationError)
            }
            XCTAssertThrowsError(try sync.checkRunContext(context)) {
                XCTAssertTrue($0 is CancellationError)
            }
            XCTAssertEqual(probe.uploadPreparationCount, 0)
            XCTAssertEqual(probe.deletionPreparationCount, 0)
            let fetches = await transport.databaseFetchCount
            let mutations = await transport.recordMutationCount
            XCTAssertEqual(fetches, 1)
            XCTAssertEqual(mutations, 0)
            if admitsSuccessor {
                XCTAssertNotEqual(probe.accountSuccessorAttempt, context.attemptID)
                XCTAssertEqual(sync.synchronizationAttemptID, probe.accountSuccessorAttempt)
                XCTAssertNotNil(probe.accountSuccessorTask)
                XCTAssertNotNil(sync.synchronizationTask)
                XCTAssertTrue(sync.syncing)
                XCTAssertTrue(sync.synchronizationDrainIsActive)
                XCTAssertFalse(sync.cancelSync)
            } else {
                XCTAssertEqual(probe.accountIdentifierCalls, identifierCallsBeforeStop)
                XCTAssertEqual(probe.accountStatusCalls, statusCallsBeforeStop)
                XCTAssertNil(sync.synchronizationTask)
                XCTAssertNil(sync.activeRunContext)
                XCTAssertFalse(sync.syncing)
                XCTAssertFalse(sync.synchronizationDrainIsActive)
                XCTAssertFalse(sync.synchronizationRequestedWhileRunning)
                if interruption == .none || interruption == .callerCancellation {
                    XCTAssertTrue(sync.accountScopeAuthorityFence.rejectsAuthority)
                    XCTAssertTrue(sync.accountValidationRequired)
                    XCTAssertEqual(sync.cancelledDueToUnauthentication, code == .notAuthenticated)
                }
            }
            // The successor state was checked before cancellation. Join its
            // controlled provider before querying health so this read cannot
            // accidentally release new synchronization work.
            if admitsSuccessor {
                sync.cancelSynchronization()
                await probe.accountGate.open()
                await sync.cancelSynchronizationAndWait()
            }
            probe.blockAccount = false
            let savedHealth = try await sync.syncHealthSnapshot()
            let health = try XCTUnwrap(savedHealth)
            XCTAssertEqual(health.category, code == .notAuthenticated
                ? .notAuthenticated : .accountTemporarilyUnavailable)
            XCTAssertNotNil(health.lastFailureAt)
            XCTAssertNil(health.lastSuccessAt)
            XCTAssertNil(health.retryNotBefore)
            XCTAssertEqual(health.accountScopeIdentifier, context.accountScopeIdentifier)
            if includesTokenExpiry {
                let store = try XCTUnwrap(sync.keyValueStore as? SyncPhaseStore)
                let request = try XCTUnwrap(store.persistedPropertyLists.first {
                    ($0["phase"] as? String) == "requested"
                        && ($0["accountScopeIdentifier"] as? String) == context.accountScopeIdentifier
                })
                XCTAssertEqual(request["mode"] as? String, ChangeFeedResetMode.serverReconciliation.rawValue)
                XCTAssertEqual(request["zoneName"] as? String, sync.recordZoneID.zoneName)
                XCTAssertTrue(probe.savedTokens.contains { $0 == nil })
            }
        }
    }

    @BigSyncBackgroundActor
    func testDirectAuthenticationStopSettlesTwoWaitersWithOriginalError() async throws {
        try await checkAccountStopSettlement(code: .notAuthenticated, wrapped: false)
    }

    @BigSyncBackgroundActor
    func testWrappedAuthenticationStopSettlesTwoWaitersWithOriginalError() async throws {
        try await checkAccountStopSettlement(code: .notAuthenticated, wrapped: true)
    }

    @BigSyncBackgroundActor
    func testDirectTemporaryAccountStopSettlesTwoWaitersWithOriginalError() async throws {
        try await checkAccountStopSettlement(code: .accountTemporarilyUnavailable, wrapped: false)
    }

    @BigSyncBackgroundActor
    func testWrappedTemporaryAccountStopSettlesTwoWaitersWithOriginalError() async throws {
        try await checkAccountStopSettlement(code: .accountTemporarilyUnavailable, wrapped: true)
    }

    @BigSyncBackgroundActor
    private func requireRetryFloorAfterAccountStop(
        _ code: CKError.Code, rejectPersistingDeadline: Bool = false
    ) async throws {
        let store = SyncPhaseStore()
        try await withFixture(store: store) { sync, _, probe, transport in
            if rejectPersistingDeadline {
                store.rejectedWriteKey = sync.durableStateKey("TransientRetryState.v2")
            }
            let accountScope = CloudKitSynchronizer.accountScopeIdentifier(for: probe.currentAccount)
            let original = CKError(.partialFailure, userInfo: [CKPartialErrorsByItemIDKey: [
                "account": CKError(code) as NSError,
                "backoff": CKError(.requestRateLimited, userInfo: [CKErrorRetryAfterKey: 137]) as NSError,
            ]]) as NSError
            await transport.failDatabase(original)
            let started = Date()
            do {
                _ = try await sync.synchronize()
                XCTFail("An account stop must end the current drain")
            } catch {
                let delivered = error as NSError
                XCTAssertEqual(delivered.domain, original.domain)
                XCTAssertEqual(delivered.code, original.code)
                let constraints = CloudKitRetryConstraints(error)
                XCTAssertEqual(constraints.codes, [.partialFailure, code, .requestRateLimited])
                XCTAssertEqual(constraints.serverMinimum, 137)
            }
            XCTAssertNil(sync.synchronizationTask)
            XCTAssertNil(sync.retrySleepUntil)
            let persistedDeadline = sync._test_persistedTransientRetryNotBefore(
                accountScopeIdentifier: accountScope
            )
            if rejectPersistingDeadline {
                XCTAssertNil(persistedDeadline)
            } else {
                XCTAssertNotNil(persistedDeadline)
            }
            let health = try await sync.syncHealthSnapshot()
            XCTAssertEqual(health?.category, code == .notAuthenticated
                ? .notAuthenticated : .accountTemporarilyUnavailable)
            XCTAssertNil(health?.retryNotBefore)

            // A synchronization request revalidates the same account. Cancel
            // the resumed worker once it parks at the known deadline.
            sync.beginSynchronization()
            let worker = try XCTUnwrap(sync.synchronizationTask)
            let watchdog = ProcessInfo.processInfo.systemUptime + 3
            while sync.retrySleepUntil == nil, sync.syncing,
                  ProcessInfo.processInfo.systemUptime < watchdog {
                await Task.yield()
            }
            XCTAssertGreaterThanOrEqual(sync.retrySleepUntil ?? .distantPast, started.addingTimeInterval(137))
            if let persistedDeadline {
                XCTAssertEqual(sync.retrySleepUntil, persistedDeadline)
            }
            let fetches = await transport.databaseFetchCount
            let mutations = await transport.recordMutationCount
            XCTAssertEqual(fetches, 1)
            XCTAssertEqual(mutations, 0)
            worker.cancel()
            await worker.value
        }
    }

    @BigSyncBackgroundActor
    func testAuthenticationStopRetainsSiblingRetryFloorUntilSameAccountResumes() async throws {
        try await requireRetryFloorAfterAccountStop(.notAuthenticated)
    }

    @BigSyncBackgroundActor
    func testTemporaryAccountStopRetainsSiblingRetryFloorUntilSameAccountResumes() async throws {
        try await requireRetryFloorAfterAccountStop(.accountTemporarilyUnavailable)
    }

    @BigSyncBackgroundActor
    func testAccountStopRetainsRetryFloorWhenStorageRejectsWrite() async throws {
        try await requireRetryFloorAfterAccountStop(.accountTemporarilyUnavailable, rejectPersistingDeadline: true)
    }

    @BigSyncBackgroundActor
    func testCancelledBackoffRetainsRetryFloorWhenStorageRejectsWrite() async throws {
        let store = SyncPhaseStore()
        try await withFixture(store: store) { sync, _, _, transport in
            let context = try XCTUnwrap(sync.activeRunContext)
            store.rejectedWriteKey = sync.durableStateKey("TransientRetryState.v2")
            let started = Date()
            await sync.failSynchronization(
                error: CKError(.requestRateLimited, userInfo: [CKErrorRetryAfterKey: 137]),
                for: context.attemptID
            )
            let sleepingWorker = try XCTUnwrap(sync.synchronizationTask)
            XCTAssertNotNil(sync.retrySleepUntil)
            await sync.cancelSynchronizationAndWait()
            await sleepingWorker.value
            XCTAssertNil(sync._test_persistedTransientRetryNotBefore(
                accountScopeIdentifier: context.accountScopeIdentifier
            ))

            sync.beginSynchronization()
            let successor = try XCTUnwrap(sync.synchronizationTask)
            let watchdog = ProcessInfo.processInfo.systemUptime + 3
            while sync.retrySleepUntil == nil, sync.syncing,
                  ProcessInfo.processInfo.systemUptime < watchdog {
                await Task.yield()
            }
            XCTAssertGreaterThanOrEqual(sync.retrySleepUntil ?? .distantPast, started.addingTimeInterval(137))
            let fetches = await transport.databaseFetchCount
            let mutations = await transport.recordMutationCount
            XCTAssertEqual(fetches, 0)
            XCTAssertEqual(mutations, 0)
            successor.cancel()
            await successor.value
        }
    }

    @BigSyncBackgroundActor
    func testFileStoreRetriesUnpublishedDeadlineBeforeNextFetch() async throws {
        var fail = false
        try await withFixture(beforeAtomicReplace: {
            if fail { throw POSIXError(.ENOSPC) }
        }) { sync, _, _, transport in
            let context = try XCTUnwrap(sync.activeRunContext)
            let deadline = Date().addingTimeInterval(137)
            let file = try XCTUnwrap(sync.keyValueStore as? FileKeyValueStore)
            fail = true
            sync.persistTransientRetryState(context: context, notBefore: deadline, consecutiveFailures: 1)
            XCTAssertNotNil(file.lastPersistenceError)
            fail = false
            XCTAssertNil(try file.durableObject(forKey: sync.durableStateKey("TransientRetryState.v2")))
            sync.beginSynchronization()
            let worker = try XCTUnwrap(sync.synchronizationTask)
            let watchdog = ProcessInfo.processInfo.systemUptime + 3
            while sync.retrySleepUntil == nil, sync.syncing,
                  ProcessInfo.processInfo.systemUptime < watchdog {
                await Task.yield()
            }
            XCTAssertEqual(sync.retrySleepUntil, deadline)
            XCTAssertEqual(sync._test_persistedTransientRetryNotBefore(
                accountScopeIdentifier: context.accountScopeIdentifier
            ), deadline)
            let fetches = await transport.databaseFetchCount
            XCTAssertEqual(fetches, 0)
            worker.cancel()
            await worker.value
            fail = true
            sync.clearPersistedTransientRetryState()
            fail = false
            XCTAssertNoThrow(try file.validateDurability())
            sync.clearPersistedTransientRetryState()
            XCTAssertNil(try file.durableObject(forKey: sync.durableStateKey("TransientRetryState.v2")))
        }
    }

    @BigSyncBackgroundActor
    func testUnpublishedCursorCanReplayButUnrelatedFailureStillBlocks() async throws {
        var fail = false
        try await withFixture(beforeAtomicReplace: {
            if fail { throw POSIXError(.ENOSPC) }
        }) { sync, _, _, _ in
            let file = try XCTUnwrap(sync.keyValueStore as? FileKeyValueStore)
            let old = DatabaseChangeCursor(serializedData: Data("old".utf8))
            let new = DatabaseChangeCursor(serializedData: Data("new".utf8))
            try sync.persistDatabaseToken(old)
            fail = true
            XCTAssertThrowsError(try sync.persistDatabaseToken(new))
            fail = false
            try file.validateDurability()
            XCTAssertEqual(try sync.readStoredDatabaseTokenDurably(), old)
            try sync.persistDatabaseToken(new)
            XCTAssertEqual(try sync.readStoredDatabaseTokenDurably(), new)
            fail = true
            XCTAssertThrowsError(try file.setDurably(value: "intent", forKey: "recovery"))
            fail = false
            try sync.persistDatabaseToken(old)
            XCTAssertThrowsError(try file.validateDurability())
            XCTAssertThrowsError(try sync.readStoredDatabaseTokenDurably())
        }
    }

    @BigSyncBackgroundActor
    func testWrongTypedDatabaseCursorRequestsRecoveryBeforeFetching() async throws {
        try await withFixture(beforeAtomicReplace: {}) { sync, _, probe, transport in
            let file = try XCTUnwrap(sync.keyValueStore as? FileKeyValueStore)
            let key = sync.durableStateKey("QSDatabaseServerChangeTokenKey")
            XCTAssertNil(try sync.readStoredDatabaseTokenDurably())
            try file.setDurably(value: "not cursor data", forKey: key)
            XCTAssertThrowsError(try sync.readStoredDatabaseTokenDurably()) { error in
                XCTAssertEqual(error as? CloudKitChangeFeedError, .corruptCursor)
            }
            sync.syncing = true
            sync.consecutiveTokenRecoveryRetries = 3
            await sync.performSynchronization()
            let fetches = await transport.databaseFetchCount
            XCTAssertEqual(fetches, 0)
            XCTAssertNil(try file.durableObject(forKey: key))
            XCTAssertEqual(probe.savedTokens.count, 1)
            if let saved = probe.savedTokens.first { XCTAssertNil(saved) }
            let plist = try PropertyListSerialization.propertyList(
                from: Data(contentsOf: file.fileURL), options: [], format: nil
            ) as? [String: Any]
            XCTAssertTrue(try XCTUnwrap(plist).values.contains { value in
                guard let state = value as? [String: Any] else { return false }
                return state["mode"] as? String == ChangeFeedResetMode.serverReconciliation.rawValue
                    && state["phase"] as? String == "requested"
            })
        }
    }

    @BigSyncBackgroundActor
    func testPendingRetryFloorBecomesDurableWhenStorageRecovers() async throws {
        let store = SyncPhaseStore()
        try await withFixture(store: store) { sync, _, _, transport in
            let context = try XCTUnwrap(sync.activeRunContext)
            let deadline = Date().addingTimeInterval(137)
            store.rejectedWriteKey = sync.durableStateKey("TransientRetryState.v2")
            sync.persistTransientRetryState(context: context, notBefore: deadline, consecutiveFailures: 1)
            XCTAssertNil(sync._test_persistedTransientRetryNotBefore(
                accountScopeIdentifier: context.accountScopeIdentifier
            ))

            store.rejectedWriteKey = nil
            sync.beginSynchronization()
            let worker = try XCTUnwrap(sync.synchronizationTask)
            let watchdog = ProcessInfo.processInfo.systemUptime + 3
            while sync.retrySleepUntil == nil, sync.syncing,
                  ProcessInfo.processInfo.systemUptime < watchdog {
                await Task.yield()
            }
            XCTAssertEqual(sync.retrySleepUntil, deadline)
            XCTAssertEqual(sync._test_persistedTransientRetryNotBefore(
                accountScopeIdentifier: context.accountScopeIdentifier
            ), deadline)
            let fetches = await transport.databaseFetchCount
            XCTAssertEqual(fetches, 0)
            worker.cancel()
            await worker.value
        }
    }

    @BigSyncBackgroundActor
    func testCancelledOldRetrySleepKeepsSuccessorDeadline() async throws {
        try await withFixture { sync, _, _, transport in
            let context = try XCTUnwrap(sync.activeRunContext)
            let deadline = Date().addingTimeInterval(137)
            sync.persistTransientRetryState(context: context, notBefore: deadline, consecutiveFailures: 1)
            let oldSleeper = Task { @BigSyncBackgroundActor in
                try await sync.waitForPersistedTransientRetryIfNeeded(context: context)
            }
            defer { oldSleeper.cancel() }
            let oldWatchdog = ProcessInfo.processInfo.systemUptime + 3
            while sync.retrySleepUntil == nil, ProcessInfo.processInfo.systemUptime < oldWatchdog {
                await Task.yield()
            }
            XCTAssertEqual(sync.retrySleepUntil, deadline)
            await sync.cancelSynchronizationAndWait()

            sync.beginSynchronization()
            let successor = try XCTUnwrap(sync.synchronizationTask)
            let watchdog = ProcessInfo.processInfo.systemUptime + 3
            while sync.retrySleepUntil == nil, sync.syncing,
                  ProcessInfo.processInfo.systemUptime < watchdog {
                await Task.yield()
            }
            XCTAssertEqual(sync.retrySleepUntil, deadline)
            oldSleeper.cancel()
            try await Self.expectCancellation { try await oldSleeper.value }
            XCTAssertEqual(sync.retrySleepUntil, deadline)
            XCTAssertEqual(sync._test_persistedTransientRetryNotBefore(
                accountScopeIdentifier: context.accountScopeIdentifier
            ), deadline)
            let fetches = await transport.databaseFetchCount
            XCTAssertEqual(fetches, 0)
            successor.cancel()
            await successor.value
        }
    }

    @BigSyncBackgroundActor
    private func requireRetryStorageFailureBeforeFeed(rejectRead: Bool) async throws {
        let store = SyncPhaseStore()
        try await withFixture(store: store) { sync, _, _, transport in
            let key = sync.durableStateKey("TransientRetryState.v2")
            if rejectRead {
                store.rejectedReadKey = key
            } else {
                store.set(value: ["notBefore": "malformed"], forKey: key)
            }
            do {
                _ = try await sync.synchronize()
                XCTFail("An unreadable retry floor must block CloudKit data work")
            } catch {
                if rejectRead {
                    guard case .unavailable? = error as? DurableKeyValueStoreError else {
                        return XCTFail("Expected the durable retry read error, got \(error)")
                    }
                } else {
                    XCTAssertEqual((error as? CocoaError)?.code, .fileReadCorruptFile)
                }
            }
            XCTAssertNil(sync.retrySleepUntil)
            let fetches = await transport.databaseFetchCount
            let mutations = await transport.recordMutationCount
            XCTAssertEqual(fetches, 0)
            XCTAssertEqual(mutations, 0)
        }
    }

    @BigSyncBackgroundActor
    func testUnreadableDurableRetryStateBlocksFeed() async throws {
        try await requireRetryStorageFailureBeforeFeed(rejectRead: true)
    }

    @BigSyncBackgroundActor
    func testMalformedDurableRetryStateBlocksFeed() async throws {
        try await requireRetryStorageFailureBeforeFeed(rejectRead: false)
    }

    @BigSyncBackgroundActor
    func testTemporaryAccountPreflightStopPreservesExistingRetryFloor() async throws {
        try await withFixture { sync, _, probe, transport in
            let context = try XCTUnwrap(sync.activeRunContext)
            let deadline = Date().addingTimeInterval(137)
            sync.persistTransientRetryState(context: context, notBefore: deadline, consecutiveFailures: 1)
            sync.accountValidationRequired = true
            probe.currentAccountStatus = .temporarilyUnavailable
            do {
                _ = try await sync.synchronize()
                XCTFail("The unavailable account must stop before publishing a run context")
            } catch let error as CKError {
                XCTAssertEqual(error.code, .accountTemporarilyUnavailable)
            }
            XCTAssertNil(sync.activeRunContext)
            XCTAssertNil(sync.retrySleepUntil)
            XCTAssertNil(sync.synchronizationTask)
            XCTAssertEqual(probe.accountStatusCalls, 1)
            XCTAssertEqual(probe.accountIdentifierCalls, 0)
            XCTAssertEqual(sync._test_persistedTransientRetryNotBefore(
                accountScopeIdentifier: context.accountScopeIdentifier
            ), deadline)
            let fetches = await transport.databaseFetchCount
            XCTAssertEqual(fetches, 0)
        }
    }

    @BigSyncBackgroundActor
    func testAccountStopDoesNotShortenExistingSameScopeRetryFloor() async throws {
        try await withFixture { sync, _, _, _ in
            let context = try XCTUnwrap(sync.activeRunContext)
            let laterDeadline = Date().addingTimeInterval(3_600)
            sync.persistTransientRetryState(context: context, notBefore: laterDeadline, consecutiveFailures: 2)
            let error = CKError(.accountTemporarilyUnavailable, userInfo: [CKErrorRetryAfterKey: 137])
            await sync.failSynchronization(error: error, for: context.attemptID)
            XCTAssertEqual(sync._test_persistedTransientRetryNotBefore(
                accountScopeIdentifier: context.accountScopeIdentifier
            ), laterDeadline)
            XCTAssertNil(sync.retrySleepUntil)
            XCTAssertNil(sync.synchronizationTask)
        }
    }

    @BigSyncBackgroundActor
    func testExternalPoisonAtAccountStopHealthCancelsTwoWaiters() async throws {
        try await checkAccountStopSettlement(code: .notAuthenticated, wrapped: true,
                                             interruption: .externalPoison)
    }

    @BigSyncBackgroundActor
    func testCancellationAtAccountStopHealthCancelsTwoWaiters() async throws {
        try await checkAccountStopSettlement(code: .accountTemporarilyUnavailable, wrapped: true,
                                             interruption: .cancellation)
    }

    @BigSyncBackgroundActor
    func testCancelledAccountStopWaiterDoesNotReplaceRemainingWaiterError() async throws {
        try await checkAccountStopSettlement(code: .notAuthenticated, wrapped: true,
                                             interruption: .callerCancellation)
    }

    @BigSyncBackgroundActor
    func testWrappedAuthenticationAndTokenExpiryPreservesRecoveryBeforeSettlement() async throws {
        try await checkAccountStopSettlement(code: .notAuthenticated, wrapped: true,
                                             includesTokenExpiry: true)
    }

    @BigSyncBackgroundActor
    func testAccountStopFailureHandlerSuccessorPreservesTwoWaiterEvidence() async throws {
        try await checkAccountStopSettlement(code: .notAuthenticated, wrapped: true,
                                             admitsSuccessor: true)
    }

    @BigSyncBackgroundActor
    func testWrappedAuthenticationFailureBlocksDeferredLocalTail() async throws {
        try await withFixture { sync, _, _, transport in
            sync.synchronizationRequestedWhileRunning = true
            let error = NSError(domain: "LocalCloudEnvelope", code: 4, userInfo: [
                NSUnderlyingErrorKey: CKError(.notAuthenticated),
            ])
            await sync.failSynchronization(error: error, for: sync.synchronizationAttemptID)
            XCTAssertTrue(sync.cancelledDueToUnauthentication)
            XCTAssertTrue(sync.accountScopeAuthorityFence.rejectsAuthority)
            XCTAssertNil(sync.synchronizationTask)
            let calls = await transport.databaseFetchCount
            XCTAssertEqual(calls, 0)
        }
    }

    @BigSyncBackgroundActor
    func testWrappedDeadlineFailureUsesExistingRetrySleep() async throws {
        try await withFixture { sync, _, _, _ in
            let start = Date()
            let error = NSError(domain: "LocalCloudEnvelope", code: 5, userInfo: [
                NSUnderlyingErrorKey: CKError(.requestRateLimited,
                    userInfo: [CKErrorRetryAfterKey: 137]),
            ])
            await sync.failSynchronization(error: error, for: sync.synchronizationAttemptID)
            let deadline = try XCTUnwrap(sync.retrySleepUntil)
            XCTAssertGreaterThanOrEqual(deadline.timeIntervalSince(start), 137)
            let retry = try XCTUnwrap(sync.synchronizationTask)
            retry.cancel()
            await retry.value
        }
    }

    @BigSyncBackgroundActor
    func testWrappedRetryFailurePreservesOriginalDelegateError() async throws {
        try await withFixture { sync, _, _, _ in
            let delegate = SyncPhaseFailureDelegate()
            sync.delegate = delegate
            let error = NSError(domain: "OriginalCloudEnvelope", code: 19, userInfo: [
                NSUnderlyingErrorKey: CKError(.networkFailure),
            ])
            await sync.failSynchronization(error: error, for: sync.synchronizationAttemptID)
            XCTAssertTrue((delegate.captured as NSError?) === error)
            let retry = try XCTUnwrap(sync.synchronizationTask)
            retry.cancel()
            await retry.value
        }
    }

    @BigSyncBackgroundActor
    func testCancelledImmediateFailureRetryCannotAdmitAnotherAttempt() async throws {
        try await withFixture { sync, adapter, _, transport in
            let attempt = sync.synchronizationAttemptID
            await sync.failSynchronization(
                error: ChangeFeedMigrationError.establishedZoneUnavailable(
                    adapter.recordZoneID, .encryptedDataReset
                ), for: attempt
            )
            let retry = try XCTUnwrap(sync.synchronizationTask)
            retry.cancel()
            await retry.value
            XCTAssertEqual(sync.synchronizationAttemptID, attempt)
            let calls = await transport.databaseFetchCount
            XCTAssertEqual(calls, 0)
        }
    }
}

// Append to the existing file so these histories use its private, isolated
// synchronizer/transport fixtures. No production hook or standalone source.
extension SyncPhaseAttemptOwnershipTests {
    @BigSyncBackgroundActor
    private func requireNoCoalescedFailureRetry(
        _ error: Error,
        withoutRunContext: Bool = false,
        failAdapterTokenReset: Bool = false,
        expectTokenRecovery: Bool = false,
        file: StaticString = #filePath,
        line: UInt = #line
    ) async throws {
        try await withFixture { sync, _, probe, transport in
            sync.syncing = true
            sync.synchronizationDrainIsActive = true
            sync.synchronizationRequestedWhileRunning = true
            let attempt = sync.synchronizationAttemptID
            let delegate = SyncPhaseFailureDelegate()
            sync.delegate = delegate
            if withoutRunContext { sync.activeRunContext = nil }
            if expectTokenRecovery {
                sync.storedDatabaseToken = DatabaseChangeCursor(serializedData: Data("expired".utf8))
            }
            if failAdapterTokenReset {
                probe.onSave = {
                    throw NSError(domain: "RejectedRecoveryTokenWrite", code: 1)
                }
            }

            await sync.failSynchronization(error: error, for: attempt)

            if expectTokenRecovery {
                let store = try XCTUnwrap(sync.keyValueStore as? SyncPhaseStore)
                XCTAssertTrue(store.persistedPropertyLists.contains {
                    $0["mode"] as? String == ChangeFeedResetMode.serverReconciliation.rawValue
                        && $0["phase"] as? String == "requested"
                }, file: file, line: line)
                XCTAssertNil(sync.storedDatabaseToken, file: file, line: line)
                XCTAssertEqual(probe.savedTokens.count, 1, file: file, line: line)
                if let savedToken = probe.savedTokens.first {
                    XCTAssertNil(savedToken, file: file, line: line)
                }
            }
            if failAdapterTokenReset {
                XCTAssertEqual(probe.savedTokens.count, 1,
                    "Must exercise the actual failing adapter reset", file: file, line: line)
                if let savedToken = probe.savedTokens.first {
                    XCTAssertNil(savedToken, file: file, line: line)
                }
            }
            XCTAssertEqual(sync.synchronizationAttemptID, attempt,
                "A coalesced wakeup cannot grant a fresh transport/recovery attempt",
                file: file, line: line)
            XCTAssertNil(sync.synchronizationTask, file: file, line: line)
            XCTAssertFalse(sync.syncing, file: file, line: line)
            XCTAssertFalse(sync.synchronizationDrainIsActive, file: file, line: line)
            let delivered = try XCTUnwrap(delegate.captured, file: file, line: line)
            XCTAssertEqual((delivered as NSError).domain, (error as NSError).domain,
                file: file, line: line)
            XCTAssertEqual((delivered as NSError).code, (error as NSError).code,
                file: file, line: line)
            // An original-source regression may have admitted a retry. Cancel
            // it before this test first yields to the transport probe, rather
            // than letting a failed assertion launch unrelated fixture work.
            if sync.synchronizationAttemptID != attempt || sync.synchronizationTask != nil {
                sync.cancelSynchronization()
            }
            let requests = await transport.databaseFetchCount
            XCTAssertEqual(requests, 0, file: file, line: line)
        }
    }

    @BigSyncBackgroundActor
    func testFailedTokenResetCannotRestartCoalescedLocalWork() async throws {
        try await requireNoCoalescedFailureRetry(
            CKError(.changeTokenExpired), failAdapterTokenReset: true
        )
    }

    @BigSyncBackgroundActor
    func testMalformedRetryDirectiveKeepsDurableTokenRecoveryWithoutRetrying() async throws {
        try await requireNoCoalescedFailureRetry(
            CKError(.changeTokenExpired, userInfo: [CKErrorRetryAfterKey: "malformed"]),
            expectTokenRecovery: true
        )
    }

    @BigSyncBackgroundActor
    func testFailedCorruptCursorResetCannotRestartCoalescedLocalWork() async throws {
        try await requireNoCoalescedFailureRetry(
            CloudKitChangeFeedError.corruptCursor, failAdapterTokenReset: true
        )
    }

    @BigSyncBackgroundActor
    func testMissingRecoveryContextCannotRestartCoalescedLocalWork() async throws {
        for error: Error in [CKError(.changeTokenExpired), CloudKitChangeFeedError.corruptCursor] {
            try await requireNoCoalescedFailureRetry(error, withoutRunContext: true)
        }
    }

    @BigSyncBackgroundActor
    func testTerminalTransportFailuresCannotRestartCoalescedLocalWork() async throws {
        for code: CKError.Code in [.unknownItem, .serverRecordChanged, .limitExceeded, .quotaExceeded] {
            try await requireNoCoalescedFailureRetry(CKError(code))
        }
    }

    @BigSyncBackgroundActor
    func testAuthenticationAndModelVersionFailuresCannotRestartCoalescedLocalWork() async throws {
        for error: CloudKitSynchronizer.SyncError in [.notAuthenticated, .higherModelVersionFound] {
            try await requireNoCoalescedFailureRetry(error)
        }
    }

    @BigSyncBackgroundActor
    func testMutationBudgetAndSemanticStopsCannotRestartCoalescedLocalWork() async throws {
        let failures: [Error] = [
            BigSyncHandledMutationRetryError.generationBudgetExceeded(.init(
                recordID: .init(recordName: "pending"), generation: "g1"
            )),
            BigSyncHandledMutationRetryError.drainBudgetExceeded,
            BigSyncSemanticUploadConflictError(recordNames: ["pending"]),
        ]
        for error in failures {
            try await requireNoCoalescedFailureRetry(error)
        }
    }

    @BigSyncBackgroundActor
    func testOrdinaryLocalFailureRetainsCoalescedFollowupAttempt() async throws {
        try await withFixture { sync, _, _, _ in
            sync.syncing = true
            sync.synchronizationDrainIsActive = true
            sync.synchronizationRequestedWhileRunning = true
            let attempt = sync.synchronizationAttemptID
            await sync.failSynchronization(error: SyncPhaseSwiftFailure.rejected, for: attempt)
            XCTAssertNotEqual(sync.synchronizationAttemptID, attempt)
            XCTAssertTrue(sync.syncing)
            XCTAssertNotNil(sync.synchronizationTask)
            // withFixture cancels and joins this newly admitted attempt.
        }
    }

    @BigSyncBackgroundActor
    func testInboundBoundaryChangeRetainsCoalescedFollowupAttempt() async throws {
        try await withFixture { sync, _, _, _ in
            sync.syncing = true
            sync.synchronizationDrainIsActive = true
            sync.synchronizationRequestedWhileRunning = true
            let attempt = sync.synchronizationAttemptID
            await sync.failSynchronization(error: CloudKitSynchronizer.SyncError.inboundBoundaryChanged,
                for: attempt)
            XCTAssertNotEqual(sync.synchronizationAttemptID, attempt)
            XCTAssertTrue(sync.syncing)
            XCTAssertNotNil(sync.synchronizationTask)
        }
    }
}


// Runtime synchronizer histories with controlled protocol adapters. These do
// not establish native CloudKit, Realm persistence, or signed release evidence.
extension SyncPhaseAttemptOwnershipTests {
    @BigSyncBackgroundActor
    private func lossFailure(reset: Bool = false, sibling: CKError? = nil,
                             deadline: Any? = nil, malformed: Bool = false) -> NSError {
        var info = [String: Any]()
        if reset { info[CKErrorUserDidResetEncryptedDataKey] = true }
        if let deadline { info[CKErrorRetryAfterKey] = deadline }
        if malformed {
            info[NSMultipleUnderlyingErrorsKey] = [sibling as Any, "bad"] as [Any]
        } else if let sibling { info[NSUnderlyingErrorKey] = sibling }
        return CKError(.zoneNotFound, userInfo: info) as NSError
    }

    @BigSyncBackgroundActor
    private func requireSetupBlocked(_ error: NSError, encrypted: Bool = false) async throws {
        try await withFixture { sync, adapter, probe, transport in
            await transport.failZoneFetch(error)
            var failure: Error?
            var calls = 0
            let accountCalls = probe.accountIdentifierCalls
            try await sync.setupRecordZoneID(adapter.recordZoneID,
                attemptID: sync.synchronizationAttemptID) { calls += 1; failure = $0 }
            XCTAssertEqual(calls, 1)
            let delivered = try XCTUnwrap(failure)
            let original = CloudKitRetryConstraints(error)
            let retained = CloudKitRetryConstraints(delivered)
            XCTAssertEqual(retained.serverMinimum, original.serverMinimum)
            XCTAssertEqual(retained.hasRetryDirective, original.hasRetryDirective)
            XCTAssertEqual(retained.requestsTokenRecovery, original.requestsTokenRecovery)
            XCTAssertEqual(retained.isErrorGraphComplete, original.isErrorGraphComplete)
            let saves = await transport.zoneSaveCount
            XCTAssertEqual(saves, 0)
            if original.blocksAccountOperations {
                // Only the pre-transport account validation is permitted.
                XCTAssertEqual(probe.accountIdentifierCalls - accountCalls, 1)
            }
            if encrypted {
                let context = try XCTUnwrap(sync.activeRunContext)
                XCTAssertTrue(try sync.hasPendingEncryptedDataResetRecovery(context: context))
                XCTAssertEqual((delivered as? ChangeFeedMigrationError)?.deletionKind, .encryptedDataReset)
            }
        }
    }

    @BigSyncBackgroundActor
    func testMissingZoneDeadlineDoesNotCreateZone() async throws { try await requireSetupBlocked(lossFailure(deadline: 137)) }
    @BigSyncBackgroundActor
    func testMissingZoneMalformedRetryDirectiveDoesNotCreateZone() async throws {
        try await requireSetupBlocked(lossFailure(deadline: "malformed"))
    }
    @BigSyncBackgroundActor
    func testMissingZoneTransientSiblingDoesNotCreateZone() async throws { try await requireSetupBlocked(lossFailure(sibling: CKError(.networkFailure))) }
    @BigSyncBackgroundActor
    func testMissingZoneTokenExpiryDoesNotCreateZone() async throws { try await requireSetupBlocked(lossFailure(sibling: CKError(.changeTokenExpired))) }
    @BigSyncBackgroundActor
    func testMissingZoneAccountStopDoesNotAskForAccountAgain() async throws { try await requireSetupBlocked(lossFailure(sibling: CKError(.notAuthenticated))) }
    @BigSyncBackgroundActor
    func testMissingZoneMalformedGraphDoesNotCreateZone() async throws { try await requireSetupBlocked(lossFailure(sibling: CKError(.networkFailure), malformed: true)) }
    @BigSyncBackgroundActor
    func testEncryptedResetConversionRetainsDeadline() async throws { try await requireSetupBlocked(lossFailure(reset: true, deadline: 137), encrypted: true) }
    @BigSyncBackgroundActor
    func testEncryptedResetConversionRetainsTransientSibling() async throws { try await requireSetupBlocked(lossFailure(reset: true, sibling: CKError(.zoneBusy)), encrypted: true) }
    @BigSyncBackgroundActor
    func testEncryptedResetConversionRetainsTokenExpiry() async throws { try await requireSetupBlocked(lossFailure(reset: true, sibling: CKError(.changeTokenExpired)), encrypted: true) }

    @BigSyncBackgroundActor
    func testUnconstrainedMissingZoneStillCreatesExactlyOnce() async throws {
        try await withFixture { sync, adapter, _, transport in
            await transport.failZoneFetch(lossFailure())
            var failure: Error?
            try await sync.setupRecordZoneID(adapter.recordZoneID,
                attemptID: sync.synchronizationAttemptID) { failure = $0 }
            XCTAssertNil(failure)
            let saves = await transport.zoneSaveCount
            XCTAssertEqual(saves, 1)
            XCTAssertTrue(try sync.configuredZoneIsEstablished(adapter.recordZoneID))
        }
    }

    @BigSyncBackgroundActor
    func testForeignFetchedZoneCannotEstablishOrCreateRequestedZone() async throws {
        try await withFixture { sync, adapter, _, transport in
            let requested = adapter.recordZoneID
            let foreign = CKRecordZone.ID(zoneName: requested.zoneName, ownerName: "another-owner")
            await transport.returnZone(foreign)
            var failure: Error?
            try await sync.setupRecordZoneID(requested,
                attemptID: sync.synchronizationAttemptID) { failure = $0 }

            XCTAssertEqual((failure as? CocoaError)?.code, .coderValueNotFound)
            XCTAssertFalse(try sync.configuredZoneIsEstablished(requested))
            XCTAssertFalse(try sync.configuredZoneIsEstablished(foreign))
            let fetches = await transport.zoneFetchCount
            let saves = await transport.zoneSaveCount
            XCTAssertEqual(fetches, 1)
            XCTAssertEqual(saves, 0)

            await transport.returnZone(requested)
            try await sync.setupRecordZoneID(requested,
                attemptID: sync.synchronizationAttemptID) { failure = $0 }
            XCTAssertNil(failure)
            XCTAssertTrue(try sync.configuredZoneIsEstablished(requested))
            let finalSaves = await transport.zoneSaveCount
            XCTAssertEqual(finalSaves, 0)
        }
    }

    @BigSyncBackgroundActor
    private func requireResetBackoff(_ error: NSError, token: Bool = false) async throws {
        try await withFixture { sync, adapter, _, transport in
            let context = try XCTUnwrap(sync.activeRunContext)
            let start = Date()
            let lifecycle = try XCTUnwrap(sync.applyCloudKitLoss(error: error,
                defaultZoneID: adapter.recordZoneID, context: context))
            await sync.failSynchronization(error: lifecycle, for: sync.synchronizationAttemptID)
            let deadline = try XCTUnwrap(sync.retrySleepUntil)
            let minimum = CloudKitRetryConstraints(error).serverMinimum ?? CloudKitRetryBackoff.initialFallbackDelay
            XCTAssertGreaterThanOrEqual(deadline.timeIntervalSince(start), minimum)
            if token { XCTAssertTrue(try sync.hasPendingEncryptedDataResetRecovery(context: context)) }
            let saves = await transport.zoneSaveCount
            let mutations = await transport.recordMutationCount
            XCTAssertEqual(saves, 0); XCTAssertEqual(mutations, 0)
            let retry = try XCTUnwrap(sync.synchronizationTask)
            retry.cancel(); await retry.value
        }
    }
    @BigSyncBackgroundActor
    func testConvertedEncryptedResetUsesServerRetryFloor() async throws { try await requireResetBackoff(lossFailure(reset: true, deadline: 137)) }
    @BigSyncBackgroundActor
    func testMalformedRetryDirectiveKeepsEncryptedResetIntentWithoutRetrying() async throws {
        try await withFixture { sync, adapter, _, transport in
            let context = try XCTUnwrap(sync.activeRunContext)
            let original = lossFailure(reset: true, deadline: "malformed")
            await transport.failZoneFetch(original)
            var delivered: Error?
            try await sync.setupRecordZoneID(adapter.recordZoneID,
                attemptID: context.attemptID) { delivered = $0 }
            let failure = try XCTUnwrap(delivered)
            XCTAssertTrue(CloudKitRetryConstraints(failure).hasRetryDirective)
            XCTAssertTrue(try sync.hasPendingEncryptedDataResetRecovery(context: context))
            XCTAssertEqual((failure as? ChangeFeedMigrationError)?.deletionKind, .encryptedDataReset)
            sync.syncing = true
            sync.synchronizationDrainIsActive = true
            await sync.failSynchronization(error: failure, for: context.attemptID)
            XCTAssertNil(sync.synchronizationTask)
            XCTAssertNil(sync.retrySleepUntil)
            if sync.synchronizationTask != nil { sync.cancelSynchronization() }
            let requests = await transport.databaseFetchCount
            XCTAssertEqual(requests, 0)
        }
    }
    @BigSyncBackgroundActor
    func testConvertedEncryptedResetUsesTransientBackoff() async throws { try await requireResetBackoff(lossFailure(reset: true, sibling: CKError(.networkFailure))) }
    @BigSyncBackgroundActor
    func testConvertedEncryptedResetTokenAndDeadlinePreserveRecovery() async throws { try await requireResetBackoff(lossFailure(reset: true, sibling: CKError(.changeTokenExpired), deadline: 137), token: true) }

    private enum HeldLossInterruption: Equatable { case account, cancellation, attempt, context, none }
    @BigSyncBackgroundActor
    private func requireHeldUploadLoss(deleting: Bool, interruption: HeldLossInterruption,
                                       stop: Bool = false, reset: Bool = false) async throws {
        try await withFixture { sync, adapter, probe, transport in
            probe.uploadsPending = !deleting; probe.deletionsPending = deleting
            let entered = expectation(description: "mutation held before throwing")
            let gate = SyncPhaseGate()
            let originalContext = try XCTUnwrap(sync.activeRunContext)
            let failure = stop ? CKError(.notAuthenticated) as NSError
                : (reset ? lossFailure(reset: true, deadline: 137) : CKError(.userDeletedZone) as NSError)
            await transport.holdMutationFailure(failure, entered: entered, gate: gate)
            let operation = Task { @BigSyncBackgroundActor () -> Error? in
                do { try await sync.uploadChanges(); return nil }
                catch { return error }
            }
            await fulfillment(of: [entered], timeout: 5)
            let accountsAtThrow = probe.accountIdentifierCalls
            let store = try XCTUnwrap(sync.keyValueStore as? SyncPhaseStore)
            let persistedBefore = NSArray(array: store.persistedPropertyLists)
            switch interruption {
            case .account: probe.currentAccount = "replacement-account"
            case .cancellation: operation.cancel()
            case .attempt: sync.synchronizationAttemptID = UUID()
            case .context:
                sync.activeRunContext = .init(attemptID: originalContext.attemptID,
                    runID: originalContext.runID, accountIdentifier: "replacement-account",
                    accountScopeIdentifier: CloudKitSynchronizer.accountScopeIdentifier(for: "replacement-account"))
            case .none: break
            }
            await gate.open()
            let outcome = await operation.value
            if interruption != .none {
                XCTAssertNotNil(outcome)
                if interruption == .cancellation {
                    XCTAssertTrue(outcome is CancellationError,
                        "Caller cancellation must cancel the captured mutation task")
                }
                XCTAssertEqual(NSArray(array: store.persistedPropertyLists), persistedBefore,
                    "Neither originating nor replacement account may acquire lifecycle evidence")
                XCTAssertNil(try sync.configuredZoneTerminalState(adapter.recordZoneID))
                XCTAssertFalse(try sync.hasPendingEncryptedDataResetRecovery(context: originalContext))
                if interruption != .account { XCTAssertEqual(probe.accountIdentifierCalls, accountsAtThrow) }
            } else if stop {
                XCTAssertEqual(probe.accountIdentifierCalls, accountsAtThrow)
                XCTAssertNil(try sync.configuredZoneTerminalState(adapter.recordZoneID))
                XCTAssertTrue(sync.cancelledDueToUnauthentication)
            } else {
                XCTAssertEqual(try sync.configuredZoneTerminalState(adapter.recordZoneID)?.deletionKind,
                               reset ? .encryptedDataReset : .deleted)
            }
            XCTAssertTrue(probe.uploadsPending || probe.deletionsPending)
            let calls = await transport.recordMutationCount
            let deletes = await transport.zoneDeleteCount
            XCTAssertEqual(calls, 1); XCTAssertEqual(deletes, 0)
        }
    }
    @BigSyncBackgroundActor
    func testHeldThrownSaveLossRejectsFreshAccountReplacement() async throws { try await requireHeldUploadLoss(deleting: false, interruption: .account) }
    @BigSyncBackgroundActor
    func testHeldThrownDeletionLossRejectsFreshAccountReplacement() async throws { try await requireHeldUploadLoss(deleting: true, interruption: .account) }
    @BigSyncBackgroundActor
    func testHeldThrownSaveResetRejectsFreshAccountReplacement() async throws { try await requireHeldUploadLoss(deleting: false, interruption: .account, reset: true) }
    @BigSyncBackgroundActor
    func testHeldThrownDeletionResetRejectsFreshAccountReplacement() async throws { try await requireHeldUploadLoss(deleting: true, interruption: .account, reset: true) }
    @BigSyncBackgroundActor
    func testHeldThrownSaveLossRejectsCancellation() async throws { try await requireHeldUploadLoss(deleting: false, interruption: .cancellation) }
    @BigSyncBackgroundActor
    func testHeldThrownDeletionLossRejectsCancellation() async throws { try await requireHeldUploadLoss(deleting: true, interruption: .cancellation) }
    @BigSyncBackgroundActor
    func testHeldThrownSaveLossRejectsAttemptReplacement() async throws { try await requireHeldUploadLoss(deleting: false, interruption: .attempt) }
    @BigSyncBackgroundActor
    func testHeldThrownDeletionLossRejectsAttemptReplacement() async throws { try await requireHeldUploadLoss(deleting: true, interruption: .attempt) }
    @BigSyncBackgroundActor
    func testHeldThrownSaveLossRejectsContextReplacement() async throws { try await requireHeldUploadLoss(deleting: false, interruption: .context) }
    @BigSyncBackgroundActor
    func testHeldThrownDeletionLossRejectsContextReplacement() async throws { try await requireHeldUploadLoss(deleting: true, interruption: .context) }
    @BigSyncBackgroundActor
    func testThrownSaveAccountStopDoesNotRevalidateAccount() async throws { try await requireHeldUploadLoss(deleting: false, interruption: .none, stop: true) }
    @BigSyncBackgroundActor
    func testThrownDeletionAccountStopDoesNotRevalidateAccount() async throws { try await requireHeldUploadLoss(deleting: true, interruption: .none, stop: true) }
    @BigSyncBackgroundActor
    func testCurrentThrownSaveLossStillPersistsTerminalState() async throws { try await requireHeldUploadLoss(deleting: false, interruption: .none) }
    @BigSyncBackgroundActor
    func testCurrentThrownDeletionLossStillPersistsTerminalState() async throws { try await requireHeldUploadLoss(deleting: true, interruption: .none) }
}


extension SyncPhaseAttemptOwnershipTests {
    private enum LossCallsite: Equatable { case database, zonePage, zoneSave }
    @BigSyncBackgroundActor
    private func requireConstrainedCallsite(_ route: LossCallsite, token: Bool = false,
                                           transient: Bool = false, reset: Bool = true,
                                           bootstrap: Bool = false, malformedDeadline: Bool = false) async throws {
        try await withFixture(migrating: bootstrap) { sync, adapter, probe, transport in
            let context = try XCTUnwrap(sync.activeRunContext)
            if bootstrap {
                if reset { try sync.requestChangeFeedRecovery(context: context, mode: .encryptedDataReset) }
                try await sync.beginChangeFeedMigrationIfNeeded(context: context)
            }
            let deadline: Any? = malformedDeadline ? ("malformed" as Any) : (transient || token ? nil : 137)
            let error = lossFailure(reset: reset,
                sibling: token ? CKError(.changeTokenExpired) : (transient ? CKError(.networkFailure) : nil),
                deadline: deadline)
            var failure: Error?
            switch route {
            case .database:
                await transport.failDatabase(error)
                do { _ = try await sync.fetchDatabaseChanges() } catch { failure = error }
            case .zonePage:
                await transport.failZonePage(error)
                do { try await sync.fetchZoneChanges([adapter.recordZoneID]) } catch { failure = error }
            case .zoneSave:
                await transport.failZoneFetch(lossFailure())
                await transport.failZoneSave(error)
                try await sync.setupRecordZoneID(adapter.recordZoneID,
                    attemptID: sync.synchronizationAttemptID) { failure = $0 }
            }
            let retained = CloudKitRetryConstraints(try XCTUnwrap(failure))
            XCTAssertTrue(retained.isErrorGraphComplete)
            XCTAssertEqual(retained.serverMinimum, CloudKitRetryConstraints(error).serverMinimum)
            XCTAssertEqual(retained.requestsTokenRecovery, token)
            XCTAssertEqual(retained.requiresDeferredRetry, transient || (!token && !malformedDeadline))
            XCTAssertEqual(retained.hasRetryDirective, deadline != nil)
            let mutations = await transport.recordMutationCount
            let deletes = await transport.zoneDeleteCount
            let saves = await transport.zoneSaveCount
            XCTAssertEqual(mutations, 0); XCTAssertEqual(deletes, 0)
            XCTAssertEqual(saves, route == .zoneSave ? 1 : 0)
            XCTAssertEqual(probe.persistenceCount, 0)
            if reset { XCTAssertTrue(try sync.hasPendingEncryptedDataResetRecovery(context: context)) }
        }
    }
    @BigSyncBackgroundActor
    func testDatabaseResetConversionPreservesDeadline() async throws { try await requireConstrainedCallsite(.database) }
    @BigSyncBackgroundActor
    func testDatabaseResetConversionPreservesTransientSibling() async throws { try await requireConstrainedCallsite(.database, transient: true) }
    @BigSyncBackgroundActor
    func testDatabaseResetConversionPreservesTokenExpiry() async throws { try await requireConstrainedCallsite(.database, token: true) }
    @BigSyncBackgroundActor
    func testZonePageResetConversionPreservesDeadline() async throws { try await requireConstrainedCallsite(.zonePage) }
    @BigSyncBackgroundActor
    func testZonePageResetConversionPreservesTransientSibling() async throws { try await requireConstrainedCallsite(.zonePage, transient: true) }
    @BigSyncBackgroundActor
    func testZonePageResetConversionPreservesTokenExpiry() async throws { try await requireConstrainedCallsite(.zonePage, token: true) }
    @BigSyncBackgroundActor
    func testZoneSaveResetConversionPreservesDeadline() async throws { try await requireConstrainedCallsite(.zoneSave) }
    @BigSyncBackgroundActor
    func testZoneSaveResetConversionPreservesTransientSibling() async throws { try await requireConstrainedCallsite(.zoneSave, transient: true) }
    @BigSyncBackgroundActor
    func testZoneSaveResetConversionPreservesTokenExpiry() async throws { try await requireConstrainedCallsite(.zoneSave, token: true) }
    @BigSyncBackgroundActor
    func testMissingBootstrapPageCannotConsumeDeadline() async throws { try await requireConstrainedCallsite(.zonePage, reset: false, bootstrap: true) }
    @BigSyncBackgroundActor
    func testMissingBootstrapPageCannotConsumeMalformedRetryDirective() async throws {
        try await requireConstrainedCallsite(.zonePage, reset: false, bootstrap: true, malformedDeadline: true)
    }
    @BigSyncBackgroundActor
    func testMissingBootstrapPageCannotConsumeTransientSibling() async throws { try await requireConstrainedCallsite(.zonePage, transient: true, reset: false, bootstrap: true) }
    @BigSyncBackgroundActor
    func testMissingBootstrapPageCannotConsumeTokenExpiry() async throws { try await requireConstrainedCallsite(.zonePage, token: true, reset: false, bootstrap: true) }

    @BigSyncBackgroundActor
    func testRecordFailureCannotCompleteBootstrapAsMissingZone() async throws {
        for includesPermissionFailure in [false, true] {
            try await withFixture(migrating: true) { sync, adapter, probe, transport in
                let context = try XCTUnwrap(sync.activeRunContext)
                try await sync.beginChangeFeedMigrationIfNeeded(context: context)
                let zoneID = adapter.recordZoneID
                let present = CKRecord.ID(recordName: "present", zoneID: zoneID)
                let missing = CKRecord.ID(recordName: "missing", zoneID: zoneID)
                var modifications: [CKRecord.ID: Result<CKRecord, Error>] = [
                    present: .success(CKRecord(recordType: "SyncPhaseFixture", recordID: present)),
                    missing: .failure(CKError(.zoneNotFound)),
                ]
                if includesPermissionFailure {
                    let denied = CKRecord.ID(recordName: "denied", zoneID: zoneID)
                    modifications[denied] = .failure(CKError(.permissionFailure))
                }
                await transport.returnZonePageModifications(modifications)

                do {
                    _ = try await sync.fetchDatabaseChanges()
                    XCTFail("A failed record-zone page cannot return a database cursor")
                } catch {
                    let constraints = CloudKitRetryConstraints(error)
                    XCTAssertTrue(constraints.codes.contains(.zoneNotFound))
                    XCTAssertEqual(constraints.codes.contains(.permissionFailure), includesPermissionFailure)
                }
                let pageCount = await transport.zonePageCount
                XCTAssertEqual(pageCount, 1)
                XCTAssertEqual(probe.persistenceCount, 0)
                XCTAssertNil(try sync.configuredZoneTerminalState(zoneID))
            }
        }
    }

    @BigSyncBackgroundActor
    func testConstrainedRecordMissCannotPermanentlyDisableEstablishedZone() async throws {
        try await withFixture { sync, adapter, _, _ in
            let context = try XCTUnwrap(sync.activeRunContext)
            let zone = adapter.recordZoneID
            try sync.markConfiguredZoneEstablished(zone, accountScopeIdentifier: context.accountScopeIdentifier)
            let error = CKError(.partialFailure, userInfo: [CKPartialErrorsByItemIDKey: [
                CKRecord.ID(recordName: "miss", zoneID: zone): CKError(.zoneNotFound),
                CKRecord.ID(recordName: "retry", zoneID: zone): CKError(.networkFailure),
            ]])
            let failure = try XCTUnwrap(sync.applyCloudKitLoss(error: error, defaultZoneID: zone, context: context))
            XCTAssertTrue(CloudKitRetryConstraints(failure).requiresDeferredRetry)
            XCTAssertNil(try sync.configuredZoneTerminalState(zone))
            XCTAssertTrue(try sync.configuredZoneIsEstablished(zone))

            // A subsequent authoritative miss must still prevent recreation.
            XCTAssertNotNil(sync.applyCloudKitLoss(error: CKError(.zoneNotFound), defaultZoneID: zone, context: context))
            XCTAssertEqual(try sync.configuredZoneTerminalState(zone)?.deletionKind, .unknown)
        }
    }

    @BigSyncBackgroundActor
    func testExpiredHistoryResponseFromReplacedAccountCannotResetCursors() async throws {
        for database in [true, false] {
            try await withFixture { sync, adapter, probe, transport in
                let original = DatabaseChangeCursor(serializedData: Data("before-switch".utf8))
                sync.serverChangeToken = original
                try sync.persistDatabaseToken(original)
                await transport.observeFailures { @BigSyncBackgroundActor in
                    probe.currentAccount = "replacement-account"
                }
                let expired = CKError(.changeTokenExpired) as NSError
                do {
                    if database {
                        await transport.failDatabase(expired)
                        _ = try await sync.fetchDatabaseChanges()
                    } else {
                        await transport.failZonePage(expired)
                        try await sync.fetchZoneChanges([adapter.recordZoneID])
                    }
                    XCTFail("Expired response must fail")
                } catch {
                    let constraints = CloudKitRetryConstraints(error)
                    XCTAssertTrue(constraints.containsAccountChange)
                    XCTAssertTrue(constraints.requestsTokenRecovery)
                    await sync.failSynchronization(error: error, for: sync.synchronizationAttemptID)
                }
                XCTAssertEqual(try sync.readStoredDatabaseTokenDurably(), original)
                XCTAssertTrue(probe.savedTokens.isEmpty)
            }
        }
    }

    @BigSyncBackgroundActor
    func testDatabaseContinuationCycleCannotApplyDeletion() async throws {
        try await checkDatabaseCycle(moreComing: true)
        try await checkDatabaseCycle(moreComing: false)
    }

    @BigSyncBackgroundActor
    private func checkDatabaseCycle(moreComing: Bool) async throws {
        try await withFixture { sync, adapter, _, transport in
            let zone = adapter.recordZoneID
            let first = DatabaseChangeCursor(serializedData: Data("first".utf8))
            let next = DatabaseChangeCursor(serializedData: Data("next".utf8))
            sync.serverChangeToken = first
            await transport.returnDatabasePages([
                .init(cursor: next, changedZoneIDs: [], deletions: [], moreComing: true),
                .init(cursor: first, changedZoneIDs: [], deletions: [.init(zoneID: zone, kind: .deleted)], moreComing: moreComing),
            ])
            do {
                _ = try await sync.fetchDatabaseChanges()
                XCTFail("Database continuation returned to its starting point")
            } catch let error as CloudKitPaginationError {
                XCTAssertEqual(error, .databaseCursorDidNotAdvance)
            }
            let requests = await transport.databaseFetchCount
            XCTAssertEqual(requests, 2)
            XCTAssertNil(try sync.configuredZoneTerminalState(zone))
        }
    }

    @BigSyncBackgroundActor
    func testZoneContinuationCycleStopsBeforeReimportingAPage() async throws {
        try await checkZoneCycle(moreComing: true)
        try await checkZoneCycle(moreComing: false)
    }

    @BigSyncBackgroundActor
    private func checkZoneCycle(moreComing: Bool) async throws {
        try await withFixture { sync, adapter, probe, transport in
            let zone = adapter.recordZoneID
            let first = try XCTUnwrap(sync.activeZoneTokens[zone])
            let next = RecordZoneChangeCursor(serializedData: Data("next".utf8))
            let record = CKRecord(recordType: "SyncPhaseFixture", recordID: .init(recordName: "cycle", zoneID: zone))
            await transport.returnZonePages([
                .init(cursor: next, records: [record], deletedRecordIDs: [], moreComing: true),
                .init(cursor: first, records: [record], deletedRecordIDs: [], moreComing: moreComing),
                .init(cursor: next, records: [], deletedRecordIDs: [], moreComing: false),
            ])
            do {
                try await sync.fetchZoneChanges([zone])
                XCTFail("Zone continuation returned to its starting point")
            } catch let error as CloudKitPaginationError {
                XCTAssertEqual(error, .recordZoneCursorDidNotAdvance)
            }
            XCTAssertEqual(probe.liveImportCount, 1)
            XCTAssertEqual(probe.savedTokens, [next])
            XCTAssertEqual(sync.activeZoneTokens[zone], next)
        }
    }

    @BigSyncBackgroundActor
    func testDatabasePageWithUnusableContinuationCannotApplyZoneDeletion() async throws {
        for (returnedCursorIsEmpty, moreComing) in [(false, true), (true, true), (true, false)] {
            try await withFixture { sync, adapter, _, transport in
                let original = DatabaseChangeCursor(serializedData: Data("committed-db".utf8))
                let returned = returnedCursorIsEmpty
                    ? DatabaseChangeCursor(serializedData: Data())
                    : original
                let zone = adapter.recordZoneID
                sync.serverChangeToken = original
                try sync.persistDatabaseToken(original)
                await transport.returnDatabasePages([
                    .init(cursor: returned, changedZoneIDs: [],
                          deletions: [.init(zoneID: zone, kind: .deleted)], moreComing: moreComing),
                ])

                do {
                    _ = try await sync.fetchDatabaseChanges()
                    XCTFail("An invalid database continuation cannot yield a cursor")
                } catch let error as CloudKitPaginationError {
                    XCTAssertEqual(error, .databaseCursorDidNotAdvance)
                }
                let requests = await transport.databaseFetchCount
                XCTAssertEqual(requests, 1)
                XCTAssertEqual(try sync.readStoredDatabaseTokenDurably(), original)
                XCTAssertNil(try sync.configuredZoneTerminalState(zone))
            }
        }
    }

    @BigSyncBackgroundActor
    func testRecordZoneContinuationKeepsOnlyThePriorCommittedPage() async throws {
        for (returnedCursorIsEmpty, moreComing) in [(false, true), (true, true), (true, false)] {
            try await withFixture { sync, adapter, probe, transport in
                let zone = adapter.recordZoneID
                let committed = RecordZoneChangeCursor(serializedData: Data("first-page".utf8))
                let invalid = returnedCursorIsEmpty
                    ? RecordZoneChangeCursor(serializedData: Data())
                    : committed
                func record(_ name: String) -> CKRecord {
                    CKRecord(recordType: "SyncPhaseFixture", recordID: .init(recordName: name, zoneID: zone))
                }
                await transport.returnZonePages([
                    .init(cursor: committed, records: [record("first")], deletedRecordIDs: [], moreComing: true),
                    .init(cursor: invalid, records: [record("stalled")], deletedRecordIDs: [], moreComing: moreComing),
                    .init(cursor: committed, records: [], deletedRecordIDs: [], moreComing: false),
                ])

                do {
                    try await sync.fetchZoneChanges([zone])
                    XCTFail("An invalid zone continuation cannot complete")
                } catch let error as CloudKitPaginationError {
                    XCTAssertEqual(error, .recordZoneCursorDidNotAdvance)
                }
                let requests = await transport.zonePageCount
                XCTAssertEqual(requests, 2)
                XCTAssertEqual(probe.liveImportCount, 1)
                XCTAssertEqual(probe.persistenceCount, 1)
                XCTAssertEqual(probe.savedTokens, [committed])
                XCTAssertEqual(sync.activeZoneTokens[zone], committed)
            }
        }
    }

    @BigSyncBackgroundActor
    func testTerminalRecordZonePageMayReturnTheRequestedCursor() async throws {
        try await withFixture { sync, adapter, _, transport in
            let zone = adapter.recordZoneID
            let cursor = try XCTUnwrap(sync.activeZoneTokens[zone])
            await transport.returnZonePages([
                .init(cursor: cursor, records: [], deletedRecordIDs: [], moreComing: false),
            ])

            try await sync.fetchZoneChanges([zone])

            let requests = await transport.zonePageCount
            XCTAssertEqual(requests, 1)
            XCTAssertEqual(sync.activeZoneTokens[zone], cursor)
        }
    }

    @BigSyncBackgroundActor
    func testAccountRevocationInsideStoreCommitStopsMigrationBeforeReset() async throws {
        let store = SyncPhaseStore()
        try await withFixture(migrating: true, store: store) { sync, adapter, probe, _ in
            let context = try XCTUnwrap(sync.activeRunContext)
            let fence = sync.accountScopeAuthorityFence
            probe.onReadEstablishedServerEvidence = { true }
            // Exercise the synchronous notification observer's fence directly.
            // The store has already committed the old account's scoped marker.
            store.onZoneLifecycleWrite = { fence.poison() }
            try await Self.expectCancellation {
                try await sync.beginChangeFeedMigrationIfNeeded(context: context)
            }
            XCTAssertTrue(fence.rejectsAuthority)
            XCTAssertTrue(try sync.configuredZoneIsEstablished(adapter.recordZoneID))
            XCTAssertTrue(probe.savedTokens.isEmpty)
        }
    }

    @BigSyncBackgroundActor
    func testRejectedWorkerAdmissionDoesNotStartOrJoinDrain() async throws {
        try await withFixture { sync, _, probe, _ in
            let attempt = sync.synchronizationAttemptID
            try await Self.expectCancellation {
                _ = try await sync.synchronize(failureHandler: nil, admitRequest: { false })
            }
            XCTAssertFalse(sync.syncing)
            XCTAssertFalse(sync.synchronizationDrainIsActive)
            XCTAssertEqual(sync.synchronizationAttemptID, attempt)
            XCTAssertEqual(probe.accountIdentifierCalls, 0)
        }
    }

    @BigSyncBackgroundActor
    func testAccountPoisonDuringLifecycleReadCannotPublishEstablishment() async throws {
        let store = SyncPhaseStore()
        try await withFixture(migrating: true, store: store) { sync, adapter, probe, _ in
            let context = try XCTUnwrap(sync.activeRunContext)
            let fence = sync.accountScopeAuthorityFence
            probe.onReadEstablishedServerEvidence = {
                store.onZoneLifecycleRead = { fence.poison() }
                return true
            }
            try await Self.expectCancellation {
                try await sync.beginChangeFeedMigrationIfNeeded(context: context)
            }
            XCTAssertTrue(fence.rejectsAuthority)
            XCTAssertFalse(try sync.configuredZoneIsEstablished(adapter.recordZoneID))
            XCTAssertTrue(probe.savedTokens.isEmpty)
        }
    }

    @BigSyncBackgroundActor
    func testRevokedMigrationCannotMarkZoneEstablishedFromLateAdapterEvidence() async throws {
        try await withFixture(migrating: true) { sync, adapter, probe, _ in
            let context = try XCTUnwrap(sync.activeRunContext)
            let evidenceRequested = expectation(description: "migration awaits zone evidence")
            let release = SyncPhaseGate()
            probe.onReadEstablishedServerEvidence = {
                evidenceRequested.fulfill()
                await release.wait()
                return true
            }
            let migration = Task { @BigSyncBackgroundActor in
                try await sync.beginChangeFeedMigrationIfNeeded(context: context)
            }

            await fulfillment(of: [evidenceRequested], timeout: 2)
            sync.accountScopeAuthorityFence.poison()
            await release.open()
            try await Self.expectCancellation { try await migration.value }

            XCTAssertFalse(try sync.configuredZoneIsEstablished(adapter.recordZoneID))
            XCTAssertTrue(probe.savedTokens.isEmpty)
        }
    }

    @BigSyncBackgroundActor
    func testMismatchedSameZoneRecordCannotImportPageOrAdvanceCursor() async throws {
        try await withFixture(migrating: true) { sync, adapter, probe, transport in
            let context = try XCTUnwrap(sync.activeRunContext)
            try await sync.beginChangeFeedMigrationIfNeeded(context: context)
            let zone = adapter.recordZoneID
            let expected = CKRecord.ID(recordName: "expected", zoneID: zone)
            let unexpected = CKRecord.ID(recordName: "unexpected", zoneID: zone)
            let valid = CKRecord.ID(recordName: "valid", zoneID: zone)
            let previous = await adapter.serverChangeToken
            let tokenWrites = probe.savedTokens
            await transport.returnZonePageModifications([
                expected: .success(CKRecord(recordType: "SyncPhaseFixture", recordID: unexpected)),
                valid: .success(CKRecord(recordType: "SyncPhaseFixture", recordID: valid)),
            ])

            do {
                _ = try await sync.fetchDatabaseChanges()
                XCTFail("An invalid zone page cannot return a database cursor")
            } catch let error as CKError {
                XCTAssertEqual(error.code, .partialFailure)
                let items = try XCTUnwrap(error.userInfo[CKPartialErrorsByItemIDKey] as? [CKRecord.ID: NSError])
                XCTAssertEqual(Set(items.keys), [expected])
            }
            XCTAssertEqual(probe.liveImportCount, 0)
            XCTAssertEqual(probe.persistenceCount, 0)
            XCTAssertEqual(sync.activeZoneTokens[zone], previous)
            XCTAssertEqual(probe.savedTokens, tokenWrites)
            XCTAssertFalse(try sync.configuredZoneIsEstablished(zone))
            let pages = await transport.zonePageCount
            XCTAssertEqual(pages, 1)
        }
    }

    @BigSyncBackgroundActor
    func testMismatchedZonePageRecordPreservesSiblingAccountAndRetryConstraints() async throws {
        try await withFixture { sync, adapter, probe, transport in
            let zone = adapter.recordZoneID
            let expected = CKRecord.ID(recordName: "expected", zoneID: zone)
            let unexpected = CKRecord.ID(recordName: "unexpected", zoneID: zone)
            let account = CKRecord.ID(recordName: "account", zoneID: zone)
            let retry = CKRecord.ID(recordName: "retry", zoneID: zone)
            let previous = sync.activeZoneTokens[zone]
            await transport.returnZonePageModifications([
                expected: .success(CKRecord(recordType: "SyncPhaseFixture", recordID: unexpected)),
                account: .failure(CKError(.notAuthenticated)),
                retry: .failure(CKError(.requestRateLimited, userInfo: [CKErrorRetryAfterKey: 137])),
            ])

            let accountReads = probe.accountIdentifierCalls
            do {
                try await sync.fetchZoneChanges([zone])
                XCTFail("A page with item failures cannot publish changes")
            } catch let error as CKError {
                XCTAssertEqual(error.code, .partialFailure)
                let items = try XCTUnwrap(error.userInfo[CKPartialErrorsByItemIDKey] as? [CKRecord.ID: NSError])
                XCTAssertEqual(Set(items.keys), [expected, account, retry])
                XCTAssertEqual((items[account] as? CKError)?.code, .notAuthenticated)
                XCTAssertEqual((items[retry] as? CKError)?.code, .requestRateLimited)
                let constraints = CloudKitRetryConstraints(error)
                XCTAssertTrue(constraints.blocksAccountOperations)
                XCTAssertEqual(constraints.serverMinimum, 137)
            }
            XCTAssertEqual(probe.accountIdentifierCalls - accountReads, 1)
            XCTAssertEqual(probe.liveImportCount, 0)
            XCTAssertEqual(probe.persistenceCount, 0)
            XCTAssertEqual(sync.activeZoneTokens[zone], previous)
            XCTAssertTrue(probe.savedTokens.isEmpty)
        }
    }

    @BigSyncBackgroundActor
    func testWholeOperationMissingZoneCanCompleteBootstrap() async throws {
        try await withFixture(migrating: true) { sync, adapter, probe, transport in
            let context = try XCTUnwrap(sync.activeRunContext)
            try await sync.beginChangeFeedMigrationIfNeeded(context: context)
            await transport.failZonePage(CKError(.zoneNotFound) as NSError)

            let cursor = try await sync.fetchDatabaseChanges()
            XCTAssertEqual(cursor?.serializedData, Data("phase-db".utf8))
            let pageCount = await transport.zonePageCount
            XCTAssertEqual(pageCount, 1)
            XCTAssertEqual(probe.persistenceCount, 0)
            XCTAssertNil(try sync.configuredZoneTerminalState(adapter.recordZoneID))
        }
    }

    @BigSyncBackgroundActor
    func testRecordEncryptedResetFencesZoneWithoutCompletingBootstrap() async throws {
        try await withFixture(migrating: true) { sync, adapter, probe, transport in
            let context = try XCTUnwrap(sync.activeRunContext)
            try sync.requestChangeFeedRecovery(context: context, mode: .encryptedDataReset)
            try await sync.beginChangeFeedMigrationIfNeeded(context: context)
            let recordID = CKRecord.ID(recordName: "encrypted", zoneID: adapter.recordZoneID)
            await transport.returnZonePageModifications([recordID: .failure(lossFailure(reset: true))])

            do {
                _ = try await sync.fetchDatabaseChanges()
                XCTFail("An encrypted reset in a failed page cannot return a database cursor")
            } catch {
                XCTAssertTrue(CloudKitRetryConstraints(error).codes.contains(.zoneNotFound))
            }
            XCTAssertEqual(try sync.configuredZoneTerminalState(adapter.recordZoneID)?.deletionKind,
                           .encryptedDataReset)
            XCTAssertTrue(try sync.hasPendingEncryptedDataResetRecovery(context: context))
            XCTAssertEqual(probe.persistenceCount, 0)
        }
    }

    @BigSyncBackgroundActor
    func testEncryptedBootstrapPageCannotConsumeDeadline() async throws { try await requireConstrainedCallsite(.zonePage, bootstrap: true) }
    @BigSyncBackgroundActor
    func testEncryptedBootstrapPageCannotConsumeTransientSibling() async throws { try await requireConstrainedCallsite(.zonePage, transient: true, bootstrap: true) }
    @BigSyncBackgroundActor
    func testEncryptedBootstrapPageCannotConsumeTokenExpiry() async throws { try await requireConstrainedCallsite(.zonePage, token: true, bootstrap: true) }
}


extension SyncPhaseAttemptOwnershipTests {
    @BigSyncBackgroundActor
    private func requireConstrainedEncryptedSetup(token: Bool = false, transient: Bool = false) async throws {
        try await withFixture(migrating: true) { sync, adapter, _, transport in
            let context = try XCTUnwrap(sync.activeRunContext)
            try sync.requestChangeFeedRecovery(context: context, mode: .encryptedDataReset)
            try await sync.beginChangeFeedMigrationIfNeeded(context: context)
            let original = lossFailure(reset: true,
                sibling: token ? CKError(.changeTokenExpired) : (transient ? CKError(.networkFailure) : nil),
                deadline: token || transient ? nil : 137)
            await transport.failZoneFetch(original)
            var error: Error?
            try await sync.setupRecordZoneID(adapter.recordZoneID,
                attemptID: sync.synchronizationAttemptID) { error = $0 }
            let retained = CloudKitRetryConstraints(try XCTUnwrap(error))
            XCTAssertEqual(retained.serverMinimum, CloudKitRetryConstraints(original).serverMinimum)
            XCTAssertEqual(retained.requestsTokenRecovery, token)
            XCTAssertTrue(try sync.hasPendingEncryptedDataResetRecovery(context: context))
            let saves = await transport.zoneSaveCount
            XCTAssertEqual(saves, 0)
        }
    }
    @BigSyncBackgroundActor
    func testEncryptedBootstrapSetupCannotBypassDeadline() async throws { try await requireConstrainedEncryptedSetup() }
    @BigSyncBackgroundActor
    func testEncryptedBootstrapSetupCannotBypassTransientSibling() async throws { try await requireConstrainedEncryptedSetup(transient: true) }
    @BigSyncBackgroundActor
    func testEncryptedBootstrapSetupCannotBypassTokenExpiry() async throws { try await requireConstrainedEncryptedSetup(token: true) }
    @BigSyncBackgroundActor
    func testMalformedResetNeverPersistsRecoveryAuthorization() async throws {
        try await withFixture { sync, adapter, _, _ in
            let context = try XCTUnwrap(sync.activeRunContext)
            let error = lossFailure(reset: true, sibling: CKError(.changeTokenExpired), malformed: true)
            XCTAssertNil(sync.applyCloudKitLoss(error: error, defaultZoneID: adapter.recordZoneID, context: context))
            XCTAssertFalse(try sync.hasPendingEncryptedDataResetRecovery(context: context))
            XCTAssertNil(try sync.configuredZoneTerminalState(adapter.recordZoneID))
            XCTAssertFalse(sync.shouldRetryUpload(for: error))
        }
    }
    @BigSyncBackgroundActor
    func testMalformedTerminalAndDeadlineRetainFenceWithoutRetry() async throws {
        try await withFixture { sync, adapter, _, _ in
            let context = try XCTUnwrap(sync.activeRunContext)
            let error = CKError(.zoneNotFound, userInfo: [NSMultipleUnderlyingErrorsKey:
                [CKError(.userDeletedZone), CKError(.requestRateLimited, userInfo: [CKErrorRetryAfterKey: 137]), "bad"] as [Any]])
            let lifecycle = try XCTUnwrap(sync.applyCloudKitLoss(error: error,
                defaultZoneID: adapter.recordZoneID, context: context))
            XCTAssertFalse(CloudKitRetryConstraints(lifecycle).isErrorGraphComplete)
            XCTAssertEqual(CloudKitRetryConstraints(lifecycle).serverMinimum, 137)
            await sync.failSynchronization(error: lifecycle, for: sync.synchronizationAttemptID)
            XCTAssertEqual(try sync.configuredZoneTerminalState(adapter.recordZoneID)?.deletionKind, .deleted)
            XCTAssertNil(sync.synchronizationTask)
        }
    }
}


extension SyncPhaseAttemptOwnershipTests {
    @BigSyncBackgroundActor
    private func requireReplacedDuringFailureValidation(deleting: Bool, cancel: Bool) async throws {
        try await withFixture { sync, adapter, probe, transport in
            probe.uploadsPending = !deleting; probe.deletionsPending = deleting
            let transportEntered = expectation(description: "transport entered")
            let accountEntered = expectation(description: "fresh failure validation entered")
            let gate = SyncPhaseGate()
            await transport.holdMutationFailure(CKError(.userDeletedZone) as NSError,
                entered: transportEntered, gate: gate)
            let original = try XCTUnwrap(sync.activeRunContext)
            let operation = Task { @BigSyncBackgroundActor () -> Error? in
                do { try await sync.uploadChanges(); return nil } catch { return error }
            }
            await fulfillment(of: [transportEntered], timeout: 5)
            probe.blockAccount = true; probe.accountEntered = accountEntered
            await gate.open()
            await fulfillment(of: [accountEntered], timeout: 5)
            if cancel { operation.cancel() }
            else {
                sync.synchronizationAttemptID = UUID()
                sync.activeRunContext = .init(attemptID: sync.synchronizationAttemptID,
                    runID: original.runID, accountIdentifier: original.accountIdentifier,
                    accountScopeIdentifier: original.accountScopeIdentifier)
            }
            await probe.accountGate.open()
            let error = await operation.value
            XCTAssertTrue(error is CancellationError)
            XCTAssertNil(try sync.configuredZoneTerminalState(adapter.recordZoneID))
            XCTAssertFalse(try sync.hasPendingEncryptedDataResetRecovery(context: original))
            probe.accountEntered = nil
        }
    }
    @BigSyncBackgroundActor
    func testThrownSaveFailureValidationRechecksReplacementAfterAwait() async throws { try await requireReplacedDuringFailureValidation(deleting: false, cancel: false) }
    @BigSyncBackgroundActor
    func testThrownDeletionFailureValidationRechecksReplacementAfterAwait() async throws { try await requireReplacedDuringFailureValidation(deleting: true, cancel: false) }
    @BigSyncBackgroundActor
    func testThrownSaveFailureValidationRechecksCancellationAfterAwait() async throws { try await requireReplacedDuringFailureValidation(deleting: false, cancel: true) }
    @BigSyncBackgroundActor
    func testThrownDeletionFailureValidationRechecksCancellationAfterAwait() async throws { try await requireReplacedDuringFailureValidation(deleting: true, cancel: true) }
}

// Fetch-to-terminal and bounded-error follow-up. These use the existing
// validated phase fixture; no production admission hook or Realm model is added.
private final class SyncPhaseInspectionCancellationError: NSError, @unchecked Sendable {
    init() { super.init(domain: CKErrorDomain, code: CKError.Code.zoneNotFound.rawValue, userInfo: nil) }
    required init?(coder: NSCoder) { fatalError("Fixture is not archived") }
    override var userInfo: [String: Any] {
        withUnsafeCurrentTask { $0?.cancel() }
        return [:]
    }
}

extension SyncPhaseAttemptOwnershipTests {
    private static func unexaminedPhaseError(_ cause: Error) -> NSError {
        var error = cause as NSError
        for _ in 0..<40 {
            error = NSError(domain: "UnexaminedPhaseCause", code: 1,
                userInfo: [NSUnderlyingErrorKey: error])
        }
        return error
    }

    @BigSyncBackgroundActor
    private func exerciseFetchCursorBoundary(
        downloadOnly: Bool = false, cancelFromPending: Bool? = nil,
        cancelFromCursorWrite: Bool = false
    ) async throws {
        let store = SyncPhaseStore()
        try await withFixture(store: store) { sync, adapter, probe, transport in
            let writesBefore = store.databaseTokenWrites
            let mode: CloudKitSynchronizer.SynchronizeMode = downloadOnly ? .downloadOnly : .sync
            sync.syncMode = mode
            XCTAssertEqual(sync.activeSynchronizationMode, mode)
            sync.lastUploadPerformedMutations = true
            if let cancelFromPending {
                adapter.pendingStateRead = {
                    withUnsafeCurrentTask { $0?.cancel() }
                    return cancelFromPending
                }
            }
            if cancelFromCursorWrite {
                store.onDatabaseTokenWrite = { withUnsafeCurrentTask { $0?.cancel() } }
            }
            // Bound an original-source regression before it performs the
            // unrelated full terminal publication protocol.
            probe.onProgress = { event in
                if event == "terminal-tail-start" {
                    probe.terminalBoundaryEntries += 1
                    withUnsafeCurrentTask { $0?.cancel() }
                }
            }
            let caller = Task { @BigSyncBackgroundActor in
                await sync.fetchChanges(afterUpload: true)
            }
            await caller.value
            adapter.pendingStateRead = nil
            store.onDatabaseTokenWrite = nil
            XCTAssertEqual(store.databaseTokenWrites - writesBefore, cancelFromPending == nil ? 1 : 0)
            XCTAssertEqual(probe.terminalBoundaryEntries, cancelFromPending == nil && !cancelFromCursorWrite ? 1 : 0)
            XCTAssertEqual(probe.uploadPreparationCount, 0)
            XCTAssertEqual(probe.deletionPreparationCount, 0)
            let mutations = await transport.recordMutationCount
            XCTAssertEqual(mutations, 0)
        }
    }

    @BigSyncBackgroundActor
    func testPostUploadPendingFalseCancellationCannotCommitDatabaseCursor() async throws {
        try await exerciseFetchCursorBoundary(cancelFromPending: false)
    }
    @BigSyncBackgroundActor
    func testPostUploadPendingTrueCancellationCannotStartUploadPhase() async throws {
        try await exerciseFetchCursorBoundary(cancelFromPending: true)
    }
    @BigSyncBackgroundActor
    func testPostUploadCursorWriteCancellationCannotEnterTerminalPhase() async throws {
        try await exerciseFetchCursorBoundary(cancelFromCursorWrite: true)
    }
    @BigSyncBackgroundActor
    func testDownloadOnlyCursorWriteCancellationCannotEnterTerminalPhase() async throws {
        try await exerciseFetchCursorBoundary(downloadOnly: true, cancelFromCursorWrite: true)
    }
    @BigSyncBackgroundActor
    func testHealthyPostUploadCursorStillReachesTerminalBoundary() async throws {
        try await exerciseFetchCursorBoundary()
    }
    @BigSyncBackgroundActor
    func testHealthyDownloadOnlyCursorStillReachesTerminalBoundary() async throws {
        try await exerciseFetchCursorBoundary(downloadOnly: true)
    }
    @BigSyncBackgroundActor
    func testIncompleteZoneFailureCannotAuthorizeOuterUploadRetry() async throws {
        try await withFixture { sync, _, _, _ in
            for code: CKError.Code in [.zoneNotFound, .userDeletedZone] {
                let error = CKError(code, userInfo: [
                    NSUnderlyingErrorKey: Self.unexaminedPhaseError(CKError(.notAuthenticated))
                ])
                XCTAssertFalse(CloudKitRetryConstraints(error).isErrorGraphComplete)
                XCTAssertFalse(sync.shouldRetryUpload(for: error as NSError))
            }
        }
    }
    @BigSyncBackgroundActor
    func testCompleteZoneFailureRetainsExistingOuterUploadRetryBudget() async throws {
        try await withFixture { sync, _, _, _ in
            sync.uploadRetries = 4
            XCTAssertTrue(sync.shouldRetryUpload(for: CKError(.zoneNotFound) as NSError))
            sync.uploadRetries = 5
            XCTAssertFalse(sync.shouldRetryUpload(for: CKError(.zoneNotFound) as NSError))
        }
    }
    @BigSyncBackgroundActor
    func testOuterRetryErrorInspectionCannotAuthorizeCancelledCaller() async throws {
        try await withFixture { sync, _, _, _ in
            let caller = Task { @BigSyncBackgroundActor in
                sync.shouldRetryUpload(for: SyncPhaseInspectionCancellationError())
            }
            let permitted = await caller.value
            XCTAssertFalse(permitted)
        }
    }
    @BigSyncBackgroundActor
    func testUnexaminedLocalErrorCannotRestartCoalescedSynchronization() async throws {
        try await withFixture { sync, _, _, transport in
            sync.synchronizationRequestedWhileRunning = true
            let error = Self.unexaminedPhaseError(CKError(.notAuthenticated))
            await sync.failSynchronization(error: error, for: sync.synchronizationAttemptID)
            let unexpectedRetry = sync.synchronizationTask
            unexpectedRetry?.cancel()
            XCTAssertNil(unexpectedRetry)
            XCTAssertFalse(sync.cancelledDueToUnauthentication, "Do not invent a hidden authentication stop")
            await unexpectedRetry?.value
            let calls = await transport.databaseFetchCount
            XCTAssertEqual(calls, 0)
        }
    }
    @BigSyncBackgroundActor
    func testKnownRetryFloorDoesNotGrantRetryForIncompleteErrorGraph() async throws {
        try await withFixture { sync, _, _, transport in
            let delegate = SyncPhaseFailureDelegate()
            sync.delegate = delegate
            let error = CKError(.requestRateLimited, userInfo: [CKErrorRetryAfterKey: 137,
                NSUnderlyingErrorKey: Self.unexaminedPhaseError(CKError(.notAuthenticated))]) as NSError
            await sync.failSynchronization(error: error, for: sync.synchronizationAttemptID)
            let unexpectedRetry = sync.synchronizationTask
            unexpectedRetry?.cancel()
            XCTAssertNil(unexpectedRetry)
            let delivered = try XCTUnwrap(delegate.captured)
            XCTAssertTrue((delivered as NSError) === error)
            XCTAssertEqual(CloudKitRetryConstraints(delivered).serverMinimum, 137)
            XCTAssertFalse(sync.cancelledDueToUnauthentication)
            await unexpectedRetry?.value
            let calls = await transport.databaseFetchCount
            XCTAssertEqual(calls, 0)
        }
    }
}

// Candidate-only coverage for the composition gap: incomplete thrown error
// graphs must not grant another account request in any production entry path.
extension SyncPhaseAttemptOwnershipTests {
    private enum IncompleteOperationRoute: Sendable {
        case save, deletion, outerSave, outerDeletion, database, zonePage, zoneFetch, zoneSave
    }

    @BigSyncBackgroundActor
    private func requireIncompleteThrownGraphStopsAccountProbe(
        _ route: IncompleteOperationRoute
    ) async throws {
        try await withFixture { sync, adapter, probe, transport in
            let incomplete = Self.unexaminedPhaseError(CKError(.notAuthenticated))
            let knownTerminal = route == .database || route == .zonePage
            let failure = CKError(knownTerminal ? .userDeletedZone : .zoneNotFound,
                userInfo: [NSUnderlyingErrorKey: incomplete]) as NSError
            await transport.observeFailures { @BigSyncBackgroundActor in
                probe.accountCallsAtTransportFailure = probe.accountIdentifierCalls
            }
            var delivered: Error?
            switch route {
            case .save, .deletion, .outerSave, .outerDeletion:
                let deleting = route == .deletion || route == .outerDeletion
                probe.uploadsPending = !deleting
                probe.deletionsPending = deleting
                await transport.failMutation(failure)
                if route == .outerSave || route == .outerDeletion {
                    // Outer completion must retain the same incomplete cause.
                    let delegate = SyncPhaseFailureDelegate()
                    sync.delegate = delegate
                    do { try await sync.uploadChanges() } catch { delivered = error }
                    if delivered == nil { delivered = delegate.captured }
                } else if deleting {
                    try await sync.uploadDeletionsUsingAsyncStore(adapter: adapter,
                        restrictedToEntityType: nil, attemptID: sync.synchronizationAttemptID) { delivered = $0 }
                } else {
                    try await sync.uploadRecordsUsingAsyncStore(adapter: adapter,
                        restrictedToEntityType: nil, attemptID: sync.synchronizationAttemptID) { delivered = $0 }
                }
            case .database:
                await transport.failDatabase(failure)
                do { _ = try await sync.fetchDatabaseChanges() } catch { delivered = error }
            case .zonePage:
                await transport.failZonePage(failure)
                do { try await sync.fetchZoneChanges([adapter.recordZoneID]) } catch { delivered = error }
            case .zoneFetch, .zoneSave:
                if route == .zoneSave {
                    await transport.failZoneFetch(CKError(.zoneNotFound) as NSError)
                    await transport.failZoneSave(failure)
                } else { await transport.failZoneFetch(failure) }
                try await sync.setupRecordZoneID(adapter.recordZoneID,
                    attemptID: sync.synchronizationAttemptID) { delivered = $0 }
            }
            let callsAtFailure = try XCTUnwrap(probe.accountCallsAtTransportFailure)
            XCTAssertEqual(probe.accountIdentifierCalls, callsAtFailure,
                "Unexamined account causes cannot authorize another account probe")
            let retained = CloudKitRetryConstraints(try XCTUnwrap(delivered))
            XCTAssertFalse(retained.isErrorGraphComplete)
            XCTAssertFalse(retained.codes.contains(.notAuthenticated), "Do not invent an unseen stop")
            XCTAssertEqual(try sync.configuredZoneTerminalState(adapter.recordZoneID)?.deletionKind,
                knownTerminal ? .deleted : nil)
            XCTAssertNil(sync.synchronizationTask)
            let saves = await transport.zoneSaveCount
            XCTAssertEqual(saves, route == .zoneSave ? 1 : 0)
            let deletions = await transport.zoneDeleteCount
            XCTAssertEqual(deletions, 0)
        }
    }

    @BigSyncBackgroundActor
    func testIncompleteThrownSaveCannotIssueAccountProbe() async throws {
        try await requireIncompleteThrownGraphStopsAccountProbe(.save)
    }
    @BigSyncBackgroundActor
    func testIncompleteThrownDeletionCannotIssueAccountProbe() async throws {
        try await requireIncompleteThrownGraphStopsAccountProbe(.deletion)
    }
    @BigSyncBackgroundActor
    func testIncompleteOuterSaveCannotIssueAccountProbe() async throws {
        try await requireIncompleteThrownGraphStopsAccountProbe(.outerSave)
    }
    @BigSyncBackgroundActor
    func testIncompleteOuterDeletionCannotIssueAccountProbe() async throws {
        try await requireIncompleteThrownGraphStopsAccountProbe(.outerDeletion)
    }
    @BigSyncBackgroundActor
    func testIncompleteDatabaseFailureCannotIssueAccountProbe() async throws {
        try await requireIncompleteThrownGraphStopsAccountProbe(.database)
    }
    @BigSyncBackgroundActor
    func testIncompleteZonePageFailureCannotIssueAccountProbe() async throws {
        try await requireIncompleteThrownGraphStopsAccountProbe(.zonePage)
    }
    @BigSyncBackgroundActor
    func testIncompleteZoneFetchFailureCannotIssueAccountProbe() async throws {
        try await requireIncompleteThrownGraphStopsAccountProbe(.zoneFetch)
    }
    @BigSyncBackgroundActor
    func testIncompleteZoneSaveFailureCannotIssueAccountProbe() async throws {
        try await requireIncompleteThrownGraphStopsAccountProbe(.zoneSave)
    }
}
