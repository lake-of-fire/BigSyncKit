import CloudKit
import Foundation
import Logging
import RealmSwift
import XCTest
@_spi(CloudKitE2E) @testable import BigSyncKit

// Native restoration histories exercise the final synchronous adapter callout.
// The fixture hook is nil by default and does not alter preceding tests.
extension CloudKitSynchronizerAccountFencingTests {
    @BigSyncBackgroundActor
    private func publicationTailFixture(
        accountIdentifierProvider: @escaping CloudKitSynchronizer.AccountIdentifierProvider = { "account-a" }
    ) async throws -> (CloudKitSynchronizer, AccountFencingModelAdapter) {
        let sync = makeSynchronizer(
            transport: AccountFencingTransport(), store: AccountFencingStore(),
            identifier: "publication-tail-\(UUID().uuidString)", recordZoneID: makeZoneID(),
            accountIdentifierProvider: accountIdentifierProvider,
            accountReplacementPolicy: .localDatasetRebootstrap,
            initialReplicaBindingAdmissionHandler: { _ in })
        let adapter = AccountFencingModelAdapter(zoneID: sync.recordZoneID)
        adapter.consumedBoundaryIdentifier = "publication-tail-boundary"
        adapter.feedEpoch = 7
        sync.addModelAdapter(adapter)
        sync.domainPublicationScopeIdentifierProvider = { "publication-tail-domain" }
        addTeardownBlock { @BigSyncBackgroundActor in
            adapter.publicationEpochInspectionHook = nil
            await sync.cancelSynchronizationAndWait()
        }
        let result = try await sync.synchronize()
        XCTAssertNotNil(result.receipt)
        let baseline = try await sync.restoredDurablePublicationEvidence()
        XCTAssertNotNil(baseline)
        return (sync, adapter)
    }

    @BigSyncBackgroundActor
    func testLateRetryFloorPreventsBothPublicationIdentityProbesUntilDeadline() async throws {
        @BigSyncBackgroundActor final class Probe {
            weak var owner: CloudKitSynchronizer?
            var requests = 0
            func identify() -> String {
                requests += 1
                owner?.retainAccountRequestRetryFloor(120)
                owner = nil
                return "account-a"
            }
        }
        let probe = Probe()
        let (sync, _) = try await publicationTailFixture { await probe.identify() }
        let clock = PortAccountRetryClock()
        sync.accountRequestRetryClock = { clock.now }
        let before = probe.requests
        probe.owner = sync
        for _ in 0..<2 {
            do {
                _ = try await sync.restoredDurablePublicationEvidence()
                XCTFail("The late deadline must defer publication inspection")
            } catch is CancellationError {}
            XCTAssertEqual(probe.requests, before + 1)
        }
        clock.advance(by: 120_000_000_000)
        let evidence = try await sync.restoredDurablePublicationEvidence()
        XCTAssertNotNil(evidence)
        XCTAssertEqual(probe.requests, before + 3)
    }

    @BigSyncBackgroundActor
    func testFinalPublicationInspectionRejectsReentrantFencePoison() async throws {
        let (sync, adapter) = try await publicationTailFixture()
        adapter.publicationEpochInspectionHook = {
            sync.accountScopeAuthorityFence.poison()
        }
        let evidence = try await sync.restoredDurablePublicationEvidence()
        XCTAssertNil(evidence)
        XCTAssertTrue(sync.accountScopeAuthorityFence.rejectsAuthority)
    }

    @BigSyncBackgroundActor
    func testFinalPublicationInspectionCannotDeliverRevokedPositiveEvidence() async throws {
        let (sync, adapter) = try await publicationTailFixture()
        adapter.publicationEpochInspectionHook = {
            sync.accountScopeAuthorityFence.poison()
        }
        let delivery = ClosureRestorationDelivery()
        try await sync.restoreDurablePublicationEvidence { evidence in
            await delivery.receive(evidence)
        }
        let count = await delivery.count
        let sawNil = await delivery.sawNil
        XCTAssertEqual(count, 1)
        XCTAssertTrue(sawNil)
    }

    @BigSyncBackgroundActor
    func testFinalPublicationInspectionPreservesTaskCancellation() async throws {
        let (sync, adapter) = try await publicationTailFixture()
        adapter.publicationEpochInspectionHook = {
            withUnsafeCurrentTask { $0?.cancel() }
        }
        let inspection = Task { @BigSyncBackgroundActor in
            try await sync.restoredDurablePublicationEvidence()
        }
        do {
            _ = try await inspection.value
            XCTFail("Cancellation during the final adapter predicate must still throw")
        } catch is CancellationError {}
    }

    @BigSyncBackgroundActor
    func testFinalPublicationInspectionRetainsUnchangedOwnerSuccess() async throws {
        let (sync, adapter) = try await publicationTailFixture()
        adapter.publicationEpochInspectionHook = {}
        let evidence = try await sync.restoredDurablePublicationEvidence()
        XCTAssertEqual(evidence?.consumedServerBoundaryIdentifier, "publication-tail-boundary")
        XCTAssertEqual(evidence?.changeFeedEpoch, 7)
    }
}

private final class AccountFencingStore:
    NSObject,
    KeyValueStore,
    @unchecked Sendable {
    private var values = [String: Any]()
    var synchronizesDurably = true
    var undurableKeySubstring: String?
    private var lastMutatedKey: String?
    var onBindingWrite: (() -> Void)?

    func object(forKey defaultName: String) -> Any? { values[defaultName] }
    func bool(forKey defaultName: String) -> Bool {
        values[defaultName] as? Bool ?? false
    }
    func set(value: Any?, forKey defaultName: String) {
        lastMutatedKey = defaultName
        values[defaultName] = value
        if defaultName.hasSuffix("ReplicaBinding.v1"), let callback = onBindingWrite {
            onBindingWrite = nil
            callback()
        }
    }
    func set(boolValue: Bool, forKey defaultName: String) {
        lastMutatedKey = defaultName
        values[defaultName] = boolValue
    }
    func removeObject(forKey defaultName: String) {
        lastMutatedKey = defaultName
        values.removeValue(forKey: defaultName)
    }
    func synchronize() -> Bool {
        synchronizesDurably && !(
            undurableKeySubstring.map {
                lastMutatedKey?.contains($0) == true
            } ?? false
        )
    }

    override func value(forKey key: String) -> Any? { values[key] }

    func valuesWithPrefix(_ prefix: String) -> [String: Any] {
        values.filter { $0.key.hasPrefix(prefix) }
    }
}

private final class AccountFencingTransport:
    NSObject,
    CloudKitDatabaseAdapter,
    CloudKitSubscriptionStore,
    CloudKitZoneStore,
    CloudKitRecordStore,
    CloudKitChangeFeed,
    @unchecked Sendable {
    var databaseScope: CKDatabase.Scope { .private }
    var nextDatabaseChangesError: Error?
    var zoneChangeHandler: (@Sendable () async throws -> CloudKitRecordZoneChangePage)?
    private(set) var subscriptionFetchCount = 0
    private(set) var subscriptionSaveCount = 0
    private(set) var zoneFetchCount = 0
    private(set) var zoneSaveCount = 0
    private(set) var recordMutationCount = 0
    private(set) var databaseChangeFetchCount = 0
    private(set) var zoneChangeFetchCount = 0

    var operationCount: Int {
        subscriptionFetchCount + subscriptionSaveCount + zoneFetchCount +
        zoneSaveCount + recordMutationCount + databaseChangeFetchCount +
        zoneChangeFetchCount
    }

    func subscription(withID identifier: CKSubscription.ID) async throws
        -> CKSubscription? {
        subscriptionFetchCount += 1
        return nil
    }

    func save(subscription: CKSubscription) async throws -> CKSubscription {
        subscriptionSaveCount += 1
        return subscription
    }

    func deleteSubscription(withID identifier: CKSubscription.ID) async throws {}

    func recordZone(withID identifier: CKRecordZone.ID) async throws
        -> CKRecordZone {
        zoneFetchCount += 1
        return CKRecordZone(zoneID: identifier)
    }

    func save(recordZone: CKRecordZone) async throws -> CKRecordZone {
        zoneSaveCount += 1
        return recordZone
    }

    func deleteRecordZone(withID identifier: CKRecordZone.ID) async throws {}

    func modifyRecords(
        saving recordsToSave: [CKRecord],
        deleting recordIDsToDelete: [CKRecord.ID],
        savePolicy: CKModifyRecordsOperation.RecordSavePolicy,
        atomically: Bool
    ) async throws -> CloudKitRecordMutationResults {
        recordMutationCount += 1
        return .init(saveResults: [:], deleteResults: [:])
    }

    func databaseChanges(
        since cursor: DatabaseChangeCursor?,
        resultsLimit: Int?
    ) async throws -> CloudKitDatabaseChangePage {
        databaseChangeFetchCount += 1
        if let nextDatabaseChangesError {
            self.nextDatabaseChangesError = nil
            throw nextDatabaseChangesError
        }
        return .init(
            cursor: DatabaseChangeCursor(serializedData: Data("account-fencing-db".utf8)),
            changedZoneIDs: [],
            deletions: [],
            moreComing: false
        )
    }

    func recordZoneChanges(
        in zoneID: CKRecordZone.ID,
        since cursor: RecordZoneChangeCursor?,
        desiredKeys: [CKRecord.FieldKey]?,
        resultsLimit: Int?
    ) async throws -> CloudKitRecordZoneChangePage {
        zoneChangeFetchCount += 1
        if let zoneChangeHandler { return try await zoneChangeHandler() }
        return .init(
            cursor: RecordZoneChangeCursor(serializedData: Data("account-fencing-zone".utf8)),
            records: [],
            deletedRecordIDs: [],
            moreComing: false
        )
    }
}

private final class AccountFencingModelAdapter:
    NSObject,
    ModelAdapter,
    ChangeFeedResetMigrating,
    TerminalSynchronizationStateModelAdapter,
    @unchecked Sendable {
    let recordZoneID: CKRecordZone.ID
    weak var modelAdapterDelegate: ModelAdapterDelegate?
    var mergePolicy: MergePolicy = .server
    private(set) var resetSyncCachesCount = 0
    private(set) var preparedResetModes = [ChangeFeedResetMode]()
    var requestsOneUploadWakeupOnFinish = false
    var hasPendingTerminalChanges = false
    private var rebuildIsActive = false
    var consumedBoundaryIdentifier: String?
    var feedEpoch: Int?

    init(zoneID: CKRecordZone.ID) {
        recordZoneID = zoneID
    }

    var hasChanges: Bool { false }
    func cleanUp() async throws {}
    func resetSyncCaches() async throws { resetSyncCachesCount += 1 }
    func prepareChangeFeedReset(
        accountScopeIdentifier: String,
        epoch: Int,
        mode: ChangeFeedResetMode
    ) async throws {
        _ = accountScopeIdentifier
        _ = epoch
        preparedResetModes.append(mode)
        rebuildIsActive = true
        try await resetSyncCaches()
    }
    func beginChangeFeedServerBootstrap(
        accountScopeIdentifier: String,
        epoch: Int,
        mode: ChangeFeedResetMode
    ) async throws {
        _ = accountScopeIdentifier
        _ = epoch
        _ = mode
    }
    func isChangeFeedServerBootstrapActive() async -> Bool {
        rebuildIsActive
    }
    func changeFeedResetCompletionIsDurable(
        accountScopeIdentifier: String,
        epoch: Int,
        mode: ChangeFeedResetMode
    ) async throws -> Bool {
        _ = accountScopeIdentifier
        _ = epoch
        _ = mode
        return !rebuildIsActive
    }
    func reconcileAfterChangeFeedServerBootstrap(
        accountScopeIdentifier: String,
        epoch: Int,
        mode: ChangeFeedResetMode
    ) async throws {
        _ = accountScopeIdentifier
        _ = epoch
        _ = mode
    }
    func finishChangeFeedReset(
        accountScopeIdentifier: String,
        epoch: Int,
        mode: ChangeFeedResetMode
    ) async throws {
        _ = accountScopeIdentifier
        _ = epoch
        _ = mode
        rebuildIsActive = false
    }
    func hasChanges(record: CKRecord, object: RealmSwift.Object) -> Bool { false }
    func saveChanges(
        in records: [CKRecord],
        forceSave: Bool
    ) async throws -> [InboundLiveResult] {
        if let fetchedRecordFailure { throw fetchedRecordFailure }
        for record in records { observeServerRecord?(record) }
        return records.enumerated().map {
            .init(
                event: .init(
                    ordinal: $0.offset,
                    entityType: $0.element.recordType,
                    recordID: $0.element.recordID
                ),
                disposition: .applied
            )
        }
    }
    func deleteRecords(
        with recordIDs: [CKRecord.ID]
    ) async throws -> [InboundDeletionResult] {
        recordIDs.enumerated().map {
            .init(
                event: .init(
                    ordinal: $0.offset,
                    entityType: "AccountFencingObject",
                    recordID: $0.element
                ),
                disposition: .appliedTombstone
            )
        }
    }
    func persistImportedChanges() async throws {}
    func preparedRecordsToUpload(
        limit: Int,
        restrictedToEntityType: String?
    ) async throws -> [PreparedRecordUpload] { [] }
    var observeServerRecord: ((CKRecord) -> Void)?
    func didUpload(
        savedRecords: [CKRecord],
        matchingGenerations: [String: String]
    ) async throws {
        for record in savedRecords { observeServerRecord?(record) }
    }
    func preparedRecordDeletions(
        limit: Int,
        restrictedToEntityType: String?
    ) async throws -> [PreparedRecordDeletion] { [] }
    func didDelete(
        recordIDs: [CKRecord.ID],
        matchingGenerations: [String: String]
    ) async throws {}
    func requeueMissingServerRecords(
        _ recordIDs: [CKRecord.ID],
        matchingPreparedGenerations: [String: String]
    ) async throws {}
    var cursorLoadingProvider: (@Sendable () async -> RecordZoneChangeCursor?)?
    var fetchedRecordFailure: Error?
    var serverChangeToken: RecordZoneChangeCursor? { get async { await cursorLoadingProvider?() } }
    func saveToken(_ token: RecordZoneChangeCursor?) async throws {}
    @BigSyncBackgroundActor
    func consumedServerBoundaryIdentifier(
        accountScopeIdentifier: String,
        replicaBindingGenerationIdentifier: String?,
        containerIdentifier: String,
        databaseScope: CKDatabase.Scope
    ) throws -> String? {
        _ = accountScopeIdentifier
        _ = replicaBindingGenerationIdentifier
        _ = containerIdentifier
        _ = databaseScope
        return consumedBoundaryIdentifier
    }
    @BigSyncBackgroundActor
    var publicationEpochInspectionHook: (() -> Void)?
    @BigSyncBackgroundActor
    func changeFeedEpoch() throws -> Int? {
        publicationEpochInspectionHook?()
        return feedEpoch
    }
    func didFinishImport() async throws {
        if requestsOneUploadWakeupOnFinish {
            requestsOneUploadWakeupOnFinish = false
            await modelAdapterDelegate?.hasChangesToUpload()
        }
    }
    func cancelSynchronization() {}
    func unsetCancellation() async throws {}
    @BigSyncBackgroundActor
    func hasPendingChangesAtTerminalBoundary() throws -> Bool {
        hasPendingTerminalChanges
    }
}

private actor AccountFencingStatusSequence {
    private var values: [CKAccountStatus]

    init(_ values: [CKAccountStatus]) {
        self.values = values
    }

    func next() -> CKAccountStatus {
        guard values.count > 1 else { return values[0] }
        return values.removeFirst()
    }
}

private actor AccountScopeInvalidationRecorder {
    private(set) var reasons = [BigSyncAccountScopeInvalidationReason]()

    func record(_ reason: BigSyncAccountScopeInvalidationReason) {
        reasons.append(reason)
    }
}

private enum AccountScopeInvalidationTestError: Error {
    case rejected
}

private actor FailOnceAccountScopeInvalidation {
    private var shouldFail = true
    private(set) var attempts = 0

    func run() throws {
        attempts += 1
        if shouldFail {
            shouldFail = false
            throw AccountScopeInvalidationTestError.rejected
        }
    }
}

private actor AccountFencingAccountIdentity {
    private var identifier: String
    private var requestCount = 0

    init(_ identifier: String) {
        self.identifier = identifier
    }

    func current() -> String {
        requestCount += 1
        return identifier
    }

    func requests() -> Int { requestCount }

    func replace(with identifier: String) {
        self.identifier = identifier
    }
}

private final class PortAccountRetryClock: @unchecked Sendable {
    private let lock = NSLock()
    private var uptimeNanoseconds: UInt64 = 0

    var now: UInt64 { lock.withLock { uptimeNanoseconds } }

    func advance(by delay: UInt64) {
        lock.withLock { uptimeNanoseconds += delay }
    }
}

private actor PortAccountRetryProbe {
    private var activationStarted = false
    private(set) var statusTimes: [UInt64] = []
    private(set) var identityTimes: [UInt64] = []

    func beginActivation() { activationStarted = true }

    func status(at time: UInt64) throws -> CKAccountStatus {
        statusTimes.append(time)
        if statusTimes.count == 1 {
            throw CKError(.requestRateLimited, userInfo: [CKErrorRetryAfterKey: 120])
        }
        return .available
    }

    func recordIdentity(at time: UInt64) throws {
        guard activationStarted else { return }
        identityTimes.append(time)
        switch identityTimes.count {
        case 1:
            throw CKError(.requestRateLimited, userInfo: [CKErrorRetryAfterKey: 60])
        case 3:
            throw CKError(.requestRateLimited, userInfo: [CKErrorRetryAfterKey: 90])
        default:
            break
        }
    }
}

private actor InitialBindingAdmissionRecorder {
    private(set) var contexts = [BigSyncInitialReplicaBindingContext]()

    func record(_ context: BigSyncInitialReplicaBindingContext) {
        contexts.append(context)
    }
}

private actor ApplicationBoundaryMutationRecorder {
    private(set) var mutationCount = 0

    func recordMutation() {
        mutationCount += 1
    }
}

private final class InitialAdmissionSynchronizerReference:
    @unchecked Sendable {
    weak var synchronizer: CloudKitSynchronizer?

    @BigSyncBackgroundActor
    func revalidate(
        _ context: BigSyncInitialReplicaBindingContext
    ) async throws {
        guard let synchronizer else {
            throw CancellationError()
        }
        try await synchronizer.revalidateInitialReplicaBindingContext(context)
    }
}

private final class InitialBindingStateMutation: @unchecked Sendable {
    let store: AccountFencingStore
    var bindingKey = ""

    init(store: AccountFencingStore) {
        self.store = store
    }

    @BigSyncBackgroundActor
    func rotateBinding() throws {
        precondition(!bindingKey.isEmpty)
        _ = try BigSyncReplicaBindingStateStore.prepare(
            store: store,
            key: bindingKey,
            installationIdentifier: "replacement-installation"
        )
    }
}

private enum InitialBindingAdmissionTestError: Error, Equatable {
    case rejected
}

final class CloudKitSynchronizerAccountFencingTests: XCTestCase {
#if DEBUG
    @BigSyncBackgroundActor
    private final class FailureObserverSnapshotCapture {
        var failures: [BigSyncSynchronizationFailure] = []
    }

    @BigSyncBackgroundActor
    func testReentrantFailureObserversPreserveOneSettlementSnapshot() async throws {
        for cancelsSettlementTask in [false, true] {
            let entered = expectation(description: "first account read held")
            let release = ClosureRestorationGate()
            let synchronizer = makeSynchronizer(
                transport: AccountFencingTransport(),
                accountIdentifierProvider: {
                    entered.fulfill()
                    await release.wait()
                    return "account-a"
                }
            )
            synchronizer.addModelAdapter(AccountFencingModelAdapter(zoneID: synchronizer.recordZoneID))
            let captured = FailureObserverSnapshotCapture()
            let handler: BigSyncSynchronizationFailureHandler = { failure in
                captured.failures.append(failure)
                guard captured.failures.count == 1 else { return }
                if cancelsSettlementTask {
                    withUnsafeCurrentTask { $0?.cancel() }
                } else {
                    // Legal synchronous reentry must not erase the remaining
                    // waiter's already-originated progress evidence.
                    synchronizer.cancelSynchronization()
                }
            }
            let first = Task { @BigSyncBackgroundActor in
                try await synchronizer.synchronize(failureHandler: handler)
            }
            await fulfillment(of: [entered], timeout: 2)
            let second = Task { @BigSyncBackgroundActor in
                try await synchronizer.synchronize(failureHandler: handler)
            }
            addTeardownBlock { @BigSyncBackgroundActor in
                first.cancel()
                second.cancel()
                await release.open()
                await synchronizer.cancelSynchronizationAndWait()
                _ = await first.result
                _ = await second.result
            }
            // The first request is held above; this existing actor-owned flag
            // proves the second request reached admission. No test-only runtime
            // mutation or new production hook is needed.
            let deadline = ContinuousClock.now.advanced(by: .seconds(2))
            while !synchronizer.synchronizationRequestedWhileRunning,
                  ContinuousClock.now < deadline {
                await Task.yield()
            }
            guard synchronizer.synchronizationRequestedWhileRunning else {
                XCTFail("Second request never reached the held drain")
                continue
            }
            let attempt = synchronizer.synchronizationAttemptID
            let run = synchronizer.activeRunContext?.runID
            synchronizer.reportProgress("failure-observer-snapshot")
            let settlement = Task { @BigSyncBackgroundActor in
                synchronizer.cancelSynchronization()
            }
            await settlement.value
            await release.open()
            for request in [first, second] {
                do {
                    _ = try await request.value
                    XCTFail("Cancellation returned synchronization success")
                } catch {
                    XCTAssertTrue(error is CancellationError)
                }
            }
            XCTAssertEqual(captured.failures.count, 2)
            XCTAssertEqual(Set(captured.failures.map(\.requestIdentifier)).count, 2)
            for failure in captured.failures {
                XCTAssertEqual(failure.category, .explicitSynchronizationCancellation)
                XCTAssertEqual(failure.attemptIdentifier, attempt)
                XCTAssertEqual(failure.runIdentifier, run)
                XCTAssertEqual(failure.lastProgressStage, "failure-observer-snapshot")
                XCTAssertFalse(failure.settlementTaskIsCancelled)
            }
            XCTAssertEqual(settlement.isCancelled, cancelsSettlementTask)
        }
    }

    @BigSyncBackgroundActor
    func testFailureObserverSuccessorRetainsAttemptAndTask() async throws {
        let entered = expectation(description: "original account read held")
        let release = ClosureRestorationGate()
        let synchronizer = makeSynchronizer(
            transport: AccountFencingTransport(),
            accountIdentifierProvider: {
                await release.observeFirstEntry(entered)
                await release.wait()
                return "account-a"
            }
        )
        synchronizer.addModelAdapter(AccountFencingModelAdapter(zoneID: synchronizer.recordZoneID))
        let request = Task { @BigSyncBackgroundActor in
            try await synchronizer.synchronize(failureHandler: { _ in
                synchronizer.beginSynchronization()
                synchronizer.reportProgress("successor-admitted")
            })
        }
        addTeardownBlock { @BigSyncBackgroundActor in
            request.cancel()
            await synchronizer.cancelSynchronizationAndWait()
            await release.open()
            _ = await request.result
        }
        await fulfillment(of: [entered], timeout: 2)
        let originalAttempt = synchronizer.synchronizationAttemptID
        await synchronizer.failSynchronization(
            error: CloudKitSynchronizer.SyncError.higherModelVersionFound,
            for: originalAttempt
        )
        XCTAssertNotEqual(synchronizer.synchronizationAttemptID, originalAttempt)
        XCTAssertTrue(synchronizer.syncing)
        XCTAssertNotNil(synchronizer.synchronizationTask)
        switch await request.result {
        case .success:
            XCTFail("The original failed request must not inherit successor success")
        case .failure(let error):
            XCTAssertEqual(error as? CloudKitSynchronizer.SyncError, .higherModelVersionFound)
        }
    }

    @BigSyncBackgroundActor
    func testE2EWorkerPreservesOriginatingTransportFailure() async throws {
        let transport = AccountFencingTransport()
        transport.nextDatabaseChangesError = NSError(
            domain: "qualification.origin", code: 73,
            userInfo: [NSLocalizedDescriptionKey: "injected database failure"]
        )
        let synchronizer = makeSynchronizer(transport: transport)
        synchronizer.addModelAdapter(AccountFencingModelAdapter(zoneID: synchronizer.recordZoneID))
        let worker = BigSyncBackgroundActor()
        worker._test_installSynchronizer(synchronizer, performsAccountAvailabilityPreflight: false)
        addTeardownBlock { @BigSyncBackgroundActor in await worker.cancelSynchronization() }

        let outcome = await worker.cloudKitE2ESynchronizeCloudKit(
            untilUptimeNanoseconds: UInt64.max
        )
        guard case .failed(let failure) = outcome else {
            return XCTFail("Originating failure was erased: \(outcome)")
        }
        XCTAssertEqual(failure.category, .failed)
        XCTAssertEqual(failure.errorDomain, "qualification.origin")
        XCTAssertEqual(failure.errorCode, 73)
        XCTAssertEqual(failure.attemptIdentifier, synchronizer.synchronizationAttemptID)
        XCTAssertEqual(failure.runIdentifier, synchronizer.synchronizationRunID)
        XCTAssertEqual(failure.lastProgressStage, "database-fetch-start")
        XCTAssertFalse(failure.settlementTaskIsCancelled)

        // A completed later request must not inherit this request's failure.
        let recovery = await worker.cloudKitE2ESynchronizeCloudKit(
            untilUptimeNanoseconds: UInt64.max
        )
        guard case .completed(let result) = recovery else {
            return XCTFail("Old request failure leaked into recovery: \(recovery)")
        }
        XCTAssertNotNil(result?.receipt)
    }

    @BigSyncBackgroundActor
    func testE2EWorkerCapturesCancellationBeforeAttemptOwnershipRotates() async throws {
        let synchronizer = makeSynchronizer(transport: AccountFencingTransport())
        synchronizer.addModelAdapter(AccountFencingModelAdapter(zoneID: synchronizer.recordZoneID))
        synchronizer.domainPrepublicationHandler = { _ in throw CancellationError() }
        let worker = BigSyncBackgroundActor()
        worker._test_installSynchronizer(synchronizer, performsAccountAvailabilityPreflight: false)
        addTeardownBlock { @BigSyncBackgroundActor in await worker.cancelSynchronization() }

        let outcome = await worker.cloudKitE2ESynchronizeCloudKit(
            untilUptimeNanoseconds: UInt64.max
        )
        guard case .failed(let failure) = outcome else {
            return XCTFail("Attempt cancellation lost its originating evidence: \(outcome)")
        }
        XCTAssertEqual(failure.category, .attemptCancellation)
        XCTAssertNotEqual(failure.attemptIdentifier, synchronizer.synchronizationAttemptID)
        XCTAssertEqual(failure.runIdentifier, synchronizer.synchronizationRunID)
        XCTAssertEqual(failure.lastProgressStage, "terminal-tail-pending-checked")
        XCTAssertTrue(failure.settlementTaskIsCancelled,
                      "Attempt cleanup cancels its orchestration task before settling waiters")
        XCTAssertNil(synchronizer.activeRunContext)
    }
#endif

    @BigSyncBackgroundActor
    func testExplicitDatasetPortFailsClosedWithoutAdmissionHandler()
    async throws {
        let store = AccountFencingStore()
        let synchronizer = makeSynchronizer(
            transport: AccountFencingTransport(),
            store: store,
            accountReplacementPolicy: .requireExplicitDatasetPort
        )

        do {
            try await synchronizer._test_validateSynchronizationAccount()
            XCTFail("Expected missing dataset admission to fail closed")
        } catch let error as BigSyncCloudAccountPortError {
            XCTAssertEqual(error, .initialDatasetAdmissionUnavailable)
        }

        XCTAssertNil(try synchronizer.accountScopeLease())
        XCTAssertNil(store.value(forKey: synchronizer.durableStateKey(
            "CloudKitAccountIdentifier"
        )))
    }

    @BigSyncBackgroundActor
    func testInitialBindingAdmissionRunsOnceBeforeBindingPublication()
    async throws {
        let recorder = InitialBindingAdmissionRecorder()
        let synchronizer = makeSynchronizer(
            transport: AccountFencingTransport(),
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: { context in
                await recorder.record(context)
            }
        )

        try await synchronizer._test_validateSynchronizationAccount()
        let firstLease = try XCTUnwrap(synchronizer.accountScopeLease())
        try await synchronizer._test_validateSynchronizationAccount()

        let contexts = await recorder.contexts
        XCTAssertEqual(contexts.count, 1)
        XCTAssertEqual(
            contexts.first?.accountScopeIdentifier,
            firstLease.accountScopeIdentifier
        )
        XCTAssertEqual(
            contexts.first?.replicaBindingGenerationIdentifier.utf8.count,
            64
        )
    }

    @BigSyncBackgroundActor
    func testAlreadyAdmittedBindingDoesNotRequireAdmissionHandler()
    async throws {
        let store = AccountFencingStore()
        let identifier = UUID().uuidString
        let containerIdentifier = "iCloud.already-admitted"
        let zoneID = makeZoneID()
        let admitting = makeSynchronizer(
            transport: AccountFencingTransport(),
            store: store,
            identifier: identifier,
            containerIdentifier: containerIdentifier,
            recordZoneID: zoneID,
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: { _ in }
        )
        try await admitting._test_validateSynchronizationAccount()

        let resumed = makeSynchronizer(
            transport: AccountFencingTransport(),
            store: store,
            identifier: identifier,
            containerIdentifier: containerIdentifier,
            recordZoneID: zoneID,
            accountReplacementPolicy: .requireExplicitDatasetPort
        )
        try await resumed._test_validateSynchronizationAccount()
        XCTAssertNotNil(try resumed.accountScopeLease())
    }


    @BigSyncBackgroundActor
    private final class DeferredInitialAdmission {
        let transport: AccountFencingTransport
        var synchronizer: CloudKitSynchronizer?
        private(set) var contexts: [BigSyncInitialReplicaBindingContext] = []
        private(set) var cloudKitOperationsBeforeAdmission = [Int]()

        init(transport: AccountFencingTransport) { self.transport = transport }

        func admit(_ context: BigSyncInitialReplicaBindingContext) throws {
            contexts.append(context)
            cloudKitOperationsBeforeAdmission.append(transport.operationCount)
            if contexts.count == 1 {
                XCTAssertNil(try synchronizer?.accountScopeLease())
                throw BigSyncLocalDomainAdmissionDeferredError()
            }
        }
    }

    @BigSyncBackgroundActor
    func testTemporaryLocalInitialAdmissionRetriesExistingDrainAndAdmitsCurrentBinding() async throws {
        let transport = AccountFencingTransport()
        let sequence = DeferredInitialAdmission(transport: transport)
        let zoneID = makeZoneID()
        let sync = makeSynchronizer(
            transport: transport, store: AccountFencingStore(),
            identifier: "local-admission-deferred-\(UUID().uuidString)",
            recordZoneID: zoneID,
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: { context in try sequence.admit(context) }
        )
        sequence.synchronizer = sync
        sync.addModelAdapter(AccountFencingModelAdapter(zoneID: zoneID))
        addTeardownBlock { @BigSyncBackgroundActor in
            sequence.synchronizer = nil
            await sync.cancelSynchronizationAndWait()
        }

        // This is one real synchronize request. The first admission throws
        // before a local dataset decision or CloudKit operation; the existing
        // delayed attempt scheduler must retain this caller and admit again.
        _ = try await sync.synchronize()
        XCTAssertEqual(sequence.contexts.count, 2)
        XCTAssertEqual(sequence.cloudKitOperationsBeforeAdmission, [0, 0])
        XCTAssertEqual(sequence.contexts.first?.accountScopeIdentifier,
                       sequence.contexts.last?.accountScopeIdentifier)
        XCTAssertEqual(sequence.contexts.first?.replicaBindingGenerationIdentifier,
                       sequence.contexts.last?.replicaBindingGenerationIdentifier)
        let activeLease = try XCTUnwrap(sync.accountScopeLease())
        XCTAssertEqual(activeLease.accountScopeIdentifier,
                       sequence.contexts.last?.accountScopeIdentifier)
        XCTAssertGreaterThan(transport.operationCount, 0)
        XCTAssertFalse(sync.syncing)
        XCTAssertFalse(sync.synchronizationDrainIsActive)
        XCTAssertNil(sync.retrySleepUntil)
    }

    @BigSyncBackgroundActor
    func testRejectedInitialBindingCannotActivateAdapterOrTouchCloudKit()
    async throws {
        let transport = AccountFencingTransport()
        let store = AccountFencingStore()
        let zoneID = makeZoneID()
        let synchronizer = makeSynchronizer(
            transport: transport,
            store: store,
            recordZoneID: zoneID,
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: { _ in
                throw InitialBindingAdmissionTestError.rejected
            }
        )
        synchronizer.addModelAdapter(
            AccountFencingModelAdapter(zoneID: zoneID)
        )

        do {
            _ = try await synchronizer.synchronize()
            XCTFail("Expected initial binding admission to reject")
        } catch let error as InitialBindingAdmissionTestError {
            XCTAssertEqual(error, .rejected)
        }

        XCTAssertEqual(transport.operationCount, 0)
        XCTAssertNil(try synchronizer.accountScopeLease())
        XCTAssertNil(store.value(forKey: synchronizer.durableStateKey(
            "CloudKitAccountIdentifier"
        )))
    }

    @BigSyncBackgroundActor
    func testInitialBindingRevalidatesAccountAfterAdmissionSuspends()
    async throws {
        let identity = AccountFencingAccountIdentity("account-a")
        let synchronizer = makeSynchronizer(
            transport: AccountFencingTransport(),
            accountIdentifierProvider: { await identity.current() },
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: { _ in
                await identity.replace(with: "account-b")
            }
        )

        do {
            try await synchronizer._test_validateSynchronizationAccount()
            XCTFail("Expected changed account to invalidate admission")
        } catch OneOffRecordZoneResetError.cloudKitAccountChanged {
            // Expected: the callback's account sample no longer authorizes
            // publication of the initial replica binding.
        }

        XCTAssertNil(try synchronizer.accountScopeLease())
        XCTAssertTrue(synchronizer.accountValidationRequired)
    }

    @BigSyncBackgroundActor
    func testInitialBindingRevalidatesBindingGenerationAfterAdmissionSuspends()
    async throws {
        let store = AccountFencingStore()
        let mutation = InitialBindingStateMutation(store: store)
        let synchronizer = makeSynchronizer(
            transport: AccountFencingTransport(),
            store: store,
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: { _ in
                try mutation.rotateBinding()
            }
        )
        mutation.bindingKey = synchronizer.durableStateKey(
            "ReplicaBinding.v1"
        )

        do {
            try await synchronizer._test_validateSynchronizationAccount()
            XCTFail("Expected changed binding generation to invalidate admission")
        } catch is CancellationError {
            // Expected: admission cannot publish an account against a binding
            // generation that changed while the callback was suspended.
        }

        XCTAssertNil(try synchronizer.accountScopeLease())
        XCTAssertNil(store.value(forKey: synchronizer.durableStateKey(
            "CloudKitAccountIdentifier"
        )))
    }

    @BigSyncBackgroundActor
    func testExplicitDatasetPortAllowsSameAccountRevalidation()
    async throws {
        let transport = AccountFencingTransport()
        let synchronizer = makeSynchronizer(
            transport: transport,
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: { _ in }
        )

        try await synchronizer._test_validateSynchronizationAccount()
        let firstLease = try XCTUnwrap(synchronizer.accountScopeLease())
        try await synchronizer._test_validateSynchronizationAccount()

        XCTAssertEqual(try synchronizer.accountScopeLease(), firstLease)
        XCTAssertNil(try synchronizer.pendingCloudAccountPortRequirement())
        XCTAssertEqual(transport.operationCount, 0)
    }

    @BigSyncBackgroundActor
    func testExplicitDatasetPortBlocksReplacementBeforeCloudKitAccess()
    async throws {
        let transport = AccountFencingTransport()
        let store = AccountFencingStore()
        let identity = AccountFencingAccountIdentity("account-a")
        let zoneID = makeZoneID()
        let synchronizer = makeSynchronizer(
            transport: transport,
            store: store,
            recordZoneID: zoneID,
            accountIdentifierProvider: { await identity.current() },
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: { _ in }
        )
        synchronizer.addModelAdapter(
            AccountFencingModelAdapter(zoneID: zoneID)
        )

        try await synchronizer._test_validateSynchronizationAccount()
        let originalLease = try XCTUnwrap(
            synchronizer.accountScopeLease()
        )
        await identity.replace(with: "account-b")

        let firstRequirement: BigSyncCloudAccountPortRequirement
        do {
            _ = try await synchronizer.synchronize()
            XCTFail("Expected account replacement to require a dataset port")
            return
        } catch BigSyncCloudAccountPortError.required(let requirement) {
            firstRequirement = requirement
        }

        XCTAssertEqual(transport.operationCount, 0)
        XCTAssertNil(try synchronizer.accountScopeLease())
        XCTAssertEqual(
            firstRequirement.sourceAccountScopeIdentifier,
            originalLease.accountScopeIdentifier
        )
        XCTAssertEqual(
            firstRequirement.destinationAccountScopeIdentifier,
            CloudKitSynchronizer.accountScopeIdentifier(for: "account-b")
        )
        XCTAssertEqual(
            firstRequirement.bindingGenerationIdentifier.utf8.count,
            64
        )
        XCTAssertEqual(
            try synchronizer.pendingCloudAccountPortRequirement(),
            firstRequirement
        )
        XCTAssertEqual(
            store.value(forKey: synchronizer.durableStateKey(
                "CloudKitAccountIdentifier"
            )) as? String,
            "account-a"
        )
        XCTAssertTrue(
            store.valuesWithPrefix(synchronizer.durableStateKey(
                "ChangeFeedMigration"
            )).isEmpty
        )

        do {
            try await synchronizer._test_validateSynchronizationAccount()
            XCTFail("Expected the durable port gate to remain active")
        } catch BigSyncCloudAccountPortError.required(let requirement) {
            XCTAssertEqual(requirement, firstRequirement)
        }
        XCTAssertEqual(transport.operationCount, 0)
    }

    @BigSyncBackgroundActor
    func testExistingAccountMarkerRequiresPortBeforeReplacement()
    async throws {
        let transport = AccountFencingTransport()
        let store = AccountFencingStore()
        let identity = AccountFencingAccountIdentity("account-b")
        let synchronizer = makeSynchronizer(
            transport: transport,
            store: store,
            accountIdentifierProvider: { await identity.current() },
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: { _ in }
        )
        store.set(
            value: "account-a",
            forKey: synchronizer.durableStateKey(
                "CloudKitAccountIdentifier"
            )
        )

        let requirement: BigSyncCloudAccountPortRequirement
        do {
            try await synchronizer._test_validateSynchronizationAccount()
            XCTFail("Expected the installed account marker to fence replacement")
            return
        } catch BigSyncCloudAccountPortError.required(let pending) {
            requirement = pending
        }
        XCTAssertEqual(
            requirement.sourceAccountScopeIdentifier,
            CloudKitSynchronizer.accountScopeIdentifier(for: "account-a")
        )
        XCTAssertEqual(
            requirement.destinationAccountScopeIdentifier,
            CloudKitSynchronizer.accountScopeIdentifier(for: "account-b")
        )
        XCTAssertEqual(
            try synchronizer.pendingCloudAccountPortRequirement(),
            requirement
        )
        XCTAssertNil(try synchronizer.accountScopeLease())
        XCTAssertEqual(
            store.value(forKey: synchronizer.durableStateKey(
                "CloudKitAccountIdentifier"
            )) as? String,
            "account-a"
        )
        XCTAssertEqual(transport.operationCount, 0)
    }

    @BigSyncBackgroundActor
    func testExistingAccountMarkerBindsSameInstalledAccount()
    async throws {
        let transport = AccountFencingTransport()
        let store = AccountFencingStore()
        let admissions = InitialBindingAdmissionRecorder()
        let synchronizer = makeSynchronizer(
            transport: transport,
            store: store,
            accountIdentifierProvider: { "account-a" },
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: {
                await admissions.record($0)
            }
        )
        store.set(
            value: "account-a",
            forKey: synchronizer.durableStateKey(
                "CloudKitAccountIdentifier"
            )
        )

        try await synchronizer._test_validateSynchronizationAccount()

        let binding = try XCTUnwrap(
            BigSyncReplicaBindingStateStore.load(
                store: store,
                key: synchronizer.durableStateKey("ReplicaBinding.v1")
            )
        )
        XCTAssertEqual(
            binding.activeAccountScopeIdentifier,
            CloudKitSynchronizer.accountScopeIdentifier(for: "account-a")
        )
        XCTAssertEqual(
            binding.datasetOwnerAccountScopeIdentifier,
            CloudKitSynchronizer.accountScopeIdentifier(for: "account-a")
        )
        XCTAssertNil(binding.pendingPort)
        XCTAssertNil(try synchronizer.pendingCloudAccountPortRequirement())
        XCTAssertEqual(
            try synchronizer.accountScopeLease()?.accountScopeIdentifier,
            CloudKitSynchronizer.accountScopeIdentifier(for: "account-a")
        )
        let admissionContexts = await admissions.contexts
        XCTAssertTrue(admissionContexts.isEmpty)
        XCTAssertEqual(transport.operationCount, 0)
    }

    @BigSyncBackgroundActor
    func testRestoredBindingRetainsDatasetOwnerForExplicitPort()
    async throws {
        let transport = AccountFencingTransport()
        let store = AccountFencingStore()
        let synchronizer = makeSynchronizer(
            transport: transport,
            store: store,
            accountIdentifierProvider: { "account-b" },
            accountReplacementPolicy: .requireExplicitDatasetPort
        )
        let bindingKey = synchronizer.durableStateKey("ReplicaBinding.v1")
        _ = try BigSyncReplicaBindingStateStore.prepare(
            store: store,
            key: bindingKey,
            installationIdentifier: "installation-before-restore"
        )
        _ = try BigSyncReplicaBindingStateStore.bindInitialAccount(
            CloudKitSynchronizer.accountScopeIdentifier(for: "account-a"),
            store: store,
            key: bindingKey
        )
        store.set(
            value: "account-a",
            forKey: synchronizer.durableStateKey(
                "CloudKitAccountIdentifier"
            )
        )

        let requirement: BigSyncCloudAccountPortRequirement
        do {
            try await synchronizer._test_validateSynchronizationAccount()
            XCTFail("Expected the restored dataset to require an explicit port")
            return
        } catch BigSyncCloudAccountPortError.required(let pending) {
            requirement = pending
        }

        XCTAssertEqual(
            requirement.sourceAccountScopeIdentifier,
            CloudKitSynchronizer.accountScopeIdentifier(for: "account-a")
        )
        XCTAssertEqual(
            requirement.destinationAccountScopeIdentifier,
            CloudKitSynchronizer.accountScopeIdentifier(for: "account-b")
        )
        XCTAssertNil(try synchronizer.accountScopeLease())
        XCTAssertEqual(transport.operationCount, 0)
    }

    @BigSyncBackgroundActor
    func testRestoredBindingReadmitsSameAccountWithoutPort() async throws {
        let transport = AccountFencingTransport()
        let store = AccountFencingStore()
        let admissions = InitialBindingAdmissionRecorder()
        let synchronizer = makeSynchronizer(
            transport: transport,
            store: store,
            accountIdentifierProvider: { "account-a" },
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: {
                await admissions.record($0)
            }
        )
        let bindingKey = synchronizer.durableStateKey("ReplicaBinding.v1")
        _ = try BigSyncReplicaBindingStateStore.prepare(
            store: store,
            key: bindingKey,
            installationIdentifier: "installation-before-restore"
        )
        _ = try BigSyncReplicaBindingStateStore.bindInitialAccount(
            CloudKitSynchronizer.accountScopeIdentifier(for: "account-a"),
            store: store,
            key: bindingKey
        )

        try await synchronizer._test_validateSynchronizationAccount()

        let binding = try XCTUnwrap(
            BigSyncReplicaBindingStateStore.load(
                store: store,
                key: bindingKey
            )
        )
        XCTAssertEqual(
            binding.activeAccountScopeIdentifier,
            CloudKitSynchronizer.accountScopeIdentifier(for: "account-a")
        )
        XCTAssertNil(binding.restoredDatasetOwnerAccountScopeIdentifier)
        XCTAssertNil(binding.pendingPort)
        let admissionContexts = await admissions.contexts
        XCTAssertEqual(admissionContexts.count, 1)
        XCTAssertEqual(transport.operationCount, 0)
    }

    @BigSyncBackgroundActor
    func testJournalAndWorkerShortCircuitAnExistingPortRequirement()
    async throws {
        let transport = AccountFencingTransport()
        let store = AccountFencingStore()
        let identity = AccountFencingAccountIdentity("account-a")
        let zoneID = makeZoneID()
        let synchronizer = makeSynchronizer(
            transport: transport,
            store: store,
            recordZoneID: zoneID,
            accountIdentifierProvider: { await identity.current() },
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: { _ in }
        )
        synchronizer.addModelAdapter(
            AccountFencingModelAdapter(zoneID: zoneID)
        )

        try await synchronizer._test_validateSynchronizationAccount()
        await identity.replace(with: "account-b")
        let requirement: BigSyncCloudAccountPortRequirement
        do {
            try await synchronizer._test_validateSynchronizationAccount()
            XCTFail("Expected account replacement to require a dataset port")
            return
        } catch BigSyncCloudAccountPortError.required(let value) {
            requirement = value
        }
        let accountRequestsAtGate = await identity.requests()

        let worker = BigSyncBackgroundActor()
        worker._test_installSynchronizer(
            synchronizer,
            performsAccountAvailabilityPreflight: false
        )
        let surfaced = expectation(
            forNotification: .SynchronizerDidFailToSynchronize,
            object: synchronizer
        ) { notification in
            guard let error = notification.userInfo?[
                cloudKitSynchronizerErrorKey
            ] as? BigSyncCloudAccountPortError else {
                return false
            }
            return error == .required(requirement)
        }

        await synchronizer.hasChangesToUpload()
        await fulfillment(of: [surfaced], timeout: 1)
        await synchronizer.hasChangesToUpload()
        await synchronizer.hasChangesToUpload()
        XCTAssertFalse(synchronizer.syncing)

        let explicitResult = await worker.synchronizeCloudKit()
        XCTAssertNil(explicitResult)

        let accountRequestsAfterWakeups = await identity.requests()
        XCTAssertEqual(accountRequestsAfterWakeups, accountRequestsAtGate)
        XCTAssertEqual(transport.operationCount, 0)
        XCTAssertEqual(
            try synchronizer.pendingCloudAccountPortRequirement(),
            requirement
        )
    }

    @BigSyncBackgroundActor
    func testReturningToFormerAccountPreservesFirstPendingDatasetPort()
    async throws {
        let transport = AccountFencingTransport()
        let identity = AccountFencingAccountIdentity("account-a")
        let synchronizer = makeSynchronizer(
            transport: transport,
            accountIdentifierProvider: { await identity.current() },
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: { _ in }
        )

        try await synchronizer._test_validateSynchronizationAccount()
        await identity.replace(with: "account-b")
        do {
            try await synchronizer._test_validateSynchronizationAccount()
            XCTFail("Expected account replacement to require a dataset port")
        } catch BigSyncCloudAccountPortError.required(_) {
        }
        let firstRequirement = try XCTUnwrap(
            try synchronizer.pendingCloudAccountPortRequirement()
        )

        await identity.replace(with: "account-a")
        let returnRequirement: BigSyncCloudAccountPortRequirement
        do {
            try await synchronizer._test_validateSynchronizationAccount()
            XCTFail("Expected the current dataset to require a fresh port")
            return
        } catch BigSyncCloudAccountPortError.required(let requirement) {
            returnRequirement = requirement
        }

        XCTAssertEqual(
            returnRequirement.transitionID,
            firstRequirement.transitionID
        )
        XCTAssertEqual(
            returnRequirement.bindingGenerationIdentifier,
            firstRequirement.bindingGenerationIdentifier
        )
        XCTAssertEqual(
            returnRequirement.sourceAccountScopeIdentifier,
            CloudKitSynchronizer.accountScopeIdentifier(for: "account-a")
        )
        XCTAssertEqual(
            returnRequirement.destinationAccountScopeIdentifier,
            CloudKitSynchronizer.accountScopeIdentifier(for: "account-b")
        )
        XCTAssertEqual(
            try synchronizer.pendingCloudAccountPortRequirement(),
            returnRequirement
        )
        XCTAssertNil(try synchronizer.accountScopeLease())
        XCTAssertEqual(transport.operationCount, 0)
    }

    @BigSyncBackgroundActor
    func testThirdAccountCannotSupersedeFirstPendingDatasetPort()
    async throws {
        let transport = AccountFencingTransport()
        let identity = AccountFencingAccountIdentity("account-a")
        let synchronizer = makeSynchronizer(
            transport: transport,
            accountIdentifierProvider: { await identity.current() },
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: { _ in }
        )

        try await synchronizer._test_validateSynchronizationAccount()
        await identity.replace(with: "account-b")
        do {
            try await synchronizer._test_validateSynchronizationAccount()
            XCTFail("Expected account replacement to require a dataset port")
        } catch BigSyncCloudAccountPortError.required(_) {
        }
        let firstRequirement = try XCTUnwrap(
            try synchronizer.pendingCloudAccountPortRequirement()
        )

        await identity.replace(with: "account-c")
        do {
            try await synchronizer._test_validateSynchronizationAccount()
            XCTFail("Expected the first pending dataset port to remain active")
        } catch BigSyncCloudAccountPortError.required(let requirement) {
            XCTAssertEqual(requirement, firstRequirement)
        }

        XCTAssertEqual(
            try synchronizer.pendingCloudAccountPortRequirement(),
            firstRequirement
        )
        XCTAssertNil(try synchronizer.accountScopeLease())
        XCTAssertEqual(transport.operationCount, 0)
    }

    @BigSyncBackgroundActor
    func testAccountChangeNotifiesDomainInvalidationAfterLeaseIsDurable()
    async throws {
        let synchronizer = makeSynchronizer(
            transport: AccountFencingTransport(),
            accountIdentifierProvider: { "account-a" }
        )
        let recorder = AccountScopeInvalidationRecorder()
        synchronizer.accountScopeInvalidationHandler = { [weak synchronizer] reason in
            guard let synchronizer else {
                XCTFail("Synchronizer was released during account invalidation")
                return
            }
            let lease: BigSyncAccountScopeLease?
            do {
                lease = try synchronizer.accountScopeLease()
            } catch {
                XCTFail("Could not read invalidated account lease: \(error)")
                return
            }
            XCTAssertNil(lease)
            await recorder.record(reason)
        }
        try await synchronizer._test_validateSynchronizationAccount()
        let establishedLease = try XCTUnwrap(
            synchronizer.accountScopeLease()
        )
        let observerFinished = expectation(
            description: "account-change observer finished"
        )
        synchronizer._testAccountChangeObserverDidFinishHandler = {
            observerFinished.fulfill()
        }

        NotificationCenter.default.post(name: .CKAccountChanged, object: nil)
        // Delivery revokes authority synchronously, before the actor task can
        // persist invalidation or invoke the domain callback.
        XCTAssertNil(try synchronizer.accountScopeLease())
        XCTAssertThrowsError(
            try synchronizer.validateAccountScopeLease(establishedLease)
        ) { error in
            XCTAssertEqual(
                error as? BigSyncAccountScopeLeaseError,
                .unavailable
            )
        }
        await fulfillment(of: [observerFinished], timeout: 2)

        let reasons = await recorder.reasons
        XCTAssertEqual(reasons, [.accountChanged])
        XCTAssertNil(try synchronizer.accountScopeLease())
    }

    @BigSyncBackgroundActor
    func testAccountChangeInvalidationFailurePreventsCloudKitAndRetries()
    async throws {
        let transport = AccountFencingTransport()
        let zoneID = makeZoneID()
        let synchronizer = makeSynchronizer(
            transport: transport,
            recordZoneID: zoneID,
            accountIdentifierProvider: { "account-a" }
        )
        synchronizer.addModelAdapter(
            AccountFencingModelAdapter(zoneID: zoneID)
        )
        try await synchronizer._test_validateSynchronizationAccount()

        let invalidation = FailOnceAccountScopeInvalidation()
        synchronizer.accountScopeInvalidationHandler = { _ in
            try await invalidation.run()
        }
        let observerFinished = expectation(
            description: "failed account-change observer finished"
        )
        synchronizer._testAccountChangeObserverDidFinishHandler = {
            observerFinished.fulfill()
        }

        NotificationCenter.default.post(name: .CKAccountChanged, object: nil)
        await fulfillment(of: [observerFinished], timeout: 2)

        let attemptsAfterFailure = await invalidation.attempts
        XCTAssertEqual(attemptsAfterFailure, 1)
        XCTAssertNil(try synchronizer.accountScopeLease())
        XCTAssertEqual(transport.operationCount, 0)

        let result = try await synchronizer.synchronize()

        XCTAssertNotNil(result.receipt)
        let attemptsAfterRetry = await invalidation.attempts
        XCTAssertEqual(attemptsAfterRetry, 2)
        XCTAssertNotNil(try synchronizer.accountScopeLease())
        XCTAssertGreaterThan(transport.operationCount, 0)
    }

    @BigSyncBackgroundActor
    func testAccountReplacementInvalidationFailureDoesNotPublishAndRetries()
    async throws {
        let transport = AccountFencingTransport()
        let store = AccountFencingStore()
        let identity = AccountFencingAccountIdentity("account-a")
        let synchronizer = makeSynchronizer(
            transport: transport,
            store: store,
            accountIdentifierProvider: { await identity.current() }
        )
        try await synchronizer._test_validateSynchronizationAccount()

        let invalidation = FailOnceAccountScopeInvalidation()
        synchronizer.accountScopeInvalidationHandler = { _ in
            try await invalidation.run()
        }
        await identity.replace(with: "account-b")

        do {
            try await synchronizer._test_validateSynchronizationAccount()
            XCTFail("Expected account-domain invalidation to fail closed")
        } catch AccountScopeInvalidationTestError.rejected {
        }

        XCTAssertNil(try synchronizer.accountScopeLease())
        XCTAssertEqual(
            store.value(forKey: synchronizer.durableStateKey(
                "CloudKitAccountIdentifier"
            )) as? String,
            "account-a"
        )
        XCTAssertEqual(transport.operationCount, 0)

        try await synchronizer._test_validateSynchronizationAccount()

        let attempts = await invalidation.attempts
        let lease = try XCTUnwrap(synchronizer.accountScopeLease())
        XCTAssertEqual(attempts, 2)
        XCTAssertEqual(
            lease.accountScopeIdentifier,
            CloudKitSynchronizer.accountScopeIdentifier(for: "account-b")
        )
        XCTAssertEqual(
            store.value(forKey: synchronizer.durableStateKey(
                "CloudKitAccountIdentifier"
            )) as? String,
            "account-b"
        )
        XCTAssertEqual(transport.operationCount, 0)
    }

    @BigSyncBackgroundActor
    func testAccountScopeLeaseIsStableUntilDurableInvalidation()
    async throws {
        let synchronizer = makeSynchronizer(
            transport: AccountFencingTransport(),
            accountIdentifierProvider: { "account-a" }
        )

        try await synchronizer._test_validateSynchronizationAccount()
        let first = try XCTUnwrap(synchronizer.accountScopeLease())
        XCTAssertEqual(
            first.accountScopeIdentifier,
            CloudKitSynchronizer.accountScopeIdentifier(for: "account-a")
        )

        try await synchronizer._test_validateSynchronizationAccount()
        let routineRevalidation = try XCTUnwrap(
            synchronizer.accountScopeLease()
        )
        XCTAssertEqual(
            routineRevalidation.invalidationGeneration,
            first.invalidationGeneration
        )

        let observerFinished = expectation(
            description: "account-change observer finished"
        )
        synchronizer._testAccountChangeObserverDidFinishHandler = {
            observerFinished.fulfill()
        }
        NotificationCenter.default.post(name: .CKAccountChanged, object: nil)
        XCTAssertNil(try synchronizer.accountScopeLease())
        await fulfillment(of: [observerFinished], timeout: 2)
        XCTAssertTrue(synchronizer.accountValidationRequired)
        XCTAssertNil(try synchronizer.accountScopeLease())
        XCTAssertThrowsError(
            try synchronizer.validateAccountScopeLease(first)
        ) { error in
            XCTAssertEqual(
                error as? BigSyncAccountScopeLeaseError,
                .unavailable
            )
        }

        try await synchronizer._test_validateSynchronizationAccount()
        let restored = try XCTUnwrap(synchronizer.accountScopeLease())
        XCTAssertEqual(
            restored.accountScopeIdentifier,
            first.accountScopeIdentifier
        )
        XCTAssertEqual(
            restored.invalidationGeneration,
            first.invalidationGeneration + 1
        )
        XCTAssertThrowsError(
            try synchronizer.validateAccountScopeLease(first)
        ) { error in
            XCTAssertEqual(
                error as? BigSyncAccountScopeLeaseError,
                .stale
            )
        }
        XCTAssertNoThrow(
            try synchronizer.validateAccountScopeLease(restored)
        )
    }

    @BigSyncBackgroundActor
    func testUnavailableAccountStatusPreventsEveryCloudKitOperation() async {
        let transport = AccountFencingTransport()
        let synchronizer = makeSynchronizer(
            transport: transport,
            accountStatusProvider: { .temporarilyUnavailable },
            accountReplacementPolicy: .requireExplicitDatasetPort
        )
        synchronizer.addModelAdapter(
            AccountFencingModelAdapter(zoneID: makeZoneID())
        )

        do {
            _ = try await synchronizer.synchronize()
            XCTFail("Expected unavailable account to stop synchronization")
        } catch let error as CKError {
            XCTAssertEqual(error.code, .accountTemporarilyUnavailable)
        } catch {
            XCTFail("Unexpected error: \(error)")
        }

        XCTAssertEqual(transport.operationCount, 0)
        XCTAssertNil(try? synchronizer.pendingCloudAccountPortRequirement())
    }

    @BigSyncBackgroundActor
    func testAvailableDifferentAccountResetsMetadataBeforeIgnoringOldTerminal()
    async throws {
        let identifier = "account-fencing-\(UUID().uuidString)"
        let store = AccountFencingStore()
        let transport = AccountFencingTransport()
        let statuses = AccountFencingStatusSequence([
            .temporarilyUnavailable,
            .available,
        ])
        let zoneID = makeZoneID()
        let synchronizer = makeSynchronizer(
            transport: transport,
            store: store,
            identifier: identifier,
            accountIdentifierProvider: { "account-b" },
            accountStatusProvider: { await statuses.next() }
        )
        let adapter = AccountFencingModelAdapter(zoneID: zoneID)
        synchronizer.addModelAdapter(adapter)

        let oldScope = CloudKitSynchronizer.accountScopeIdentifier(for: "account-a")
        store.set(value: "account-a", forKey: synchronizer.durableStateKey("CloudKitAccountIdentifier"))
        try synchronizer.markConfiguredZoneTerminal(
            zoneID,
            kind: .purged,
            accountScopeIdentifier: oldScope
        )

        do {
            _ = try await synchronizer.synchronize()
            XCTFail("Expected first unavailable account attempt to fail")
        } catch let error as CKError {
            XCTAssertEqual(error.code, .accountTemporarilyUnavailable)
        }
        XCTAssertEqual(transport.operationCount, 0)

        _ = try await synchronizer.synchronize()

        XCTAssertEqual(adapter.resetSyncCachesCount, 1)
        XCTAssertGreaterThan(transport.subscriptionSaveCount, 0)
        XCTAssertGreaterThan(transport.databaseChangeFetchCount, 0)
        XCTAssertFalse(synchronizer.cancelledDueToUnauthentication)
    }

    @BigSyncBackgroundActor
    func testTemporaryAccountErrorDoesNotScheduleGenericTransportRetry()
    async throws {
        let transport = AccountFencingTransport()
        transport.nextDatabaseChangesError = CKError(.accountTemporarilyUnavailable)
        let synchronizer = makeSynchronizer(transport: transport)
        let adapter = AccountFencingModelAdapter(zoneID: makeZoneID())
        synchronizer.addModelAdapter(adapter)
        adapter.requestsOneUploadWakeupOnFinish = true
        try await synchronizer._test_validateSynchronizationAccount()
        let establishedLease = try XCTUnwrap(
            synchronizer.accountScopeLease()
        )

        do {
            _ = try await synchronizer.synchronize()
            XCTFail("Expected temporary account failure")
        } catch let error as CKError {
            XCTAssertEqual(error.code, .accountTemporarilyUnavailable)
        }
        XCTAssertEqual(transport.databaseChangeFetchCount, 1)
        XCTAssertNil(try synchronizer.accountScopeLease())
        XCTAssertThrowsError(
            try synchronizer.validateAccountScopeLease(establishedLease)
        ) { error in
            XCTAssertEqual(
                error as? BigSyncAccountScopeLeaseError,
                .unavailable
            )
        }

        try await Task.sleep(nanoseconds: 150_000_000)
        XCTAssertEqual(transport.databaseChangeFetchCount, 1)

        try await synchronizer._test_validateSynchronizationAccount()
        let revalidatedLease = try XCTUnwrap(
            synchronizer.accountScopeLease()
        )
        XCTAssertEqual(
            revalidatedLease.invalidationGeneration,
            establishedLease.invalidationGeneration
        )
        _ = try await synchronizer.synchronize()
        // The explicit successful attempt performs its normal fetch plus the
        // post-upload quiescence fetch. Neither came from a timer retry.
        XCTAssertEqual(transport.databaseChangeFetchCount, 3)
    }

    @BigSyncBackgroundActor
    func testDurableNamespaceSeparatesContainerAndZoneIdentity() async {
        let firstZone = CKRecordZone.ID(
            zoneName: "zone-a",
            ownerName: CKCurrentUserDefaultName
        )
        let first = makeSynchronizer(
            transport: AccountFencingTransport(),
            identifier: "shared-identifier",
            containerIdentifier: "iCloud.one",
            recordZoneID: firstZone
        )
        let second = makeSynchronizer(
            transport: AccountFencingTransport(),
            identifier: "shared-identifier",
            containerIdentifier: "iCloud.two",
            recordZoneID: firstZone
        )
        let third = makeSynchronizer(
            transport: AccountFencingTransport(),
            identifier: "shared-identifier",
            containerIdentifier: "iCloud.one",
            recordZoneID: CKRecordZone.ID(
                zoneName: "zone-b",
                ownerName: CKCurrentUserDefaultName
            )
        )

        XCTAssertNotEqual(first.durableStateNamespace, second.durableStateNamespace)
        XCTAssertNotEqual(first.durableStateNamespace, third.durableStateNamespace)
        XCTAssertTrue(first.durableStateNamespace.hasPrefix("BigSyncKit.v3."))
    }

    @BigSyncBackgroundActor
    func testStableDurableStateZoneKeepsNamespaceWhileTransportZoneChanges() async {
        let stableStateZone = CKRecordZone.ID(
            zoneName: "durable-state-zone",
            ownerName: CKCurrentUserDefaultName
        )
        let firstTransportZone = CKRecordZone.ID(
            zoneName: "transport-zone-a",
            ownerName: CKCurrentUserDefaultName
        )
        let secondTransportZone = CKRecordZone.ID(
            zoneName: "transport-zone-b",
            ownerName: CKCurrentUserDefaultName
        )
        let identifier = "stable-durable-state-identifier"

        let first = makeSynchronizer(
            transport: AccountFencingTransport(),
            identifier: identifier,
            recordZoneID: firstTransportZone,
            durableStateRecordZoneID: stableStateZone
        )
        let second = makeSynchronizer(
            transport: AccountFencingTransport(),
            identifier: identifier,
            recordZoneID: secondTransportZone,
            durableStateRecordZoneID: stableStateZone
        )

        XCTAssertEqual(first.durableStateNamespace, second.durableStateNamespace)
        XCTAssertEqual(first.recordZoneID, firstTransportZone)
        XCTAssertEqual(second.recordZoneID, secondTransportZone)
        XCTAssertNotEqual(first.recordZoneID, second.recordZoneID)
    }

    @BigSyncBackgroundActor
    func testVerifiedPortActivatesExactPendingBindingAndRequiresWorkerRestart()
    async throws {
        let transport = AccountFencingTransport()
        let store = AccountFencingStore()
        let identity = AccountFencingAccountIdentity("account-a")
        let synchronizer = makeSynchronizer(
            transport: transport,
            store: store,
            accountIdentifierProvider: { await identity.current() },
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: { _ in }
        )
        try await synchronizer._test_validateSynchronizationAccount()
        await identity.replace(with: "account-b")
        let requirement: BigSyncCloudAccountPortRequirement
        do {
            try await synchronizer._test_validateSynchronizationAccount()
            XCTFail("Expected a port requirement")
            return
        } catch BigSyncCloudAccountPortError.required(let value) {
            requirement = value
        }

        try await synchronizer.activateCloudAccountPort(requirement)

        XCTAssertNil(try synchronizer.pendingCloudAccountPortRequirement())
        do {
            _ = try await synchronizer.synchronize()
            XCTFail("Expected the old-zone worker to require a restart")
        } catch let error as BigSyncCloudAccountPortError {
            XCTAssertEqual(error, .workerRestartRequired)
        }
        XCTAssertEqual(transport.operationCount, 0)
    }

    @BigSyncBackgroundActor
    func testPortBindingCommitRetiresWorkerEvenWhenAccountMarkerCannotFollow() async throws {
        for revokeDuringWrite in [true, false] {
            let transport = AccountFencingTransport()
            let store = AccountFencingStore()
            let identity = AccountFencingAccountIdentity("account-a")
            let synchronizer = makeSynchronizer(
                transport: transport,
                store: store,
                accountIdentifierProvider: { await identity.current() },
                accountReplacementPolicy: .requireExplicitDatasetPort,
                initialReplicaBindingAdmissionHandler: { _ in }
            )
            try await synchronizer._test_validateSynchronizationAccount()
            await identity.replace(with: "account-b")
            let requirement: BigSyncCloudAccountPortRequirement
            do {
                try await synchronizer._test_validateSynchronizationAccount()
                XCTFail("Expected a port requirement")
                return
            } catch BigSyncCloudAccountPortError.required(let pending) {
                requirement = pending
            }
            let key = synchronizer.durableStateKey("CloudKitAccountIdentifier")
            let previous = store.object(forKey: key) as? String
            if revokeDuringWrite {
                let fence = synchronizer.accountScopeAuthorityFence
                store.onBindingWrite = { fence.poison() }
            } else {
                store.undurableKeySubstring = "CloudKitAccountIdentifier"
            }
            do {
                try await synchronizer.activateCloudAccountPort(requirement)
                XCTFail("The interrupted port reported success")
            } catch is CancellationError {
                XCTAssertTrue(revokeDuringWrite)
                XCTAssertEqual(store.object(forKey: key) as? String, previous)
            } catch is DurableKeyValueStoreError {
                XCTAssertFalse(revokeDuringWrite)
            }
            store.undurableKeySubstring = nil
            XCTAssertNil(try synchronizer.pendingCloudAccountPortRequirement())
            do {
                _ = try await synchronizer.synchronize()
                XCTFail("The old worker accepted a post-port sync")
            } catch let error as BigSyncCloudAccountPortError {
                XCTAssertEqual(error, .workerRestartRequired)
            }
            XCTAssertEqual(transport.operationCount, 0)
        }
    }

    @BigSyncBackgroundActor
    func testPortActivationRejectsTheWrongDestinationAccount() async throws {
        let transport = AccountFencingTransport()
        let identity = AccountFencingAccountIdentity("account-a")
        let synchronizer = makeSynchronizer(
            transport: transport,
            accountIdentifierProvider: { await identity.current() },
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: { _ in }
        )
        try await synchronizer._test_validateSynchronizationAccount()
        await identity.replace(with: "account-b")
        let requirement: BigSyncCloudAccountPortRequirement
        do {
            try await synchronizer._test_validateSynchronizationAccount()
            XCTFail("Expected a port requirement")
            return
        } catch BigSyncCloudAccountPortError.required(let value) {
            requirement = value
        }
        await identity.replace(with: "account-c")

        do {
            try await synchronizer.activateCloudAccountPort(requirement)
            XCTFail("Expected the wrong account to be rejected")
        } catch let error as BigSyncCloudAccountPortError {
            XCTAssertEqual(error, .corruptRequirement)
        }
        XCTAssertEqual(
            try synchronizer.pendingCloudAccountPortRequirement(),
            requirement
        )
        XCTAssertEqual(transport.operationCount, 0)
    }

    @BigSyncBackgroundActor
    func testTerminalPublicationEvidenceRestoresOnlyForExactTransportBoundary()
    async throws {
        let store = AccountFencingStore()
        let identity = AccountFencingAccountIdentity("account-a")
        let identifier = "publication-evidence-\(UUID().uuidString)"
        let zoneID = makeZoneID()
        let first = makeSynchronizer(
            transport: AccountFencingTransport(),
            store: store,
            identifier: identifier,
            recordZoneID: zoneID,
            accountIdentifierProvider: { await identity.current() },
            accountReplacementPolicy: .localDatasetRebootstrap,
            initialReplicaBindingAdmissionHandler: { _ in }
        )
        let firstAdapter = AccountFencingModelAdapter(zoneID: zoneID)
        firstAdapter.consumedBoundaryIdentifier = "boundary-a"
        firstAdapter.feedEpoch = 7
        first.addModelAdapter(firstAdapter)
        first.domainPublicationScopeIdentifierProvider = { "dataset-a" }

        let firstResult = try await first.synchronize()
        XCTAssertNotNil(firstResult.receipt)

        func reopened(
            accountIdentifierProvider:
                @escaping CloudKitSynchronizer.AccountIdentifierProvider = {
                    "account-a"
                },
            recordZoneID: CKRecordZone.ID? = nil,
            boundary: String = "boundary-a",
            feedEpoch: Int = 7,
            hasPendingChanges: Bool = false
        ) -> CloudKitSynchronizer {
            let synchronizer = makeSynchronizer(
                transport: AccountFencingTransport(),
                store: store,
                identifier: identifier,
                recordZoneID: recordZoneID ?? zoneID,
                durableStateRecordZoneID: zoneID,
                accountIdentifierProvider: accountIdentifierProvider,
                accountReplacementPolicy: .localDatasetRebootstrap
            )
            let adapter = AccountFencingModelAdapter(
                zoneID: recordZoneID ?? zoneID
            )
            adapter.consumedBoundaryIdentifier = boundary
            adapter.feedEpoch = feedEpoch
            adapter.hasPendingTerminalChanges = hasPendingChanges
            synchronizer.addModelAdapter(adapter)
            return synchronizer
        }

        let matching = try await reopened()
            .restoredDurablePublicationEvidence()
        XCTAssertEqual(matching?.domainScopeIdentifier, "dataset-a")
        XCTAssertEqual(matching?.consumedServerBoundaryIdentifier, "boundary-a")
        XCTAssertEqual(matching?.changeFeedEpoch, 7)

        let wrongBoundary = try await reopened(boundary: "boundary-b")
            .restoredDurablePublicationEvidence()
        let wrongEpoch = try await reopened(feedEpoch: 8)
            .restoredDurablePublicationEvidence()
        let pendingChanges = try await reopened(hasPendingChanges: true)
            .restoredDurablePublicationEvidence()
        let wrongAccount = try await reopened(
            accountIdentifierProvider: { "account-b" }
        ).restoredDurablePublicationEvidence()
        let wrongZone = try await reopened(
            recordZoneID: makeZoneID()
        ).restoredDurablePublicationEvidence()
        XCTAssertNil(wrongBoundary)
        XCTAssertNil(wrongEpoch)
        XCTAssertNil(pendingChanges)
        XCTAssertNil(wrongAccount)
        XCTAssertNil(wrongZone)

        let fenced = reopened()
        fenced.accountScopeAuthorityFence.poison(requiresGenerationRotation: false)
        let fencedEvidence = try await fenced.restoredDurablePublicationEvidence()
        XCTAssertNil(fencedEvidence)

        let active = reopened()
        active.syncing = true
        let activeEvidence = try await active.restoredDurablePublicationEvidence()
        XCTAssertNil(activeEvidence)
        active.syncing = false

        let evidenceKey = first.durableStateKey("TerminalPublication.v1")
        var alteredEvidence = try XCTUnwrap(
            store.value(forKey: evidenceKey) as? [String: Any]
        )
        alteredEvidence["replicaBindingGenerationIdentifier"] =
            String(repeating: "f", count: 64)
        store.set(value: alteredEvidence, forKey: evidenceKey)
        let wrongBinding = try await reopened()
            .restoredDurablePublicationEvidence()
        XCTAssertNil(wrongBinding)
    }

    @BigSyncBackgroundActor
    func testNewDrainClearsPriorPublicationEvidenceBeforeInboundWork()
    async throws {
        let store = AccountFencingStore()
        let identifier = "publication-clear-\(UUID().uuidString)"
        let zoneID = makeZoneID()
        let synchronizer = makeSynchronizer(
            transport: AccountFencingTransport(),
            store: store,
            identifier: identifier,
            recordZoneID: zoneID,
            accountReplacementPolicy: .localDatasetRebootstrap,
            initialReplicaBindingAdmissionHandler: { _ in }
        )
        let adapter = AccountFencingModelAdapter(zoneID: zoneID)
        adapter.consumedBoundaryIdentifier = "boundary-a"
        adapter.feedEpoch = 3
        synchronizer.addModelAdapter(adapter)
        synchronizer.domainPublicationScopeIdentifierProvider = { "dataset-a" }
        let firstResult = try await synchronizer.synchronize()
        XCTAssertNotNil(firstResult.receipt)

        let evidenceKey = synchronizer.durableStateKey(
            "TerminalPublication.v1"
        )
        XCTAssertNotNil(store.value(forKey: evidenceKey))
        let observedKey = "test.publication-evidence-was-cleared"
        synchronizer.synchronizationWillConsumeServerChangesHandler = { _ in
            XCTAssertNil(store.value(forKey: evidenceKey))
            store.set(boolValue: true, forKey: observedKey)
        }

        let secondResult = try await synchronizer.synchronize()
        XCTAssertNotNil(secondResult.receipt)
        XCTAssertTrue(store.bool(forKey: observedKey))
        XCTAssertNotNil(store.value(forKey: evidenceKey))
    }

    @BigSyncBackgroundActor
    func testLocalDatasetRebootstrapActivatesDestinationAndCompletesRecovery()
    async throws {
        let store = AccountFencingStore()
        let identity = AccountFencingAccountIdentity("account-a")
        let admissions = InitialBindingAdmissionRecorder()
        let identifier = "local-rebootstrap-\(UUID().uuidString)"
        let zoneID = makeZoneID()
        let synchronizer = makeSynchronizer(
            transport: AccountFencingTransport(),
            store: store,
            identifier: identifier,
            recordZoneID: zoneID,
            accountIdentifierProvider: { await identity.current() },
            accountReplacementPolicy: .localDatasetRebootstrap,
            initialReplicaBindingAdmissionHandler: {
                await admissions.record($0)
            }
        )
        try await synchronizer._test_validateSynchronizationAccount()
        await identity.replace(with: "account-b")
        try await synchronizer._test_validateSynchronizationAccount()

        let destinationScope = CloudKitSynchronizer
            .accountScopeIdentifier(for: "account-b")
        let binding = try XCTUnwrap(BigSyncReplicaBindingStateStore.load(
            store: store,
            key: synchronizer.durableStateKey("ReplicaBinding.v1")
        ))
        XCTAssertEqual(binding.activeAccountScopeIdentifier, destinationScope)
        XCTAssertNil(binding.pendingPort)
        let admissionContexts = await admissions.contexts
        XCTAssertEqual(admissionContexts.count, 2)
        XCTAssertEqual(
            store.value(forKey: synchronizer.durableStateKey(
                "CloudKitAccountIdentifier"
            )) as? String,
            "account-b"
        )

        let adapter = AccountFencingModelAdapter(zoneID: zoneID)
        synchronizer.addModelAdapter(adapter)
        let synchronizationResult = try await synchronizer.synchronize()
        XCTAssertNotNil(synchronizationResult.receipt)
        XCTAssertEqual(adapter.preparedResetModes, [.localDatasetRebootstrap])
        let envelope = try XCTUnwrap(store.valuesWithPrefix(
            synchronizer.durableStateKey("ChangeFeedMigration.v3")
        ).values.first as? [String: Any])
        XCTAssertEqual(envelope["mode"] as? String, "localDatasetRebootstrap")
        XCTAssertEqual(envelope["phase"] as? String, "completed")
    }

    @BigSyncBackgroundActor
    func testLocalDatasetRebootstrapResumesPendingBindingAfterRelaunch()
    async throws {
        let store = AccountFencingStore()
        let identity = AccountFencingAccountIdentity("account-a")
        let identifier = "pending-rebootstrap-\(UUID().uuidString)"
        let zoneID = makeZoneID()
        let first = makeSynchronizer(
            transport: AccountFencingTransport(),
            store: store,
            identifier: identifier,
            recordZoneID: zoneID,
            accountIdentifierProvider: { await identity.current() },
            accountReplacementPolicy: .localDatasetRebootstrap,
            initialReplicaBindingAdmissionHandler: { context in
                if context.accountScopeIdentifier
                    == CloudKitSynchronizer.accountScopeIdentifier(
                        for: "account-b"
                    ) {
                    throw InitialBindingAdmissionTestError.rejected
                }
            }
        )
        try await first._test_validateSynchronizationAccount()
        await identity.replace(with: "account-b")
        do {
            try await first._test_validateSynchronizationAccount()
            XCTFail("Expected destination admission to fail")
        } catch InitialBindingAdmissionTestError.rejected {}
        XCTAssertNotNil(try first.pendingCloudAccountPortRequirement())

        let reopened = makeSynchronizer(
            transport: AccountFencingTransport(),
            store: store,
            identifier: identifier,
            recordZoneID: zoneID,
            accountIdentifierProvider: { await identity.current() },
            accountReplacementPolicy: .localDatasetRebootstrap,
            initialReplicaBindingAdmissionHandler: { _ in }
        )
        try await reopened._test_validateSynchronizationAccount()
        XCTAssertNil(try reopened.pendingCloudAccountPortRequirement())
        XCTAssertEqual(
            store.value(forKey: reopened.durableStateKey(
                "CloudKitAccountIdentifier"
            )) as? String,
            "account-b"
        )
    }

    @BigSyncBackgroundActor
    func testLocalDatasetRebootstrapAdmitsThirdAccountAfterFailedDestination()
    async throws {
        try await requireThirdAccountRebootstrap(
            reopenBeforeAdmission: false,
            rejectThirdAccount: false
        )
    }

    @BigSyncBackgroundActor
    func testLocalDatasetRebootstrapAdmitsThirdAccountAfterReopeningFailedDestination()
    async throws {
        try await requireThirdAccountRebootstrap(
            reopenBeforeAdmission: true,
            rejectThirdAccount: false
        )
    }

    @BigSyncBackgroundActor
    func testLocalDatasetRebootstrapRejectedThirdAccountRetainsRecoverableBinding()
    async throws {
        try await requireThirdAccountRebootstrap(
            reopenBeforeAdmission: false,
            rejectThirdAccount: true
        )
    }

    @BigSyncBackgroundActor
    private func requireThirdAccountRebootstrap(
        reopenBeforeAdmission: Bool,
        rejectThirdAccount: Bool
    ) async throws {
        let store = AccountFencingStore()
        let identity = AccountFencingAccountIdentity("account-a")
        let admissions = InitialBindingAdmissionRecorder()
        let identifier = "third-account-rebootstrap-\(UUID().uuidString)"
        let zoneID = makeZoneID()
        let sourceScope = CloudKitSynchronizer.accountScopeIdentifier(for: "account-a")
        let abandonedScope = CloudKitSynchronizer.accountScopeIdentifier(for: "account-b")
        let destinationScope = CloudKitSynchronizer.accountScopeIdentifier(for: "account-c")

        @BigSyncBackgroundActor
        func makeCandidate(rejectThird: Bool) -> CloudKitSynchronizer {
            makeSynchronizer(
                transport: AccountFencingTransport(),
                store: store,
                identifier: identifier,
                recordZoneID: zoneID,
                accountIdentifierProvider: { await identity.current() },
                accountReplacementPolicy: .localDatasetRebootstrap,
                initialReplicaBindingAdmissionHandler: { context in
                    await admissions.record(context)
                    if context.accountScopeIdentifier == abandonedScope
                        || (rejectThird && context.accountScopeIdentifier == destinationScope) {
                        throw InitialBindingAdmissionTestError.rejected
                    }
                }
            )
        }

        let first = makeCandidate(rejectThird: rejectThirdAccount)
        try await first._test_validateSynchronizationAccount()
        let bindingKey = first.durableStateKey("ReplicaBinding.v1")
        let originalBinding = try XCTUnwrap(
            BigSyncReplicaBindingStateStore.load(store: store, key: bindingKey)
        )
        await identity.replace(with: "account-b")
        do {
            try await first._test_validateSynchronizationAccount()
            XCTFail("Expected the abandoned destination admission to fail")
        } catch InitialBindingAdmissionTestError.rejected {}
        let abandoned = try XCTUnwrap(try first.pendingCloudAccountPortRequirement())
        XCTAssertEqual(abandoned.sourceAccountScopeIdentifier, sourceScope)
        XCTAssertEqual(abandoned.destinationAccountScopeIdentifier, abandonedScope)

        await identity.replace(with: "account-c")
        var candidate = reopenBeforeAdmission
            ? makeCandidate(rejectThird: rejectThirdAccount) : first
        if rejectThirdAccount {
            do {
                try await candidate._test_validateSynchronizationAccount()
                XCTFail("Expected the third account's fresh admission to fail")
            } catch InitialBindingAdmissionTestError.rejected {}
            let pending = try XCTUnwrap(try candidate.pendingCloudAccountPortRequirement())
            XCTAssertEqual(pending.sourceAccountScopeIdentifier, sourceScope)
            XCTAssertEqual(pending.destinationAccountScopeIdentifier, destinationScope)
            XCTAssertNotEqual(pending.transitionID, abandoned.transitionID)
            XCTAssertNotEqual(pending.bindingGenerationIdentifier, abandoned.bindingGenerationIdentifier)
            let retained = try XCTUnwrap(
                BigSyncReplicaBindingStateStore.load(store: store, key: bindingKey)
            )
            XCTAssertEqual(retained.activeGenerationIdentifier, originalBinding.activeGenerationIdentifier)
            XCTAssertEqual(retained.datasetOwnerAccountScopeIdentifier, sourceScope)
            XCTAssertEqual(
                store.value(forKey: candidate.durableStateKey("CloudKitAccountIdentifier")) as? String,
                "account-a"
            )
            // A restart must resume C's exact pending generation rather than
            // revive B's transfer or publish a new one over C's failed attempt.
            candidate = makeCandidate(rejectThird: false)
            try await candidate._test_validateSynchronizationAccount()
            let recovered = try XCTUnwrap(
                BigSyncReplicaBindingStateStore.load(store: store, key: bindingKey)
            )
            XCTAssertEqual(recovered.activeGenerationIdentifier, pending.bindingGenerationIdentifier)
        } else {
            try await candidate._test_validateSynchronizationAccount()
        }

        let activated = try XCTUnwrap(
            BigSyncReplicaBindingStateStore.load(store: store, key: bindingKey)
        )
        XCTAssertEqual(activated.activeAccountScopeIdentifier, destinationScope)
        XCTAssertNil(activated.pendingPort)
        XCTAssertNotEqual(activated.activeGenerationIdentifier, abandoned.bindingGenerationIdentifier)
        XCTAssertEqual(
            store.value(forKey: candidate.durableStateKey("CloudKitAccountIdentifier")) as? String,
            "account-c"
        )
        let contexts = await admissions.contexts
        XCTAssertEqual(contexts.map(\.accountScopeIdentifier),
                       rejectThirdAccount
                           ? [sourceScope, abandonedScope, destinationScope, destinationScope]
                           : [sourceScope, abandonedScope, destinationScope])
        XCTAssertEqual(contexts.last?.replicaBindingGenerationIdentifier,
                       activated.activeGenerationIdentifier)

        let adapter = AccountFencingModelAdapter(zoneID: zoneID)
        candidate.addModelAdapter(adapter)
        let result = try await candidate.synchronize()
        XCTAssertNotNil(result.receipt)
        XCTAssertEqual(adapter.preparedResetModes, [.localDatasetRebootstrap])
    }

    @BigSyncBackgroundActor
    func testLocalDatasetRebootstrapRecoversActivationBeforeAccountPublication()
    async throws {
        let store = AccountFencingStore()
        let identity = AccountFencingAccountIdentity("account-a")
        let identifier = "activated-rebootstrap-\(UUID().uuidString)"
        let zoneID = makeZoneID()
        let first = makeSynchronizer(
            transport: AccountFencingTransport(),
            store: store,
            identifier: identifier,
            recordZoneID: zoneID,
            accountIdentifierProvider: { await identity.current() },
            accountReplacementPolicy: .localDatasetRebootstrap,
            initialReplicaBindingAdmissionHandler: { context in
                if context.accountScopeIdentifier
                    == CloudKitSynchronizer.accountScopeIdentifier(
                        for: "account-b"
                    ) {
                    throw InitialBindingAdmissionTestError.rejected
                }
            }
        )
        try await first._test_validateSynchronizationAccount()
        await identity.replace(with: "account-b")
        do {
            try await first._test_validateSynchronizationAccount()
            XCTFail("Expected destination admission to fail")
        } catch InitialBindingAdmissionTestError.rejected {}
        let pending = try XCTUnwrap(
            first.pendingCloudAccountPortRequirement()
        )
        _ = try BigSyncReplicaBindingStateStore.activatePort(
            pending,
            store: store,
            key: first.durableStateKey("ReplicaBinding.v1")
        )

        let reopened = makeSynchronizer(
            transport: AccountFencingTransport(),
            store: store,
            identifier: identifier,
            recordZoneID: zoneID,
            accountIdentifierProvider: { await identity.current() },
            accountReplacementPolicy: .localDatasetRebootstrap,
            initialReplicaBindingAdmissionHandler: { _ in }
        )
        try await reopened._test_validateSynchronizationAccount()
        XCTAssertNil(try reopened.pendingCloudAccountPortRequirement())
        XCTAssertEqual(
            store.value(forKey: reopened.durableStateKey(
                "CloudKitAccountIdentifier"
            )) as? String,
            "account-b"
        )
        let envelope = try XCTUnwrap(store.valuesWithPrefix(
            reopened.durableStateKey("ChangeFeedMigration.v3")
        ).values.first as? [String: Any])
        XCTAssertEqual(envelope["mode"] as? String, "localDatasetRebootstrap")
        XCTAssertEqual(envelope["phase"] as? String, "requested")
    }

    @BigSyncBackgroundActor
    func testReturningToSourceCancelsPendingDestinationAndRebuildsJournal()
    async throws {
        let store = AccountFencingStore()
        let identity = AccountFencingAccountIdentity("account-a")
        let identifier = "return-source-rebootstrap-\(UUID().uuidString)"
        let synchronizer = makeSynchronizer(
            transport: AccountFencingTransport(),
            store: store,
            identifier: identifier,
            accountIdentifierProvider: { await identity.current() },
            accountReplacementPolicy: .localDatasetRebootstrap,
            initialReplicaBindingAdmissionHandler: { context in
                if context.accountScopeIdentifier
                    == CloudKitSynchronizer.accountScopeIdentifier(
                        for: "account-b"
                    ) {
                    throw InitialBindingAdmissionTestError.rejected
                }
            }
        )
        try await synchronizer._test_validateSynchronizationAccount()
        await identity.replace(with: "account-b")
        do {
            try await synchronizer._test_validateSynchronizationAccount()
            XCTFail("Expected destination admission to fail")
        } catch InitialBindingAdmissionTestError.rejected {}
        XCTAssertNotNil(try synchronizer.pendingCloudAccountPortRequirement())

        await identity.replace(with: "account-a")
        try await synchronizer._test_validateSynchronizationAccount()
        XCTAssertNil(try synchronizer.pendingCloudAccountPortRequirement())
        let envelope = try XCTUnwrap(store.valuesWithPrefix(
            synchronizer.durableStateKey("ChangeFeedMigration.v3")
        ).values.first as? [String: Any])
        XCTAssertEqual(envelope["mode"] as? String, "localDatasetRebootstrap")
        XCTAssertEqual(envelope["phase"] as? String, "requested")
    }

    @BigSyncBackgroundActor
    func testProductionSynchronizerAcceptsOnlyItsConstructorBoundZone() {
        let transport = AccountFencingTransport()
        let configuredZone = makeZoneID()
        let otherZone = makeZoneID()
        let synchronizer = CloudKitSynchronizer(
            identifier: UUID().uuidString,
            containerIdentifier: "iCloud.account-fencing",
            database: transport,
            recordZoneID: configuredZone,
            keyValueStore: AccountFencingStore(),
            accountIdentifierProvider: { "account-a" },
            accountStatusProvider: { .available },
            changeFeed: transport,
            subscriptionStore: transport,
            zoneStore: transport,
            recordStore: transport,
            logger: Logger(label: "BigSyncKitTests")
        )

        XCTAssertTrue(synchronizer.canAddModelAdapter(
            AccountFencingModelAdapter(zoneID: configuredZone)
        ))
        XCTAssertFalse(synchronizer.canAddModelAdapter(
            AccountFencingModelAdapter(zoneID: otherZone)
        ))
    }

    @BigSyncBackgroundActor
    func testZoneBoundClientsDoNotShareDurableCursorRetryHealthOrLifecycle()
    async throws {
        let store = AccountFencingStore()
        let identifier = "shared-identifier"
        let zoneA = CKRecordZone.ID(
            zoneName: "zone-a",
            ownerName: CKCurrentUserDefaultName
        )
        let zoneB = CKRecordZone.ID(
            zoneName: "zone-b",
            ownerName: CKCurrentUserDefaultName
        )
        let first = makeSynchronizer(
            transport: AccountFencingTransport(),
            store: store,
            identifier: identifier,
            recordZoneID: zoneA
        )
        let second = makeSynchronizer(
            transport: AccountFencingTransport(),
            store: store,
            identifier: identifier,
            recordZoneID: zoneB
        )
        let scope = CloudKitSynchronizer.accountScopeIdentifier(
            for: "account-a"
        )
        let context = CloudKitSynchronizer.RunContext(
            attemptID: UUID(),
            runID: UUID(),
            accountIdentifier: "account-a",
            accountScopeIdentifier: scope
        )

        first.storedDatabaseToken = DatabaseChangeCursor(
            serializedData: Data("zone-a-cursor".utf8)
        )
        first.persistTransientRetryState(
            context: context,
            notBefore: Date().addingTimeInterval(600),
            consecutiveFailures: 2
        )
        first.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
        try first._test_recordSyncHealth(
            .failed,
            accountIdentifier: "account-a",
            now: Date()
        )
        try first.markConfiguredZoneEstablished(
            zoneA,
            accountScopeIdentifier: scope
        )
        try first.requestChangeFeedRecovery(context: context)

        XCTAssertNil(second.storedDatabaseToken)
        XCTAssertNil(second._test_persistedTransientRetryNotBefore(
            accountScopeIdentifier: scope
        ))
        let secondHealth = try await second.syncHealthSnapshot()
        XCTAssertNil(secondHealth)
        XCTAssertNil(store.value(forKey: second.durableStateKey(
            "ZoneLifecycle.v3.\(scope).\(zoneB.ownerName).\(zoneB.zoneName)"
        )))
        XCTAssertNil(store.value(forKey: second.durableStateKey(
            "ChangeFeedMigration.v3.\(scope).\(zoneB.ownerName).\(zoneB.zoneName)"
        )))

        XCTAssertNotNil(first.storedDatabaseToken)
        XCTAssertNotNil(first._test_persistedTransientRetryNotBefore(
            accountScopeIdentifier: scope
        ))
        let firstHealth = try await first.syncHealthSnapshot()
        XCTAssertNotNil(firstHealth)
    }

    @BigSyncBackgroundActor
    func testUnqualifiedObsoleteStateIsIgnoredByZoneBoundNamespace() async throws {
        let store = AccountFencingStore()
        let transport = AccountFencingTransport()
        let zoneID = makeZoneID()
        let identifier = "obsolete-ignored-\(UUID().uuidString)"
        let synchronizer = makeSynchronizer(
            transport: transport,
            store: store,
            identifier: identifier,
            recordZoneID: zoneID,
            accountIdentifierProvider: { "account-a" }
        )
        let adapter = AccountFencingModelAdapter(zoneID: zoneID)
        synchronizer.addModelAdapter(adapter)
        let scope = CloudKitSynchronizer.accountScopeIdentifier(for: "account-a")
        store.set(
            value: "account-a",
            forKey: "\(identifier).BigSyncKitCloudKitAccountIdentifier"
        )
        let obsoletePrefix = "\(identifier).BigSyncKit.ZoneLifecycle.v1.\(scope).\(zoneID.ownerName).\(zoneID.zoneName)"
        store.set(boolValue: true, forKey: "\(obsoletePrefix).established")
        store.set(
            value: CloudKitZoneDeletionKind.purged.rawValue,
            forKey: "\(obsoletePrefix).terminal"
        )
        store.set(
            value: ["version": 1, "phase": "prepared", "epoch": 7],
            forKey: "\(identifier).BigSyncKit.ChangeFeedMigration.v1.\(scope).\(zoneID.ownerName).\(zoneID.zoneName)"
        )

        try await synchronizer._test_validateSynchronizationAccount()

        XCTAssertEqual(adapter.resetSyncCachesCount, 0)
        XCTAssertEqual(transport.operationCount, 0)
        XCTAssertNil(store.value(forKey: synchronizer.durableStateKey(
            "ZoneLifecycle.v3.\(scope).\(zoneID.ownerName).\(zoneID.zoneName)"
        )))
        XCTAssertNil(store.value(forKey: synchronizer.durableStateKey(
            "ChangeFeedMigration.v3.\(scope).\(zoneID.ownerName).\(zoneID.zoneName)"
        )))
        XCTAssertEqual(
            store.value(forKey: synchronizer.durableStateKey(
                "CloudKitAccountIdentifier"
            )) as? String,
            "account-a"
        )
    }

    @BigSyncBackgroundActor
    func testAccountReplacementDoesNotPublishNewAccountWhenRecoveryEnvelopeIsNotDurable()
    async throws {
        let store = AccountFencingStore()
        let zoneID = makeZoneID()
        let synchronizer = makeSynchronizer(
            transport: AccountFencingTransport(),
            store: store,
            recordZoneID: zoneID,
            accountIdentifierProvider: { "account-b" }
        )
        store.set(
            value: "account-a",
            forKey: synchronizer.durableStateKey(
                "CloudKitAccountIdentifier"
            )
        )
        let oldScope = CloudKitSynchronizer.accountScopeIdentifier(for: "account-a")
        synchronizer.storedDatabaseToken = DatabaseChangeCursor(
            serializedData: Data("old-account-cursor".utf8)
        )
        synchronizer.databaseSubscriptionID = "old-account-subscription"
        synchronizer.persistTransientRetryState(
            context: .init(
                attemptID: synchronizer.synchronizationAttemptID,
                runID: synchronizer.synchronizationRunID,
                accountIdentifier: "account-a",
                accountScopeIdentifier: oldScope
            ),
            notBefore: Date().addingTimeInterval(60),
            consecutiveFailures: 1
        )
        store.undurableKeySubstring = "ChangeFeedMigration.v3"

        do {
            try await synchronizer._test_validateSynchronizationAccount()
            XCTFail("Expected the migration durability fence to fail")
        } catch let error as ChangeFeedMigrationPersistenceError {
            XCTAssertEqual(error, .stateNotDurable)
        }

        XCTAssertEqual(
            store.value(forKey: synchronizer.durableStateKey(
                "CloudKitAccountIdentifier"
            )) as? String,
            "account-a"
        )
        XCTAssertTrue(store.valuesWithPrefix(
            synchronizer.durableStateKey("ChangeFeedMigration.v3")
        ).isEmpty)
        XCTAssertEqual(
            synchronizer.storedDatabaseToken?.serializedData,
            Data("old-account-cursor".utf8)
        )
        XCTAssertEqual(
            synchronizer.databaseSubscriptionID,
            "old-account-subscription"
        )
        // Restore durable reads after the injected write failure so we can
        // inspect what the aborted account replacement left behind.
        store.undurableKeySubstring = nil
        XCTAssertNotNil(synchronizer._test_persistedTransientRetryNotBefore(
            accountScopeIdentifier: oldScope
        ))
    }

    @BigSyncBackgroundActor
    func testUndurableZoneLifecycleWriteRollsBackInProcessState() throws {
        let store = AccountFencingStore()
        let zoneID = makeZoneID()
        let synchronizer = makeSynchronizer(
            transport: AccountFencingTransport(),
            store: store,
            recordZoneID: zoneID
        )
        let scope = CloudKitSynchronizer.accountScopeIdentifier(for: "account-a")
        synchronizer.activeRunContext = .init(
            attemptID: synchronizer.synchronizationAttemptID,
            runID: synchronizer.synchronizationRunID,
            accountIdentifier: "account-a",
            accountScopeIdentifier: scope
        )
        store.synchronizesDurably = false

        XCTAssertThrowsError(try synchronizer.markConfiguredZoneEstablished(
            zoneID,
            accountScopeIdentifier: scope
        ))
        XCTAssertThrowsError(try synchronizer.configuredZoneIsEstablished(zoneID))
        store.synchronizesDurably = true
        XCTAssertFalse(try synchronizer.configuredZoneIsEstablished(zoneID))
        XCTAssertNil(store.value(forKey: synchronizer.durableStateKey(
            "ZoneLifecycle.v3.\(scope).\(zoneID.ownerName).\(zoneID.zoneName)"
        )))
    }

    @BigSyncBackgroundActor
    func testSynchronizationBoundaryValidationRejectsAnotherRunOrAccount()
    throws {
        let synchronizer = makeSynchronizer(
            transport: AccountFencingTransport()
        )
        let accountScope = CloudKitSynchronizer.accountScopeIdentifier(
            for: "account-a"
        )
        let active = CloudKitSynchronizer.RunContext(
            attemptID: synchronizer.synchronizationAttemptID,
            runID: synchronizer.synchronizationRunID,
            accountIdentifier: "account-a",
            accountScopeIdentifier: accountScope
        )
        synchronizer.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
        synchronizer.activeRunContext = active

        XCTAssertNoThrow(try synchronizer.validateBoundaryContext(
            .init(context: active)
        ))

        let otherRun = CloudKitSynchronizer.RunContext(
            attemptID: active.attemptID,
            runID: UUID(),
            accountIdentifier: active.accountIdentifier,
            accountScopeIdentifier: active.accountScopeIdentifier
        )
        XCTAssertThrowsError(try synchronizer.validateBoundaryContext(
            .init(context: otherRun)
        )) { error in
            XCTAssertTrue(error is CancellationError)
        }

        let otherAccount = CloudKitSynchronizer.RunContext(
            attemptID: active.attemptID,
            runID: active.runID,
            accountIdentifier: "account-b",
            accountScopeIdentifier: CloudKitSynchronizer
                .accountScopeIdentifier(for: "account-b")
        )
        XCTAssertThrowsError(try synchronizer.validateBoundaryContext(
            .init(context: otherAccount)
        )) { error in
            XCTAssertTrue(error is CancellationError)
        }
    }

    @BigSyncBackgroundActor
    func testPrepublicationBoundaryValidationRejectsStaleRun() throws {
        let synchronizer = makeSynchronizer(
            transport: AccountFencingTransport()
        )
        let active = CloudKitSynchronizer.RunContext(
            attemptID: synchronizer.synchronizationAttemptID,
            runID: synchronizer.synchronizationRunID,
            accountIdentifier: "account-a",
            accountScopeIdentifier: CloudKitSynchronizer
                .accountScopeIdentifier(for: "account-a")
        )
        synchronizer.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
        synchronizer.activeRunContext = active
        let current = CloudKitSynchronizer.PrepublicationBoundaryContext(
            context: active,
            consumedServerBoundaryIdentifier: "cursor",
            didImportChanges: true
        )
        XCTAssertNoThrow(try synchronizer.validateBoundaryContext(current))

        synchronizer.activeRunContext = CloudKitSynchronizer.RunContext(
            attemptID: active.attemptID,
            runID: UUID(),
            accountIdentifier: active.accountIdentifier,
            accountScopeIdentifier: active.accountScopeIdentifier
        )
        XCTAssertThrowsError(try synchronizer.validateBoundaryContext(current)) {
            error in
            XCTAssertTrue(error is CancellationError)
        }
    }

    @BigSyncBackgroundActor
    func testExactSynchronizationBoundaryRevalidationRejectsAccountChangeBeforeApplicationMutation()
    async throws {
        let identity = AccountFencingAccountIdentity("account-a")
        let mutations = ApplicationBoundaryMutationRecorder()
        let synchronizer = makeSynchronizer(
            transport: AccountFencingTransport(),
            accountIdentifierProvider: { await identity.current() }
        )
        let active = CloudKitSynchronizer.RunContext(
            attemptID: synchronizer.synchronizationAttemptID,
            runID: synchronizer.synchronizationRunID,
            accountIdentifier: "account-a",
            accountScopeIdentifier: CloudKitSynchronizer
                .accountScopeIdentifier(for: "account-a")
        )
        synchronizer.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
        synchronizer.activeRunContext = active
        let boundary = CloudKitSynchronizer.SynchronizationBoundaryContext(
            context: active
        )

        // Models an account replacement while the application is suspended
        // fetching the dataset head.
        await identity.replace(with: "account-b")
        do {
            try await synchronizer.revalidateBoundaryContext(boundary)
            await mutations.recordMutation()
            XCTFail("Expected the old head result to lose mutation authority")
        } catch OneOffRecordZoneResetError.cloudKitAccountChanged {
            // Expected.
        }

        let mutationCount = await mutations.mutationCount
        XCTAssertEqual(mutationCount, 0)
        XCTAssertTrue(synchronizer.accountValidationRequired)
    }

    @BigSyncBackgroundActor
    func testExactPrepublicationRevalidationRejectsAccountChangeBeforeActivationMutation()
    async throws {
        let identity = AccountFencingAccountIdentity("account-a")
        let mutations = ApplicationBoundaryMutationRecorder()
        let synchronizer = makeSynchronizer(
            transport: AccountFencingTransport(),
            accountIdentifierProvider: { await identity.current() }
        )
        let active = CloudKitSynchronizer.RunContext(
            attemptID: synchronizer.synchronizationAttemptID,
            runID: synchronizer.synchronizationRunID,
            accountIdentifier: "account-a",
            accountScopeIdentifier: CloudKitSynchronizer
                .accountScopeIdentifier(for: "account-a")
        )
        synchronizer.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
        synchronizer.activeRunContext = active
        let boundary = CloudKitSynchronizer.PrepublicationBoundaryContext(
            context: active,
            consumedServerBoundaryIdentifier: "cursor",
            didImportChanges: true
        )

        await identity.replace(with: "account-b")
        do {
            try await synchronizer.revalidateBoundaryContext(boundary)
            await mutations.recordMutation()
            XCTFail("Expected stale activation recovery to be rejected")
        } catch OneOffRecordZoneResetError.cloudKitAccountChanged {
            // Expected.
        }

        let mutationCount = await mutations.mutationCount
        XCTAssertEqual(mutationCount, 0)
        XCTAssertTrue(synchronizer.accountValidationRequired)
    }

    @BigSyncBackgroundActor
    func testInitialAdmissionExactRevalidationRejectsAccountChangeBeforeApplicationMutation()
    async throws {
        let identity = AccountFencingAccountIdentity("account-a")
        let mutations = ApplicationBoundaryMutationRecorder()
        let reference = InitialAdmissionSynchronizerReference()
        let synchronizer = makeSynchronizer(
            transport: AccountFencingTransport(),
            accountIdentifierProvider: { await identity.current() },
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: { context in
                // Models the dataset-head fetch returning after the signed-in
                // account changed. Declaration, activation, and their
                // automatically tracked journal generations all sit after
                // this exact-account fence in the application.
                await identity.replace(with: "account-b")
                try await reference.revalidate(context)
                await mutations.recordMutation()
            }
        )
        reference.synchronizer = synchronizer

        do {
            try await synchronizer._test_validateSynchronizationAccount()
            XCTFail("Expected initial admission to reject the stale account")
        } catch OneOffRecordZoneResetError.cloudKitAccountChanged {
            // Expected.
        }

        let mutationCount = await mutations.mutationCount
        XCTAssertEqual(mutationCount, 0)
        XCTAssertNil(try synchronizer.accountScopeLease())
        XCTAssertTrue(synchronizer.accountValidationRequired)
    }

    @MainActor
    func testSyncStatusSurfacesDurableAccountPortRequirement() {
        var configuration = Realm.Configuration()
        configuration.inMemoryIdentifier = UUID().uuidString
        let viewModel = SyncStatusViewModel(
            realmConfiguration: configuration
        )
        let requirement = BigSyncCloudAccountPortRequirement(
            transitionID: UUID(),
            bindingGenerationIdentifier: String(repeating: "a", count: 64),
            sourceAccountScopeIdentifier: "account-a",
            destinationAccountScopeIdentifier: "account-b",
            detectedAt: Date(timeIntervalSince1970: 1_000)
        )

        viewModel.applySynchronizationFailure(
            BigSyncCloudAccountPortError.required(requirement)
        )

        XCTAssertEqual(viewModel.cloudAccountPortRequirement, requirement)
        XCTAssertTrue(viewModel.syncFailed)
        XCTAssertEqual(
            viewModel.syncStatus,
            "iCloud Account Change Requires Data Transfer"
        )
        XCTAssertEqual(
            viewModel.cloudKitSyncHealthText,
            "Your iCloud account changed; Manabi data must be moved before sync can resume"
        )
    }

    @BigSyncBackgroundActor
    func testCancelledWorkerPreflightDoesNotScheduleRetry() async throws {
        let entered = expectation(description: "account preflight entered")
        let release = ClosureRestorationGate()
        let availabilityGate = CloudKitAccountAvailabilityGate(
            statusProvider: { _ in
                entered.fulfill()
                await release.wait()
                return .failed
            },
            deadlineNanoseconds: 60_000_000_000
        )
        let worker = BigSyncBackgroundActor(
            accountAvailabilityGate: availabilityGate
        )
        let synchronizer = makeSynchronizer(
            transport: AccountFencingTransport()
        )
        worker._test_installSynchronizer(
            synchronizer,
            performsAccountAvailabilityPreflight: true
        )
        addTeardownBlock { @BigSyncBackgroundActor in
            await release.open()
            await worker.cancelSynchronization()
            await synchronizer.cancelSynchronizationAndWait()
        }

        let request = Task { @BigSyncBackgroundActor in
            await worker.synchronizeCloudKit()
        }
        await fulfillment(of: [entered], timeout: 2)
        request.cancel()
        _ = await request.value

        XCTAssertFalse(worker._test_hasScheduledAccountAvailabilityRetry)
        XCTAssertEqual(synchronizer.modelAdapters.count, 0)
    }

    @BigSyncBackgroundActor
    private func makeSynchronizer(
        transport: AccountFencingTransport,
        store: KeyValueStore = AccountFencingStore(),
        identifier: String = UUID().uuidString,
        containerIdentifier: String = "iCloud.account-fencing",
        recordZoneID: CKRecordZone.ID = CKRecordZone.ID(
            zoneName: "BigSyncKit",
            ownerName: CKCurrentUserDefaultName
        ),
        durableStateRecordZoneID: CKRecordZone.ID? = nil,
        accountIdentifierProvider: @escaping CloudKitSynchronizer.AccountIdentifierProvider = {
            "account-a"
        },
        accountStatusProvider: @escaping CloudKitSynchronizer.AccountStatusProvider = {
            .available
        },
        accountReplacementPolicy: BigSyncCloudAccountReplacementPolicy =
            .serverReconciliation,
        initialReplicaBindingAdmissionHandler:
            BigSyncBackgroundWorkerConfiguration
                .InitialReplicaBindingAdmissionHandler? = nil
    ) -> CloudKitSynchronizer {
        let synchronizer = CloudKitSynchronizer(
            identifier: identifier,
            containerIdentifier: containerIdentifier,
            database: transport,
            recordZoneID: recordZoneID,
            durableStateRecordZoneID: durableStateRecordZoneID,
            keyValueStore: store,
            accountIdentifierProvider: accountIdentifierProvider,
            accountStatusProvider: accountStatusProvider,
            changeFeed: transport,
            subscriptionStore: transport,
            zoneStore: transport,
            recordStore: transport,
            initialReplicaBindingAdmissionHandler:
                initialReplicaBindingAdmissionHandler,
            accountReplacementPolicy: accountReplacementPolicy,
            logger: Logger(label: "BigSyncKitTests")
        )
#if DEBUG
        synchronizer._allowRecordZoneRebindingForTesting()
#endif
        return synchronizer
    }

    private func makeZoneID() -> CKRecordZone.ID {
        CKRecordZone.ID(
            zoneName: "account-fencing-\(UUID().uuidString)",
            ownerName: CKCurrentUserDefaultName
        )
    }
}

private actor ClosureRestorationGate {
    private var isOpen = false
    private var observedFirstEntry = false
    private var waiters = [CheckedContinuation<Void, Never>]()
    func observeFirstEntry(_ expectation: XCTestExpectation) {
        guard !observedFirstEntry else { return }
        observedFirstEntry = true
        expectation.fulfill()
    }
    func wait() async {
        if isOpen { return }
        await withCheckedContinuation { waiters.append($0) }
    }
    func open() {
        isOpen = true
        let current = waiters
        waiters.removeAll()
        for waiter in current { waiter.resume() }
    }
}

private actor ClosureRestorationAccount {
    private var hold = false
    let entered: XCTestExpectation
    let release = ClosureRestorationGate()
    init(entered: XCTestExpectation) { self.entered = entered }
    func arm() { hold = true }
    func current() async -> String {
        if hold {
            hold = false
            entered.fulfill()
            await release.wait()
        }
        return "account-a"
    }
}

private actor ClosureRestorationDelivery {
    private(set) var count = 0
    private(set) var sawNil = false
    func receive(_ evidence: BigSyncDurablePublicationEvidence?) {
        count += 1
        sawNil = evidence == nil
    }
}

extension CloudKitSynchronizerAccountFencingTests {
    @BigSyncBackgroundActor
    func testClosureObsoleteNegativeRestorationDoesNotInvalidateNewLiveCompletion() async throws {
        let entered = expectation(description: "restoration account inspection held")
        let account = ClosureRestorationAccount(entered: entered)
        let transport = AccountFencingTransport()
        let sync = makeSynchronizer(
            transport: transport,
            store: AccountFencingStore(),
            identifier: "negative-delivery-\(UUID().uuidString)",
            recordZoneID: makeZoneID(),
            accountIdentifierProvider: { await account.current() },
            accountReplacementPolicy: .localDatasetRebootstrap,
            initialReplicaBindingAdmissionHandler: { _ in }
        )
        let adapter = AccountFencingModelAdapter(zoneID: sync.recordZoneID)
        adapter.consumedBoundaryIdentifier = "boundary-a"
        adapter.feedEpoch = 7
        sync.addModelAdapter(adapter)
        sync.domainPublicationScopeIdentifierProvider = { "dataset-a" }
        let original = try await sync.synchronize()
        XCTAssertNotNil(original.receipt)
        await account.arm()
        let delivery = ClosureRestorationDelivery()
        let inspection = Task { @BigSyncBackgroundActor in
            try await sync.restoreDurablePublicationEvidence(deliveringTo: {
                await delivery.receive($0)
            })
        }
        await fulfillment(of: [entered], timeout: 5)
        // Direct synchronize() is public and can overtake the worker's earlier
        // read-only inspection; no internal attempt state is fabricated here.
        let newer = try await sync.synchronize()
        XCTAssertNotNil(newer.receipt)
        XCTAssertNotEqual(original.receipt?.runID, newer.receipt?.runID)
        await account.release.open()
        let delivered = try await inspection.value
        XCTAssertFalse(delivered)
        let count = await delivery.count
        XCTAssertEqual(count, 0, "Obsolete nil evidence must not discard a newer live completion")
        XCTAssertFalse(sync.synchronizationDrainIsActive)
        await sync.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testClosureCurrentNegativeRestorationDeliversOnceAndRetainsCallbackBarrier() async throws {
        let transport = AccountFencingTransport()
        let sync = makeSynchronizer(transport: transport)
        sync.addModelAdapter(AccountFencingModelAdapter(zoneID: sync.recordZoneID))
        let entered = expectation(description: "negative restoration handler entered")
        let finished = expectation(description: "replacement completes after restoration")
        let release = ClosureRestorationGate()
        let delivery = ClosureRestorationDelivery()
        let restoration = Task { @BigSyncBackgroundActor in
            try await sync.restoreDurablePublicationEvidence(deliveringTo: { evidence in
                await delivery.receive(evidence)
                entered.fulfill()
                await release.wait()
            })
        }
        await fulfillment(of: [entered], timeout: 5)
        let before = transport.databaseChangeFetchCount
        let replacement = Task { @BigSyncBackgroundActor in
            defer { finished.fulfill() }
            do {
                let result = try await sync.synchronize()
                XCTAssertNotNil(result.receipt)
            } catch { XCTFail("Replacement failed: \(error)") }
        }
        for _ in 0..<100 { await Task.yield() }
        XCTAssertTrue(sync.synchronizationDrainIsActive)
        XCTAssertNil(sync.activeRunContext)
        XCTAssertEqual(transport.databaseChangeFetchCount, before)
        await release.open()
        let delivered = try await restoration.value
        XCTAssertTrue(delivered)
        await fulfillment(of: [finished], timeout: 5)
        if sync.synchronizationDrainIsActive { sync.cancelSynchronization() }
        await replacement.value
        let count = await delivery.count
        let sawNil = await delivery.sawNil
        XCTAssertEqual(count, 1)
        XCTAssertTrue(sawNil)
        await sync.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testWorkerRetriesRestorationSupersededDuringAccountInspection() async throws {
        let entered = expectation(description: "worker restoration account inspection held")
        let account = ClosureRestorationAccount(entered: entered)
        let (sync, _) = try await publicationTailFixture(
            accountIdentifierProvider: { await account.current() }
        )
        let worker = publicationRestorationWorker(for: sync)
        let delivery = ClosureRestorationDelivery()
        await account.arm()
        worker._test_installPublicationRestorationHandler { evidence in
            await delivery.receive(evidence)
        }
        addTeardownBlock { await account.release.open() }
        await fulfillment(of: [entered], timeout: 5)
        await worker.cancelSynchronization()
        await account.release.open()
        let interrupted = await worker.awaitCloudKitE2EPublicationRestoration()
        XCTAssertNil(interrupted)
        let beforeRetry = await delivery.count
        XCTAssertEqual(beforeRetry, 0)

        _ = await worker.synchronizeCloudKit()
        let restored = await worker.awaitCloudKitE2EPublicationRestoration()
        XCTAssertEqual(restored?.consumedServerBoundaryIdentifier, "publication-tail-boundary")
        let afterRetry = await delivery.count
        let sawNil = await delivery.sawNil
        XCTAssertEqual(afterRetry, 1)
        XCTAssertFalse(sawNil)

        _ = await worker.synchronizeCloudKit()
        let afterSuccess = await delivery.count
        XCTAssertEqual(afterSuccess, 1, "Accepted restoration must not replay")
    }

    @BigSyncBackgroundActor
    func testWorkerPublishesRestorationEvidenceOnlyAfterHandlerAcceptsIt() async throws {
        let (sync, _) = try await publicationTailFixture()
        let worker = publicationRestorationWorker(for: sync)
        let acceptance = ClosureRestorationAcceptance()
        worker._test_installPublicationRestorationHandler { evidence in
            try await acceptance.receive(evidence)
        }

        let rejected = await worker.awaitCloudKitE2EPublicationRestoration()
        XCTAssertNil(rejected, "Rejected evidence must not appear as restored success")
        let rejectedAttempts = await acceptance.count
        XCTAssertEqual(rejectedAttempts, 1)

        _ = await worker.synchronizeCloudKit()
        let accepted = await worker.awaitCloudKitE2EPublicationRestoration()
        XCTAssertEqual(accepted?.consumedServerBoundaryIdentifier, "publication-tail-boundary")
        let acceptedAttempts = await acceptance.count
        XCTAssertEqual(acceptedAttempts, 2)

        _ = await worker.synchronizeCloudKit()
        let finalAttempts = await acceptance.count
        XCTAssertEqual(finalAttempts, 2)
    }

    @BigSyncBackgroundActor
    private func publicationRestorationWorker(for sync: CloudKitSynchronizer) -> BigSyncBackgroundActor {
        let worker = BigSyncBackgroundActor(accountAvailabilityGate: CloudKitAccountAvailabilityGate(
            statusProvider: { _ in .failed },
            deadlineNanoseconds: 5_000_000_000
        ))
        worker._test_installSynchronizer(sync)
        addTeardownBlock { @BigSyncBackgroundActor in
            await worker.cancelSynchronization()
        }
        return worker
    }
}

private actor ClosureRestorationAcceptance {
    private(set) var count = 0
    func receive(_ evidence: BigSyncDurablePublicationEvidence?) throws {
        count += 1
        XCTAssertNotNil(evidence)
        if count == 1 { throw CancellationError() }
    }
}

@BigSyncBackgroundActor
private final class AccountAuthorityFenceReference: @unchecked Sendable {
    weak var synchronizer: CloudKitSynchronizer?
    private var shouldPoison = false

    func arm() {
        shouldPoison = true
    }

    func poison() {
        synchronizer?.accountScopeAuthorityFence.poison()
    }

    func poisonIfArmed() {
        guard shouldPoison else { return }
        shouldPoison = false
        poison()
    }
}

extension CloudKitSynchronizerAccountFencingTests {
    @BigSyncBackgroundActor
    func testAccountStatusPreflightCannotAdoptAuthorityPoisonedAfterCapture()
    async throws {
        let authority = AccountAuthorityFenceReference()
        let synchronizer = makeSynchronizer(
            transport: AccountFencingTransport(),
            accountStatusProvider: {
                await authority.poison()
                return .available
            }
        )
        authority.synchronizer = synchronizer

        do {
            try await synchronizer._test_validateAccountBootstrap()
            XCTFail("Expected the preflight authority generation to be stale")
        } catch is CancellationError {
        }

        XCTAssertNil(try synchronizer.accountScopeLease())
        XCTAssertTrue(synchronizer.accountValidationRequired)
    }

    @BigSyncBackgroundActor
    func testInitialAdmissionRevalidationRejectsAuthorityGenerationChangeBeforeMutation()
    async throws {
        let mutations = ApplicationBoundaryMutationRecorder()
        let admissionReference = InitialAdmissionSynchronizerReference()
        let authority = AccountAuthorityFenceReference()
        let synchronizer = makeSynchronizer(
            transport: AccountFencingTransport(),
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: { context in
                await authority.poison()
                try await admissionReference.revalidate(context)
                await mutations.recordMutation()
            }
        )
        admissionReference.synchronizer = synchronizer
        authority.synchronizer = synchronizer

        do {
            try await synchronizer._test_validateSynchronizationAccount()
            XCTFail("Expected the admission authority generation to be stale")
        } catch is CancellationError {
        }

        let mutationCount = await mutations.mutationCount
        XCTAssertEqual(mutationCount, 0)
        XCTAssertNil(try synchronizer.accountScopeLease())
    }

    @BigSyncBackgroundActor
    func testExplicitPortActivationRejectsAuthorityGenerationChangeAcrossAccountAwait()
    async throws {
        let identity = AccountFencingAccountIdentity("account-a")
        let authority = AccountAuthorityFenceReference()
        let synchronizer = makeSynchronizer(
            transport: AccountFencingTransport(),
            accountIdentifierProvider: {
                let account = await identity.current()
                await authority.poisonIfArmed()
                return account
            },
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: { _ in }
        )
        authority.synchronizer = synchronizer
        try await synchronizer._test_validateSynchronizationAccount()
        await identity.replace(with: "account-b")

        let requirement: BigSyncCloudAccountPortRequirement
        do {
            try await synchronizer._test_validateSynchronizationAccount()
            XCTFail("Expected an explicit dataset port requirement")
            return
        } catch BigSyncCloudAccountPortError.required(let pending) {
            requirement = pending
        }

        await authority.arm()
        do {
            try await synchronizer.activateCloudAccountPort(requirement)
            XCTFail("Expected stale port activation authority to be rejected")
        } catch is CancellationError {
        }

        XCTAssertEqual(
            try synchronizer.pendingCloudAccountPortRequirement(),
            requirement
        )
        XCTAssertNil(try synchronizer.accountScopeLease())
    }
}

extension CloudKitSynchronizerAccountFencingTests {
    @BigSyncBackgroundActor
    func testExplicitPortActivationRevalidatesAfterAccountNotificationWithoutOpeningWriterAuthority()
    async throws {
        let identity = AccountFencingAccountIdentity("account-a")
        let transport = AccountFencingTransport()
        let synchronizer = makeSynchronizer(
            transport: transport,
            accountIdentifierProvider: { await identity.current() },
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: { _ in }
        )
        try await synchronizer._test_validateSynchronizationAccount()
        await identity.replace(with: "account-b")
        let observerFinished = expectation(description: "account notification invalidated authority")
        synchronizer._testAccountChangeObserverDidFinishHandler = {
            observerFinished.fulfill()
        }
        // No adapter: the real observer invalidates authority but does not
        // start an unrelated drain. The validation below discovers the port.
        NotificationCenter.default.post(name: .CKAccountChanged, object: nil)
        await fulfillment(of: [observerFinished], timeout: 2)

        let requirement: BigSyncCloudAccountPortRequirement
        do {
            try await synchronizer._test_validateSynchronizationAccount()
            XCTFail("Expected an explicit dataset port requirement")
            return
        } catch BigSyncCloudAccountPortError.required(let pending) {
            requirement = pending
        }

        XCTAssertTrue(synchronizer.accountScopeAuthorityFence.rejectsAuthority)
        try await synchronizer.activateCloudAccountPort(requirement)

        XCTAssertNil(try synchronizer.pendingCloudAccountPortRequirement())
        XCTAssertTrue(synchronizer.accountScopeAuthorityFence.rejectsAuthority)
        XCTAssertTrue(synchronizer.accountValidationRequired)
        XCTAssertNil(try synchronizer.accountScopeLease())
        XCTAssertEqual(transport.operationCount, 0)
    }

    @BigSyncBackgroundActor
    func testExplicitPortActivationRevalidatesPersistedRequirementAfterRestart()
    async throws {
        let identity = AccountFencingAccountIdentity("account-a")
        let store = AccountFencingStore()
        let identifier = UUID().uuidString
        let original = makeSynchronizer(
            transport: AccountFencingTransport(),
            store: store,
            identifier: identifier,
            accountIdentifierProvider: { await identity.current() },
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: { _ in }
        )
        try await original._test_validateSynchronizationAccount()
        await identity.replace(with: "account-b")
        let requirement: BigSyncCloudAccountPortRequirement
        do {
            try await original._test_validateSynchronizationAccount()
            XCTFail("Expected an explicit dataset port requirement")
            return
        } catch BigSyncCloudAccountPortError.required(let pending) {
            requirement = pending
        }
        let transport = AccountFencingTransport()
        let restarted = makeSynchronizer(
            transport: transport,
            store: store,
            identifier: identifier,
            accountIdentifierProvider: { await identity.current() },
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: { _ in }
        )
        XCTAssertTrue(restarted.accountScopeAuthorityFence.rejectsAuthority)
        try await restarted.activateCloudAccountPort(requirement)
        XCTAssertNil(try restarted.pendingCloudAccountPortRequirement())
        XCTAssertTrue(restarted.accountScopeAuthorityFence.rejectsAuthority)
        XCTAssertNil(try restarted.accountScopeLease())
        XCTAssertEqual(transport.operationCount, 0)
    }

    @BigSyncBackgroundActor
    func testExplicitPortActivationRejectsNotificationDuringFreshStatusValidation()
    async throws {
        let identity = AccountFencingAccountIdentity("account-a")
        let authority = AccountAuthorityFenceReference()
        let synchronizer = makeSynchronizer(
            transport: AccountFencingTransport(),
            accountIdentifierProvider: { await identity.current() },
            accountStatusProvider: {
                await authority.poisonIfArmed()
                return .available
            },
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: { _ in }
        )
        authority.synchronizer = synchronizer
        try await synchronizer._test_validateSynchronizationAccount()
        await identity.replace(with: "account-b")
        let requirement: BigSyncCloudAccountPortRequirement
        do {
            try await synchronizer._test_validateSynchronizationAccount()
            XCTFail("Expected an explicit dataset port requirement")
            return
        } catch BigSyncCloudAccountPortError.required(let pending) {
            requirement = pending
        }
        // Already-poisoned admission is safe only after fresh validation;
        // another poison while doing that validation must still win.
        await authority.poison()
        await authority.arm()
        do {
            try await synchronizer.activateCloudAccountPort(requirement)
            XCTFail("Expected notification during fresh validation to reject activation")
        } catch is CancellationError {
        }
        XCTAssertEqual(try synchronizer.pendingCloudAccountPortRequirement(), requirement)
        XCTAssertNil(try synchronizer.accountScopeLease())
    }

    @BigSyncBackgroundActor
    func testExplicitPortActivationRejectsUnauthenticatedAndUnavailableFreshStatus()
    async throws {
        for status in [CKAccountStatus.noAccount, .temporarilyUnavailable] {
            let identity = AccountFencingAccountIdentity("account-a")
            let synchronizer = makeSynchronizer(
                transport: AccountFencingTransport(),
                accountIdentifierProvider: { await identity.current() },
                accountStatusProvider: { status },
                accountReplacementPolicy: .requireExplicitDatasetPort,
                initialReplicaBindingAdmissionHandler: { _ in }
            )
            // This test hook isolates account identity/binding setup from status.
            try await synchronizer._test_validateSynchronizationAccount()
            await identity.replace(with: "account-b")
            let requirement: BigSyncCloudAccountPortRequirement
            do {
                try await synchronizer._test_validateSynchronizationAccount()
                XCTFail("Expected an explicit dataset port requirement")
                return
            } catch BigSyncCloudAccountPortError.required(let pending) {
                requirement = pending
            }
            let requestsBeforeActivation = await identity.requests()
            do {
                try await synchronizer.activateCloudAccountPort(requirement)
                XCTFail("Expected account unavailability to defer activation")
            } catch let error as CKError {
                XCTAssertEqual(error.code, status == .noAccount
                    ? .notAuthenticated : .accountTemporarilyUnavailable)
            }
            let requestsAfterActivation = await identity.requests()
            XCTAssertEqual(requestsAfterActivation, requestsBeforeActivation)
            XCTAssertEqual(try synchronizer.pendingCloudAccountPortRequirement(), requirement)
            XCTAssertNil(try synchronizer.accountScopeLease())
        }
    }

    @BigSyncBackgroundActor
    func testExplicitPortActivationHonorsStatusAndIdentityRetryFloors() async throws {
        let clock = PortAccountRetryClock()
        let probe = PortAccountRetryProbe()
        let identity = AccountFencingAccountIdentity("account-a")
        let transport = AccountFencingTransport()
        let synchronizer = makeSynchronizer(
            transport: transport,
            accountIdentifierProvider: {
                try await probe.recordIdentity(at: clock.now)
                return await identity.current()
            },
            accountStatusProvider: { try await probe.status(at: clock.now) },
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: { _ in }
        )
        synchronizer.accountRequestRetryClock = { clock.now }
        synchronizer.accountRequestRetrySleep = { clock.advance(by: $0) }
        try await synchronizer._test_validateSynchronizationAccount()
        await identity.replace(with: "account-b")

        let requirement: BigSyncCloudAccountPortRequirement
        do {
            try await synchronizer._test_validateSynchronizationAccount()
            XCTFail("Expected an explicit dataset port requirement")
            return
        } catch BigSyncCloudAccountPortError.required(let pending) {
            requirement = pending
        }
        await probe.beginActivation()

        let expectedErrors: [CKError.Code] = [
            .accountTemporarilyUnavailable, .requestRateLimited, .requestRateLimited,
        ]
        for errorCode in expectedErrors {
            do {
                try await synchronizer.activateCloudAccountPort(requirement)
                XCTFail("Expected the throttled activation to stop")
            } catch let error as CKError {
                XCTAssertEqual(error.code, errorCode)
            }
            XCTAssertEqual(try synchronizer.pendingCloudAccountPortRequirement(), requirement)
            XCTAssertNil(try synchronizer.accountScopeLease())
        }

        try await synchronizer.activateCloudAccountPort(requirement)

        let statusTimes = await probe.statusTimes
        let identityTimes = await probe.identityTimes
        XCTAssertEqual(statusTimes, [0, 120_000_000_000, 180_000_000_000, 270_000_000_000])
        XCTAssertEqual(identityTimes, [
            120_000_000_000, 180_000_000_000, 180_000_000_000, 270_000_000_000, 270_000_000_000,
        ])
        XCTAssertNil(try synchronizer.pendingCloudAccountPortRequirement())
        XCTAssertNil(try synchronizer.accountScopeLease())
        XCTAssertEqual(transport.operationCount, 0)
    }

    @BigSyncBackgroundActor
    func testConcurrentExplicitPortActivationsCommitOnlyOnce() async throws {
        let identity = AccountFencingAccountIdentity("account-a")
        let entered = expectation(description: "both activations await status")
        entered.expectedFulfillmentCount = 2
        let release = ClosureRestorationGate()
        let synchronizer = makeSynchronizer(
            transport: AccountFencingTransport(),
            accountIdentifierProvider: { await identity.current() },
            accountStatusProvider: {
                entered.fulfill()
                await release.wait()
                return .available
            },
            accountReplacementPolicy: .requireExplicitDatasetPort,
            initialReplicaBindingAdmissionHandler: { _ in }
        )
        try await synchronizer._test_validateSynchronizationAccount()
        await identity.replace(with: "account-b")
        let requirement: BigSyncCloudAccountPortRequirement
        do {
            try await synchronizer._test_validateSynchronizationAccount()
            XCTFail("Expected an explicit dataset port requirement")
            return
        } catch BigSyncCloudAccountPortError.required(let pending) {
            requirement = pending
        }
        addTeardownBlock { await release.open() }
        let first = Task { @BigSyncBackgroundActor in
            do {
                try await synchronizer.activateCloudAccountPort(requirement)
                return true
            } catch {
                return false
            }
        }
        let second = Task { @BigSyncBackgroundActor in
            do {
                try await synchronizer.activateCloudAccountPort(requirement)
                return true
            } catch {
                return false
            }
        }
        await fulfillment(of: [entered], timeout: 2)
        await release.open()
        let firstSucceeded = await first.value
        let secondSucceeded = await second.value
        XCTAssertNotEqual(firstSucceeded, secondSucceeded)
        XCTAssertNil(try synchronizer.pendingCloudAccountPortRequirement())
        XCTAssertNil(try synchronizer.accountScopeLease())
    }
}


@BigSyncBackgroundActor
private final class AccountChangeObserverInterleaving {
    let entered: [XCTestExpectation]
    let finished: [XCTestExpectation]
    let gates = [ClosureRestorationGate(), ClosureRestorationGate()]
    private(set) var enteredCount = 0
    private var exitedInvalidation = Set<Int>()
    private(set) var completions = [Int]()

    init(entered: [XCTestExpectation], finished: [XCTestExpectation]) {
        self.entered = entered
        self.finished = finished
    }

    func invalidate() async {
        let index = enteredCount
        enteredCount += 1
        guard gates.indices.contains(index) else {
            XCTFail("Unexpected additional account-change invalidation")
            return
        }
        entered[index].fulfill()
        await gates[index].wait()
        exitedInvalidation.insert(index)
    }

    func complete(_ index: Int) {
        XCTAssertTrue(
            exitedInvalidation.contains(index),
            "Observer completion must belong to its own invalidation task"
        )
        completions.append(index)
        finished[index].fulfill()
    }
}

extension CloudKitSynchronizerAccountFencingTests {
    @BigSyncBackgroundActor
    func testAccountChangeObserverCompletionKeepsRegistrationOrder()
    async throws {
        try await assertOverlappingAccountChangeCompletions(openSecondGateFirst: false)
    }

    @BigSyncBackgroundActor
    func testAccountChangeObserverCompletionAllowsReverseFinishOrder()
    async throws {
        try await assertOverlappingAccountChangeCompletions(openSecondGateFirst: true)
    }

    @BigSyncBackgroundActor
    private func waitForAccountChangeObserverRegistrationToConsume(
        _ synchronizer: CloudKitSynchronizer,
        file: StaticString = #filePath,
        line: UInt = #line
    ) async throws {
        let deadline = Date().addingTimeInterval(2)
        while synchronizer._testAccountChangeObserverDidFinishHandler != nil,
              Date() < deadline {
            try await Task.sleep(nanoseconds: 5_000_000)
        }
        XCTAssertNil(
            synchronizer._testAccountChangeObserverDidFinishHandler,
            "Posted observer task did not capture its completion handler",
            file: file,
            line: line
        )
    }

    @BigSyncBackgroundActor
    private func assertOverlappingAccountChangeCompletions(openSecondGateFirst: Bool)
    async throws {
        let interleaving = AccountChangeObserverInterleaving(
            entered: [
                expectation(description: "first observer invalidation entered"),
                expectation(description: "second observer invalidation entered"),
            ],
            finished: [
                expectation(description: "first observer task finished"),
                expectation(description: "second observer task finished"),
            ]
        )
        let synchronizer = makeSynchronizer(transport: AccountFencingTransport())
        // No adapter: only the two observer tasks own work in this test.
        XCTAssertTrue(synchronizer.modelAdapters.isEmpty)
        try await synchronizer._test_validateSynchronizationAccount()
        synchronizer.accountScopeInvalidationHandler = { reason in
            XCTAssertEqual(reason, .accountChanged)
            await interleaving.invalidate()
        }
        addTeardownBlock { @BigSyncBackgroundActor in
            synchronizer._testAccountChangeObserverDidFinishHandler = nil
            synchronizer.accountScopeInvalidationHandler = nil
            for gate in interleaving.gates { await gate.open() }
            await synchronizer.cancelSynchronizationAndWait()
        }

        synchronizer._testAccountChangeObserverDidFinishHandler = {
            interleaving.complete(0)
        }
        NotificationCenter.default.post(name: .CKAccountChanged, object: nil)
        await fulfillment(of: [interleaving.entered[0]], timeout: 2)

        synchronizer._testAccountChangeObserverDidFinishHandler = {
            interleaving.complete(1)
        }
        NotificationCenter.default.post(name: .CKAccountChanged, object: nil)
        try await waitForAccountChangeObserverRegistrationToConsume(synchronizer)

        // Single-flight serialization keeps the second invalidation queued
        // until the first gate opens.
        XCTAssertEqual(interleaving.enteredCount, 1)
        XCTAssertTrue(interleaving.completions.isEmpty)

        if openSecondGateFirst {
            // Opening the second gate before the first must not bypass
            // single-flight serialization.
            await interleaving.gates[1].open()
            await Task.yield()
            XCTAssertEqual(interleaving.enteredCount, 1)
            XCTAssertTrue(interleaving.completions.isEmpty)
            await interleaving.gates[0].open()
            await fulfillment(
                of: [interleaving.entered[1], interleaving.finished[0], interleaving.finished[1]],
                timeout: 2
            )
        } else {
            await interleaving.gates[0].open()
            await fulfillment(of: [interleaving.entered[1]], timeout: 2)
            XCTAssertEqual(interleaving.enteredCount, 2)
            XCTAssertTrue(interleaving.completions.isEmpty)
            await interleaving.gates[1].open()
            await fulfillment(of: [interleaving.finished[0], interleaving.finished[1]], timeout: 2)
        }

        XCTAssertEqual(interleaving.enteredCount, 2)
        XCTAssertEqual(interleaving.completions.count, 2)
        XCTAssertEqual(Set(interleaving.completions), [0, 1])
        XCTAssertNil(synchronizer._testAccountChangeObserverDidFinishHandler)
        XCTAssertTrue(synchronizer.accountValidationRequired)
        XCTAssertNil(try synchronizer.accountScopeLease())
        try await synchronizer._test_validateSynchronizationAccount()
        XCTAssertNotNil(try synchronizer.accountScopeLease())
    }

    @BigSyncBackgroundActor
    func testCancellationRetainsValidatedLeaseForSubsequentLocalWrite()
    async throws {
        let synchronizer = makeSynchronizer(
            transport: AccountFencingTransport()
        )

        try await synchronizer._test_validateSynchronizationAccount()
        let beforeCancellation = try XCTUnwrap(
            synchronizer.accountScopeLease()
        )

        // Cancellation retires only the active CloudKit attempt. A same-
        // account local domain writer still needs the durable lease while
        // offline or between sync runs; replacing the account is the event
        // that must invalidate it.
        await synchronizer.cancelSynchronizationAndWait()

        XCTAssertFalse(synchronizer.accountValidationRequired)
        let afterCancellation = try XCTUnwrap(
            synchronizer.accountScopeLease()
        )
        XCTAssertEqual(afterCancellation, beforeCancellation)
        XCTAssertNoThrow(
            try synchronizer.validateAccountScopeLease(beforeCancellation)
        )
    }

    @BigSyncBackgroundActor
    func testAccountChangeNotificationCompletesLocalDatasetRebootstrap()
    async throws {
        let transport = AccountFencingTransport()
        let store = AccountFencingStore()
        let identity = AccountFencingAccountIdentity("account-a")
        let admissions = InitialBindingAdmissionRecorder()
        let zoneID = makeZoneID()
        let synchronizer = makeSynchronizer(
            transport: transport,
            store: store,
            recordZoneID: zoneID,
            accountIdentifierProvider: { await identity.current() },
            accountReplacementPolicy: .localDatasetRebootstrap,
            initialReplicaBindingAdmissionHandler: {
                await admissions.record($0)
            }
        )
        let adapter = AccountFencingModelAdapter(zoneID: zoneID)
        synchronizer.addModelAdapter(adapter)
        try await synchronizer._test_validateSynchronizationAccount()
        let oldLease = try XCTUnwrap(synchronizer.accountScopeLease())
        try await synchronizer.subscribeForChangesInDatabase()
        XCTAssertEqual(transport.subscriptionSaveCount, 1)

        let destinationScope = CloudKitSynchronizer
            .accountScopeIdentifier(for: "account-b")
        let completed = expectation(description: "notification-owned recovery completed")
        let observer = NotificationCenter.default.addObserver(
            forName: .SynchronizerDidSynchronize,
            object: synchronizer,
            queue: nil
        ) { _ in completed.fulfill() }
        defer { NotificationCenter.default.removeObserver(observer) }
        synchronizer.synchronizationCompletionHandler = { result in
            XCTAssertEqual(result.completionScope, .fullSynchronization)
            XCTAssertEqual(result.publicationState, .complete)
            XCTAssertEqual(result.receipt?.accountScopeIdentifier, destinationScope)
        }
        addTeardownBlock { @BigSyncBackgroundActor in
            synchronizer.synchronizationCompletionHandler = nil
            await synchronizer.cancelSynchronizationAndWait()
        }

        await identity.replace(with: "account-b")
        NotificationCenter.default.post(name: .CKAccountChanged, object: nil)
        // No explicit synchronize/begin call may rescue a broken observer.
        await fulfillment(of: [completed], timeout: 5)
        XCTAssertFalse(synchronizer.syncing)
        XCTAssertFalse(synchronizer.synchronizationDrainIsActive)
        XCTAssertFalse(synchronizer.accountValidationRequired)
        let lease = try XCTUnwrap(synchronizer.accountScopeLease())
        XCTAssertEqual(lease.accountScopeIdentifier, destinationScope)
        XCTAssertGreaterThan(lease.invalidationGeneration, oldLease.invalidationGeneration)
        XCTAssertThrowsError(try synchronizer.validateAccountScopeLease(oldLease))
        XCTAssertEqual(
            store.value(forKey: synchronizer.durableStateKey("CloudKitAccountIdentifier"))
                as? String,
            "account-b"
        )
        let binding = try XCTUnwrap(BigSyncReplicaBindingStateStore.load(
            store: store,
            key: synchronizer.durableStateKey("ReplicaBinding.v1")
        ))
        XCTAssertEqual(binding.activeAccountScopeIdentifier, destinationScope)
        XCTAssertEqual(binding.datasetOwnerAccountScopeIdentifier, destinationScope)
        XCTAssertNil(binding.pendingPort)
        let admissionContexts = await admissions.contexts
        XCTAssertEqual(admissionContexts.count, 2)
        XCTAssertEqual(adapter.preparedResetModes, [.localDatasetRebootstrap])
        let envelope = try XCTUnwrap(store.valuesWithPrefix(
            synchronizer.durableStateKey("ChangeFeedMigration.v3")
        ).values.first as? [String: Any])
        XCTAssertEqual(envelope["mode"] as? String, "localDatasetRebootstrap")
        XCTAssertEqual(envelope["phase"] as? String, "completed")
        XCTAssertEqual(transport.subscriptionSaveCount, 2)
        XCTAssertNotNil(synchronizer.databaseSubscriptionID)
    }
}


/// A test-owned completion that can be joined during cleanup even when its
/// XCTest expectation has already been waited on. It tracks observer exits,
/// not the synchronizer's logical cancellation barrier.
@BigSyncBackgroundActor
private final class AccountChangeObserverExit {
    private var finished = false
    private var waiters = [CheckedContinuation<Void, Never>]()

    func finish() {
        precondition(!finished, "An observer task must finish exactly once")
        finished = true
        let current = waiters
        waiters.removeAll()
        for waiter in current { waiter.resume() }
    }

    func wait() async {
        if finished { return }
        await withCheckedContinuation { waiters.append($0) }
    }
}

@BigSyncBackgroundActor
private final class AccountInvalidationFailureSchedule {
    let firstEntered: XCTestExpectation
    let releaseFirst = ClosureRestorationGate()
    let firstFails: Bool
    private(set) var reasons = [BigSyncAccountScopeInvalidationReason]()
    var postedObservers = [AccountChangeObserverExit]()

    init(firstEntered: XCTestExpectation, firstFails: Bool) {
        self.firstEntered = firstEntered
        self.firstFails = firstFails
    }

    func invalidate(_ reason: BigSyncAccountScopeInvalidationReason) async throws {
        reasons.append(reason)
        switch reasons.count {
        case 1:
            firstEntered.fulfill()
            await releaseFirst.wait()
            if firstFails { throw AccountScopeInvalidationTestError.rejected }
        case 2:
            if !firstFails { throw AccountScopeInvalidationTestError.rejected }
        case 3:
            // The failed latest invalidation, and only that invalidation,
            // should be retried by the later explicit synchronization.
            XCTAssertFalse(firstFails, "A stale failure must not restore already-completed invalidation debt")
        default:
            XCTFail("Unexpected extra account invalidation")
            throw AccountScopeInvalidationTestError.rejected
        }
    }
}

extension CloudKitSynchronizerAccountFencingTests {
    @BigSyncBackgroundActor
    func testOlderSuccessfulInvalidationPreservesNewerFailedInvalidation()
    async throws {
        try await assertOutOfOrderInvalidationRetry(firstFails: false)
    }

    @BigSyncBackgroundActor
    func testOlderFailedInvalidationDoesNotRestoreNewerCompletedInvalidation()
    async throws {
        try await assertOutOfOrderInvalidationRetry(firstFails: true)
    }

    @BigSyncBackgroundActor
    private func accountChangeExpectationCompleted(
        _ expectation: XCTestExpectation,
        file: StaticString = #filePath,
        line: UInt = #line
    ) async -> Bool {
        let result = await XCTWaiter.fulfillment(of: [expectation], timeout: 2)
        XCTAssertEqual(result, .completed, expectation.expectationDescription, file: file, line: line)
        return result == .completed
    }

    @BigSyncBackgroundActor
    private func assertOutOfOrderInvalidationRetry(firstFails: Bool) async throws {
        let schedule = AccountInvalidationFailureSchedule(
            firstEntered: expectation(description: "older invalidation suspended"),
            firstFails: firstFails
        )
        let firstFinished = expectation(description: "older observer exited")
        let secondFinished = expectation(description: "newer observer exited")
        let transport = AccountFencingTransport()
        let identity = AccountFencingAccountIdentity("account-a")
        let zoneID = makeZoneID()
        let synchronizer = makeSynchronizer(
            transport: transport,
            recordZoneID: zoneID,
            accountIdentifierProvider: { await identity.current() }
        )
        // Do not attach an adapter until both observer tasks have exited.
        // Otherwise an automatic drain could retry the debt before the test
        // checks that the older completion did not erase it.
        try await synchronizer._test_validateSynchronizationAccount()
        let oldLease = try XCTUnwrap(synchronizer.accountScopeLease())
        let initialIdentityRequests = await identity.requests()
        synchronizer.accountScopeInvalidationHandler = { reason in
            try await schedule.invalidate(reason)
        }
        addTeardownBlock { @BigSyncBackgroundActor in
            synchronizer.modelAdapterDictionary.removeAll()
            synchronizer.accountScopeInvalidationHandler = nil
            await schedule.releaseFirst.open()
            // A posted observer may not have started when setup times out.
            // Keep its completion registration until it has captured it and
            // exited; clearing the registration first could strand cleanup.
            for exit in schedule.postedObservers { await exit.wait() }
            synchronizer._testAccountChangeObserverDidFinishHandler = nil
            await synchronizer.cancelSynchronizationAndWait()
        }

        let firstExit = AccountChangeObserverExit()
        synchronizer._testAccountChangeObserverDidFinishHandler = {
            firstExit.finish()
            firstFinished.fulfill()
        }
        schedule.postedObservers.append(firstExit)
        NotificationCenter.default.post(name: .CKAccountChanged, object: nil)
        guard await accountChangeExpectationCompleted(schedule.firstEntered) else { return }

        let secondExit = AccountChangeObserverExit()
        synchronizer._testAccountChangeObserverDidFinishHandler = {
            secondExit.finish()
            secondFinished.fulfill()
        }
        schedule.postedObservers.append(secondExit)
        NotificationCenter.default.post(name: .CKAccountChanged, object: nil)
        try await waitForAccountChangeObserverRegistrationToConsume(synchronizer)
        // Single-flight serialization holds the queued second invalidation
        // until the first invalidation exits its suspension point.
        XCTAssertEqual(schedule.reasons, [.accountChanged])

        await schedule.releaseFirst.open()
        guard await accountChangeExpectationCompleted(firstFinished) else { return }
        guard await accountChangeExpectationCompleted(secondFinished) else { return }
        XCTAssertEqual(
            schedule.reasons,
            Array(repeating: .accountChanged, count: firstFails ? 1 : 2)
        )
        let identityRequestsBeforeRetry = await identity.requests()
        XCTAssertEqual(identityRequestsBeforeRetry, initialIdentityRequests)
        XCTAssertEqual(transport.operationCount, 0)
        XCTAssertNil(try synchronizer.accountScopeLease())
        XCTAssertTrue(synchronizer.accountValidationRequired)

        synchronizer.addModelAdapter(AccountFencingModelAdapter(zoneID: zoneID))
        let result = try await synchronizer.synchronize()
        XCTAssertEqual(result.publicationState, .complete)
        XCTAssertNotNil(result.receipt)
        XCTAssertEqual(
            schedule.reasons,
            Array(repeating: .accountChanged, count: firstFails ? 2 : 3),
            firstFails
                ? "A failed first invalidation must preserve the queued second invalidation for retry"
                : "A successful first invalidation must preserve the serialized failed second invalidation for retry"
        )
        let newLease = try XCTUnwrap(synchronizer.accountScopeLease())
        XCTAssertEqual(newLease.accountScopeIdentifier, oldLease.accountScopeIdentifier)
        XCTAssertGreaterThan(newLease.invalidationGeneration, oldLease.invalidationGeneration)
        XCTAssertThrowsError(try synchronizer.validateAccountScopeLease(oldLease))
    }

    @BigSyncBackgroundActor
    func testUndurableAccountInvalidationDefersDomainCallbackUntilRetry()
    async throws {
        let transport = AccountFencingTransport()
        let store = AccountFencingStore()
        let identity = AccountFencingAccountIdentity("account-a")
        let zoneID = makeZoneID()
        let synchronizer = makeSynchronizer(
            transport: transport,
            store: store,
            recordZoneID: zoneID,
            accountIdentifierProvider: { await identity.current() }
        )
        synchronizer.addModelAdapter(AccountFencingModelAdapter(zoneID: zoneID))
        try await synchronizer._test_validateSynchronizationAccount()
        let oldLease = try XCTUnwrap(synchronizer.accountScopeLease())
        let identityRequestsBeforeNotification = await identity.requests()
        let recorder = AccountScopeInvalidationRecorder()
        let leaseKey = synchronizer.durableStateKey("AccountScopeLease.v1")
        synchronizer.accountScopeInvalidationHandler = { reason in
            let persisted = store.value(forKey: leaseKey)
                as? [String: Any]
            XCTAssertEqual(persisted?["isValid"] as? Bool, false)
            await recorder.record(reason)
        }
        let observerFinished = expectation(description: "undurable invalidation observer exited")
        let exit = AccountChangeObserverExit()
        synchronizer._testAccountChangeObserverDidFinishHandler = {
            exit.finish()
            observerFinished.fulfill()
        }
        addTeardownBlock { @BigSyncBackgroundActor in
            synchronizer.accountScopeInvalidationHandler = nil
            store.undurableKeySubstring = nil
            await exit.wait()
            await synchronizer.cancelSynchronizationAndWait()
        }

        // Fail the lease write, not the preceding durable read. The fake
        // flush failure must stop the domain callback and automatic restart.
        store.undurableKeySubstring = "AccountScopeLease.v1"
        NotificationCenter.default.post(name: .CKAccountChanged, object: nil)
        guard await accountChangeExpectationCompleted(observerFinished) else { return }
        let reasonsBeforeRetry = await recorder.reasons
        XCTAssertTrue(reasonsBeforeRetry.isEmpty, "Domain invalidation must wait for durable lease revocation")
        let identityRequestsAfterFailure = await identity.requests()
        XCTAssertEqual(identityRequestsAfterFailure, identityRequestsBeforeNotification)
        XCTAssertEqual(transport.operationCount, 0)
        XCTAssertNil(try synchronizer.accountScopeLease())
        XCTAssertTrue(synchronizer.accountValidationRequired)

        store.undurableKeySubstring = nil
        let result = try await synchronizer.synchronize()
        XCTAssertEqual(result.publicationState, .complete)
        XCTAssertNotNil(result.receipt)
        let reasonsAfterRetry = await recorder.reasons
        XCTAssertEqual(reasonsAfterRetry, [.accountChanged])
        let newLease = try XCTUnwrap(synchronizer.accountScopeLease())
        XCTAssertGreaterThan(newLease.invalidationGeneration, oldLease.invalidationGeneration)
        XCTAssertThrowsError(try synchronizer.validateAccountScopeLease(oldLease))
        XCTAssertGreaterThan(transport.operationCount, 0)
    }
}

// Cursor staging uses the existing account-fencing test fixture and actor.
// No CloudKit request, target mutation, or durable cursor write is needed.
extension CloudKitSynchronizerAccountFencingTests {
    @BigSyncBackgroundActor
    private func cursorLoadingFixture() -> (
        sync: CloudKitSynchronizer,
        adapter: AccountFencingModelAdapter,
        transport: AccountFencingTransport
    ) {
        let transport = AccountFencingTransport()
        let sync = makeSynchronizer(
            transport: transport,
            recordZoneID: makeZoneID(),
            accountIdentifierProvider: {
                XCTFail("Loading persisted cursors must not add an account request")
                return "account-a"
            }
        )
        let adapter = AccountFencingModelAdapter(zoneID: sync.recordZoneID)
        sync.addModelAdapter(adapter)
        sync.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
        sync.activeRunContext = .init(
            attemptID: sync.synchronizationAttemptID,
            runID: sync.synchronizationRunID,
            accountIdentifier: "account-a",
            accountScopeIdentifier: CloudKitSynchronizer.accountScopeIdentifier(for: "account-a")
        )
        sync.activeZoneTokens[sync.recordZoneID] = cursorLoadingToken("prior")
        addTeardownBlock { @BigSyncBackgroundActor in
            adapter.cursorLoadingProvider = nil
            await sync.cancelSynchronizationAndWait()
        }
        return (sync, adapter, transport)
    }

    private func cursorLoadingToken(_ value: String) -> RecordZoneChangeCursor {
        RecordZoneChangeCursor(serializedData: Data(value.utf8))
    }

    @BigSyncBackgroundActor
    private func assertCursorLoadCancelled(
        _ result: Result<[CKRecordZone.ID], Error>,
        file: StaticString = #filePath, line: UInt = #line
    ) {
        guard case .failure(let error) = result else {
            return XCTFail("Retired cursor load succeeded", file: file, line: line)
        }
        XCTAssertTrue(error is CancellationError, "Unexpected error: \(error)", file: file, line: line)
    }

    @BigSyncBackgroundActor
    func testCursorLoadStagesMapUntilRegisteredReadCompletes() async throws {
        let (sync, adapter, transport) = cursorLoadingFixture()
        let entered = expectation(description: "persisted cursor read held")
        let release = ClosureRestorationGate()
        let loaded = cursorLoadingToken("loaded")
        adapter.cursorLoadingProvider = { entered.fulfill(); await release.wait(); return loaded }
        let request = Task { @BigSyncBackgroundActor in
            try await sync.loadTokens(for: [sync.recordZoneID])
        }
        addTeardownBlock { request.cancel(); await release.open(); _ = await request.result }
        await fulfillment(of: [entered], timeout: 2)
        XCTAssertEqual(sync.activeZoneTokens[sync.recordZoneID]?.serializedData,
                       Data("prior".utf8), "Do not expose partially rebuilt state")
        await release.open()
        let zones = try await request.value
        XCTAssertEqual(zones, [sync.recordZoneID])
        XCTAssertEqual(sync.activeZoneTokens[sync.recordZoneID]?.serializedData, loaded.serializedData)
        XCTAssertEqual(transport.operationCount, 0)
    }

    @BigSyncBackgroundActor
    func testCursorLoadCannotAdoptANewerCallerAttemptAtEntry() async {
        let (sync, adapter, transport) = cursorLoadingFixture()
        adapter.cursorLoadingProvider = { XCTFail("Retired caller read the adapter"); return nil }
        do {
            _ = try await sync.loadTokens(for: [sync.recordZoneID], attemptID: UUID())
            XCTFail("Explicit old caller adopted current attempt")
        } catch { XCTAssertTrue(error is CancellationError) }
        XCTAssertEqual(sync.activeZoneTokens[sync.recordZoneID]?.serializedData, Data("prior".utf8))
        XCTAssertEqual(transport.operationCount, 0)
    }

    @BigSyncBackgroundActor
    func testPrecancelledCursorLoadLeavesStateAndAdapterUnread() async {
        for empty in [false, true] {
            let (sync, adapter, transport) = cursorLoadingFixture()
            adapter.cursorLoadingProvider = { XCTFail("Cancelled loader invoked adapter"); return nil }
            let request = Task { @BigSyncBackgroundActor in
                withUnsafeCurrentTask { $0?.cancel() }
                return try await sync.loadTokens(for: empty ? [] : [sync.recordZoneID])
            }
            assertCursorLoadCancelled(await request.result)
            XCTAssertEqual(sync.activeZoneTokens[sync.recordZoneID]?.serializedData, Data("prior".utf8))
            XCTAssertEqual(transport.operationCount, 0)
        }
    }

    @BigSyncBackgroundActor
    func testLateCursorAndNilCannotOverwriteSuccessorPageState() async {
        for returnsNil in [false, true] {
            let (sync, adapter, transport) = cursorLoadingFixture()
            let entered = expectation(description: "old cursor held")
            let release = ClosureRestorationGate()
            let oldToken = returnsNil ? nil : cursorLoadingToken("old")
            adapter.cursorLoadingProvider = { entered.fulfill(); await release.wait(); return oldToken }
            let request = Task { @BigSyncBackgroundActor in
                try await sync.loadTokens(for: [sync.recordZoneID])
            }
            addTeardownBlock { request.cancel(); await release.open(); _ = await request.result }
            await fulfillment(of: [entered], timeout: 2)
            // A real public cancellation rotates the attempt. The marker below
            // represents page state already published by a later owner, not a
            // claim that this fixture executed another full CloudKit drain.
            sync.cancelSynchronization()
            sync.activeZoneTokens[sync.recordZoneID] = cursorLoadingToken("successor")
            await release.open()
            assertCursorLoadCancelled(await request.result)
            XCTAssertEqual(sync.activeZoneTokens[sync.recordZoneID]?.serializedData, Data("successor".utf8))
            XCTAssertEqual(transport.operationCount, 0)
        }
    }

    @BigSyncBackgroundActor
    func testCursorLoadRetainsExactOriginalRunAndOptionalContext() async {
        for replacement in 0..<3 {
            let (sync, adapter, transport) = cursorLoadingFixture()
            let entered = expectation(description: "read before run/context replacement")
            let release = ClosureRestorationGate()
            let token = cursorLoadingToken("stale")
            adapter.cursorLoadingProvider = { entered.fulfill(); await release.wait(); return token }
            let request = Task { @BigSyncBackgroundActor in
                try await sync.loadTokens(for: [sync.recordZoneID])
            }
            addTeardownBlock { request.cancel(); await release.open(); _ = await request.result }
            await fulfillment(of: [entered], timeout: 2)
            switch replacement {
            case 0: sync.synchronizationRunID = UUID()
            case 1: sync.activeRunContext = nil
            default:
                sync.activeRunContext = .init(
                    attemptID: sync.synchronizationAttemptID, runID: sync.synchronizationRunID,
                    accountIdentifier: "account-b",
                    accountScopeIdentifier: CloudKitSynchronizer.accountScopeIdentifier(for: "account-b")
                )
            }
            await release.open()
            assertCursorLoadCancelled(await request.result)
            XCTAssertEqual(sync.activeZoneTokens[sync.recordZoneID]?.serializedData, Data("prior".utf8))
            XCTAssertEqual(transport.operationCount, 0)
        }
    }

    @BigSyncBackgroundActor
    func testCursorLoadRejectsRemovedOrReplacedRegisteredAdapter() async {
        for removesAdapter in [false, true] {
            let (sync, adapter, transport) = cursorLoadingFixture()
            let entered = expectation(description: "read before adapter replacement")
            let release = ClosureRestorationGate()
            let token = cursorLoadingToken("stale")
            adapter.cursorLoadingProvider = { entered.fulfill(); await release.wait(); return token }
            let request = Task { @BigSyncBackgroundActor in
                try await sync.loadTokens(for: [sync.recordZoneID])
            }
            addTeardownBlock { request.cancel(); await release.open(); _ = await request.result }
            await fulfillment(of: [entered], timeout: 2)
            if removesAdapter {
                sync.modelAdapterDictionary.removeValue(forKey: sync.recordZoneID)
            } else {
                let replacement = AccountFencingModelAdapter(zoneID: sync.recordZoneID)
                replacement.cursorLoadingProvider = { XCTFail("Old loader adopted replacement adapter"); return nil }
                sync.modelAdapterDictionary[sync.recordZoneID] = replacement
            }
            await release.open()
            assertCursorLoadCancelled(await request.result)
            XCTAssertEqual(sync.activeZoneTokens[sync.recordZoneID]?.serializedData, Data("prior".utf8))
            XCTAssertEqual(transport.operationCount, 0)
        }
    }

    @BigSyncBackgroundActor
    func testCancelledCursorLoadDoesNotPoisonIndependentLaterLoad() async throws {
        let (sync, adapter, transport) = cursorLoadingFixture()
        let entered = expectation(description: "cancelled cursor read held")
        let release = ClosureRestorationGate()
        adapter.cursorLoadingProvider = { entered.fulfill(); await release.wait(); return nil }
        let request = Task { @BigSyncBackgroundActor in
            try await sync.loadTokens(for: [sync.recordZoneID])
        }
        addTeardownBlock { request.cancel(); await release.open(); _ = await request.result }
        await fulfillment(of: [entered], timeout: 2)
        request.cancel()
        await release.open()
        assertCursorLoadCancelled(await request.result)
        XCTAssertEqual(sync.activeZoneTokens[sync.recordZoneID]?.serializedData, Data("prior".utf8))
        let current = cursorLoadingToken("fresh")
        adapter.cursorLoadingProvider = { current }
        let zones = try await sync.loadTokens(for: [sync.recordZoneID])
        XCTAssertEqual(zones, [sync.recordZoneID])
        XCTAssertEqual(sync.activeZoneTokens[sync.recordZoneID]?.serializedData, current.serializedData)
        XCTAssertEqual(transport.operationCount, 0)
    }

    @BigSyncBackgroundActor
    func testCurrentNilUnknownAndEmptyCursorLoadsPreserveExistingContract() async throws {
        let (sync, adapter, transport) = cursorLoadingFixture()
        let unrelated = makeZoneID()
        let zones = try await sync.loadTokens(for: [unrelated, sync.recordZoneID])
        XCTAssertEqual(zones, [sync.recordZoneID], "Registered nil cursor still requires bootstrap fetch")
        XCTAssertTrue(sync.activeZoneTokens.isEmpty)
        sync.activeZoneTokens[sync.recordZoneID] = cursorLoadingToken("prior")
        adapter.cursorLoadingProvider = { XCTFail("Empty load must not read adapter"); return nil }
        let empty = try await sync.loadTokens(for: [])
        XCTAssertTrue(empty.isEmpty)
        XCTAssertTrue(sync.activeZoneTokens.isEmpty)
        XCTAssertEqual(transport.operationCount, 0)
    }
}

// The old network reply remains held while the real processor records a new
// run's adapter failure. Old unwinding must not erase that newer error.
extension CloudKitSynchronizerAccountFencingTests {
    @BigSyncBackgroundActor
    private func cursorCleanupFixture() async -> (
        CloudKitSynchronizer, AccountFencingModelAdapter, AccountFencingTransport
    ) {
        let transport = AccountFencingTransport()
        let sync = makeSynchronizer(transport: transport, recordZoneID: makeZoneID())
        let adapter = AccountFencingModelAdapter(zoneID: sync.recordZoneID)
        sync.addModelAdapter(adapter)
        let runID = await sync.changeRequestProcessor.beginRun()
        sync.synchronizationRunID = runID
        sync.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
        sync.activeRunContext = .init(
            attemptID: sync.synchronizationAttemptID, runID: runID,
            accountIdentifier: "account-a",
            accountScopeIdentifier: CloudKitSynchronizer.accountScopeIdentifier(for: "account-a")
        )
        addTeardownBlock { @BigSyncBackgroundActor in
            adapter.cursorLoadingProvider = nil
            adapter.fetchedRecordFailure = nil
            transport.zoneChangeHandler = nil
            await sync.cancelSynchronizationAndWait()
        }
        return (sync, adapter, transport)
    }

    @BigSyncBackgroundActor
    private func recordCursorCleanupFailure(
        _ failure: NSError, sync: CloudKitSynchronizer, adapter: AccountFencingModelAdapter
    ) async throws {
        adapter.fetchedRecordFailure = failure
        let record = CKRecord(recordType: "AccountFencingObject",
                              recordID: CKRecord.ID(recordName: "cursor-cleanup", zoneID: sync.recordZoneID))
        sync.changeRequestProcessor.addFetchedChangeRequest(ChangeRequest(
            downloadedRecord: record, deletedRecordID: nil, adapter: adapter,
            runID: sync.synchronizationRunID
        ))
        _ = try await sync.changeRequestProcessor.finishProcessing(for: adapter)
        let recorded = sync.changeRequestProcessor.getErrors()
        XCTAssertEqual(recorded.count, 1)
        XCTAssertTrue((recorded.first as NSError?) === failure)
    }

    @BigSyncBackgroundActor
    func testRetiredZoneFetchCannotClearSuccessorProcessingErrors() async throws {
        for replaceAttempt in [false, true] {
            let (sync, adapter, transport) = await cursorCleanupFixture()
            let entered = expectation(description: "old zone fetch held")
            let release = ClosureRestorationGate()
            let oldError = NSError(domain: "OldHeldZoneFetch", code: 1)
            transport.zoneChangeHandler = {
                entered.fulfill(); await release.wait(); throw oldError
            }
            let request = Task { @BigSyncBackgroundActor in
                try await sync.fetchZoneChanges([sync.recordZoneID])
            }
            addTeardownBlock { request.cancel(); await release.open(); _ = await request.result }
            await fulfillment(of: [entered], timeout: 2)
            if replaceAttempt { sync.synchronizationAttemptID = UUID() }
            let newRun = await sync.changeRequestProcessor.beginRun()
            sync.synchronizationRunID = newRun
            sync.activeRunContext = .init(
                attemptID: sync.synchronizationAttemptID, runID: newRun,
                accountIdentifier: "account-a",
                accountScopeIdentifier: CloudKitSynchronizer.accountScopeIdentifier(for: "account-a")
            )
            let newer = NSError(domain: "SuccessorImportFailure", code: 2)
            try await recordCursorCleanupFailure(newer, sync: sync, adapter: adapter)
            await release.open()
            // The old run must fail; it must not settle or erase the current
            // processor's error on its way out. The exact outer error is not
            // the contract under test (network error vs cancellation fence).
            do { try await request.value; XCTFail("Obsolete fetch succeeded") } catch { }
            let errors = sync.changeRequestProcessor.getErrors()
            XCTAssertEqual(errors.count, 1)
            XCTAssertTrue((errors.first as NSError?) === newer)
            XCTAssertEqual(transport.recordMutationCount, 0)
        }
    }

    @BigSyncBackgroundActor
    func testCurrentZoneFetchStillRetiresItsOwnProcessingErrors() async throws {
        let (sync, adapter, transport) = await cursorCleanupFixture()
        let processingError = NSError(domain: "CurrentImportFailure", code: 3)
        try await recordCursorCleanupFailure(processingError, sync: sync, adapter: adapter)
        let networkError = NSError(domain: "CurrentZoneFetch", code: 4)
        transport.zoneChangeHandler = { throw networkError }
        do { try await sync.fetchZoneChanges([sync.recordZoneID]); XCTFail("Expected fetch failure") }
        catch { XCTAssertTrue((error as NSError) === networkError) }
        XCTAssertTrue(sync.changeRequestProcessor.getErrors().isEmpty)
        XCTAssertEqual(transport.recordMutationCount, 0)
    }
}

extension CloudKitSynchronizerAccountFencingTests {
    @BigSyncBackgroundActor
    func testLatePageCannotReplaceNewerAcknowledgementOnSameAdapter() async throws {
        let (sync, adapter, transport) = await cursorCleanupFixture()
        let entered = expectation(description: "old page in flight")
        let release = ClosureRestorationGate()
        let id = CKRecord.ID(recordName: "same-id", zoneID: sync.recordZoneID)
        let old = CKRecord(recordType: "AccountFencingObject", recordID: id)
        old["value"] = "old" as CKRecordValue
        let oldCursor = cursorLoadingToken("older-page")
        transport.zoneChangeHandler = {
            entered.fulfill()
            await release.wait()
            return .init(cursor: oldCursor, records: [old], deletedRecordIDs: [], moreComing: false)
        }
        let request = Task { @BigSyncBackgroundActor in
            try await sync.fetchZoneChanges([sync.recordZoneID])
        }
        addTeardownBlock { request.cancel(); await release.open(); _ = await request.result }
        await fulfillment(of: [entered], timeout: 2)

        // Normal fetch and upload phases are serial. A held response can
        // overlap the next run even when the account and adapter are reused.
        sync.synchronizationAttemptID = UUID()
        sync.synchronizationRunID = await sync.changeRequestProcessor.beginRun()
        sync.activeRunContext = .init(attemptID: sync.synchronizationAttemptID,
            runID: sync.synchronizationRunID, accountIdentifier: "account-a",
            accountScopeIdentifier: CloudKitSynchronizer.accountScopeIdentifier(for: "account-a"))
        let current = cursorLoadingToken("newer-page")
        sync.activeZoneTokens[sync.recordZoneID] = current
        var accepted = [String]()
        adapter.observeServerRecord = { record in accepted.append(record["value"] as? String ?? "") }
        let saved = CKRecord(recordType: old.recordType, recordID: id)
        saved["value"] = "new" as CKRecordValue
        try await adapter.didUpload(savedRecords: [saved], matchingGenerations: [id.recordName: "new"])
        await release.open()
        do {
            try await request.value
            XCTFail("The retired page reached the successor")
        } catch is CancellationError {}
        XCTAssertEqual(accepted, ["new"])
        XCTAssertEqual(sync.activeZoneTokens[sync.recordZoneID]?.serializedData, current.serializedData)
        XCTAssertFalse(sync.synchronizationDrainDidImportChanges)
    }

    @BigSyncBackgroundActor
    func testSuccessfulHeldZonePageCannotReachReplacedAdapterOwner() async throws {
        let (sync, adapter, transport) = await cursorCleanupFixture()
        let entered = expectation(description: "original adapter page held")
        let release = ClosureRestorationGate()
        let cursor = cursorLoadingToken("obsolete-page")
        let record = CKRecord(recordType: "AccountFencingObject",
            recordID: CKRecord.ID(recordName: "held-page", zoneID: sync.recordZoneID))
        transport.zoneChangeHandler = {
            entered.fulfill()
            await release.wait()
            return .init(cursor: cursor, records: [record], deletedRecordIDs: [], moreComing: false)
        }
        let originalFailure = NSError(domain: "OriginalAdapterMustStayUnread", code: 1)
        adapter.fetchedRecordFailure = originalFailure
        let request = Task { @BigSyncBackgroundActor in
            try await sync.fetchZoneChanges([sync.recordZoneID])
        }
        addTeardownBlock { request.cancel(); await release.open(); _ = await request.result }
        await fulfillment(of: [entered], timeout: 2)
        sync.modelAdapterDictionary[sync.recordZoneID] = AccountFencingModelAdapter(zoneID: sync.recordZoneID)
        await release.open()
        do {
            try await request.value
            XCTFail("A page admitted for the replaced adapter must be rejected")
        } catch { XCTAssertTrue(error is CancellationError) }
        XCTAssertNil(sync.activeZoneTokens[sync.recordZoneID])
        XCTAssertFalse(sync.synchronizationDrainDidImportChanges)
        XCTAssertEqual(transport.recordMutationCount, 0)
    }

    @BigSyncBackgroundActor
    func testZoneFetchRejectsOriginalCallerAttemptBeforeTransportRead() async {
        let (sync, _, transport) = await cursorCleanupFixture()
        do {
            try await sync.fetchZoneChanges([sync.recordZoneID], attemptID: UUID())
            XCTFail("Retired caller must not adopt the current fetch owner")
        } catch { XCTAssertTrue(error is CancellationError) }
        XCTAssertEqual(transport.zoneChangeFetchCount, 0)
    }

    @BigSyncBackgroundActor
    func testMultipleCursorReadsNeverPublishAnIntermediateMap() async throws {
        let (sync, adapter, transport) = cursorLoadingFixture()
        let second = AccountFencingModelAdapter(zoneID: makeZoneID())
        sync.modelAdapterDictionary[second.recordZoneID] = second
        let entered = expectation(description: "second cursor held")
        let release = ClosureRestorationGate()
        let firstCursor = cursorLoadingToken("first")
        let secondCursor = cursorLoadingToken("second")
        adapter.cursorLoadingProvider = { firstCursor }
        second.cursorLoadingProvider = { entered.fulfill(); await release.wait(); return secondCursor }
        let request = Task { @BigSyncBackgroundActor in
            try await sync.loadTokens(for: [adapter.recordZoneID, second.recordZoneID])
        }
        addTeardownBlock { request.cancel(); await release.open(); _ = await request.result }
        await fulfillment(of: [entered], timeout: 2)
        XCTAssertEqual(sync.activeZoneTokens.count, 1)
        XCTAssertEqual(sync.activeZoneTokens[adapter.recordZoneID]?.serializedData, Data("prior".utf8))
        XCTAssertNil(sync.activeZoneTokens[second.recordZoneID])
        await release.open()
        let zones = try await request.value
        XCTAssertEqual(zones, [adapter.recordZoneID, second.recordZoneID])
        XCTAssertEqual(sync.activeZoneTokens[adapter.recordZoneID]?.serializedData, firstCursor.serializedData)
        XCTAssertEqual(sync.activeZoneTokens[second.recordZoneID]?.serializedData, secondCursor.serializedData)
        XCTAssertEqual(transport.operationCount, 0)
    }
}
