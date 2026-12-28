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

extension BigSyncKitTests {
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
}
