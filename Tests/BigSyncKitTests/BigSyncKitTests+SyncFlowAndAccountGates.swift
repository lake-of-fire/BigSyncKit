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
}
