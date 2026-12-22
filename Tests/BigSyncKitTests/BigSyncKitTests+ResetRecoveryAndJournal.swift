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
