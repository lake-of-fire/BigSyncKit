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
}
