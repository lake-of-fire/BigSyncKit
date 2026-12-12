import CloudKit
import Foundation
import Logging
import RealmSwift
import XCTest
@testable import BigSyncKit

@objc(W1VersionedNote)
final class W1VersionedNote: Object, ChangeMetadataRecordable, BigSyncRecordContractProviding {
    override class func shouldIncludeInDefaultSchema() -> Bool { false }
    static let bigSyncRecordContract = BigSyncRecordContract(
        policy: .independentFields, deletion: .versionedNote, preserveConflictingFields: ["text"])
    @Persisted(primaryKey: true) var id = UUID()
    @Persisted var text = ""
    @Persisted var attachment = ""
    @Persisted var createdAt = Date()
    @Persisted var modifiedAt = Date()
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false
}

extension SyncUndoCloseoutW1Tests {
    @BigSyncBackgroundActor
    private func versionedNoteFixture() async throws -> (RealmSwiftAdapter, Realm, W1VersionedNote, CKRecord) {
        let (adapter, realm) = try await fixture()
        let note = W1VersionedNote()
        note.id = noteID
        note.text = "base"
        note.attachment = "base context"
        let id = CKRecord.ID(recordName: W1VersionedNote.className() + "." + noteID.uuidString,
                             zoneID: adapter.recordZoneID)
        let original = try tagged(BigSyncRecordPayload.record(from: note, recordID: id), "base-tag")
        _ = try await deliver([original], to: adapter)
        let managed = try XCTUnwrap(realm.object(ofType: W1VersionedNote.self, forPrimaryKey: noteID))
        return (adapter, realm, managed, original)
    }

    @BigSyncBackgroundActor
    func testVersionedNoteDeleteRebasesOnConcurrentServerEditWithoutLosingText() async throws {
        let (adapter, realm, note, original) = try await versionedNoteFixture()
        try realm.write {
            note.isDeleted = true
            try note.refreshChangeMetadataThrowing(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let deletions = try await adapter.preparedRecordDeletions(limit: 50, restrictedToEntityType: nil)
        XCTAssertTrue(deletions.isEmpty)
        let staged = try await adapter.preparedRecordsToUpload(limit: 50, restrictedToEntityType: nil)
        let tombstone = try XCTUnwrap(staged.first?.record)
        XCTAssertEqual(tombstone.recordChangeTag, "base-tag")
        XCTAssertEqual(tombstone["text"] as? String, "")
        XCTAssertEqual(tombstone["isDeleted"] as? Bool, true)
        XCTAssertEqual(note.text, "")
        let edit = try tagged(original, "edit-tag")
        edit["text"] = "concurrent edit" as CKRecordValue
        edit["attachment"] = "edited context" as CKRecordValue
        _ = try await deliver([edit], to: adapter)
        let current = try XCTUnwrap(realm.object(ofType: BigSyncPendingMutation.self,
                                                forPrimaryKey: original.recordID.recordName)?.generation)
        XCTAssertNotEqual(current, staged.first?.generation)
        try await adapter.didUpload(savedRecords: [try tagged(tombstone, "late")], matchingPreparedUploads: staged)
        XCTAssertEqual(realm.object(ofType: BigSyncPendingMutation.self,
                                    forPrimaryKey: original.recordID.recordName)?.generation, current)
        _ = try await deliver([edit], to: adapter)
        XCTAssertTrue(note.isDeleted)
        let copies = realm.objects(W1VersionedNote.self).where { !$0.isDeleted }
        XCTAssertEqual(copies.count, 1)
        XCTAssertEqual(copies.first?.text, "concurrent edit")
        XCTAssertEqual(copies.first?.attachment, "edited context")
        let (reopened, target) = try await restart(adapter)
        let saved = try await drain(reopened, realm: target)
        XCTAssertEqual(saved.count, 2)
        XCTAssertEqual(saved.first { $0.recordID == original.recordID }?.recordChangeTag, "edit-tag")
    }

    @BigSyncBackgroundActor
    func testAcknowledgedNoteDeletionSurvivesALateLiveRevisionAndPreservesTextOnce() async throws {
        let (adapter, realm, note, original) = try await versionedNoteFixture()
        try realm.write {
            note.isDeleted = true
            try note.refreshChangeMetadataThrowing(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let deletion = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
        let accepted = try tagged(XCTUnwrap(deletion.first?.record), "deletion-accepted")
        try await adapter.didUpload(savedRecords: [accepted], matchingPreparedUploads: deletion)
        try await quiet(adapter, realm: realm)
        let legacy = try tagged(original, "late-live-edit")
        legacy["text"] = "edited after deletion" as CKRecordValue
        _ = try await deliver([legacy], to: adapter)
        _ = try await deliver([legacy], to: adapter)
        XCTAssertTrue(note.isDeleted)
        XCTAssertEqual(note.text, "")
        let copies = realm.objects(W1VersionedNote.self).where { !$0.isDeleted }
        XCTAssertEqual(copies.count, 1)
        XCTAssertEqual(copies.first?.text, "edited after deletion")
        let saved = try await drain(adapter, realm: realm)
        XCTAssertEqual(saved.count, 2)
        XCTAssertEqual(saved.first { $0.recordID == original.recordID }?.recordChangeTag, "late-live-edit")
    }

    @BigSyncBackgroundActor
    func testAcknowledgedNoteDeletionDoesNotRecoverAnAttachmentOnlyReplayAfterRestart() async throws {
        for localDeletion in [true, false] {
            let (adapter, realm, note, original) = try await versionedNoteFixture()
            if localDeletion {
                try realm.write {
                    note.isDeleted = true
                    try note.refreshChangeMetadataThrowing(explicitlyModified: true)
                }
                _ = try await drain(adapter, realm: realm)
            } else {
                let marker = try tagged(original, "peer-deletion")
                marker["isDeleted"] = true as CKRecordValue
                marker["text"] = "" as CKRecordValue
                _ = try await deliver([marker], to: adapter)
                try await quiet(adapter, realm: realm)
            }
            let (reopened, target) = try await restart(adapter)
            let receipt = try XCTUnwrap(target.objects(BigSyncRecordConflict.self).first)
            XCTAssertTrue(receipt.isResolved && receipt.isPreservationReceipt)
            XCTAssertTrue(receipt.localPayload.isEmpty && receipt.incomingPayload.isEmpty)
            let late = try tagged(original, "late-attachment")
            late["attachment"] = "updated context" as CKRecordValue
            _ = try await deliver([late], to: reopened)
            _ = try await deliver([late], to: reopened)
            let saved = try await drain(reopened, realm: target)
            XCTAssertEqual(saved.map(\.recordID), [original.recordID])
            XCTAssertEqual(saved.first?.recordChangeTag, "late-attachment")
            XCTAssertEqual(saved.first?["text"] as? String, "")
            XCTAssertEqual(saved.first?["isDeleted"] as? Bool, true)
            XCTAssertTrue(target.objects(W1VersionedNote.self).where { !$0.isDeleted }.isEmpty)
        }
    }

    @BigSyncBackgroundActor
    func testVersionedNoteDeletionSupersedesAnInterruptedLiveSaveWithoutResendingText() async throws {
        let (adapter, realm, note, _) = try await versionedNoteFixture()
        try realm.write {
            note.text = "never replay this draft"
            try note.refreshChangeMetadataThrowing(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let live = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
        XCTAssertEqual(live.first?.record["text"] as? String, "never replay this draft")
        try realm.write {
            note.isDeleted = true
            try note.refreshChangeMetadataThrowing(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let deletion = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
        let candidate = try XCTUnwrap(deletion.first)
        XCTAssertNotEqual(candidate.generation, live.first?.generation)
        XCTAssertEqual(candidate.record.recordChangeTag, "base-tag")
        XCTAssertEqual(candidate.record["text"] as? String, "")
        XCTAssertEqual(candidate.record["isDeleted"] as? Bool, true)
        XCTAssertFalse(candidate.requiresAcceptanceCheck)
        let replay = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
        XCTAssertEqual(replay.first?.generation, candidate.generation)
        XCTAssertEqual(replay.first?.requiresAcceptanceCheck, true)
        XCTAssertEqual(replay.first?.record["text"] as? String, "")
    }

    @BigSyncBackgroundActor
    func testLostNoteReplyBeforeAndAfterDeletionStagingDoesNotResurrectMyText() async throws {
        for stageFirst in [false, true] {
            for peerEdited in [false, true] {
                let (adapter, realm, note, _) = try await versionedNoteFixture()
                try realm.write {
                    note.text = "already deleted"
                    try note.refreshChangeMetadataThrowing(explicitlyModified: true)
                }
                try await adapter.didFinishImport()
                let live = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
                let server = try tagged(XCTUnwrap(live.first?.record), "lost-reply")
                if peerEdited { server["text"] = "a later peer edit" as CKRecordValue }
                try realm.write {
                    note.isDeleted = true
                    try note.refreshChangeMetadataThrowing(explicitlyModified: true)
                }
                try await adapter.didFinishImport()
                if stageFirst {
                    let deletion = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
                    XCTAssertEqual(deletion.first?.record["text"] as? String, "")
                }
                let (reopened, target) = try await restart(adapter)
                _ = try await deliver([server], to: reopened)
                _ = try await deliver([server], to: reopened)
                let copies = target.objects(W1VersionedNote.self).where { !$0.isDeleted }
                XCTAssertEqual(copies.count, peerEdited ? 1 : 0)
                if peerEdited { XCTAssertEqual(copies.first?.text, "a later peer edit") }
                let saved = try await drain(reopened, realm: target)
                let marker = try XCTUnwrap(saved.first { $0.recordID == server.recordID })
                XCTAssertEqual(marker.recordChangeTag, "lost-reply")
                XCTAssertEqual(marker["text"] as? String, "")
                XCTAssertEqual(marker["isDeleted"] as? Bool, true)
            }
        }
    }

    @BigSyncBackgroundActor
    func testDeletionDuringNotePreparationRevokesLiveCandidate() async throws {
        let (adapter, realm, note, _) = try await versionedNoteFixture()
        try realm.write {
            note.text = "private draft"
            try note.refreshChangeMetadataThrowing(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        adapter._testBeforePreparedMutationGenerationRecheck = {
            adapter._testBeforePreparedMutationGenerationRecheck = nil
            try realm.write {
                note.isDeleted = true
                try note.refreshChangeMetadataThrowing(explicitlyModified: true)
            }
        }
        defer { adapter._testBeforePreparedMutationGenerationRecheck = nil }
        let stale = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
        XCTAssertTrue(stale.isEmpty)
        let saved = try await drain(adapter, realm: realm)
        XCTAssertEqual(saved.map { $0["text"] as? String }, [""])
    }

    @BigSyncBackgroundActor
    func testDeletionDuringNoteAcceptanceLookupBlocksLiveRetry() async throws {
        let (adapter, realm, note, original) = try await versionedNoteFixture()
        try realm.write {
            note.text = "private draft"
            try note.refreshChangeMetadataThrowing(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        _ = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
        let config = realm.configuration
        let id = noteID
        let transport = W1ScriptedTransport(onFirstLookup: {
            try await { @BigSyncBackgroundActor in
                let writer = try Realm(configuration: config)
                try writer.write {
                    let value = try XCTUnwrap(writer.object(ofType: W1VersionedNote.self, forPrimaryKey: id))
                    value.isDeleted = true
                    try value.refreshChangeMetadataThrowing(explicitlyModified: true)
                }
            }()
        })
        let sync = synchronizer(adapter, transport: transport)
        let wakeups = W1ExplicitWakeups()
        adapter.modelAdapterDelegate = wakeups
        do {
            try await sync.synchronizeAdapter(adapter)
            XCTFail("A stale lookup cannot authorize a retry")
        } catch let error as RealmSwiftInboundTargetChangedError {
            XCTAssertEqual(error.recordName, original.recordID.recordName)
        }
        let beforeRetry = await transport.history()
        XCTAssertTrue(beforeRetry.isEmpty)
        try await adapter.didFinishImport()
        try await sync.synchronizeAdapter(adapter)
        let calls = await transport.history()
        XCTAssertEqual(calls.map(\.texts), [[""]])
        try await quiet(adapter, realm: realm)
        _ = wakeups
    }

    @BigSyncBackgroundActor
    func testVersionedNoteIncomingDeletePreservesOnlyChangedLocalTextOnce() async throws {
        for edited in [true, false] {
            let (adapter, realm, note, original) = try await versionedNoteFixture()
            try realm.write {
                if edited { note.text = "my offline edit" }
                note.attachment = "local context"
                try note.refreshChangeMetadataThrowing(explicitlyModified: true)
            }
            let deletion = try tagged(original, "delete-tag")
            deletion["isDeleted"] = true as CKRecordValue
            deletion["text"] = "" as CKRecordValue
            _ = try await deliver([deletion], to: adapter)
            _ = try await deliver([deletion], to: adapter)
            XCTAssertTrue(note.isDeleted)
            XCTAssertEqual(note.text, "")
            let copies = realm.objects(W1VersionedNote.self).where { !$0.isDeleted }
            XCTAssertEqual(copies.count, edited ? 1 : 0)
            if edited {
                XCTAssertEqual(copies.first?.text, "my offline edit")
                XCTAssertEqual(copies.first?.attachment, "local context")
            }
            _ = try await drain(adapter, realm: realm)
        }
    }

    @BigSyncBackgroundActor
    func testVersionedNoteLegacyPhysicalDeleteCleansOnlyAnUneditedTarget() async throws {
        for edited in [true, false] {
            let (adapter, realm, note, original) = try await versionedNoteFixture()
            if edited {
                try realm.write {
                    note.text = "surviving local edit"
                    try note.refreshChangeMetadataThrowing(explicitlyModified: true)
                }
            }
            let outcomes = try await adapter.deleteRecords(with: [original.recordID])
            try await adapter.cleanUp()
            if edited {
                XCTAssertFalse(note.isInvalidated)
                XCTAssertEqual(note.text, "surviving local edit")
                let records = try await drain(adapter, realm: realm, expectsFreshTemplate: true)
                XCTAssertEqual(records.count, 1)
            } else {
                XCTAssertEqual(outcomes.first?.disposition, .appliedTombstone)
                XCTAssertTrue(realm.objects(W1VersionedNote.self).isEmpty)
                try await quiet(adapter, realm: realm)
            }
        }
    }

    @BigSyncBackgroundActor
    func testPreparedDeleteRetiresStagedV1WithoutConsumingRecreatedV2() async throws {
        let (adapter, realm, object, incoming) = try await acceptedNote()
        _ = try await edit(object, text: "V1 staged", time: 30, realm: realm, adapter: adapter)
        let save = try await adapter.preparedRecordsToUpload(limit: 50, restrictedToEntityType: nil)
        let oldCandidate = try XCTUnwrap(realm.objects(BigSyncRecordSubmission.self).first?.candidateIdentity)
        try realm.write {
            object.isDeleted = true
            object.refreshChangeMetadata(explicitlyModified: true, at: Date(timeIntervalSinceReferenceDate: 40))
        }
        try await adapter.didFinishImport()
        let deletion = try await adapter.preparedRecordDeletions(limit: 50, restrictedToEntityType: nil)
        XCTAssertEqual(deletion.count, 1)
        let fence = try XCTUnwrap(realm.objects(BigSyncRecordBaseline.self).first?.revision)
        try realm.write {
            object.isDeleted = false
            object.text = "V2 recreated before delete reply"
            object.refreshChangeMetadata(explicitlyModified: true, at: Date(timeIntervalSinceReferenceDate: 50))
        }
        let v2 = try XCTUnwrap(realm.objects(BigSyncPendingMutation.self).first?.generation)
        XCTAssertNotEqual(v2, deletion.first?.generation)
        XCTAssertEqual(realm.objects(BigSyncRecordSubmission.self).first?.candidateIdentity, oldCandidate)
        try await adapter.didDelete(recordIDs: [incoming.recordID], matchingPreparedDeletions: deletion)
        XCTAssertEqual(object.text, "V2 recreated before delete reply")
        XCTAssertFalse(object.isDeleted)
        XCTAssertEqual(object.modifiedAt, Date(timeIntervalSinceReferenceDate: 50))
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, v2)
        XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
        let base = try XCTUnwrap(realm.objects(BigSyncRecordBaseline.self).first)
        XCTAssertEqual(base.revision, fence)
        XCTAssertTrue(base.isComparisonInvalidated)
        XCTAssertTrue(base.fields.count == 0)
        XCTAssertNil(base.acceptedSystemFields)
        XCTAssertNil(base.serverChangeTag)
        let tracking = try XCTUnwrap(adapter.realmProvider?.persistenceRealm?.objects(SyncedEntity.self).first)
        XCTAssertEqual(tracking.entityState, .new)
        XCTAssertEqual(tracking.pendingGeneration, v2)
        XCTAssertNil(tracking.encodedRecord)
        try await adapter.didUpload(savedRecords: save.map(\.record), matchingPreparedUploads: save)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, v2)
        XCTAssertEqual(base.revision, fence)
        let (restarted, reopened) = try await restart(adapter)
        let records = try await drain(restarted, realm: reopened, expectsFreshTemplate: true)
        XCTAssertEqual(records.first?["text"] as? String, "V2 recreated before delete reply")
        // Once V2 is accepted, even the previously legitimate delete evidence
        // cannot invalidate its new baseline or schedule another deletion.
        let acceptedRevision = reopened.objects(BigSyncRecordBaseline.self).first?.revision
        do {
            try await restarted.didDelete(recordIDs: [incoming.recordID], matchingPreparedDeletions: deletion)
        } catch is CancellationError {
            // A restarted adapter may reject the old transport attempt before
            // reaching comparison-revision validation. Both fences must leave
            // the accepted recreated value and its journal untouched.
        }
        XCTAssertEqual(reopened.objects(BigSyncRecordBaseline.self).first?.revision, acceptedRevision)
        try await quiet(restarted, realm: reopened)
    }

    @BigSyncBackgroundActor
    func testDeleteTargetFirstCrashFinishesTrackingWithoutAnotherServerDelete() async throws {
        let (adapter, realm, object, incoming) = try await acceptedNote()
        _ = try await edit(object, text: "unresolved save", time: 30, realm: realm, adapter: adapter)
        let save = try await adapter.preparedRecordsToUpload(limit: 50, restrictedToEntityType: nil)
        try realm.write {
            object.isDeleted = true
            object.refreshChangeMetadata(explicitlyModified: true, at: Date(timeIntervalSinceReferenceDate: 40))
        }
        try await adapter.didFinishImport()
        let deletion = try await adapter.preparedRecordDeletions(limit: 50, restrictedToEntityType: nil)
        XCTAssertEqual(deletion.count, 1)
        adapter._testAfterDisappearanceTargetWrite = { throw W1InjectedFailure.afterTarget }
        do {
            try await adapter.didDelete(recordIDs: [incoming.recordID], matchingPreparedDeletions: deletion)
            XCTFail("Expected target-first interruption")
        } catch W1InjectedFailure.afterTarget { }
        adapter._testAfterDisappearanceTargetWrite = nil
        XCTAssertTrue(object.isDeleted)
        XCTAssertTrue(realm.objects(BigSyncPendingMutation.self).isEmpty)
        XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
        XCTAssertEqual(realm.objects(BigSyncRecordBaseline.self).first?.isComparisonInvalidated, true)
        XCTAssertEqual(adapter.realmProvider?.persistenceRealm?.objects(SyncedEntity.self).first?.entityState, .deletedLocally)
        let (restarted, reopened) = try await restart(adapter)
        let retried = try await restarted.preparedRecordDeletions(limit: 50, restrictedToEntityType: nil)
        XCTAssertTrue(retried.isEmpty, "The committed target disposition only needs cache completion")
        try await restarted.didUpload(savedRecords: save.map(\.record), matchingPreparedUploads: save)
        try await restarted.cleanUp()
        XCTAssertNil(reopened.object(ofType: W1ContractNote.self, forPrimaryKey: noteID))
        let audit = try await restarted.auditSynchronizationState(serverRecords: [])
        XCTAssertTrue(audit.isClean, audit.issues.joined(separator: ","))
        XCTAssertEqual(audit.unresolvedSubmissionCount, 0)
        try await quiet(restarted, realm: reopened)
    }

    @BigSyncBackgroundActor
    func testAdoptedDeleteCannotAcknowledgeUsingOnlyAGenerationMap() async throws {
        let (adapter, realm, object, incoming) = try await acceptedNote()
        try realm.write {
            object.isDeleted = true
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let deletion = try await adapter.preparedRecordDeletions(limit: 50, restrictedToEntityType: nil)
        let generation = try XCTUnwrap(deletion.first?.generation)
        do {
            try await adapter.didDelete(recordIDs: [incoming.recordID],
                matchingGenerations: [incoming.recordID.recordName: generation])
            XCTFail("Generation-only receipts have no comparison/submission authority")
        } catch RealmSwiftAdapterAcknowledgementError.recordWasNotPrepared { }
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, generation)
        try await adapter.didDelete(recordIDs: [incoming.recordID], matchingPreparedDeletions: deletion)
        try await adapter.cleanUp()
        try await quiet(adapter, realm: realm)
    }
}
