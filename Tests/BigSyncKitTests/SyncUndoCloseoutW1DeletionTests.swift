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
    @Persisted var attachment: String?
    @Persisted var privateURL: String?
    @Persisted var isDone: Bool?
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
        note.privateURL = "https://example.org/private"
        note.isDone = true
        let id = CKRecord.ID(recordName: W1VersionedNote.className() + "." + noteID.uuidString,
                             zoneID: adapter.recordZoneID)
        let original = try tagged(BigSyncRecordPayload.record(from: note, recordID: id), "base-tag")
        _ = try await deliver([original], to: adapter)
        let managed = try XCTUnwrap(realm.object(ofType: W1VersionedNote.self, forPrimaryKey: noteID))
        return (adapter, realm, managed, original)
    }

#if DEBUG
    @BigSyncBackgroundActor
    func testFullBudgetVisitsDeletedNotesOnceAndPreservesUnstagedWork() async throws {
        @BigSyncBackgroundActor final class Visits { var count = 0 }
        let (adapter, realm) = try await fixture()
        let visits = Visits()
        let size = BigSyncUploadWindow.size
        try realm.write {
            for index in 0..<size {
                let note = W1VersionedNote()
                note.text = "draft-\(index)"
                note.attachment = "private"
                realm.add(note)
                if index.isMultiple(of: 2) {
                    try note.deleteVersionedNote()
                } else {
                    note.isDeleted = true
                    try note.refreshChangeMetadataThrowing(explicitlyModified: true)
                }
            }
        }
        try await adapter.didFinishImport()
        let journals = realm.objects(BigSyncPendingMutation.self)
        let receipts = realm.objects(BigSyncRecordConflict.self)
        let generations = Set(journals.map { $0.generation })
        let digests = Set(receipts.map { $0.localPayload })
        XCTAssertEqual(journals.count, size)
        XCTAssertEqual(digests.count, size / 2)
        adapter._testEvidenceByteLimit = 0
        adapter._testAfterUploadPreparationIdentityValidation = { visits.count += 1 }
        defer {
            adapter._testEvidenceByteLimit = nil
            adapter._testAfterUploadPreparationIdentityValidation = nil
        }
        do {
            _ = try await adapter.prepareUploadBatch(limit: size)
            XCTFail("A full evidence budget must signal backpressure")
        } catch BigSyncRecordContractError.evidenceCapacityExceeded {}
        XCTAssertEqual(visits.count, size)
        XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
        XCTAssertEqual(Set(journals.map { $0.generation }), generations)
        XCTAssertEqual(Set(receipts.map { $0.localPayload }), digests)
        XCTAssertEqual(realm.objects(W1VersionedNote.self).where { $0.attachment == "private" }.count, size / 2)

        // A replay is still eligible even when no fresh marker fits. This
        // time a sibling commits the write, so rollback cannot hide leaks.
        adapter._testEvidenceByteLimit = nil
        let staged = try await adapter.prepareUploadBatch(limit: 1)
        XCTAssertEqual(staged.records.count, 1)
        let remaining = Set(receipts.map { $0.id })
        let withContext = realm.objects(W1VersionedNote.self).where { $0.attachment == "private" }.count
        adapter._testEvidenceByteLimit = 0
        visits.count = 0
        let replay = try await adapter.prepareUploadBatch(limit: size)
        XCTAssertEqual(replay.records.map(\.recordID), staged.records.map(\.recordID))
        XCTAssertEqual(visits.count, size)
        XCTAssertEqual(Set(receipts.map { $0.id }), remaining)
        XCTAssertEqual(Set(journals.map { $0.generation }), generations)
        XCTAssertEqual(realm.objects(W1VersionedNote.self).where { $0.attachment == "private" }.count, withContext)
        XCTAssertEqual(realm.objects(BigSyncRecordSubmission.self).count, 1)
    }
#endif

    @BigSyncBackgroundActor
    func testDeletionPromotionRejectsAReauthoredReceipt() async throws {
        let (adapter, realm, note, original) = try await versionedNoteFixture()
        let context = try XCTUnwrap(adapter.recordRebaseContext)
        try realm.write { try note.deleteVersionedNote() }
        let name = original.recordID.recordName
        let generation = try XCTUnwrap(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)?.generation)
        do {
            try realm.write {
                let store = BigSyncRecordEvidenceStore(context: context, realm: realm)
                let deletion = try XCTUnwrap(store.pendingDeletion(record: original, generation: generation,
                    contract: BigSyncCompiledRecordContract.compile(note),
                    revision: realm.objects(BigSyncRecordBaseline.self).first?.revision))
                // Simulate a synchronous writer callback between admission and promotion.
                try note.refreshChangeMetadataThrowing(explicitlyModified: true)
                try store.consume(deletion, record: original)
            }
            XCTFail("An obsolete receipt must roll back its staged effects")
        } catch let error as RealmSwiftInboundTargetChangedError {
            XCTAssertEqual(error.recordName, name)
        }
        XCTAssertEqual(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)?.generation, generation)
        XCTAssertEqual(realm.objects(BigSyncRecordConflict.self).first?.generation, generation)
        XCTAssertEqual(realm.objects(BigSyncRecordConflict.self).count, 1)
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
        XCTAssertNil(tombstone["attachment"])
        XCTAssertNil(tombstone["privateURL"])
        XCTAssertNil(tombstone["isDone"])
        XCTAssertNil(note.attachment)
        XCTAssertNil(note.privateURL)
        XCTAssertNil(note.isDone)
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
        XCTAssertEqual(copies.first?.privateURL, "https://example.org/private")
        let (reopened, target) = try await restart(adapter)
        let saved = try await drain(reopened, realm: target)
        XCTAssertEqual(saved.count, 2)
        XCTAssertEqual(saved.first { $0.recordID == original.recordID }?.recordChangeTag, "edit-tag")
    }

    @BigSyncBackgroundActor
    func testOfflineEditorDeleteScrubsImmediatelyAndPromotesOnlyItsGenerationDigest() async throws {
        for stageFirst in [false, true] {
            let (adapter, realm, note, original) = try await versionedNoteFixture()
            try realm.write {
                BigSyncRecordBaseline.invalidate(recordName: original.recordID.recordName, in: realm)
                try note.deleteVersionedNote()
            }
            XCTAssertTrue(note.isDeleted)
            XCTAssertEqual(note.text, "")
            XCTAssertNil(note.privateURL)
            XCTAssertNil(note.attachment)
            XCTAssertNil(note.isDone)
            let pending = try XCTUnwrap(realm.objects(BigSyncPendingMutation.self).first)
            let receipt = try XCTUnwrap(realm.objects(BigSyncRecordConflict.self).first)
            XCTAssertEqual(receipt.generation, pending.generation)
            XCTAssertEqual(receipt.localPayload.count, 32)
            try await adapter.didFinishImport()
            if stageFirst {
                _ = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
            }
            let (reopened, target) = try await restart(adapter)
            _ = try await deliver([original], to: reopened)
            let records = try await drain(reopened, realm: target)
            XCTAssertEqual(records.map(\.recordID), [original.recordID])
            XCTAssertEqual(records.first?["text"] as? String, "")
            XCTAssertTrue(target.objects(W1VersionedNote.self).where { !$0.isDeleted }.isEmpty)
            XCTAssertTrue(target.objects(BigSyncRecordConflict.self).allSatisfy {
                $0.localPayload.isEmpty && $0.incomingPayload.isEmpty
            })
        }
    }

    @BigSyncBackgroundActor
    func testBulkOfflineDeletesKeepActiveProofsUntilAdmissionOrSupersession() async throws {
        let (adapter, realm, note, original) = try await versionedNoteFixture()
        let limit = BigSyncRecordEvidenceLimits.maximumPreservationReceiptCount
        let context = try XCTUnwrap(adapter.recordRebaseContext)
        let name = original.recordID.recordName
        let otherZone = BigSyncRecordTransport(containerIdentifier: "iCloud.test.w1-closeout",
            databaseScopeRawValue: CKDatabase.Scope.private.rawValue, zoneID: .init(zoneName: "another-zone"))
        let transport = BigSyncRecordTransport(containerIdentifier: "iCloud.test.w1-closeout",
            databaseScopeRawValue: CKDatabase.Scope.private.rawValue, zoneID: original.recordID.zoneID)
        let foreign = [
            otherZone.context(account: context.account, binding: context.binding),
            transport.context(account: "other-account", binding: context.binding),
        ]
        let previousBinding = transport.context(account: context.account, binding: "previous-binding")
        try realm.write {
            try note.deleteVersionedNote()
            let oldest = try XCTUnwrap(realm.objects(BigSyncRecordConflict.self).first)
            oldest.createdAt = .distantPast
            for owner in foreign {
                let receipt = BigSyncRecordConflict()
                receipt.id = owner.namespace
                receipt.namespace = owner.namespace
                receipt.reason = "note-text-deleted"
                receipt.isResolved = true
                receipt.isPreservationReceipt = true
                receipt.createdAt = .distantPast
                realm.add(receipt)
            }
            for index in 0..<limit {
                let id = UUID().uuidString
                let mutation = BigSyncPendingMutation(recordName: original.recordType + "." + id,
                    entityType: original.recordType, objectIdentifier: id,
                    replicaBindingGenerationIdentifier: context.binding)
                realm.add(mutation)
                BigSyncRecordEvidenceStore.rememberPendingDeletion(Data(repeating: 1, count: 32),
                    mutation: mutation, in: realm)
                let resolved = BigSyncRecordConflict()
                resolved.id = "historical-\(index)"
                resolved.namespace = index == 0 ? previousBinding.namespace : context.namespace
                if index == 0 { resolved.createdAt = Date(timeIntervalSince1970: 1) }
                resolved.reason = "note-text-deleted"
                resolved.isResolved = true
                resolved.isPreservationReceipt = true
                realm.add(resolved)
            }
        }
        let receipts = realm.objects(BigSyncRecordConflict.self)
        XCTAssertEqual(receipts.where { $0.reason == "note-pending-deletion" }.count, limit + 1)
        let generation = try XCTUnwrap(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)?.generation)
        try realm.write {
            let evidence = BigSyncRecordEvidenceStore(context: context, realm: realm)
            try evidence.admitPendingDeletion(record: original, generation: generation,
                contract: BigSyncCompiledRecordContract.compile(note),
                revision: realm.objects(BigSyncRecordBaseline.self).first?.revision)
        }
        XCTAssertEqual(receipts.where { $0.reason == "note-pending-deletion" }.count, limit)
        XCTAssertEqual(receipts.where { $0.reason == "note-text-deleted" }.count, limit + foreign.count)
        XCTAssertNil(realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: "historical-0"))
        for owner in foreign {
            XCTAssertNotNil(realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: owner.namespace))
        }
        XCTAssertEqual(receipts.where { $0.recordName == name }.first?.reason, "note-text-deleted")

        try realm.write {
            let another = W1VersionedNote()
            another.text = "superseded"
            realm.add(another)
            try another.deleteVersionedNote()
            XCTAssertEqual(receipts.where { $0.reason == "note-pending-deletion" }.count, limit + 1)
            try another.refreshChangeMetadataThrowing(explicitlyModified: true)
        }
        XCTAssertEqual(receipts.where { $0.reason == "note-pending-deletion" }.count, limit)
    }

    @BigSyncBackgroundActor
    func testOfflineDeleteRequiresAnActiveJournalBeforeScrubbing() async throws {
        for mode in ["note-only", "unregistered", "excluded", "tracked"] {
            var configuration = Realm.Configuration(inMemoryIdentifier: UUID().uuidString)
            configuration.objectTypes = [W1VersionedNote.self]
            if mode != "note-only" { configuration.objectTypes?.append(BigSyncPendingMutation.self) }
            if mode == "excluded" || mode == "tracked" {
                BigSyncMutationPolicy(excludedClassNames: mode == "excluded" ? [W1VersionedNote.className()] : [])
                    .install(configurations: [configuration])
            }
            let realm = try await Realm.open(configuration: configuration)
            let note = W1VersionedNote()
            note.text = "keep until journaled"
            note.attachment = "context"
            try realm.write { realm.add(note) }
            try realm.write {
                if mode == "tracked" {
                    try note.deleteVersionedNote()
                    XCTAssertTrue(note.isDeleted)
                    XCTAssertEqual(note.text, "")
                    XCTAssertNil(note.attachment)
                    XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).count, 1)
                } else {
                    // Catch inside the transaction so rollback cannot hide an early scrub.
                    XCTAssertThrowsError(try note.deleteVersionedNote())
                    XCTAssertFalse(note.isDeleted)
                    XCTAssertEqual(note.text, "keep until journaled")
                    XCTAssertEqual(note.attachment, "context")
                }
            }
        }
    }

    @BigSyncBackgroundActor
    func testOfflineDeleteRollsBackWhenEvidenceTablesAreMissing() async throws {
        let required = BigSyncLocalRecordEvidence.objectTypes + [BigSyncPendingMutation.self]
        for missing in required {
            var configuration = Realm.Configuration(inMemoryIdentifier: UUID().uuidString)
            configuration.objectTypes = [W1VersionedNote.self]
                + required.filter { $0.className() != missing.className() }
            // The canonical policy requires the journal during installation.
            // Exercise deletion's own preflight even for an incomplete schema.
            if missing.className() != BigSyncPendingMutation.className() {
                BigSyncMutationPolicy(excludedClassNames: []).install(configurations: [configuration])
            }
            let realm = try await Realm.open(configuration: configuration)
            let note = W1VersionedNote()
            note.text = "still live"
            try realm.write { realm.add(note) }
            XCTAssertThrowsError(try realm.write { try note.deleteVersionedNote() }) {
                XCTAssertEqual($0 as? BigSyncRecordContractError, .missingEvidenceSchema(W1VersionedNote.className()))
            }
            XCTAssertFalse(note.isDeleted)
            XCTAssertEqual(note.text, "still live")
            if missing.className() != BigSyncPendingMutation.className() {
                XCTAssertTrue(realm.objects(BigSyncPendingMutation.self).isEmpty)
            }
        }
    }

    @BigSyncBackgroundActor
    func testOfflineDeleteRemovesStagedDraftBeforeRestartAndRecognizesOnlyItsReplays() async throws {
        for stageFirst in [false, true] {
            let (adapter, realm, note, original) = try await versionedNoteFixture()
            try realm.write {
                note.text = "staged private draft"
                note.attachment = "private attachment"
                try note.refreshChangeMetadataThrowing(explicitlyModified: true)
            }
            try await adapter.didFinishImport()
            let live = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
            let item = try XCTUnwrap(live.first)
            let lostReply = try tagged(item.record, "lost-reply")
            let proof = try XCTUnwrap(item.comparisonBase)
            let archive = try XCTUnwrap(realm.objects(BigSyncRecordSubmission.self).first?.payload)
            XCTAssertEqual(try BigSyncRecordPayload.decode(archive)["text"] as? String, "staged private draft")
            try realm.write {
                note.text = "newer local draft"
                try note.refreshChangeMetadataThrowing(explicitlyModified: true)
                try note.deleteVersionedNote()
                XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
            }
            XCTAssertThrowsError(try adapter.validateCurrentUploadTargets(live))
            let generation = try XCTUnwrap(realm.objects(BigSyncPendingMutation.self).first?.generation)
            // Before restart the receipt still has the correct issuer. The
            // revoked candidate itself must fence the late acknowledgement.
            if !stageFirst {
                try await adapter.didUpload(savedRecords: [lostReply], matchingPreparedUploads: live)
                XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, generation)
                XCTAssertEqual(realm.objects(BigSyncRecordBaseline.self).first?.revision, proof.revision)
                XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
            }
            // The other path restarts immediately after authoring.
            let (reopened, target) = try await restart(adapter)
            XCTAssertTrue(target.objects(BigSyncRecordSubmission.self).isEmpty)
            let marker = try XCTUnwrap(target.object(ofType: W1VersionedNote.self, forPrimaryKey: noteID))
            XCTAssertTrue(marker.isDeleted)
            XCTAssertEqual(marker.text, "")
            XCTAssertNil(marker.attachment)
            XCTAssertNil(marker.privateURL)
            let pending = try XCTUnwrap(target.objects(BigSyncRecordConflict.self).first)
            XCTAssertEqual(pending.generation, generation)
            XCTAssertEqual(pending.localPayload.count, 32)
            XCTAssertFalse(pending.incomingPayload.isEmpty)
            for secret in ["staged private draft", "private attachment", "newer local draft", "https://example.org/private"] {
                XCTAssertNil(pending.incomingPayload.range(of: Data(secret.utf8)))
            }
            if stageFirst {
                try await reopened.didFinishImport()
                let staged = try await reopened.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
                XCTAssertEqual(staged.first?.record["text"] as? String, "")
                XCTAssertEqual(staged.first?.requiresAcceptanceCheck, false)
                let payload = try XCTUnwrap(target.objects(BigSyncRecordSubmission.self).first?.payload)
                let evidence = try PropertyListDecoder().decode(BigSyncRecordPayload.self, from: payload)
                XCTAssertEqual(evidence.supersededNoteDigest, BigSyncRecordPayload.noteDigest(proof.fields))
            }
            // The original upload carries the old adapter's quarantine cleanup
            // authority. Restart must reject it before touching the new marker.
            XCTAssertNotNil(item.retainedDeletionQuarantineEvidence)
            do {
                try await reopened.didUpload(savedRecords: [lostReply], matchingPreparedUploads: live)
                XCTFail("A restarted adapter must reject a previous issuer's receipt")
            } catch is CancellationError {
                try Task.checkCancellation()
            }
            XCTAssertEqual(target.objects(BigSyncPendingMutation.self).first?.generation, generation)
            XCTAssertEqual(target.objects(BigSyncRecordBaseline.self).first?.revision, proof.revision)
            _ = try await deliver([lostReply], to: reopened)
            let attachmentOnly = try tagged(lostReply, "attachment-change")
            attachmentOnly["attachment"] = "changed context" as CKRecordValue
            _ = try await deliver([attachmentOnly], to: reopened)
            let working = try tagged(lostReply, "working-draft")
            working["text"] = "newer local draft" as CKRecordValue
            _ = try await deliver([working], to: reopened)
            let copies = target.objects(W1VersionedNote.self).where { !$0.isDeleted }
            XCTAssertTrue(copies.isEmpty)
            let peer = try tagged(lostReply, "peer-edit")
            peer["text"] = "distinct peer edit" as CKRecordValue
            _ = try await deliver([peer], to: reopened)
            _ = try await deliver([peer], to: reopened)
            XCTAssertEqual(Array(copies.map(\.text)), ["distinct peer edit"])
            let saved = try await drain(reopened, realm: target)
            XCTAssertEqual(saved.count, 2)
            XCTAssertEqual(saved.first { $0.recordID == original.recordID }?.recordChangeTag, "peer-edit")
        }
    }

    @BigSyncBackgroundActor
    func testLegacyPhysicalDeletionKeepsRevokedDraftTextSuppressed() async throws {
        enum MarkerPreparation: CaseIterable {
            case beforeDisappearance, afterDisappearance, afterReplay
        }
        for preparation in MarkerPreparation.allCases {
            let (adapter, realm, note, original) = try await versionedNoteFixture()
            try realm.write {
                note.text = "revoked staged draft"
                try note.refreshChangeMetadataThrowing(explicitlyModified: true)
            }
            try await adapter.didFinishImport()
            let live = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
            let item = try XCTUnwrap(live.first)
            let proof = try XCTUnwrap(item.comparisonBase)
            let recreated = try tagged(item.record, "legacy-recreation")
            try realm.write {
                note.text = "working draft at deletion"
                try note.deleteVersionedNote()
            }
            XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
            let pending = try XCTUnwrap(realm.objects(BigSyncPendingMutation.self).first)
            let deletionGeneration = pending.generation
            if preparation == .beforeDisappearance {
                try await adapter.didFinishImport()
                let staged = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
                XCTAssertEqual(staged.first?.generation, deletionGeneration)
                let archive = try XCTUnwrap(realm.objects(BigSyncRecordSubmission.self).first?.payload)
                let marker = try PropertyListDecoder().decode(BigSyncRecordPayload.self, from: archive)
                XCTAssertEqual(marker.supersededNoteDigest, BigSyncRecordPayload.noteDigest(proof.fields))
            }

            let deletions = try await adapter.deleteRecords(with: [original.recordID])
            XCTAssertEqual(deletions.first?.disposition, .preservedNewerLive(generation: deletionGeneration))
            let base = try XCTUnwrap(realm.objects(BigSyncRecordBaseline.self).first)
            XCTAssertTrue(base.isComparisonInvalidated)
            XCTAssertNotEqual(base.revision, proof.revision)
            XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
            if preparation == .afterDisappearance {
                try await adapter.didFinishImport()
                let staged = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
                XCTAssertEqual(staged.first?.generation, deletionGeneration)
                XCTAssertEqual(staged.first?.record["text"] as? String, "")
                let archive = try XCTUnwrap(realm.objects(BigSyncRecordSubmission.self).first?.payload)
                let marker = try PropertyListDecoder().decode(BigSyncRecordPayload.self, from: archive)
                XCTAssertNil(marker.supersededNoteDigest)
            }

            _ = try await deliver([recreated], to: adapter)
            _ = try await deliver([recreated], to: adapter)
            XCTAssertTrue(note.isDeleted)
            let copies = realm.objects(W1VersionedNote.self).where { !$0.isDeleted }
            XCTAssertTrue(copies.isEmpty)
            let acceptedReplay = try tagged(original, "accepted-text-recreated")
            _ = try await deliver([acceptedReplay], to: adapter)
            XCTAssertTrue(copies.isEmpty, "The accepted text was also covered by the deletion")
            let firstSaved = try await drain(adapter, realm: realm)
            XCTAssertEqual(firstSaved.map(\.recordID), [original.recordID])
            XCTAssertEqual(firstSaved.first?["text"] as? String, "")

            let peer = try tagged(recreated, "distinct-peer-edit")
            peer["text"] = "distinct peer draft" as CKRecordValue
            _ = try await deliver([peer], to: adapter)
            _ = try await deliver([peer], to: adapter)
            XCTAssertEqual(Array(copies.map(\.text)), ["distinct peer draft"])
            let finalSaved = try await drain(adapter, realm: realm)
            XCTAssertEqual(finalSaved.count, 2)
            XCTAssertEqual(finalSaved.first { $0.recordID == original.recordID }?["text"] as? String, "")
            XCTAssertEqual(finalSaved.first { $0.recordID != original.recordID }?["text"] as? String,
                           "distinct peer draft")
        }
    }

    @BigSyncBackgroundActor
    func testUnrelatedBaselineAdvanceDoesNotGrantRevokedSubmissionReplayRights() async throws {
        let (adapter, realm, note, original) = try await versionedNoteFixture()
        try realm.write {
            note.text = "staged"
            try note.refreshChangeMetadataThrowing(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let staged = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
        XCTAssertEqual(staged.count, 1)
        let context = try XCTUnwrap(adapter.recordRebaseContext)
        try realm.write {
            note.text = "deleted"
            try note.deleteVersionedNote()
            let pending = try XCTUnwrap(realm.objects(BigSyncPendingMutation.self).first)
            let receipt = try XCTUnwrap(realm.objects(BigSyncRecordConflict.self).first)
            XCTAssertFalse(receipt.incomingPayload.isEmpty)
            // An ordinary change of comparison ancestor is not disappearance.
            let base = try XCTUnwrap(realm.objects(BigSyncRecordBaseline.self).first)
            base.revision = UUID().uuidString
            XCTAssertFalse(base.isComparisonInvalidated)
            let evidence = BigSyncRecordEvidenceStore(context: context, realm: realm)
            let superseded = try evidence.admitPendingDeletion(record: original, generation: pending.generation,
                contract: BigSyncCompiledRecordContract.compile(note), revision: base.revision)
            XCTAssertNil(superseded)
            let suppressed = realm.objects(BigSyncRecordConflict.self).where { $0.reason == "note-text-deleted" }
            XCTAssertEqual(suppressed.count, 1, "Only the text at deletion is covered")
        }
    }

    @BigSyncBackgroundActor
    func testOfflineDeleteValidatesUnbasedDraftAndRollsBackItsRevocationWithTheWrite() async throws {
        let (adapter, realm) = try await fixture()
        let note = W1VersionedNote()
        try realm.write {
            note.text = "unbased private draft"
            realm.add(note)
            try note.refreshChangeMetadataThrowing(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let live = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
        let item = try XCTUnwrap(live.first)
        let candidate = try XCTUnwrap(realm.objects(BigSyncRecordSubmission.self).first)
        let id = candidate.id, identity = candidate.candidateIdentity
        let digest = try XCTUnwrap(candidate.fields["text"])
        try realm.write { candidate.fields["text"] = Data(repeating: 0, count: 32) }
        XCTAssertThrowsError(try realm.write { try note.deleteVersionedNote() })
        XCTAssertFalse(note.isDeleted)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, item.generation)
        try realm.write { candidate.fields["text"] = digest }
        realm.beginWrite()
        defer { if realm.isInWriteTransaction { realm.cancelWrite() } }
        try note.deleteVersionedNote()
        XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
        realm.cancelWrite()
        XCTAssertEqual(realm.object(ofType: BigSyncRecordSubmission.self, forPrimaryKey: id)?.candidateIdentity, identity)
        XCTAssertTrue(realm.objects(BigSyncRecordConflict.self).isEmpty)
        XCTAssertFalse(note.isDeleted)
        XCTAssertEqual(note.text, "unbased private draft")
        try realm.write {
            note.text = ""
            try note.deleteVersionedNote()
        }
        XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
        let server = try tagged(item.record, "attachment-edit")
        server["attachment"] = "updated alone" as CKRecordValue
        _ = try await deliver([server], to: adapter)
        XCTAssertTrue(realm.objects(W1VersionedNote.self).where { !$0.isDeleted }.isEmpty)
        _ = try await drain(adapter, realm: realm)
    }

    @BigSyncBackgroundActor
    func testOfflineDeleteLeavesForeignSubmissionWithSameRecordNameAndGenerationUntouched() async throws {
        let (adapter, realm) = try await fixture()
        let note = W1VersionedNote()
        try realm.write {
            realm.add(note)
            note.text = "current draft"
            try note.refreshChangeMetadataThrowing(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let live = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
        let item = try XCTUnwrap(live.first)
        let proof = try XCTUnwrap(item.comparisonBase)
        let context = proof.context
        let foreignAccount = "another-account"
        let namespace = context.namespace.replacingOccurrences(of: "\(context.account.utf8.count):\(context.account)",
            with: "\(foreignAccount.utf8.count):\(foreignAccount)", options: .anchored)
        let foreign = BigSyncRecordRebaseContext(namespace: namespace, account: foreignAccount, binding: context.binding)
        let store = BigSyncRecordEvidenceStore(context: foreign, realm: realm)
        try realm.write {
            try store.stage(record: item.record, generation: XCTUnwrap(item.generation), proof: proof)
        }
        let name = item.record.recordID.recordName
        let identity = try XCTUnwrap(store.submission(recordName: name)?.candidateIdentity)
        XCTAssertNil(realm.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name))
        XCTAssertEqual(realm.objects(BigSyncRecordSubmission.self).count, 2)
        try realm.write { try note.deleteVersionedNote() }
        XCTAssertEqual(realm.objects(BigSyncRecordSubmission.self).count, 1)
        XCTAssertEqual(store.submission(recordName: name)?.candidateIdentity, identity)
        _ = try await drain(adapter, realm: realm)
        XCTAssertEqual(store.submission(recordName: name)?.candidateIdentity, identity)
    }

    @BigSyncBackgroundActor
    func testBackupRestoreRetiresOnlyTheHistoricalDeletionProof() async throws {
        let (adapter, realm) = try await fixture()
        let restored = W1VersionedNote()
        let current = W1VersionedNote()
        func authorDeletion(_ note: W1VersionedNote) throws {
            try realm.write {
                note.text = "private"
                realm.add(note)
                try note.deleteVersionedNote()
            }
        }
        let policy = BigSyncMutationPolicy(excludedClassNames: [])
        policy.install(configurations: [realm.configuration], mutationJournalIdentityProvider: {
            .init(installationIdentifier: "old-install", replicaBindingGenerationIdentifier: "old-binding")
        })
        try authorDeletion(restored)
        policy.install(configurations: [realm.configuration], mutationJournalIdentityProvider: {
            .init(installationIdentifier: "w1-local", replicaBindingGenerationIdentifier: "w1-binding")
        })
        try authorDeletion(current)
        let active = try XCTUnwrap(BigSyncRecordIdentity.recordName(for: current))
        XCTAssertEqual(realm.objects(BigSyncRecordConflict.self).count, 2)
        try await adapter.prepareChangeFeedReset(accountScopeIdentifier: "w1-account", epoch: 81, mode: .backupRestore)
        realm.refresh()
        XCTAssertEqual(Array(realm.objects(BigSyncPendingMutation.self).map(\.recordName)), [active])
        XCTAssertEqual(Array(realm.objects(BigSyncRecordConflict.self).map(\.recordName)), [active])
    }

    @BigSyncBackgroundActor
    func testLegacyOfflineDeletionDoesNotRecoverItsOwnBodyWithAnInvalidatedBase() async throws {
        for stageFirst in [false, true] {
            let (adapter, realm, note, original) = try await versionedNoteFixture()
            try realm.write {
                note.isDeleted = true
                try note.refreshChangeMetadataThrowing(explicitlyModified: true)
                // Released physical-deletion clients fence the former base.
                BigSyncRecordBaseline.invalidate(recordName: original.recordID.recordName, in: realm)
            }
            try await adapter.didFinishImport()
            if stageFirst {
                _ = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
            }
            let (reopened, target) = try await restart(adapter)
            _ = try await deliver([original], to: reopened)
            let records = try await drain(reopened, realm: target)
            XCTAssertEqual(records.map(\.recordID), [original.recordID])
            XCTAssertNil(records.first?["privateURL"])
            XCTAssertEqual(records.first?["text"] as? String, "")
            XCTAssertTrue(target.objects(W1VersionedNote.self).where { !$0.isDeleted }.isEmpty)
        }
    }

    @BigSyncBackgroundActor
    func testPeerDeleteOfPendingRecoveryCopyOnlyPreservesAFurtherTextEdit() async throws {
        for edited in [false, true] {
            let (adapter, realm, note, original) = try await versionedNoteFixture()
            let context = try XCTUnwrap(adapter.recordRebaseContext)
            try realm.write {
                try BigSyncRecordEvidenceStore(context: context, realm: realm)
                    .preserveNoteCopy(losingObject: note, record: original, fieldNames: ["text"])
            }
            let copy = try XCTUnwrap(realm.objects(W1VersionedNote.self).first { $0.id != note.id })
            let id = CKRecord.ID(recordName: W1VersionedNote.className() + "." + copy.id.uuidString,
                                 zoneID: adapter.recordZoneID)
            let peer = try tagged(BigSyncRecordPayload.record(from: copy, recordID: id), "peer-deletion")
            peer["isDeleted"] = true as CKRecordValue
            peer["text"] = "" as CKRecordValue
            peer["attachment"] = nil
            peer["privateURL"] = nil
            peer["isDone"] = nil
            if edited {
                try realm.write {
                    copy.text = "new edit"
                    try copy.refreshChangeMetadataThrowing(explicitlyModified: true)
                }
            }
            _ = try await deliver([peer], to: adapter)
            XCTAssertTrue(copy.isDeleted)
            let live = realm.objects(W1VersionedNote.self).filter { !$0.isDeleted && $0.id != note.id }
            XCTAssertEqual(Array(live.map(\.text)), edited ? ["new edit"] : [])
        }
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
    func testAcknowledgedNoteDeletionKeepsItsAuthorityAfterLegacyPhysicalDeletion() async throws {
        let (adapter, realm, note, original) = try await versionedNoteFixture()
        try realm.write { try note.deleteVersionedNote() }
        try await adapter.didFinishImport()
        let deletion = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
        let accepted = try tagged(XCTUnwrap(deletion.first?.record), "deletion-accepted")
        try await adapter.didUpload(savedRecords: [accepted], matchingPreparedUploads: deletion)
        try await quiet(adapter, realm: realm)
        let deletionClock = note.explicitlyModifiedAt
        let name = original.recordID.recordName

        let disappearances = try await adapter.deleteRecords(with: [original.recordID])
        let requeued = try XCTUnwrap(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name))
        let generation = requeued.generation
        XCTAssertEqual(disappearances.first?.disposition, .preservedNewerLive(generation: generation))
        try await adapter.cleanUp()
        let (reopened, target) = try await restart(adapter)
        let marker = try XCTUnwrap(target.object(ofType: W1VersionedNote.self, forPrimaryKey: noteID))
        let base = try XCTUnwrap(target.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name))
        XCTAssertTrue(base.isComparisonInvalidated)
        XCTAssertNil(base.acceptedSystemFields)
        XCTAssertEqual(marker.explicitlyModifiedAt, deletionClock)
        XCTAssertEqual(target.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)?.generation, generation)
        try await reopened.didFinishImport()
        let fresh = try await reopened.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
        XCTAssertEqual(fresh.map(\.record.recordID), [original.recordID])
        let freshMarker = try XCTUnwrap(fresh.first)
        XCTAssertEqual(freshMarker.generation, generation)
        XCTAssertNil(freshMarker.record.recordChangeTag)
        XCTAssertFalse(freshMarker.requiresAcceptanceCheck)

        let replay = try tagged(original, "legacy-recreation")
        replay["attachment"] = "stale context update" as CKRecordValue
        _ = try await deliver([replay], to: reopened)
        XCTAssertTrue(marker.isDeleted)
        XCTAssertEqual(marker.text, "")
        XCTAssertTrue(target.objects(W1VersionedNote.self).where { !$0.isDeleted }.isEmpty)

        let edit = try tagged(replay, "legacy-new-text")
        edit["text"] = "genuine peer edit" as CKRecordValue
        _ = try await deliver([edit], to: reopened)
        _ = try await deliver([edit], to: reopened)
        let live = target.objects(W1VersionedNote.self).where { !$0.isDeleted }
        XCTAssertEqual(Array(live.map(\.text)), ["genuine peer edit"])
        let saved = try await drain(reopened, realm: target)
        XCTAssertEqual(saved.count, 2)
        let replacement = try XCTUnwrap(saved.first { $0.recordID == original.recordID })
        XCTAssertEqual(replacement.recordChangeTag, "legacy-new-text")
        XCTAssertEqual(replacement["isDeleted"] as? Bool, true)
        XCTAssertEqual(replacement["text"] as? String, "")

        // A legacy deletion of an ordinary live note still permits cleanup.
        let copy = try XCTUnwrap(saved.first { $0.recordID != original.recordID })
        let ordinary = try await reopened.deleteRecords(with: [copy.recordID])
        XCTAssertEqual(ordinary.first?.disposition, .appliedTombstone)
        try await reopened.cleanUp()
        try await quiet(reopened, realm: target)
        XCTAssertTrue(live.isEmpty)
        XCTAssertTrue(marker.isDeleted)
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
                marker["attachment"] = nil
                marker["privateURL"] = nil
                marker["isDone"] = nil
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
    func testLegacyMarkerWithContextIsReplacedAndAcknowledgedOnce() async throws {
        for legacySubmission in [false, true] {
            let (adapter, realm, note, original) = try await versionedNoteFixture()
            let context = try XCTUnwrap(adapter.recordRebaseContext)
            let originalBase = try XCTUnwrap(realm.objects(BigSyncRecordBaseline.self).first)
            let legacy = try tagged(original, legacySubmission ? "base-tag" : "legacy-marker")
            legacy["isDeleted"] = true as CKRecordValue
            legacy["text"] = "" as CKRecordValue
            if legacySubmission {
                try realm.write {
                    note.isDeleted = true
                    note.text = ""
                    try note.refreshChangeMetadataThrowing(explicitlyModified: true)
                    let journal = try XCTUnwrap(realm.objects(BigSyncPendingMutation.self).first)
                    let proof = BigSyncPreparedRecordBase(context: context, revision: originalBase.revision,
                        fields: try BigSyncRecordFingerprint.fields(of: note),
                        schemaSignature: originalBase.schemaSignature)
                    try BigSyncRecordEvidenceStore(context: context, realm: realm)
                        .stage(record: legacy, generation: journal.generation, proof: proof)
                }
            } else {
                _ = try await deliver([legacy], to: adapter)
                _ = try await deliver([legacy], to: adapter)
                XCTAssertEqual(originalBase.serverChangeTag, "legacy-marker")
                XCTAssertNil(note.privateURL)
            }
            let (reopened, target) = try await restart(adapter)
            try await reopened.didFinishImport()
            let prepared = try await reopened.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
            let marker = try XCTUnwrap(prepared.first?.record)
            XCTAssertEqual(prepared.count, 1)
            XCTAssertEqual(marker.recordChangeTag, legacy.recordChangeTag)
            XCTAssertFalse(try XCTUnwrap(prepared.first).requiresAcceptanceCheck)
            XCTAssertNil(marker["attachment"])
            XCTAssertNil(marker["privateURL"])
            XCTAssertNil(marker["isDone"])
            let saved = try tagged(marker, "scrubbed-marker")
            try await reopened.didUpload(savedRecords: [saved], matchingPreparedUploads: prepared)
            _ = try await deliver([saved], to: reopened)
            try await quiet(reopened, realm: target)
            let tombstone = try XCTUnwrap(target.object(ofType: W1VersionedNote.self, forPrimaryKey: noteID))
            let base = try XCTUnwrap(target.objects(BigSyncRecordBaseline.self).first)
            XCTAssertEqual(base.serverChangeTag, "scrubbed-marker")
            XCTAssertEqual(try base.checkedFieldDigests(), try BigSyncRecordFingerprint.fields(of: tombstone))
            XCTAssertTrue(tombstone.isDeleted)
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
    func testLateAttachmentEditDoesNotRecoverASupersededLocalDraft() async throws {
        for stageFirst in [false, true] {
            let (adapter, realm, note, _) = try await versionedNoteFixture()
            try realm.write {
                note.text = "superseded draft"
                try note.refreshChangeMetadataThrowing(explicitlyModified: true)
            }
            try await adapter.didFinishImport()
            let live = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
            let late = try tagged(XCTUnwrap(live.first?.record), "late-attachment")
            late["attachment"] = "a peer changed the attachment" as CKRecordValue
            try realm.write {
                note.text = "working draft at deletion"
                note.isDeleted = true
                try note.refreshChangeMetadataThrowing(explicitlyModified: true)
            }
            try await adapter.didFinishImport()
            if stageFirst {
                _ = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
            }
            let (reopened, target) = try await restart(adapter)
            _ = try await deliver([late], to: reopened)
            _ = try await deliver([late], to: reopened)
            let saved = try await drain(reopened, realm: target)
            XCTAssertEqual(saved.map(\.recordID), [late.recordID])
            XCTAssertTrue(target.objects(W1VersionedNote.self).where { !$0.isDeleted }.isEmpty)
        }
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
        for editedText in [nil, "", "my offline edit"] {
            let (adapter, realm, note, original) = try await versionedNoteFixture()
            try realm.write {
                if let editedText { note.text = editedText }
                note.attachment = "local context"
                try note.refreshChangeMetadataThrowing(explicitlyModified: true)
            }
            let deletion = try tagged(original, "delete-tag")
            deletion["isDeleted"] = true as CKRecordValue
            deletion["text"] = "" as CKRecordValue
            deletion["attachment"] = nil
            deletion["privateURL"] = nil
            deletion["isDone"] = nil
            _ = try await deliver([deletion], to: adapter)
            _ = try await deliver([deletion], to: adapter)
            XCTAssertTrue(note.isDeleted)
            XCTAssertEqual(note.text, "")
            let copies = realm.objects(W1VersionedNote.self).where { !$0.isDeleted }
            if let editedText, !editedText.isEmpty {
                XCTAssertEqual(copies.count, 1)
                XCTAssertEqual(copies.first?.text, editedText)
                XCTAssertEqual(copies.first?.attachment, "local context")
            } else {
                XCTAssertTrue(copies.isEmpty)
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
#if DEBUG
        let tracking = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        let generation = try XCTUnwrap(deletion.first?.generation)
        adapter._testAfterDeletionCandidateSelection = {
            adapter.cancelSynchronization()
            try adapter.prepareForFencedMigrationAfterCancellation()
        }
        defer { adapter._testAfterDeletionCandidateSelection = nil }
        do {
            _ = try await adapter.preparedRecordDeletions(limit: 50, restrictedToEntityType: nil)
            XCTFail("Cancelled preparation cannot repair tracking under a replacement owner")
        } catch is CancellationError {}
        adapter._testAfterDeletionCandidateSelection = nil
        XCTAssertEqual(tracking.objects(SyncedEntity.self).first?.pendingGeneration, generation)
        XCTAssertEqual(tracking.objects(SyncedEntity.self).first?.entityState, .deletedLocally)
#endif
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

    @BigSyncBackgroundActor
    func testOfflineDeleteSucceedsWhenUnboundWithExistingSubmissionAndPreservesArchive() async throws {
        let (adapter, realm, note, original) = try await versionedNoteFixture()
        try realm.write {
            note.text = "staged before sign-out"
            try note.refreshChangeMetadataThrowing(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let live = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
        XCTAssertEqual(live.count, 1)
        let name = original.recordID.recordName
        let priorSubmissionID = try XCTUnwrap(
            realm.objects(BigSyncRecordSubmission.self).where { $0.recordName == name }.first?.candidateIdentity
        )

        BigSyncMutationPolicy(excludedClassNames: []).install(
            configurations: [realm.configuration],
            mutationJournalIdentityProvider: {
                .init(installationIdentifier: "w1-local", replicaBindingGenerationIdentifier: nil)
            }
        )

        try realm.write {
            note.text = "deleted while signed out"
            try note.deleteVersionedNote()
        }
        XCTAssertTrue(note.isDeleted)
        XCTAssertEqual(note.text, "")
        XCTAssertNil(note.attachment)
        XCTAssertNil(note.privateURL)
        XCTAssertNil(note.isDone)
        let pending = try XCTUnwrap(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name))
        XCTAssertNil(pending.replicaBindingGenerationIdentifier)
        let receipt = try XCTUnwrap(realm.objects(BigSyncRecordConflict.self).where {
            $0.recordName == name && $0.reason == "note-pending-deletion"
        }.first)
        XCTAssertEqual(receipt.generation, pending.generation)
        XCTAssertEqual(receipt.localPayload.count, 32)
        XCTAssertTrue(receipt.incomingPayload.isEmpty)
        XCTAssertEqual(
            realm.objects(BigSyncRecordSubmission.self).where { $0.recordName == name }.first?.candidateIdentity,
            priorSubmissionID,
            "Unbound offline deletion must leave unverified submission archives for the next authorized pass"
        )
    }

    @BigSyncBackgroundActor
    func testOfflineDeleteFailsClosedOnBoundMidTransactionBindingRotation() async throws {
        let (adapter, realm, note, original) = try await versionedNoteFixture()
        try realm.write {
            note.text = "staged while bound"
            try note.refreshChangeMetadataThrowing(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let live = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
        XCTAssertEqual(live.count, 1)
        let name = original.recordID.recordName
        let priorGeneration = try XCTUnwrap(
            realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)?.generation
        )
        let priorSubmissionID = try XCTUnwrap(
            realm.objects(BigSyncRecordSubmission.self).where { $0.recordName == name }.first?.candidateIdentity
        )

        final class RotatingIdentityBox: @unchecked Sendable {
            private let lock = NSLock()
            private var calls = 0
            func next() -> BigSyncMutationJournalIdentity {
                lock.withLock {
                    calls += 1
                    return .init(
                        installationIdentifier: "w1-local",
                        replicaBindingGenerationIdentifier: calls == 1 ? "w1-binding" : "rotated-binding"
                    )
                }
            }
        }
        let box = RotatingIdentityBox()
        BigSyncMutationPolicy(excludedClassNames: []).install(
            configurations: [realm.configuration],
            mutationJournalIdentityProvider: { box.next() }
        )

        do {
            try realm.write { try note.deleteVersionedNote() }
            XCTFail("Expected mid-transaction binding rotation to fail closed with CancellationError")
        } catch is CancellationError { }

        XCTAssertFalse(note.isDeleted)
        XCTAssertEqual(note.text, "staged while bound")
        XCTAssertEqual(
            realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)?.generation,
            priorGeneration
        )
        XCTAssertEqual(
            realm.objects(BigSyncRecordSubmission.self).where { $0.recordName == name }.first?.candidateIdentity,
            priorSubmissionID
        )
        XCTAssertTrue(realm.objects(BigSyncRecordConflict.self).isEmpty)
    }
}
