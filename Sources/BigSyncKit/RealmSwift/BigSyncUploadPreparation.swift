import Foundation
import CloudKit
import RealmSwift

/// A window bounds actor occupancy, the lifetime of a frozen read, and
/// serialization work before the next ownership check. Keep input order.
enum BigSyncUploadWindow {
    static let size = 64
}

private enum UploadWindowRollback: Error {
    case noCandidateFits
}

/// No Realm values cross an await. Collect non-deletion saves until model and
/// identity callouts have returned, then admit consecutive rows together.
private struct DeferredSubmission {
    let item: PreparedRecordUpload
    let slotID: String
    let previous: (row: BigSyncRecordSubmission, identity: String)?
    let generation: String
    let proof: BigSyncPreparedRecordBase

    func stage(in realm: Realm, budget: inout BigSyncEvidenceBudget) throws -> PreparedRecordUpload? {
        let name = item.record.recordID.recordName
        let store = BigSyncRecordEvidenceStore(context: proof.context, realm: realm)
        // A later model callback may have retired, recreated, or changed
        // this submission. Only replace the exact row we inspected.
        if let previous {
            guard !previous.row.isInvalidated, try previous.row.checkedCandidateIdentity() == previous.identity else {
                throw RealmSwiftInboundTargetChangedError(recordName: name)
            }
        } else if realm.object(ofType: BigSyncRecordSubmission.self, forPrimaryKey: slotID) != nil {
            throw RealmSwiftInboundTargetChangedError(recordName: name)
        }
        guard realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)?.generation == generation,
              !store.isBlocked(recordName: name) else {
            throw RealmSwiftInboundTargetChangedError(recordName: name)
        }
        do {
            let identity = try store.stage(record: item.record, generation: generation, proof: proof,
                supersededNoteDigest: nil, slot: (slotID, previous?.row), budget: &budget)
            return .init(record: item.record, generation: generation, comparisonBase:
                .init(context: proof.context, revision: proof.revision, fields: proof.fields,
                      schemaSignature: proof.schemaSignature, submissionIdentity: identity))
        } catch BigSyncRecordContractError.evidenceCapacityExceeded {
            return nil
        }
    }
}

extension RealmSwiftAdapter {
    /// Group adjacent uploads for the same target. Non-contract rows pass
    /// through without opening a write or carrying Realm values into a task.
    @BigSyncBackgroundActor
    func stageUploadWindow(
        _ window: [PreparedRecordUpload], rejections: BigSyncEvidenceBudget.SubmissionRejections,
        existingSlotsOnly: Bool,
        validateOwner: @BigSyncBackgroundActor @Sendable () throws -> Void
    ) async throws -> [PreparedRecordUpload] {
        var output = [PreparedRecordUpload]()
        var start = 0
        while start < window.count {
            try validateOwner()
            let item = window[start]
            guard let proof = item.comparisonBase, !proof.schemaSignature.isEmpty else {
                if !existingSlotsOnly { output.append(item) }
                start += 1
                continue
            }
            guard let targets = realmProvider?.targetReaderRealmPerSchemaName,
                  let realm = targets[item.record.recordType] else {
                throw BigSyncRecordRebaseError.inconsistentReceipt(item.record.recordID.recordName)
            }
            var end = start + 1
            while end < window.count,
                  let next = window[end].comparisonBase, !next.schemaSignature.isEmpty,
                  next.context == proof.context, targets[window[end].record.recordType] == realm {
                end += 1
            }
            do {
                let staged = try await stageContractGroup(window[start..<end], context: proof.context,
                                                          in: realm, rejections: rejections,
                                                          existingSlotsOnly: existingSlotsOnly, validateOwner: validateOwner)
                output.append(contentsOf: staged)
            } catch BigSyncRecordContractError.evidenceCapacityExceeded {
                // Other target groups and any replayable submissions can
                // still drain. An empty result must never imply success.
            }
            try validateOwner()
            start = end
        }
        if !window.isEmpty && output.isEmpty { throw BigSyncRecordContractError.evidenceCapacityExceeded }
        return output
    }

    /// Capacity is reserved before replacing submissions or consuming note
    /// receipts. Every sibling can share one write and one archive scan.
    @BigSyncBackgroundActor
    private func stageContractGroup(
        _ items: ArraySlice<PreparedRecordUpload>, context: BigSyncRecordRebaseContext,
        in realm: Realm, rejections: BigSyncEvidenceBudget.SubmissionRejections,
        existingSlotsOnly: Bool,
        validateOwner: @BigSyncBackgroundActor @Sendable () throws -> Void
    ) async throws -> [PreparedRecordUpload] {
        try validateOwner()
        do {
            let staged = try await writeTargetRealmPreservingEvidenceCache(realm) {
#if DEBUG
                _testUploadStagingWrites += 1
#endif
                try validateOwner()
                guard recordRebaseContext == context else { throw CancellationError() }
                var budget = BigSyncEvidenceBudget(context: context)
#if DEBUG
                if let limit = _testEvidenceByteLimit {
                    budget = BigSyncEvidenceBudget(context: context, limit: limit)
                }
#endif
                budget.rejections = rejections
                var result = [PreparedRecordUpload]()
                var deferred = [DeferredSubmission]()
                func flushDeferred(_ budget: inout BigSyncEvidenceBudget) throws {
                    guard !deferred.isEmpty else { return }
                    budget.invalidateTotal()
                    for row in deferred {
                        // Even at capacity a later replacement may free space.
                        if row.previous == nil, let used = budget.used,
                           budget.limit - used < BigSyncRecordPayload.minimumEncodedBytes { continue }
                        if let staged = try row.stage(in: realm, budget: &budget) { result.append(staged) }
                    }
                    deferred.removeAll(keepingCapacity: true)
                }
                for item in items {
                    try validateOwner()
                    if let staged = try stageContractUpload(item, in: realm, budget: &budget, existingSlotsOnly: existingSlotsOnly,
                                                            enqueue: { deferred.append($0) }, flush: flushDeferred,
                                                            validateOwner: validateOwner) {
                        result.append(staged)
                    }
                    try validateOwner()
                }
                try context.validate(in: realm)
                try validateOwner()
                try flushDeferred(&budget)
                try validateOwner()
                // A later model or journal callback can advance the accepted
                // baseline without changing the pending local generation.
                let store = BigSyncRecordEvidenceStore(context: context, realm: realm)
                for upload in result {
                    let name = upload.record.recordID.recordName
                    guard store.comparisonBase(for: name)?.revision == upload.comparisonBase?.revision else {
                        throw RealmSwiftInboundTargetChangedError(recordName: name)
                    }
                }
                guard !result.isEmpty else {
                    // No staged row or receipt can survive this rollback.
                    rejections.remember(budget, in: realm)
                    throw UploadWindowRollback.noCandidateFits
                }
                return result
            }
            try validateOwner()
            return staged
        } catch UploadWindowRollback.noCandidateFits {
            try validateOwner()
            throw BigSyncRecordContractError.evidenceCapacityExceeded
        }
    }

    @BigSyncBackgroundActor
    private func stageContractUpload(
        _ item: PreparedRecordUpload, in realm: Realm, budget: inout BigSyncEvidenceBudget,
        existingSlotsOnly: Bool,
        enqueue: (DeferredSubmission) -> Void, flush: (inout BigSyncEvidenceBudget) throws -> Void,
        validateOwner: @BigSyncBackgroundActor @Sendable () throws -> Void
    ) throws -> PreparedRecordUpload? {
        let record = item.record
        guard let proof = item.comparisonBase, let generation = item.generation,
              proof.context == budget.context,
              let type = realmObjectClass(name: record.recordType),
              let objectID = getObjectIdentifier(recordName: record.recordID.recordName,
                                                 entityType: record.recordType) else {
            throw BigSyncRecordRebaseError.inconsistentReceipt(record.recordID.recordName)
        }
        try requireRecordEvidenceSchema(in: realm, entityType: record.recordType)
        try proof.context.validate(in: realm)
#if DEBUG
        try _testAfterUploadPreparationIdentityValidation?()
#endif
        try validateOwner()
        let name = record.recordID.recordName
        let store = BigSyncRecordEvidenceStore(context: proof.context, realm: realm)
        guard !store.isBlocked(recordName: name),
              let pending = realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name),
              pending.entityType == record.recordType,
              pendingMutationIsEligibleForActiveTransport(pending),
              pending.generation == generation,
              let object = realm.object(ofType: type, forPrimaryKey: objectID),
              !BigSyncRecordLifecycle.isPhysicalDeletion(object) else {
            throw RealmSwiftInboundTargetChangedError(recordName: name)
        }
        let deletingNote = (object as? SoftDeletable)?.isDeleted == true
            && BigSyncRecordLifecycle.usesVersionedNoteDeletion(type)
        if !deletingNote, try BigSyncRecordFingerprint.fields(of: object) != proof.fields {
            throw RealmSwiftInboundTargetChangedError(recordName: name)
        }
        let base = store.comparisonBase(for: name)
        guard !object.isInvalidated, base?.revision == proof.revision else {
            throw RealmSwiftInboundTargetChangedError(recordName: name)
        }
        let compiledContract = try BigSyncCompiledRecordContract.compile(object)
        guard !object.isInvalidated, !pending.isInvalidated, base?.isInvalidated != true,
              store.comparisonBase(for: name)?.revision == proof.revision else {
            throw RealmSwiftInboundTargetChangedError(recordName: name)
        }
        let deletion: BigSyncRecordEvidenceStore.PendingDeletion?
        do {
            deletion = deletingNote ? try store.pendingDeletion(record: record, generation: generation,
                contract: compiledContract, revision: proof.revision) : nil
        } catch BigSyncRecordContractError.evidenceCapacityExceeded {
            return nil
        }
        var supersededNoteDigest = deletion?.supersededNoteDigest
        var submittedText: Data?
        var replay: PreparedRecordUpload?
        let slot = try store.submissionSlot(recordName: name)
        try validateOwner()
        guard slot.previous?.isInvalidated != true, !pending.isInvalidated, pending.generation == generation,
              !object.isInvalidated, base?.isInvalidated != true else {
            throw RealmSwiftInboundTargetChangedError(recordName: name)
        }
        // The frozen fallback is only a hint. Recheck the slot inside
        // the writer before allowing a replay or a replacement, including
        // a scrubbed marker that revokes an interrupted live note.
        if existingSlotsOnly && slot.previous == nil { return nil }
        let replayable = slot.previous.flatMap { submitted -> BigSyncRecordSubmission? in
            guard submitted.comparisonRevision == proof.revision,
                  compiledContract?.acceptsBaselineSignature(submitted.schemaSignature)
                    ?? (submitted.schemaSignature == proof.schemaSignature) else { return nil }
            return submitted
        }
        if !deletingNote && replayable == nil {
            let previous = try slot.previous.map { ($0, try $0.checkedCandidateIdentity()) }
            enqueue(.init(item: item, slotID: slot.id, previous: previous,
                          generation: generation, proof: proof))
            return nil
        }
        try flush(&budget)
        if let submitted = replayable {
            let supersededLiveNote = deletingNote && submitted.fields["isDeleted"] != proof.fields["isDeleted"]
            let outdatedMarker = deletingNote && !supersededLiveNote
                && (submitted.fields.count != proof.fields.count
                    || proof.fields.contains { submitted.fields[$0.key] != $0.value })
            if outdatedMarker {
                // Preserve a superseded save whose reply may still arrive.
                if supersededNoteDigest == nil {
                    let payload = submitted.payload
                    if payload.count <= BigSyncRecordEvidenceLimits.maximumRecordBytes {
                        supersededNoteDigest = try? PropertyListDecoder()
                            .decode(BigSyncRecordPayload.self, from: payload).supersededNoteDigest
                    }
                }
            } else {
                // A prior live save may have reached the server. Validate it
                // without recreating assets when only its digests are needed.
                let candidate: (record: CKRecord, fields: [String: Data], payload: Data)
                do {
                    candidate = try validatedSubmission(submitted, recordID: record.recordID, type: type,
                        context: proof.context, materializeAssets: !supersededLiveNote)
                } catch BigSyncRecordContractError.evidenceCapacityExceeded {
                    return nil
                }
                guard !object.isInvalidated, !pending.isInvalidated, pending.generation == generation,
                      base?.isInvalidated != true, !submitted.isInvalidated else {
                    throw RealmSwiftInboundTargetChangedError(recordName: name)
                }
                if supersededLiveNote {
                    supersededNoteDigest = BigSyncRecordPayload.noteDigest(candidate.fields)
                    submittedText = candidate.fields["text"]
                } else {
                    let identity = submitted.identity(payload: candidate.payload, fields: candidate.fields)
                    replay = .init(record: candidate.record, generation: submitted.generation,
                        comparisonBase: .init(context: proof.context, revision: submitted.comparisonRevision,
                                              fields: candidate.fields, schemaSignature: submitted.schemaSignature,
                                              submissionIdentity: identity),
                        requiresAcceptanceCheck: true)
                }
            }
        }

        let staged: PreparedRecordUpload
        if let replay {
            staged = replay
        } else {
            budget.invalidateTotal()
            let identity: String
            do {
                identity = try store.stage(record: record, generation: generation, proof: proof,
                    supersededNoteDigest: supersededNoteDigest, slot: slot, budget: &budget)
            } catch BigSyncRecordContractError.evidenceCapacityExceeded {
                return nil
            }
            staged = .init(record: record, generation: generation, comparisonBase:
                .init(context: proof.context, revision: proof.revision, fields: proof.fields,
                      schemaSignature: proof.schemaSignature, submissionIdentity: identity))
        }

        // Upgraded clients may still have a marker containing private text.
        // Scrub and validate it atomically with admission, including on replay.
        // Any failure from here must roll back the entire write.
        if deletingNote {
            let deletedText = (object["text"] as? String)?.isEmpty == false
                ? try BigSyncRecordFingerprint.fields(of: object)["text"] : nil
            BigSyncRecordLifecycle.scrubDeletedNote(object)
            guard try BigSyncRecordFingerprint.fields(of: object) == proof.fields else {
                throw RealmSwiftInboundTargetChangedError(recordName: name)
            }
            guard base?.isInvalidated != true else {
                throw RealmSwiftInboundTargetChangedError(recordName: name)
            }
            if let base, !base.isComparisonInvalidated,
               compiledContract?.acceptsBaselineSignature(base.schemaSignature) == true,
               base.fields["isDeleted"] != proof.fields["isDeleted"], let text = base.fields["text"] {
                try store.rememberDeletedNoteText(text, record: record)
            }
            if let deletedText { try store.rememberDeletedNoteText(deletedText, record: record) }
            if let submittedText, submittedText != deletedText {
                try store.rememberDeletedNoteText(submittedText, record: record)
            }
            if let deletion { try store.consume(deletion, record: record) }
            guard !pending.isInvalidated, pending.generation == generation else {
                throw RealmSwiftInboundTargetChangedError(recordName: name)
            }
        }
        return staged
    }
}
