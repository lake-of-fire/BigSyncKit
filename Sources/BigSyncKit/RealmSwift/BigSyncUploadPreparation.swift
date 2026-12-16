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

extension RealmSwiftAdapter {
    /// Group adjacent uploads for the same target. Non-contract rows pass
    /// through without opening a write or carrying Realm values into a task.
    @BigSyncBackgroundActor
    func stageUploadWindow(
        _ window: [PreparedRecordUpload],
        validateOwner: @BigSyncBackgroundActor @Sendable () throws -> Void
    ) async throws -> [PreparedRecordUpload] {
        var output = [PreparedRecordUpload]()
        var start = 0
        while start < window.count {
            try validateOwner()
            let item = window[start]
            guard let proof = item.comparisonBase, !proof.schemaSignature.isEmpty else {
                output.append(item)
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
                                                          in: realm, validateOwner: validateOwner)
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

    /// Skip capacity misses that precede any candidate mutation. If a note
    /// was scrubbed or a submission retired, roll back the entire write
    /// before trying smaller groups. Never commit half a candidate.
    @BigSyncBackgroundActor
    private func stageContractGroup(
        _ items: ArraySlice<PreparedRecordUpload>, context: BigSyncRecordRebaseContext,
        in realm: Realm, validateOwner: @BigSyncBackgroundActor @Sendable () throws -> Void
    ) async throws -> [PreparedRecordUpload] {
        try validateOwner()
        do {
            let staged = try await writeTargetRealmPreservingEvidenceCache(realm) {
                try validateOwner()
                guard recordRebaseContext == context else { throw CancellationError() }
                var budget = BigSyncEvidenceBudget(context: context)
#if DEBUG
                if let limit = _testEvidenceByteLimit {
                    budget = BigSyncEvidenceBudget(context: context, limit: limit)
                }
#endif
                var result = [PreparedRecordUpload]()
                for item in items {
                    try validateOwner()
                    if let staged = try stageContractUpload(item, in: realm, budget: &budget,
                                                            validateOwner: validateOwner) {
                        result.append(staged)
                    }
                    try validateOwner()
                }
                try context.validate(in: realm)
                try validateOwner()
                guard !result.isEmpty else { throw UploadWindowRollback.noCandidateFits }
                return result
            }
            try validateOwner()
            return staged
        } catch UploadWindowRollback.noCandidateFits {
            try validateOwner()
            throw BigSyncRecordContractError.evidenceCapacityExceeded
        } catch BigSyncRecordContractError.evidenceCapacityExceeded {
            try validateOwner()
            guard items.count > 1 else { throw BigSyncRecordContractError.evidenceCapacityExceeded }
            let split = items.startIndex + items.count / 2
            // Return a smaller nonempty batch promptly. If the first record
            // cannot fit even alone, allow later records to make progress.
            do {
                return try await stageContractGroup(items[..<split], context: context,
                                                    in: realm, validateOwner: validateOwner)
            } catch BigSyncRecordContractError.evidenceCapacityExceeded {
                return try await stageContractGroup(items[split...], context: context,
                                                    in: realm, validateOwner: validateOwner)
            }
        }
    }

    @BigSyncBackgroundActor
    private func stageContractUpload(
        _ item: PreparedRecordUpload, in realm: Realm, budget: inout BigSyncEvidenceBudget,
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
        // Upgraded clients can still have a queued deletion with its old
        // text or context. Scrub it atomically with staging the marker.
        let deletingNote = (object as? SoftDeletable)?.isDeleted == true
            && BigSyncRecordLifecycle.usesVersionedNoteDeletion(type)
        let deletedText = deletingNote && (object["text"] as? String)?.isEmpty == false
            ? try BigSyncRecordFingerprint.fields(of: object)["text"] : nil
        if deletingNote { BigSyncRecordLifecycle.scrubDeletedNote(object) }
        guard try BigSyncRecordFingerprint.fields(of: object) == proof.fields else {
            throw RealmSwiftInboundTargetChangedError(recordName: name)
        }
        let rawBase = realm.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name)
        let base = rawBase.flatMap {
            ($0.namespace == proof.context.namespace || ($0.isComparisonInvalidated && $0.namespace.isEmpty))
                ? $0 : nil
        }
        guard base?.revision == proof.revision else {
            throw RealmSwiftInboundTargetChangedError(recordName: name)
        }
        let compiledContract = try BigSyncCompiledRecordContract.compile(object)
        var supersededNoteDigest: String?
        if deletingNote {
            supersededNoteDigest = try store.admitPendingDeletion(record: record, generation: generation,
                contract: compiledContract, revision: base?.revision)
        }
        if deletingNote, let base, !base.isComparisonInvalidated,
           compiledContract?.acceptsBaselineSignature(base.schemaSignature) == true,
           base.fields["isDeleted"] != proof.fields["isDeleted"], let text = base.fields["text"] {
            try store.rememberDeletedNoteText(text, record: record)
        }
        if let deletedText {
            try store.rememberDeletedNoteText(deletedText, record: record)
        }
        let previous = store.submission(recordName: name)
        if let submitted = previous {
            let signatureMatches = compiledContract?.acceptsBaselineSignature(submitted.schemaSignature)
                ?? (submitted.schemaSignature == proof.schemaSignature)
            // A prior live save may have reached the server. Retain just
            // enough evidence to recognize it if its reply was lost.
            let submittedFields = Dictionary(uniqueKeysWithValues: submitted.fields.map { ($0.key, $0.value) })
            let supersededLiveNote = deletingNote && submittedFields["isDeleted"] != proof.fields["isDeleted"]
            if supersededLiveNote, signatureMatches, submitted.comparisonRevision == base?.revision {
                _ = try validatedSubmissionRecord(submitted, recordID: record.recordID,
                    type: type, context: proof.context)
                supersededNoteDigest = BigSyncRecordPayload.noteDigest(submittedFields)
                if let text = submittedFields["text"] {
                    try store.rememberDeletedNoteText(text, record: record)
                }
            }
            let outdatedMarker = deletingNote && !supersededLiveNote && submittedFields != proof.fields
            if outdatedMarker, signatureMatches, submitted.comparisonRevision == base?.revision,
               submitted.payload.count <= BigSyncRecordEvidenceLimits.maximumRecordBytes,
               supersededNoteDigest == nil {
                // Replacing a prior marker must retain evidence of a
                // superseded save whose successful reply may still arrive.
                supersededNoteDigest = try? PropertyListDecoder()
                    .decode(BigSyncRecordPayload.self, from: submitted.payload).supersededNoteDigest
            }
            if !supersededLiveNote, !outdatedMarker, signatureMatches,
               submitted.comparisonRevision == base?.revision {
                let candidate = try validatedSubmissionRecord(submitted, recordID: record.recordID,
                    type: type, context: proof.context, materializeAssets: true)
                return .init(record: candidate, generation: submitted.generation,
                    comparisonBase: .init(context: proof.context, revision: submitted.comparisonRevision,
                                          fields: submittedFields, schemaSignature: submitted.schemaSignature,
                                          submissionIdentity: submitted.candidateIdentity),
                    requiresAcceptanceCheck: true)
            }
            // Retire superseded submissions cleanly across contract schema
            // upgrades, namespace rotations, and invalidated baselines.
            budget.retire(submitted, in: realm)
        }
        let identity: String
        do {
            identity = try store.stage(record: record, generation: generation, proof: proof,
                                       supersededNoteDigest: supersededNoteDigest, budget: &budget)
        } catch BigSyncRecordContractError.evidenceCapacityExceeded where !deletingNote && previous == nil {
            // No target changes for this item. Continue in the same write
            // so a full archive is scanned once for the entire window.
            return nil
        }
        return .init(record: record, generation: generation, comparisonBase:
            .init(context: proof.context, revision: proof.revision, fields: proof.fields,
                  schemaSignature: proof.schemaSignature, submissionIdentity: identity))
    }
}
