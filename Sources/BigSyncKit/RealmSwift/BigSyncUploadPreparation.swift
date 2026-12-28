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

/// Valid only inside the synchronous write that inspected the model and its
/// evidence. Admit the ordered group after all model and identity callouts.
private struct DeferredSubmission {
    struct NoteDeletion {
        let properties: [Property]
        let clearedContext: Set<String>
        let pending: BigSyncRecordEvidenceStore.PendingDeletion?
        let supersededNoteDigest: String?
        let submittedText: Data?
        let contract: BigSyncCompiledRecordContract?
    }

    let item: PreparedRecordUpload
    let slotID: String
    let previous: (row: BigSyncRecordSubmission, identity: String)?
    let replay: PreparedRecordUpload?
    let deletion: NoteDeletion?
    let object: Object
    let pending: BigSyncPendingMutation
    let base: BigSyncRecordBaseline?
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
        guard !pending.isInvalidated, pending.generation == generation,
              !object.isInvalidated, base?.isInvalidated != true,
              store.comparisonBase(for: name)?.revision == proof.revision,
              !store.isBlocked(recordName: name) else {
            throw RealmSwiftInboundTargetChangedError(recordName: name)
        }
        let staged: PreparedRecordUpload
        if let replay {
            staged = replay
        } else {
            let identity: String
            do {
                identity = try store.stage(record: item.record, generation: generation, proof: proof,
                    supersededNoteDigest: deletion?.supersededNoteDigest, slot: (slotID, previous?.row), budget: &budget)
            } catch BigSyncRecordContractError.evidenceCapacityExceeded {
                return nil
            }
            staged = .init(record: item.record, generation: generation, comparisonBase:
                .init(context: proof.context, revision: proof.revision, fields: proof.fields,
                      schemaSignature: proof.schemaSignature, submissionIdentity: identity))
        }

        if let deletion {
            // An upgraded client may still have private text on the marker.
            // Scrub on admission only, including replay. Any failure rolls back
            // the submission and receipt changes together.
            guard (object["isDeleted"] as? Bool) == true else {
                throw RealmSwiftInboundTargetChangedError(recordName: name)
            }
            let deletedText = (object["text"] as? String).flatMap { text -> Data? in
                text.isEmpty || !deletion.properties.contains(where: { $0.name == "text" })
                    ? nil : BigSyncRecordFingerprint.textDigest(text)
            }
            if BigSyncRecordLifecycle.scrubDeletedNote(object, clearing: deletion.clearedContext) {
                // Legacy markers may still need an actual setter. KVO can
                // synchronously change evidence before the next admission.
                budget.invalidateTotal()
            }
            guard !object.isInvalidated, base?.isInvalidated != true,
                  try BigSyncRecordFingerprint.fields(of: object, properties: deletion.properties) == proof.fields else {
                throw RealmSwiftInboundTargetChangedError(recordName: name)
            }
            let baselineText: Data?
            if let base, !base.isComparisonInvalidated,
               deletion.contract?.acceptsBaselineSignature(base.schemaSignature) == true,
               base.fields["isDeleted"] != proof.fields["isDeleted"] {
                baselineText = base.fields["text"]
            } else {
                baselineText = nil
            }
            let textDigests = [baselineText, deletedText,
                               deletion.submittedText == deletedText ? nil : deletion.submittedText].compactMap { $0 }
            try store.commitNoteDeletionReceipts(deletion.pending, textDigests: textDigests,
                                                 record: item.record, generation: generation)
            guard !pending.isInvalidated, pending.generation == generation else {
                throw RealmSwiftInboundTargetChangedError(recordName: name)
            }
        }
        return staged
    }
}

extension RealmSwiftAdapter {
    /// Group contract uploads for the same target. Non-contract rows pass
    /// through without opening a write or carrying Realm values into a task.
    @BigSyncBackgroundActor
    func stageUploadWindow(
        _ window: [PreparedRecordUpload], rejections: BigSyncEvidenceBudget.SubmissionRejections,
        existingSlotsOnly: Bool, assetWindow: PersistentAssetManager.PreparationWindow? = nil,
        validateOwner: @BigSyncBackgroundActor @Sendable () throws -> Void
    ) async throws -> [PreparedRecordUpload] {
        // Plain rows do not touch evidence and need not split a writer.
        // Preserve both contract admission order and outgoing record order.
        var slots = Array<PreparedRecordUpload?>(repeating: nil, count: window.count)
        var start = 0
        while start < window.count {
            try validateOwner()
            let item = window[start]
            guard let proof = item.comparisonBase, !proof.schemaSignature.isEmpty else {
                if !existingSlotsOnly { slots[start] = item }
                start += 1
                continue
            }
            guard let targets = realmProvider?.targetReaderRealmPerSchemaName,
                  let realm = targets[item.record.recordType] else {
                throw BigSyncRecordRebaseError.inconsistentReceipt(item.record.recordID.recordName)
            }
            var group = [PreparedRecordUpload]()
            var indices = [CKRecord.ID: Int]()
            while start < window.count {
                let candidate = window[start]
                if let next = candidate.comparisonBase, !next.schemaSignature.isEmpty {
                    guard next.context == proof.context, targets[candidate.record.recordType] == realm else { break }
                    guard indices.updateValue(start, forKey: candidate.record.recordID) == nil else {
                        throw BigSyncRecordRebaseError.inconsistentReceipt(candidate.record.recordID.recordName)
                    }
                    group.append(candidate)
                } else if !existingSlotsOnly {
                    slots[start] = candidate
                }
                start += 1
            }
            do {
                let staged = try await stageContractGroup(group[...], context: proof.context,
                                                          in: realm, rejections: rejections,
                                                          existingSlotsOnly: existingSlotsOnly,
                                                          assetWindow: assetWindow, validateOwner: validateOwner)
                for upload in staged {
                    guard let index = indices[upload.record.recordID] else {
                        throw BigSyncRecordRebaseError.inconsistentReceipt(upload.record.recordID.recordName)
                    }
                    slots[index] = upload
                }
            } catch BigSyncRecordContractError.evidenceCapacityExceeded {
                // Other target groups and any replayable submissions can
                // still drain. An empty result must never imply success.
            }
            try validateOwner()
        }
        let output = slots.compactMap { $0 }
        if !window.isEmpty && output.isEmpty { throw BigSyncRecordContractError.evidenceCapacityExceeded }
        return output
    }

    /// Capacity is reserved before replacing submissions or consuming note
    /// receipts. Every sibling can share one write and one archive scan.
    @BigSyncBackgroundActor
    private func stageContractGroup(
        _ items: ArraySlice<PreparedRecordUpload>, context: BigSyncRecordRebaseContext,
        in realm: Realm, rejections: BigSyncEvidenceBudget.SubmissionRejections,
        existingSlotsOnly: Bool, assetWindow: PersistentAssetManager.PreparationWindow?,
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
                var deferred = [DeferredSubmission]()
                for item in items {
                    try validateOwner()
                    if let row = try prepareContractUpload(item, context: context, in: realm,
                                                          existingSlotsOnly: existingSlotsOnly,
                                                          assetWindow: assetWindow, validateOwner: validateOwner) {
                        deferred.append(row)
                    }
                    try validateOwner()
                }
                try context.validate(in: realm)
                try validateOwner()
                // The live archive may have changed in the callbacks above.
                // Start the budget scan only after all such callouts return.
                var result = [PreparedRecordUpload]()
                for row in deferred {
                    // Even at capacity a later replacement may free space.
                    if row.previous == nil, let used = budget.used,
                       budget.limit - used < BigSyncRecordPayload.minimumEncodedBytes {
                        let entityType = row.item.record.recordType
                        if budget.rejections?.spaceConstrainedTypes.contains(entityType) != true,
                           let encoded = try? BigSyncRecordPayload.encode(
                               row.item.record, supersededNoteDigest: row.deletion?.supersededNoteDigest
                           ),
                           encoded.count <= budget.limit {
                            budget.rejections?.spaceConstrainedTypes.insert(entityType)
                        }
                        continue
                    }
                    if let staged = try row.stage(in: realm, budget: &budget) { result.append(staged) }
                }
                try validateOwner()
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
    private func prepareContractUpload(
        _ item: PreparedRecordUpload, context: BigSyncRecordRebaseContext, in realm: Realm,
        existingSlotsOnly: Bool, assetWindow: PersistentAssetManager.PreparationWindow?,
        validateOwner: @BigSyncBackgroundActor @Sendable () throws -> Void
    ) throws -> DeferredSubmission? {
        let record = item.record
        guard let proof = item.comparisonBase, let generation = item.generation,
              proof.context == context,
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
        var previousIdentity: String?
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
        if let submitted = replayable {
            let supersededLiveNote = deletingNote && submitted.fields["isDeleted"] != proof.fields["isDeleted"]
            let outdatedMarker = deletingNote && !supersededLiveNote
                && (submitted.fields.count != proof.fields.count
                    || proof.fields.contains { submitted.fields[$0.key] != $0.value })
            if outdatedMarker {
                // Preserve a superseded save whose reply may still arrive.
                let payload = submitted.payload
                if supersededNoteDigest == nil {
                    if payload.count <= BigSyncRecordEvidenceLimits.maximumRecordBytes {
                        supersededNoteDigest = try? PropertyListDecoder()
                            .decode(BigSyncRecordPayload.self, from: payload).supersededNoteDigest
                    }
                }
                previousIdentity = try submitted.identity(payload: payload, fields: submitted.checkedFieldDigests())
            } else {
                // A prior live save may have reached the server. Validate it
                // without recreating assets when only its digests are needed.
                let candidate: (record: CKRecord, fields: [String: Data], payload: Data)
                do {
                    candidate = try validatedSubmission(submitted, recordID: record.recordID, type: type,
                        context: proof.context, materializeAssets: !supersededLiveNote, assetWindow: assetWindow)
                } catch BigSyncRecordContractError.evidenceCapacityExceeded {
                    return nil
                }
                guard !object.isInvalidated, !pending.isInvalidated, pending.generation == generation,
                      base?.isInvalidated != true, !submitted.isInvalidated else {
                    throw RealmSwiftInboundTargetChangedError(recordName: name)
                }
                let identity = submitted.identity(payload: candidate.payload, fields: candidate.fields)
                previousIdentity = identity
                if supersededLiveNote {
                    supersededNoteDigest = BigSyncRecordPayload.noteDigest(candidate.fields)
                    submittedText = candidate.fields["text"]
                } else {
                    replay = .init(record: candidate.record, generation: submitted.generation,
                        comparisonBase: .init(context: proof.context, revision: submitted.comparisonRevision,
                                              fields: candidate.fields, schemaSignature: submitted.schemaSignature,
                                              submissionIdentity: identity),
                        requiresAcceptanceCheck: true)
                }
            }
        }

        let previous = try slot.previous.map { ($0, try previousIdentity ?? $0.checkedCandidateIdentity()) }
        let noteDeletion: DeferredSubmission.NoteDeletion?
        if deletingNote {
            let properties = BigSyncRecordFingerprint.properties(of: object)
            noteDeletion = .init(properties: properties,
                clearedContext: BigSyncRecordLifecycle.noteContextToClear(properties: properties),
                pending: deletion, supersededNoteDigest: supersededNoteDigest,
                submittedText: submittedText, contract: compiledContract)
        } else {
            noteDeletion = nil
        }
        return .init(item: item, slotID: slot.id, previous: previous, replay: replay, deletion: noteDeletion,
                     object: object, pending: pending, base: base, generation: generation, proof: proof)
    }
}
