import CloudKit
import Foundation
import RealmSwift
import RealmSwiftGaps

extension BigSyncRecordSubmission {
    /// Use the same archive checks when retiring a draft offline as when
    /// validating it for retry. The caller also verifies its zone and scope.
    func validatedFields(
        of record: CKRecord, type: Object.Type, adapter: RealmSwiftAdapter? = nil
    ) throws -> [String: Data] {
        let name = record.recordID.recordName
        guard !isInvalidated, name == recordName, record.recordType == type.className() else {
            throw BigSyncRecordRebaseError.inconsistentReceipt(name)
        }
        let expected = try checkedFieldDigests()
        let object = try RealmSwiftAdapter.decodeComparisonRecord(record, type: type, adapter: adapter)
        let decoded = try BigSyncRecordFingerprint.fields(of: object)
        guard !isInvalidated, decoded == expected else {
            throw BigSyncRecordRebaseError.inconsistentReceipt(name)
        }
        return decoded
    }
}

/// A queued target/tracking write must still belong to this transport attempt.
/// This is a local fence, not another coordinator or durable work queue.
struct BigSyncRecordEvidenceCut: Sendable {
    let context: BigSyncRecordRebaseContext
    let cancellationGeneration: UInt64
}

// Read-only evidence must not borrow a target or tracking transaction owned
// by another suspended caller. Refresh may itself deliver a callback which
// opens a write, so freeze after refresh unconditionally. Only detached values
// escape this synchronous scope; every later phase samples a new snapshot.
@BigSyncBackgroundActor
private func withCommittedDisappearanceSnapshot<Value>(
    in realm: Realm,
    _ read: (Realm) throws -> Value
) rethrows -> Value {
    if !realm.isFrozen && !realm.isInWriteTransaction {
        realm.refresh()
    }
    return try read(realm.freeze())
}

extension RealmSwiftAdapter {
    /// Check only adapter-owned fields here. Registry and model callbacks run
    /// inside the scope below; invoking them again at the last check could
    /// itself revoke the owner after it had just been validated.
    @BigSyncBackgroundActor
    private func requireDisappearanceOwner(
        _ cut: BigSyncRecordEvidenceCut, provider: RealmProvider?
    ) throws {
        let current = try currentRecordEvidenceCut()
        guard current.context == cut.context,
              current.cancellationGeneration == cut.cancellationGeneration,
              realmProvider === provider else { throw CancellationError() }
    }

    /// Lexical ownership checks cover successful early returns as well as the
    /// ordinary path. The body never suspends. For writes, the final check is
    /// inside the caller's owned transaction, so a throw rolls back this phase
    /// only; an earlier durable target phase is not retroactively rejected.
    @BigSyncBackgroundActor
    private func withDisappearanceAuthority<Value>(
        _ cut: BigSyncRecordEvidenceCut, provider: RealmProvider?, in realm: Realm,
        _ body: () throws -> Value
    ) throws -> Value {
        try requireDisappearanceOwner(cut, provider: provider)
        try validateRecordEvidenceCut(cut, in: realm)
        try requireDisappearanceOwner(cut, provider: provider)
        let value = try body()
        try requireDisappearanceOwner(cut, provider: provider)
        return value
    }

    /// Registry validation can synchronously commit a successor on the live
    /// target without changing this adapter's owner. Refresh first, validate
    /// using a committed view, then freeze again after that callout. An already
    /// frozen input remains pinned; another owner's write is never borrowed.
    @BigSyncBackgroundActor
    private func withCommittedDisappearanceAuthority<Value>(
        _ cut: BigSyncRecordEvidenceCut, provider: RealmProvider?, in realm: Realm,
        _ body: (Realm) throws -> Value
    ) throws -> Value {
        try requireDisappearanceOwner(cut, provider: provider)
        if !realm.isFrozen && !realm.isInWriteTransaction {
            if realm.refresh() {
                invalidateEvidenceInspectionCache(for: realm)
            }
        }
        return try withDisappearanceAuthority(cut, provider: provider, in: realm.freeze()) {
            try body(realm.freeze())
        }
    }

    /// One interpretation for staged retry, receipts and read-only audit. The
    /// persisted archive is authoritative; no initializer supplies missing data.
    func validatedSubmissionRecord(
        _ submitted: BigSyncRecordSubmission, recordID: CKRecord.ID,
        type: Object.Type, context: BigSyncRecordRebaseContext,
        materializeAssets: Bool = false
    ) throws -> CKRecord {
        try validatedSubmission(submitted, recordID: recordID, type: type, context: context,
                                materializeAssets: materializeAssets).record
    }

    /// Return the bytes and digests already read for validation so a replay
    /// can hash its exact candidate without bridging the managed blob again.
    func validatedSubmission(
        _ submitted: BigSyncRecordSubmission, recordID: CKRecord.ID,
        type: Object.Type, context: BigSyncRecordRebaseContext, materializeAssets: Bool,
        assetWindow: PersistentAssetManager.PreparationWindow? = nil
    ) throws -> (record: CKRecord, fields: [String: Data], payload: Data) {
        guard !submitted.isInvalidated, submitted.namespace.utf8.elementsEqual(context.namespace.utf8),
              submitted.id == BigSyncRecordPayload.identity([context.namespace, recordID.recordName]),
              submitted.recordName.utf8.elementsEqual(recordID.recordName.utf8),
              recordID.zoneID == recordZoneID,
              recordID.recordName.hasPrefix(type.className() + "."),
              !submitted.generation.isEmpty else {
            throw BigSyncRecordRebaseError.inconsistentReceipt(recordID.recordName)
        }
        // Contract lookup and decoding both construct user models. Detach the
        // exact candidate first so synchronous deletion cannot invalidate a read.
        let copy = submitted.isFrozen ? submitted : BigSyncRecordSubmission(value: submitted)
        let payload = copy.payload
#if DEBUG
        try _testBeforeSubmissionValidation?()
#endif
        guard let contract = try BigSyncCompiledRecordContract.compile(type.init()),
              contract.acceptsBaselineSignature(copy.schemaSignature) else {
            throw BigSyncRecordRebaseError.inconsistentReceipt(recordID.recordName)
        }
        let record = try BigSyncRecordPayload.decode(payload,
            assetManager: materializeAssets ? persistentAssetManager : nil, assetWindow: assetWindow)
        guard record.recordID == recordID else {
            throw BigSyncRecordRebaseError.inconsistentReceipt(recordID.recordName)
        }
        let fields = try copy.validatedFields(of: record, type: type, adapter: self)
        guard !submitted.isInvalidated,
              submitted.isFrozen || submitted.matchesCandidate(copy, payload: payload, fields: fields)
        else { throw RealmSwiftInboundTargetChangedError(recordName: recordID.recordName) }
        return (record, fields, payload)
    }

    /// Atomically invalidate the accepted CAS template and retire exactly the
    /// superseded candidate. An invalidated revision remains a receipt fence,
    /// including when the previous accepted comparison was nil. The latest
    /// journal/value is deliberately not changed by this evidence transition.
    @BigSyncBackgroundActor
    @discardableResult
    func commitPhysicalDisappearance(
        recordID: CKRecord.ID, type: Object.Type, cut: BigSyncRecordEvidenceCut,
        expectedRevision: String?, expectedSubmissionIdentity: String?,
        in realm: Realm
    ) throws -> String? {
        precondition(realm.isInWriteTransaction)
        let provider = realmProvider
        return try withDisappearanceAuthority(cut, provider: provider, in: realm) {
            guard recordID.zoneID == recordZoneID,
                  recordID.recordName.hasPrefix(type.className() + "."),
                  let contract = try BigSyncCompiledRecordContract.compile(type.init()),
                  contract.declaration.deletion != .retained else {
                throw BigSyncRecordContractError.unexpectedPhysicalDeletion(recordID.recordName)
            }
            let name = recordID.recordName
            func matchingEvidence() throws -> (
                rawBase: BigSyncRecordBaseline?, base: BigSyncRecordBaseline?, submitted: BigSyncRecordSubmission?
            )? {
                let rawBase = realm.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name)
                let base = rawBase.flatMap {
                    ($0.namespace == cut.context.namespace || ($0.isComparisonInvalidated && $0.namespace.isEmpty))
                        ? $0 : nil
                }
                let submitted = matchingSubmission(recordName: name, context: cut.context, in: realm)
                guard base?.revision == expectedRevision,
                      try submitted?.checkedCandidateIdentity() == expectedSubmissionIdentity else { return nil }
                return (rawBase, base, submitted)
            }
            guard var matching = try matchingEvidence() else { return nil }
            if let submitted = matching.submitted {
                if contract.acceptsBaselineSignature(submitted.schemaSignature) {
                    _ = try validatedSubmissionRecord(submitted, recordID: recordID, type: type, context: cut.context)
                    // Submission decoding can call model code that replaces
                    // the comparison base inside the same target transaction.
                    guard let current = try matchingEvidence() else { return nil }
                    matching = current
                } else if !BigSyncCompiledRecordContract.isValidHexSignature(submitted.schemaSignature) {
                    throw BigSyncRecordRebaseError.inconsistentReceipt(name)
                }
            }
            // A pending note deletion covers its accepted live ancestor even
            // if a legacy client removes the record before marker preparation.
            // Preserve only the text hash before clearing the comparison base.
            if contract.declaration.deletion == .versionedNote,
               let mutation = realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name),
               mutation.entityType == type.className(), pendingMutationIsEligibleForActiveTransport(mutation),
               let id = getObjectIdentifier(recordName: name, entityType: type.className()),
               let note = realm.object(ofType: type, forPrimaryKey: id),
               (note as? SoftDeletable)?.isDeleted == true,
               objectIsEligibleForActiveAccount(note, entityType: type.className()) {
                let evidence = BigSyncRecordEvidenceStore(context: cut.context, realm: realm)
                let record = CKRecord(recordType: type.className(), recordID: recordID)
                let deleted = BigSyncRecordFingerprint.trueDigest
                var deletedTexts = [Data]()
                if let base = matching.base, !base.isComparisonInvalidated,
                   contract.acceptsBaselineSignature(base.schemaSignature) {
                    let fields = try base.checkedFieldDigests()
                    if let state = fields["isDeleted"], state != deleted, let text = fields["text"] {
                        deletedTexts.append(text)
                    }
                }
                // Providers without offline record authority can still have a
                // live submission here. Its archive was validated above.
                if let submitted = matching.submitted, submitted.comparisonRevision == expectedRevision,
                   contract.acceptsBaselineSignature(submitted.schemaSignature),
                   let state = submitted.fields["isDeleted"], state != deleted, let text = submitted.fields["text"] {
                    deletedTexts.append(text)
                }
                for text in deletedTexts {
                    try evidence.rememberDeletedNoteText(text, record: record)
                }
                if !deletedTexts.isEmpty {
                    // Claiming receipts invokes journal identity callbacks. A
                    // changed comparison now requires rolling back those claims.
                    guard let current = try matchingEvidence() else {
                        throw RealmSwiftInboundTargetChangedError(recordName: name)
                    }
                    matching = current
                }
            }
            let (rawBase, base, submitted) = matching
            let isPriorNamespace = rawBase.map {
                !$0.namespace.isEmpty && $0.namespace != cut.context.namespace
            } == true
            if isPriorNamespace
                || base?.isComparisonInvalidated != true
                || base?.revision.isEmpty != false
                || (submitted != nil && submitted?.comparisonRevision == base?.revision) {
                BigSyncRecordBaseline.invalidate(
                    recordName: name,
                    namespace: cut.context.namespace,
                    schemaSignature: contract.signature,
                    in: realm
                )
            }
            guard let fence = realm.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name),
                  fence.isComparisonInvalidated, fence.fields.count == 0,
                  fence.serverChangeTag == nil, fence.acceptedSystemFields == nil else {
                throw BigSyncRecordRebaseError.inconsistentReceipt(name)
            }
            fence.namespace = cut.context.namespace
            fence.schemaSignature = contract.signature
            if let submitted { realm.delete(submitted) }
            return fence.revision
        }
    }

    /// Publish a durable target disposition into the existing tracking cache.
    /// Re-read both the fence and the latest journal *after* the tracking write
    /// is granted; V1 cannot overwrite V2, even if it repaired V1's ancestor.
    @BigSyncBackgroundActor
    fileprivate func publishPhysicalDisappearance(
        recordID: CKRecord.ID, type: Object.Type, cut: BigSyncRecordEvidenceCut,
        revision: String, in target: Realm, provider: RealmProvider?
    ) async throws {
        try requireDisappearanceOwner(cut, provider: provider)
        guard let tracking = provider?.persistenceRealm,
              let objectID = getObjectIdentifier(recordName: recordID.recordName, entityType: type.className()) else {
            throw BigSyncRecordRebaseError.inconsistentReceipt(recordID.recordName)
        }
#if DEBUG
        try await _testAfterDisappearanceTargetWrite?()
#endif
        try await tracking.asyncWritePreservingOwnership {
            try withCommittedDisappearanceAuthority(cut, provider: provider, in: target) { snapshot in
                let name = recordID.recordName
                guard let base = snapshot.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name),
                      base.namespace == cut.context.namespace,
                      base.isComparisonInvalidated, base.revision == revision else { return }
                let mutation = snapshot.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)
                if let mutation, !pendingMutationIsEligibleForActiveTransport(mutation) { return }
                let object = snapshot.object(ofType: type, forPrimaryKey: objectID)
                if let object, !objectIsEligibleForActiveAccount(object, entityType: type.className()) { return }
                let entity = tracking.object(ofType: SyncedEntity.self, forPrimaryKey: name)
                    ?? SyncedEntity(entityType: type.className(), identifier: name,
                                    state: SyncedEntityState.deletedRemotely.rawValue)
                guard entity.entityType == type.className() else {
                    throw BigSyncRecordRebaseError.inconsistentReceipt(name)
                }
                tracking.add(entity, update: .modified)
                entity.encodedRecord = nil
                if let mutation {
                    entity.entityState = object.map(BigSyncRecordLifecycle.isPhysicalDeletion) == false
                        ? .new : .deletedLocally
                    entity.setPendingMutation(generation: mutation.generation,
                        replicaBindingGenerationIdentifier: mutation.replicaBindingGenerationIdentifier)
                } else {
                    // This path committed an admitted remote tombstone, not a
                    // successful acknowledgement of some unobserved local edit.
                    guard object == nil || (object as? SoftDeletable)?.isDeleted == true else {
                        throw BigSyncRecordRebaseError.inconsistentReceipt(name)
                    }
                    entity.entityState = .deletedRemotely
                    entity.clearPendingMutation()
                }
            }
        }
#if DEBUG
        try await _testAfterDisappearanceTrackingWrite?()
#endif
    }

    /// The feed supplies an admitted physical disappearance, not an uncertain
    /// acceptance lookup. Capture the evidence cut before waiting, then make
    /// the decision against live objects/journals at the target transaction.
    @BigSyncBackgroundActor
    func reconcilePhysicalDeletion(
        recordID: CKRecord.ID, type: Object.Type, in target: Realm
    ) async throws -> InboundDeletionDisposition {
        let provider = realmProvider
        let cut = try currentRecordEvidenceCut()
        let name = recordID.recordName
        let (revision, submissionIdentity) = try withCommittedDisappearanceAuthority(cut, provider: provider, in: target) { snapshot in
            let currentBase = snapshot.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name)
                .flatMap {
                    ($0.namespace == cut.context.namespace || ($0.isComparisonInvalidated && $0.namespace.isEmpty))
                        ? $0 : nil
                }
            return (
                currentBase?.revision,
                try matchingSubmission(recordName: name, context: cut.context, in: snapshot)?.checkedCandidateIdentity()
            )
        }
        guard let objectID = getObjectIdentifier(recordName: name, entityType: type.className()) else {
            throw BigSyncRecordRebaseError.inconsistentReceipt(name)
        }
        var committedRevision: String?
        var disposition: InboundDeletionDisposition = .alreadyDeleted
#if DEBUG
        try await _testBeforeRemoteDeletionTargetWrite?()
#endif
        try await writeTargetRealmPreservingEvidenceCache(target) {
            try withDisappearanceAuthority(cut, provider: provider, in: target) {
                let object = target.object(ofType: type, forPrimaryKey: objectID)
                if let object, !objectIsEligibleForActiveAccount(object, entityType: type.className()) {
                    disposition = .ignoredExplicitAuthority
                    return
                }
                var mutation = target.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)
                if let mutation, !pendingMutationIsEligibleForActiveTransport(mutation) {
                    disposition = .preservedNewerLive(generation: mutation.generation)
                    return
                }
                try (type as? BigSyncInboundSemanticDeletionValidating.Type)?
                    .validateInboundSemanticDeletion(recordID, existingObject: object)
                // A legacy client can remove an accepted versioned marker.
                // Read its deletion evidence before invalidating the tag,
                // then requeue the marker in the same target write.
                var replacesAcceptedNoteMarker = false
                if mutation == nil, let object, !object.isInvalidated,
                   (object as? SoftDeletable)?.isDeleted == true,
                   BigSyncRecordLifecycle.usesVersionedNoteDeletion(type),
                   !object.isInvalidated,
                   let contract = try BigSyncCompiledRecordContract.compile(object),
                   !object.isInvalidated,
                   let base = target.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name),
                   base.namespace == cut.context.namespace, !base.isComparisonInvalidated,
                   contract.acceptsBaselineSignature(base.schemaSignature) {
                    replacesAcceptedNoteMarker = try base.checkedFieldDigests() == BigSyncRecordFingerprint.fields(of: object)
                }
                guard let fence = try commitPhysicalDisappearance(recordID: recordID, type: type, cut: cut,
                    expectedRevision: revision, expectedSubmissionIdentity: submissionIdentity, in: target) else {
                    // A newer accepted observation/submission acquired this ID
                    // while queued. Do not publish a stale cache reset or cursor.
                    throw RealmSwiftInboundTargetChangedError(recordName: name)
                }
                // Contract and submission validation can commit legacy tracking
                // work. Its refresh can in turn change this target transaction.
                let hasCommittedLocalWork = object != nil
                    && target.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name) == nil
                    && (provider?.persistenceRealm.map { tracking in
                        withCommittedDisappearanceSnapshot(in: tracking) { snapshot in
                            let state = snapshot.object(ofType: SyncedEntity.self, forPrimaryKey: name)?.entityState
                            return state == .new || state == .changed || state == .deletedLocally
                        }
                    } ?? false)
                try requireDisappearanceOwner(cut, provider: provider)
                guard let current = target.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name),
                      current.revision == fence, current.isComparisonInvalidated,
                      current.namespace == cut.context.namespace,
                      matchingSubmission(recordName: name, context: cut.context, in: target) == nil else {
                    throw RealmSwiftInboundTargetChangedError(recordName: name)
                }
                // Older adapter tracking may contain dirty work before its journal
                // is forwarded. Preserve that value through the existing journal
                // API, without re-authoring timestamps or inventing a second outbox.
                mutation = target.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)
                if let mutation, !pendingMutationIsEligibleForActiveTransport(mutation) {
                    throw RealmSwiftInboundTargetChangedError(recordName: name)
                }
                let liveObject = target.object(ofType: type, forPrimaryKey: objectID)
                if mutation == nil {
                    guard object?.isInvalidated != true, (object == nil) == (liveObject == nil),
                          liveObject.map({ objectIsEligibleForActiveAccount($0, entityType: type.className()) }) != false else {
                        throw RealmSwiftInboundTargetChangedError(recordName: name)
                    }
                    if let liveObject, replacesAcceptedNoteMarker || hasCommittedLocalWork {
                        try (liveObject as? ChangeMetadataRecordable)?.journalCurrentValuePreservingChangeMetadata(at: Date())
                        mutation = target.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)
                        if mutation.map({ pendingMutationIsEligibleForActiveTransport($0) }) != true {
                            throw CancellationError()
                        }
                    }
                }
                if let mutation {
                    disposition = .preservedNewerLive(generation: mutation.generation)
                } else {
                    if liveObject?.isInvalidated == true {
                        throw RealmSwiftInboundTargetChangedError(recordName: name)
                    }
                    if let deleted = liveObject as? SoftDeletable {
                        disposition = deleted.isDeleted ? .alreadyDeleted : .appliedTombstone
                        deleted.isDeleted = true
                    } else if liveObject != nil {
                        throw BigSyncRecordRebaseError.inconsistentReceipt(name)
                    }
                    BigSyncInboundReplacementFence.willReplace(name, in: target)
                }
                // Journaling a pre-existing local tombstone can create a newer
                // invalidated revision. Publish the final target revision only.
                committedRevision = target.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name)?.revision ?? fence
            }
        }
        if let committedRevision {
            try await publishPhysicalDisappearance(recordID: recordID, type: type, cut: cut,
                revision: committedRevision, in: target, provider: provider)
        }
        return disposition
    }

    @BigSyncBackgroundActor
    public func requeueMissingServerRecords(
        _ recordIDs: [CKRecord.ID], matchingPreparedUploads prepared: [PreparedRecordUpload]
    ) async throws {
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        let provider = realmProvider
        var byID = [CKRecord.ID: PreparedRecordUpload]()
        for item in prepared {
            guard item.record.recordID.zoneID == recordZoneID,
                  byID.updateValue(item, forKey: item.record.recordID) == nil else {
                throw BigSyncRecordRebaseError.inconsistentReceipt(item.record.recordID.recordName)
            }
        }
        guard Set(recordIDs).count == recordIDs.count,
              recordIDs.allSatisfy({ byID[$0] != nil }) else {
            throw RealmSwiftAdapterAcknowledgementError.recordWasNotPrepared
        }
        guard !recordIDs.isEmpty else { return }
        // One response invocation keeps one attempt across every record. A
        // completed earlier tracking write may suspend before the next item;
        // that continuation must not capture a resumed run's newer generation.
        // An intentionally unbound legacy route still needs no comparison cut.
        let operationCut: BigSyncRecordEvidenceCut? = recordRebaseContext == nil
            ? nil : try currentRecordEvidenceCut()
        var legacyIDs = [CKRecord.ID]()
        var legacyGenerations = [String: String]()
        for recordID in recordIDs {
            try validateOwner()
            guard let item = byID[recordID], let type = realmObjectClass(name: item.record.recordType) else {
                throw BigSyncRecordRebaseError.inconsistentReceipt(recordID.recordName)
            }
            guard let contract = try BigSyncCompiledRecordContract.compile(type.init()) else {
                legacyIDs.append(recordID)
                legacyGenerations[recordID.recordName] = item.generation
                continue
            }
            if contract.declaration.deletion == .retained {
                guard let cut = operationCut,
                      let tracking = provider?.persistenceRealm else {
                    throw BigSyncRecordContractError.unexpectedPhysicalDeletion(recordID.recordName)
                }
                let expectedScope = "retained-physical-deletion:" + recordID.recordName
                let hasRetainedDeletionQuarantine = withCommittedDisappearanceSnapshot(in: tracking) { snapshot in
                    activeInboundSemanticQuarantines(
                        accountScopeIdentifier: cut.context.account,
                        in: snapshot
                    ).contains {
                        $0.recordName == recordID.recordName
                            && $0.semanticScopeIdentifier == expectedScope
                    }
                }
                guard hasRetainedDeletionQuarantine else {
                    throw BigSyncRecordContractError.unexpectedPhysicalDeletion(recordID.recordName)
                }
                guard let proof = item.comparisonBase,
                      let submittedIdentity = proof.submissionIdentity,
                      contract.acceptsBaselineSignature(proof.schemaSignature),
                      let target = provider?.targetReaderRealmPerSchemaName[type.className()],
                      let objectID = getObjectIdentifier(recordName: recordID.recordName, entityType: type.className()) else {
                    throw BigSyncRecordRebaseError.inconsistentReceipt(recordID.recordName)
                }
                guard proof.context == cut.context else { continue }
                var recoveryRevision: String?
                try await writeTargetRealmPreservingEvidenceCache(target) {
                    try withDisappearanceAuthority(cut, provider: provider, in: target) {
                        let name = recordID.recordName
                        let evidence = BigSyncRecordEvidenceStore(context: cut.context, realm: target)
                        let base = evidence.comparisonBase(for: name)
                        let submitted = matchingSubmission(recordName: name, context: cut.context, in: target)
                        guard base?.revision == proof.revision,
                              let submitted, submitted.candidateIdentity == submittedIdentity,
                              submitted.comparisonRevision == proof.revision,
                              submitted.generation == item.generation,
                              let currentMutation = target.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name),
                              pendingMutationIsEligibleForActiveTransport(currentMutation),
                              let currentObject = target.object(ofType: type, forPrimaryKey: objectID),
                              objectIsEligibleForActiveAccount(currentObject, entityType: type.className()) else { return }
                        let candidate = try validatedSubmissionRecord(submitted, recordID: recordID, type: type, context: cut.context)
                        guard candidate.recordChangeTag == item.record.recordChangeTag,
                              try BigSyncRecordFingerprint.fields(of: decodedComparisonObject(item.record, type: type)) == proof.fields else {
                            throw BigSyncRecordRebaseError.inconsistentReceipt(name)
                        }
                        guard candidate.recordChangeTag != nil,
                              evidence.comparisonBase(for: name)?.revision == proof.revision,
                              let current = matchingSubmission(recordName: name, context: cut.context, in: target),
                              try current.checkedCandidateIdentity() == submittedIdentity,
                              let mutation = target.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name),
                              pendingMutationIsEligibleForActiveTransport(mutation),
                              let object = target.object(ofType: type, forPrimaryKey: objectID),
                              objectIsEligibleForActiveAccount(object, entityType: type.className()) else { return }
                        BigSyncRecordBaseline.invalidate(
                            recordName: name,
                            namespace: cut.context.namespace,
                            schemaSignature: contract.signature,
                            in: target
                        )
                        target.delete(current)
                        recoveryRevision = evidence.comparisonBase(for: name)?.revision
                    }
                }
                if let recoveryRevision {
                    try await tracking.asyncWritePreservingOwnership {
                        try withCommittedDisappearanceAuthority(cut, provider: provider, in: target) { snapshot in
                            let name = recordID.recordName
                            guard let base = snapshot.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name),
                                  base.namespace == cut.context.namespace, base.isComparisonInvalidated,
                                  base.revision == recoveryRevision,
                                  let mutation = snapshot.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name),
                                  pendingMutationIsEligibleForActiveTransport(mutation) else { return }
                            let entity = tracking.object(ofType: SyncedEntity.self, forPrimaryKey: name)
                                ?? SyncedEntity(entityType: type.className(), identifier: name,
                                                state: SyncedEntityState.new.rawValue)
                            guard entity.entityType == type.className() else {
                                throw BigSyncRecordRebaseError.inconsistentReceipt(name)
                            }
                            tracking.add(entity, update: .modified)
                            entity.encodedRecord = nil
                            entity.entityState = .new
                            entity.setPendingMutation(
                                generation: mutation.generation,
                                replicaBindingGenerationIdentifier: mutation.replicaBindingGenerationIdentifier
                            )
                        }
                    }
                }
                continue
            }
            guard let proof = item.comparisonBase, let submittedIdentity = proof.submissionIdentity,
                  contract.acceptsBaselineSignature(proof.schemaSignature),
                  let target = provider?.targetReaderRealmPerSchemaName[type.className()],
                  let objectID = getObjectIdentifier(recordName: recordID.recordName, entityType: type.className()) else {
                throw BigSyncRecordRebaseError.inconsistentReceipt(recordID.recordName)
            }
            guard let cut = operationCut else { throw CancellationError() }
            guard proof.context == cut.context else { continue }
            var committedRevision: String?
#if DEBUG
            try await _testBeforeMissingServerTargetWrite?()
#endif
            try await writeTargetRealmPreservingEvidenceCache(target) {
                try withDisappearanceAuthority(cut, provider: provider, in: target) {
                    let name = recordID.recordName
                    let evidence = BigSyncRecordEvidenceStore(context: cut.context, realm: target)
                    let base = evidence.comparisonBase(for: name)
                    let submitted = matchingSubmission(recordName: name, context: cut.context, in: target)
                    guard base?.revision == proof.revision,
                          let submitted, submitted.candidateIdentity == submittedIdentity,
                          submitted.comparisonRevision == proof.revision,
                          submitted.generation == item.generation,
                          let mutation = target.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name),
                          pendingMutationIsEligibleForActiveTransport(mutation),
                          let object = target.object(ofType: type, forPrimaryKey: objectID),
                          objectIsEligibleForActiveAccount(object, entityType: type.className()) else { return }
                    let candidate = try validatedSubmissionRecord(submitted, recordID: recordID, type: type, context: cut.context)
                    guard candidate.recordChangeTag == item.record.recordChangeTag,
                          try BigSyncRecordFingerprint.fields(of: decodedComparisonObject(item.record, type: type)) == proof.fields else {
                        throw BigSyncRecordRebaseError.inconsistentReceipt(name)
                    }
                    // Unknown-item for a never-server-backed first candidate does
                    // not prove that its uncertain submission was never accepted.
                    // Preserve its exact archive and conditional retry semantics.
                    let currentBase = evidence.comparisonBase(for: name)
                    guard candidate.recordChangeTag != nil, currentBase?.revision == proof.revision else { return }
                    if let base = currentBase, !base.isComparisonInvalidated, base.namespace == cut.context.namespace {
                        guard !base.schemaSignature.isEmpty,
                              base.serverChangeTag == candidate.recordChangeTag else {
                            throw BigSyncRecordRebaseError.inconsistentReceipt(name)
                        }
                    }
                    committedRevision = try commitPhysicalDisappearance(recordID: recordID, type: type, cut: cut,
                        expectedRevision: proof.revision, expectedSubmissionIdentity: submittedIdentity, in: target)
                    // Deliberately no mutation.generation == item.generation test:
                    // V1 still proves its ancestor disappeared while V2 is pending.
                }
            }
            if let committedRevision {
                try await publishPhysicalDisappearance(recordID: recordID, type: type, cut: cut,
                    revision: committedRevision, in: target, provider: provider)
            }
        }
        // The legacy tail belongs to the response's original operation too.
        // A last proof-backed publication may suspend after its target phase.
        try validateOwner()
        if !legacyIDs.isEmpty {
            try await requeueMissingServerRecords(legacyIDs, matchingPreparedGenerations: legacyGenerations)
        }
        try validateOwner()
    }
}

/// Ephemeral evidence for one prepared physical deletion. It is carried through
/// the existing transport operation, never persisted as another work queue.
struct BigSyncPreparedDeletionEvidence: Sendable {
    let recordID: CKRecord.ID
    let entityType: String
    let cut: BigSyncRecordEvidenceCut
    let revision: String?
    let submissionIdentity: String?
    let schemaSignature: String
}

// A preparation produces either transport evidence or a tracking-only repair,
// never both. All associated values are detached before the next suspension.
private enum BigSyncPhysicalDeletionPreparation {
    case none
    case deletion(BigSyncPreparedDeletionEvidence)
    case repairTracking(revision: String)
}

extension RealmSwiftAdapter {
    @BigSyncBackgroundActor
    func preparePhysicalDeletionEvidence(
        recordID: CKRecord.ID, type: Object.Type, generation: String, in target: Realm
    ) async throws -> BigSyncPreparedDeletionEvidence? {
        let provider = realmProvider
        let cut = try currentRecordEvidenceCut()
        let preparation: BigSyncPhysicalDeletionPreparation = try withCommittedDisappearanceAuthority(cut, provider: provider, in: target) { snapshot in
            guard let contract = try BigSyncCompiledRecordContract.compile(type.init()),
                  contract.declaration.deletion == .physical,
                  recordID.zoneID == recordZoneID,
                  let objectID = getObjectIdentifier(recordName: recordID.recordName, entityType: type.className()) else {
                throw BigSyncRecordRebaseError.inconsistentReceipt(recordID.recordName)
            }
            let name = recordID.recordName
            let object = snapshot.object(ofType: type, forPrimaryKey: objectID)
            if let object, !objectIsEligibleForActiveAccount(object, entityType: type.className()) { return .none }
            let mutation = snapshot.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)
            let base = snapshot.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name)
            let submitted = matchingSubmission(recordName: name, context: cut.context, in: snapshot)
            if mutation == nil {
                // Missing-target cleanup when the object, journal, and submission
                // are all already absent: no CloudKit deletion or receipt repair
                // is required if no current-namespace invalidated fence exists.
                if object == nil && submitted == nil {
                    guard let base, base.namespace == cut.context.namespace,
                          !base.schemaSignature.isEmpty,
                          base.isComparisonInvalidated, !base.revision.isEmpty,
                          base.fields.count == 0, base.serverChangeTag == nil, base.acceptedSystemFields == nil else {
                        return .none
                    }
                    return .repairTracking(revision: base.revision)
                }
                // A crash after the target-first delete acknowledgement can leave
                // old tracking work. The durable disposition has no journal or
                // submission and a retained invalidated revision; finish only its
                // cache phase. Do not manufacture another CloudKit deletion.
                guard submitted == nil, let base, base.namespace == cut.context.namespace,
                      !base.schemaSignature.isEmpty,
                      base.isComparisonInvalidated, !base.revision.isEmpty,
                      base.fields.count == 0, base.serverChangeTag == nil, base.acceptedSystemFields == nil,
                      object.map(BigSyncRecordLifecycle.isPhysicalDeletion) == true else {
                    throw BigSyncRecordRebaseError.inconsistentReceipt(name)
                }
                return .repairTracking(revision: base.revision)
            }
            guard let mutation, mutation.generation == generation,
                  pendingMutationIsEligibleForActiveTransport(mutation),
                  object == nil || object.map(BigSyncRecordLifecycle.isPhysicalDeletion) == true else { return .none }
            var submissionIdentityForEvidence: String?
            if let submitted {
                guard submitted.generation != generation else {
                    throw BigSyncRecordRebaseError.inconsistentReceipt(name)
                }
                if contract.acceptsBaselineSignature(submitted.schemaSignature) {
                    _ = try validatedSubmissionRecord(submitted, recordID: recordID, type: type, context: cut.context)
                    submissionIdentityForEvidence = try submitted.checkedCandidateIdentity()
                } else if BigSyncCompiledRecordContract.isValidHexSignature(submitted.schemaSignature) {
                    submissionIdentityForEvidence = try submitted.checkedCandidateIdentity()
                }
            }
            let filteredBase = base.flatMap {
                ($0.namespace == cut.context.namespace || ($0.isComparisonInvalidated && $0.namespace.isEmpty))
                    ? $0 : nil
            }
            return .deletion(.init(recordID: recordID, entityType: type.className(), cut: cut,
                revision: filteredBase?.revision, submissionIdentity: submissionIdentityForEvidence,
                schemaSignature: contract.signature))
        }
        switch preparation {
        case .none:
            return nil
        case .deletion(let evidence):
            return evidence
        case .repairTracking(let revision):
            // The next phase must re-sample the live target after acquiring its
            // tracking write, never reuse this preparation's frozen snapshot.
            try await publishPhysicalDisappearance(recordID: recordID, type: type,
                cut: cut, revision: revision, in: target, provider: provider)
            return nil
        }
    }

    @BigSyncBackgroundActor
    public func didDelete(
        recordIDs: [CKRecord.ID], matchingPreparedDeletions prepared: [PreparedRecordDeletion]
    ) async throws {
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        let provider = realmProvider
        var byID = [CKRecord.ID: PreparedRecordDeletion]()
        for item in prepared {
            guard item.recordID.zoneID == recordZoneID,
                  byID.updateValue(item, forKey: item.recordID) == nil else {
                throw RealmSwiftAdapterAcknowledgementError.recordWasNotPrepared
            }
        }
        guard Set(recordIDs).count == recordIDs.count,
              recordIDs.allSatisfy({ byID[$0] != nil }) else {
            throw RealmSwiftAdapterAcknowledgementError.recordWasNotPrepared
        }
        var legacyIDs = [CKRecord.ID]()
        var legacyGenerations = [String: String]()
        for recordID in recordIDs {
            try validateOwner()
            guard let item = byID[recordID] else {
                throw RealmSwiftAdapterAcknowledgementError.recordWasNotPrepared
            }
            guard let proof = item.evidence else {
                legacyIDs.append(recordID)
                legacyGenerations[recordID.recordName] = item.generation
                continue
            }
            guard proof.recordID == recordID,
                  let generation = item.generation,
                  let type = realmObjectClass(name: proof.entityType),
                  let contract = try BigSyncCompiledRecordContract.compile(type.init()),
                  contract.declaration.deletion == .physical,
                  contract.signature == proof.schemaSignature,
                  let target = provider?.targetReaderRealmPerSchemaName[proof.entityType],
                  let objectID = getObjectIdentifier(recordName: recordID.recordName, entityType: proof.entityType) else {
                throw BigSyncRecordRebaseError.inconsistentReceipt(recordID.recordName)
            }
            var committedRevision: String?
            try await writeTargetRealmPreservingEvidenceCache(target) {
                try withDisappearanceAuthority(proof.cut, provider: provider, in: target) {
                    let name = recordID.recordName
                    if let object = target.object(ofType: type, forPrimaryKey: objectID),
                       !objectIsEligibleForActiveAccount(object, entityType: proof.entityType) { return }
                    if let mutation = target.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name),
                       !pendingMutationIsEligibleForActiveTransport(mutation) { return }
                    guard let fence = try commitPhysicalDisappearance(recordID: recordID, type: type,
                        cut: proof.cut, expectedRevision: proof.revision,
                        expectedSubmissionIdentity: proof.submissionIdentity, in: target) else { return }
                    // Contract and archive callbacks can replace either live
                    // row while the fence is being installed.
                    let object = target.object(ofType: type, forPrimaryKey: objectID)
                    let wasDeleted = (object as? SoftDeletable)?.isDeleted == true
                    let isDeleted = object == nil || object.map(BigSyncRecordLifecycle.isPhysicalDeletion) == true
                    guard object?.isInvalidated != true,
                          wasDeleted == ((object as? SoftDeletable)?.isDeleted == true),
                          object.map({ objectIsEligibleForActiveAccount($0, entityType: proof.entityType) }) != false,
                          target.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name)?.revision == fence else {
                        throw RealmSwiftInboundTargetChangedError(recordName: name)
                    }
                    let mutation = target.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)
                    if let mutation, !pendingMutationIsEligibleForActiveTransport(mutation) {
                        throw RealmSwiftInboundTargetChangedError(recordName: name)
                    }
                    guard isDeleted || (mutation != nil && mutation?.generation != generation) else {
                        throw BigSyncRecordRebaseError.inconsistentReceipt(name)
                    }
                    // This receipt proves a server disappearance relative to its
                    // prepared evidence, not authority over a successor lifetime.
                    // Retire the old staged save but consume only the sent delete.
                    if let mutation, mutation.generation == generation {
                        guard isDeleted else { throw BigSyncRecordRebaseError.inconsistentReceipt(name) }
                        target.delete(mutation)
                    }
                    committedRevision = fence
                }
            }
            if let committedRevision {
                try await publishPhysicalDisappearance(recordID: recordID, type: type,
                    cut: proof.cut, revision: committedRevision, in: target, provider: provider)
            }
        }
        try validateOwner()
        if !legacyIDs.isEmpty {
            try await didDelete(recordIDs: legacyIDs, matchingGenerations: legacyGenerations)
        }
        try validateOwner()
        if let tracking = realmProvider?.persistenceRealm { updateHasChanges(realm: tracking) }
    }
}
