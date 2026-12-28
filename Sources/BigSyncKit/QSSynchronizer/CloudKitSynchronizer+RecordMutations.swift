import CloudKit
import Foundation

/// Bind each returned record to the request whose result slot contained it.
/// A batch member is not interchangeable with a different member of that batch.
private func mutationResponseRecordMatches(
    _ record: CKRecord,
    expectedID: CKRecord.ID,
    expectedType: String?
) -> Bool {
    guard record.recordID == expectedID else { return false }
    return expectedType.map { $0.utf8.elementsEqual(record.recordType.utf8) } ?? true
}

/// One result slot must represent exactly one preparation in the adapter's
/// zone. Reject ambiguous batches before lookup or mutation: receipt validation
/// after a server write is too late to protect the request boundary.
private func validatePreparedMutationRecordIDs(
    _ recordIDs: [CKRecord.ID],
    in expectedZone: CKRecordZone.ID
) throws {
    var seen = Set<CKRecord.ID>()
    for recordID in recordIDs {
        guard recordID.zoneID == expectedZone,
              seen.insert(recordID).inserted else {
            throw BigSyncRecordRebaseError.inconsistentReceipt(recordID.recordName)
        }
    }
}

/// Validate before any local acknowledgement/import or account-routed await.
/// Keep invalid slots as failures rather than abandoning successful siblings.
/// The original conflict error remains an underlying cause so its retry-after
/// and account constraints survive rejection of the malformed record payload.
private func validatedMutationResults<Value>(
    _ results: [CKRecord.ID: Result<Value, Error>],
    expected: [(recordID: CKRecord.ID, recordType: String?)],
    successRecord: (Value) -> CKRecord?
) -> [CKRecord.ID: Result<Value, Error>] {
    var validated = [CKRecord.ID: Result<Value, Error>]()
    for identity in expected {
        let id = identity.recordID
        guard let result = results[id] else {
            validated[id] = .failure(CocoaError(.coderValueNotFound))
            continue
        }
        let record: CKRecord?
        let originalFailure: NSError?
        switch result {
        case let .success(value):
            record = successRecord(value)
            originalFailure = nil
        case let .failure(error):
            let failure = error as NSError
            record = failure.domain == CKErrorDomain
                && failure.code == CKError.serverRecordChanged.rawValue
                ? failure.userInfo[CKRecordChangedErrorServerRecordKey] as? CKRecord
                : nil
            originalFailure = failure
        }
        if let record, !mutationResponseRecordMatches(
            record, expectedID: id, expectedType: identity.recordType
        ) {
            let invalid = BigSyncRecordRebaseError.inconsistentReceipt(id.recordName) as NSError
            if let originalFailure {
                var info = invalid.userInfo
                info[NSUnderlyingErrorKey] = originalFailure
                validated[id] = .failure(NSError(
                    domain: invalid.domain, code: invalid.code, userInfo: info
                ))
            } else {
                validated[id] = .failure(invalid)
            }
        } else {
            validated[id] = result
        }
    }
    return validated
}

/// A repairable record outcome is not permission to ignore operation-level
/// recovery. Preserve constrained failures for the outer synchronization
/// lifecycle instead of consuming them in an immediate repair/retry loop.
/// An incomplete bounded scan cannot prove the absence of deeper constraints.
/// Only ordinary miss/conflict codes may be handled here. Other recognized
/// CloudKit failures must not disappear merely because the outer code is one
/// of those two; internal non-CloudKit SDK details retain their existing path.
private func mutationFailureAllowsImmediateRepair(_ error: Error) -> Bool {
    let constraints = CloudKitRetryConstraints(error)
    return constraints.isErrorGraphComplete
        && !constraints.blocksAccountOperations
        && !constraints.blocksImmediateRetry
        && constraints.codes.isSubset(of: [.unknownItem, .serverRecordChanged])
}

/// Absence is a valid deletion receipt, but independent conditions attached to
/// that receipt still constrain the operation. Keep those causes in a named
/// envelope, separate from the dictionary of records whose deletion failed.
private func preservingAcknowledgedDeletionConstraints(
    _ error: Error?,
    constraints: [CKRecord.ID: NSError]
) -> Error? {
    guard !constraints.isEmpty else { return error }
    if let error, error is CancellationError { return error }
    var failures = [AnyHashable: Error]()
    var info = [String: Any]()
    if let error {
        let original = error as NSError
        if original.domain == CKErrorDomain,
           original.code == CKError.partialFailure.rawValue,
           let items = original.userInfo[CKPartialErrorsByItemIDKey] as? [AnyHashable: Error] {
            failures = items
            info = original.userInfo
        } else {
            info[NSUnderlyingErrorKey] = original
        }
    }
    failures["acknowledgedDeletionConstraints"] = CKError(
        .partialFailure, userInfo: [CKPartialErrorsByItemIDKey: constraints]
    )
    info[CKPartialErrorsByItemIDKey] = failures
    return CKError(.partialFailure, userInfo: info)
}

struct PreparedMutationRetryKey: Hashable, Sendable {
    let recordID: CKRecord.ID
    let generation: String?
}

/// Keep every returned failure for the requested identities available before
/// any local processing or account-routed await can fail independently.
func returnedMutationFailures<Value>(
    in results: [CKRecord.ID: Result<Value, Error>],
    for recordIDs: [CKRecord.ID]
) -> [CKRecord.ID: NSError] {
    recordIDs.reduce(into: [:]) { failures, recordID in
        if case let .failure(error)? = results[recordID] {
            failures[recordID] = error as NSError
        }
    }
}

enum BigSyncHandledMutationRetryError: Error, Equatable, Sendable {
    case generationBudgetExceeded(PreparedMutationRetryKey)
    case drainBudgetExceeded
}

/// A semantic quarantine is unresolved work, not a successfully rebased
/// conflict. Stop this drain instead of spending its retry budget resending
/// the same stale change tag. Successful siblings were already acknowledged;
/// the quarantined record's local generation remains durable.
public struct BigSyncSemanticUploadConflictError: Error, Sendable {
    public let recordNames: [String]
}

func requireResolvedUploadConflictOutcomes(
    _ results: [InboundLiveResult],
    preservingFailures otherFailures: [CKRecord.ID: NSError] = [:]
) throws {
    try requireNoUploadConflictQuarantines(
        uploadConflictQuarantines(in: results), preservingFailures: otherFailures
    )
}

private func uploadConflictQuarantines(
    in results: [InboundLiveResult]
) -> [CKRecord.ID: NSError] {
    results.reduce(into: [:]) { quarantines, result in
        guard case .quarantined = result.disposition else { return }
        let event = result.event
        let recordID = CKRecord.ID(recordName: event.recordName, zoneID: .init(
            zoneName: event.zoneName, ownerName: event.zoneOwnerName
        ))
        quarantines[recordID] = BigSyncSemanticUploadConflictError(
            recordNames: [event.recordName]
        ) as NSError
    }
}

private func requireNoUploadConflictQuarantines(
    _ quarantines: [CKRecord.ID: NSError],
    preservingFailures otherFailures: [CKRecord.ID: NSError]
) throws {
    guard !quarantines.isEmpty else { return }
    guard !otherFailures.isEmpty else {
        throw BigSyncSemanticUploadConflictError(recordNames: quarantines.keys.map(\.recordName).sorted())
    }
    // Account stops, retry-after deadlines and transport failures are independent
    // constraints on this same batch. A semantic failure must not hide them from
    // the synchronizer's lifecycle/retry classifier. Keep per-record evidence;
    // never replace a successful sibling or turn quarantine into a size retry.
    let failures = otherFailures.merging(quarantines) { _, quarantine in quarantine }
    throw CKError(.partialFailure, userInfo: [CKPartialErrorsByItemIDKey: failures])
}

/// Local reconciliation failures do not cancel independent transport constraints
/// already reported for sibling records. Preserve both without labelling an
/// acknowledged success as a CloudKit failure. Cancellation remains terminal.
func preservingSiblingMutationFailures(
    _ error: Error,
    failedRecordIDs: [CKRecord.ID],
    otherFailures: [CKRecord.ID: NSError]
) -> Error {
    guard !(error is CancellationError), !otherFailures.isEmpty else { return error }
    var failures = otherFailures
    for recordID in failedRecordIDs where failures[recordID] == nil {
        failures[recordID] = error as NSError
    }
    // An acknowledgement failure is a local durability failure, not a failed
    // CloudKit save/delete. Such callers pass no failed record IDs: retain the
    // local cause without relabelling successful server outcomes as failures.
    return CKError(.partialFailure, userInfo: [
        CKPartialErrorsByItemIDKey: failures,
        NSUnderlyingErrorKey: error as NSError,
    ])
}

/// Scoped to one adapter and zone. Skip each rejected ID for this pass,
/// escalate an entity type after sustained zero-progress schema rejections,
/// then report the original item failures before publishing progress.
@BigSyncBackgroundActor
final class PrioritySaveRejections {
    static let maximumConsecutiveZeroProgressRejectionsPerType = 16

    private(set) var failures = [CKRecord.ID: NSError]()
    private(set) var storageFull = false
    private(set) var rejectedTypes = Set<String>()
    private var consecutiveZeroProgressByType = [String: Int]()
    var rejectedRecordNames: [String] { failures.keys.map(\.recordName) }

    func canSave(_ type: String) -> Bool {
        !storageFull && !rejectedTypes.contains(type)
    }

    func recordProgress(for types: some Sequence<String>) {
        guard !consecutiveZeroProgressByType.isEmpty else { return }
        for type in types {
            consecutiveZeroProgressByType.removeValue(forKey: type)
        }
    }

    // Only explicit item responses qualify. A missing result, backoff, or
    // secondary cause must still stop the attempt through the ordinary path.
    func deferItems(
        _ items: [CKRecord.ID: NSError],
        recordTypesByID: [CKRecord.ID: String] = [:],
        progressedTypes: Set<String> = []
    ) -> Bool {
        // A repeated ID or already-escalated type means selection failed to
        // make progress. Stop the drain even for the same deferrable error.
        let batchRejectedTypes = Set(items.keys.compactMap { recordTypesByID[$0] })
        guard !items.isEmpty, items.keys.allSatisfy({ failures[$0] == nil }),
              batchRejectedTypes.isDisjoint(with: rejectedTypes),
              items.values.allSatisfy({ error in
            guard let cloud = error as? CKError,
                  cloud.code == .invalidArguments || cloud.code == .quotaExceeded,
                  error.userInfo[CKPartialErrorsByItemIDKey] == nil else { return false }
            let constraints = CloudKitRetryConstraints(error)
            guard constraints.isErrorGraphComplete, !constraints.blocksImmediateRetry,
                  !constraints.blocksAccountOperations, constraints.codes == [cloud.code] else { return false }
            let underlying = cloudKitUnderlyingErrors(in: error.userInfo)
            guard underlying.isComplete else { return false }
            // Production schema and quota rejections can carry a diagnostic
            // leaf under the public response (2006 for invalidArguments, 2035
            // for quotaExceeded). Never infer a rejection from that detail alone.
            let expectedProviderDetailCode = cloud.code == .invalidArguments ? 2006 : 2035
            return underlying.errors.isEmpty || (underlying.errors.count == 1
                && CloudKitRetryConstraints.isObservedProviderDetail(
                    underlying.errors[0] as NSError, expectedCode: expectedProviderDetailCode))
        }) else { return false }
        failures.merge(items) { first, _ in first }
        storageFull = storageFull || items.values.contains { $0.code == CKError.quotaExceeded.rawValue }
        recordProgress(for: progressedTypes)
        var invalidCountsByType = [String: Int]()
        for (id, error) in items where error.code == CKError.invalidArguments.rawValue {
            guard let type = recordTypesByID[id], !progressedTypes.contains(type) else { continue }
            invalidCountsByType[type, default: 0] += 1
        }
        for (type, count) in invalidCountsByType {
            let total = consecutiveZeroProgressByType[type, default: 0] + count
            consecutiveZeroProgressByType[type] = total
            if total >= Self.maximumConsecutiveZeroProgressRejectionsPerType {
                rejectedTypes.insert(type)
            }
        }
        return true
    }
}

struct HandledMutationRetryBudget {
    private(set) var attemptsByKey = [PreparedMutationRetryKey: Int]()
    private(set) var totalAttempts = 0
    private var observedRecordIDs = Set<CKRecord.ID>()

    mutating func register(
        _ key: PreparedMutationRetryKey,
        maximumPerGeneration: Int,
        maximumPerDrain: Int,
        acceptanceLookup: Bool = false
    ) throws {
        // One first observation per record is normal recovery after a lost
        // response. A repeat still consumes the drain budget even if the
        // import replaced the generation. Always enforce the generation cap.
        let firstObservation = acceptanceLookup && !observedRecordIDs.contains(key.recordID)
        guard firstObservation || totalAttempts < maximumPerDrain else {
            throw BigSyncHandledMutationRetryError.drainBudgetExceeded
        }
        let attempts = attemptsByKey[key, default: 0]
        guard attempts < maximumPerGeneration else {
            throw BigSyncHandledMutationRetryError
                .generationBudgetExceeded(key)
        }
        attemptsByKey[key] = attempts + 1
        if firstObservation {
            observedRecordIDs.insert(key.recordID)
        } else {
            totalAttempts += 1
        }
    }

    mutating func retire(_ key: PreparedMutationRetryKey) {
        attemptsByKey.removeValue(forKey: key)
    }
}

/// A short successful batch is not proof of quiescence: generation-matched
/// acknowledgement can expose a newer target journal generation. The owning
/// drain gets one more preparation turn whenever the adapter still reports
/// work; a differently-scoped or opposite-kind mutation then yields an empty
/// preparation immediately and returns to its owning phase.
func bigSyncMutationDrainShouldContinue(
    handledFailures: Int,
    completedCount: Int,
    requestedBatchSize: Int,
    adapterHasChanges: Bool
) -> Bool {
    handledFailures > 0
        || completedCount >= requestedBatchSize
        || adapterHasChanges
}

@available(iOS 15.0, macOS 12.0, watchOS 8.0, *)
extension CloudKitSynchronizer {
    @BigSyncBackgroundActor
    func validateInboundLiveResults(
        _ results: [InboundLiveResult],
        records: [CKRecord]
    ) throws {
        try ChangeRequestProcessor.validateInboundLiveResults(
            results,
            records: records
        )
    }

    @BigSyncBackgroundActor
    func validateInboundDeletionResults(
        _ results: [InboundDeletionResult],
        recordIDs: [CKRecord.ID]
    ) throws {
        try ChangeRequestProcessor.validateInboundDeletionResults(
            results,
            recordIDs: recordIDs
        )
    }

    private static let maximumHandledRecordRetries = 5
    /// A stream of continually replaced generations must not keep one drain
    /// alive forever even though every individual generation has a fresh
    /// retry allowance.
    private static let maximumHandledRetriesPerDrain = 1_000

    private func partialMutationError(
        _ failures: [CKRecord.ID: NSError]
    ) -> CKError {
        CKError(
            .partialFailure,
            userInfo: [CKPartialErrorsByItemIDKey: failures]
        )
    }

    /// Inspect returned item failures before asking CloudKit for account identity
    /// again. A returned account stop forbids that extra request; local receipt
    /// commits still use the synchronous attempt/binding fence. Other validation
    /// failures must not replace an already-known sibling retry constraint.
    @BigSyncBackgroundActor
    private func revalidateMutationResultContext(
        for attemptID: UUID,
        preserving failures: [CKRecord.ID: NSError]
    ) async throws {
        do {
            try checkSynchronizationAttempt(attemptID)
            if let context = activeRunContext { try checkRunContext(context) }
            if !failures.isEmpty {
                let constraints = CloudKitRetryConstraints(partialMutationError(failures))
                // NSError metadata is a synchronous callout. Do not use its
                // answer after it revoked the original task or account owner.
                try checkSynchronizationAttempt(attemptID)
                // A confirmed replacement revokes the entire response,
                // including siblings that succeeded under the old account.
                if constraints.containsAccountChange {
                    throw OneOffRecordZoneResetError.cloudKitAccountChanged
                }
                if constraints.blocksAccountOperations || !constraints.isErrorGraphComplete {
                    return
                }
            }
            try await revalidateActiveRunContext(for: attemptID)
        } catch {
            throw preservingSiblingMutationFailures(
                error, failedRecordIDs: [], otherFailures: failures
            )
        }
    }

    /// Every immediate retry strictly reduces the requested batch limit.
    /// An adapter may return too many records; that must not keep a drain
    /// retrying forever at the same limit. Successful pieces cannot regrow
    /// into the rejected request. No journal generation is acknowledged here.
    @BigSyncBackgroundActor
    private func retrySmallerMutationBatch(
        after error: Error,
        attemptedCount: Int,
        requestedBatchSize: Int,
        ceiling: inout Int?,
        for attemptID: UUID
    ) throws -> Bool {
        let constraints = CloudKitRetryConstraints(error)
        // Inspection must not resize or schedule work for a successor.
        try checkSynchronizationAttempt(attemptID)
        guard constraints.codes.contains(.limitExceeded),
              attemptedCount > 1,
              constraints.containsOnlySizeLimitFailures,
              !constraints.blocksImmediateRetry else {
            return false
        }
        let reduced = max(1, min(attemptedCount, requestedBatchSize) / 2)
        let nextBatchSize = min(batchSize, reduced)
        guard nextBatchSize < requestedBatchSize else { return false }
        batchSize = nextBatchSize
        ceiling = min(ceiling ?? batchSize, batchSize)
        return true
    }

    @BigSyncBackgroundActor
    func uploadRecordsUsingAsyncStore(
        adapter: ModelAdapter,
        restrictedToEntityType: String?,
        attemptID: UUID,
        priorityRejections: PrioritySaveRejections? = nil,
        completion: @Sendable @BigSyncBackgroundActor @escaping (Error?) async throws -> Void
    ) async throws {
        let operationError: Error?
        do {
            try await drainRecordUploadsUsingAsyncStore(
                adapter: adapter,
                restrictedToEntityType: restrictedToEntityType,
                attemptID: attemptID,
                priorityRejections: priorityRejections
            )
            // A final synchronous adapter observation can revoke this caller.
            try checkSynchronizationAttempt(attemptID)
            operationError = nil
        } catch {
            operationError = error
        }
        // Delivery errors belong to the caller, not to the operation just
        // completed. Never feed a throwing callback back into itself.
        try await completion(operationError)
    }

    @BigSyncBackgroundActor
    private func drainRecordUploadsUsingAsyncStore(
        adapter: ModelAdapter,
        restrictedToEntityType: String?,
        attemptID: UUID,
        priorityRejections: PrioritySaveRejections?
    ) async throws {
        var retryBudget = HandledMutationRetryBudget()
        var sizeLimitCeiling: Int?
        // Preparation stages the entire batch before we look up any older
        // submissions. A lookup hit forces re-preparation, but its fresh
        // siblings have never reached modifyRecords. Keep that fact only for
        // the exact archived candidates in this drain, never by record ID.
        var unsentSubmissions = Set<String>()
        var releasedSlots = Set<String>()
        while true {
            try checkSynchronizationAttempt(attemptID)
            let requestedBatchSize = min(batchSize, sizeLimitCeiling ?? batchSize)
            let prepared: [PreparedRecordUpload]
            if let realm = adapter as? RealmSwiftAdapter {
                let selection = try await realm.selectRecordUploads(
                    limit: requestedBatchSize, restrictedToEntityType: restrictedToEntityType,
                    allowExistingSlotFallback: true,
                    excludingRecordNames: priorityRejections?.rejectedRecordNames ?? [],
                    excludingTypes: priorityRejections?.rejectedTypes ?? [])
                try checkSynchronizationAttempt(attemptID)
                if !selection.blockedTypes.isEmpty {
                    // A pending physical delete can own the last archive slot.
                    // Drain one bounded batch through normal account, retry and
                    // receipt handling, then give the blocked saves first turn.
                    let freed = try await drainRecordDeletionsUsingAsyncStore(
                        adapter: adapter, restrictedToEntityType: nil, attemptID: attemptID,
                        freeingCapacityFor: selection.blockedTypes, previouslyReleased: releasedSlots)
                    try checkSynchronizationAttempt(attemptID)
                    guard !freed.isEmpty else { throw BigSyncRecordContractError.evidenceCapacityExceeded }
                    releasedSlots.formUnion(freed)
                    continue
                }
                prepared = selection.items
                releasedSlots.removeAll()
            } else {
                prepared = try await adapter.preparedRecordsToUpload(
                    limit: requestedBatchSize, restrictedToEntityType: restrictedToEntityType)
            }
            try checkSynchronizationAttempt(attemptID)
            guard !prepared.isEmpty else { return }
            let assetOwner = adapter as? RealmSwiftAdapter
            assetOwner?.beginUploadBatchUse()
            defer { assetOwner?.endUploadBatchUse() }
            lastUploadPerformedMutations = true
            try validatePreparedMutationRecordIDs(
                prepared.map { $0.record.recordID }, in: adapter.recordZoneID
            )
            try checkSynchronizationAttempt(attemptID)

            let uncertain = prepared.filter { item in
                guard item.requiresAcceptanceCheck else { return false }
                guard let identity = item.comparisonBase?.submissionIdentity else { return true }
                return !unsentSubmissions.contains(identity)
            }
            if !uncertain.isEmpty, let lookup = recordStore as? any CloudKitRecordFetching {
                try await revalidateActiveRunContext(for: attemptID)
                let fetched: [CKRecord.ID: Result<CKRecord, Error>]
                do {
                    fetched = try await lookup.fetchRecords(with: uncertain.map { $0.record.recordID })
                } catch {
                    try checkSynchronizationAttempt(attemptID)
                    guard try retrySmallerMutationBatch(
                        after: error, attemptedCount: uncertain.count,
                        requestedBatchSize: requestedBatchSize,
                        ceiling: &sizeLimitCeiling, for: attemptID
                    ) else { throw error }
                    try await revalidateActiveRunContext(for: attemptID, preserving: error)
                    continue
                }
                // Collect missing/malformed slots before the account await,
                // while retaining the existing fail-fast lookup import policy.
                let validatedFetched = validatedMutationResults(
                    fetched,
                    expected: uncertain.map { ($0.record.recordID, $0.record.recordType) },
                    successRecord: { $0 }
                )
                let returnedFailures = returnedMutationFailures(
                    in: validatedFetched, for: uncertain.map { $0.record.recordID }
                )
                try await revalidateMutationResultContext(
                    for: attemptID, preserving: returnedFailures
                )
                var observations = [CKRecord]()
                var lookupFailures = [CKRecord.ID: NSError]()
                for candidate in uncertain {
                    let id = candidate.record.recordID
                    guard let result = fetched[id] else {
                        lookupFailures[id] = CocoaError(.coderValueNotFound) as NSError
                        continue
                    }
                    switch result {
                    case let .success(record):
                        guard mutationResponseRecordMatches(
                            record, expectedID: id, expectedType: candidate.record.recordType
                        ) else {
                            throw preservingSiblingMutationFailures(
                                BigSyncRecordRebaseError.inconsistentReceipt(id.recordName),
                                failedRecordIDs: [id], otherFailures: returnedFailures
                            )
                        }
                        if compatibilityVersion > 0,
                           let version = record[cloudKitSynchronizerModelCompatibilityVersionKey] as? Int,
                           version > compatibilityVersion {
                            throw preservingSiblingMutationFailures(
                                SyncError.higherModelVersionFound,
                                failedRecordIDs: [id], otherFailures: returnedFailures
                            )
                        }
                        observations.append(record)
                    case let .failure(error):
                        let ns = error as NSError
                        if ns.domain != CKErrorDomain || ns.code != CKError.unknownItem.rawValue
                            || !mutationFailureAllowsImmediateRepair(ns) {
                            lookupFailures[id] = ns
                        }
                        // An unconstrained miss may retry the same candidate
                        // with its save fence. A miss carrying a delay, account
                        // stop or token recovery must retain that constraint.
                    }
                }
                if !observations.isEmpty {
                    let outcomes: [InboundLiveResult]
                    do {
                        let observedIDs = Set(observations.map(\.recordID))
                        for candidate in uncertain where observedIDs.contains(candidate.record.recordID) {
                            try retryBudget.register(.init(recordID: candidate.record.recordID,
                                generation: candidate.generation),
                                maximumPerGeneration: Self.maximumHandledRecordRetries,
                                maximumPerDrain: Self.maximumHandledRetriesPerDrain, acceptanceLookup: true)
                        }
                        synchronizationDrainDidImportChanges = true
                        outcomes = try await adapter.saveChanges(in: observations, forceSave: true)
                        try validateInboundLiveResults(outcomes, records: observations)
                        try checkSynchronizationAttempt(attemptID)
                        if let context = activeRunContext { try checkRunContext(context) }
                        let appliedRelationship = try await persistImportedChanges(for: adapter)
                        try checkSynchronizationAttempt(attemptID)
                        if appliedRelationship || InboundProcessingOutcomes(liveResults: outcomes).appliedModelChanges {
                            synchronizationDrainDidApplyModelChanges = true
                        }
                        try checkSynchronizationAttempt(attemptID)
                        if let context = activeRunContext { try checkRunContext(context) }
                        try await adapter.didFinishImport()
                        try await revalidateMutationResultContext(
                            for: attemptID, preserving: lookupFailures
                        )
                    } catch {
                        try checkSynchronizationAttempt(attemptID)
                        if let context = activeRunContext { try checkRunContext(context) }
                        throw preservingSiblingMutationFailures(
                            error, failedRecordIDs: observations.map(\.recordID),
                            otherFailures: lookupFailures
                        )
                    }
                    try requireResolvedUploadConflictOutcomes(outcomes, preservingFailures: lookupFailures)
                    priorityRejections?.recordProgress(for: observations.lazy.map(\.recordType))
                }
                if !lookupFailures.isEmpty {
                    let error = partialMutationError(lookupFailures)
                    guard try retrySmallerMutationBatch(
                        after: error, attemptedCount: uncertain.count,
                        requestedBatchSize: requestedBatchSize,
                        ceiling: &sizeLimitCeiling, for: attemptID
                    ) else { throw error }
                }
                if !observations.isEmpty || !lookupFailures.isEmpty {
                    // Without this distinction two existing records can
                    // alternate lookups until the retry budget is exhausted.
                    // Carry no CKRecords or temporary asset URLs across import.
                    let checkedIDs = Set(uncertain.map { $0.record.recordID })
                    unsentSubmissions = Set(prepared.compactMap { item in
                        checkedIDs.contains(item.record.recordID) ? nil : item.comparisonBase?.submissionIdentity
                    })
                    continue
                }
            }

            // A thrown request can have taken effect, including on a split
            // retry. Every subsequent submission must be checked again.
            unsentSubmissions.removeAll()
            let records = prepared.map(\.record)
            let generations = prepared.reduce(into: [String: String]()) {
                guard let generation = $1.generation else { return }
                $0[$1.record.recordID.recordName] = generation
            }
            logger.info(
                "QSCloudKitSynchronizer >> Uploading \(records.count) records to \(adapter.recordZoneID)"
            )
            if !didNotifyUpload.contains(adapter.recordZoneID) {
                didNotifyUpload.insert(adapter.recordZoneID)
                delegate?.synchronizerWillUploadChanges(
                    self,
                    to: adapter.recordZoneID
                )
            }

            addMetadata(to: records)
            try await revalidateActiveRunContext(for: attemptID)
            // An acceptance lookup or account check may have outlived the
            // user's permission to transmit this particular note.
            if let verifier = adapter as? any CurrentMutationValidatingAdapter {
                try verifier.validateCurrentUploadTargets(prepared)
                try checkSynchronizationAttempt(attemptID)
            }
            let mutationContext = activeRunContext
            let mutationResults: CloudKitRecordMutationResults
            do {
                mutationResults = try await recordStore.modifyRecords(
                    saving: records,
                    deleting: [],
                    savePolicy: .ifServerRecordUnchanged,
                    atomically: false
                )
            } catch {
                try checkSynchronizationAttempt(attemptID)
                guard activeRunContext == mutationContext else { throw CancellationError() }
                if let context = mutationContext {
                    try checkRunContext(context)
                    let constraints = CloudKitRetryConstraints(error)
                    try checkRunContext(context)
                    // Unexamined causes cannot authorize another account request.
                    if constraints.isErrorGraphComplete && !constraints.blocksAccountOperations {
                        try await revalidateRunContext(context, preserving: error)
                    }
                    try checkSynchronizationAttempt(attemptID)
                    try checkRunContext(context)
                    guard activeRunContext == mutationContext else { throw CancellationError() }
                }
                guard try retrySmallerMutationBatch(
                    after: error, attemptedCount: records.count,
                    requestedBatchSize: requestedBatchSize,
                    ceiling: &sizeLimitCeiling, for: attemptID
                ) else { throw error }
                // Only pure, reducible limits retry here. Account stops,
                // server delays and unrelated failures retain the outer path.
                try await revalidateActiveRunContext(for: attemptID, preserving: error)
                continue
            }
            try Task.checkCancellation()
            let saveResults = validatedMutationResults(
                mutationResults.saveResults,
                expected: records.map { ($0.recordID, $0.recordType) },
                successRecord: { $0 }
            )
            let returnedFailures = returnedMutationFailures(
                in: saveResults, for: records.map(\.recordID)
            )
            try await revalidateMutationResultContext(
                for: attemptID, preserving: returnedFailures
            )

            var savedRecords = [CKRecord]()
            var missingRecordIDs = Set<CKRecord.ID>()
            var conflictedRecordsByID = [CKRecord.ID: CKRecord]()
            var unresolvedFailures = [CKRecord.ID: NSError]()

            for record in records {
                let retryKey = PreparedMutationRetryKey(
                    recordID: record.recordID,
                    generation: generations[record.recordID.recordName]
                )
                guard let result = saveResults[record.recordID] else {
                    unresolvedFailures[record.recordID] = CocoaError(
                        .coderValueNotFound
                    ) as NSError
                    continue
                }
                switch result {
                case .success(let savedRecord):
                    retryBudget.retire(retryKey)
                    savedRecords.append(savedRecord)
                case .failure(let error):
                    let nsError = error as NSError
                    guard nsError.domain == CKErrorDomain else {
                        unresolvedFailures[record.recordID] = nsError
                        continue
                    }
                    let code = CKError.Code(rawValue: nsError.code)
                    guard code == .unknownItem || code == .serverRecordChanged,
                          mutationFailureAllowsImmediateRepair(nsError) else {
                        unresolvedFailures[record.recordID] = nsError
                        continue
                    }
                    do {
                        try retryBudget.register(
                            retryKey,
                            maximumPerGeneration:
                                Self.maximumHandledRecordRetries,
                            maximumPerDrain:
                                Self.maximumHandledRetriesPerDrain
                        )
                    } catch is BigSyncHandledMutationRetryError {
                        // Preserve the existing partial-failure contract when
                        // a handled conflict exhausts its retry budget. The
                        // prepared journal generation remains pending because
                        // no acknowledgement is sent for this record.
                        unresolvedFailures[record.recordID] = nsError
                        continue
                    }
                    if code == .unknownItem {
                        missingRecordIDs.insert(record.recordID)
                    } else if let serverRecord = nsError.userInfo[
                        CKRecordChangedErrorServerRecordKey
                    ] as? CKRecord {
                        conflictedRecordsByID[record.recordID] = serverRecord
                    } else {
                        unresolvedFailures[record.recordID] = nsError
                    }
                }
            }

            // Per-item error inspection may synchronously revoke the caller.
            // No receipt or repair may start using that retired classification.
            try checkSynchronizationAttempt(attemptID)
            if !savedRecords.isEmpty {
                do {
                    try await adapter.didUpload(
                        savedRecords: savedRecords,
                        matchingPreparedUploads: prepared
                    )
                } catch {
                    try checkSynchronizationAttempt(attemptID)
                    if let context = activeRunContext { try checkRunContext(context) }
                    throw preservingSiblingMutationFailures(
                        error, failedRecordIDs: [], otherFailures: returnedFailures
                    )
                }
                try await revalidateMutationResultContext(
                    for: attemptID, preserving: returnedFailures
                )
            }
            if !missingRecordIDs.isEmpty {
                do {
                    try await adapter.requeueMissingServerRecords(
                        Array(missingRecordIDs),
                        matchingPreparedUploads: prepared
                    )
                } catch {
                    try checkSynchronizationAttempt(attemptID)
                    if let context = activeRunContext { try checkRunContext(context) }
                    // A sibling conflict selected for later import has not
                    // been repaired when this earlier requeue fails. Keep its
                    // returned evidence; only this group's IDs receive the
                    // local reconciliation error.
                    let siblingFailures = returnedFailures.filter {
                        !missingRecordIDs.contains($0.key)
                    }
                    throw preservingSiblingMutationFailures(
                        error, failedRecordIDs: Array(missingRecordIDs),
                        otherFailures: siblingFailures
                    )
                }
                // Requeue completed. Keep unstarted sibling failures, not the
                // missing-result error whose local handling just succeeded.
                let failuresBeforeConflictImport = returnedFailures.filter {
                    !missingRecordIDs.contains($0.key)
                }
                try await revalidateMutationResultContext(
                    for: attemptID, preserving: failuresBeforeConflictImport
                )
            }
            if !conflictedRecordsByID.isEmpty {
                let conflictedRecords = Array(conflictedRecordsByID.values)
                    .sorted {
                        $0.recordID.recordName < $1.recordID.recordName
                    }
                if compatibilityVersion > 0,
                   conflictedRecords.contains(where: { record in
                       guard let version = record[
                           cloudKitSynchronizerModelCompatibilityVersionKey
                       ] as? Int else {
                           return false
                       }
                       return version > compatibilityVersion
                   }) {
                    throw preservingSiblingMutationFailures(
                        SyncError.higherModelVersionFound,
                        failedRecordIDs: conflictedRecords.map(\.recordID),
                        otherFailures: unresolvedFailures
                    )
                }
                synchronizationDrainDidImportChanges = true
                let results: [InboundLiveResult]
                do {
                    results = try await adapter.saveChanges(
                        in: conflictedRecords,
                        forceSave: true
                    )
                    // Reject revoked callers before interpreting their outcome.
                    try checkSynchronizationAttempt(attemptID)
                    try ChangeRequestProcessor.validateInboundLiveResults(
                        results,
                        records: conflictedRecords
                    )
                } catch {
                    try Task.checkCancellation()
                    try checkSynchronizationAttempt(attemptID)
                    if let context = activeRunContext { try checkRunContext(context) }
                    throw preservingSiblingMutationFailures(
                        error, failedRecordIDs: conflictedRecords.map(\.recordID),
                        otherFailures: unresolvedFailures
                    )
                }
                let quarantines = uploadConflictQuarantines(in: results)
                if quarantines.count < results.count {
                    // A quarantined record stops retries, but its imported siblings
                    // still need to persist deferred changes before the stop.
                    let failuresBeforePersistence = unresolvedFailures.merging(quarantines) { first, _ in first }
                    try await revalidateMutationResultContext(
                        for: attemptID, preserving: failuresBeforePersistence
                    )
                    do {
                        let appliedRelationship = try await persistImportedChanges(for: adapter)
                        try checkSynchronizationAttempt(attemptID)
                        if appliedRelationship || InboundProcessingOutcomes(liveResults: results).appliedModelChanges {
                            synchronizationDrainDidApplyModelChanges = true
                        }
                    } catch {
                        try Task.checkCancellation()
                        try checkSynchronizationAttempt(attemptID)
                        if let context = activeRunContext { try checkRunContext(context) }
                        throw preservingSiblingMutationFailures(
                            error, failedRecordIDs: conflictedRecords.map(\.recordID),
                            otherFailures: failuresBeforePersistence
                        )
                    }
                    try await revalidateMutationResultContext(
                        for: attemptID, preserving: failuresBeforePersistence
                    )
                }
                try requireNoUploadConflictQuarantines(
                    quarantines, preservingFailures: unresolvedFailures
                )
            }

            guard unresolvedFailures.isEmpty else {
                // Only the submitted IDs can enter unresolvedFailures. Drain
                // healthy siblings in this phase, including any rebased rows.
                if let priorityRejections {
                    // Only validated submissions whose receipt or repair
                    // completed above count as progress for their own type.
                    var recordTypesByID = [CKRecord.ID: String]()
                    var progressedTypes = Set<String>()
                    for record in records {
                        if unresolvedFailures[record.recordID] != nil {
                            recordTypesByID[record.recordID] = record.recordType
                        } else {
                            progressedTypes.insert(record.recordType)
                        }
                    }
                    if priorityRejections.deferItems(
                        unresolvedFailures,
                        recordTypesByID: recordTypesByID,
                        progressedTypes: progressedTypes
                    ) {
                        try checkSynchronizationAttempt(attemptID)
                        if priorityRejections.storageFull { return }
                        if let restrictedToEntityType, !priorityRejections.canSave(restrictedToEntityType) {
                            return
                        }
                        await Task.yield()
                        continue
                    }
                }
                let error = partialMutationError(unresolvedFailures)
                if try retrySmallerMutationBatch(
                    after: error, attemptedCount: records.count,
                    requestedBatchSize: requestedBatchSize,
                    ceiling: &sizeLimitCeiling, for: attemptID
                ) {
                    await Task.yield()
                    continue
                }
                throw error
            }

            // A completely successful batch never passes through deferItems.
            priorityRejections?.recordProgress(for: records.lazy.map(\.recordType))
            let handledFailures = missingRecordIDs.count
                + conflictedRecordsByID.count
            if sizeLimitCeiling == nil, handledFailures == 0,
               records.count >= requestedBatchSize {
                increaseBatchSize()
            }
            guard bigSyncMutationDrainShouldContinue(
                handledFailures: handledFailures,
                completedCount: records.count,
                requestedBatchSize: requestedBatchSize,
                adapterHasChanges: adapter.hasChanges
            ) else { return }
            await Task.yield()
        }
    }

    @BigSyncBackgroundActor
    func uploadDeletionsUsingAsyncStore(
        adapter: ModelAdapter,
        restrictedToEntityType: String?,
        attemptID: UUID,
        bypassRejectedSaves: Bool = false,
        completion: @Sendable @BigSyncBackgroundActor @escaping (Error?) async throws -> Void
    ) async throws {
        let operationError: Error?
        do {
            _ = try await drainRecordDeletionsUsingAsyncStore(
                adapter: adapter,
                restrictedToEntityType: restrictedToEntityType,
                attemptID: attemptID,
                bypassRejectedSaves: bypassRejectedSaves
            )
            // A final synchronous adapter observation can revoke this caller.
            try checkSynchronizationAttempt(attemptID)
            operationError = nil
        } catch {
            operationError = error
        }
        // Delivery errors belong to the caller, not to the operation just
        // completed. Never feed a throwing callback back into itself.
        try await completion(operationError)
    }

    private struct CheckedDeletions {
        let prepared: [PreparedRecordDeletion]
        var admittedRecords = [CKRecord.ID: CKRecord]()
        var quarantined = [String]()
        var settledSubmissionIdentities = Set<String>()

        func reportQuarantines() throws {
            if !quarantined.isEmpty {
                throw BigSyncSemanticUploadConflictError(recordNames: quarantined.sorted())
            }
        }
    }

    @BigSyncBackgroundActor
    private func checkDeletionIdentities(
        _ prepared: [PreparedRecordDeletion], adapter: ModelAdapter, attemptID: UUID
    ) async throws -> CheckedDeletions {
        let guarded = prepared.filter { $0.identityRecordType != nil }
        guard !guarded.isEmpty else { return .init(prepared: prepared) }
        guard let lookup = recordStore as? any CloudKitRecordFetching,
              let verifier = adapter as? any CurrentMutationValidatingAdapter else {
            throw BigSyncSemanticAdmissionUnavailable(entityType: guarded[0].identityRecordType ?? "")
        }
        // An offline create followed by a local delete may have never seen
        // the record occupying its shortened key. Check the actual payload
        // before sending an ID. CloudKit does not offer a conditional delete.
        let ids = guarded.map(\.recordID)
        try await revalidateActiveRunContext(for: attemptID)
        let fetched = try await lookup.fetchRecords(with: ids)
        try checkSynchronizationAttempt(attemptID)
        let results = validatedMutationResults(fetched,
            expected: guarded.map { ($0.recordID, $0.identityRecordType) }, successRecord: { $0 })
        let failures = returnedMutationFailures(in: results, for: ids)
        try await revalidateMutationResultContext(for: attemptID, preserving: failures)
        var missing = Set<CKRecord.ID>()
        var live = [CKRecord]()
        var unresolved = [CKRecord.ID: NSError]()
        for id in ids {
            guard let result = results[id] else { throw CocoaError(.coderValueNotFound) }
            switch result {
            case .success(let record):
                if compatibilityVersion > 0,
                   let version = record[cloudKitSynchronizerModelCompatibilityVersionKey] as? Int,
                   version > compatibilityVersion {
                    unresolved[id] = SyncError.higherModelVersionFound as NSError
                } else {
                    live.append(record)
                }
            case .failure(let error):
                let ns = error as NSError
                if ns.domain == CKErrorDomain, ns.code == CKError.unknownItem.rawValue,
                   mutationFailureAllowsImmediateRepair(ns) {
                    missing.insert(id)
                } else {
                    unresolved[id] = ns
                }
            }
        }
        try checkSynchronizationAttempt(attemptID)
        guard unresolved.isEmpty else { throw partialMutationError(unresolved) }
        var quarantined = Set<CKRecord.ID>()
        var admittedRecords = [CKRecord.ID: CKRecord]()
        if !live.isEmpty {
            // The deleted-locally branch performs semantic admission and
            // persists collisions in the usual account-scoped quarantine.
            let matches = guarded.filter { !missing.contains($0.recordID) }
            try verifier.validateCurrentDeletionTargets(matches, admittedRecords: nil)
            try checkSynchronizationAttempt(attemptID)
            let outcomes = try await adapter.saveChanges(in: live, forceSave: false)
            try checkSynchronizationAttempt(attemptID)
            try validateInboundLiveResults(outcomes, records: live)
            for (index, outcome) in outcomes.enumerated() {
                let item = matches[index]
                if case .quarantined = outcome.disposition {
                    quarantined.insert(item.recordID)
                    continue
                }
                guard case let .preservedPendingLocal(generation) = outcome.disposition,
                      generation == item.generation else {
                    throw RealmSwiftInboundTargetChangedError(recordName: item.recordID.recordName)
                }
                admittedRecords[item.recordID] = live[index]
            }
        }
        var settledSubmissionIdentities = Set<String>()
        if !missing.isEmpty {
            // A miss settles only the prepared generation. Sending an ID for
            // an empty slot could erase a peer created after the lookup.
            try await revalidateActiveRunContext(for: attemptID)
            try await adapter.didDelete(recordIDs: ids.filter(missing.contains), matchingPreparedDeletions: prepared)
            try checkSynchronizationAttempt(attemptID)
            settledSubmissionIdentities = Set(prepared.compactMap {
                missing.contains($0.recordID) ? $0.evidence?.submissionIdentity : nil
            })
        }
        return .init(prepared: prepared.filter { !missing.contains($0.recordID) && !quarantined.contains($0.recordID) },
                     admittedRecords: admittedRecords,
                     quarantined: quarantined.map(\.recordName),
                     settledSubmissionIdentities: settledSubmissionIdentities)
    }

    @BigSyncBackgroundActor
    private func drainRecordDeletionsUsingAsyncStore(
        adapter: ModelAdapter,
        restrictedToEntityType: String?,
        attemptID: UUID,
        bypassRejectedSaves: Bool = false,
        freeingCapacityFor blockedTypes: Set<String> = [],
        previouslyReleased: Set<String> = []
    ) async throws -> Set<String> {
        var retryBudget = HandledMutationRetryBudget()
        var sizeLimitCeiling: Int?
        while true {
            try checkSynchronizationAttempt(attemptID)
            let requestedBatchSize = min(batchSize, sizeLimitCeiling ?? batchSize)
            let selected: [PreparedRecordDeletion]
            if bypassRejectedSaves || !blockedTypes.isEmpty, let realm = adapter as? RealmSwiftAdapter {
                // A superseded acknowledgement can leave its slot in place.
                // Skip that identity before counting against the batch limit.
                selected = try await realm.selectRecordDeletions(
                    limit: requestedBatchSize,
                    restrictedToEntityType: blockedTypes.isEmpty ? restrictedToEntityType : nil,
                    freeingCapacityFor: blockedTypes,
                    excludingSubmissions: previouslyReleased, bypassRejectedSaves: bypassRejectedSaves)
                try checkSynchronizationAttempt(attemptID)
            } else {
                selected = try await adapter.preparedRecordDeletions(
                    limit: requestedBatchSize, restrictedToEntityType: restrictedToEntityType)
            }
            try checkSynchronizationAttempt(attemptID)
            guard !selected.isEmpty else { return [] }
            lastUploadPerformedMutations = true

            try validatePreparedMutationRecordIDs(selected.map(\.recordID), in: adapter.recordZoneID)
            try checkSynchronizationAttempt(attemptID)
            let checked: CheckedDeletions
            do {
                checked = try await checkDeletionIdentities(selected, adapter: adapter, attemptID: attemptID)
            } catch {
                try checkSynchronizationAttempt(attemptID)
                guard try retrySmallerMutationBatch(
                    after: error, attemptedCount: selected.count, requestedBatchSize: requestedBatchSize,
                    ceiling: &sizeLimitCeiling, for: attemptID
                ) else { throw error }
                try await revalidateActiveRunContext(for: attemptID, preserving: error)
                continue
            }
            try checkSynchronizationAttempt(attemptID)
            let prepared = checked.prepared
            guard !prepared.isEmpty else {
                try checked.reportQuarantines()
                if !blockedTypes.isEmpty, !checked.settledSubmissionIdentities.isEmpty {
                    return checked.settledSubmissionIdentities
                }
                continue
            }
            let recordIDs = prepared.map(\.recordID)
            let generations = prepared.reduce(into: [String: String]()) {
                guard let generation = $1.generation else { return }
                $0[$1.recordID.recordName] = generation
            }
            try await revalidateActiveRunContext(for: attemptID)
            if let verifier = adapter as? any CurrentMutationValidatingAdapter {
                try verifier.validateCurrentDeletionTargets(prepared, admittedRecords: checked.admittedRecords)
                try checkSynchronizationAttempt(attemptID)
            }
            let mutationContext = activeRunContext
            let mutationResults: CloudKitRecordMutationResults
            do {
                mutationResults = try await recordStore.modifyRecords(
                    saving: [],
                    deleting: recordIDs,
                    savePolicy: .ifServerRecordUnchanged,
                    atomically: false
                )
            } catch {
                try checkSynchronizationAttempt(attemptID)
                guard activeRunContext == mutationContext else { throw CancellationError() }
                if let context = mutationContext {
                    try checkRunContext(context)
                    let constraints = CloudKitRetryConstraints(error)
                    try checkRunContext(context)
                    // Unexamined causes cannot authorize another account request.
                    if constraints.isErrorGraphComplete && !constraints.blocksAccountOperations {
                        try await revalidateRunContext(context, preserving: error)
                    }
                    try checkSynchronizationAttempt(attemptID)
                    try checkRunContext(context)
                    guard activeRunContext == mutationContext else { throw CancellationError() }
                }
                guard try retrySmallerMutationBatch(
                    after: error, attemptedCount: recordIDs.count,
                    requestedBatchSize: requestedBatchSize,
                    ceiling: &sizeLimitCeiling, for: attemptID
                ) else { throw error }
                // Only pure, reducible limits retry here. Account stops,
                // server delays and unrelated failures retain the outer path.
                try await revalidateActiveRunContext(for: attemptID, preserving: error)
                continue
            }
            try Task.checkCancellation()
            // Generic deletion preparation carries no record type. The
            // adapter retains that model-specific check; ID and zone must
            // already match before any metadata-rebase call is dispatched.
            let deleteResults = validatedMutationResults(
                mutationResults.deleteResults,
                expected: recordIDs.map { ($0, nil) },
                successRecord: { _ in nil }
            )
            let returnedFailures = returnedMutationFailures(
                in: deleteResults, for: recordIDs
            )
            try await revalidateMutationResultContext(
                for: attemptID, preserving: returnedFailures
            )

            var acknowledged = [CKRecord.ID]()
            var acknowledgedConstraints = [CKRecord.ID: NSError]()
            var conflictedRecordsByID = [CKRecord.ID: CKRecord]()
            var unresolvedFailures = [CKRecord.ID: NSError]()
            for recordID in recordIDs {
                let retryKey = PreparedMutationRetryKey(
                    recordID: recordID,
                    generation: generations[recordID.recordName]
                )
                guard let result = deleteResults[recordID] else {
                    unresolvedFailures[recordID] = CocoaError(
                        .coderValueNotFound
                    ) as NSError
                    continue
                }
                switch result {
                case .success:
                    retryBudget.retire(retryKey)
                    acknowledged.append(recordID)
                case .failure(let error):
                    let nsError = error as NSError
                    if nsError.domain == CKErrorDomain,
                       nsError.code == CKError.unknownItem.rawValue {
                        retryBudget.retire(retryKey)
                        acknowledged.append(recordID)
                        if !mutationFailureAllowsImmediateRepair(nsError) {
                            acknowledgedConstraints[recordID] = nsError
                        }
                    } else if nsError.domain == CKErrorDomain,
                              nsError.code == CKError.serverRecordChanged.rawValue,
                              mutationFailureAllowsImmediateRepair(nsError),
                              let serverRecord = nsError.userInfo[
                                  CKRecordChangedErrorServerRecordKey
                              ] as? CKRecord {
                        do {
                            try retryBudget.register(
                                retryKey,
                                maximumPerGeneration:
                                    Self.maximumHandledRecordRetries,
                                maximumPerDrain:
                                    Self.maximumHandledRetriesPerDrain
                            )
                        } catch is BigSyncHandledMutationRetryError {
                            // Keep the tombstone pending and surface a normal
                            // partial failure once this generation cannot be
                            // safely rebased any further.
                            unresolvedFailures[recordID] = nsError
                            continue
                        }
                        conflictedRecordsByID[recordID] = serverRecord
                    } else {
                        unresolvedFailures[recordID] = nsError
                    }
                }
            }

            // Classification is callback-bearing even though it cannot await.
            try checkSynchronizationAttempt(attemptID)
            if !acknowledged.isEmpty {
                // Selecting a conflict for repair does not resolve it. Until
                // metadata rebasing finishes, every unacknowledged result must
                // survive a sibling receipt constraint or account-check failure.
                let acknowledgedIDs = Set(acknowledged)
                let failuresBeforeRepair = returnedFailures.filter {
                    !acknowledgedIDs.contains($0.key)
                }
                do {
                    try await adapter.didDelete(
                        recordIDs: acknowledged,
                        matchingPreparedDeletions: prepared
                    )
                } catch {
                    try checkSynchronizationAttempt(attemptID)
                    if let context = activeRunContext { try checkRunContext(context) }
                    // unknownItem is an idempotent success for deletion; do not
                    // put those IDs back into the failed-item dictionary.
                    let failure = preservingSiblingMutationFailures(
                        error, failedRecordIDs: [], otherFailures: failuresBeforeRepair
                    )
                    throw preservingAcknowledgedDeletionConstraints(
                        failure, constraints: acknowledgedConstraints
                    ) ?? failure
                }
                try checkSynchronizationAttempt(attemptID)
                if let context = activeRunContext { try checkRunContext(context) }
                // Stop before any extra account request or metadata repair.
                // These IDs were acknowledged, so they are not failed items.
                if !acknowledgedConstraints.isEmpty,
                   let failure = preservingAcknowledgedDeletionConstraints(
                    failuresBeforeRepair.isEmpty ? nil : partialMutationError(failuresBeforeRepair),
                    constraints: acknowledgedConstraints
                ) {
                    throw failure
                }
                try await revalidateMutationResultContext(
                    for: attemptID, preserving: failuresBeforeRepair
                )
            }
            if !conflictedRecordsByID.isEmpty {
                // Reject deletion rebase against a record authored by an
                // incompatible newer client rather than overwriting/deleting it.
                if compatibilityVersion > 0,
                   conflictedRecordsByID.values.contains(where: { record in
                       let version = record[cloudKitSynchronizerModelCompatibilityVersionKey] as? Int ?? 0
                       return version > compatibilityVersion
                   }) {
                    throw preservingSiblingMutationFailures(
                        SyncError.higherModelVersionFound,
                        failedRecordIDs: Array(conflictedRecordsByID.keys),
                        otherFailures: unresolvedFailures
                    )
                }
                // Rebase only server system fields before retrying the local
                // tombstone. Applying inbound model values here would either
                // overwrite the local delete or be (correctly) ignored by a
                // local-wins importer, leaving stale conflict metadata.
                do {
                    try await adapter.rebasePendingDeletionMetadata(
                        using: Array(conflictedRecordsByID.values),
                        matchingPreparedGenerations: generations
                    )
                } catch {
                    try checkSynchronizationAttempt(attemptID)
                    if let context = activeRunContext { try checkRunContext(context) }
                    throw preservingSiblingMutationFailures(
                        error, failedRecordIDs: Array(conflictedRecordsByID.keys),
                        otherFailures: unresolvedFailures
                    )
                }
                try await revalidateMutationResultContext(
                    for: attemptID, preserving: unresolvedFailures
                )
            }
            guard unresolvedFailures.isEmpty else {
                let error = partialMutationError(unresolvedFailures)
                if try retrySmallerMutationBatch(
                    after: error, attemptedCount: recordIDs.count,
                    requestedBatchSize: requestedBatchSize,
                    ceiling: &sizeLimitCeiling, for: attemptID
                ) {
                    await Task.yield()
                    continue
                }
                throw error
            }
            try checked.reportQuarantines()
            if !blockedTypes.isEmpty {
                let ids = Set(acknowledged)
                var released = checked.settledSubmissionIdentities
                for item in prepared where ids.contains(item.recordID) {
                    if let identity = item.evidence?.submissionIdentity {
                        released.insert(identity)
                    }
                }
                if !released.isEmpty {
                    return released
                }
            }
            let handledFailures = conflictedRecordsByID.count
            if sizeLimitCeiling == nil, handledFailures == 0,
               recordIDs.count >= requestedBatchSize {
                increaseBatchSize()
            }
            guard bigSyncMutationDrainShouldContinue(
                handledFailures: handledFailures,
                completedCount: recordIDs.count,
                requestedBatchSize: requestedBatchSize,
                adapterHasChanges: adapter.hasChanges
            ) else { return [] }
            await Task.yield()
        }
    }
}
