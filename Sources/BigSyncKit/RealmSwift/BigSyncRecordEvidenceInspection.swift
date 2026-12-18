import CloudKit
import Foundation
import RealmSwift

/// Shared read-only inspection for terminal admission, publication recovery and
/// external inventory audits. An empty journal is not evidence of no debt.
struct BigSyncRecordEvidenceInspection: Sendable {
    var unresolvedSubmissionCount = 0
    var acceptedBaselineCount = 0
    var invalidatedBaselineCount = 0
    var resolvedPreservationReceiptCount = 0
    var issues = [String]()

    var hasSubmissionDebt: Bool { unresolvedSubmissionCount != 0 }
    var isConsistent: Bool { issues.isEmpty }
}

public struct BigSyncComparisonEvidenceError: Error, LocalizedError, Sendable {
    public let issues: [String]
    public var errorDescription: String? {
        "Synchronization comparison evidence is inconsistent: " + issues.joined(separator: ", ")
    }
}

final class BigSyncEvidenceInspectionCache: @unchecked Sendable {
    private let lock = NSLock()
    private var versions = [ObjectIdentifier: UInt64]()
    private var entries = [ObjectIdentifier: [BigSyncRecordRebaseContext: (version: UInt64, result: BigSyncRecordEvidenceInspection)]]()

    func bump(_ identity: ObjectIdentifier) {
        lock.withLock {
            versions[identity, default: 0] &+= 1
            entries.removeValue(forKey: identity)
        }
    }

    func version(for identity: ObjectIdentifier) -> UInt64 {
        lock.withLock { versions[identity, default: 0] }
    }

    func cached(for identity: ObjectIdentifier, context: BigSyncRecordRebaseContext, version: UInt64) -> BigSyncRecordEvidenceInspection? {
        lock.withLock {
            guard let entry = entries[identity]?[context],
                  entry.version == version,
                  entry.result.isConsistent,
                  !entry.result.hasSubmissionDebt else {
                return nil
            }
            return entry.result
        }
    }

    func store(_ result: BigSyncRecordEvidenceInspection, for identity: ObjectIdentifier, context: BigSyncRecordRebaseContext, version: UInt64) {
        lock.withLock {
            guard versions[identity, default: 0] == version else { return }
            entries[identity, default: [:]][context] = (version: version, result: result)
        }
    }

    func clear() {
        lock.withLock {
            versions.removeAll()
            entries.removeAll()
        }
    }
}

extension RealmSwiftAdapter {
    /// Synchronously invalidate cached evidence inspection for a target Realm
    /// handle. Realm's `observe` callback fires asynchronously after the
    /// adapter's own writes or explicit refreshes, so callers performing target
    /// writes/refreshes must bump the handle version immediately to ensure
    /// subsequent `inspectRecordEvidenceCached` checks in the same sync pass
    /// never reuse a stale result when `liveRealm.refresh()` returns `false`.
    @BigSyncBackgroundActor
    func invalidateEvidenceInspectionCache(for liveRealm: Realm) {
        let nativeIdentity = ObjectIdentifier(ObjectiveCSupport.convert(object: liveRealm))
        evidenceInspectionCache.bump(nativeIdentity)
    }

    @BigSyncBackgroundActor
    func refreshTargetRealmPreservingEvidenceCache(_ targetRealm: Realm) async {
        if await targetRealm.asyncRefresh() {
            invalidateEvidenceInspectionCache(for: targetRealm)
        }
    }

    @BigSyncBackgroundActor
    @discardableResult
    func writeTargetRealmPreservingEvidenceCache<Result>(
        _ targetRealm: Realm,
        _ operation: () throws -> Result
    ) async throws -> Result {
        defer { invalidateEvidenceInspectionCache(for: targetRealm) }
        return try await targetRealm.asyncWritePreservingOwnership {
            defer { invalidateEvidenceInspectionCache(for: targetRealm) }
            return try operation()
        }
    }

    /// Cached terminal-boundary evidence inspection keyed by target Realm handle
    /// version + rebase context. Any write to the target Realm (local, adapter, or
    /// external) invalidates the handle version synchronously via Realm's
    /// notification callback or `realm.refresh()`, so corruptions are always
    /// detected on the next check while repeated checks on an unchanged Realm
    /// are O(1).
    @BigSyncBackgroundActor
    func inspectRecordEvidenceCached(
        in liveRealm: Realm,
        context: BigSyncRecordRebaseContext
    ) throws -> (inspection: BigSyncRecordEvidenceInspection, committedRealm: Realm) {
        let nativeIdentity = ObjectIdentifier(ObjectiveCSupport.convert(object: liveRealm))
        let cache = evidenceInspectionCache
        if targetRealmEvidenceVersionTokens[nativeIdentity] == nil,
           !liveRealm.isFrozen,
           !BigSyncRealmConfiguration.facts(for: liveRealm).readOnly {
            targetRealmEvidenceVersionTokens[nativeIdentity] = liveRealm.observe { _, _ in
                cache.bump(nativeIdentity)
            }
        }
        var didAdvance = false
        if !liveRealm.isFrozen && !liveRealm.isInWriteTransaction {
            didAdvance = liveRealm.refresh()
        }
        if didAdvance || liveRealm.isInWriteTransaction {
            cache.bump(nativeIdentity)
        }
        let version = cache.version(for: nativeIdentity)
        let committedRealm = liveRealm.freeze()
        if !didAdvance,
           !liveRealm.isInWriteTransaction,
           targetRealmEvidenceVersionTokens[nativeIdentity] != nil,
           let cached = cache.cached(for: nativeIdentity, context: context, version: version) {
            return (cached, committedRealm)
        }
        let result = try inspectRecordEvidence(in: committedRealm, context: context)
        if !liveRealm.isInWriteTransaction,
           result.isConsistent,
           !result.hasSubmissionDebt,
           targetRealmEvidenceVersionTokens[nativeIdentity] != nil {
            cache.store(result, for: nativeIdentity, context: context, version: version)
        }
        return (result, committedRealm)
    }

    /// An explicit context also permits restoration inspection before adapter
    /// activation. Do not infer a namespace from all rows in a shared Realm.
    @BigSyncBackgroundActor
    func inspectRecordEvidence(
        in realm: Realm, context: BigSyncRecordRebaseContext
    ) throws -> BigSyncRecordEvidenceInspection {
        var result = BigSyncRecordEvidenceInspection()
        guard BigSyncRecordBaseline.isEnabled(in: realm) else { return result }
        let schemaNames = BigSyncRealmConfiguration.facts(for: realm).schemaNames
        let registeredContracts = modelTypes.filter {
            !excludedClassNames.contains($0.key)
                && schemaNames.contains($0.key)
                && $0.value is BigSyncRecordContractProviding.Type
        }
        guard schemaNames.contains(BigSyncRecordSubmission.className()),
              schemaNames.contains(BigSyncPendingMutation.className()),
              schemaNames.contains(BigSyncRecordConflict.className()) else {
            if !registeredContracts.isEmpty { result.issues.append("comparison-evidence-schema-missing") }
            return result
        }
        // Compile the default contract once per type for this immutable
        // inspection. Keep dynamic field exclusions tied to each live value.
        var contracts = [String: BigSyncCompiledRecordContract]()
        func compiledContract(_ type: Object.Type, entityType: String) throws -> BigSyncCompiledRecordContract? {
            if let contract = contracts[entityType] { return contract }
            let contract = try BigSyncCompiledRecordContract.compile(type)
            contracts[entityType] = contract
            return contract
        }
        func ownedType(for name: String) -> (String, Object.Type)? {
            guard let separator = name.firstIndex(of: ".") else { return nil }
            let entityType = String(name[..<separator])
            guard let type = registeredContracts[entityType] else { return nil }
            return (entityType, type)
        }
        func eligible(_ mutation: BigSyncPendingMutation, entityType: String) -> Bool {
            mutation.entityType == entityType
                && mutation.replicaBindingGenerationIdentifier == context.binding
                && (accountScopePropertyByClassName[entityType] == nil
                    || mutation.accountScopeIdentifier == context.account)
        }
        func target(_ name: String, type: Object.Type, entityType: String) -> Object? {
            guard let id = getObjectIdentifier(recordName: name, entityType: entityType),
                  let object = realm.object(ofType: type, forPrimaryKey: id) else { return nil }
            if let accountProperty = accountScopePropertyByClassName[entityType],
               object[accountProperty] as? String != context.account { return nil }
            return object
        }
        for baseline in realm.objects(BigSyncRecordBaseline.self).where({ $0.namespace == context.namespace }) {
            let name = baseline.recordName
            guard let (entityType, type) = ownedType(for: name) else { continue }
            if baseline.isComparisonInvalidated {
                result.invalidatedBaselineCount += 1
                if baseline.revision.isEmpty || baseline.fields.count != 0
                    || baseline.acceptedSystemFields != nil || baseline.serverChangeTag != nil {
                    result.issues.append("invalidated-comparison-evidence-inconsistent:\(name)")
                }
                // A fence may outlive a physically deleted note. It is not
                // missing-object debt and never grants mutation authority.
                // A live recreation, however, still needs its journal until
                // a server observation has installed an accepted comparison.
                if let object = target(name, type: type, entityType: entityType),
                   !BigSyncRecordLifecycle.isPhysicalDeletion(object) {
                    let mutation = realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)
                    if mutation.map({ eligible($0, entityType: entityType) }) != true {
                        result.issues.append("invalidated-comparison-unexplained-live-target:\(name)")
                    }
                }
                continue
            }
            result.acceptedBaselineCount += 1
            do {
                guard let compiled = try compiledContract(type, entityType: entityType),
                      !baseline.schemaSignature.isEmpty,
                      !baseline.revision.isEmpty,
                      let systemFields = baseline.acceptedSystemFields else {
                    result.issues.append("accepted-comparison-identity-inconsistent:\(name)")
                    continue
                }
                let recordID = CKRecord.ID(recordName: name, zoneID: recordZoneID)
                let template = try BigSyncRecordPayload.record(systemFields: systemFields)
                guard template.recordID == recordID, template.recordType == entityType,
                      template.recordChangeTag == baseline.serverChangeTag,
                      template.allKeys().isEmpty else {
                    result.issues.append("accepted-comparison-representation-inconsistent:\(name)")
                    continue
                }
                guard let object = target(name, type: type, entityType: entityType),
                      !BigSyncRecordLifecycle.isPhysicalDeletion(object) else {
                    result.issues.append("accepted-comparison-target-missing:\(name)")
                    continue
                }
                // A non-empty valid SHA-256 baseline signature from an earlier
                // app/contract schema remains unusable as a three-way comparison
                // ancestor (enforced in applyRecordRebase), but must not brick
                // terminal sync completion across upgrades for unchanged synced
                // records. Malformed/corrupt non-hex signatures still fail audit.
                guard compiled.acceptsBaselineSignature(baseline.schemaSignature) else {
                    if !BigSyncCompiledRecordContract.isValidHexSignature(baseline.schemaSignature) {
                        result.issues.append("accepted-comparison-representation-inconsistent:\(name)")
                    }
                    continue
                }
                let properties = BigSyncRecordFingerprint.properties(of: object)
                let expectedKeys = Set(properties.map(\.name))
                let digests = try baseline.checkedFieldDigests()
                guard Set(digests.keys) == expectedKeys,
                      digests.values.allSatisfy({ $0.count == 32 }) else {
                    result.issues.append("accepted-comparison-representation-inconsistent:\(name)")
                    continue
                }
                let mutation = realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)
                if mutation.map({ eligible($0, entityType: entityType) }) != true,
                   try BigSyncRecordFingerprint.fields(of: object, properties: properties) != digests {
                    result.issues.append("accepted-comparison-unexplained-local-value:\(name)")
                }
            } catch {
                result.issues.append("accepted-comparison-undecodable:\(name)")
            }
        }
        for submission in realm.objects(BigSyncRecordSubmission.self).where({ $0.namespace == context.namespace }) {
            let name = submission.recordName
            result.unresolvedSubmissionCount += 1
            guard let (entityType, type) = ownedType(for: name) else {
                result.issues.append("active-submission-unknown-contract:\(name)")
                continue
            }
            let mutation = realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)
            if mutation.map({ eligible($0, entityType: entityType) }) != true {
                result.issues.append("orphaned-active-submission:\(name)")
            }
            do {
                guard let compiled = try compiledContract(type, entityType: entityType) else {
                    result.issues.append("active-submission-representation-inconsistent:\(name)")
                    continue
                }
                guard submission.id == BigSyncRecordPayload.identity([context.namespace, name]),
                      !submission.generation.isEmpty else {
                    result.issues.append("active-submission-representation-inconsistent:\(name)")
                    continue
                }
                guard compiled.acceptsBaselineSignature(submission.schemaSignature) else {
                    if !BigSyncCompiledRecordContract.isValidHexSignature(submission.schemaSignature) {
                        result.issues.append("active-submission-representation-inconsistent:\(name)")
                    }
                    continue
                }
                _ = try validatedSubmissionRecord(submission,
                    recordID: .init(recordName: name, zoneID: recordZoneID), type: type, context: context)
                let rawBase = realm.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name)
                let base = rawBase.flatMap {
                    ($0.namespace == context.namespace || ($0.isComparisonInvalidated && $0.namespace.isEmpty))
                        ? $0 : nil
                }
                if submission.comparisonRevision != base?.revision,
                   !(base?.isComparisonInvalidated == true
                     && target(name, type: type, entityType: entityType).map(BigSyncRecordLifecycle.isPhysicalDeletion) == true
                     && mutation.map({ eligible($0, entityType: entityType) }) == true) {
                    result.issues.append("active-submission-comparison-superseded:\(name)")
                }
            } catch {
                result.issues.append("active-submission-representation-inconsistent:\(name)")
            }
            // Staged V1 and journal V2 are legitimate until V1 is resolved.
        }
        result.resolvedPreservationReceiptCount = realm.objects(BigSyncRecordConflict.self)
            .where { $0.isResolved && $0.isPreservationReceipt }
            .reduce(into: 0) { count, row in
                if row.namespace == context.namespace, registeredContracts[row.entityType] != nil {
                    count += 1
                }
            }
        return result
    }
}
