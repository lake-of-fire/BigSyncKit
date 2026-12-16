import CloudKit
import Foundation
import RealmSwift

extension BigSyncRecordRebaseContext {
    func ownsArchive(namespace candidate: String) -> Bool {
        if candidate.utf8.elementsEqual(namespace.utf8) { return true }
        // Only the transport builder creates a binding-independent prefix.
        // It is length-framed through the zone. Require exactly one complete
        // non-empty binding component after it, including for non-ASCII IDs.
        guard !preservationNamespace.isEmpty, preservationNamespace != namespace,
              candidate.utf8.starts(with: preservationNamespace.utf8) else { return false }
        let suffix = candidate.utf8.dropFirst(preservationNamespace.utf8.count)
        guard let colon = suffix.firstIndex(of: 58) else { return false }
        let count = suffix[suffix.index(after: colon)...].count
        return count > 0 && suffix[..<colon].elementsEqual(String(count).utf8)
    }
}

/// The journal generation and baseline can both stay unchanged when the
/// server delivers a second candidate. Keep every payload for export, but
/// only one archive per record can authorize a user decision.
enum BigSyncConflictReview {
    private static func precedes(_ lhs: BigSyncRecordConflict, _ rhs: BigSyncRecordConflict) -> Bool {
        // IDs break timestamp ties in pre-upgrade archives deterministically.
        lhs.createdAt == rhs.createdAt ? lhs.id < rhs.id : lhs.createdAt < rhs.createdAt
    }

    static func currentRows(in realm: Realm, namespace: String) -> [BigSyncRecordConflict] {
        var rows = [String: BigSyncRecordConflict]()
        for row in realm.objects(BigSyncRecordConflict.self).where({
            $0.namespace == namespace && !$0.isResolved && !$0.isPreservationReceipt
        }) {
            if let existing = rows[row.recordName], !precedes(existing, row) { continue }
            rows[row.recordName] = row
        }
        return Array(rows.values)
    }

    static func current(in realm: Realm, namespace: String, name: String) -> BigSyncRecordConflict? {
        realm.objects(BigSyncRecordConflict.self).where {
            $0.recordName == name && $0.namespace == namespace && !$0.isResolved && !$0.isPreservationReceipt
        }.max(by: precedes)
    }

    /// Only present selected user-facing values. Never dump record fields,
    /// transport identifiers, opaque assets or serialized collections.
    static func details(_ record: CKRecord) -> [String] {
        var result = [String]()
        if let value = record["fractionalCompletion"] as? NSNumber, value.doubleValue.isFinite {
            result.append(value.doubleValue.formatted(.percent.precision(.fractionLength(0...2))) + " complete")
        }
        for (key, unit) in [("wordsRead", "words read"), ("charactersRead", "characters read"),
                            ("stableSentenceCount", "sentences"), ("stableSegmentCount", "segments")] {
            let raw = record[key]
            if let count = (raw as? NSNumber)?.int64Value ?? BigSyncStringEncodedIntegerCodec.decode(raw) {
                result.append(count.formatted() + " " + unit)
            }
        }
        if let duration = record["activeDuration"] as? NSNumber, duration.doubleValue.isFinite {
            result.append(duration.doubleValue.formatted(.number.precision(.fractionLength(0...1))) + " seconds active")
        }
        if let finished = BigSyncCloudKitBooleanCodec.decode(record["articleMarkedAsFinished"]) {
            result.append(finished ? "Finished" : "Unfinished")
        }
        if let done = BigSyncCloudKitBooleanCodec.decode(record["isDone"]) {
            result.append(done ? "Done" : "Open")
        }
        if let date = record["modifiedAt"] as? Date {
            result.append("Updated " + date.formatted(date: .abbreviated, time: .standard))
        }
        return result
    }

    static func nextDate(in realm: Realm, namespace: String, name: String) -> Date {
        guard let previous = current(in: realm, namespace: namespace, name: name) else { return Date() }
        // A clock adjustment or two records in the same tick cannot make an
        // older review current again. Redelivery reuses its immutable row.
        return max(Date(), previous.createdAt.addingTimeInterval(0.001))
    }
}

extension RealmSwiftAdapter {
    func conflictLifetimes(local: CKRecord, incoming: CKRecord,
        policy: BigSyncRecordRebasePolicy?) -> (local: String?, incoming: String?) {
        guard case let .lifetimeBundle(field, _) = policy else { return (nil, nil) }
        return (local[field] as? String, incoming[field] as? String)
    }

    func requiredLifecycleChoice(lifetimes: (local: String?, incoming: String?)) throws
        -> BigSyncRecordConflictChoice? {
        guard lifetimes.local != lifetimes.incoming,
              let incoming = try BigSyncLifetimeID.prefersIncoming(local: lifetimes.local,
                  incoming: lifetimes.incoming) else { return nil }
        return incoming ? .useIncoming : .keepLocal
    }

    @BigSyncBackgroundActor
    public func unresolvedRecordConflicts() throws -> [BigSyncRecordConflictSnapshot] {
        guard let context = recordRebaseContext else { return [] }
        var result = [BigSyncRecordConflictSnapshot]()
        var seen = Set<String>()
        for realm in realmProvider?.targetReaderRealms ?? [] {
            guard BigSyncRealmConfiguration.facts(for: realm).hasConflicts else {
                continue
            }
            let snapshot = committedRealmReadSnapshot(in: realm)
            for row in BigSyncConflictReview.currentRows(in: snapshot, namespace: context.namespace)
                where seen.insert(row.id).inserted {
                let local = try BigSyncRecordPayload.decode(row.localPayload)
                let incoming = try BigSyncRecordPayload.decode(row.incomingPayload)
                let type = realmObjectClass(name: row.entityType)
                let policy = type.flatMap { $0 as? BigSyncRecordContractProviding.Type }?.bigSyncRecordContract.policy
                let lifetimes = conflictLifetimes(local: local, incoming: incoming, policy: policy)
                result.append(.init(id: row.id, recordName: row.recordName, entityType: row.entityType,
                    reason: row.reason, generation: row.generation, createdAt: row.createdAt,
                    localText: local["text"] as? String, incomingText: incoming["text"] as? String,
                    localTitle: local["title"] as? String, incomingTitle: incoming["title"] as? String,
                    localDetails: BigSyncConflictReview.details(local),
                    incomingDetails: BigSyncConflictReview.details(incoming),
                    localLifetime: lifetimes.local, incomingLifetime: lifetimes.incoming,
                    localIsDeleted: BigSyncCloudKitBooleanCodec.decode(local["isDeleted"]) == true,
                    incomingIsDeleted: BigSyncCloudKitBooleanCodec.decode(incoming["isDeleted"]) == true,
                    requiredChoice: try requiredLifecycleChoice(lifetimes: lifetimes)))
            }
        }
        return result.sorted { $0.id < $1.id }
    }

    @BigSyncBackgroundActor
    public func exportPreservedRecordConflicts() throws -> Data {
        guard let context = recordRebaseContext else { throw CancellationError() }
        var snapshots = [[String: Any]]()
        var identities = Set<String>()
        for realm in realmProvider?.targetReaderRealms ?? [] {
            guard BigSyncRealmConfiguration.facts(for: realm).hasConflicts else { continue }
            let snapshot = committedRealmReadSnapshot(in: realm)
            // Export prior installations only for this exact transport scope.
            // Their archives never authorize target writes or uploads.
            for row in snapshot.objects(BigSyncRecordConflict.self).where({ !$0.isPreservationReceipt })
                where context.ownsArchive(namespace: row.namespace) {
                guard identities.insert(row.id).inserted else { continue }
                snapshots.append(["id": row.id, "recordName": row.recordName,
                    "entityType": row.entityType, "generation": row.generation,
                    "historicalBinding": row.namespace != context.namespace,
                    "schemaSignature": row.schemaSignature, "reason": row.reason,
                    "createdAt": row.createdAt, "resolved": row.isResolved,
                    "localPayload": row.localPayload, "incomingPayload": row.incomingPayload])
            }
        }
        return try PropertyListSerialization.data(fromPropertyList:
            ["format": "BigSyncPreservedConflicts-v1", "records": snapshots], format: .binary, options: 0)
    }
}
