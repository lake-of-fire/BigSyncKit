import CloudKit
import CoreFoundation
import CryptoKit
import Foundation
import RealmSwift

/// Keep small exports in memory. Large payloads are file-backed while the
/// binary plist writer builds its object table. Unlink each private file
/// immediately after mapping it, including on cancellation and write errors.
struct ConflictExportBuffer {
    static let memoryLimit = 4 * 1024 * 1024
    private(set) var residentBytes = 0
    private(set) var usesMapping = false

    mutating func preserve(_ bytes: Data) throws -> Data {
        try Task.checkCancellation()
        if bytes.count <= Self.memoryLimit - residentBytes {
            residentBytes += bytes.count
            return bytes
        }
        usesMapping = true
        return try Self.mapped { url in
            try bytes.write(to: url, options: .withoutOverwriting)
            return bytes.count
        }
    }

    private static func mapped(write: (URL) throws -> Int) throws -> Data {
        let manager = FileManager.default
        let root = manager.temporaryDirectory.resolvingSymlinksInPath()
        let directory = root.appendingPathComponent(UUID().uuidString, isDirectory: true)
        try manager.createDirectory(at: directory, withIntermediateDirectories: false,
                                    attributes: [.posixPermissions: 0o700])
        defer { try? manager.removeItem(at: directory) }
        let url = directory.appendingPathComponent("archive")
        let count = try write(url)
        try Task.checkCancellation()
        let result = try Data(contentsOf: url, options: .alwaysMapped)
        guard result.count == count else { throw CocoaError(.fileWriteUnknown) }
        return result
    }

    static func encode(_ propertyList: [String: Any], mapped: Bool) throws -> Data {
        try Task.checkCancellation()
        if !mapped {
            return try PropertyListSerialization.data(fromPropertyList: propertyList, format: .binary, options: 0)
        }
        return try Self.mapped { url in
            guard let stream = CFWriteStreamCreateWithFile(nil, url as CFURL),
                  CFWriteStreamOpen(stream) else { throw CocoaError(.fileWriteUnknown) }
            defer { CFWriteStreamClose(stream) }
            var error: Unmanaged<CFError>?
            let count = CFPropertyListWrite(propertyList as NSDictionary, stream, .binaryFormat_v1_0, 0, &error)
            if let error { throw error.takeRetainedValue() as Error }
            guard count > 0 else { throw CocoaError(.fileWriteUnknown) }
            return count
        }
    }
}

public enum BigSyncConflictArchive {
    /// Preserve the caller's versioned envelope without allocating a second
    /// archive-sized heap buffer around already encoded adapter snapshots.
    public static func encode(archives: [Data], format: String) throws -> Data {
        let total = archives.reduce(0) { $0 + $1.count }
        return try ConflictExportBuffer.encode(["format": format, "archives": archives],
            mapped: total > ConflictExportBuffer.memoryLimit)
    }
}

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
    /// Detached evidence for one operation. Reading from a committed cut
    /// keeps another owner's provisional Realm edits out of the decision.
    struct Archive {
        let id: String
        let name: String
        let entity: String
        let namespace: String
        let generation: String
        let signature: String
        let revision: String?
        let localPayload: Data
        let incomingPayload: Data

        init(_ row: BigSyncRecordConflict) {
            id = row.id
            name = row.recordName
            entity = row.entityType
            namespace = row.namespace
            generation = row.generation
            signature = row.schemaSignature
            revision = row.comparisonRevision
            localPayload = row.localPayload
            incomingPayload = row.incomingPayload
        }

        var evidenceDigest: Data {
            var hash = SHA256()
            for data in [localPayload, incomingPayload] {
                var length = UInt64(data.count).bigEndian
                withUnsafeBytes(of: &length) { hash.update(bufferPointer: $0) }
                hash.update(data: data)
            }
            return Data(hash.finalize())
        }

        private func checked(_ record: CKRecord, zone: CKRecordZone.ID) throws -> CKRecord {
            guard record.recordID.zoneID == zone, record.recordType == entity,
                  record.recordID.recordName.utf8.elementsEqual(name.utf8) else {
                throw BigSyncRecordContractError.staleConflict
            }
            return record
        }

        func records(zone: CKRecordZone.ID) throws -> (local: CKRecord, incoming: CKRecord) {
            let local = try checked(BigSyncRecordPayload.decode(localPayload), zone: zone)
            let incoming = try checked(BigSyncRecordPayload.decode(incomingPayload), zone: zone)
            return (local, incoming)
        }

        func incomingRecord(zone: CKRecordZone.ID, reviewedSnapshot: BigSyncRecordConflictSnapshot?,
                            assetManager: PersistentAssetManager? = nil) throws -> CKRecord {
            if let review = reviewedSnapshot {
                // Preview validated both identities and their common zone.
                // A digest of both unchanged archives plus the incoming zone
                // check below avoids unarchiving the local record a second time.
                guard review.id == id, review.generation == generation,
                      review.recordName.utf8.elementsEqual(name.utf8), review.entityType == entity,
                      review.evidenceDigest == evidenceDigest else {
                    throw BigSyncRecordContractError.staleConflict
                }
            } else {
                _ = try checked(BigSyncRecordPayload.decode(localPayload), zone: zone)
            }
            return try checked(BigSyncRecordPayload.decode(incomingPayload, assetManager: assetManager), zone: zone)
        }

        func matches(_ row: BigSyncRecordConflict) -> Bool {
            row.id == id && row.recordName.utf8.elementsEqual(name.utf8)
                && row.entityType == entity && row.namespace == namespace
                && !row.isResolved && !row.isPreservationReceipt
                && row.generation == generation && row.schemaSignature == signature
                && row.comparisonRevision == revision
                && row.localPayload == localPayload && row.incomingPayload == incomingPayload
        }
    }

    private static func precedes(_ lhs: BigSyncRecordConflict, _ rhs: BigSyncRecordConflict) -> Bool {
        // IDs break timestamp ties in pre-upgrade archives deterministically.
        lhs.createdAt == rhs.createdAt ? lhs.id < rhs.id : lhs.createdAt < rhs.createdAt
    }

    static func currentRows(in realm: Realm, namespace: String) -> [BigSyncRecordConflict] {
        // Realm record names use byte identity. Swift String equality would
        // merge damaged archive keys with canonically equivalent spellings.
        var rows = [Data: BigSyncRecordConflict]()
        for row in realm.objects(BigSyncRecordConflict.self).where({
            $0.namespace == namespace && !$0.isResolved && !$0.isPreservationReceipt
        }) {
            let key = Data(row.recordName.utf8)
            if let existing = rows[key], !precedes(existing, row) { continue }
            rows[key] = row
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

    /// Match the current head by indexed identity, without decoding every
    /// archived payload again when routing a single Reader action.
    @BigSyncBackgroundActor
    public func hasCurrentRecordConflict(id: String) -> Bool {
        guard let context = recordRebaseContext else { return false }
        return (realmProvider?.targetReaderRealms ?? []).contains { realm in
            currentConflictRow(id, namespace: context.namespace, in: realm) != nil
        }
    }

    @BigSyncBackgroundActor
    func committedConflictArchive(_ id: String, namespace: String, in realm: Realm) -> BigSyncConflictReview.Archive? {
        currentConflictRow(id, namespace: namespace, in: realm).map(BigSyncConflictReview.Archive.init)
    }

    @BigSyncBackgroundActor
    private func currentConflictRow(_ id: String, namespace: String, in realm: Realm) -> BigSyncRecordConflict? {
        guard BigSyncRealmConfiguration.facts(for: realm).hasConflicts else { return nil }
        let snapshot = committedRealmReadSnapshot(in: realm)
        guard let row = snapshot.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: id),
              row.namespace == namespace, !row.isResolved, !row.isPreservationReceipt,
              BigSyncConflictReview.current(in: snapshot, namespace: namespace, name: row.recordName)?.id == id
        else { return nil }
        return row
    }

    @BigSyncBackgroundActor
    private func preview(_ row: BigSyncRecordConflict) throws -> BigSyncRecordConflictSnapshot {
        let archive = BigSyncConflictReview.Archive(row)
        let (local, incoming) = try archive.records(zone: recordZoneID)
        let type = realmObjectClass(name: archive.entity)
        let policy = type.flatMap { $0 as? BigSyncRecordContractProviding.Type }?.bigSyncRecordContract.policy
        let lifetimes = conflictLifetimes(local: local, incoming: incoming, policy: policy)
        return .init(evidenceDigest: archive.evidenceDigest, id: archive.id,
            recordName: archive.name, entityType: archive.entity,
            reason: row.reason, generation: archive.generation, createdAt: row.createdAt,
            localText: local["text"] as? String, incomingText: incoming["text"] as? String,
            localTitle: local["title"] as? String, incomingTitle: incoming["title"] as? String,
            localDetails: BigSyncConflictReview.details(local),
            incomingDetails: BigSyncConflictReview.details(incoming),
            localLifetime: lifetimes.local, incomingLifetime: lifetimes.incoming,
            localIsDeleted: BigSyncCloudKitBooleanCodec.decode(local["isDeleted"]) == true,
            incomingIsDeleted: BigSyncCloudKitBooleanCodec.decode(incoming["isDeleted"]) == true,
            requiredChoice: try requiredLifecycleChoice(lifetimes: lifetimes))
    }

    @BigSyncBackgroundActor
    public func unresolvedRecordConflicts() throws -> [BigSyncRecordConflictSnapshot] {
        guard recordRebaseContext != nil else { return [] }
        return try conflictReviews(allowUnreadable: false).conflicts.sorted { $0.id < $1.id }
    }

    /// A damaged archive must not block the export of its raw bytes or
    /// decisions about unrelated records. An unreadable head stays blocked.
    @BigSyncBackgroundActor
    public func conflictReviews(allowUnreadable: Bool) throws
        -> (conflicts: [BigSyncRecordConflictSnapshot], unreadableCount: Int) {
        try Task.checkCancellation()
        guard let context = recordRebaseContext, let provider = realmProvider,
              let targets = provider.targetReaderRealms, !targets.isEmpty else {
            throw RealmSwiftAdapterError.setupUnavailable
        }
        var result = [BigSyncRecordConflictSnapshot]()
        var unreadableCount = 0
        var seen = Set<String>()
        for realm in targets {
            guard BigSyncRealmConfiguration.facts(for: realm).hasConflicts else { continue }
            let snapshot = committedRealmReadSnapshot(in: realm)
            for row in BigSyncConflictReview.currentRows(in: snapshot, namespace: context.namespace)
                where seen.insert(row.id).inserted {
                try Task.checkCancellation()
                do {
                    // Bound temporary NSKeyedUnarchiver and CloudKit objects
                    // even during a full review of a legacy oversized archive.
                    result.append(try autoreleasepool { try preview(row) })
                } catch {
                    guard allowUnreadable, !(error is CancellationError) else { throw error }
                    unreadableCount += 1
                }
            }
        }
        try Task.checkCancellation()
        guard realmProvider === provider, recordRebaseContext == context else { throw CancellationError() }
        return (result, unreadableCount)
    }

    @BigSyncBackgroundActor
    public func exportPreservedRecordConflicts() throws -> Data {
        try Task.checkCancellation()
        guard let context = recordRebaseContext, let provider = realmProvider,
              let targets = provider.targetReaderRealms, !targets.isEmpty else {
            throw RealmSwiftAdapterError.setupUnavailable
        }
        var snapshots = [[String: Any]]()
        var identities = Set<String>()
        var buffer = ConflictExportBuffer()
        for realm in targets {
            guard BigSyncRealmConfiguration.facts(for: realm).hasConflicts else { continue }
            let snapshot = committedRealmReadSnapshot(in: realm)
            // Export prior installations only for this exact transport scope.
            // Their archives never authorize target writes or uploads.
            for row in snapshot.objects(BigSyncRecordConflict.self).where({ !$0.isPreservationReceipt })
                where context.ownsArchive(namespace: row.namespace) {
                guard identities.insert(row.id).inserted else { continue }
                try Task.checkCancellation()
                try autoreleasepool {
                    snapshots.append(["id": row.id, "recordName": row.recordName,
                    "entityType": row.entityType, "generation": row.generation,
                    "historicalBinding": row.namespace != context.namespace,
                    "schemaSignature": row.schemaSignature, "reason": row.reason,
                    "createdAt": row.createdAt, "resolved": row.isResolved,
                        "localPayload": try buffer.preserve(row.localPayload),
                        "incomingPayload": try buffer.preserve(row.incomingPayload)])
                }
            }
        }
        try Task.checkCancellation()
        guard realmProvider === provider, recordRebaseContext == context else { throw CancellationError() }
        return try ConflictExportBuffer.encode(
            ["format": "BigSyncPreservedConflicts-v1", "records": snapshots], mapped: buffer.usesMapping)
    }
}
