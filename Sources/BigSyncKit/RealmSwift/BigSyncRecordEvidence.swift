import CloudKit
import CryptoKit
import Foundation
import Realm
import RealmSwift

/// At most one unresolved submitted candidate per record and transport
/// namespace. This is evidence about the in-flight value, not a second outbox:
/// BigSyncPendingMutation still owns the latest authored value and generation.
public final class BigSyncRecordSubmission: Object {
    @Persisted(primaryKey: true) public var id = ""
    @Persisted(indexed: true) public var recordName = ""
    @Persisted public var namespace = ""
    @Persisted public var schemaSignature = ""
    @Persisted public var generation = ""
    @Persisted public var comparisonRevision: String?
    @Persisted public var fields: Map<String, Data>
    @Persisted public var payload = Data()

    /// Use the same archive checks when retiring a draft offline as when
    /// validating it for retry. The caller also verifies its zone and scope.
    func validatedFields(
        of record: CKRecord, type: Object.Type, adapter: RealmSwiftAdapter? = nil
    ) throws -> [String: Data] {
        guard record.recordID.recordName == recordName, record.recordType == type.className() else {
            throw BigSyncRecordRebaseError.inconsistentReceipt(recordName)
        }
        let object = try RealmSwiftAdapter.decodeComparisonRecord(record, type: type, adapter: adapter)
        let decoded = try BigSyncRecordFingerprint.fields(of: object)
        guard decoded == fields.reduce(into: [String: Data](), { $0[$1.key] = $1.value }) else {
            throw BigSyncRecordRebaseError.inconsistentReceipt(recordName)
        }
        return decoded
    }

    /// Include the exact persisted archive (record type, full ID/zone and CAS
    /// tag), comparison revision, generation and digests. Equal user values in
    /// a recreated lifetime are not the same submitted candidate.
    var candidateIdentity: String {
        let payloadDigest = Data(SHA256.hash(data: payload)).base64EncodedString()
        let fieldParts = fields.keys.sorted().flatMap { [$0, fields[$0]!.base64EncodedString()] }
        return "submission-v1:" + BigSyncRecordPayload.identity([
            namespace, recordName, schemaSignature, generation,
            comparisonRevision.map { "some:" + $0 } ?? "none", payloadDigest,
        ] + fieldParts)
    }
}

/// Explicit, local-only preservation of incomparable values. Retention is
/// bounded by admission/backpressure, never silent eviction of unresolved work.
public final class BigSyncRecordConflict: Object {
    @Persisted(primaryKey: true) public var id = ""
    @Persisted(indexed: true) public var recordName = ""
    @Persisted public var entityType = ""
    @Persisted public var namespace = ""
    @Persisted public var schemaSignature = ""
    @Persisted public var generation = ""
    @Persisted public var comparisonRevision: String?
    @Persisted public var reason = ""
    @Persisted public var localPayload = Data()
    @Persisted public var incomingPayload = Data()
    @Persisted public var createdAt = Date()
    @Persisted(indexed: true) public var isResolved = false
    /// A small local deduplication receipt survives removal of the ordinary
    /// recovery note. It contains no losing text or payload history.
    @Persisted public var isPreservationReceipt = false
}

public struct BigSyncRecordConflictSnapshot: Sendable, Identifiable {
    public let id: String
    public let recordName: String
    public let entityType: String
    public let reason: String
    public let generation: String
    public let createdAt: Date
    public let localText: String?
    public let incomingText: String?
    public let localTitle: String?
    public let incomingTitle: String?
    public let localLifetime: String?
    public let incomingLifetime: String?
    public let localIsDeleted: Bool
    public let incomingIsDeleted: Bool
    /// A record-level user choice cannot reverse an ordered lifecycle. Both
    /// related members must continue to use the same successor order.
    public let requiredChoice: BigSyncRecordConflictChoice?
}

public enum BigSyncRecordConflictChoice: Sendable, Equatable {
    case keepLocal
    case useIncoming
}

public struct BigSyncUnresolvedRecordConflicts: Error, LocalizedError, Sendable {
    public let recordNames: [String]
    public var errorDescription: String? {
        "Sync preserved conflicting changes for \(recordNames.count) record(s). Resolve them before completing sync."
    }
}

/// The limits bound retained payload memory and disk work. Hitting a limit
/// aborts before discarding or overwriting target data. They are not an expiry
/// policy. Resolved conflict copies are retained until explicitly discarded.
enum BigSyncRecordEvidenceLimits {
    static let maximumRecordBytes = 64 * 1024 * 1024
    static let maximumRealmBytes = 256 * 1024 * 1024
    static let maximumConflictCount = 512
    static let maximumPreservationReceiptCount = 4096

    static func admit(
        additionalBytes: Int,
        namespace: String? = nil,
        preservationNamespace: String? = nil,
        in realm: Realm
    ) throws {
        // Purge stale prior-binding evidence for this same account/zone while
        // preserving foreign-account/zone rows and note preservation receipts.
        if let namespace, let preservationNamespace, !preservationNamespace.isEmpty {
            let staleSubmissions = Array(realm.objects(BigSyncRecordSubmission.self).filter {
                $0.namespace != namespace && $0.namespace.hasPrefix(preservationNamespace)
            })
            if !staleSubmissions.isEmpty {
                realm.delete(staleSubmissions)
            }
            let staleConflicts = Array(realm.objects(BigSyncRecordConflict.self).filter {
                !$0.isPreservationReceipt
                    && $0.namespace != namespace
                    && $0.namespace.hasPrefix(preservationNamespace)
            })
            if !staleConflicts.isEmpty {
                realm.delete(staleConflicts)
            }
        }
        var bytes = 0
        for row in realm.objects(BigSyncRecordSubmission.self) {
            if let namespace, row.namespace != namespace { continue }
            bytes += row.payload.count
        }
        for row in realm.objects(BigSyncRecordConflict.self) where !row.isResolved {
            if let namespace, row.namespace != namespace { continue }
            bytes += row.localPayload.count + row.incomingPayload.count
        }
        guard additionalBytes <= maximumRealmBytes - bytes else {
            throw BigSyncRecordContractError.evidenceCapacityExceeded
        }
    }
}

/// NSKeyedArchiver preserves the real CloudKit system fields. Asset contents
/// are embedded separately rather than retaining temporary paths. The archive
/// never treats an absent server lookup as evidence that a write never ran.
struct BigSyncRecordPayload: Codable {
    let recordArchive: Data
    let assets: [String: Data]
    // Local-only evidence carried by a replacement note tombstone. Older
    // archives omit it. Never retain the superseded live text or send this
    // digest to CloudKit. The submission identity also covers these bytes.
    let supersededNoteDigest: String?

    static func noteDigest(_ fields: [String: Data]) -> String {
        identity(["superseded-note-v1"] + fields.keys.sorted().flatMap {
            [$0, fields[$0]!.base64EncodedString()]
        })
    }

    static func encode(_ record: CKRecord, supersededNoteDigest: String? = nil) throws -> Data {
        guard let snapshot = record.copy() as? CKRecord else {
            throw BigSyncRecordRebaseError.inconsistentReceipt(record.recordID.recordName)
        }
        var assets = [String: Data]()
        var size = 0
        for key in snapshot.allKeys() {
            if let asset = snapshot[key] as? CKAsset {
                guard let url = asset.fileURL else {
                    throw BigSyncRecordRebaseError.unsupportedField(key)
                }
                let resource = try url.resourceValues(forKeys: [.fileSizeKey])
                guard let count = resource.fileSize,
                      count <= BigSyncRecordEvidenceLimits.maximumRecordBytes - size else {
                    throw BigSyncRecordContractError.evidenceCapacityExceeded
                }
                let data = try Data(contentsOf: url)
                size += data.count
                assets[key] = data
                snapshot[key] = nil
            }
        }
        let archive = try NSKeyedArchiver.archivedData(withRootObject: snapshot,
                                                      requiringSecureCoding: true)
        let encoder = PropertyListEncoder()
        encoder.outputFormat = .binary
        let encoded = try encoder.encode(Self(recordArchive: archive, assets: assets,
                                              supersededNoteDigest: supersededNoteDigest))
        guard encoded.count <= BigSyncRecordEvidenceLimits.maximumRecordBytes else {
            throw BigSyncRecordContractError.evidenceCapacityExceeded
        }
        return encoded
    }

    static func decode(_ data: Data, assetManager: PersistentAssetManager? = nil) throws -> CKRecord {
        guard data.count <= BigSyncRecordEvidenceLimits.maximumRecordBytes else {
            throw BigSyncRecordContractError.evidenceCapacityExceeded
        }
        let payload = try PropertyListDecoder().decode(Self.self, from: data)
        guard let record = try NSKeyedUnarchiver.unarchivedObject(ofClass: CKRecord.self,
                                                                from: payload.recordArchive) else {
            throw CocoaError(.coderReadCorrupt)
        }
        for (key, bytes) in payload.assets {
            if let assetManager {
                record[key] = CKAsset(fileURL: try assetManager.store(data: bytes,
                    forRecordID: record.recordID.recordName, propertyName: key))
            } else {
                // The normal inbound decoder accepts inline Data for Data
                // properties too. Read-only conflict previews need no files.
                record[key] = bytes as CKRecordValue
            }
        }
        return record
    }

    static func systemFields(of record: CKRecord) throws -> Data {
        let archiver = NSKeyedArchiver(requiringSecureCoding: true)
        record.encodeSystemFields(with: archiver)
        archiver.finishEncoding()
        return archiver.encodedData
    }

    static func record(systemFields: Data) throws -> CKRecord {
        let decoder = try NSKeyedUnarchiver(forReadingFrom: systemFields)
        decoder.requiresSecureCoding = true
        defer { decoder.finishDecoding() }
        guard let record = CKRecord(coder: decoder) else { throw CocoaError(.coderReadCorrupt) }
        return record
    }

    static func identity(_ parts: [String]) -> String {
        var hash = SHA256()
        for part in parts {
            let bytes = Data(part.utf8)
            var size = UInt64(bytes.count).bigEndian
            withUnsafeBytes(of: &size) { hash.update(data: Data($0)) }
            hash.update(data: bytes)
        }
        return hash.finalize().map { String(format: "%02x", $0) }.joined()
    }
}

extension BigSyncRecordPayload {
    /// The adopted scalar contract uses this same encoder for uploads and
    /// conflict preservation. That keeps recovery from inventing a second
    /// interpretation of Realm collections, UUIDs or encoded integer fields.
    static func record(
        from object: Object, recordID: CKRecord.ID, template: CKRecord? = nil,
        assetManager: PersistentAssetManager? = nil
    ) throws -> CKRecord {
        let record = template ?? CKRecord(recordType: object.objectSchema.className, recordID: recordID)
        guard record.recordID == recordID, record.recordType == object.objectSchema.className else {
            throw BigSyncRecordRebaseError.inconsistentReceipt(recordID.recordName)
        }
        let skipped = (object as? SyncSkippablePropertiesModel)?.skipSyncingProperties() ?? []
        // Preflight before altering a supplied template or staging assets.
        // The existing Swift dictionary wire boundary cannot retain keys that
        // differ only by canonical Unicode spelling.
        for property in object.objectSchema.properties where property.isMap && !skipped.contains(property.name) {
            guard BigSyncStringIdentity.realmMapKeysAreUnambiguous(object[property.name]) else {
                throw BigSyncRecordRebaseError.unsupportedField(property.name)
            }
        }
        let stringIntegers = (type(of: object) as? BigSyncStringEncodedIntegerModel.Type)?
            .bigSyncStringEncodedIntegerPropertyNames ?? []
        let clearedContext = BigSyncRecordLifecycle.noteContextToClear(object)
        for property in object.objectSchema.properties {
            let key = property.name
            guard key != object.objectSchema.primaryKeyProperty?.name,
                  property.type != .linkingObjects else { continue }
            guard !skipped.contains(key), !clearedContext.contains(key) else { record[key] = nil; continue }
            // Also covers pre-upgrade deletes and full zone replacement.
            if key == "text", (object as? SoftDeletable)?.isDeleted == true,
               BigSyncRecordLifecycle.usesVersionedNoteDeletion(type(of: object)) {
                record[key] = "" as CKRecordValue
                continue
            }
            let value = object[key]
            if property.isMap {
                let map: [String: Any]
                func dictionary<T: RealmCollectionValue>(_ value: Any?, _: T.Type) throws -> [String: Any] {
                    guard let typed = value as? Map<String, T> else {
                        throw BigSyncRecordRebaseError.unsupportedField(key)
                    }
                    return typed.reduce(into: [:]) { result, entry in
                        if let uuid = entry.value as? UUID { result[entry.key] = uuid.uuidString }
                        else { result[entry.key] = entry.value }
                    }
                }
                switch property.type {
                case .int: map = try dictionary(value, Int.self)
                case .bool: map = try dictionary(value, Bool.self)
                case .float: map = try dictionary(value, Float.self)
                case .double: map = try dictionary(value, Double.self)
                case .string: map = try dictionary(value, String.self)
                case .data: map = try dictionary(value, Data.self)
                case .date: map = try dictionary(value, Date.self)
                case .UUID: map = try dictionary(value, UUID.self)
                default: throw BigSyncRecordRebaseError.unsupportedField(key)
                }
                record[key] = map.isEmpty ? nil : try PropertyListSerialization.data(
                    fromPropertyList: map, format: .binary, options: 0) as CKRecordValue
            } else if property.isArray || property.isSet {
                guard let collection = value as? RLMSwiftCollectionBase else {
                    throw BigSyncRecordRebaseError.unsupportedField(key)
                }
                var values = [CKRecordValue]()
                for index in 0..<collection._rlmCollection.count {
                    let entry = collection._rlmCollection[index]
                    if let uuid = entry as? UUID { values.append(uuid.uuidString as CKRecordValue) }
                    else if let url = entry as? URL { values.append(url.absoluteString as CKRecordValue) }
                    else if let converted = entry as? CKRecordValue { values.append(converted) }
                    else { throw BigSyncRecordRebaseError.unsupportedField(key) }
                }
                record[key] = values.isEmpty ? nil : values as CKRecordValue
            } else if value == nil || value is NSNull {
                record[key] = nil
            } else if let uuid = value as? UUID {
                record[key] = uuid.uuidString as CKRecordValue
            } else if let url = value as? URL {
                record[key] = url.absoluteString as CKRecordValue
            } else if property.type == .int, let number = value as? NSNumber {
                record[key] = stringIntegers.contains(key)
                    ? BigSyncStringEncodedIntegerCodec.encode(number.int64Value) as CKRecordValue
                    : NSNumber(value: number.int64Value)
            } else if property.type == .data, let bytes = value as? Data, let assetManager {
                record[key] = CKAsset(fileURL: try assetManager.store(data: bytes,
                    forRecordID: recordID.recordName, propertyName: key))
            } else if let converted = value as? CKRecordValue {
                record[key] = converted
            } else {
                throw BigSyncRecordRebaseError.unsupportedField(key)
            }
        }
        return record
    }
}

struct BigSyncRecordEvidenceStore {
    private static let noteReceiptPrefix = "note-preservation:"

    let context: BigSyncRecordRebaseContext
    let realm: Realm

    func submission(recordName: String) -> BigSyncRecordSubmission? {
        guard realm.schema.objectSchema.contains(where: { $0.className == BigSyncRecordSubmission.className() }) else {
            return nil
        }
        return realm.object(ofType: BigSyncRecordSubmission.self,
            forPrimaryKey: BigSyncRecordPayload.identity([context.namespace, recordName]))
    }

    func stage(record: CKRecord, generation: String, proof: BigSyncPreparedRecordBase,
               supersededNoteDigest: String? = nil) throws {
        precondition(realm.isInWriteTransaction)
        try context.validate(in: realm)
        guard submission(recordName: record.recordID.recordName) == nil else { return }
        let payload = try BigSyncRecordPayload.encode(record, supersededNoteDigest: supersededNoteDigest)
        try BigSyncRecordEvidenceLimits.admit(
            additionalBytes: payload.count,
            namespace: context.namespace,
            preservationNamespace: context.preservationNamespace,
            in: realm
        )
        let row = BigSyncRecordSubmission()
        row.id = BigSyncRecordPayload.identity([context.namespace, record.recordID.recordName])
        row.recordName = record.recordID.recordName
        row.namespace = context.namespace
        row.schemaSignature = proof.schemaSignature
        row.generation = generation
        row.comparisonRevision = proof.revision
        row.payload = payload
        for (key, value) in proof.fields { row.fields[key] = value }
        realm.add(row)
    }

    func isBlocked(recordName: String) -> Bool {
        guard realm.schema.objectSchema.contains(where: { $0.className == BigSyncRecordConflict.className() }) else {
            return false
        }
        return !realm.objects(BigSyncRecordConflict.self).where {
            $0.namespace == context.namespace && $0.recordName == recordName && !$0.isResolved
        }.isEmpty
    }

    func preserveConflict(
        record: CKRecord, object: Object, generation: String, revision: String?,
        signature: String, incomingFields: [String: Data],
        reason: String = "missing-accepted-baseline"
    ) throws -> String {
        precondition(realm.isInWriteTransaction)
        try context.validate(in: realm)
        let localRecord = try BigSyncRecordPayload.record(from: object, recordID: record.recordID)
        let local = try BigSyncRecordPayload.encode(localRecord)
        let remote = try BigSyncRecordPayload.encode(record)
        let localFields = try BigSyncRecordFingerprint.fields(of: object)
        // A late acknowledgement can advance accepted evidence without
        // advancing the newer local generation. Refresh must produce a new
        // immutable review identity rather than returning a permanently stale
        // archive whose comparison revision can never pass resolution.
        var identity = ["bigsync-conflict-v1", context.namespace, record.recordID.recordName,
                        signature, generation, record.recordChangeTag ?? "", reason,
                        "comparison-revision", revision ?? ""]
        identity += localFields.keys.sorted().map { $0 + ":" + localFields[$0]!.base64EncodedString() }
        // A changed, tag-less injected/server representation must not overwrite
        // an earlier preserved candidate with the same local generation.
        identity += incomingFields.keys.sorted().map { "incoming:" + $0 + ":" + incomingFields[$0]!.base64EncodedString() }
        let id = BigSyncRecordPayload.identity(identity)
        if realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: id) != nil { return id }
        guard realm.objects(BigSyncRecordConflict.self).where({
            $0.namespace == context.namespace && !$0.isPreservationReceipt && !$0.isResolved
        }).count < BigSyncRecordEvidenceLimits.maximumConflictCount else {
            throw BigSyncRecordContractError.evidenceCapacityExceeded
        }
        try BigSyncRecordEvidenceLimits.admit(
            additionalBytes: local.count + remote.count,
            namespace: context.namespace,
            preservationNamespace: context.preservationNamespace,
            in: realm
        )
        let row = BigSyncRecordConflict()
        row.id = id
        row.recordName = record.recordID.recordName
        row.entityType = record.recordType
        row.namespace = context.namespace
        row.schemaSignature = signature
        row.generation = generation
        row.comparisonRevision = revision
        row.reason = reason
        row.localPayload = local
        row.incomingPayload = remote
        realm.add(row)
        return id
    }

    private func notePreservationHash(
        recordName: String, zone: CKRecordZone.ID, fields: [String: Data], fieldNames: Set<String>
    ) -> String {
        let parts = ["bigsync-note-conflict-copy-v1", context.preservationNamespace,
                     zone.ownerName, zone.zoneName, recordName] + fieldNames.sorted().map {
            $0 + ":" + (fields[$0]?.base64EncodedString() ?? "")
        }
        return BigSyncRecordPayload.identity(parts)
    }

    // Before sync admission there is no verified zone namespace. Keep only
    // field digests, fenced by the exact local deletion generation. Promote
    // them to scoped replay protection during the first import or save.
    private static let pendingReason = "note-pending-deletion"

    private struct SupersededNote: Codable {
        let namespace: String
        let schemaSignature: String
        let comparisonRevision: String?
        let textDigest: Data
        let recordDigest: String
    }

    /// Revoke an uncertain live save in the author's transaction. It may
    /// already have reached CloudKit, but its archive must not survive the
    /// deletion. No account/zone is admitted here. Each archived digest can
    /// only be promoted back into the exact namespace it came from.
    static func recordNoteDeletion(
        _ note: Object, digest: Data?, mutation: BigSyncPendingMutation, in realm: Realm
    ) throws {
        precondition(realm.isInWriteTransaction)
        let name = mutation.recordName
        let type = type(of: note)
        let tables = Set(realm.schema.objectSchema.map(\.className))
        guard tables.contains(BigSyncRecordSubmission.className()), tables.contains(BigSyncRecordConflict.className()) else {
            throw BigSyncRecordContractError.missingEvidenceSchema(type.className())
        }
        let submissions = realm.objects(BigSyncRecordSubmission.self).where { $0.recordName == name }
        var superseded = [SupersededNote]()
        if !submissions.isEmpty, let binding = mutation.replicaBindingGenerationIdentifier {
            guard let identity = try BigSyncMutationTracking.currentJournalIdentity(
                verifyingPendingMutationsFor: [note], in: realm
            ), let contract = try BigSyncCompiledRecordContract.compile(note) else { throw CancellationError() }
            let base = realm.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name)
            let bindingSuffix = "\(binding.utf8.count):\(binding)"
            for row in Array(submissions) {
                try Task.checkCancellation()
                guard row.namespace.hasSuffix(bindingSuffix) else { continue }
                if let account = mutation.accountScopeIdentifier,
                   !row.namespace.hasPrefix("\(account.utf8.count):\(account)") { continue }
                if let base, base.namespace.hasSuffix(bindingSuffix), base.namespace != row.namespace { continue }
                guard row.id == BigSyncRecordPayload.identity([row.namespace, name]),
                      BigSyncPendingMutation.wasCreatedInMutationJournalIdentity(row.generation, identity: identity)
                else {
                    throw BigSyncRecordRebaseError.inconsistentReceipt(name)
                }
                let revision = base.flatMap {
                    ($0.namespace == row.namespace || ($0.isComparisonInvalidated && $0.namespace.isEmpty))
                        ? $0.revision : nil
                }
                // Match upload preparation's retirement of obsolete schemas
                // and superseded comparisons without granting replay rights.
                guard contract.acceptsBaselineSignature(row.schemaSignature), row.comparisonRevision == revision else {
                    realm.delete(row)
                    continue
                }
                let record = try BigSyncRecordPayload.decode(row.payload)
                let zone = record.recordID.zoneID
                let suffix = [zone.ownerName, zone.zoneName, binding].map { "\($0.utf8.count):\($0)" }.joined()
                guard row.namespace.hasSuffix(suffix) else {
                    throw BigSyncRecordRebaseError.inconsistentReceipt(name)
                }
                let fields = try row.validatedFields(of: record, type: type)
                guard let text = fields["text"] else {
                    throw BigSyncRecordRebaseError.inconsistentReceipt(name)
                }
                guard record["isDeleted"] as? Bool != true else { continue }
                superseded.append(.init(namespace: row.namespace, schemaSignature: row.schemaSignature,
                    comparisonRevision: revision, textDigest: text, recordDigest: BigSyncRecordPayload.noteDigest(fields)))
                realm.delete(row)
            }
        }
        guard digest != nil || !superseded.isEmpty else { return }
        let archivedDigests = superseded.isEmpty ? Data() : try PropertyListEncoder().encode(superseded)
        rememberPendingDeletion(digest ?? Data(), mutation: mutation, in: realm, archivedDigests: archivedDigests)
    }

    static func rememberPendingDeletion(
        _ digest: Data, mutation: BigSyncPendingMutation, in realm: Realm, archivedDigests: Data = Data()
    ) {
        precondition(realm.isInWriteTransaction)
        let receipt = BigSyncRecordConflict()
        receipt.id = pendingReason + ":" + mutation.recordName
        receipt.recordName = mutation.recordName
        receipt.entityType = mutation.entityType
        receipt.generation = mutation.generation
        receipt.reason = pendingReason
        receipt.localPayload = digest
        receipt.incomingPayload = archivedDigests
        receipt.isResolved = true
        receipt.isPreservationReceipt = true
        // This is live deletion evidence, not historical deduplication.
        // The primary key bounds it to one proof per pending note.
        realm.add(receipt, update: .modified)
    }

    static func discardPendingDeletion(for mutation: BigSyncPendingMutation, in realm: Realm) {
        precondition(realm.isInWriteTransaction)
        let key = pendingReason + ":" + mutation.recordName
        guard let receipt = realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: key),
              receipt.isResolved, receipt.isPreservationReceipt, receipt.reason == pendingReason,
              receipt.generation == mutation.generation, receipt.entityType == mutation.entityType,
              receipt.recordName == mutation.recordName else { return }
        realm.delete(receipt)
    }

    @discardableResult
    func admitPendingDeletion(
        record: CKRecord, generation: String, contract: BigSyncCompiledRecordContract?,
        revision: String?
    ) throws -> String? {
        let name = record.recordID.recordName
        let key = Self.pendingReason + ":" + name
        guard let receipt = realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: key),
              receipt.isResolved, receipt.isPreservationReceipt, receipt.reason == Self.pendingReason,
              receipt.entityType == record.recordType, receipt.recordName == name,
              receipt.generation == generation else { return nil }
        try context.validate(in: realm)
        if !receipt.localPayload.isEmpty {
            guard receipt.localPayload.count == 32 else {
                throw BigSyncRecordRebaseError.inconsistentReceipt(name)
            }
            try rememberDeletedNoteText(receipt.localPayload, record: record)
        }
        var supersededNoteDigest: String?
        if !receipt.incomingPayload.isEmpty {
            guard receipt.incomingPayload.count <= BigSyncRecordEvidenceLimits.maximumRecordBytes else {
                throw BigSyncRecordContractError.evidenceCapacityExceeded
            }
            let entries = try PropertyListDecoder().decode([SupersededNote].self, from: receipt.incomingPayload)
            if let entry = entries.first(where: { $0.namespace == context.namespace }),
               contract?.acceptsBaselineSignature(entry.schemaSignature) == true,
               entry.comparisonRevision == revision {
                guard entry.textDigest.count == 32,
                      BigSyncCompiledRecordContract.isValidHexSignature(entry.recordDigest) else {
                    throw BigSyncRecordRebaseError.inconsistentReceipt(name)
                }
                try rememberDeletedNoteText(entry.textDigest, record: record)
                supersededNoteDigest = entry.recordDigest
            }
        }
        realm.delete(receipt)
        return supersededNoteDigest
    }

    /// Claim the recovery identity for known deleted text. A stale device
    /// may re-send that text with newer context after the baseline is blank.
    /// The receipt needs only the hash, never a recovery copy or its text.
    func rememberDeletedNoteText(_ textDigest: Data, record: CKRecord) throws {
        let hash = notePreservationHash(recordName: record.recordID.recordName, zone: record.recordID.zoneID,
                                        fields: ["text": textDigest], fieldNames: ["text"])
        _ = try claimNoteReceipt(hash: hash, record: record, reason: "note-text-deleted")
    }

    // Every replica derives the same UUID for the same losing text. If its
    // first observation of that UUID is a peer deletion, an untouched local
    // recovery copy must not itself generate another recovery copy.
    func isUneditedRecoveryCopy(_ object: Object, record: CKRecord, fields: [String: Data]) -> Bool {
        guard let key = object.objectSchema.primaryKeyProperty,
              let localID = object[key.name] as? UUID else { return false }
        let uuid = localID.uuid
        guard uuid.6 >> 4 == 8 else { return false }
        // The first six bytes are unchanged by the UUID version/variant bits.
        let prefix = Self.noteReceiptPrefix + String(localID.uuidString.prefix(13))
            .replacingOccurrences(of: "-", with: "").lowercased()
        let entity = record.recordType
        let receipts = realm.objects(BigSyncRecordConflict.self).where {
            $0.id.hasPrefix(prefix) && $0.entityType == entity && $0.isResolved && $0.isPreservationReceipt
                && $0.reason == "note-copy-preserved"
        }
        for receipt in receipts {
            let hash = notePreservationHash(recordName: receipt.recordName, zone: record.recordID.zoneID,
                                            fields: fields, fieldNames: ["text"])
            if receipt.id == Self.noteReceiptPrefix + hash, Self.copyUUID(hash) == localID {
                return true
            }
        }
        return false
    }

    func preserveNoteCopy(
        losingObject: Object, record: CKRecord, fieldNames: Set<String>
    ) throws {
        let type = type(of: losingObject)
        guard let key = losingObject.objectSchema.primaryKeyProperty, key.type == .UUID,
              type.className() == record.recordType else {
            throw BigSyncRecordContractError.invalidDeclaration(type.className())
        }
        let fields = try BigSyncRecordFingerprint.fields(of: losingObject)
        let hash = notePreservationHash(recordName: record.recordID.recordName, zone: record.recordID.zoneID,
                                        fields: fields, fieldNames: fieldNames)
        guard try claimNoteReceipt(hash: hash, record: record, reason: "note-copy-preserved") else { return }
        let uuid = Self.copyUUID(hash)
        if realm.object(ofType: type, forPrimaryKey: uuid) != nil {
            // Preserve the user's edits or deletion of an existing recovery copy.
            return
        }
        var values = [String: Any]()
        for property in losingObject.objectSchema.properties where property.type != .linkingObjects {
            values[property.name] = losingObject[property.name] ?? NSNull()
        }
        values[key.name] = uuid
        values["isDeleted"] = false
        let copy = realm.create(type, value: values)
        try (copy as? ChangeMetadataRecordable)?.journalCurrentValuePreservingChangeMetadata(at: Date())
    }

    private static func copyUUID(_ hash: String) -> UUID {
        var bytes = stride(from: 0, to: 32, by: 2).map { offset -> UInt8 in
            let start = hash.index(hash.startIndex, offsetBy: offset)
            return UInt8(hash[start..<hash.index(start, offsetBy: 2)], radix: 16)!
        }
        bytes[6] = (bytes[6] & 0x0f) | 0x80 // UUID v8: application-defined SHA-256 identity
        bytes[8] = (bytes[8] & 0x3f) | 0x80
        return UUID(uuid: (bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
                           bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15]))
    }

    private func claimNoteReceipt(hash: String, record: CKRecord, reason: String) throws -> Bool {
        precondition(realm.isInWriteTransaction)
        try context.validate(in: realm)
        let receiptID = Self.noteReceiptPrefix + hash
        if let receipt = realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: receiptID) {
            guard receipt.isPreservationReceipt, receipt.isResolved,
                  receipt.recordName == record.recordID.recordName,
                  receipt.entityType == record.recordType else {
                throw BigSyncRecordContractError.staleConflict
            }
            return false
        }
        Self.makeRoomForResolvedReceipt(reason: reason, in: realm)
        let receipt = BigSyncRecordConflict()
        receipt.id = receiptID
        receipt.namespace = context.namespace
        receipt.recordName = record.recordID.recordName
        receipt.entityType = record.recordType
        receipt.reason = reason
        receipt.isResolved = true
        receipt.isPreservationReceipt = true
        realm.add(receipt)
        return true
    }

    private static func makeRoomForResolvedReceipt(reason: String, in realm: Realm) {
        // Separate caps keep bulk note deletion from evicting the receipts
        // which prevent already deleted recovery copies from reappearing.
        let existingReceipts = realm.objects(BigSyncRecordConflict.self).where {
            $0.isPreservationReceipt && $0.isResolved && $0.reason == reason
        }
        if existingReceipts.count >= BigSyncRecordEvidenceLimits.maximumPreservationReceiptCount {
            let overflow = existingReceipts.count - BigSyncRecordEvidenceLimits.maximumPreservationReceiptCount + 1
            let staleReceipts = Array(
                existingReceipts.sorted(byKeyPath: "createdAt", ascending: true).prefix(overflow)
            )
            realm.delete(staleReceipts)
        }
    }
}

struct BigSyncRecordConflictValidationFailure: BigSyncInboundSemanticValidationFailure {
    var bigSyncValidationCode: String { "record-comparison-unresolved" }
}

extension BigSyncRecordContractError: BigSyncInboundSemanticValidationFailure {
    public var bigSyncValidationCode: String {
        switch self {
        case .unexpectedPhysicalDeletion: return "retained-record-physically-deleted"
        default: return "record-contract-invalid"
        }
    }
}
