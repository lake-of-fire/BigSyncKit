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

    /// Include the exact persisted archive (record type, full ID/zone and CAS
    /// tag), comparison revision, generation and digests. Equal user values in
    /// a recreated lifetime are not the same submitted candidate.
    var candidateIdentity: String? { try? checkedCandidateIdentity() }

    func checkedCandidateIdentity() throws -> String {
        let digests = try checkedFieldDigests()
        return identity(payload: payload, fields: digests)
    }

    func checkedFieldDigests() throws -> [String: Data] {
        try checkedRecordFieldDigests(fields, recordName: recordName)
    }

    /// Called immediately after model code returns. Reject deletion followed
    /// by recreation even when all the persisted values happen to match.
    func matchesCandidate(_ snapshot: BigSyncRecordSubmission, payload: Data, fields: [String: Data]) -> Bool {
        guard !isInvalidated, id == snapshot.id,
              namespace.utf8.elementsEqual(snapshot.namespace.utf8),
              recordName.utf8.elementsEqual(snapshot.recordName.utf8),
              generation == snapshot.generation, comparisonRevision == snapshot.comparisonRevision,
              schemaSignature == snapshot.schemaSignature, self.fields.count == fields.count,
              fields.allSatisfy({ self.fields[$0.key] == $0.value }) else { return false }
        return self.payload == payload
    }

    // Staging already owns these bytes. Do not fetch the blob and every map
    // entry back through Realm just to hash the values we are inserting.
    func identity(payload: Data, fields: [String: Data]) -> String {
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
    // Bind a decision to the displayed bytes without retaining the archived
    // records or their assets for the lifetime of the UI.
    let evidenceDigest: Data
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
    public let localDetails: [String]
    public let incomingDetails: [String]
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

    // The binary plist always has an eight-byte header and a 32-byte
    // trailer, before counting any fields or the secure record archive.
    static let minimumEncodedBytes = 8 + 32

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

    static func decode(_ data: Data, assetManager: PersistentAssetManager? = nil,
                       assetWindow: PersistentAssetManager.PreparationWindow? = nil) throws -> CKRecord {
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
                    forRecordID: record.recordID.recordName, propertyName: key, window: assetWindow))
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

    private static let hex = Array("0123456789abcdef".utf8)

    static func identity(_ parts: [String]) -> String {
        var hash = SHA256()
        for var part in parts {
            part.withUTF8 { bytes in
                var size = UInt64(bytes.count).bigEndian
                withUnsafeBytes(of: &size) { hash.update(bufferPointer: $0) }
                if !bytes.isEmpty { hash.update(bufferPointer: UnsafeRawBufferPointer(bytes)) }
            }
        }
        var result = [UInt8]()
        result.reserveCapacity(SHA256.Digest.byteCount * 2)
        for byte in hash.finalize() {
            result.append(hex[Int(byte >> 4)])
            result.append(hex[Int(byte & 0x0f)])
        }
        return String(decoding: result, as: UTF8.self)
    }
}

extension BigSyncRecordPayload {
    /// The adopted scalar contract uses this same encoder for uploads and
    /// conflict preservation. That keeps recovery from inventing a second
    /// interpretation of Realm collections, UUIDs or encoded integer fields.
    static func record(
        from object: Object, recordID: CKRecord.ID, template: CKRecord? = nil,
        assetManager: PersistentAssetManager? = nil,
        assetWindow: PersistentAssetManager.PreparationWindow? = nil
    ) throws -> CKRecord {
        let schema = object.objectSchema
        let record = template ?? CKRecord(recordType: schema.className, recordID: recordID)
        guard record.recordID == recordID, record.recordType == schema.className else {
            throw BigSyncRecordRebaseError.inconsistentReceipt(recordID.recordName)
        }
        let skipped = (object as? SyncSkippablePropertiesModel)?.skipSyncingProperties() ?? []
        // Preflight before altering a supplied template or staging assets.
        // Collection transport has no representation for nil elements, and
        // the map wire format cannot retain canonically equivalent keys.
        let properties = schema.properties
        let primaryKey = schema.primaryKeyProperty?.name
        for property in properties
            where (property.isMap || (property.isOptional && (property.isArray || property.isSet)))
                && !skipped.contains(property.name) {
            guard !property.isOptional,
                  !property.isMap || BigSyncStringIdentity.realmMapKeysAreUnambiguous(object[property.name]) else {
                throw BigSyncRecordRebaseError.unsupportedField(property.name)
            }
        }
        let stringIntegers = (type(of: object) as? BigSyncStringEncodedIntegerModel.Type)?
            .bigSyncStringEncodedIntegerPropertyNames ?? []
        let clearedContext = BigSyncRecordLifecycle.noteContextToClear(object)
        for property in properties {
            let key = property.name
            guard key != primaryKey,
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
                    forRecordID: recordID.recordName, propertyName: key, window: assetWindow))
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

    func comparisonBase(for name: String) -> BigSyncRecordBaseline? {
        guard let base = realm.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name),
              base.namespace == context.namespace || (base.isComparisonInvalidated && base.namespace.isEmpty)
        else { return nil }
        return base
    }

    func submission(recordName: String) -> BigSyncRecordSubmission? {
        guard BigSyncRealmConfiguration.facts(for: realm).hasSubmissions else {
            return nil
        }
        return realm.object(ofType: BigSyncRecordSubmission.self,
            forPrimaryKey: BigSyncRecordPayload.identity([context.namespace, recordName]))
    }

    /// Resolve the exact slot once inside the owned write. A corrupt row
    /// occupying its primary key must never authorize a replay or replacement.
    func submissionSlot(recordName: String) throws -> (id: String, previous: BigSyncRecordSubmission?) {
        precondition(realm.isInWriteTransaction)
        try context.validate(in: realm)
        let id = BigSyncRecordPayload.identity([context.namespace, recordName])
        let previous = realm.object(ofType: BigSyncRecordSubmission.self, forPrimaryKey: id)
        if let previous {
            guard previous.namespace.utf8.elementsEqual(context.namespace.utf8),
                  previous.recordName.utf8.elementsEqual(recordName.utf8) else {
                throw BigSyncRecordRebaseError.inconsistentReceipt(recordName)
            }
        }
        return (id, previous)
    }

    func stage(record: CKRecord, generation: String, proof: BigSyncPreparedRecordBase,
               supersededNoteDigest: String? = nil) throws {
        let slot = try submissionSlot(recordName: record.recordID.recordName)
        guard slot.previous == nil else { return }
        var budget = BigSyncEvidenceBudget(context: context)
        _ = try stage(record: record, generation: generation, proof: proof,
                      supersededNoteDigest: supersededNoteDigest, slot: slot, budget: &budget)
    }

    func stage(record: CKRecord, generation: String, proof: BigSyncPreparedRecordBase,
               supersededNoteDigest: String?, slot: (id: String, previous: BigSyncRecordSubmission?),
               budget: inout BigSyncEvidenceBudget) throws -> String {
        precondition(realm.isInWriteTransaction && budget.context == context)
        let payload = try BigSyncRecordPayload.encode(record, supersededNoteDigest: supersededNoteDigest)
        do {
            try budget.admit(payload.count, in: realm, as: .submission(replacing: slot.previous))
        } catch BigSyncRecordContractError.evidenceCapacityExceeded {
            if payload.count <= budget.limit {
                budget.rejections?.spaceConstrainedTypes.insert(record.recordType)
            }
            throw BigSyncRecordContractError.evidenceCapacityExceeded
        }
        if let previous = slot.previous { realm.delete(previous) }
        let row = BigSyncRecordSubmission()
        row.id = slot.id
        row.recordName = record.recordID.recordName
        row.namespace = context.namespace
        row.schemaSignature = proof.schemaSignature
        row.generation = generation
        row.comparisonRevision = proof.revision
        row.payload = payload
        for (key, value) in proof.fields { row.fields[key] = value }
        let identity = row.identity(payload: payload, fields: proof.fields)
        realm.add(row)
        return identity
    }

    func isBlocked(recordName: String) -> Bool {
        guard BigSyncRealmConfiguration.facts(for: realm).hasConflicts else {
            return false
        }
        return !realm.objects(BigSyncRecordConflict.self).where {
            $0.namespace == context.namespace && $0.recordName == recordName && !$0.isResolved
        }.isEmpty
    }

    func preserveConflict(
        record: CKRecord, object: Object, generation: String, revision: String?,
        signature: String, incomingFields: [String: Data],
        reason: String = "missing-accepted-baseline", replacingID: String? = nil
    ) throws -> String {
        precondition(realm.isInWriteTransaction)
        try context.validate(in: realm)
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
        // Redelivery needs no CKRecord copies, asset reads or re-encoding.
        if realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: id) != nil {
            if let replacingID, id != replacingID { throw BigSyncRecordContractError.staleConflict }
            return id
        }
        let localRecord = try BigSyncRecordPayload.record(from: object, recordID: record.recordID)
        let local = try BigSyncRecordPayload.encode(localRecord)
        let remote = try BigSyncRecordPayload.encode(record)
        var budget = BigSyncEvidenceBudget(context: context)
        try budget.admit(local.count + remote.count, in: realm, as: .conflict(replacingID: replacingID))
        let row = BigSyncRecordConflict()
        row.id = id
        row.recordName = record.recordID.recordName
        row.entityType = record.recordType
        row.namespace = context.namespace
        row.schemaSignature = signature
        row.generation = generation
        row.comparisonRevision = revision
        row.reason = reason
        row.createdAt = BigSyncConflictReview.nextDate(in: realm, namespace: context.namespace, name: row.recordName)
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

    /// Use the journal's durable account and zone authority even for the
    /// first upload, when no accepted baseline exists. During a port, or
    /// with a custom provider lacking that authority, leave unverified
    /// archives for the next authorized adapter pass.
    static func recordNoteDeletion(
        _ note: Object, digest: Data?, mutation: BigSyncPendingMutation, in realm: Realm
    ) throws {
        precondition(realm.isInWriteTransaction)
        let type = type(of: note)
        guard realm.schema[BigSyncRecordSubmission.className()] != nil,
              realm.schema[BigSyncRecordConflict.className()] != nil else {
            throw BigSyncRecordContractError.missingEvidenceSchema(type.className())
        }
        let name = mutation.recordName
        var archivedDigests = Data()
        if let binding = mutation.replicaBindingGenerationIdentifier, !binding.isEmpty,
           !realm.objects(BigSyncRecordSubmission.self).where({ $0.recordName == name }).isEmpty {
            guard let identity = try BigSyncMutationTracking.currentJournalIdentity(
                verifyingPendingMutationsFor: [note], in: realm
            ) else { throw CancellationError() }
            if let context = identity.recordContext, context.binding == binding,
               mutation.accountScopeIdentifier == nil || mutation.accountScopeIdentifier == context.account {
                let store = BigSyncRecordEvidenceStore(context: context, realm: realm)
                if let row = store.submission(recordName: name),
                   let prior = try store.retireLiveNote(row, note: note, name: name, identity: identity) {
                    archivedDigests = try PropertyListEncoder().encode(prior)
                }
            }
        }
        guard digest != nil || !archivedDigests.isEmpty else { return }
        rememberPendingDeletion(digest ?? Data(), mutation: mutation, in: realm, archivedDigests: archivedDigests)
    }

    private func retireLiveNote(
        _ row: BigSyncRecordSubmission, note: Object, name: String, identity: BigSyncMutationJournalIdentity
    ) throws -> SupersededNote? {
        try Task.checkCancellation()
        guard !row.isInvalidated, row.recordName == name, row.namespace.utf8.elementsEqual(context.namespace.utf8),
              BigSyncPendingMutation.wasCreatedInMutationJournalIdentity(row.generation, identity: identity) else {
            throw BigSyncRecordRebaseError.inconsistentReceipt(name)
        }
        let candidate = BigSyncRecordSubmission(value: row)
        let expected = try candidate.checkedFieldDigests()
        guard let contract = try BigSyncCompiledRecordContract.compile(note),
              !note.isInvalidated, row.matchesCandidate(candidate, payload: candidate.payload, fields: expected) else {
            throw BigSyncRecordRebaseError.inconsistentReceipt(name)
        }
        let base = realm.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name)
        let revision = base.flatMap {
            ($0.namespace == context.namespace || ($0.isComparisonInvalidated && $0.namespace.isEmpty))
                ? $0.revision : nil
        }
        // Retire obsolete candidates without granting them replay rights.
        guard contract.acceptsBaselineSignature(row.schemaSignature), row.comparisonRevision == revision else {
            realm.delete(row)
            return nil
        }
        let record = try BigSyncRecordPayload.decode(candidate.payload)
        guard let zoneID = identity.recordAuthority?.transport.zoneID, record.recordID.zoneID == zoneID else {
            throw BigSyncRecordRebaseError.inconsistentReceipt(name)
        }
        let fields = try candidate.validatedFields(of: record, type: type(of: note))
        guard row.matchesCandidate(candidate, payload: candidate.payload, fields: fields) else {
            throw RealmSwiftInboundTargetChangedError(recordName: name)
        }
        guard let text = fields["text"] else { throw BigSyncRecordRebaseError.inconsistentReceipt(name) }
        guard record["isDeleted"] as? Bool != true else { return nil }
        let prior = SupersededNote(namespace: context.namespace, schemaSignature: row.schemaSignature,
            comparisonRevision: revision, textDigest: text, recordDigest: BigSyncRecordPayload.noteDigest(fields))
        realm.delete(row)
        return prior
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

    /// Valid only within the synchronous write that read the receipt.
    /// Capacity rejection must leave offline deletion evidence intact.
    struct PendingDeletion {
        fileprivate let receipt: BigSyncRecordConflict
        fileprivate let generation: String
        fileprivate let local: Data
        fileprivate let incoming: Data
        fileprivate let textDigests: [Data]
        let supersededNoteDigest: String?
    }

    @discardableResult
    func admitPendingDeletion(
        record: CKRecord, generation: String, contract: BigSyncCompiledRecordContract?,
        revision: String?
    ) throws -> String? {
        guard let pending = try pendingDeletion(record: record, generation: generation,
            contract: contract, revision: revision) else { return nil }
        try consume(pending, record: record)
        return pending.supersededNoteDigest
    }

    func consume(_ pending: PendingDeletion, record: CKRecord) throws {
        for digest in pending.textDigests {
            try rememberDeletedNoteText(digest, record: record)
        }
        // Identity providers invoked by receipt claims can reenter the
        // writer and reauthor this note, invalidating or replacing the row.
        try removePendingDeletion(pending, record: record)
    }

    /// Use only after the writer's last model or identity callout. Resolved
    /// preservation receipts do not contribute to the evidence byte budget.
    func commitNoteDeletionReceipts(
        _ pending: PendingDeletion?, textDigests: [Data], record: CKRecord, generation: String
    ) throws {
        let name = record.recordID.recordName
        if let pending {
            try removePendingDeletion(pending, record: record)
        } else if matchingPendingDeletion(record: record, generation: generation) != nil {
            throw RealmSwiftInboundTargetChangedError(recordName: name)
        }
        for digest in textDigests + (pending?.textDigests ?? []) {
            try rememberDeletedNoteTextInValidatedWrite(digest, record: record)
        }
    }

    private func removePendingDeletion(_ pending: PendingDeletion, record: CKRecord) throws {
        let receipt = pending.receipt
        let name = record.recordID.recordName
        guard !receipt.isInvalidated, receipt.isResolved, receipt.isPreservationReceipt,
              receipt.reason == Self.pendingReason, receipt.recordName == name,
              receipt.entityType == record.recordType, receipt.generation == pending.generation,
              receipt.localPayload == pending.local, receipt.incomingPayload == pending.incoming,
              realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)?.generation == pending.generation
        else { throw RealmSwiftInboundTargetChangedError(recordName: name) }
        realm.delete(receipt)
    }

    private func matchingPendingDeletion(record: CKRecord, generation: String) -> BigSyncRecordConflict? {
        let name = record.recordID.recordName
        let key = Self.pendingReason + ":" + name
        guard let receipt = realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: key),
              receipt.isResolved, receipt.isPreservationReceipt, receipt.reason == Self.pendingReason,
              receipt.entityType == record.recordType, receipt.recordName == name,
              receipt.generation == generation else { return nil }
        return receipt
    }

    func pendingDeletion(
        record: CKRecord, generation: String, contract: BigSyncCompiledRecordContract?,
        revision: String?
    ) throws -> PendingDeletion? {
        let name = record.recordID.recordName
        try context.validate(in: realm)
        guard let receipt = matchingPendingDeletion(record: record, generation: generation) else { return nil }
        var digests = [Data]()
        let local = receipt.localPayload
        if !local.isEmpty {
            guard local.count == 32 else {
                throw BigSyncRecordRebaseError.inconsistentReceipt(name)
            }
            digests.append(local)
        }
        var supersededNoteDigest: String?
        let incoming = receipt.incomingPayload
        if !incoming.isEmpty {
            guard incoming.count <= BigSyncRecordEvidenceLimits.maximumRecordBytes else {
                throw BigSyncRecordContractError.evidenceCapacityExceeded
            }
            let entry = try PropertyListDecoder().decode(SupersededNote.self, from: incoming)
            if entry.namespace.utf8.elementsEqual(context.namespace.utf8),
               contract?.acceptsBaselineSignature(entry.schemaSignature) == true,
               entry.comparisonRevision == revision || hasDisappearanceFence(name: name, revision: revision) {
                guard entry.textDigest.count == 32,
                      BigSyncCompiledRecordContract.isValidHexSignature(entry.recordDigest) else {
                    throw BigSyncRecordRebaseError.inconsistentReceipt(name)
                }
                // The local deletion still covers this text after physical disappearance.
                // Treat the full prior payload as a comparison ancestor only at its original revision.
                if entry.textDigest != local { digests.append(entry.textDigest) }
                if entry.comparisonRevision == revision {
                    supersededNoteDigest = entry.recordDigest
                }
            }
        }
        return PendingDeletion(receipt: receipt, generation: generation, local: local, incoming: incoming,
                               textDigests: digests, supersededNoteDigest: supersededNoteDigest)
    }

    private func hasDisappearanceFence(name: String, revision: String?) -> Bool {
        guard let revision, !revision.isEmpty,
              let base = realm.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name) else { return false }
        return base.isComparisonInvalidated && base.revision == revision
            && base.namespace.utf8.elementsEqual(context.namespace.utf8)
    }

    /// Claim the recovery identity for known deleted text. A stale device
    /// may re-send that text with newer context after the baseline is blank.
    /// The receipt needs only the hash, never a recovery copy or its text.
    func rememberDeletedNoteText(_ textDigest: Data, record: CKRecord) throws {
        try context.validate(in: realm)
        try rememberDeletedNoteTextInValidatedWrite(textDigest, record: record)
    }

    private func rememberDeletedNoteTextInValidatedWrite(_ textDigest: Data, record: CKRecord) throws {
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
            $0.id.starts(with: prefix) && $0.entityType == entity && $0.isResolved && $0.isPreservationReceipt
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

    @discardableResult
    func preserveNoteCopy(
        losingObject: Object, record: CKRecord, fieldNames: Set<String>
    ) throws -> Bool {
        let type = type(of: losingObject)
        guard let key = losingObject.objectSchema.primaryKeyProperty, key.type == .UUID,
              type.className() == record.recordType else {
            throw BigSyncRecordContractError.invalidDeclaration(type.className())
        }
        let fields = try BigSyncRecordFingerprint.fields(of: losingObject)
        let hash = notePreservationHash(recordName: record.recordID.recordName, zone: record.recordID.zoneID,
                                        fields: fields, fieldNames: fieldNames)
        try context.validate(in: realm)
        guard try claimNoteReceipt(hash: hash, record: record, reason: "note-copy-preserved") else { return false }
        let uuid = Self.copyUUID(hash)
        if realm.object(ofType: type, forPrimaryKey: uuid) != nil {
            // Preserve the user's edits or deletion of an existing recovery copy.
            return false
        }
        var values = [String: Any]()
        for property in losingObject.objectSchema.properties where property.type != .linkingObjects {
            values[property.name] = losingObject[property.name] ?? NSNull()
        }
        values[key.name] = uuid
        values["isDeleted"] = false
        let copy = realm.create(type, value: values)
        try (copy as? ChangeMetadataRecordable)?.journalCurrentValuePreservingChangeMetadata(at: Date())
        return true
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
        let receiptID = Self.noteReceiptPrefix + hash
        if let receipt = realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: receiptID) {
            guard receipt.isPreservationReceipt, receipt.isResolved,
                  receipt.recordName == record.recordID.recordName,
                  receipt.entityType == record.recordType else {
                throw BigSyncRecordContractError.staleConflict
            }
            return false
        }
        makeRoomForResolvedReceipt(reason: reason)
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

    private func makeRoomForResolvedReceipt(reason: String) {
        // Separate caps keep bulk note deletion from evicting the receipts
        // which prevent already deleted recovery copies from reappearing.
        // Receipt identity spans binding rotations for one account and zone.
        // Other accounts and zones cannot evict this owner's replay protection.
        let owner = context.preservationNamespace
        let existingReceipts = realm.objects(BigSyncRecordConflict.self).where {
            $0.isPreservationReceipt && $0.isResolved && $0.reason == reason
                && $0.namespace.starts(with: owner)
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
