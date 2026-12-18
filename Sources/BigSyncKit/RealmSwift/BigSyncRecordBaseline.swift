import CloudKit
import CryptoKit
import Foundation
import Realm
import RealmSwift

/// Local comparison evidence, never an upload journal or CloudKit model. Keep
/// this in the target Realm so an import and its new base commit or roll back
/// together. Only one set of field digests is retained, not payload history.
public final class BigSyncRecordBaseline: Object {
    @Persisted(primaryKey: true) public var recordName = ""
    @Persisted public var namespace = ""
    @Persisted public var revision = ""
    @Persisted public var isComparisonInvalidated = false
    @Persisted public var serverChangeTag: String?
    @Persisted public var schemaSignature = ""
    /// The CAS template belongs to the accepted base, not a separately
    /// published tracking cache. No user payload or historical versions.
    @Persisted public var acceptedSystemFields: Data?
    @Persisted public var fields: Map<String, Data>
}

public extension BigSyncMutationPolicy {
    /// Call before opening every target Realm used by writers or the adapter.
    /// Undeclared records remain indivisible; models may declare independent
    /// fields or an epoch bundle without implementing reconciliation callbacks.
    static func objectTypesWithRecordRebasing(
        _ objectTypes: [ObjectBase.Type]
    ) -> [ObjectBase.Type] {
        var result = objectTypes
        var existingNames = Set(objectTypes.map { $0.className() })
        for type in BigSyncLocalRecordEvidence.objectTypes {
            if existingNames.insert(type.className()).inserted {
                result.append(type)
            }
        }
        return result
    }

    static func enableRecordRebasing(in configuration: inout Realm.Configuration) {
        guard let currentTypes = configuration.objectTypes else {
            preconditionFailure("enableRecordRebasing requires explicit objectTypes")
        }
        let updatedTypes = objectTypesWithRecordRebasing(currentTypes)
        if updatedTypes.count != currentTypes.count {
            configuration.objectTypes = updatedTypes
        }
    }
}

/// A schema declaration, not an application callback. A lifetime bundle keeps
/// every field together except explicitly independent fields. Newly added
/// fields therefore default to the bundle instead of silently escaping it.
public enum BigSyncRecordRebasePolicy: Sendable, Equatable {
    case disabled
    case atomicRecord
    case independentFields
    case lifetimeBundle(lifetimeField: String, independentFields: Set<String>)
}

public protocol BigSyncRecordRebasePolicyProviding {
    static var bigSyncRecordRebasePolicy: BigSyncRecordRebasePolicy { get }
}

public enum BigSyncRecordRebaseError: Error {
    case unsupportedField(String)
    case invalidPolicy
    case missingBaseline(String)
    case inconsistentReceipt(String)
    case invalidLifetime
    case lifetimeOverflow
}

/// Pure three-way selection. Sets/maps/lists are single fields; this is not a
/// collection CRDT. A genuine same-field collision uses the supplied existing
/// record-clock decision. A lifetime change wins over edits in the old lifetime;
/// concurrent lifetime changes use their opaque IDs as a shared deterministic
/// tie-break, independent of unrelated title/difficulty clocks on either row.
enum BigSyncRecordRebasePlanner {
    static func incomingFields(
        base: [String: Data], local: [String: Data], remote: [String: Data],
        policy: BigSyncRecordRebasePolicy,
        preferRemoteOnConflict: Bool,
        localLifetime: String?, remoteLifetime: String?
    ) throws -> Set<String> {
        guard Set(base.keys) == Set(local.keys),
              Set(local.keys) == Set(remote.keys) else {
            throw BigSyncRecordRebaseError.invalidPolicy
        }
        let keys = Set(local.keys)
        var incoming = Set<String>()
        for key in keys {
            if local[key] == base[key]
                || (remote[key] != base[key] && preferRemoteOnConflict) {
                incoming.insert(key)
            }
        }
        switch policy {
        case .disabled:
            return []
        case .atomicRecord:
            return local == base || (remote != base && preferRemoteOnConflict)
                ? keys : []
        case .independentFields:
            return incoming
        case let .lifetimeBundle(lifetimeField, independentFields):
            guard keys.contains(lifetimeField),
                  independentFields.isSubset(of: keys),
                  !independentFields.contains(lifetimeField) else {
                throw BigSyncRecordRebaseError.invalidPolicy
            }
            let bundle = keys.subtracting(independentFields)
            let useRemote: Bool
            if local[lifetimeField] != remote[lifetimeField] {
                if let ordered = try BigSyncLifetimeID.prefersIncoming(
                    local: localLifetime, incoming: remoteLifetime
                ) {
                    useRemote = ordered
                } else if local[lifetimeField] == base[lifetimeField] {
                    useRemote = true
                } else if remote[lifetimeField] == base[lifetimeField] {
                    useRemote = false
                } else {
                    // Comparing IDs is an arbitration rule, not chronology.
                    // It must be the same on all members of a lifetime bundle.
                    // Opaque legacy lifetimes retain their literal identity.
                    // Swift's canonical String ordering can tie different UTF-8
                    // IDs, causing each replica to preserve its own bundle.
                    // Presence is also identity: an absent optional epoch and
                    // a present empty legacy epoch have different fingerprints.
                    // Do not let both replicas retain their own bundle by
                    // coalescing those two values to the same empty String.
                    switch (localLifetime, remoteLifetime) {
                    case (nil, .some):
                        useRemote = true
                    case let (.some(local), .some(remote)):
                        useRemote = local.utf8.lexicographicallyPrecedes(remote.utf8)
                    default:
                        useRemote = false
                    }
                }
            } else if bundle.allSatisfy({ local[$0] == base[$0] }) {
                useRemote = true
            } else if bundle.allSatisfy({ remote[$0] == base[$0] }) {
                useRemote = false
            } else {
                useRemote = preferRemoteOnConflict
            }
            incoming.subtract(bundle)
            if useRemote { incoming.formUnion(bundle) }
            return incoming
        }
    }
}

/// Fingerprints are made from Realm's decoded representation, on its owning
/// executor. This avoids a second CloudKit decoder and normalizes URL/UUID,
/// unordered sets/maps, nil/empty collections and millisecond Date precision.
/// Relationships are deliberately outside this first capability: their deferred
/// materialization has a separate commit boundary and must not be fingerprinted
/// as though an unresolved target were an authored clear.
enum BigSyncRecordFingerprint {
    static let metadata: Set<String> = [
        "createdAt", "modifiedAt", "explicitlyModifiedAt",
    ]

    static func milliseconds(_ date: Date) -> Int64? {
        Int64(exactly: (date.timeIntervalSinceReferenceDate * 1_000).rounded())
    }

    static func datesEqual(_ lhs: Date, _ rhs: Date) -> Bool {
        guard let value = milliseconds(lhs) else { return false }
        return value == milliseconds(rhs)
    }

    static func properties(of object: Object) -> [Property] {
        let skipped = (object as? SyncSkippablePropertiesModel)?.skipSyncingProperties() ?? []
        return properties(of: object, schema: object.objectSchema, skipped: skipped)
    }

    static func properties(of object: Object, schema: ObjectSchema, skipped: Set<String>) -> [Property] {
        let primaryKeyName = schema.primaryKeyProperty?.name
        let metadataFields = BigSyncRecordLifecycle.metadataFields(for: object)
        return schema.properties.filter {
            $0.name != primaryKeyName
                && $0.type != .linkingObjects
                && !skipped.contains($0.name)
                && !metadataFields.contains($0.name)
        }
    }

    static func supports(_ object: Object) -> Bool {
        supports(properties: properties(of: object))
    }

    static func supports(properties: [Property]) -> Bool {
        properties.allSatisfy {
            switch $0.type {
            case .int, .bool, .float, .double, .string, .date, .data, .UUID:
                true
            default:
                false
            }
        }
    }

    static func fields(of object: Object) throws -> [String: Data] {
        try fields(of: object, properties: properties(of: object))
    }

    static func fields(of object: Object, properties: [Property]) throws -> [String: Data] {
        var fields = [String: Data](minimumCapacity: properties.count)
        for property in properties {
            let name = property.name
            let value = object[name]
            let type = property.type
            if property.isMap {
                fields[name] = try mapDigest(value, type: type)
            } else if property.isArray || property.isSet {
                guard let collection = value as? RLMSwiftCollectionBase else {
                    throw BigSyncRecordRebaseError.unsupportedField(name)
                }
                let storage = collection._rlmCollection
                let count = storage.count
                guard count > 0 else {
                    fields[name] = emptyCollectionDigest
                    continue
                }
                var hash = SHA256()
                if property.isSet {
                    // Only unordered sets need the intermediate element digests.
                    var elements = try (0..<count).map { try scalar(storage[$0], type: type) }
                    elements.sort { $0.lexicographicallyPrecedes($1) }
                    for digest in elements { append(digest, to: &hash) }
                } else {
                    for index in 0..<count {
                        append(try scalar(storage[index], type: type), to: &hash)
                    }
                }
                fields[name] = Data(hash.finalize())
            } else {
                fields[name] = try scalar(value, type: type)
            }
        }
        return fields
    }

    // Preserve the released length-prefixed SHA-256 format. Stream the
    // length directly from the stack instead of allocating a Data per part.
    private static func append(_ part: Data, to hash: inout SHA256) {
        var length = UInt64(part.count).bigEndian
        withUnsafeBytes(of: &length) { hash.update(bufferPointer: $0) }
        hash.update(data: part)
    }

    private static let emptyCollectionDigest = Data(SHA256.hash(data: Data()))
    private static let missingDigest = scalarDigest(nil)
    private static let falseDigest = scalarDigest(Data([0]))
    static let trueDigest = scalarDigest(Data([1]))
    private static let emptyScalarDigest = scalarDigest(Data())

    private static func scalarDigest(_ bytes: Data?) -> Data {
        var hash = SHA256()
        // An eight-byte length of one followed by the presence byte.
        hash.update(data: bytes == nil ? absentHeader : presentHeader)
        if let bytes { append(bytes, to: &hash) }
        return Data(hash.finalize())
    }

    static func textDigest(_ text: String) -> Data {
        text.isEmpty ? emptyScalarDigest : scalarDigest(Data(text.utf8))
    }

    private static let absentHeader = Data([0, 0, 0, 0, 0, 0, 0, 1, 0])
    private static let presentHeader = Data([0, 0, 0, 0, 0, 0, 0, 1, 1])

    private static func scalar(_ value: Any?, type: PropertyType) throws -> Data {
        guard let value, !(value is NSNull) else { return missingDigest }
        let bytes: Data
        switch type {
        case .int:
            guard let number = value as? NSNumber else { throw unsupported(type) }
            bytes = Data(String(number.int64Value).utf8)
        case .bool:
            guard let number = value as? NSNumber else { throw unsupported(type) }
            return number.boolValue ? trueDigest : falseDigest
        case .float, .double:
            guard let number = value as? NSNumber else { throw unsupported(type) }
            let numberValue = type == .float ? Double(number.floatValue) : number.doubleValue
            guard numberValue.isFinite else { throw unsupported(type) }
            bytes = Data(String((numberValue == 0 ? 0.0 : numberValue).bitPattern).utf8)
        case .string:
            if let url = value as? URL { bytes = Data(url.absoluteString.utf8) }
            else if let text = value as? String { return textDigest(text) }
            else { throw unsupported(type) }
        case .date:
            guard let date = value as? Date else { throw unsupported(type) }
            guard let integer = milliseconds(date) else { throw unsupported(type) }
            bytes = Data(String(integer).utf8)
        case .data:
            guard let data = value as? Data else { throw unsupported(type) }
            bytes = data
        case .UUID:
            guard let uuid = value as? UUID else { throw unsupported(type) }
            bytes = Data(uuid.uuidString.lowercased().utf8)
        default:
            throw unsupported(type)
        }
        return bytes.isEmpty ? emptyScalarDigest : scalarDigest(bytes)
    }

    private static func unsupported(_ type: PropertyType) -> BigSyncRecordRebaseError {
        .unsupportedField(String(describing: type))
    }

    private static func mapDigest(_ value: Any?, type: PropertyType) throws -> Data {
        // Read the same decoded Realm representation used for lists and sets.
        // Casting Map<String, Int> cannot handle Int8/16/32/64, optional values,
        // or PersistableEnum wrappers even though the schema advertises them as
        // the same supported scalar type. Realm's bridge preserves stored null
        // as NSNull, distinct from a missing key, without generic Optional boxing.
        guard let collection = value as? RLMSwiftCollectionBase,
              let map = collection._rlmCollection as? RLMDictionary<AnyObject, AnyObject> else {
            throw unsupported(type)
        }
        guard map.count > 0 else { return emptyCollectionDigest }
        // Keep Realm's original key for lookup, including when two keys
        // compare equal in Swift but have distinct UTF-8 spellings.
        var keys = try map.allKeys.map { rawKey -> (String, AnyObject) in
            guard let key = rawKey as? String else { throw unsupported(type) }
            return (key, rawKey)
        }
        keys.sort { BigSyncStringIdentity.mapKeyPrecedes($0.0, $1.0) }
        var hash = SHA256()
        for (key, rawKey) in keys {
            guard let element = map.object(forKey: rawKey) else { throw unsupported(type) }
            append(Data(key.utf8), to: &hash)
            append(try scalar(element, type: type), to: &hash)
        }
        return Data(hash.finalize())
    }
}


/// The journal reader and adapter must construct identical transport names.
/// A replica binding alone does not identify an account, container or zone.
struct BigSyncRecordTransport: Sendable {
    let containerIdentifier: String
    let databaseScopeRawValue: Int
    let zoneID: CKRecordZone.ID

    func context(account: String, binding: String) -> BigSyncRecordRebaseContext {
        let parts = [account, containerIdentifier, String(databaseScopeRawValue),
                     zoneID.ownerName, zoneID.zoneName, binding]
        return .init(
            namespace: parts.map { "\($0.utf8.count):\($0)" }.joined(),
            account: account, binding: binding,
            preservationNamespace: parts.dropLast().map { "\($0.utf8.count):\($0)" }.joined()
        )
    }
}

struct BigSyncRecordRebaseContext: Sendable, Equatable, Hashable {
    let namespace: String
    let account: String
    let binding: String
    let preservationNamespace: String

    init(namespace: String, account: String, binding: String,
         preservationNamespace: String? = nil) {
        self.namespace = namespace
        self.account = account
        self.binding = binding
        self.preservationNamespace = preservationNamespace ?? namespace
    }

    func validate(in realm: Realm) throws {
        guard let identity = try BigSyncMutationTracking.currentJournalIdentity(
            verifyingPendingMutationsFor: [Object](), in: realm
        ), identity.replicaBindingGenerationIdentifier == binding else {
            throw CancellationError()
        }
    }
}

/// Immutable preparation-time evidence. A late receipt may advance this base
/// under a newer local edit, but never over a base installed by a newer import.
struct BigSyncPreparedRecordBase: Sendable {
    let context: BigSyncRecordRebaseContext
    let revision: String?
    let fields: [String: Data]
    let schemaSignature: String
    /// Identity of the one durable candidate, not of its payload alone. The
    /// accepted baseline uses this as its revision for idempotent target-first
    /// acknowledgement recovery. No receipt history or new Realm field.
    let submissionIdentity: String?

    init(context: BigSyncRecordRebaseContext, revision: String?, fields: [String: Data],
         schemaSignature: String = "", submissionIdentity: String? = nil) {
        self.context = context
        self.revision = revision
        self.fields = fields
        self.schemaSignature = schemaSignature
        self.submissionIdentity = submissionIdentity
    }
}

/// Realm can store byte-distinct keys that Swift treats as equal. Never
/// collapse ambiguous persisted evidence into a usable comparison proof.
func checkedRecordFieldDigests(_ fields: Map<String, Data>, recordName: String) throws -> [String: Data] {
    var result = [String: Data](minimumCapacity: fields.count)
    for field in fields {
        guard result.updateValue(field.value, forKey: field.key) == nil else {
            throw BigSyncRecordRebaseError.inconsistentReceipt(recordName)
        }
    }
    return result
}

extension BigSyncRecordBaseline {
    func checkedFieldDigests() throws -> [String: Data] {
        try checkedRecordFieldDigests(fields, recordName: recordName)
    }

    static func isEnabled(in realm: Realm) -> Bool {
        BigSyncRealmConfiguration.facts(for: realm).hasRecordBaselines
    }

    static func isEnabled(in configuration: Realm.Configuration) -> Bool {
        // Merely linking BigSyncKit can make the table visible to Realm's
        // automatic schema discovery. That is not consent to change merging.
        configuration.objectTypes?.contains { $0.className() == className() } == true
    }

    @discardableResult
    static func install(recordName: String, namespace: String,
                        fields: [String: Data], serverChangeTag: String? = nil,
                        schemaSignature: String = "", systemFields: Data? = nil,
                        acceptedRevision: String? = nil, in realm: Realm) -> Bool {
        precondition(realm.isInWriteTransaction)
        let existing = realm.object(ofType: Self.self, forPrimaryKey: recordName)
        if let existing, !existing.isComparisonInvalidated, existing.namespace == namespace,
           existing.serverChangeTag == serverChangeTag, existing.schemaSignature == schemaSignature,
           acceptedRevision == nil || existing.revision == acceptedRevision,
           existing.fields.count == fields.count,
           fields.allSatisfy({ existing.fields[$0.key] == $0.value }) {
            // Backfill metadata without inventing another semantic revision.
            if existing.acceptedSystemFields == nil, let systemFields {
                existing.acceptedSystemFields = systemFields
            }
            return false
        }
        let row = existing ?? Self()
        if existing == nil { row.recordName = recordName }
        row.namespace = namespace
        row.schemaSignature = schemaSignature
        row.isComparisonInvalidated = false
        row.serverChangeTag = serverChangeTag
        row.acceptedSystemFields = systemFields
        row.revision = acceptedRevision ?? UUID().uuidString
        row.fields.removeAll()
        for (name, digest) in fields { row.fields[name] = digest }
        realm.add(row, update: .modified)
        return true
    }

    static func invalidate(
        recordName: String,
        namespace: String? = nil,
        schemaSignature: String? = nil,
        in realm: Realm
    ) {
        precondition(realm.isInWriteTransaction)
        guard isEnabled(in: realm) else { return }
        let existing = realm.object(ofType: Self.self, forPrimaryKey: recordName)
        // Keep a revision even when the first upload has not established a base.
        // Removing the row would turn delete/resurrection back into nil and let
        // an older nil-based receipt install an ancestor from the previous life.
        let row = existing ?? Self()
        if existing == nil { row.recordName = recordName }
        if let namespace { row.namespace = namespace }
        if let schemaSignature { row.schemaSignature = schemaSignature }
        row.isComparisonInvalidated = true
        row.serverChangeTag = nil
        row.acceptedSystemFields = nil
        row.revision = UUID().uuidString
        row.fields.removeAll()
        realm.add(row, update: .modified)
    }
}
