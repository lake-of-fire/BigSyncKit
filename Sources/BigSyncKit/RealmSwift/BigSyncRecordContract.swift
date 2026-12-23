import CryptoKit
import Foundation
import RealmSwift

/// A model's transport lifecycle, not its visibility. A retained tombstone is
/// a versioned save with isDeleted == true; only an explicit erasure operation
/// outside ordinary synchronization may physically remove that record.
public enum BigSyncRecordDeletionBehavior: String, Sendable {
    case physical
    case retained
    /// Single-use UUID notes save a blank-text tombstone under the accepted
    /// change tag. Older clients may still physically remove the record.
    case versionedNote
}

/// One immutable description shared by authoring, inbound comparison, upload
/// preparation, receipt acknowledgement and cleanup. No application merge
/// callbacks or additional clocks participate in this contract.
public struct BigSyncRecordContract: Sendable, Equatable {
    public let policy: BigSyncRecordRebasePolicy
    public let deletion: BigSyncRecordDeletionBehavior
    public let semanticMetadataFields: Set<String>
    public let atomicFieldGroups: [Set<String>]
    public let expectedFields: Set<String>?
    public let preserveConflictingFields: Set<String>
    public let incomingRepresentation: BigSyncIncomingRepresentationPolicy

    public init(
        policy: BigSyncRecordRebasePolicy,
        deletion: BigSyncRecordDeletionBehavior = .physical,
        semanticMetadataFields: Set<String> = [],
        atomicFieldGroups: [Set<String>] = [],
        expectedFields: Set<String>? = nil,
        preserveConflictingFields: Set<String> = [],
        incomingRepresentation: BigSyncIncomingRepresentationPolicy = .strict
    ) {
        self.policy = policy
        self.deletion = deletion
        self.semanticMetadataFields = semanticMetadataFields
        self.atomicFieldGroups = atomicFieldGroups
        self.expectedFields = expectedFields
        self.preserveConflictingFields = preserveConflictingFields
        self.incomingRepresentation = incomingRepresentation
    }
}

public protocol BigSyncRecordContractProviding: BigSyncRecordRebasePolicyProviding {
    static var bigSyncRecordContract: BigSyncRecordContract { get }
}

public extension BigSyncRecordContractProviding {
    static var bigSyncRecordRebasePolicy: BigSyncRecordRebasePolicy {
        bigSyncRecordContract.policy
    }
}

public extension ChangeMetadataRecordable where Self: Object {
    /// Author a user deletion in the caller's Realm transaction, even offline.
    /// Older queued deletes are sanitized separately by upload preparation.
    func deleteVersionedNote(at date: Date = Date()) throws {
        guard let realm, realm.isInWriteTransaction,
              BigSyncRecordLifecycle.usesVersionedNoteDeletion(type(of: self)) else {
            throw BigSyncRecordContractError.invalidDeclaration(objectSchema.className)
        }
        guard !isDeleted else { return }
        // An explicit partial schema must not turn an offline deletion into
        // an unjournaled write or strand a staged live payload. A journal-only
        // Realm still has no comparison evidence to manage.
        guard realm.schema[BigSyncPendingMutation.className()] != nil else {
            throw BigSyncRecordContractError.missingEvidenceSchema(objectSchema.className)
        }
        guard case .tracked = BigSyncMutationTrackingRegistry.mutationContext(
            className: objectSchema.className, in: realm
        ).trackingStatus else {
            throw BigSyncRecordContractError.invalidDeclaration(objectSchema.className)
        }
        if BigSyncRealmConfiguration.facts(for: realm).hasExplicitTypes,
           BigSyncLocalRecordEvidence.objectTypes.contains(where: { realm.schema[$0.className()] != nil }),
           !BigSyncLocalRecordEvidence.classNames.allSatisfy({ realm.schema[$0] != nil }) {
            throw BigSyncRecordContractError.missingEvidenceSchema(objectSchema.className)
        }
        let digest = (self["text"] as? String)?.isEmpty == false
            ? try BigSyncRecordFingerprint.fields(of: self)["text"] : nil
        isDeleted = true
        BigSyncRecordLifecycle.scrubDeletedNote(self)
        try refreshChangeMetadataThrowing(explicitlyModified: true, at: date)
        if BigSyncRecordBaseline.isEnabled(in: realm),
           let name = BigSyncRecordIdentity.recordName(for: self),
           let mutation = realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name) {
            try BigSyncRecordEvidenceStore.recordNoteDeletion(self, digest: digest, mutation: mutation, in: realm)
        }
    }
}

/// All local evidence is registered and excluded together. The target journal
/// remains the only source of latest upload work; these tables never upload.
public enum BigSyncLocalRecordEvidence {
    public static var objectTypes: [ObjectBase.Type] {
        [BigSyncRecordBaseline.self, BigSyncRecordSubmission.self,
         BigSyncRecordConflict.self]
    }

    static var classNames: [String] {
        [BigSyncPendingMutation.className()] + objectTypes.map { $0.className() }
    }
}

public enum BigSyncRecordContractError: Error, Equatable {
    case missingEvidenceSchema(String)
    case invalidDeclaration(String)
    case unclassifiedFields(String)
    case missingRetainedTarget(String)
    case unexpectedPhysicalDeletion(String)
    case evidenceCapacityExceeded
    case staleConflict
}

/// These predicates do not inspect a tracking state or a mutation generation.
/// Queue transitions cannot change a model's deletion representation.
enum BigSyncRecordLifecycle {
    static func usesVersionedNoteDeletion(_ type: Object.Type) -> Bool {
        (type as? BigSyncRecordContractProviding.Type)?.bigSyncRecordContract.deletion == .versionedNote
    }

    // Reader note attachments and task status are optional scalars. Keep
    // server identity, lifecycle and clocks so a conditional delete can still
    // win against a stale client. Avoid retaining user context on the marker.
    static func noteContextToClear(_ object: Object) -> Set<String> {
        guard (object as? SoftDeletable)?.isDeleted == true,
              usesVersionedNoteDeletion(type(of: object)) else { return [] }
        return noteContextToClear(properties: BigSyncRecordFingerprint.properties(of: object))
    }

    static func noteContextToClear(properties: [Property]) -> Set<String> {
        Set(properties.compactMap { property in
            guard property.isOptional, !property.isArray, !property.isMap, !property.isSet,
                  property.name != "isDeleted", property.name != "text" else { return nil }
            return property.name
        })
    }

    @discardableResult
    static func scrubDeletedNote(_ object: Object) -> Bool {
        guard (object as? SoftDeletable)?.isDeleted == true,
              usesVersionedNoteDeletion(type(of: object)) else { return false }
        return scrubDeletedNote(object, clearing: noteContextToClear(object))
    }

    /// The caller has already resolved the model's versioned-note policy.
    @discardableResult
    static func scrubDeletedNote(_ object: Object, clearing context: @autoclosure () -> Set<String>) -> Bool {
        var changed = false
        if (object["text"] as? String)?.isEmpty == false {
            object.setValue("", forKey: "text")
            changed = true
        }
        for field in context() {
            if let value = object[field], !(value is NSNull) {
                object.setValue(nil, forKey: field)
                changed = true
            }
        }
        return changed
    }

    static func retainsTombstone(_ type: Object.Type) -> Bool {
        if let contract = (type as? BigSyncRecordContractProviding.Type)?.bigSyncRecordContract,
           contract.deletion != .physical { return true }
        guard type is BigSyncRetainsSyncedTombstone.Type else { return false }
        return (type.init() as? BigSyncRetainsSyncedTombstone)?.retainsSyncedTombstone == true
    }

    static func isPhysicalDeletion(_ object: Object) -> Bool {
        (object as? SoftDeletable)?.isDeleted == true
            && !retainsTombstone(type(of: object))
    }

    static func metadataFields(for object: Object) -> Set<String> {
        BigSyncRecordFingerprint.metadata.subtracting(
            (type(of: object) as? BigSyncRecordContractProviding.Type)?
                .bigSyncRecordContract.semanticMetadataFields ?? []
        )
    }
}

struct BigSyncCompiledRecordContract: Sendable {
    let declaration: BigSyncRecordContract
    let signature: String
    /// Legacy signatures accepted for existing on-disk baselines and submissions
    /// across contract-hash migrations (exact pre-skip-filter `v2` signatures
    /// and transitional `v1` signatures) without blindly accepting arbitrary or
    /// corrupt signatures.
    let legacyAcceptedSignatures: Set<String>

    func acceptsBaselineSignature(_ candidate: String) -> Bool {
        candidate == signature || legacyAcceptedSignatures.contains(candidate)
    }

    static func isValidHexSignature(_ candidate: String) -> Bool {
        candidate.utf8.count == 64 && candidate.utf8.allSatisfy { byte in
            (byte >= 48 && byte <= 57) || (byte >= 97 && byte <= 102)
        }
    }

    private struct CacheKey: Hashable {
        let typeIdentifier: ObjectIdentifier
        let skippedProperties: Set<String>
        let stringIntegers: Set<String>
    }

    private final class Cache: @unchecked Sendable {
        let lock = NSLock()
        var entries = [CacheKey: BigSyncCompiledRecordContract]()
    }
    private static let cache = Cache()

    static func compile(_ type: Object.Type) throws -> Self? {
        guard type is BigSyncRecordContractProviding.Type else {
            return nil
        }
        return try compile(type.init())
    }

    static func compile(_ object: Object) throws -> Self? {
        try compile(object, validatingFields: false)
    }

    fileprivate static func compile(_ object: Object, validatingFields: Bool) throws -> Self? {
        let objectType = type(of: object)
        guard let provider = objectType as? BigSyncRecordContractProviding.Type else {
            return nil
        }
        let contract = provider.bigSyncRecordContract
        let skipped = (object as? SyncSkippablePropertiesModel)?.skipSyncingProperties() ?? []
        let stringIntegers = (objectType as? BigSyncStringEncodedIntegerModel.Type)?
            .bigSyncStringEncodedIntegerPropertyNames ?? []
        let key = CacheKey(typeIdentifier: ObjectIdentifier(objectType),
                           skippedProperties: skipped, stringIntegers: stringIntegers)
        let cached = cache.lock.withLock { cache.entries[key] }.flatMap {
            $0.declaration == contract ? $0 : nil
        }
        if !validatingFields, let cached { return cached }

        // Configuration validation must check field support even on a cache hit.
        let schema = object.objectSchema
        let properties = BigSyncRecordFingerprint.properties(of: object, schema: schema, skipped: skipped)
        if validatingFields && !BigSyncRecordFingerprint.supports(properties: properties) {
            throw BigSyncRecordContractError.invalidDeclaration(schema.className)
        }
        if let cached { return cached }
        let compiled = try compileUncached(
            object, schema: schema, fields: Set(properties.map(\.name)), key: key, contract: contract
        )
        cache.lock.withLock { cache.entries[key] = compiled }
        return compiled
    }

    static func validateDeclaration(
        _ object: Object,
        schema: ObjectSchema,
        fields: Set<String>,
        contract: BigSyncRecordContract
    ) throws {
        let name = schema.className
        guard contract.policy != .disabled,
              contract.semanticMetadataFields.isSubset(of: BigSyncRecordFingerprint.metadata),
              !contract.semanticMetadataFields.contains("modifiedAt"),
              !contract.semanticMetadataFields.contains("explicitlyModifiedAt"),
              contract.preserveConflictingFields.isSubset(of: fields) else {
            throw BigSyncRecordContractError.invalidDeclaration(name)
        }
        if let expected = contract.expectedFields, fields != expected {
            throw BigSyncRecordContractError.unclassifiedFields(name)
        }
        try contract.incomingRepresentation.validate(for: object)
        var grouped = Set<String>()
        for group in contract.atomicFieldGroups {
            guard !group.isEmpty, group.isSubset(of: fields), grouped.isDisjoint(with: group) else {
                throw BigSyncRecordContractError.invalidDeclaration(name)
            }
            grouped.formUnion(group)
        }
        if case let .lifetimeBundle(lifetime, independent) = contract.policy {
            guard fields.contains(lifetime), !independent.contains(lifetime),
                  independent.isSubset(of: fields),
                  contract.atomicFieldGroups.allSatisfy({ $0.isSubset(of: independent) }) else {
                throw BigSyncRecordContractError.invalidDeclaration(name)
            }
        } else if contract.deletion == .retained {
            // Reusable retained identities require an explicit lifetime order.
            throw BigSyncRecordContractError.invalidDeclaration(name)
        }
        if contract.deletion == .versionedNote {
            guard object is ChangeMetadataRecordable, fields.contains("isDeleted"),
                  contract.preserveConflictingFields == ["text"],
                  let text = schema.properties.first(where: { $0.name == "text" }),
                  text.type == .string, !text.isOptional, !text.isArray, !text.isMap, !text.isSet else {
                throw BigSyncRecordContractError.invalidDeclaration(name)
            }
        }
        if !contract.preserveConflictingFields.isEmpty {
            guard schema.primaryKeyProperty?.type == .UUID,
                  contract.policy == .independentFields,
                  contract.deletion != .retained else {
                throw BigSyncRecordContractError.invalidDeclaration(name)
            }
        }
    }

    private static func compileUncached(
        _ object: Object,
        schema: ObjectSchema,
        fields: Set<String>,
        key: CacheKey,
        contract: BigSyncRecordContract
    ) throws -> Self {
        let name = schema.className
        try Self.validateDeclaration(
            object,
            schema: schema,
            fields: fields,
            contract: contract
        )
        var contractBodyParts = contract.incomingRepresentation.signatureParts
        switch contract.policy {
        case .disabled: contractBodyParts.append("disabled")
        case .atomicRecord: contractBodyParts.append("atomic")
        case .independentFields: contractBodyParts.append("independent")
        case let .lifetimeBundle(field, independent):
            contractBodyParts += ["lifetime", field] + independent.sorted()
        }
        contractBodyParts += ["semantic-metadata"] + contract.semanticMetadataFields.sorted()
        contractBodyParts += ["preserve"] + contract.preserveConflictingFields.sorted()
        for group in contract.atomicFieldGroups.map({ $0.sorted() }).sorted(by: {
            $0.lexicographicallyPrecedes($1)
        }) { contractBodyParts += ["group"] + group }
        let properties = schema.properties.sorted { $0.name < $1.name }
        let hasSkippedProperties = properties.contains { key.skippedProperties.contains($0.name) }
        // Exclude local-only skipped properties from the contract signature so
        // adding or evolving unsynced local fields does not invalidate existing
        // CloudKit comparison baselines on upgrade. Keep `"bigsync-record-contract-v2"`
        // and the per-property skipped flag ("false" for synced properties) so
        // models without skipped properties keep byte-identical pre-filter `v2`
        // signatures and adding skipped properties later does not churn them.
        func hashSignature(
            versionPrefix: String,
            includeSkippedProperties: Bool,
            includeSkippedFlag: Bool,
            deletion: BigSyncRecordDeletionBehavior
        ) -> String {
            // Keep the released length-prefixed UTF-8 framing. Hash one buffer
            // instead of allocating two Data values per component.
            var bytes = Data()
            func append(_ part: String) {
                var size = UInt64(part.utf8.count).bigEndian
                withUnsafeBytes(of: &size) { bytes.append(contentsOf: $0) }
                bytes.append(contentsOf: part.utf8)
            }
            append(versionPrefix)
            append(name)
            append(deletion.rawValue)
            contractBodyParts.forEach(append)
            for property in properties {
                let skipped = key.skippedProperties.contains(property.name)
                if skipped && !includeSkippedProperties { continue }
                append(property.name)
                append(String(describing: property.type))
                append(String(property.isOptional))
                append(String(property.isArray))
                append(String(property.isSet))
                append(String(property.isMap))
                if includeSkippedFlag { append(String(skipped)) }
                append(String(key.stringIntegers.contains(property.name)))
            }
            let digits = Array("0123456789abcdef".utf8)
            var hex = [UInt8]()
            hex.reserveCapacity(SHA256.Digest.byteCount * 2)
            for byte in SHA256.hash(data: bytes) {
                hex.append(digits[Int(byte >> 4)])
                hex.append(digits[Int(byte & 15)])
            }
            return String(decoding: hex, as: UTF8.self)
        }
        func signatures(_ deletion: BigSyncRecordDeletionBehavior) -> [String] {
            func hash(_ version: String, skipped: Bool, flag: Bool) -> String {
                hashSignature(versionPrefix: "bigsync-record-contract-" + version,
                              includeSkippedProperties: skipped, includeSkippedFlag: flag,
                              deletion: deletion)
            }
            let v2Filtered = hash("v2", skipped: false, flag: true)
            let v2NoFlag = hash("v2", skipped: false, flag: false)
            let v1Filtered = hash("v1", skipped: false, flag: false)
            if hasSkippedProperties {
                return [
                    v2Filtered,
                    hash("v2", skipped: true, flag: true),
                    v2NoFlag,
                    v1Filtered,
                    hash("v1", skipped: true, flag: false),
                ]
            }
            return [v2Filtered, v2NoFlag, v1Filtered]
        }
        let current = signatures(contract.deletion)
        let filteredSignature = current[0]
        var legacySignatures = Set(current.dropFirst())
        // Only the lifecycle changed. Released live notes and their staged
        // saves have exactly the same representation and comparison fields.
        if contract.deletion == .versionedNote {
            legacySignatures.formUnion(signatures(.physical))
        }
        legacySignatures.remove(filteredSignature)
        return Self(
            declaration: contract,
            signature: filteredSignature,
            legacyAcceptedSignatures: legacySignatures
        )
    }
}

public extension BigSyncRecordContract {
    /// Validate declarations at canonical configuration creation, before any
    /// Realm is opened. This never installs an account or mutation identity.
    static func validate(configuration: Realm.Configuration) throws {
        guard let types = configuration.objectTypes else {
            throw BigSyncRecordContractError.missingEvidenceSchema("explicit objectTypes")
        }
        let names = Set(types.map { $0.className() })
        for type in types.compactMap({ $0 as? Object.Type }) {
            guard let provider = type as? BigSyncRecordContractProviding.Type else {
                continue
            }
            guard names.contains(BigSyncPendingMutation.className()),
                  BigSyncLocalRecordEvidence.objectTypes.allSatisfy({ names.contains($0.className()) }) else {
                throw BigSyncRecordContractError.missingEvidenceSchema(type.className())
            }
            let object = type.init()
            let schema = object.objectSchema
            let skipped = (object as? SyncSkippablePropertiesModel)?.skipSyncingProperties() ?? []
            let fingerprintProperties = BigSyncRecordFingerprint.properties(
                of: object,
                schema: schema,
                skipped: skipped
            )
            guard BigSyncRecordFingerprint.supports(properties: fingerprintProperties) else {
                throw BigSyncRecordContractError.invalidDeclaration(schema.className)
            }
            try BigSyncCompiledRecordContract.validateDeclaration(
                object,
                schema: schema,
                fields: Set(fingerprintProperties.map(\.name)),
                contract: provider.bigSyncRecordContract
            )
        }
    }
}
