//
//  SyncedDeletable.swift
//  BigSyncKit
//
//  Created by Alex Ehlke on 2021-10-10.
//

import Foundation
import RealmSwift

@objc public protocol ChangeMetadataRecordable: SoftDeletable {
    var createdAt: Date { get }
    var modifiedAt: Date { get set }
    var explicitlyModifiedAt: Date? { get set }
}

public extension ChangeMetadataRecordable {
    func refreshChangeMetadata(explicitlyModified: Bool) {
        refreshChangeMetadata(explicitlyModified: explicitlyModified, at: Date())
    }

    func refreshChangeMetadata(explicitlyModified: Bool, at timestamp: Date) {
        do {
            try refreshChangeMetadataThrowing(explicitlyModified: explicitlyModified, at: timestamp)
        } catch {
            preconditionFailure("BigSync mutation identity is unavailable: \(error)")
        }
    }

    /// Use from a throwing Realm write body. Storage admission failures abort
    /// that transaction, including its domain edits and pending journal row.
    func refreshChangeMetadataThrowing(explicitlyModified: Bool, at timestamp: Date = Date()) throws {
        modifiedAt = timestamp
        if explicitlyModified {
            explicitlyModifiedAt = timestamp
            try recordBigSyncMutation(at: timestamp)
        }
    }

    /// A same-transaction batch keeps the ordinary record-level journal path
    /// while avoiding a Realm configuration copy for every affected record.
    func refreshChangeMetadata(
        explicitlyModified: Bool,
        at timestamp: Date,
        preparedWrite: BigSyncMutationTracking.PreparedWrite
    ) {
        do {
            try refreshChangeMetadataThrowing(
                explicitlyModified: explicitlyModified, at: timestamp, preparedWrite: preparedWrite
            )
        } catch {
            preconditionFailure("BigSync mutation identity is unavailable: \(error)")
        }
    }

    func refreshChangeMetadataThrowing(
        explicitlyModified: Bool,
        at timestamp: Date,
        preparedWrite: BigSyncMutationTracking.PreparedWrite
    ) throws {
        modifiedAt = timestamp
        if explicitlyModified {
            explicitlyModifiedAt = timestamp
            try recordBigSyncMutation(at: timestamp, preparedWrite: preparedWrite)
        }
    }

    /// BigSync has already selected the complete existing value as the winner.
    /// Queue that value for retransmission without manufacturing a later user
    /// edit clock. Custom delegates that mutate the object continue to use the
    /// ordinary explicit refresh path in RealmSwiftAdapter.
    internal func journalCurrentValuePreservingChangeMetadata(at timestamp: Date) throws {
        try recordBigSyncMutation(at: timestamp)
    }

    private func recordBigSyncMutation(
        at timestamp: Date,
        preparedWrite: BigSyncMutationTracking.PreparedWrite? = nil
    ) throws {
        guard let object = self as? Object else {
            assertionFailure("BigSync mutations require a Realm Object")
            return
        }
        // Initializers commonly establish timestamps before Realm.add(). They
        // must refresh once after add, but the unmanaged initialization itself
        // is intentionally not diagnosed as a write-boundary violation.
        guard let realm = object.realm else { return }
        let entityType = object.objectSchema.className
        guard realm.isInWriteTransaction else {
            assertionFailure(
                "Explicit BigSync mutation for \(entityType) must occur inside a Realm write transaction"
            )
            return
        }

        if let preparedWrite {
            precondition(preparedWrite.lifetime.isActive
                         && preparedWrite.realm == realm
                         && preparedWrite.className == entityType,
                         "Prepared BigSync write is expired or belongs to another Realm or class")
        }
        let mutationContext = preparedWrite?.context
            ?? BigSyncMutationTrackingRegistry.mutationContext(
                className: entityType,
                in: realm
            )
        switch mutationContext.trackingStatus {
        case .unregistered:
            assertionFailure(
                "No BigSync mutation policy was installed before opening Realm containing \(entityType)"
            )
            return
        case .excluded:
            return
        case .tracked:
            break
        }

        let containsMutationJournal = preparedWrite?.containsMutationJournal
            ?? BigSyncRealmConfiguration.facts(for: realm).hasJournal
        guard containsMutationJournal else {
            assertionFailure(
                "Realm containing \(entityType) is missing BigSyncPendingMutation"
            )
            return
        }
        guard let primaryKey = object.objectSchema.primaryKeyProperty?.name else {
            assertionFailure("BigSync tracked type \(entityType) requires a primary key")
            return
        }

        let objectIdentifier = RealmSwiftAdapter.getTargetObjectStringIdentifier(
            for: object,
            usingPrimaryKey: primaryKey
        )
        let recordName = entityType + "." + objectIdentifier
        if isDeleted && !BigSyncRecordLifecycle.retainsTombstone(type(of: object)) {
            // Resurrection must not compare against a pre-deletion lifetime.
            BigSyncRecordBaseline.invalidate(recordName: recordName, in: realm)
        }
        let mutationGeneration = try BigSyncMutationTrackingRegistry
            .makeMutationGeneration(context: mutationContext)
        let accountScopeIdentifier = BigSyncMutationTrackingRegistry
            .accountScopeIdentifier(
                for: object,
                entityType: entityType,
                propertyName: mutationContext.accountScopePropertyName
            )
        let replicaBindingGenerationIdentifier =
            mutationGeneration.replicaBindingGenerationIdentifier

        let mutation = realm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        ) ?? BigSyncPendingMutation(
            recordName: recordName,
            entityType: entityType,
            objectIdentifier: objectIdentifier,
            accountScopeIdentifier: accountScopeIdentifier,
            replicaBindingGenerationIdentifier:
                replicaBindingGenerationIdentifier
        )
        if let existingScope = mutation.accountScopeIdentifier,
           let accountScopeIdentifier,
           existingScope != accountScopeIdentifier {
            preconditionFailure(
                "BigSync account scope changed for immutable record \(recordName)"
            )
        }
        if let accountScopeIdentifier {
            mutation.accountScopeIdentifier = accountScopeIdentifier
        }
        if BigSyncRecordLifecycle.usesVersionedNoteDeletion(type(of: object)), mutation.realm != nil,
           realm.schema.objectSchema.contains(where: { $0.className == BigSyncRecordConflict.className() }) {
            BigSyncRecordEvidenceStore.discardPendingDeletion(for: mutation, in: realm)
        }
        mutation.replicaBindingGenerationIdentifier =
            replicaBindingGenerationIdentifier
        mutation.generation = mutationGeneration.generation
        mutation.changedAt = timestamp
        realm.add(mutation, update: .modified)
    }
}

@objc public protocol SoftDeletable {
    var isDeleted: Bool { get set }
}

@objc public protocol SyncSkippablePropertiesModel {
    func skipSyncingProperties() -> Set<String>?
}

/// Lets cache-backed models opt individual objects out of broad initial and
/// recovery scans. Normal journaled mutations and downloaded records are not
/// filtered through this protocol.
public protocol CloudKitInitialSyncEligibilityModel {
    static var initialCloudKitSyncEligibilityPredicate: NSPredicate { get }
}

/// Opts selected scalar Realm integer properties into a canonical decimal-
/// string CloudKit representation.
///
/// CloudKit can infer a newly introduced numeric field containing only zero or
/// one as a Boolean even when `CKRecord` receives an integer-shaped
/// `NSNumber`. Models whose semantic validation requires an exact integer use
/// this transport representation while retaining integer storage and queries
/// in Realm.
public protocol BigSyncStringEncodedIntegerModel {
    static var bigSyncStringEncodedIntegerPropertyNames: Set<String> { get }
}

public enum BigSyncStringEncodedIntegerCodec {
    public static func encode(_ value: Int64) -> String {
        String(value)
    }

    /// Decodes only the unique canonical spelling emitted by `encode`.
    /// Whitespace, leading zeroes, a leading plus, and negative zero are
    /// rejected so semantically equal values have one wire representation.
    public static func decode(_ value: Any?) -> Int64? {
        guard let string = value as? String,
              let integer = Int64(string),
              encode(integer) == string else {
            return nil
        }
        return integer
    }
}

/// Decodes the two representations a CloudKit Boolean can have at an inbound
/// boundary. Synthetic/local `CKRecord`s retain `CFBoolean`, while a value
/// fetched back from CloudKit is commonly an integer-shaped `NSNumber`.
/// Accept only exact integral zero or one so a floating-point or arbitrary
/// numeric field cannot be admitted as a Boolean semantic fact.
public enum BigSyncCloudKitBooleanCodec {
    public static func decode(_ value: Any?) -> Bool? {
        guard let number = value as? NSNumber else { return nil }
        if CFGetTypeID(number) == CFBooleanGetTypeID() {
            return number.boolValue
        }

        switch String(cString: number.objCType) {
        case "c", "C", "s", "S", "i", "I", "l", "L", "q", "Q", "B":
            switch number.int64Value {
            case 0:
                return false
            case 1:
                return true
            default:
                return nil
            }
        default:
            return nil
        }
    }

    // Foundation can bridge a floating-point NSNumber(1.0) to Bool.
    // Check each member before any cast to a Swift Boolean collection.
    static func decodeArray(_ raw: Any?) -> [Bool]? {
        guard let numbers = raw as? [NSNumber] else { return nil }
        var values = [Bool]()
        values.reserveCapacity(numbers.count)
        for number in numbers {
            guard let value = decode(number) else { return nil }
            values.append(value)
        }
        return values
    }

    static func decodeMap(_ raw: [String: Any]) -> [String: Bool]? {
        let values = raw.compactMapValues { decode($0) }
        return values.count == raw.count ? values : nil
    }
}

/// Decodes finite floating-point CloudKit values while rejecting Booleans,
/// NaN, infinities, and Doubles that overflow Float.
enum BigSyncCloudKitNumericCodec {
    private static func nonBooleanNumber(_ value: Any?) -> NSNumber? {
        guard let number = value as? NSNumber,
              CFGetTypeID(number) != CFBooleanGetTypeID() else {
            return nil
        }
        return number
    }

    static func decodeFloat(_ value: Any?) -> Float? {
        guard let number = nonBooleanNumber(value) else { return nil }
        let doubleValue = number.doubleValue
        guard doubleValue.isFinite else { return nil }
        let floatValue = Float(doubleValue)
        guard floatValue.isFinite else { return nil }
        return floatValue
    }

    static func decodeDouble(_ value: Any?) -> Double? {
        guard let number = nonBooleanNumber(value) else { return nil }
        let doubleValue = number.doubleValue
        guard doubleValue.isFinite else { return nil }
        return doubleValue
    }

    static func decodeFloatArray(_ raw: Any?) -> [Float]? {
        guard let elements = raw as? [Any] else { return nil }
        var values = [Float]()
        values.reserveCapacity(elements.count)
        for element in elements {
            guard let value = decodeFloat(element) else { return nil }
            values.append(value)
        }
        return values
    }

    static func decodeDoubleArray(_ raw: Any?) -> [Double]? {
        guard let elements = raw as? [Any] else { return nil }
        var values = [Double]()
        values.reserveCapacity(elements.count)
        for element in elements {
            guard let value = decodeDouble(element) else { return nil }
            values.append(value)
        }
        return values
    }

    static func decodeFloatMap(_ raw: [String: Any]) -> [String: Float]? {
        var values = [String: Float](minimumCapacity: raw.count)
        for (key, element) in raw {
            guard let value = decodeFloat(element) else { return nil }
            values[key] = value
        }
        return values
    }

    static func decodeDoubleMap(_ raw: [String: Any]) -> [String: Double]? {
        var values = [String: Double](minimumCapacity: raw.count)
        for (key, element) in raw {
            guard let value = decodeDouble(element) else { return nil }
            values[key] = value
        }
        return values
    }
}

/// Used for syncing with app servers, not just CloudKit.
public protocol SyncableBase: ChangeMetadataRecordable, RealmSwift.Object, Identifiable, SoftDeletable, Codable {
    /// Used in BigSyncKit to avoid hard-deleting after soft deletion before it has been synced to other application servers.
    var needsSyncToAppServer: Bool { get }
}

public protocol UnownedSyncableObject: SyncableBase {
}

public protocol SyncableObject: SyncableBase {
    var ownerID: Int? { get }
}
