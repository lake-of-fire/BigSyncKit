import CloudKit
import Foundation
import Logging
import Realm
import RealmSwift
import RealmSwiftGaps

extension RealmSwiftAdapter {
    public func hasChanges(record: CKRecord, object: Object) -> Bool {
        !serverDifferencePropertyNames(record: record, object: object, firstOnly: true).isEmpty
    }

    // Realm collections are invariant in their target type. Walk the backing
    // collection once and apply the same soft-delete rule on upload and replay.
    static func visitRelationshipNames(
        _ value: Any?, property: Property, visit: (String) throws -> Bool
    ) rethrows -> Bool {
        guard let collection = (value as? RLMSwiftCollectionBase)?._rlmCollection,
              let type = property.objectClassName else { return false }
        for index in 0..<collection.count {
            guard let target = collection[index] as? Object else { return false }
            if (target as? SoftDeletable)?.isDeleted == true { continue }
            guard let name = BigSyncRecordIdentity.rawRecordName(for: target, entityType: type),
                  try visit(name) else { return false }
        }
        return true
    }

    private func relationshipCollectionMatches(
        _ value: Any?, local: Any?, property: Property
    ) -> Bool {
        let names: [String]
        if value == nil {
            names = []
        } else if let strings = value as? [String] {
            names = strings
        } else if let references = value as? [CKRecord.Reference] {
            guard references.allSatisfy({ $0.recordID.zoneID == zoneID }) else { return false }
            names = references.map { $0.recordID.recordName }
        } else {
            return false
        }

        // Matching complete names also checks the entity prefix and key spelling.
        if property.isSet {
            var remaining = Set(names.map { Data($0.utf8) })
            return Self.visitRelationshipNames(local, property: property) {
                remaining.remove(Data($0.utf8)) != nil
            } && remaining.isEmpty
        }
        var index = 0
        return Self.visitRelationshipNames(local, property: property) { name in
            guard index < names.count, BigSyncStringIdentity.equal(name, names[index]) else { return false }
            index += 1
            return true
        } && index == names.count
    }

    func serverDifferencePropertyNames(
        record: CKRecord,
        object: Object,
        firstOnly: Bool = false
    ) -> [String] {
        let schema = object.objectSchema
        let objectProperties = schema.properties
        let primaryKey = schema.primaryKeyProperty?.name
        var differences = [String]()

        let skippedKeys: Set<String>
        if let skippable = object as? SyncSkippablePropertiesModel {
            skippedKeys = skippable.skipSyncingProperties() ?? []
        } else {
            skippedKeys = []
        }

        for property in objectProperties where !skippedKeys.contains(property.name) {
            let key = property.name

            // Derived backlinks have no corresponding CloudKit field.
            if key == primaryKey || property.type == .linkingObjects {
                continue
            }

            let newValue = record[key]
            let existingValue = object[key]

            let propertyChanged = {
                func existingCollectionIsEmpty() -> Bool {
                    if let collection = existingValue as? RLMSwiftCollectionBase {
                        return collection._rlmCollection.count == 0
                    }
                    if property.isMap {
                        switch property.type {
                        case .int:
                            return (existingValue as? RealmSwift.Map<String, Int>)?.count == 0
                        case .string:
                            return (existingValue as? RealmSwift.Map<String, String>)?.count == 0
                        case .bool:
                            return (existingValue as? RealmSwift.Map<String, Bool>)?.count == 0
                        case .float:
                            return (existingValue as? RealmSwift.Map<String, Float>)?.count == 0
                        case .double:
                            return (existingValue as? RealmSwift.Map<String, Double>)?.count == 0
                        case .data:
                            return (existingValue as? RealmSwift.Map<String, Data>)?.count == 0
                        case .date:
                            return (existingValue as? RealmSwift.Map<String, Date>)?.count == 0
                        case .UUID:
                            return (existingValue as? RealmSwift.Map<String, UUID>)?.count == 0
                        default:
                            return false
                        }
                    }
                    return false
                }

                if property.type == .object, !property.isMap, property.isSet || property.isArray {
                    return !relationshipCollectionMatches(newValue, local: existingValue, property: property)
                }

                // Handle one side being nil first
                guard !(newValue == nil && existingValue == nil) else {
                    return false
                }
                if newValue == nil,
                   (property.isArray || property.isSet || property.isMap),
                   existingCollectionIsEmpty() {
                    // Empty Realm collections are intentionally represented by
                    // an absent CloudKit field.
                    return false
                }
                if (newValue == nil && existingValue != nil) || (newValue != nil && existingValue == nil) {
                    return true
                }

                if property.type == .object,
                   !property.isArray,
                   !property.isSet,
                   let expectedEntityType = property.objectClassName,
                   let existingObject = existingValue as? Object {
                    guard let expectedRecordName = BigSyncRecordIdentity.rawRecordName(
                        for: existingObject, entityType: expectedEntityType
                    ) else { return true }
                    if let recordName = newValue as? String {
                        return !BigSyncStringIdentity.equal(recordName, expectedRecordName)
                    }
                    if let reference = newValue as? CKRecord.Reference {
                        return reference.recordID.zoneID != zoneID
                            || !BigSyncStringIdentity.equal(reference.recordID.recordName, expectedRecordName)
                    }
                    return true
                }

                if let newValue = newValue as? CKRecord.Reference {
                    guard let expectedEntityType = property.objectClassName,
                          let newObjectIdentifier = objectIdentifier(
                            from: newValue,
                            expectedEntityType: expectedEntityType,
                            expectedZoneID: zoneID
                          ) else {
                        // Let the throwing decoder reject the malformed
                        // relationship rather than trapping during this cheap
                        // change-detection pass.
                        return true
                    }

                    if let existingValue = existingValue as? String {
                        return !BigSyncStringIdentity.equal(existingValue, newObjectIdentifier)
                    }
                } else if let newValue = newValue as? CKAsset {
                    if let fileURL = newValue.fileURL,
                       let newData = NSData(contentsOf: fileURL),
                       let existingData = existingValue as? NSData {
                        return newData != existingData
                    }
                }

                func existingSequence<T>(_ value: Any?, _ convert: (Any) -> T?) -> [T]? {
                    guard let collection = (value as? RLMSwiftCollectionBase)?._rlmCollection else { return nil }
                    var result = [T]()
                    result.reserveCapacity(Int(collection.count))
                    for index in 0..<collection.count {
                        guard let converted = convert(collection[index]) else { return nil }
                        result.append(converted)
                    }
                    return result
                }
                func existingMapEntries<T>(_ value: Any?, _ convert: (Any) -> T?) -> [(key: String, value: T)]? {
                    guard let collection = value as? RLMSwiftCollectionBase,
                          let map = collection._rlmCollection as? RLMDictionary<AnyObject, AnyObject> else {
                        return nil
                    }
                    var result = [(key: String, value: T)]()
                    result.reserveCapacity(Int(map.count))
                    for rawKey in map.allKeys {
                        guard let key = rawKey as? String,
                              let entry = map.object(forKey: rawKey),
                              let converted = convert(entry) else {
                            return nil
                        }
                        result.append((key: key, value: converted))
                    }
                    return result
                }
                let asInt64: (Any) -> Int64? = { ($0 as? NSNumber).map(\.int64Value) }
                let asStringOrURL: (Any) -> String? = {
                    if let url = $0 as? URL { return url.absoluteString }
                    return $0 as? String
                }
                let asBool: (Any) -> Bool? = { ($0 as? NSNumber).map(\.boolValue) }
                let asFloat: (Any) -> Float? = { ($0 as? NSNumber).map(\.floatValue) }
                let asDouble: (Any) -> Double? = { ($0 as? NSNumber).map(\.doubleValue) }
                let asData: (Any) -> Data? = { $0 as? Data }
                let asDate: (Any) -> Date? = { $0 as? Date }
                let asUUID: (Any) -> UUID? = { $0 as? UUID }

                if property.isSet {
                    switch property.type {
                    case .int:
                        guard let newValue = newValue as? [Int],
                              let existing = existingSequence(existingValue, asInt64) else { return true }
                        return Set(newValue.map(Int64.init)) != Set(existing)
                    case .string:
                        guard let newValue = newValue as? [String],
                              let existing = existingSequence(existingValue, asStringOrURL) else { return true }
                        return !BigSyncStringIdentity.unorderedValuesEqual(newValue, existing)
                    case .bool:
                        guard let newValue = BigSyncCloudKitBooleanCodec.decodeArray(newValue),
                              let existing = existingSequence(existingValue, asBool) else { return true }
                        return Set(newValue) != Set(existing)
                    case .float:
                        guard let newValue = BigSyncCloudKitNumericCodec.decodeFloatArray(newValue),
                              let existing = existingSequence(existingValue, asFloat) else { return true }
                        return Set(newValue) != Set(existing)
                    case .double:
                        guard let newValue = BigSyncCloudKitNumericCodec.decodeDoubleArray(newValue),
                              let existing = existingSequence(existingValue, asDouble) else { return true }
                        return Set(newValue) != Set(existing)
                    case .data:
                        guard let newValue = newValue as? [Data],
                              let existing = existingSequence(existingValue, asData) else { return true }
                        return Set(newValue) != Set(existing)
                    case .date:
                        guard let newValue = newValue as? [Date],
                              let existing = existingSequence(existingValue, asDate) else { return true }
                        let sortedNew = Set(newValue).sorted()
                        let sortedExisting = existing.sorted()
                        guard sortedNew.count == sortedExisting.count else { return true }
                        return zip(sortedNew, sortedExisting).contains { !BigSyncRecordFingerprint.datesEqual($0, $1) }
                    case .UUID:
                        guard let newValue = newValue as? [String],
                              let existing = existingSequence(existingValue, asUUID) else { return true }
                        let decoded = newValue.compactMap(UUID.init(uuidString:))
                        guard decoded.count == newValue.count else { return true }
                        return Set(decoded) != Set(existing)
                    default:
                        break
                    }
                } else if property.isArray {
                    switch property.type {
                    case .int:
                        guard let newValue = newValue as? [Int],
                              let existing = existingSequence(existingValue, asInt64) else { return true }
                        return newValue.map(Int64.init) != existing
                    case .string:
                        guard let newValue = newValue as? [String],
                              let existing = existingSequence(existingValue, asStringOrURL) else { return true }
                        return !BigSyncStringIdentity.orderedValuesEqual(newValue, existing)
                    case .bool:
                        guard let newValue = BigSyncCloudKitBooleanCodec.decodeArray(newValue),
                              let existing = existingSequence(existingValue, asBool) else { return true }
                        return newValue != existing
                    case .float:
                        guard let newValue = BigSyncCloudKitNumericCodec.decodeFloatArray(newValue),
                              let existing = existingSequence(existingValue, asFloat) else { return true }
                        return newValue != existing
                    case .double:
                        guard let newValue = BigSyncCloudKitNumericCodec.decodeDoubleArray(newValue),
                              let existing = existingSequence(existingValue, asDouble) else { return true }
                        return newValue != existing
                    case .data:
                        guard let newValue = newValue as? [Data],
                              let existing = existingSequence(existingValue, asData) else { return true }
                        return newValue != existing
                    case .date:
                        guard let newValue = newValue as? [Date],
                              let existing = existingSequence(existingValue, asDate) else { return true }
                        guard newValue.count == existing.count else { return true }
                        return zip(newValue, existing).contains { !BigSyncRecordFingerprint.datesEqual($0, $1) }
                    case .UUID:
                        guard let newValue = newValue as? [String],
                              let existing = existingSequence(existingValue, asUUID) else { return true }
                        let decoded = newValue.compactMap(UUID.init(uuidString:))
                        guard decoded.count == newValue.count else { return true }
                        return decoded != existing
                    default:
                        break
                    }
                } else if property.isMap {
                    guard let result = decodedCloudKitMap(newValue) else {
                        logger.warning("QSCloudKitSynchronizer >> Found unexpected property value: \(newValue)")
                        return true
                    }
                    switch property.type {
                    case .int:
                        guard let newValue = result as? [String: Int],
                              let existing = existingMapEntries(existingValue, asInt64) else { return true }
                        return !BigSyncStringIdentity.mappedScalarValuesEqual(
                            newValue.mapValues(Int64.init), existing
                        )
                    case .string:
                        guard let newValue = result as? [String: String],
                              let existing = existingMapEntries(existingValue, asStringOrURL) else { return true }
                        return !BigSyncStringIdentity.mappedValuesEqual(newValue, existing)
                    case .bool:
                        guard let newValue = BigSyncCloudKitBooleanCodec.decodeMap(result),
                              let existing = existingMapEntries(existingValue, asBool) else { return true }
                        return !BigSyncStringIdentity.mappedScalarValuesEqual(newValue, existing)
                    case .float:
                        guard let newValue = BigSyncCloudKitNumericCodec.decodeFloatMap(result),
                              let existing = existingMapEntries(existingValue, asFloat) else { return true }
                        return !BigSyncStringIdentity.mappedScalarValuesEqual(newValue, existing)
                    case .double:
                        guard let newValue = BigSyncCloudKitNumericCodec.decodeDoubleMap(result),
                              let existing = existingMapEntries(existingValue, asDouble) else { return true }
                        return !BigSyncStringIdentity.mappedScalarValuesEqual(newValue, existing)
                    case .date:
                        guard let newValue = result as? [String: Date],
                              let existing = existingMapEntries(existingValue, asDate) else { return true }
                        guard newValue.count == existing.count else { return true }
                        let existingByKey = Dictionary(
                            existing.map { (Data($0.key.utf8), $0.value) },
                            uniquingKeysWith: { first, _ in first }
                        )
                        guard existingByKey.count == existing.count else { return true }
                        var seenNewKeys = Set<Data>()
                        seenNewKeys.reserveCapacity(newValue.count)
                        for (key, value) in newValue {
                            let keyBytes = Data(key.utf8)
                            guard seenNewKeys.insert(keyBytes).inserted,
                                  let existingDate = existingByKey[keyBytes],
                                  BigSyncRecordFingerprint.datesEqual(value, existingDate) else {
                                return true
                            }
                        }
                        return false
                    case .UUID:
                        guard let newValue = result as? [String: String],
                              let existing = existingMapEntries(existingValue, asUUID) else { return true }
                        var decoded = [String: UUID]()
                        for (key, value) in newValue {
                            guard let uuid = UUID(uuidString: value) else { return true }
                            decoded[key] = uuid
                        }
                        return !BigSyncStringIdentity.mappedScalarValuesEqual(decoded, existing)
                    case .data:
                        guard let newValue = result as? [String: Data],
                              let existing = existingMapEntries(existingValue, asData) else { return true }
                        return !BigSyncStringIdentity.mappedScalarValuesEqual(newValue, existing)
                    default:
                        break
                    }
                } else {
                    switch property.type {
                    case .int:
                        if usesStringEncodedIntegerTransport(
                            propertyName: property.name,
                            object: object
                        ) {
                            guard let newValue = BigSyncStringEncodedIntegerCodec
                                .decode(newValue),
                                  let existingNumber = existingValue
                                    as? NSNumber else {
                                return true
                            }
                            return newValue != existingNumber.int64Value
                        }
                        guard let newValue = newValue as? Int, let existingValue = existingValue as? Int else { return true }
                        return newValue != existingValue
                    case .string:
                        guard let newValue = newValue as? String, let existingValue = existingValue as? String else { return true }
                        return !BigSyncStringIdentity.equal(newValue, existingValue)
                    case .bool:
                        guard let newValue = BigSyncCloudKitBooleanCodec.decode(newValue), let existingValue = existingValue as? Bool else { return true }
                        return newValue != existingValue
                    case .float:
                        guard let newValue = BigSyncCloudKitNumericCodec.decodeFloat(newValue),
                              let existingValue = existingValue as? Float else { return true }
                        return newValue != existingValue
                    case .double:
                        guard let newValue = BigSyncCloudKitNumericCodec.decodeDouble(newValue),
                              let existingValue = existingValue as? Double else { return true }
                        return newValue != existingValue
                    case .data:
                        guard let newValue = newValue as? Data, let existingValue = existingValue as? Data else { return true }
                        return newValue != existingValue
                    case .date:
                        guard let newValue = newValue as? Date, let existingValue = existingValue as? Date else { return true }
                        // Preserve the conflict clock tolerance for lifecycle metadata.
                        // Payload dates must agree with the accepted record fingerprint.
                        if BigSyncRecordFingerprint.metadata.contains(key),
                           (key != "createdAt" || BigSyncRecordLifecycle.metadataFields(for: object).contains(key)) {
                            return abs(newValue.timeIntervalSince(existingValue)) >= 0.001
                        }
                        return !BigSyncRecordFingerprint.datesEqual(newValue, existingValue)
                    case .UUID:
                        guard let newValue = newValue as? String, let newUUID = UUID(uuidString: newValue), let existingValue = existingValue as? UUID else { return true }
                        return newUUID != existingValue
                    default:
                        break
                    }
                }

                logger.warning("QSCloudKitSynchronizer >> Found unexpected property value: \(newValue)")
                return true
            }()
            if propertyChanged {
                differences.append(key)
                if firstOnly { break }
            }
        }
        return differences
    }
}
