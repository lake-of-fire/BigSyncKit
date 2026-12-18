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

            // Skip the primary key
            if key == primaryKey {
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
                   let existingObject = existingValue as? Object,
                   let primaryKey = type(of: existingObject).primaryKey()
                    ?? existingObject.objectSchema.primaryKeyProperty?.name {
                    let targetIdentifier = Self.getTargetObjectStringIdentifier(
                        for: existingObject,
                        usingPrimaryKey: primaryKey
                    )
                    let expectedRecordName = "\(expectedEntityType).\(targetIdentifier)"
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

                if property.isSet {
                    switch property.type {
                    case .object:
                        guard let newValue = newValue as? [String],
                              let existingValue = existingValue as? RLMSwiftCollectionBase,
                              let expectedEntityType = property.objectClassName else {
                            return true
                        }
                        let existingRecordNames = (0..<existingValue._rlmCollection.count)
                            .compactMap { existingValue._rlmCollection[$0] as? Object }
                            .map { linkedObject -> String in
                                let primaryKey = type(of: linkedObject).primaryKey()
                                    ?? linkedObject.objectSchema.primaryKeyProperty!.name
                                return "\(expectedEntityType).\(Self.getTargetObjectStringIdentifier(for: linkedObject, usingPrimaryKey: primaryKey))"
                            }
                        return !BigSyncStringIdentity.unorderedValuesEqual(newValue, existingRecordNames)
                    case .int:
                        guard let newValue = newValue as? [Int], let existingValue = existingValue as? RealmSwift.MutableSet<Int> else { return true }
                        return Set(newValue) != Set(existingValue)
                    case .string:
                        guard let newValue = newValue as? [String], let existingValue = existingValue as? RealmSwift.MutableSet<String> else { return true }
                        return !BigSyncStringIdentity.unorderedValuesEqual(newValue, existingValue)
                    case .bool:
                        guard let newValue = BigSyncCloudKitBooleanCodec.decodeArray(newValue), let existingValue = existingValue as? RealmSwift.MutableSet<Bool> else { return true }
                        return Set(newValue) != Set(existingValue)
                    case .float:
                        guard let newValue = newValue as? [Float], let existingValue = existingValue as? RealmSwift.MutableSet<Float> else { return true }
                        return Set(newValue) != Set(existingValue)
                    case .double:
                        guard let newValue = newValue as? [Double], let existingValue = existingValue as? RealmSwift.MutableSet<Double> else { return true }
                        return Set(newValue) != Set(existingValue)
                    case .data:
                        guard let newValue = newValue as? [Data], let existingValue = existingValue as? RealmSwift.MutableSet<Data> else { return true }
                        return Set(newValue) != Set(existingValue)
                    case .date:
                        guard let newValue = newValue as? [Date], let existingValue = existingValue as? RealmSwift.MutableSet<Date> else { return true }
                        let sortedNew = Set(newValue).sorted()
                        let sortedExisting = Array(existingValue).sorted()
                        guard sortedNew.count == sortedExisting.count else { return true }
                        return zip(sortedNew, sortedExisting).contains { !BigSyncRecordFingerprint.datesEqual($0, $1) }
                    case .UUID:
                        guard let newValue = newValue as? [String], let existingValue = existingValue as? RealmSwift.MutableSet<UUID> else { return true }
                        let decoded = newValue.compactMap(UUID.init(uuidString:))
                        guard decoded.count == newValue.count else { return true }
                        return Set(decoded) != Set(existingValue)
                    default:
                        break
                    }
                } else if property.isArray {
                    switch property.type {
                    case .object:
                        guard let newValue = newValue as? [String],
                              let existingValue = existingValue as? RLMSwiftCollectionBase,
                              let expectedEntityType = property.objectClassName else {
                            return true
                        }
                        let existingRecordNames = (0..<existingValue._rlmCollection.count)
                            .compactMap { existingValue._rlmCollection[$0] as? Object }
                            .map { linkedObject -> String in
                                let primaryKey = type(of: linkedObject).primaryKey()
                                    ?? linkedObject.objectSchema.primaryKeyProperty!.name
                                return "\(expectedEntityType).\(Self.getTargetObjectStringIdentifier(for: linkedObject, usingPrimaryKey: primaryKey))"
                            }
                        return !BigSyncStringIdentity.orderedValuesEqual(newValue, existingRecordNames)
                    case .int:
                        guard let newValue = newValue as? [Int], let existingValue = existingValue as? RealmSwift.List<Int> else { return true }
                        return newValue != Array(existingValue)
                    case .string:
                        guard let newValue = newValue as? [String] else {
                            return true
                        }
                        if let existingValue =
                            existingValue as? RealmSwift.List<String> {
                            return !BigSyncStringIdentity.orderedValuesEqual(newValue, existingValue)
                        }
                        if let existingValue =
                            existingValue as? RealmSwift.List<URL> {
                            return !BigSyncStringIdentity.orderedValuesEqual(
                                newValue, existingValue.lazy.map(\.absoluteString)
                            )
                        }
                        return true
                    case .bool:
                        guard let newValue = BigSyncCloudKitBooleanCodec.decodeArray(newValue), let existingValue = existingValue as? RealmSwift.List<Bool> else { return true }
                        return newValue != Array(existingValue)
                    case .float:
                        guard let newValue = newValue as? [Float], let existingValue = existingValue as? RealmSwift.List<Float> else { return true }
                        return newValue != Array(existingValue)
                    case .double:
                        guard let newValue = newValue as? [Double], let existingValue = existingValue as? RealmSwift.List<Double> else { return true }
                        return newValue != Array(existingValue)
                    case .data:
                        guard let newValue = newValue as? [Data], let existingValue = existingValue as? RealmSwift.List<Data> else { return true }
                        return newValue != Array(existingValue)
                    case .date:
                        guard let newValue = newValue as? [Date], let existingValue = existingValue as? RealmSwift.List<Date> else { return true }
                        guard newValue.count == existingValue.count else { return true }
                        return zip(newValue, existingValue).contains { !BigSyncRecordFingerprint.datesEqual($0, $1) }
                    case .UUID:
                        guard let newValue = newValue as? [String], let existingValue = existingValue as? RealmSwift.List<UUID> else { return true }
                        let decoded = newValue.compactMap(UUID.init(uuidString:))
                        guard decoded.count == newValue.count else { return true }
                        return decoded != Array(existingValue)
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
                        guard let newValue = result as? [String: Int], let existingValue = existingValue as? RealmSwift.Map<String, Int> else { return true }
                        return !BigSyncStringIdentity.mappedScalarValuesEqual(
                            newValue, existingValue.lazy.map { (key: $0.key, value: $0.value) }
                        )
                    case .string:
                        guard let newValue = result as? [String: String], let existingValue = existingValue as? RealmSwift.Map<String, String> else { return true }
                        return !BigSyncStringIdentity.mappedValuesEqual(
                            newValue, existingValue.lazy.map { (key: $0.key, value: $0.value) }
                        )
                    case .bool:
                        guard let newValue = BigSyncCloudKitBooleanCodec.decodeMap(result), let existingValue = existingValue as? RealmSwift.Map<String, Bool> else { return true }
                        return !BigSyncStringIdentity.mappedScalarValuesEqual(
                            newValue, existingValue.lazy.map { (key: $0.key, value: $0.value) }
                        )
                    case .float:
                        guard let newValue = result as? [String: Float], let existingValue = existingValue as? RealmSwift.Map<String, Float> else { return true }
                        return !BigSyncStringIdentity.mappedScalarValuesEqual(
                            newValue, existingValue.lazy.map { (key: $0.key, value: $0.value) }
                        )
                    case .double:
                        guard let newValue = result as? [String: Double], let existingValue = existingValue as? RealmSwift.Map<String, Double> else { return true }
                        return !BigSyncStringIdentity.mappedScalarValuesEqual(
                            newValue, existingValue.lazy.map { (key: $0.key, value: $0.value) }
                        )
                    case .date:
                        guard let newValue = result as? [String: Date], let existingValue = existingValue as? RealmSwift.Map<String, Date> else { return true }
                        guard newValue.count == existingValue.count else { return true }
                        for (key, value) in newValue {
                            guard let existingDate = existingValue[key],
                                  BigSyncRecordFingerprint.datesEqual(value, existingDate) else {
                                return true
                            }
                        }
                        return false
                    case .UUID:
                        guard let newValue = result as? [String: String], let existingValue = existingValue as? RealmSwift.Map<String, UUID> else { return true }
                        var decoded = [String: UUID]()
                        for (key, value) in newValue {
                            guard let uuid = UUID(uuidString: value) else { return true }
                            decoded[key] = uuid
                        }
                        return !BigSyncStringIdentity.mappedScalarValuesEqual(
                            decoded, existingValue.lazy.map { (key: $0.key, value: $0.value) }
                        )
                    case .data:
                        guard let newValue = result as? [String: Data], let existingValue = existingValue as? RealmSwift.Map<String, Data> else { return true }
                        return !BigSyncStringIdentity.mappedScalarValuesEqual(
                            newValue, existingValue.lazy.map { (key: $0.key, value: $0.value) }
                        )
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
                        guard let newValue = newValue as? Float, let existingValue = existingValue as? Float else { return true }
                        return newValue != existingValue
                    case .double:
                        guard let newValue = newValue as? Double, let existingValue = existingValue as? Double else { return true }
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
