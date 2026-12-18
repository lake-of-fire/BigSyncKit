//
//  PendingRelationship.swift
//  Pods
//
//  Created by Manuel Entrena on 29/08/2017.
//
//

import CloudKit
import Foundation
import Realm
import RealmSwift

class PendingRelationship: Object {
    @objc dynamic var relationshipName: String!
    @objc dynamic var targetIdentifier: String!
    @objc dynamic var position: Int = 0
    @objc dynamic var sourceRecordChangeTag: String?
    @objc dynamic var expectedModifiedAt: Date?
    @objc dynamic var expectedExplicitlyModifiedAt: Date?
    @objc dynamic var forSyncedEntity: SyncedEntity!

    static func rows(for name: String, on parent: SyncedEntity, in realm: Realm) -> Results<PendingRelationship> {
        realm.objects(PendingRelationship.self).filter(
            "forSyncedEntity == %@ AND relationshipName == %@", parent, name
        )
    }
}

struct PendingRelationshipRequest: Sendable {
    let name: String
    let syncedEntityID: String
    let targetIdentifiers: [String]
    let sourceRecordChangeTag: String?
    let expectedModifiedAt: Date?
    let expectedExplicitlyModifiedAt: Date?

    // Validate the whole field before publishing an intent. Lists retain
    // order and duplicates. Sets use the same representation until replay.
    static func decode(
        property: Property, value: Any?, record: CKRecord, zoneID: CKRecordZone.ID,
        syncedEntityID: String, adapter: RealmSwiftAdapter?
    ) throws -> Self {
        func malformed(_ expected: String) -> RealmSwiftRemoteRecordDecodingError {
            .malformedField(recordName: record.recordID.recordName,
                            propertyName: property.name, expected: expected)
        }
        guard !property.isMap, let type = property.objectClassName else {
            throw malformed("a Realm to-one, list or set relationship")
        }
        let isCollection = property.isArray || property.isSet
        let targets: [String]
        if value == nil, isCollection || property.isOptional {
            // Even an empty field must supersede an older missing-target intent.
            targets = []
        } else {
            // Resolve the schema once per field, including for long link lists.
            let keyType = adapter?.realmObjectClass(name: type)?.sharedSchema()?.primaryKeyProperty?.type
            func checked(_ name: String) throws -> String {
                try Task.checkCancellation()
                guard let id = objectIdentifier(fromCloudKitRecordName: name, expectedEntityType: type) else {
                    throw malformed("a CloudKit record name for the declared relationship")
                }
                if adapter != nil {
                    guard let keyType, RealmSwiftAdapter.primaryKeyValue(id, type: keyType) != nil else {
                        throw malformed("a canonical relationship primary key")
                    }
                }
                return id
            }
            func checkedReference(_ reference: CKRecord.Reference) throws -> String {
                guard reference.recordID.zoneID == zoneID else {
                    throw malformed("a CloudKit reference in the current zone")
                }
                return try checked(reference.recordID.recordName)
            }
            if isCollection {
                if let names = value as? [String] {
                    targets = try names.map(checked)
                } else if let references = value as? [CKRecord.Reference] {
                    targets = try references.map(checkedReference)
                } else {
                    throw malformed("an array of CloudKit references or record names")
                }
            } else if let name = value as? String {
                targets = [try checked(name)]
            } else if let reference = value as? CKRecord.Reference {
                targets = [try checkedReference(reference)]
            } else {
                throw malformed("a CloudKit reference or record name")
            }
        }
        return Self(name: property.name, syncedEntityID: syncedEntityID, targetIdentifiers: targets,
                    sourceRecordChangeTag: record.recordChangeTag, expectedModifiedAt: record["modifiedAt"] as? Date,
                    expectedExplicitlyModifiedAt: record["explicitlyModifiedAt"] as? Date)
    }
}
