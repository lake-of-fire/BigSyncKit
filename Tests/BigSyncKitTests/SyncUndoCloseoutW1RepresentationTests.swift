import CloudKit
import Foundation
import Logging
import RealmSwift
import XCTest
@testable import BigSyncKit


@objc(W1CanonicalIntegerIdentityFixture)
private final class W1CanonicalIntegerIdentityFixture: Object, ChangeMetadataRecordable,
    BigSyncRecordContractProviding {
    static let bigSyncRecordContract = BigSyncRecordContract(policy: .atomicRecord)
    override class func shouldIncludeInDefaultSchema() -> Bool { false }
    @Persisted(primaryKey: true) var id = 0
    @Persisted var text = ""
    @Persisted var createdAt = Date(timeIntervalSinceReferenceDate: 1)
    @Persisted var modifiedAt = Date(timeIntervalSinceReferenceDate: 10)
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false
}

@objc(W1CanonicalObjectIdIdentityFixture)
private final class W1CanonicalObjectIdIdentityFixture: Object, ChangeMetadataRecordable,
    BigSyncRecordContractProviding {
    static let bigSyncRecordContract = BigSyncRecordContract(policy: .atomicRecord)
    override class func shouldIncludeInDefaultSchema() -> Bool { false }
    @Persisted(primaryKey: true) var id = ObjectId()
    @Persisted var text = ""
    @Persisted var createdAt = Date(timeIntervalSinceReferenceDate: 1)
    @Persisted var modifiedAt = Date(timeIntervalSinceReferenceDate: 10)
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false
}

@objc(W1OpaqueStringIdentityFixture)
private final class W1OpaqueStringIdentityFixture: Object {
    override class func shouldIncludeInDefaultSchema() -> Bool { false }
    @Persisted(primaryKey: true) var id = ""
}
extension SyncUndoCloseoutW1Tests {

    @BigSyncBackgroundActor
    func testTypedPrimaryKeyParserAcceptsOnlyWriterSpellingAndKeepsStringKeysOpaque() throws {
        let nonce = UUID().uuidString
        let target = Realm.Configuration(inMemoryIdentifier: "canonical-identity-target-" + nonce,
            objectTypes: [W1CanonicalIntegerIdentityFixture.self, W1CanonicalObjectIdIdentityFixture.self,
                          W1OpaqueStringIdentityFixture.self, W1ContractNote.self, BigSyncPendingMutation.self])
        var tracking = RealmSwiftAdapter.defaultPersistenceConfiguration()
        tracking.inMemoryIdentifier = "canonical-identity-tracking-" + nonce
        let adapter = RealmSwiftAdapter(persistenceRealmConfiguration: tracking,
            targetRealmConfigurations: [target], excludedClassNames: [],
            recordZoneID: .init(zoneName: "canonical-identity-" + nonce),
            logger: Logger(label: "CanonicalRecordIdentityTests"), startSetupTask: false)
        realmFixtureOwner.own(adapter)

        for value in [Int.min, -1, 0, 1, Int.max] {
            XCTAssertEqual(adapter.getObjectIdentifier(stringObjectId: String(value),
                entityType: W1CanonicalIntegerIdentityFixture.className()) as? Int, value)
        }
        for alias in ["+1", "01", "-0", "00"] {
            XCTAssertNil(adapter.getObjectIdentifier(stringObjectId: alias,
                entityType: W1CanonicalIntegerIdentityFixture.className()), alias)
        }
        let objectID = try ObjectId(string: "abcdef1234567890abcdef12")
        XCTAssertEqual(adapter.getObjectIdentifier(stringObjectId: String(describing: objectID),
            entityType: W1CanonicalObjectIdIdentityFixture.className()) as? ObjectId, objectID)
        XCTAssertNil(adapter.getObjectIdentifier(stringObjectId: "ABCDEF1234567890ABCDEF12",
            entityType: W1CanonicalObjectIdIdentityFixture.className()))
        XCTAssertEqual(adapter.getObjectIdentifier(stringObjectId: String(describing: noteID),
            entityType: W1ContractNote.className()) as? UUID, noteID)
        XCTAssertNil(adapter.getObjectIdentifier(stringObjectId: noteID.uuidString.lowercased(),
            entityType: W1ContractNote.className()))
        for identifier in ["+1", "01", "-0", String(describing: objectID).uppercased(), noteID.uuidString.lowercased()] {
            XCTAssertEqual(adapter.getObjectIdentifier(stringObjectId: identifier,
                entityType: W1OpaqueStringIdentityFixture.className()) as? String, identifier)
        }
    }

    @BigSyncBackgroundActor
    private func assertTypedAliasesRejectPublicSaveAndDeletion(
        type: Object.Type, canonicalSuffix: String, aliases: [String]
    ) async throws {
        let nonce = UUID().uuidString
        var target = Realm.Configuration(inMemoryIdentifier: "public-typed-alias-target-" + nonce,
            objectTypes: [type, BigSyncPendingMutation.self])
        BigSyncMutationPolicy.enableRecordRebasing(in: &target)
        BigSyncMutationPolicy(excludedClassNames: []).install(configurations: [target],
            mutationJournalIdentityProvider: { .init(installationIdentifier: "typed-alias",
                replicaBindingGenerationIdentifier: "typed-alias-binding") })
        var tracking = RealmSwiftAdapter.defaultPersistenceConfiguration()
        tracking.inMemoryIdentifier = "public-typed-alias-tracking-" + nonce
        let adapter = RealmSwiftAdapter(persistenceRealmConfiguration: tracking,
            targetRealmConfigurations: [target], excludedClassNames: [],
            recordZoneID: .init(zoneName: "public-typed-alias-" + nonce),
            logger: Logger(label: "PublicTypedAliasTests"), startSetupTask: false)
        realmFixtureOwner.own(adapter)
        try await adapter.resetSyncCaches()
        adapter.invalidateTokens()
        try await adapter.activateReplicaBinding(accountScopeIdentifier: "typed-alias-account",
            replicaBindingGenerationIdentifier: "typed-alias-binding")
        try await adapter.activateTransportNamespace(containerIdentifier: "iCloud.test.typed-alias",
            databaseScope: .private)
        let name = type.className() + "." + canonicalSuffix
        let canonical = CKRecord(recordType: type.className(),
            recordID: .init(recordName: name, zoneID: adapter.recordZoneID))
        canonical["text"] = "accepted" as CKRecordValue
        canonical["createdAt"] = Date(timeIntervalSinceReferenceDate: 1) as CKRecordValue
        canonical["modifiedAt"] = Date(timeIntervalSinceReferenceDate: 10) as CKRecordValue
        canonical["explicitlyModifiedAt"] = Date(timeIntervalSinceReferenceDate: 10) as CKRecordValue
        canonical["isDeleted"] = false as CKRecordValue
        _ = try await deliver([canonical], to: adapter)
        let realm = try XCTUnwrap(adapter.realmProvider?.targetReaderRealms?.first)
        let object = try XCTUnwrap(realm.objects(type).first)
        try realm.write {
            object.setValue("pending", forKey: "text")
            (object as! ChangeMetadataRecordable).refreshChangeMetadata(explicitlyModified: true,
                at: Date(timeIntervalSinceReferenceDate: 30))
        }
        // This fixture deliberately disables setup observers. Drain the local
        // journal before preparing the candidate whose preservation we assert.
        try await adapter.didFinishImport()
        let prepared = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: type.className())
        XCTAssertEqual(prepared.count, 1)
        XCTAssertEqual(prepared.first?.record.recordID.recordName, name)
        let generation = try XCTUnwrap(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)?.generation)
        let base = try XCTUnwrap(realm.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name))
        let revision = base.revision, fields = try base.checkedFieldDigests()
        let candidate = try XCTUnwrap(realm.objects(BigSyncRecordSubmission.self).first?.candidateIdentity)
        for suffix in aliases {
            let aliasName = type.className() + "." + suffix
            let alias = CKRecord(recordType: type.className(),
                recordID: .init(recordName: aliasName, zoneID: adapter.recordZoneID))
            for key in canonical.allKeys() { alias[key] = canonical[key] }
            alias["text"] = "alias overwrite" as CKRecordValue
            alias["modifiedAt"] = Date(timeIntervalSinceReferenceDate: 40) as CKRecordValue
            alias["explicitlyModifiedAt"] = Date(timeIntervalSinceReferenceDate: 40) as CKRecordValue
            for deleting in [false, true] {
                do {
                    if deleting { _ = try await adapter.deleteRecords(with: [alias.recordID]) }
                    else { _ = try await adapter.saveChanges(in: [alias], forceSave: false) }
                    XCTFail("Public alias operation must reject \(aliasName)")
                } catch let error as RealmSwiftAdapterError {
                    guard case .malformedRecordIdentifier(let rejected, let entityType) = error else {
                        return XCTFail("Unexpected error: \(error)")
                    }
                    XCTAssertEqual(rejected, aliasName)
                    XCTAssertEqual(entityType, type.className())
                }
                realm.refresh()
                XCTAssertEqual(object["text"] as? String, "pending")
                XCTAssertEqual(object["isDeleted"] as? Bool, false)
                XCTAssertEqual(realm.objects(type).count, 1)
                XCTAssertEqual(base.revision, revision)
                XCTAssertEqual(try base.checkedFieldDigests(), fields)
                XCTAssertEqual(realm.objects(BigSyncRecordSubmission.self).first?.candidateIdentity, candidate)
                XCTAssertEqual(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)?.generation, generation)
                XCTAssertNil(adapter.realmProvider?.persistenceRealm?.object(ofType: SyncedEntity.self, forPrimaryKey: aliasName))
            }
        }
        // The writer spelling still reaches the normal pending-record path.
        _ = try await deliver([canonical], to: adapter)
        XCTAssertEqual(object["text"] as? String, "pending")
        XCTAssertEqual(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)?.generation, generation)
    }

    @BigSyncBackgroundActor
    func testIntegerAliasesRejectPublicSaveAndDeletionWithPendingCanonicalRecord() async throws {
        try await assertTypedAliasesRejectPublicSaveAndDeletion(type: W1CanonicalIntegerIdentityFixture.self,
            canonicalSuffix: "1", aliases: ["+1", "01"])
    }

    @BigSyncBackgroundActor
    func testObjectIdAliasRejectsPublicSaveAndDeletionWithPendingCanonicalRecord() async throws {
        try await assertTypedAliasesRejectPublicSaveAndDeletion(type: W1CanonicalObjectIdIdentityFixture.self,
            canonicalSuffix: "abcdef1234567890abcdef12", aliases: ["ABCDEF1234567890ABCDEF12"])
    }

    @BigSyncBackgroundActor
    func testNoncanonicalUUIDSaveCannotBypassCanonicalPendingMutation() async throws {
        let (adapter, realm) = try await fixture()
        let canonical = note(adapter)
        _ = try await deliver([canonical], to: adapter)
        let object = try XCTUnwrap(realm.object(ofType: W1ContractNote.self, forPrimaryKey: noteID))
        let generation = try await edit(object, text: "pending local text", time: 30, realm: realm, adapter: adapter)
        _ = try await adapter.preparedRecordsToUpload(limit: 50, restrictedToEntityType: nil)
        let name = canonical.recordID.recordName
        let aliasName = W1ContractNote.className() + "." + noteID.uuidString.lowercased()
        XCTAssertNotEqual(aliasName, name)
        let alias = CKRecord(recordType: canonical.recordType,
            recordID: .init(recordName: aliasName, zoneID: canonical.recordID.zoneID))
        let incoming = note(adapter, time: 40)
        incoming["text"] = "remote alias text" as CKRecordValue
        for key in incoming.allKeys() { alias[key] = incoming[key] }
        let base = try XCTUnwrap(realm.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name))
        let revision = base.revision, fields = try base.checkedFieldDigests(), system = base.acceptedSystemFields
        let candidate = try XCTUnwrap(realm.objects(BigSyncRecordSubmission.self).first?.candidateIdentity)
        let tracking = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        let tracked = try XCTUnwrap(tracking.object(ofType: SyncedEntity.self, forPrimaryKey: name))
        let trackingRecord = tracked.encodedRecord, trackingState = tracked.entityState
        let trackingGeneration = tracked.pendingGeneration

        do {
            _ = try await deliver([alias], to: adapter)
            XCTFail("A separate CloudKit name must not acquire the canonical UUID target")
        } catch let error as RealmSwiftAdapterError {
            guard case let .malformedRecordIdentifier(recordName, entityType) = error else {
                return XCTFail("Expected malformed identity, got \(error)")
            }
            XCTAssertEqual(recordName, aliasName)
            XCTAssertEqual(entityType, W1ContractNote.className())
        }
        realm.refresh()
        XCTAssertEqual(object.text, "pending local text")
        XCTAssertFalse(object.isDeleted)
        XCTAssertEqual(realm.objects(W1ContractNote.self).count, 1)
        XCTAssertEqual(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)?.generation, generation)
        XCTAssertEqual(base.revision, revision)
        XCTAssertEqual(try base.checkedFieldDigests(), fields)
        XCTAssertEqual(base.acceptedSystemFields, system)
        XCTAssertEqual(realm.objects(BigSyncRecordSubmission.self).first?.candidateIdentity, candidate)
        XCTAssertNil(realm.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: aliasName))
        XCTAssertNil(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: aliasName))
        XCTAssertNil(tracking.object(ofType: SyncedEntity.self, forPrimaryKey: aliasName))
        XCTAssertEqual(tracked.encodedRecord, trackingRecord)
        XCTAssertEqual(tracked.entityState, trackingState)
        XCTAssertEqual(tracked.pendingGeneration, trackingGeneration)

        // The canonical spelling still reaches the ordinary three-way merge.
        let valid = note(adapter, time: 20)
        valid["number"] = 19 as CKRecordValue
        _ = try await deliver([valid], to: adapter)
        XCTAssertEqual(object.text, "pending local text")
        XCTAssertEqual(object.number, 19)
        XCTAssertNotNil(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name))
    }

    @BigSyncBackgroundActor
    func testNoncanonicalUUIDDeletionCannotTombstoneCanonicalPendingMutation() async throws {
        let (adapter, realm) = try await fixture()
        let canonical = note(adapter)
        _ = try await deliver([canonical], to: adapter)
        let object = try XCTUnwrap(realm.object(ofType: W1ContractNote.self, forPrimaryKey: noteID))
        let generation = try await edit(object, text: "pending live text", time: 30, realm: realm, adapter: adapter)
        _ = try await adapter.preparedRecordsToUpload(limit: 50, restrictedToEntityType: nil)
        let name = canonical.recordID.recordName
        let aliasName = W1ContractNote.className() + "." + noteID.uuidString.lowercased()
        XCTAssertNotEqual(aliasName, name)
        let aliasID = CKRecord.ID(recordName: aliasName, zoneID: canonical.recordID.zoneID)
        let base = try XCTUnwrap(realm.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name))
        let revision = base.revision, fields = try base.checkedFieldDigests(), system = base.acceptedSystemFields
        let candidate = try XCTUnwrap(realm.objects(BigSyncRecordSubmission.self).first?.candidateIdentity)
        let tracking = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        let tracked = try XCTUnwrap(tracking.object(ofType: SyncedEntity.self, forPrimaryKey: name))
        let trackingRecord = tracked.encodedRecord, trackingState = tracked.entityState
        let trackingGeneration = tracked.pendingGeneration

        do {
            _ = try await adapter.deleteRecords(with: [aliasID])
            XCTFail("An alias deletion must not bypass the canonical live journal")
        } catch let error as RealmSwiftAdapterError {
            guard case let .malformedRecordIdentifier(recordName, entityType) = error else {
                return XCTFail("Expected malformed identity, got \(error)")
            }
            XCTAssertEqual(recordName, aliasName)
            XCTAssertEqual(entityType, W1ContractNote.className())
        }
        realm.refresh()
        XCTAssertEqual(object.text, "pending live text")
        XCTAssertFalse(object.isDeleted)
        XCTAssertEqual(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)?.generation, generation)
        XCTAssertEqual(base.revision, revision)
        XCTAssertEqual(try base.checkedFieldDigests(), fields)
        XCTAssertEqual(base.acceptedSystemFields, system)
        XCTAssertFalse(base.isComparisonInvalidated)
        XCTAssertEqual(realm.objects(BigSyncRecordSubmission.self).first?.candidateIdentity, candidate)
        XCTAssertNil(realm.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: aliasName))
        XCTAssertNil(tracking.object(ofType: SyncedEntity.self, forPrimaryKey: aliasName))
        XCTAssertEqual(tracked.encodedRecord, trackingRecord)
        XCTAssertEqual(tracked.entityState, trackingState)
        XCTAssertEqual(tracked.pendingGeneration, trackingGeneration)

        let valid = try await adapter.deleteRecords(with: [canonical.recordID])
        XCTAssertEqual(valid.first?.disposition, .preservedNewerLive(generation: generation))
        XCTAssertFalse(object.isDeleted)
        XCTAssertEqual(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)?.generation, generation)
        XCTAssertTrue(base.isComparisonInvalidated)
    }
    @BigSyncBackgroundActor
    func testPendingUUIDMapReplayAndAbsentDefaultsThroughPublicAdapter() async throws {
        let (adapter, realm) = try await fixture()
        let first = UUID(uuidString: "ABCDEF00-0000-0000-0000-000000000001")!
        let second = UUID(uuidString: "ABCDEF00-0000-0000-0000-000000000002")!
        func map(_ entries: [String: String]) throws -> CKRecordValue {
            try PropertyListSerialization.data(fromPropertyList: entries,
                format: .binary, options: 0) as CKRecordValue
        }
        let accepted = note(adapter)
        accepted["uuidMap"] = try map(["first": first.uuidString])
        _ = try await deliver([accepted], to: adapter)
        let object = try XCTUnwrap(realm.object(ofType: W1ContractNote.self, forPrimaryKey: noteID))
        let name = accepted.recordID.recordName
        _ = try await edit(object, text: "pending text", time: 30,
            realm: realm, adapter: adapter)
        _ = try await adapter.preparedRecordsToUpload(limit: 50, restrictedToEntityType: nil)
        let incoming = note(adapter, time: 20)
        incoming["uuidMap"] = try map(["first": first.uuidString.lowercased(), "second": second.uuidString])
        incoming["map"] = try PropertyListSerialization.data(fromPropertyList: ["remote": 4],
            format: .binary, options: 0) as CKRecordValue
        incoming["number"] = nil
        incoming["flag"] = nil
        _ = try await deliver([incoming], to: adapter)
        XCTAssertEqual(object.text, "pending text")
        XCTAssertEqual(object.uuidMap["first"], first)
        XCTAssertEqual(object.uuidMap["second"], second)
        XCTAssertEqual(object.map["remote"], 4)
        XCTAssertEqual(object.number, 0)
        XCTAssertFalse(object.flag)
        let base = try XCTUnwrap(realm.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name))
        let revision = base.revision, fields = try base.checkedFieldDigests()
        let pending = try XCTUnwrap(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name))
        // Import may forward a new generation when the merged payload changes.
        // Replay must preserve that exact durable generation, not recreate it.
        let mergedGeneration = pending.generation
        XCTAssertFalse(mergedGeneration.isEmpty)
        _ = try await deliver([incoming], to: adapter)
        XCTAssertEqual(base.revision, revision)
        XCTAssertEqual(pending.generation, mergedGeneration)
        let explicit = note(adapter, time: 20)
        explicit["number"] = 0 as CKRecordValue
        explicit["flag"] = false as CKRecordValue
        explicit["uuidMap"] = try map(["second": second.uuidString.lowercased(), "first": first.uuidString])
        explicit["map"] = incoming["map"]
        _ = try await deliver([explicit], to: adapter)
        XCTAssertEqual(base.revision, revision)
        XCTAssertEqual(try base.checkedFieldDigests(), fields)
        XCTAssertEqual(pending.generation, mergedGeneration)
        let malformed = note(adapter, time: 40)
        malformed["uuidMap"] = try map(["first": "not-a-uuid"])
        do {
            _ = try await deliver([malformed], to: adapter)
            XCTFail("Malformed UUID map must abort public import")
        } catch {
            XCTAssertTrue(error is RealmSwiftRemoteRecordDecodingError, "Unexpected error: \(error)")
        }
        XCTAssertEqual(object.text, "pending text")
        XCTAssertEqual(object.uuidMap["first"], first)
        XCTAssertEqual(object.uuidMap["second"], second)
        XCTAssertEqual(base.revision, revision)
        XCTAssertEqual(pending.generation, mergedGeneration)
        let prepared = try await adapter.preparedRecordsToUpload(limit: 50, restrictedToEntityType: nil)
        XCTAssertEqual(prepared.count, 1)
        XCTAssertEqual(prepared.first?.record["text"] as? String, "pending text")
        try await adapter.didUpload(savedRecords: prepared.map(\.record), matchingPreparedUploads: prepared)
        try await quiet(adapter, realm: realm)
        let audit = try await adapter.auditSynchronizationState(serverRecords: prepared.map(\.record))
        XCTAssertTrue(audit.isClean, audit.issues.joined(separator: ","))

        // Absence and an explicitly empty map are the same cleared server field.
        let absent = try BigSyncRecordPayload.decode(BigSyncRecordPayload.encode(try XCTUnwrap(prepared.first?.record)))
        absent["uuidMap"] = nil
        absent["map"] = nil
        _ = try await deliver([absent], to: adapter)
        XCTAssertEqual(object.uuidMap.count, 0)
        XCTAssertEqual(object.map.count, 0)
        let clearedRevision = base.revision
        absent["uuidMap"] = try map([:])
        absent["map"] = try PropertyListSerialization.data(fromPropertyList: [String: Int](),
            format: .binary, options: 0) as CKRecordValue
        _ = try await deliver([absent], to: adapter)
        XCTAssertEqual(base.revision, clearedRevision)
        try await quiet(adapter, realm: realm)
        let clearedAudit = try await adapter.auditSynchronizationState(serverRecords: [absent])
        XCTAssertTrue(clearedAudit.isClean, clearedAudit.issues.joined(separator: ","))
    }

    @BigSyncBackgroundActor
    func testOmissionsClearCollectionsButPreserveIndependentPendingTextAcrossRestart() async throws {
        let (adapter, realm) = try await fixture()
        let first = note(adapter)
        first["optional"] = "previous" as CKRecordValue
        first["list"] = [1, 2] as CKRecordValue
        first["members"] = ["before"] as CKRecordValue
        first["map"] = try PropertyListSerialization.data(fromPropertyList: ["before": 3], format: .binary, options: 0) as CKRecordValue
        _ = try await deliver([first], to: adapter)
        let object = try XCTUnwrap(realm.object(ofType: W1ContractNote.self, forPrimaryKey: noteID))
        _ = try await edit(object, text: "independent local text", time: 30, realm: realm, adapter: adapter)
        _ = try await adapter.preparedRecordsToUpload(limit: 50, restrictedToEntityType: nil)
        let omitted = note(adapter, time: 20)
        omitted["number"] = nil
        omitted["flag"] = nil
        _ = try await deliver([omitted], to: adapter)
        XCTAssertEqual(object.number, 0)
        XCTAssertFalse(object.flag)
        XCTAssertNil(object.optional)
        XCTAssertTrue(object.list.isEmpty && object.members.isEmpty && object.map.count == 0)
        XCTAssertEqual(object.text, "independent local text")
        XCTAssertEqual(object.modifiedAt, Date(timeIntervalSinceReferenceDate: 30))
        let base = try XCTUnwrap(realm.objects(BigSyncRecordBaseline.self).first)
        let managed = try BigSyncRecordFingerprint.fields(of: object)
        let accepted = try base.checkedFieldDigests()
        XCTAssertEqual(Set(managed.keys.filter { managed[$0] != accepted[$0] }), ["text"])
        let revision = base.revision
        let generation = realm.objects(BigSyncPendingMutation.self).first?.generation
        XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
        _ = try await deliver([omitted], to: adapter)
        XCTAssertEqual(base.revision, revision)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, generation)
        let (restarted, reopened) = try await restart(adapter)
        _ = try await deliver([omitted], to: restarted)
        XCTAssertEqual(reopened.objects(BigSyncRecordBaseline.self).first?.revision, revision)
        XCTAssertEqual(reopened.objects(BigSyncPendingMutation.self).first?.generation, generation)
        let final = try await drain(restarted, realm: reopened)
        XCTAssertEqual(final.first?["text"] as? String, "independent local text")
        XCTAssertEqual(final.first?["number"] as? Int, 0)
        XCTAssertEqual(final.first?["flag"] as? Bool, false)
    }

    @BigSyncBackgroundActor
    func testExplicitDefaultsAndEmptyCollectionsHaveTheSameAcceptedRepresentation() async throws {
        let (adapter, realm) = try await fixture()
        _ = try await deliver([note(adapter)], to: adapter)
        let record = note(adapter, time: 20)
        record["number"] = 0 as CKRecordValue
        record["flag"] = false as CKRecordValue
        record["list"] = [Int]() as CKRecordValue
        record["members"] = [String]() as CKRecordValue
        record["map"] = try PropertyListSerialization.data(fromPropertyList: [String: Int](), format: .binary, options: 0) as CKRecordValue
        _ = try await deliver([record], to: adapter)
        let base = try XCTUnwrap(realm.objects(BigSyncRecordBaseline.self).first)
        let revision = base.revision, fields = try base.checkedFieldDigests()
        let omitted = note(adapter, time: 20)
        omitted["number"] = nil
        omitted["flag"] = nil
        _ = try await deliver([omitted], to: adapter)
        XCTAssertEqual(try base.checkedFieldDigests(), fields)
        XCTAssertEqual(base.revision, revision)
        XCTAssertEqual(try BigSyncRecordFingerprint.fields(of: XCTUnwrap(realm.objects(W1ContractNote.self).first)), fields)
        XCTAssertTrue(realm.objects(BigSyncPendingMutation.self).isEmpty)
        let (again, reopened) = try await restart(adapter)
        _ = try await deliver([omitted], to: again)
        try await quiet(again, realm: reopened)
        let audit = try await again.auditSynchronizationState(serverRecords: [omitted])
        XCTAssertTrue(audit.isClean, audit.issues.joined(separator: ","))
    }

    @BigSyncBackgroundActor
    func testMissingRequiredPayloadOrTimestampRejectsWithoutChangingEvidence() async throws {
        let (adapter, realm) = try await fixture()
        _ = try await deliver([note(adapter)], to: adapter)
        let base = try XCTUnwrap(realm.objects(BigSyncRecordBaseline.self).first)
        let revision = base.revision, fields = try base.checkedFieldDigests(), system = base.acceptedSystemFields
        for field in ["text", "createdAt", "modifiedAt"] {
            let missing = note(adapter, time: 20)
            missing[field] = nil
            do {
                _ = try await deliver([missing], to: adapter)
                XCTFail("Required field \(field) must reject the incoming representation")
            } catch let error as BigSyncIncomingRepresentationError {
                XCTAssertEqual(error, .missingRequiredField(recordType: W1ContractNote.className(), field: field))
            }
            XCTAssertEqual(base.revision, revision)
            XCTAssertEqual(try base.checkedFieldDigests(), fields)
            XCTAssertEqual(base.acceptedSystemFields, system)
            XCTAssertEqual(try BigSyncRecordFingerprint.fields(of: XCTUnwrap(realm.objects(W1ContractNote.self).first)), fields)
            XCTAssertTrue(realm.objects(BigSyncPendingMutation.self).isEmpty)
            XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
        }
        try await quiet(adapter, realm: realm)
    }

    @BigSyncBackgroundActor
    func testActualManagedMismatchRollsBackValueJournalBaselineAndPreservationCopy() async throws {
        let (adapter, realm) = try await fixture()
        _ = try await deliver([note(adapter)], to: adapter)
        let object = try XCTUnwrap(realm.objects(W1ContractNote.self).first)
        let generation = try await edit(object, text: "losing local text", time: 30, realm: realm, adapter: adapter)
        _ = try await adapter.preparedRecordsToUpload(limit: 50, restrictedToEntityType: nil)
        let identity = realm.objects(BigSyncRecordSubmission.self).first?.candidateIdentity
        let base = try XCTUnwrap(realm.objects(BigSyncRecordBaseline.self).first)
        let revision = base.revision, fields = try base.checkedFieldDigests(), system = base.acceptedSystemFields
        let incoming = note(adapter, time: 40)
        incoming["text"] = "winning remote text" as CKRecordValue
        adapter._testAfterComparisonApplication = { value in value.setValue(999, forKey: "number") }
        do {
            _ = try await deliver([incoming], to: adapter)
            XCTFail("The managed result must be checked inside the target transaction")
        } catch let error as BigSyncIncomingRepresentationError {
            XCTAssertEqual(error, .actualValueMismatch(recordName: incoming.recordID.recordName))
        }
        adapter._testAfterComparisonApplication = nil
        realm.refresh()
        XCTAssertEqual(object.text, "losing local text")
        XCTAssertEqual(object.number, 9)
        XCTAssertEqual(realm.objects(W1ContractNote.self).count, 1)
        XCTAssertTrue(realm.objects(BigSyncRecordConflict.self).isEmpty)
        XCTAssertEqual(base.revision, revision)
        XCTAssertEqual(try base.checkedFieldDigests(), fields)
        XCTAssertEqual(base.acceptedSystemFields, system)
        XCTAssertEqual(realm.objects(BigSyncRecordSubmission.self).first?.candidateIdentity, identity)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, generation)
        _ = try await deliver([incoming], to: adapter)
        XCTAssertEqual(object.text, "winning remote text")
        XCTAssertEqual(realm.objects(W1ContractNote.self).count, 2)
        let receipt = try XCTUnwrap(realm.objects(BigSyncRecordConflict.self).first)
        XCTAssertTrue(receipt.isResolved && receipt.isPreservationReceipt)
        // Seed the server inventory with the accepted original, then apply
        // successful saves by full ID (the journal may also save the original).
        try await adapter.didFinishImport()
        let copies = try await adapter.preparedRecordsToUpload(limit: 50, restrictedToEntityType: nil)
        try await adapter.didUpload(savedRecords: copies.map(\.record), matchingPreparedUploads: copies)
        try await adapter.cleanUp()
        try await quiet(adapter, realm: realm)
        var inventory = [incoming.recordID: incoming]
        for item in copies { inventory[item.record.recordID] = item.record }
        let audit = try await adapter.auditSynchronizationState(serverRecords: Array(inventory.values))
        XCTAssertEqual(audit.resolvedPreservationReceiptCount, 1)
        XCTAssertEqual(audit.unresolvedSubmissionCount, 0)
        XCTAssertTrue(audit.isClean, audit.issues.joined(separator: ","))
    }

    @BigSyncBackgroundActor
    func testRetiredSaveCannotReacquireAnIdenticalRecreatedLifetimeAfterRestart() async throws {
        let (adapter, realm) = try await fixture()
        let object = W1ContractNote()
        object.id = noteID
        object.createdAt = Date(timeIntervalSinceReferenceDate: 1)
        try realm.write { realm.add(object); object.refreshChangeMetadata(explicitlyModified: true, at: Date(timeIntervalSinceReferenceDate: 30)) }
        try await adapter.didFinishImport()
        let old = try await adapter.preparedRecordsToUpload(limit: 50, restrictedToEntityType: nil)
        let oldRecord = try XCTUnwrap(old.first?.record)
        try realm.write { object.isDeleted = true; object.refreshChangeMetadata(explicitlyModified: true, at: Date(timeIntervalSinceReferenceDate: 40)) }
        try await adapter.didFinishImport()
        let deletion = try await adapter.prepareDeletionBatch(limit: 50)
        try await adapter.acknowledgeDeletedRecordIDs(deletion.recordIDs, from: deletion)
        try await adapter.cleanUp()
        let fence = realm.objects(BigSyncRecordBaseline.self).first?.revision
        let (restarted, reopened) = try await restart(adapter)
        XCTAssertNil(reopened.object(ofType: W1ContractNote.self, forPrimaryKey: noteID))
        XCTAssertTrue(reopened.objects(BigSyncRecordSubmission.self).isEmpty)
        try await restarted.didUpload(savedRecords: old.map(\.record), matchingPreparedUploads: old)
        XCTAssertEqual(reopened.objects(BigSyncRecordBaseline.self).first?.revision, fence)
        let newObject = try XCTUnwrap(restarted.decodedComparisonObject(oldRecord, type: W1ContractNote.self) as? W1ContractNote)
        newObject.id = noteID
        try reopened.write { reopened.add(newObject); try newObject.journalCurrentValuePreservingChangeMetadata(at: Date()) }
        try await restarted.didFinishImport()
        let current = try await restarted.preparedRecordsToUpload(limit: 50, restrictedToEntityType: nil)
        XCTAssertEqual(current.first?.comparisonBase?.fields, old.first?.comparisonBase?.fields)
        XCTAssertNotEqual(current.first?.comparisonBase?.submissionIdentity, old.first?.comparisonBase?.submissionIdentity)
        try await restarted.didUpload(savedRecords: current.map(\.record), matchingPreparedUploads: current)
        let acceptedRevision = reopened.objects(BigSyncRecordBaseline.self).first?.revision
        try reopened.write { try newObject.journalCurrentValuePreservingChangeMetadata(at: Date()) }
        try await restarted.didFinishImport()
        let latest = try await restarted.preparedRecordsToUpload(limit: 50, restrictedToEntityType: nil)
        let latestIdentity = reopened.objects(BigSyncRecordSubmission.self).first?.candidateIdentity
        let latestGeneration = reopened.objects(BigSyncPendingMutation.self).first?.generation
        try await restarted.didUpload(savedRecords: old.map(\.record), matchingPreparedUploads: old)
        XCTAssertEqual(reopened.objects(BigSyncRecordBaseline.self).first?.revision, acceptedRevision)
        XCTAssertEqual(reopened.objects(BigSyncRecordSubmission.self).first?.candidateIdentity, latestIdentity)
        XCTAssertEqual(reopened.objects(BigSyncPendingMutation.self).first?.generation, latestGeneration)
        XCTAssertFalse(newObject.isDeleted)
        try await restarted.didUpload(savedRecords: latest.map(\.record), matchingPreparedUploads: latest)
        try await quiet(restarted, realm: reopened)
    }

    @BigSyncBackgroundActor
    func testAuditAndPublicationRejectOrphanedActiveSubmissionDespiteEmptyJournals() async throws {
        let (adapter, realm, object, incoming) = try await acceptedNote()
        _ = try await edit(object, text: object.text, time: 10, realm: realm, adapter: adapter)
        _ = try await adapter.preparedRecordsToUpload(limit: 50, restrictedToEntityType: nil)
        // Deliberate corruption in the adapter test, never application code.
        try realm.write { realm.delete(realm.objects(BigSyncPendingMutation.self)) }
        let tracking = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        try tracking.write {
            let row = try XCTUnwrap(tracking.objects(SyncedEntity.self).first)
            row.entityState = .synced
            row.clearPendingMutation()
        }
        let audit = try await adapter.auditSynchronizationState(serverRecords: [incoming])
        XCTAssertFalse(audit.isClean)
        XCTAssertEqual(audit.pendingMutationCount, 0)
        XCTAssertEqual(audit.unresolvedSubmissionCount, 1)
        XCTAssertTrue(audit.issues.contains("orphaned-active-submission:" + incoming.recordID.recordName))
        XCTAssertThrowsError(try adapter.hasPendingChangesAtTerminalBoundary()) { error in
            XCTAssertTrue(error is BigSyncComparisonEvidenceError)
        }
        let blockers = try await adapter.semanticPublicationBlockers()
        XCTAssertTrue(blockers.contains { $0.code == "unresolved-record-submission" })
    }

    @BigSyncBackgroundActor
    func testAuditDetectsAcceptedEvidenceThatDoesNotDescribeTheManagedValue() async throws {
        let (adapter, realm, _, incoming) = try await acceptedNote()
        try realm.write {
            let base = try XCTUnwrap(realm.objects(BigSyncRecordBaseline.self).first)
            base.fields["number"] = Data(repeating: 0, count: 32)
        }
        let audit = try await adapter.auditSynchronizationState(serverRecords: [incoming])
        XCTAssertFalse(audit.isClean)
        XCTAssertEqual(audit.acceptedBaselineCount, 1)
        XCTAssertTrue(audit.issues.contains("accepted-comparison-unexplained-local-value:" + incoming.recordID.recordName))
        XCTAssertThrowsError(try adapter.hasPendingChangesAtTerminalBoundary())
    }

    @BigSyncBackgroundActor
    func testDisappearanceRetiresOnlyTheActiveNamespaceCandidate() async throws {
        let (adapter, realm, object, incoming) = try await acceptedNote()
        let generation = try await edit(object, text: "active edit", time: 30, realm: realm, adapter: adapter)
        let prepared = try await adapter.preparedRecordsToUpload(limit: 50, restrictedToEntityType: nil)
        let active = try XCTUnwrap(realm.objects(BigSyncRecordSubmission.self).first)
        let foreign = BigSyncRecordSubmission()
        foreign.namespace = "different-account-binding-zone"
        foreign.id = BigSyncRecordPayload.identity([foreign.namespace, active.recordName])
        foreign.recordName = active.recordName
        foreign.schemaSignature = active.schemaSignature
        foreign.generation = active.generation
        foreign.comparisonRevision = active.comparisonRevision
        foreign.payload = active.payload
        for entry in active.fields { foreign.fields[entry.key] = entry.value }
        try realm.write { realm.add(foreign) }
        let identity = foreign.candidateIdentity
        try await adapter.requeueMissingServerRecords([incoming.recordID], matchingPreparedUploads: prepared)
        XCTAssertEqual(realm.objects(BigSyncRecordSubmission.self).count, 1)
        XCTAssertEqual(foreign.candidateIdentity, identity)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, generation)
        let records = try await drain(adapter, realm: realm, expectsFreshTemplate: true)
        let audit = try await adapter.auditSynchronizationState(serverRecords: records)
        XCTAssertTrue(audit.isClean, audit.issues.joined(separator: ","))
        XCTAssertEqual(audit.unresolvedSubmissionCount, 0)
        XCTAssertEqual(foreign.candidateIdentity, identity)
    }

    func testOlderAuditArtifactsDecodeButDoNotClaimEvidenceInspection() throws {
        let data = Data("""
        {"serverRecordCount":0,"ownedServerRecordCount":0,"unknownServerRecordCount":0,
         "localObjectCount":0,"trackingRecordCount":0,"pendingMutationCount":0,
         "pendingRelationshipCount":0,"issues":[]}
        """.utf8)
        let older = try JSONDecoder().decode(BigSyncSynchronizationAudit.self, from: data)
        XCTAssertEqual(older.comparisonEvidenceVersion, 0)
        XCTAssertEqual(older.unresolvedSubmissionCount, 0)
        XCTAssertTrue(older.isClean)
        XCTAssertEqual(try JSONDecoder().decode(BigSyncSynchronizationAudit.self,
            from: JSONEncoder().encode(older)), older)
    }
}

// Protocol transport with scripted outcomes; the real synchronizer, adapter,
// target/tracking Realms and journal own all decisions. No production CloudKit
// container, signed resources, or server-side CAS claims are involved.
final class W1DatabaseIdentity: NSObject, CloudKitDatabaseAdapter {
    var databaseScope: CKDatabase.Scope { .private }
}

final class W1KeyValueStore: NSObject, KeyValueStore {
    var values: [String: Any] = [:]
    func object(forKey key: String) -> Any? { values[key] }
    func bool(forKey key: String) -> Bool { values[key] as? Bool ?? false }
    func set(value: Any?, forKey key: String) { values[key] = value }
    func set(boolValue: Bool, forKey key: String) { values[key] = boolValue }
    func removeObject(forKey key: String) { values.removeValue(forKey: key) }
    func synchronize() -> Bool { true }
}

@BigSyncBackgroundActor
final class W1ExplicitWakeups: ModelAdapterDelegate {
    func needsInitialSetup() async throws {}
    func hasChangesToUpload() async {}
}

actor W1ScriptedTransport: CloudKitRecordStore, CloudKitRecordFetching,
    CloudKitChangeFeed, CloudKitSubscriptionStore, CloudKitZoneStore {
    static let seedZoneCursor = Data("w1-before-deletion".utf8)
    static let deletionZoneCursor = Data("w1-after-deletion".utf8)
    struct Call: Sendable {
        let texts: [String]
        let tags: [String?]
    }
    let servesZonePages: Bool
    var missingFirstSave: Bool
    var afterFirstSave: (@Sendable () async throws -> Void)?
    var onFirstLookup: (@Sendable () async throws -> Void)?
    var calls = [Call]()
    var lookupCount = 0
    var storage = [CKRecord.ID: Data]()
    var deletedRecordIDForPage: CKRecord.ID?
    var fetchedZoneCursorBytes = [Data?]()

    init(missingFirstSave: Bool = false, servesZonePages: Bool = false,
         onFirstLookup: (@Sendable () async throws -> Void)? = nil,
         afterFirstSave: (@Sendable () async throws -> Void)? = nil) {
        self.missingFirstSave = missingFirstSave
        self.servesZonePages = servesZonePages
        self.onFirstLookup = onFirstLookup
        self.afterFirstSave = afterFirstSave
    }
    func history() -> [Call] { calls }
    func lookups() -> Int { lookupCount }
    func serveDeletionPage(for recordID: CKRecord.ID) {
        deletedRecordIDForPage = recordID
    }
    func zoneCursorHistory() -> [Data?] { fetchedZoneCursorBytes }
    func inventory() throws -> [CKRecord] {
        try storage.values.map { try BigSyncRecordPayload.decode($0) }
    }
    func fetchRecords(with recordIDs: [CKRecord.ID]) async throws -> [CKRecord.ID: Result<CKRecord, Error>] {
        lookupCount += 1
        if lookupCount == 1 { try await onFirstLookup?() }
        return try Dictionary(uniqueKeysWithValues: recordIDs.map { id in
            if let bytes = storage[id] { return (id, .success(try BigSyncRecordPayload.decode(bytes))) }
            return (id, .failure(CKError(.unknownItem)))
        })
    }
    func modifyRecords(saving records: [CKRecord], deleting recordIDs: [CKRecord.ID],
        savePolicy: CKModifyRecordsOperation.RecordSavePolicy, atomically: Bool
    ) async throws -> CloudKitRecordMutationResults {
        guard savePolicy == .ifServerRecordUnchanged, !atomically else {
            throw NSError(domain: "W1UnexpectedTransportSurface", code: 1)
        }
        calls.append(.init(texts: records.compactMap { $0["text"] as? String },
                           tags: records.map(\.recordChangeTag)))
        var saved = [CKRecord.ID: Result<CKRecord, Error>]()
        var deleted = [CKRecord.ID: Result<Void, Error>]()
        for record in records {
            if calls.count == 1 && missingFirstSave {
                saved[record.recordID] = .failure(CKError(.unknownItem))
            } else {
                let bytes = try BigSyncRecordPayload.encode(record)
                storage[record.recordID] = bytes
                saved[record.recordID] = .success(try BigSyncRecordPayload.decode(bytes))
            }
        }
        for id in recordIDs {
            storage.removeValue(forKey: id)
            deleted[id] = .success(())
        }
        if calls.count == 1 { try await afterFirstSave?() }
        return .init(saveResults: saved, deleteResults: deleted)
    }
    func databaseChanges(since: DatabaseChangeCursor?, resultsLimit: Int?) async throws -> CloudKitDatabaseChangePage {
        throw NSError(domain: "W1UnexpectedTransportSurface", code: 2)
    }
    func recordZoneChanges(in zoneID: CKRecordZone.ID, since cursor: RecordZoneChangeCursor?,
        desiredKeys: [CKRecord.FieldKey]?, resultsLimit: Int?
    ) async throws -> CloudKitRecordZoneChangePage {
        guard servesZonePages else {
            throw NSError(domain: "W1UnexpectedTransportSurface", code: 3)
        }
        fetchedZoneCursorBytes.append(cursor?.serializedData)
        if cursor == nil, deletedRecordIDForPage == nil {
            return .init(cursor: .init(serializedData: Self.seedZoneCursor),
                records: [], deletedRecordIDs: [], moreComing: false)
        }
        if cursor?.serializedData == Self.seedZoneCursor,
           let deletedRecordIDForPage,
           deletedRecordIDForPage.zoneID == zoneID {
            return .init(cursor: .init(serializedData: Self.deletionZoneCursor),
                records: [], deletedRecordIDs: [deletedRecordIDForPage], moreComing: false)
        }
        throw NSError(domain: "W1UnexpectedTransportSurface", code: 3)
    }
    func subscription(withID: CKSubscription.ID) async throws -> CKSubscription? { nil }
    func save(subscription: CKSubscription) async throws -> CKSubscription { subscription }
    func deleteSubscription(withID: CKSubscription.ID) async throws {}
    func recordZone(withID id: CKRecordZone.ID) async throws -> CKRecordZone { CKRecordZone(zoneID: id) }
    func save(recordZone: CKRecordZone) async throws -> CKRecordZone { recordZone }
    func deleteRecordZone(withID: CKRecordZone.ID) async throws {
        throw NSError(domain: "W1UnexpectedTransportSurface", code: 4)
    }
}
