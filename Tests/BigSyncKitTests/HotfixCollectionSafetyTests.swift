import CloudKit
import CryptoKit
import Foundation
import Logging
import RealmSwift
import RealmSwiftGaps
import XCTest
@testable import BigSyncKit

@objc(HotfixLegacyUnpositionedLink)
private final class HotfixLegacyUnpositionedLink: Object {
    override class func shouldIncludeInDefaultSchema() -> Bool { false }
    override class func _realmObjectName() -> String { PendingRelationship.className() }
    @objc dynamic var relationshipName: String!
    @objc dynamic var targetIdentifier: String!
    @objc dynamic var forSyncedEntity: SyncedEntity!
}

@objc(HotfixCollectionReviewChild)
private final class HotfixCollectionReviewChild: Object,
    ChangeMetadataRecordable, SoftDeletable {
    override class func shouldIncludeInDefaultSchema() -> Bool { false }
    @Persisted(primaryKey: true) var id = ""
    @Persisted var createdAt = Date()
    @Persisted var modifiedAt = Date()
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false
    @Persisted(originProperty: "children")
    var parents: LinkingObjects<HotfixCollectionReviewSupported>
}

@objc(HotfixCollectionReviewSupported)
private final class HotfixCollectionReviewSupported: Object,
    ChangeMetadataRecordable {
    override class func shouldIncludeInDefaultSchema() -> Bool { false }
    @Persisted(primaryKey: true) var id = ""
    @Persisted var createdAt = Date()
    @Persisted var modifiedAt = Date()
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false
    @Persisted var names: List<String>
    @Persisted var scores: MutableSet<Int>
    @Persisted var urls: List<URL>
    @Persisted var children: List<HotfixCollectionReviewChild>
    @Persisted var relatedChildren: MutableSet<HotfixCollectionReviewChild>
    @Persisted var favoriteChild: HotfixCollectionReviewChild?
}

@objc(HotfixCollectionReviewObjectMap)
private final class HotfixCollectionReviewObjectMap: Object,
    ChangeMetadataRecordable {
    override class func shouldIncludeInDefaultSchema() -> Bool { false }
    @Persisted(primaryKey: true) var id = ""
    @Persisted var createdAt = Date()
    @Persisted var modifiedAt = Date()
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false
    @Persisted var children: Map<String, HotfixCollectionReviewChild?>
}

@objc(HotfixCollectionReviewAssets)
private final class HotfixCollectionReviewAssets: Object,
    ChangeMetadataRecordable {
    override class func shouldIncludeInDefaultSchema() -> Bool { false }
    @Persisted(primaryKey: true) var id = ""
    @Persisted var createdAt = Date()
    @Persisted var modifiedAt = Date()
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false
    @Persisted var text = ""
    @Persisted var number = 0
    @Persisted var payload = Data()
    @Persisted var optionalPayload: Data?
    @Persisted var payloadList: List<Data>
    @Persisted var integerValues: Map<String, Int>
}

@objc(HotfixCollectionReviewUnkeyed)
private final class HotfixCollectionReviewUnkeyed: Object {
    override class func shouldIncludeInDefaultSchema() -> Bool { false }
    @Persisted var payload = "retained-local-value"
}

@objc(HotfixCollectionReviewUnsupported)
private final class HotfixCollectionReviewUnsupported: Object,
    ChangeMetadataRecordable, SyncSkippablePropertiesModel {
    override class func shouldIncludeInDefaultSchema() -> Bool { false }
    @Persisted(primaryKey: true) var id = ""
    @Persisted var createdAt = Date()
    @Persisted var modifiedAt = Date()
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false
    @Persisted var selectedProperty = ""
    @Persisted var nullableStrings: List<String?>
    @Persisted var nullableIntegers: MutableSet<Int?>
    @Persisted var objectIdentifiers: List<ObjectId>
    @Persisted var identifierSet: MutableSet<ObjectId>
    @Persisted var externalIdentifier = ObjectId.generate()
    @Persisted var unkeyedTarget: HotfixCollectionReviewUnkeyed?
    @Persisted var unkeyedList: List<HotfixCollectionReviewUnkeyed>
    @Persisted var unkeyedSet: MutableSet<HotfixCollectionReviewUnkeyed>

    static let candidateProperties: Set<String> = [
        "nullableStrings", "nullableIntegers", "objectIdentifiers",
        "identifierSet", "externalIdentifier", "unkeyedTarget", "unkeyedList", "unkeyedSet",
    ]

    func skipSyncingProperties() -> Set<String>? {
        // Select one real Realm field per case without changing global schema
        // or depending on which property Realm enumerates first.
        Self.candidateProperties.subtracting([selectedProperty])
            .union(["selectedProperty"])
    }
}

@objc(HotfixContractNoSkipModel)
private final class HotfixContractNoSkipModel: Object,
    ChangeMetadataRecordable, BigSyncRecordContractProviding {
    override class func shouldIncludeInDefaultSchema() -> Bool { false }
    @Persisted(primaryKey: true) var id = ""
    @Persisted var createdAt = Date()
    @Persisted var modifiedAt = Date()
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false
    @Persisted var title = ""

    static var bigSyncRecordContract: BigSyncRecordContract {
        BigSyncRecordContract(policy: .independentFields, deletion: .physical)
    }
}

@objc(HotfixContractSkippedModel)
private final class HotfixContractSkippedModel: Object,
    ChangeMetadataRecordable, SyncSkippablePropertiesModel, BigSyncRecordContractProviding {
    override class func shouldIncludeInDefaultSchema() -> Bool { false }
    @Persisted(primaryKey: true) var id = ""
    @Persisted var createdAt = Date()
    @Persisted var modifiedAt = Date()
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false
    @Persisted var title = ""
    @Persisted var localOnlyNote = ""

    func skipSyncingProperties() -> Set<String>? {
        ["localOnlyNote"]
    }

    static var bigSyncRecordContract: BigSyncRecordContract {
        BigSyncRecordContract(policy: .independentFields, deletion: .physical)
    }
}

final class HotfixCollectionSafetyTests: XCTestCase {
    private final class TextAssetDelegate: RealmSwiftAdapterDelegate, RealmSwiftAdapterRecordProcessing {
        enum Event: Equatable {
            case merge(Data?, localText: String)
            case process
        }

        var events = [Event]()
        var acceptsRemoteChanges = true
        var processesTextAssets = true

        func realmSwiftAdapter(_ adapter: RealmSwiftAdapter, gotChanges changes: [String: Any],
                               object: Object) -> Bool {
            if let row = object as? HotfixCollectionReviewAssets {
                events.append(.merge(changes["text"] as? Data, localText: row.text))
            }
            return acceptsRemoteChanges
        }

        func shouldProcessPropertyBeforeUpload(propertyName: String, object: Object, record: CKRecord) -> Bool {
            true
        }

        func handlesAssetInCustomMerge(propertyName: String, recordType: String) -> Bool {
            recordType == HotfixCollectionReviewAssets.className() && propertyName == "text"
        }

        func shouldProcessPropertyInDownload(propertyName: String, object: Object, record: CKRecord) -> Bool {
            guard propertyName == "text", let row = object as? HotfixCollectionReviewAssets,
                  let asset = record[propertyName] as? CKAsset else { return true }
            events.append(.process)
            guard processesTextAssets, let url = asset.fileURL,
                  let text = try? String(contentsOf: url, encoding: .utf8) else { return true }
            row.text = text
            return false
        }
    }

    @BigSyncBackgroundActor
    private lazy var realmFixtureOwner = RealmAdapterFixtureOwner(testCase: self)

    @BigSyncBackgroundActor
    private func fixture() async throws -> (
        adapter: RealmSwiftAdapter, target: Realm, tracking: Realm
    ) {
        let nonce = UUID().uuidString
        var persistence = RealmSwiftAdapter.defaultPersistenceConfiguration()
        persistence.inMemoryIdentifier = "hotfix-collection-tracking-" + nonce
        var target = Realm.Configuration()
        target.inMemoryIdentifier = "hotfix-collection-target-" + nonce
        target.objectTypes = [
            HotfixCollectionReviewChild.self,
            HotfixCollectionReviewSupported.self,
            HotfixCollectionReviewObjectMap.self,
            HotfixCollectionReviewAssets.self,
            HotfixCollectionReviewUnsupported.self,
            HotfixCollectionReviewUnkeyed.self,
            BigSyncPendingMutation.self,
        ]
        let assetDirectory = FileManager.default.temporaryDirectory
            .appendingPathComponent("hotfix-collection-assets-" + nonce)
        realmFixtureOwner.ownDirectory(assetDirectory)
        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistence,
            targetRealmConfigurations: [target],
            excludedClassNames: [HotfixCollectionReviewUnkeyed.className()],
            recordZoneID: CKRecordZone.ID(
                zoneName: "hotfix-collection-review",
                ownerName: CKCurrentUserDefaultName
            ),
            logger: Logger(label: "HotfixCollectionSafetyTests"),
            startSetupTask: false,
            assetDirectoryURL: assetDirectory
        )
        realmFixtureOwner.own(adapter)
        try await adapter.resetSyncCaches()
        adapter.invalidateTokens()
        adapter.mergePolicy = .server
        return (
            adapter,
            try XCTUnwrap(adapter.realmProvider?.targetReaderRealms?.first),
            try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        )
    }

    private func inboundRecord(
        type: Object.Type, id: String, zone: CKRecordZone.ID
    ) -> CKRecord {
        let record = CKRecord(
            recordType: type.className(),
            recordID: CKRecord.ID(
                recordName: type.className() + "." + id,
                zoneID: zone
            )
        )
        let date = Date(timeIntervalSinceReferenceDate: 20_000)
        record["createdAt"] = date as CKRecordValue
        record["modifiedAt"] = date as CKRecordValue
        record["explicitlyModifiedAt"] = date as CKRecordValue
        record["isDeleted"] = false as CKRecordValue
        return record
    }

    private func assetRecord(id: String, zone: CKRecordZone.ID,
                             time: TimeInterval = 20_000) -> CKRecord {
        let record = CKRecord(recordType: HotfixCollectionReviewAssets.className(),
            recordID: .init(recordName: HotfixCollectionReviewAssets.className() + "." + id,
                            zoneID: zone))
        let date = Date(timeIntervalSinceReferenceDate: time)
        record["createdAt"] = Date(timeIntervalSinceReferenceDate: 10_000) as CKRecordValue
        record["modifiedAt"] = date as CKRecordValue
        record["explicitlyModifiedAt"] = date as CKRecordValue
        record["isDeleted"] = false as CKRecordValue
        record["text"] = "retained-text" as CKRecordValue
        record["number"] = 7 as CKRecordValue
        record["payload"] = Data([1, 2, 3]) as CKRecordValue
        return record
    }

    @BigSyncBackgroundActor
    private func assetFile(contents: Data = Data([4, 5, 6])) throws -> URL {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("hotfix-incoming-asset-" + UUID().uuidString)
        realmFixtureOwner.ownDirectory(directory)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        let url = directory.appendingPathComponent("payload")
        try contents.write(to: url)
        return url
    }

    @BigSyncBackgroundActor
    func testAssetInScalarFieldRejectsNewReceiverBeforeRealmAssignment() async throws {
        let fixture = try await fixture()
        let url = try assetFile()
        for field in ["text", "number", "isDeleted", "createdAt", "modifiedAt", "explicitlyModifiedAt"] {
            let record = assetRecord(id: "new-" + field, zone: fixture.adapter.recordZoneID)
            record[field] = CKAsset(fileURL: url)
            do {
                _ = try await fixture.adapter.saveChanges(in: [record], forceSave: true)
                XCTFail("An asset in \(field) must throw before Realm's typed setter")
            } catch let error as RealmSwiftRemoteRecordDecodingError {
                guard case .malformedField(let name, let property, _) = error else {
                    return XCTFail("Unexpected decoding error: \(error)")
                }
                XCTAssertEqual(name, record.recordID.recordName)
                XCTAssertEqual(property, field)
            }
        }
        fixture.target.refresh()
        fixture.tracking.refresh()
        XCTAssertTrue(fixture.target.objects(HotfixCollectionReviewAssets.self).isEmpty)
        XCTAssertTrue(fixture.target.objects(BigSyncPendingMutation.self).isEmpty)
        XCTAssertTrue(fixture.tracking.objects(SyncedEntity.self).isEmpty)
        XCTAssertTrue(fixture.tracking.objects(PendingRelationship.self).isEmpty)
    }

    @BigSyncBackgroundActor
    func testAssetInScalarFieldRollsBackExistingValueAndTracking() async throws {
        let fixture = try await fixture()
        let original = assetRecord(id: "existing", zone: fixture.adapter.recordZoneID)
        _ = try await fixture.adapter.saveChanges(in: [original], forceSave: true)
        fixture.target.refresh()
        let object = try XCTUnwrap(fixture.target.object(
            ofType: HotfixCollectionReviewAssets.self, forPrimaryKey: "existing"))
        let tracking = try XCTUnwrap(fixture.tracking.object(
            ofType: SyncedEntity.self, forPrimaryKey: original.recordID.recordName))
        let originalSystemFields = tracking.encodedRecord
        let originalFields = try BigSyncRecordFingerprint.fields(of: object)
        let url = try assetFile()
        for field in ["text", "number", "isDeleted", "createdAt", "modifiedAt", "explicitlyModifiedAt"] {
            let incoming = assetRecord(id: "existing", zone: fixture.adapter.recordZoneID, time: 30_000)
            incoming["text"] = "uncommitted-text" as CKRecordValue
            incoming[field] = CKAsset(fileURL: url)
            do {
                _ = try await fixture.adapter.saveChanges(in: [incoming], forceSave: true)
                XCTFail("An invalid scalar asset must roll back the entire target write")
            } catch is RealmSwiftRemoteRecordDecodingError { }
            fixture.target.refresh()
            fixture.tracking.refresh()
            XCTAssertEqual(try BigSyncRecordFingerprint.fields(of: object), originalFields)
            XCTAssertEqual(object.modifiedAt, Date(timeIntervalSinceReferenceDate: 20_000))
            XCTAssertEqual(object.explicitlyModifiedAt, Date(timeIntervalSinceReferenceDate: 20_000))
            XCTAssertEqual(tracking.encodedRecord, originalSystemFields)
            XCTAssertTrue(fixture.target.objects(BigSyncPendingMutation.self).isEmpty)
        }
    }

    @BigSyncBackgroundActor
    func testComparisonDecoderRejectsAssetInScalarField() async throws {
        let fixture = try await fixture()
        let url = try assetFile()
        for field in ["text", "number", "isDeleted", "createdAt", "modifiedAt", "explicitlyModifiedAt"] {
            let incoming = assetRecord(id: "comparison", zone: fixture.adapter.recordZoneID)
            incoming[field] = CKAsset(fileURL: url)
            XCTAssertThrowsError(try fixture.adapter.decodedComparisonObject(
                incoming, type: HotfixCollectionReviewAssets.self
            )) { error in
                guard let decoding = error as? RealmSwiftRemoteRecordDecodingError,
                      case .malformedField(_, let property, _) = decoding else {
                    return XCTFail("Unexpected decoding error: \(error)")
                }
                XCTAssertEqual(property, field)
            }
        }
    }

    @BigSyncBackgroundActor
    func testCustomMergeDistinguishesMissingFileFromIntentionalAssetClear() async throws {
        final class Delegate: RealmSwiftAdapterDelegate {
            var values = [Any]()
            func realmSwiftAdapter(_ adapter: RealmSwiftAdapter, gotChanges changes: [String: Any],
                                   object: Object) -> Bool {
                if let value = changes["optionalPayload"] { values.append(value) }
                return true
            }
        }
        let fixture = try await fixture()
        let zone = fixture.adapter.recordZoneID
        let initial = assetRecord(id: "delegate", zone: zone)
        let bytes = Data([7, 8, 9])
        initial["optionalPayload"] = bytes as CKRecordValue
        _ = try await fixture.adapter.saveChanges(in: [initial], forceSave: true)
        let delegate = Delegate()
        fixture.adapter.mergePolicy = .custom
        fixture.adapter.delegate = delegate
        let record = assetRecord(id: "delegate", zone: zone, time: 30_000)
        let url = try assetFile(contents: bytes)
        record["optionalPayload"] = CKAsset(fileURL: url.appendingPathExtension("absent"))
        do {
            _ = try await fixture.adapter.saveChanges(in: [record], forceSave: true)
            XCTFail("An unreadable asset must fail before conflict resolution")
        } catch RealmSwiftRemoteRecordDecodingError.malformedField(_, let property, _) {
            XCTAssertEqual(property, "optionalPayload")
        }
        fixture.target.refresh()
        let row = try XCTUnwrap(fixture.target.object(ofType: HotfixCollectionReviewAssets.self,
                                                     forPrimaryKey: "delegate"))
        XCTAssertEqual(row.optionalPayload, bytes)
        XCTAssertTrue(delegate.values.isEmpty)
        XCTAssertTrue(fixture.target.objects(BigSyncPendingMutation.self).isEmpty)

        record["optionalPayload"] = CKAsset(fileURL: url)
        _ = try await fixture.adapter.saveChanges(in: [record], forceSave: true)
        XCTAssertEqual(delegate.values.first as? Data, bytes)
        let wrongField = assetRecord(id: "delegate", zone: zone, time: 35_000)
        wrongField["text"] = CKAsset(fileURL: url)
        do {
            _ = try await fixture.adapter.saveChanges(in: [wrongField], forceSave: true)
            XCTFail("An asset in a non-Data field must fail before calling the delegate")
        } catch RealmSwiftRemoteRecordDecodingError.malformedField(_, let property, _) {
            XCTAssertEqual(property, "text")
        }
        let wrongListField = assetRecord(id: "delegate", zone: zone, time: 36_000)
        wrongListField["payloadList"] = CKAsset(fileURL: url)
        do {
            _ = try await fixture.adapter.saveChanges(in: [wrongListField], forceSave: true)
            XCTFail("An asset in a Data collection field must fail before calling the delegate")
        } catch RealmSwiftRemoteRecordDecodingError.malformedField(_, let property, _) {
            XCTAssertEqual(property, "payloadList")
        }
        XCTAssertEqual(delegate.values.count, 1)
        let clear = assetRecord(id: "delegate", zone: zone, time: 40_000)
        _ = try await fixture.adapter.saveChanges(in: [clear], forceSave: true)
        fixture.target.refresh()
        XCTAssertEqual(delegate.values.count, 2)
        XCTAssertTrue(delegate.values.last is NSNull)
        XCTAssertNil(row.optionalPayload)
    }

    @BigSyncBackgroundActor
    func testCustomMergeProcessesTextAssetsOnFirstImportAndAfterAcceptingUpdates() async throws {
        let fixture = try await fixture()
        let adapter = fixture.adapter
        let delegate = TextAssetDelegate()
        adapter.mergePolicy = .custom
        adapter.delegate = delegate
        adapter.recordProcessingDelegate = delegate

        let initial = assetRecord(id: "custom-text", zone: adapter.recordZoneID)
        initial["text"] = CKAsset(fileURL: try assetFile(contents: Data("first import".utf8)))
        _ = try await adapter.saveChanges(in: [initial], forceSave: true)
        fixture.target.refresh()
        let row = try XCTUnwrap(fixture.target.object(ofType: HotfixCollectionReviewAssets.self,
                                                     forPrimaryKey: "custom-text"))
        XCTAssertEqual(row.text, "first import")
        XCTAssertEqual(delegate.events, [.process])

        delegate.events = []
        let updateBytes = Data("accepted update".utf8)
        let update = assetRecord(id: row.id, zone: adapter.recordZoneID, time: 30_000)
        update["text"] = CKAsset(fileURL: try assetFile(contents: updateBytes))
        _ = try await adapter.saveChanges(in: [update], forceSave: true)
        fixture.target.refresh()
        XCTAssertEqual(row.text, "accepted update")
        XCTAssertEqual(delegate.events, [.merge(updateBytes, localText: "first import"), .process])

        delegate.events = []
        delegate.acceptsRemoteChanges = false
        let rejectedBytes = Data("rejected update".utf8)
        let rejected = assetRecord(id: row.id, zone: adapter.recordZoneID, time: 40_000)
        rejected["text"] = CKAsset(fileURL: try assetFile(contents: rejectedBytes))
        _ = try await adapter.saveChanges(in: [rejected], forceSave: true)
        fixture.target.refresh()
        XCTAssertEqual(row.text, "accepted update")
        XCTAssertEqual(delegate.events, [.merge(rejectedBytes, localText: "accepted update")])
    }

    @BigSyncBackgroundActor
    func testCustomMergeWithProcessingDelegateRejectsMissingAndUnhandledTextAssets() async throws {
        let fixture = try await fixture()
        let adapter = fixture.adapter
        let delegate = TextAssetDelegate()
        adapter.mergePolicy = .custom
        adapter.delegate = delegate
        adapter.recordProcessingDelegate = delegate

        let initial = assetRecord(id: "custom-text-validation", zone: adapter.recordZoneID)
        _ = try await adapter.saveChanges(in: [initial], forceSave: true)
        let assetBytes = Data("unhandled update".utf8)
        let url = try assetFile(contents: assetBytes)
        let update = assetRecord(id: "custom-text-validation", zone: adapter.recordZoneID, time: 30_000)
        update["text"] = CKAsset(fileURL: url.appendingPathExtension("absent"))
        do {
            _ = try await adapter.saveChanges(in: [update], forceSave: true)
            XCTFail("A missing file must fail before either delegate runs")
        } catch RealmSwiftRemoteRecordDecodingError.malformedField(_, let property, _) {
            XCTAssertEqual(property, "text")
        }
        XCTAssertTrue(delegate.events.isEmpty)

        // An unrelated decoder must not authorize a local journal entry
        // when the merge delegate would decline the malformed update.
        delegate.acceptsRemoteChanges = false
        for key in ["number", "payloadList"] {
            let malformed = assetRecord(id: "custom-text-validation", zone: adapter.recordZoneID, time: 30_000)
            malformed[key] = CKAsset(fileURL: url)
            do {
                _ = try await adapter.saveChanges(in: [malformed], forceSave: true)
                XCTFail("An undeclared asset must fail before conflict resolution")
            } catch RealmSwiftRemoteRecordDecodingError.malformedField(_, let property, _) {
                XCTAssertEqual(property, key)
            }
            XCTAssertTrue(delegate.events.isEmpty)
            fixture.target.refresh()
            XCTAssertTrue(fixture.target.objects(BigSyncPendingMutation.self).isEmpty)
        }

        delegate.acceptsRemoteChanges = true
        delegate.processesTextAssets = false
        update["text"] = CKAsset(fileURL: url)
        do {
            _ = try await adapter.saveChanges(in: [update], forceSave: true)
            XCTFail("An unhandled asset must fail default decoding for a String field")
        } catch RealmSwiftRemoteRecordDecodingError.malformedField(_, let property, _) {
            XCTAssertEqual(property, "text")
        }
        XCTAssertEqual(delegate.events, [.merge(assetBytes, localText: "retained-text"), .process])
        fixture.target.refresh()
        let row = try XCTUnwrap(fixture.target.object(ofType: HotfixCollectionReviewAssets.self,
                                                     forPrimaryKey: "custom-text-validation"))
        XCTAssertEqual(row.text, "retained-text")
        XCTAssertTrue(fixture.target.objects(BigSyncPendingMutation.self).isEmpty)
    }

    @BigSyncBackgroundActor
    func testDeferredRelationshipApplicationRetiresFenceOnlyWhenLinksChange() async throws {
        let fixture = try await fixture()
        let zone = fixture.adapter.recordZoneID
        let parentName = HotfixCollectionReviewSupported.className() + ".fence-parent"
        let childName = HotfixCollectionReviewChild.className() + ".fence-child"
        let parentRecord = CKRecord(
            recordType: HotfixCollectionReviewSupported.className(),
            recordID: .init(recordName: parentName, zoneID: zone)
        )
        parentRecord["favoriteChild"] = childName as CKRecordValue
        parentRecord["children"] = [childName] as CKRecordValue
        parentRecord["createdAt"] = Date(timeIntervalSinceReferenceDate: 100) as CKRecordValue
        parentRecord["modifiedAt"] = Date(timeIntervalSinceReferenceDate: 100) as CKRecordValue
        parentRecord["explicitlyModifiedAt"] = Date(timeIntervalSinceReferenceDate: 100) as CKRecordValue
        parentRecord["isDeleted"] = false as CKRecordValue
        _ = try await fixture.adapter.saveChanges(in: [parentRecord], forceSave: true)
        try await fixture.adapter.persistImportedChanges()

        let childRecord = CKRecord(
            recordType: HotfixCollectionReviewChild.className(),
            recordID: .init(recordName: childName, zoneID: zone)
        )
        childRecord["createdAt"] = Date(timeIntervalSinceReferenceDate: 100) as CKRecordValue
        childRecord["modifiedAt"] = Date(timeIntervalSinceReferenceDate: 100) as CKRecordValue
        childRecord["explicitlyModifiedAt"] = Date(timeIntervalSinceReferenceDate: 100) as CKRecordValue
        childRecord["isDeleted"] = false as CKRecordValue
        _ = try await fixture.adapter.saveChanges(in: [childRecord], forceSave: true)

        let parentFence = BigSyncInboundReplacementFence(in: fixture.target, recordNames: [parentName])
        let unrelatedFence = BigSyncInboundReplacementFence(in: fixture.target, recordNames: [parentName + "-other"])
        XCTAssertTrue(parentFence.isCurrent)
        let applied = try await fixture.adapter.persistImportedChangesReportingMutation()
        XCTAssertTrue(applied)
        XCTAssertFalse(parentFence.isCurrent)
        XCTAssertTrue(unrelatedFence.isCurrent)

        // Re-deliver the same links via tracking replay without changing them:
        // unchanged deferred relationship application must consume the rows
        // without retiring a fresh fence.
        let persistence = try XCTUnwrap(fixture.adapter.realmProvider?.persistenceRealm)
        let timestamp = Date(timeIntervalSinceReferenceDate: 100)
        try await persistence.asyncWrite {
            let syncedParent = try XCTUnwrap(persistence.object(ofType: SyncedEntity.self, forPrimaryKey: parentName))
            let replayOne = PendingRelationship()
            replayOne.relationshipName = "favoriteChild"
            replayOne.targetIdentifier = "fence-child"
            replayOne.expectedModifiedAt = timestamp
            replayOne.expectedExplicitlyModifiedAt = timestamp
            replayOne.forSyncedEntity = syncedParent
            persistence.add(replayOne)
            let replayList = PendingRelationship()
            replayList.relationshipName = "children"
            replayList.targetIdentifier = "fence-child"
            replayList.position = 0
            replayList.expectedModifiedAt = timestamp
            replayList.expectedExplicitlyModifiedAt = timestamp
            replayList.forSyncedEntity = syncedParent
            persistence.add(replayList)
        }
        let unchangedFence = BigSyncInboundReplacementFence(in: fixture.target, recordNames: [parentName])
        let reapplied = try await fixture.adapter.persistImportedChangesReportingMutation()
        XCTAssertFalse(reapplied)
        XCTAssertTrue(unchangedFence.isCurrent)
        persistence.refresh()
        XCTAssertTrue(persistence.objects(PendingRelationship.self).isEmpty)
    }

    @BigSyncBackgroundActor
    func testReadableDataAssetsDecodeAndMissingFilesRollBack() async throws {
        let fixture = try await fixture()
        let bytes = Data([4, 5, 6])
        let url = try assetFile(contents: bytes)
        let record = assetRecord(id: "data", zone: fixture.adapter.recordZoneID)
        record["payload"] = CKAsset(fileURL: url)
        record["optionalPayload"] = CKAsset(fileURL: url)
        _ = try await fixture.adapter.saveChanges(in: [record], forceSave: true)
        fixture.target.refresh()
        let object = try XCTUnwrap(fixture.target.object(
            ofType: HotfixCollectionReviewAssets.self, forPrimaryKey: "data"))
        XCTAssertEqual(object.payload, bytes)
        XCTAssertEqual(object.optionalPayload, bytes)
        let comparison = try fixture.adapter.decodedComparisonObject(record,
            type: HotfixCollectionReviewAssets.self)
        XCTAssertEqual(try BigSyncRecordFingerprint.fields(of: object),
                       try BigSyncRecordFingerprint.fields(of: comparison))
        try FileManager.default.removeItem(at: url)
        for field in ["payload", "optionalPayload"] {
            let missing = assetRecord(id: "data", zone: fixture.adapter.recordZoneID, time: 30_000)
            missing["text"] = "uncommitted-text" as CKRecordValue
            missing[field] = CKAsset(fileURL: url)
            do {
                _ = try await fixture.adapter.saveChanges(in: [missing], forceSave: true)
                XCTFail("Missing \(field) asset must retain the prior target")
            } catch let error as RealmSwiftRemoteRecordDecodingError {
                guard case .malformedField(_, let property, _) = error else {
                    return XCTFail("Unexpected decoding error: \(error)")
                }
                XCTAssertEqual(property, field)
            }
            fixture.target.refresh()
            XCTAssertEqual(object.payload, bytes)
            XCTAssertEqual(object.optionalPayload, bytes)
            XCTAssertEqual(object.text, "retained-text")
            XCTAssertEqual(object.modifiedAt, Date(timeIntervalSinceReferenceDate: 20_000))
            XCTAssertTrue(fixture.target.objects(BigSyncPendingMutation.self).isEmpty)
        }
    }

    @BigSyncBackgroundActor
    func testSharedTraversalSkipsUnsupportedFieldsAndBacklinksAndRetainsDeferredClears() async throws {
        let fixture = try await fixture()
        defer { fixture.adapter.invalidateTokens() }
        try assertTransportExclusionsAndDeferredClears(adapter: fixture.adapter)
    }

    @BigSyncBackgroundActor
    private func assertTransportExclusionsAndDeferredClears(adapter: RealmSwiftAdapter) throws {
        func record(for type: Object.Type) -> CKRecord {
            let record = CKRecord(recordType: type.className(), recordID: .init(
                recordName: type.className() + ".traversal", zoneID: adapter.recordZoneID
            ))
            let date = Date(timeIntervalSinceReferenceDate: 20_000)
            record["createdAt"] = date as CKRecordValue
            record["modifiedAt"] = date as CKRecordValue
            record["explicitlyModifiedAt"] = date as CKRecordValue
            record["isDeleted"] = false as CKRecordValue
            record["id"] = "untrusted-wire-id" as CKRecordValue
            return record
        }
        let skipped = HotfixCollectionReviewUnsupported()
        skipped.id = "admitted-id"
        let skippedRecord = record(for: HotfixCollectionReviewUnsupported.self)
        skippedRecord["selectedProperty"] = "unkeyedTarget" as CKRecordValue
        for field in HotfixCollectionReviewUnsupported.candidateProperties {
            skippedRecord[field] = "malformed-but-skipped" as CKRecordValue
        }
        let skippedRequests = try adapter.applyChanges(
            in: skippedRecord, to: skipped, syncedEntityID: skippedRecord.recordID.recordName,
            syncedEntityState: .synced, entityType: skippedRecord.recordType,
            isNewlyCreatedReceiver: false, acceptsServerSnapshot: true
        )
        let comparison = try XCTUnwrap(adapter.decodedComparisonObject(
            skippedRecord, type: HotfixCollectionReviewUnsupported.self
        ) as? HotfixCollectionReviewUnsupported)
        XCTAssertEqual(skipped.id, "admitted-id")
        XCTAssertEqual(comparison.id, "")
        XCTAssertEqual(skipped.selectedProperty, "")
        XCTAssertEqual(comparison.selectedProperty, "")
        XCTAssertTrue(skipped.nullableStrings.isEmpty)
        XCTAssertTrue(comparison.nullableStrings.isEmpty)
        XCTAssertNil(skipped.unkeyedTarget)
        XCTAssertNil(comparison.unkeyedTarget)
        XCTAssertTrue(skippedRequests.isEmpty)

        let child = HotfixCollectionReviewChild()
        let childRecord = record(for: HotfixCollectionReviewChild.self)
        childRecord["parents"] = "malformed-backlink" as CKRecordValue
        let backlinkRequests = try adapter.applyChanges(
            in: childRecord, to: child, syncedEntityID: childRecord.recordID.recordName,
            syncedEntityState: .synced, entityType: childRecord.recordType,
            isNewlyCreatedReceiver: true
        )
        _ = try adapter.decodedComparisonObject(childRecord, type: HotfixCollectionReviewChild.self)
        XCTAssertTrue(backlinkRequests.isEmpty)

        // Relationship-capable incoming apply still returns deferred intents;
        // it is deliberately outside scalar comparison capability admission.
        let parent = HotfixCollectionReviewSupported()
        parent.names.append("stale")
        parent.children.append(child)
        parent.relatedChildren.insert(child)
        let parentRecord = record(for: HotfixCollectionReviewSupported.self)
        let requests = try adapter.applyChanges(
            in: parentRecord, to: parent, syncedEntityID: parentRecord.recordID.recordName,
            syncedEntityState: .synced, entityType: parentRecord.recordType,
            isNewlyCreatedReceiver: false, acceptsServerSnapshot: true
        )
        XCTAssertTrue(parent.names.isEmpty)
        XCTAssertEqual(Set(requests.map(\.name)), ["children", "relatedChildren", "favoriteChild"])
        XCTAssertTrue(requests.allSatisfy {
            $0.targetIdentifiers.isEmpty && $0.syncedEntityID == parentRecord.recordID.recordName
        })
        XCTAssertEqual(parent.children.count, 1, "Materialization follows the existing deferred-relationship boundary")
        XCTAssertEqual(parent.relatedChildren.count, 1)
    }

#if DEBUG
    @BigSyncBackgroundActor
    func testSetupRechecksLinkOwnershipAfterWaitingForTrackingWriter() async throws {
        let nonce = UUID().uuidString
        var tracking = RealmSwiftAdapter.defaultPersistenceConfiguration()
        tracking.inMemoryIdentifier = "ownership-" + nonce
        let realm = try await Realm(configuration: tracking, actor: BigSyncBackgroundActor.shared)
        let target = Realm.Configuration(inMemoryIdentifier: "ownership-target-" + nonce, objectTypes: [
            HotfixCollectionReviewSupported.self, HotfixCollectionReviewChild.self, BigSyncPendingMutation.self
        ])
        let type = HotfixCollectionReviewSupported.className()
        let name = type + ".repaired"
        try realm.write {
            realm.add(SyncedEntity(entityType: "RetiredType", identifier: name,
                                   state: SyncedEntityState.synced.rawValue))
        }
        let adapter = RealmSwiftAdapter(persistenceRealmConfiguration: tracking,
            targetRealmConfigurations: [target], excludedClassNames: [],
            recordZoneID: .init(zoneName: "ownership-" + nonce),
            logger: Logger(label: "HotfixCollectionSafetyTests"), startSetupTask: false)
        realmFixtureOwner.own(adapter)
        adapter._testBeforeTrackingOwnershipWrite = { tracking in
            try tracking.write {
                let repaired = try XCTUnwrap(tracking.object(ofType: SyncedEntity.self, forPrimaryKey: name))
                repaired.entityType = type
                let stale = SyncedEntity(entityType: "Removed", identifier: "Removed.late",
                                         state: SyncedEntityState.synced.rawValue)
                tracking.add(stale)
                for parent in [repaired, stale] {
                    let link = PendingRelationship()
                    link.forSyncedEntity = parent
                    link.relationshipName = "children"
                    link.targetIdentifier = "child"
                    tracking.add(link)
                }
            }
        }
        defer { adapter._testBeforeTrackingOwnershipWrite = nil }
        try await adapter.unsetCancellation()
        realm.refresh()
        XCTAssertEqual(Array(realm.objects(SyncedEntity.self).map(\.identifier)), [name])
        let links = realm.objects(PendingRelationship.self)
        XCTAssertEqual(links.count, 1)
        XCTAssertEqual(links.first?.forSyncedEntity?.identifier, name)
    }
#endif

    @BigSyncBackgroundActor
    func testUnpositionedLinksSurviveTrackingSchemaEightReopen() async throws {
        let nonce = UUID().uuidString
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(nonce, isDirectory: true)
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: false)
        realmFixtureOwner.ownDirectory(root)
        let url = root.appendingPathComponent("tracking.realm")
        let type = HotfixCollectionReviewSupported.className()
        try autoreleasepool {
            let legacy = try Realm(configuration: Realm.Configuration(fileURL: url, schemaVersion: 8,
                objectTypes: [SyncedEntity.self, HotfixLegacyUnpositionedLink.self]))
            try legacy.write {
                let owner = SyncedEntity(entityType: type, identifier: type + ".parent",
                                         state: SyncedEntityState.synced.rawValue)
                legacy.add(owner)
                for field in ["children", "relatedChildren"] {
                    for id in ["second", "first"] {
                        let link = HotfixLegacyUnpositionedLink()
                        link.forSyncedEntity = owner
                        link.relationshipName = field
                        link.targetIdentifier = id
                        legacy.add(link)
                    }
                }
            }
        }

        var persistence = RealmSwiftAdapter.defaultPersistenceConfiguration()
        persistence.fileURL = url
        let config = Realm.Configuration(inMemoryIdentifier: "legacy-links-" + nonce, objectTypes: [
            HotfixCollectionReviewSupported.self, HotfixCollectionReviewChild.self, BigSyncPendingMutation.self
        ])
        let adapter = RealmSwiftAdapter(persistenceRealmConfiguration: persistence,
            targetRealmConfigurations: [config], excludedClassNames: [],
            recordZoneID: .init(zoneName: nonce), logger: Logger(label: "HotfixCollectionSafetyTests"),
            startSetupTask: false, assetDirectoryURL: root.appendingPathComponent("assets"))
        realmFixtureOwner.own(adapter)
        try await adapter.unsetCancellation()
        let target = try XCTUnwrap(adapter.realmProvider?.targetReaderRealms?.first)
        let tracking = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        let migrated = tracking.objects(PendingRelationship.self)
        XCTAssertEqual(migrated.count, 4)
        XCTAssertTrue(migrated.allSatisfy { $0.position == 0 })
        let parent = HotfixCollectionReviewSupported()
        parent.id = "parent"
        try target.write {
            target.add(parent)
            for id in ["first", "second"] {
                let child = HotfixCollectionReviewChild()
                child.id = id
                target.add(child)
            }
        }
        try await adapter.persistImportedChanges()
        XCTAssertEqual(Array(parent.children.map(\.id)), ["second", "first"])
        XCTAssertEqual(Set(parent.relatedChildren.map(\.id)), ["first", "second"])
        XCTAssertTrue(migrated.isEmpty)
    }

    @BigSyncBackgroundActor
    func testReplayRetainsLegacyMapAndBacklinkIntentsWithoutAssigningThem() async throws {
        let f = try await fixture()
        let child = HotfixCollectionReviewChild()
        child.id = "stored-child"
        let parent = HotfixCollectionReviewSupported()
        parent.id = "parent"
        parent.children.append(child)
        let map = HotfixCollectionReviewObjectMap()
        map.id = "map"
        try f.target.write {
            f.target.add(parent)
            f.target.add(map)
            map.children["keep"] = child
        }
        var requests = [PendingRelationshipRequest]()
        try f.tracking.write {
            for (type, id, field, ids) in [
                (HotfixCollectionReviewObjectMap.className(), map.id, "children", [child.id]),
                (HotfixCollectionReviewChild.className(), child.id, "parents", [parent.id])
            ] {
                let name = type + "." + id
                f.tracking.add(SyncedEntity(entityType: type, identifier: name,
                                           state: SyncedEntityState.synced.rawValue))
                requests.append(.init(name: field, syncedEntityID: name, targetIdentifiers: ids,
                    sourceRecordChangeTag: nil, expectedModifiedAt: nil, expectedExplicitlyModifiedAt: nil))
            }
        }
        try await f.adapter.persistPendingRelationships(requests)
        let changed = try await f.adapter.persistImportedChangesReportingMutation()
        XCTAssertFalse(changed)
        XCTAssertEqual(map.children["keep"]??.id, child.id)
        XCTAssertEqual(child.parents.first?.id, parent.id)
        XCTAssertEqual(f.tracking.objects(PendingRelationship.self).count, 2)
    }

    @BigSyncBackgroundActor
    func testReplayRejectsPartialAndAmbiguousGroupsUntilReplaced() async throws {
        let f = try await fixture()
        let parent = HotfixCollectionReviewSupported()
        parent.id = "recover"
        let first = HotfixCollectionReviewChild(), second = HotfixCollectionReviewChild()
        first.id = "one"
        second.id = "two"
        parent.children.append(first)
        parent.relatedChildren.insert(first)
        parent.favoriteChild = first
        try f.target.write {
            f.target.add(parent)
            f.target.add(second)
        }
        let type = HotfixCollectionReviewSupported.className()
        let name = type + "." + parent.id
        try f.tracking.write {
            f.tracking.add(SyncedEntity(entityType: type, identifier: name, state: SyncedEntityState.synced.rawValue))
        }
        func request(_ field: String, _ targets: [String]) -> PendingRelationshipRequest {
            .init(name: field, syncedEntityID: name, targetIdentifiers: targets,
                  sourceRecordChangeTag: nil, expectedModifiedAt: nil, expectedExplicitlyModifiedAt: nil)
        }
        let fields = ["children", "relatedChildren", "favoriteChild"]
        try await f.adapter.persistPendingRelationships(fields.map { request($0, [second.id, first.id]) })
        try f.tracking.write {
            let rows = f.tracking.objects(PendingRelationship.self)
            try XCTUnwrap(rows.filter("relationshipName == 'children' AND position == 1").first).position = 2
            try XCTUnwrap(rows.filter("relationshipName == 'relatedChildren' AND position == 1").first).targetIdentifier = nil
        }
        let applied = try await f.adapter.persistImportedChangesReportingMutation()
        XCTAssertFalse(applied)
        XCTAssertEqual(Array(parent.children.map(\.id)), [first.id])
        XCTAssertEqual(parent.relatedChildren.count, 1)
        XCTAssertTrue(parent.relatedChildren.contains(first))
        XCTAssertEqual(parent.favoriteChild?.id, first.id)
        XCTAssertEqual(f.tracking.objects(PendingRelationship.self).count, 6)
        // A stale first tag must not discard a different generation behind it.
        try await f.adapter.persistPendingRelationships([request("children", [second.id, first.id])])
        try f.tracking.write {
            let rows = f.tracking.objects(PendingRelationship.self)
            try XCTUnwrap(rows.filter("relationshipName == 'children' AND position == 0").first)
                .sourceRecordChangeTag = "superseded"
        }
        try await f.adapter.persistImportedChanges()
        XCTAssertEqual(f.tracking.objects(PendingRelationship.self).count, 6)
        XCTAssertEqual(Array(parent.children.map(\.id)), [first.id])
        try await f.adapter.persistPendingRelationships(fields.map { request($0, [second.id]) })
        let repaired = try await f.adapter.persistImportedChangesReportingMutation()
        XCTAssertTrue(repaired)
        XCTAssertEqual(Array(parent.children.map(\.id)), [second.id])
        XCTAssertTrue(parent.relatedChildren.contains(second))
        XCTAssertEqual(parent.favoriteChild?.id, second.id)
        XCTAssertTrue(f.tracking.objects(PendingRelationship.self).isEmpty)
    }

    @BigSyncBackgroundActor
    func testAbsentObjectMapRejectsNewReceiverWithoutDeferredToOneIntent()
        async throws {
        let fixture = try await fixture()
        let record = inboundRecord(
            type: HotfixCollectionReviewObjectMap.self, id: "new-map",
            zone: fixture.adapter.recordZoneID
        )
        do {
            _ = try await fixture.adapter.saveChanges(in: [record], forceSave: true)
            XCTFail("An absent object map must not be admitted as a to-one clear")
        } catch let error as RealmSwiftRemoteRecordDecodingError {
            guard case .malformedField(_, let property, _) = error else {
                return XCTFail("Unexpected decoding error: \(error)")
            }
            XCTAssertEqual(property, "children")
        }
        fixture.target.refresh()
        fixture.tracking.refresh()
        XCTAssertNil(fixture.target.object(
            ofType: HotfixCollectionReviewObjectMap.self, forPrimaryKey: "new-map"
        ))
        XCTAssertTrue(fixture.target.objects(BigSyncPendingMutation.self).isEmpty)
        XCTAssertTrue(fixture.tracking.objects(PendingRelationship.self).isEmpty)
    }

    @BigSyncBackgroundActor
    func testAbsentObjectMapRejectsUpdateAndRollsBackOtherFields() async throws {
        let fixture = try await fixture()
        let child = HotfixCollectionReviewChild()
        child.id = "retained-child"
        let parent = HotfixCollectionReviewObjectMap()
        parent.id = "retained-map"
        let originalDate = Date(timeIntervalSinceReferenceDate: 10_000)
        parent.createdAt = originalDate
        parent.modifiedAt = originalDate
        try await fixture.target.asyncWrite {
            fixture.target.add(child)
            fixture.target.add(parent)
            parent.children["first"] = child
        }
        let record = inboundRecord(
            type: HotfixCollectionReviewObjectMap.self, id: parent.id,
            zone: fixture.adapter.recordZoneID
        )
        do {
            _ = try await fixture.adapter.saveChanges(in: [record], forceSave: true)
            XCTFail("Unsupported map update must roll back")
        } catch let error as RealmSwiftRemoteRecordDecodingError {
            guard case .malformedField(_, let property, _) = error else {
                return XCTFail("Unexpected decoding error: \(error)")
            }
            XCTAssertEqual(property, "children")
        }
        fixture.target.refresh()
        fixture.tracking.refresh()
        XCTAssertEqual(parent.children["first"]??.id, child.id)
        XCTAssertEqual(parent.modifiedAt, originalDate)
        XCTAssertNil(parent.explicitlyModifiedAt)
        XCTAssertTrue(fixture.target.objects(BigSyncPendingMutation.self).isEmpty)
        XCTAssertTrue(fixture.tracking.objects(PendingRelationship.self).isEmpty)
    }

    @BigSyncBackgroundActor
    func testPresentObjectMapStillRejectsRatherThanInventingWireFormat()
        async throws {
        let fixture = try await fixture()
        let record = inboundRecord(
            type: HotfixCollectionReviewObjectMap.self, id: "present-map",
            zone: fixture.adapter.recordZoneID
        )
        record["children"] = try PropertyListSerialization.data(
            fromPropertyList: [String: String](), format: .binary, options: 0
        ) as CKRecordValue
        do {
            _ = try await fixture.adapter.saveChanges(in: [record], forceSave: true)
            XCTFail("Empty encoded object maps remain unsupported")
        } catch is RealmSwiftRemoteRecordDecodingError {
        }
        fixture.target.refresh()
        XCTAssertNil(fixture.target.object(
            ofType: HotfixCollectionReviewObjectMap.self,
            forPrimaryKey: "present-map"
        ))
    }

    @BigSyncBackgroundActor
    func testInvalidScalarMapKeysRollBackInboundRecord() async throws {
        let fixture = try await fixture()
        func encodedMap(_ values: [String: Int]) throws -> Data {
            try PropertyListSerialization.data(fromPropertyList: values, format: .binary, options: 0)
        }

        let original = assetRecord(id: "map-key", zone: fixture.adapter.recordZoneID)
        original["integerValues"] = try encodedMap(["retained": 4]) as CKRecordValue
        _ = try await fixture.adapter.saveChanges(in: [original], forceSave: true)
        try await fixture.adapter.persistImportedChanges()
        fixture.target.refresh()
        fixture.tracking.refresh()
        let object = try XCTUnwrap(fixture.target.object(
            ofType: HotfixCollectionReviewAssets.self, forPrimaryKey: "map-key"
        ))
        let acceptedRecord = try XCTUnwrap(fixture.tracking.object(
            ofType: SyncedEntity.self, forPrimaryKey: original.recordID.recordName
        )?.encodedRecord)

        for key in ["invalid.key", "$invalid", "invalid.\u{0301}key"] {
            let update = assetRecord(id: "map-key", zone: fixture.adapter.recordZoneID, time: 30_000)
            update["integerValues"] = try encodedMap(["valid": 8, key: 9]) as CKRecordValue
            update["text"] = "uncommitted-text" as CKRecordValue
            do {
                _ = try await fixture.adapter.saveChanges(in: [update], forceSave: true)
                XCTFail("Invalid Realm map key must reject the inbound record")
            } catch let error as RealmSwiftRemoteRecordDecodingError {
                guard case .malformedField(_, let property, _) = error else {
                    return XCTFail("Unexpected decoding error: \(error)")
                }
                XCTAssertEqual(property, "integerValues")
            }
            fixture.target.refresh()
            fixture.tracking.refresh()
            XCTAssertEqual(object.integerValues.count, 1)
            XCTAssertEqual(object.integerValues["retained"], 4)
            XCTAssertEqual(object.text, "retained-text")
            XCTAssertEqual(object.modifiedAt, Date(timeIntervalSinceReferenceDate: 20_000))
            XCTAssertTrue(fixture.target.objects(BigSyncPendingMutation.self).isEmpty)
            XCTAssertEqual(fixture.tracking.object(
                ofType: SyncedEntity.self, forPrimaryKey: original.recordID.recordName
            )?.encodedRecord, acceptedRecord)
        }
    }

    @BigSyncBackgroundActor
    func testAbsentUnsupportedCollectionsRejectWithoutClearingLocalValues() async throws {
        let fixture = try await fixture()
        let originalDate = Date(timeIntervalSinceReferenceDate: 10_000)
        let identifier = ObjectId.generate()
        for field in ["nullableStrings", "nullableIntegers", "objectIdentifiers", "identifierSet"] {
            let object = HotfixCollectionReviewUnsupported()
            object.id = field
            object.selectedProperty = field
            object.createdAt = originalDate
            object.modifiedAt = originalDate
            object.nullableStrings.append(objectsIn: ["retained", nil])
            object.nullableIntegers.insert(nil)
            object.objectIdentifiers.append(identifier)
            object.identifierSet.insert(identifier)
            try await fixture.target.asyncWrite { fixture.target.add(object) }

            let record = inboundRecord(
                type: HotfixCollectionReviewUnsupported.self, id: object.id,
                zone: fixture.adapter.recordZoneID
            )
            do {
                _ = try await fixture.adapter.saveChanges(in: [record], forceSave: true)
                XCTFail("An absent unsupported collection must reject the inbound record")
            } catch let error as RealmSwiftRemoteRecordDecodingError {
                guard case .malformedField(_, let property, _) = error else {
                    return XCTFail("Unexpected decoding error: \(error)")
                }
                XCTAssertEqual(property, field)
            }
            fixture.target.refresh()
            fixture.tracking.refresh()
            XCTAssertEqual(Array(object.nullableStrings), ["retained", nil])
            XCTAssertTrue(object.nullableIntegers.contains(nil))
            XCTAssertEqual(Array(object.objectIdentifiers), [identifier])
            XCTAssertTrue(object.identifierSet.contains(identifier))
            XCTAssertEqual(object.modifiedAt, originalDate)
            XCTAssertTrue(fixture.target.objects(BigSyncPendingMutation.self).isEmpty)
            XCTAssertNil(fixture.tracking.object(
                ofType: SyncedEntity.self, forPrimaryKey: record.recordID.recordName
            ))
        }
    }

    @BigSyncBackgroundActor
    func testNullableCollectionCannotEnterContractPayload() throws {
        let object = HotfixCollectionReviewUnsupported()
        object.id = "nullable-contract"
        object.selectedProperty = "nullableStrings"
        let zone = CKRecordZone.ID(
            zoneName: "hotfix-collection-review", ownerName: CKCurrentUserDefaultName
        )
        let template = inboundRecord(
            type: HotfixCollectionReviewUnsupported.self, id: object.id, zone: zone
        )
        let originalDate = template["createdAt"] as? Date

        XCTAssertThrowsError(try BigSyncRecordPayload.record(
            from: object, recordID: template.recordID, template: template
        )) { error in
            guard let failure = error as? BigSyncRecordRebaseError,
                  case .unsupportedField("nullableStrings") = failure else {
                return XCTFail("Unexpected payload error: \(error)")
            }
        }
        XCTAssertEqual(template["createdAt"] as? Date, originalDate)
    }

    @BigSyncBackgroundActor
    func testAbsentSupportedCollectionsClearManagedValues() async throws {
        let fixture = try await fixture()
        let object = HotfixCollectionReviewSupported()
        object.id = "supported-clear"
        object.names.append("stale")
        object.scores.insert(5)
        object.urls.append(try XCTUnwrap(URL(string: "https://example.invalid/stale")))
        try await fixture.target.asyncWrite { fixture.target.add(object) }

        let record = inboundRecord(
            type: HotfixCollectionReviewSupported.self, id: object.id,
            zone: fixture.adapter.recordZoneID
        )
        _ = try await fixture.adapter.saveChanges(in: [record], forceSave: true)
        fixture.target.refresh()
        XCTAssertTrue(object.names.isEmpty)
        XCTAssertTrue(object.scores.isEmpty)
        XCTAssertTrue(object.urls.isEmpty)
    }

    @BigSyncBackgroundActor
    func testEmptyRelationshipIdentifierCannotBeUploaded() async throws {
        for field in ["favoriteChild", "children", "relatedChildren"] {
            let fixture = try await fixture()
            let child = HotfixCollectionReviewChild()
            let parent = HotfixCollectionReviewSupported()
            parent.id = "empty-target"
            switch field {
            case "favoriteChild":
                parent.favoriteChild = child
            case "children":
                parent.children.append(child)
            default:
                parent.relatedChildren.insert(child)
            }
            try await fixture.target.asyncWrite {
                fixture.target.add(parent)
                parent.refreshChangeMetadata(explicitlyModified: true)
            }
            let name = parent.objectSchema.className + "." + parent.id
            let generation = try XCTUnwrap(fixture.target.object(
                ofType: BigSyncPendingMutation.self, forPrimaryKey: name
            )?.generation)
            try await fixture.adapter.didFinishImport()

            do {
                _ = try await fixture.adapter.preparedRecordsToUpload(
                    limit: 10, restrictedToEntityType: HotfixCollectionReviewSupported.className()
                )
                XCTFail("An empty target identifier must reject upload preparation")
            } catch let error as RealmSwiftAdapterError {
                guard case .unsupportedUploadProperty(_, let property) = error else {
                    return XCTFail("Unexpected upload error: \(error)")
                }
                XCTAssertEqual(property, field)
            }
            fixture.target.refresh()
            fixture.tracking.refresh()
            XCTAssertEqual(fixture.target.object(
                ofType: BigSyncPendingMutation.self, forPrimaryKey: name
            )?.generation, generation)
            XCTAssertEqual(fixture.tracking.object(
                ofType: SyncedEntity.self, forPrimaryKey: name
            )?.pendingGeneration, generation)
        }
    }

    @BigSyncBackgroundActor
    private func assertUnsupportedUploadRetainsJournal(_ property: String)
        async throws {
        let fixture = try await fixture()
        let object = HotfixCollectionReviewUnsupported()
        object.id = "unsupported-" + property
        object.selectedProperty = property
        object.nullableStrings.append(objectsIn: ["first", nil, "last"])
        object.nullableIntegers.insert(7)
        object.nullableIntegers.insert(nil)
        let objectID = ObjectId.generate()
        object.objectIdentifiers.append(objectID)
        object.identifierSet.insert(objectID)
        object.unkeyedTarget = HotfixCollectionReviewUnkeyed()
        object.unkeyedList.append(HotfixCollectionReviewUnkeyed())
        object.unkeyedSet.insert(HotfixCollectionReviewUnkeyed())
        let authoredAt = Date(timeIntervalSinceReferenceDate: 30_000)
        try await fixture.target.asyncWrite {
            fixture.target.add(object)
            object.refreshChangeMetadata(explicitlyModified: true, at: authoredAt)
        }
        let recordName = HotfixCollectionReviewUnsupported.className() + "." + object.id
        let generation = try XCTUnwrap(fixture.target.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: recordName
        )?.generation)
        try await fixture.adapter.didFinishImport()
        do {
            _ = try await fixture.adapter.preparedRecordsToUpload(
                limit: 10,
                restrictedToEntityType: HotfixCollectionReviewUnsupported.className()
            )
            XCTFail("Unsupported field \(property) must not yield an acknowledgeable record")
        } catch let error as RealmSwiftAdapterError {
            guard case .unsupportedUploadProperty(let entityType, let name) = error else {
                return XCTFail("Unexpected upload error: \(error)")
            }
            XCTAssertEqual(entityType, HotfixCollectionReviewUnsupported.className())
            XCTAssertEqual(name, property)
        }
        fixture.target.refresh()
        fixture.tracking.refresh()
        XCTAssertEqual(fixture.target.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: recordName
        )?.generation, generation)
        XCTAssertEqual(fixture.tracking.object(
            ofType: SyncedEntity.self, forPrimaryKey: recordName
        )?.pendingGeneration, generation)
        XCTAssertEqual(Array(object.nullableStrings), ["first", nil, "last"])
        XCTAssertTrue(object.nullableIntegers.contains(nil))
        XCTAssertEqual(Array(object.objectIdentifiers), [objectID])
        XCTAssertTrue(object.identifierSet.contains(objectID))
        XCTAssertEqual(object.unkeyedTarget?.payload, "retained-local-value")
        XCTAssertEqual(object.explicitlyModifiedAt, authoredAt)
    }

    @BigSyncBackgroundActor
    func testNullableListCannotSilentlyBecomeAnAbsentField() async throws {
        try await assertUnsupportedUploadRetainsJournal("nullableStrings")
    }

    @BigSyncBackgroundActor
    func testNullableSetCannotSilentlyBecomeAnAbsentField() async throws {
        try await assertUnsupportedUploadRetainsJournal("nullableIntegers")
    }

    @BigSyncBackgroundActor
    func testUnsupportedListElementCannotBeAcknowledged() async throws {
        try await assertUnsupportedUploadRetainsJournal("objectIdentifiers")
    }

    @BigSyncBackgroundActor
    func testUnsupportedSetElementCannotBeAcknowledged() async throws {
        try await assertUnsupportedUploadRetainsJournal("identifierSet")
    }

    @BigSyncBackgroundActor
    func testUnsupportedScalarAndUnkeyedRelationshipCannotBeAcknowledged() async throws {
        try await assertUnsupportedUploadRetainsJournal("externalIdentifier")
        try await assertUnsupportedUploadRetainsJournal("unkeyedTarget")
        try await assertUnsupportedUploadRetainsJournal("unkeyedList")
        try await assertUnsupportedUploadRetainsJournal("unkeyedSet")
    }

    @BigSyncBackgroundActor
    func testIdentityRejectsEmptyKeysAndInvalidatedObjects() async throws {
        let fixture = try await fixture()
        let row = HotfixCollectionReviewChild()
        XCTAssertNil(BigSyncRecordIdentity.recordName(for: row))
        row.id = "valid"
        try fixture.target.write { fixture.target.add(row) }
        XCTAssertEqual(BigSyncRecordIdentity.recordName(for: row), HotfixCollectionReviewChild.className() + ".valid")
        try fixture.target.write { fixture.target.delete(row) }
        XCTAssertNil(BigSyncRecordIdentity.recordName(for: row))
    }

    @BigSyncBackgroundActor
    func testUnkeyedLinksCannotCompareEqualOrCrashAnAudit() async throws {
        let fixture = try await fixture()
        let parent = HotfixCollectionReviewUnsupported()
        parent.id = "unkeyed"
        let target = HotfixCollectionReviewUnkeyed()
        parent.unkeyedList.append(target)
        parent.unkeyedSet.insert(target)
        let record = inboundRecord(type: HotfixCollectionReviewUnsupported.self, id: parent.id,
                                   zone: fixture.adapter.recordZoneID)
        for field in ["unkeyedList", "unkeyedSet"] {
            parent.selectedProperty = field
            record[field] = ["HotfixCollectionReviewUnkeyed.fake"] as CKRecordValue
            XCTAssertTrue(fixture.adapter.serverDifferencePropertyNames(record: record, object: parent).contains(field))
        }
    }

    @BigSyncBackgroundActor
    func testRelationshipDecoderPreservesOpaqueSuffixAndRejectsAnInvalidTailAtomically() async throws {
        let f = try await fixture()
        let row = HotfixCollectionReviewSupported()
        let type = HotfixCollectionReviewChild.className()
        let record = inboundRecord(type: HotfixCollectionReviewSupported.self, id: "opaque",
                                   zone: f.adapter.recordZoneID)
        let ids = ["a.b", "\u{0301}leading", "a.b"]
        let names = ids.map { type + "." + $0 }
        for key in ["children", "relatedChildren"] {
            let field = try XCTUnwrap(row.objectSchema.properties.first { $0.name == key })
            var pending = [PendingRelationshipRequest]()
            record[key] = names as CKRecordValue
            try f.adapter.applyChange(property: field, record: record, object: row,
                syncedEntityIdentifier: record.recordID.recordName, pendingRelationships: &pending)
            XCTAssertEqual(try XCTUnwrap(pending.first).targetIdentifiers.map { Data($0.utf8) },
                           ids.map { Data($0.utf8) })
            record[key] = (names + [type + "."]) as CKRecordValue
            XCTAssertThrowsError(try f.adapter.applyChange(property: field, record: record, object: row,
                syncedEntityIdentifier: record.recordID.recordName, pendingRelationships: &pending))
            XCTAssertEqual(pending.count, 1)
        }
        XCTAssertNil(f.adapter.getObjectIdentifier(stringObjectId: "", entityType: type))
        XCTAssertNil(objectIdentifier(fromCloudKitRecordName: "e\u{0301}.key", expectedEntityType: "\u{00E9}"))
    }

    @BigSyncBackgroundActor
    func testLegacyReferencesRespectZoneOrderAndSetMembership() async throws {
        let adapter = try await fixture().adapter
        let parent = HotfixCollectionReviewSupported()
        parent.id = "references"
        let a = HotfixCollectionReviewChild()
        a.id = "a"
        let b = HotfixCollectionReviewChild()
        b.id = "b"
        parent.children.append(objectsIn: [a, b, a])
        parent.relatedChildren.insert(a)
        parent.relatedChildren.insert(b)
        let record = inboundRecord(type: HotfixCollectionReviewSupported.self, id: parent.id,
                                   zone: adapter.recordZoneID)
        parent.createdAt = try XCTUnwrap(record["createdAt"] as? Date)
        parent.modifiedAt = parent.createdAt
        parent.explicitlyModifiedAt = parent.createdAt
        func reference(_ child: HotfixCollectionReviewChild, zone: CKRecordZone.ID? = nil) -> CKRecord.Reference {
            .init(recordID: .init(recordName: HotfixCollectionReviewChild.className() + "." + child.id,
                                  zoneID: zone ?? adapter.recordZoneID), action: .none)
        }
        let first = reference(a)
        let second = reference(b)
        record["children"] = [first, second, first] as CKRecordValue
        record["relatedChildren"] = [second, first, first] as CKRecordValue
        XCTAssertEqual(adapter.serverDifferencePropertyNames(record: record, object: parent), [])
        for changed in [[first, second], [first, first, second]] {
            record["children"] = changed as CKRecordValue
            XCTAssertEqual(adapter.serverDifferencePropertyNames(record: record, object: parent), ["children"])
        }
        let foreign = reference(a, zone: .init(zoneName: "foreign"))
        record["children"] = [first, second, foreign] as CKRecordValue
        record["relatedChildren"] = [second, foreign] as CKRecordValue
        XCTAssertEqual(Set(adapter.serverDifferencePropertyNames(record: record, object: parent)),
                       ["children", "relatedChildren"])
    }

    @BigSyncBackgroundActor
    func testSupportedCollectionsAndBacklinksRetainExistingTransport() async throws {
        let fixture = try await fixture()
        let child = HotfixCollectionReviewChild()
        child.id = "live-child"
        let deletedChild = HotfixCollectionReviewChild()
        deletedChild.id = "deleted-child"
        deletedChild.isDeleted = true
        let parent = HotfixCollectionReviewSupported()
        parent.id = "supported-parent"
        parent.names.append(objectsIn: ["second", "first", "second"])
        parent.scores.insert(4)
        parent.scores.insert(9)
        let url = try XCTUnwrap(URL(string: "https://example.invalid/reading?a=1"))
        parent.urls.append(url)
        parent.children.append(objectsIn: [child, deletedChild, child])
        parent.relatedChildren.insert(child)
        parent.relatedChildren.insert(deletedChild)
        try await fixture.target.asyncWrite {
            fixture.target.add(parent)
            parent.refreshChangeMetadata(explicitlyModified: true)
            child.refreshChangeMetadata(explicitlyModified: true)
        }
        try await fixture.adapter.didFinishImport()
        let batch = try await fixture.adapter.prepareUploadBatch(limit: 20)
        let parentName = HotfixCollectionReviewSupported.className() + "." + parent.id
        let childName = HotfixCollectionReviewChild.className() + "." + child.id
        let uploadedParent = try XCTUnwrap(batch.records.first {
            $0.recordID.recordName == parentName
        })
        let uploadedChild = try XCTUnwrap(batch.records.first {
            $0.recordID.recordName == childName
        })
        XCTAssertEqual(uploadedParent["names"] as? [String], ["second", "first", "second"])
        XCTAssertEqual(Set(try XCTUnwrap(uploadedParent["scores"] as? [Int])), [4, 9])
        XCTAssertEqual(uploadedParent["urls"] as? [String], [url.absoluteString])
        XCTAssertEqual(uploadedParent["children"] as? [String], [childName, childName])
        XCTAssertEqual(uploadedParent["relatedChildren"] as? [String], [childName])
        XCTAssertNil(uploadedChild["parents"], "Derived backlinks must not block upload")
        XCTAssertEqual(fixture.adapter.serverDifferencePropertyNames(record: uploadedParent, object: parent), [])
        XCTAssertEqual(fixture.adapter.serverDifferencePropertyNames(record: uploadedChild, object: child), [])
        try await fixture.adapter.acknowledgeUploadedRecords(batch.records, from: batch)
        try await fixture.target.asyncWrite {
            parent.names.removeAll()
            parent.scores.removeAll()
            parent.urls.removeAll()
            parent.children.removeAll()
            parent.relatedChildren.removeAll()
            parent.children.append(deletedChild)
            parent.relatedChildren.insert(deletedChild)
            parent.favoriteChild = deletedChild
            parent.refreshChangeMetadata(explicitlyModified: true)
        }
        try await fixture.adapter.didFinishImport()
        let cleared = try await fixture.adapter.prepareUploadBatch(limit: 20)
        let clearedParent = try XCTUnwrap(cleared.records.first {
            $0.recordID.recordName == parentName
        })
        XCTAssertEqual(clearedParent["favoriteChild"] as? String,
                       HotfixCollectionReviewChild.className() + "." + deletedChild.id)
        XCTAssertFalse(fixture.adapter.hasChanges(record: clearedParent, object: parent))
        for field in ["names", "scores", "urls", "children", "relatedChildren"] {
            XCTAssertNil(clearedParent[field])
        }
    }

    func testCloudKitRetryConstraintsAcceptAppleCKInternalErrorDomainLeaves() {
        let internalConflict = NSError(
            domain: "CKInternalErrorDomain",
            code: 2004,
            userInfo: [NSLocalizedDescriptionKey: "Atomic batch / CAS mismatch"]
        )
        let serverRecordChanged = NSError(
            domain: CKError.errorDomain,
            code: CKError.Code.serverRecordChanged.rawValue,
            userInfo: [NSUnderlyingErrorKey: internalConflict]
        )
        XCTAssertTrue(
            BigSyncCloudKitRetryPolicy.allowsImmediateRecordConflictRetry(serverRecordChanged)
        )

        let internalPartial = NSError(
            domain: "CKInternalErrorDomain",
            code: 1011,
            userInfo: [NSLocalizedDescriptionKey: "Partial failure diagnostic"]
        )
        let missingSub = NSError(
            domain: CKError.errorDomain,
            code: CKError.Code.unknownItem.rawValue,
            userInfo: nil
        )
        let partialFailure = NSError(
            domain: CKError.errorDomain,
            code: CKError.Code.partialFailure.rawValue,
            userInfo: [
                NSUnderlyingErrorKey: internalPartial,
                CKPartialErrorsByItemIDKey: ["sub-1": missingSub],
            ]
        )
        XCTAssertTrue(
            BigSyncCloudKitRetryPolicy.allowsMissingSubscriptionAsAbsence(
                partialFailure,
                identifier: "sub-1"
            )
        )

        let internalLimit = NSError(
            domain: "CKInternalErrorDomain",
            code: 2023,
            userInfo: [NSLocalizedDescriptionKey: "Request size limit exceeded"]
        )
        let limitExceeded = NSError(
            domain: CKError.errorDomain,
            code: CKError.Code.limitExceeded.rawValue,
            userInfo: [NSUnderlyingErrorKey: internalLimit]
        )
        XCTAssertTrue(
            CloudKitRetryConstraints(limitExceeded).containsOnlySizeLimitFailures
        )
    }

    func testFileKeyValueStoreStatCacheObservesPeerAtomicUpdateAndRecoversAfterTransientFailure() throws {
        let dir = FileManager.default.temporaryDirectory
            .appendingPathComponent("FileKVStatCache-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: dir) }
        let fileURL = dir.appendingPathComponent("state.plist")

        let reader = FileKeyValueStore(fileURL: fileURL)
        let peer = FileKeyValueStore(fileURL: fileURL)
        try reader.prepareForUse()
        try reader.setDurably(value: "v1", forKey: "k")
        XCTAssertEqual(reader.object(forKey: "k") as? String, "v1")
        // Second read hits stat() cache and returns identical value.
        XCTAssertEqual(reader.object(forKey: "k") as? String, "v1")

        // Peer atomically updates the same file; reader must observe the new inode/stat.
        try peer.setDurably(value: "v2", forKey: "k")
        XCTAssertEqual(reader.object(forKey: "k") as? String, "v2")
    }

    @BigSyncBackgroundActor
    func testZSTDCompressorRoundTripsInlineDataAndRejectsOversizedFrameHeader() throws {
        let compressor = ZSTDCompressor.shared
        let tiny = Data("hi".utf8)
        let compressed: Data = try XCTUnwrap(try compressor.compress(data: tiny))
        let roundTripped = compressor.decompress(data: compressed)
        XCTAssertEqual(roundTripped, tiny)

        // ZSTD magic (0xFD2FB528 little-endian) + FHD claiming 8-byte FCS (0xC0)
        // + 8-byte content size = 128 MiB (> 64 MiB cap).
        var bogusFrame = Data([0x28, 0xB5, 0x2F, 0xFD, 0xC0])
        var oversized: UInt64 = (128 * 1024 * 1024)
        withUnsafeBytes(of: &oversized) { bogusFrame.append(contentsOf: $0) }
        XCTAssertNil(compressor.decompress(data: bogusFrame))
    }

    func testFileKeyValueStoreTracksUncommittedFailuresPerKey() throws {
        let dir = FileManager.default.temporaryDirectory
            .appendingPathComponent("FileKeyValueStorePerKey-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: dir) }

        let store = FileKeyValueStore(fileURL: dir.appendingPathComponent("store.plist"))
        try store.prepareForUse()

        // Writing a non-plist value for keyA latches a failure on keyA.
        XCTAssertThrowsError(try store.setDurably(value: NSObject(), forKey: "keyA"))
        XCTAssertThrowsError(try store.validateDurability())

        // A subsequent successful write to unrelated keyB must NOT clear keyA's failure.
        try store.setDurably(value: "ok", forKey: "keyB")
        XCTAssertThrowsError(try store.validateDurability())

        // Once keyA itself is durably persisted, durability recovers.
        try store.setDurably(value: "fixed", forKey: "keyA")
        XCTAssertNoThrow(try store.validateDurability())
        XCTAssertEqual(try store.durableObject(forKey: "keyA") as? String, "fixed")
        XCTAssertEqual(try store.durableObject(forKey: "keyB") as? String, "ok")
    }

    func testCompiledRecordContractPreservesV2IdentityAndAcceptsLegacyUpgradeSignatures() throws {
        func referenceHash(
            for object: Object,
            prefix: String,
            includeSkippedProperties: Bool,
            includeSkippedFlag: Bool,
            preservedFields: [String] = []
        ) -> String {
            let skipped = (object as? SyncSkippablePropertiesModel)?.skipSyncingProperties() ?? []
            var parts = [
                prefix,
                object.objectSchema.className,
                BigSyncRecordDeletionBehavior.physical.rawValue,
            ]
            parts += BigSyncIncomingRepresentationPolicy.strict.signatureParts
            parts += [
                "independent",
                "semantic-metadata",
                "preserve",
            ] + preservedFields
            for property in object.objectSchema.properties
                .filter({ includeSkippedProperties || !skipped.contains($0.name) })
                .sorted(by: { $0.name < $1.name }) {
                parts += [
                    property.name,
                    String(describing: property.type),
                    String(property.isOptional),
                    String(property.isArray),
                    String(property.isSet),
                    String(property.isMap),
                ]
                if includeSkippedFlag {
                    parts.append(String(skipped.contains(property.name)))
                }
                parts.append(String(false))
            }
            var hash = SHA256()
            for part in parts {
                let bytes = Data(part.utf8)
                var size = UInt64(bytes.count).bigEndian
                withUnsafeBytes(of: &size) { hash.update(data: Data($0)) }
                hash.update(data: bytes)
            }
            return hash.finalize().map { String(format: "%02x", $0) }.joined()
        }

        let noSkipObject = HotfixContractNoSkipModel()
        let noSkipCompiled = try XCTUnwrap(try BigSyncCompiledRecordContract.compile(noSkipObject))
        let noSkipPre08694fcV2 = referenceHash(
            for: noSkipObject,
            prefix: "bigsync-record-contract-v2",
            includeSkippedProperties: true,
            includeSkippedFlag: true
        )
        let noSkipV1 = referenceHash(
            for: noSkipObject,
            prefix: "bigsync-record-contract-v1",
            includeSkippedProperties: false,
            includeSkippedFlag: false
        )
        XCTAssertEqual(noSkipCompiled.signature, noSkipPre08694fcV2)
        XCTAssertTrue(noSkipCompiled.acceptsBaselineSignature(noSkipPre08694fcV2))
        XCTAssertTrue(noSkipCompiled.acceptsBaselineSignature(noSkipV1))
        XCTAssertFalse(noSkipCompiled.acceptsBaselineSignature(String(repeating: "a", count: 64)))
        XCTAssertFalse(noSkipCompiled.acceptsBaselineSignature("old-codec"))

        let note = W1VersionedNote()
        let versioned = try XCTUnwrap(try BigSyncCompiledRecordContract.compile(note))
        let previous = referenceHash(for: note, prefix: "bigsync-record-contract-v2",
                                     includeSkippedProperties: false, includeSkippedFlag: true,
                                     preservedFields: ["text"])
        XCTAssertNotEqual(versioned.signature, previous)
        XCTAssertTrue(versioned.acceptsBaselineSignature(previous))
        XCTAssertFalse(versioned.acceptsBaselineSignature(referenceHash(
            for: note, prefix: "bigsync-record-contract-v2",
            includeSkippedProperties: false, includeSkippedFlag: true)))

        let skippedObject = HotfixContractSkippedModel()
        let skippedCompiled = try XCTUnwrap(try BigSyncCompiledRecordContract.compile(skippedObject))
        let skippedFilteredV2 = referenceHash(
            for: skippedObject,
            prefix: "bigsync-record-contract-v2",
            includeSkippedProperties: false,
            includeSkippedFlag: true
        )
        let skippedPre08694fcV2 = referenceHash(
            for: skippedObject,
            prefix: "bigsync-record-contract-v2",
            includeSkippedProperties: true,
            includeSkippedFlag: true
        )
        let skippedV1Filtered = referenceHash(
            for: skippedObject,
            prefix: "bigsync-record-contract-v1",
            includeSkippedProperties: false,
            includeSkippedFlag: false
        )
        let skippedV1Unfiltered = referenceHash(
            for: skippedObject,
            prefix: "bigsync-record-contract-v1",
            includeSkippedProperties: true,
            includeSkippedFlag: false
        )
        XCTAssertEqual(skippedCompiled.signature, skippedFilteredV2)
        XCTAssertNotEqual(skippedFilteredV2, skippedPre08694fcV2)
        XCTAssertTrue(skippedCompiled.acceptsBaselineSignature(skippedPre08694fcV2))
        XCTAssertTrue(skippedCompiled.acceptsBaselineSignature(skippedV1Filtered))
        XCTAssertTrue(skippedCompiled.acceptsBaselineSignature(skippedV1Unfiltered))
        XCTAssertFalse(skippedCompiled.acceptsBaselineSignature(String(repeating: "b", count: 64)))
    }

    @BigSyncBackgroundActor
    func testEvidenceInspectionCacheInvalidatesSynchronouslyAfterAdapterTargetWrite() async throws {
        let nonce = UUID().uuidString
        var persistence = RealmSwiftAdapter.defaultPersistenceConfiguration()
        persistence.inMemoryIdentifier = "hotfix-evidence-cache-tracking-" + nonce
        var targetConfig = Realm.Configuration()
        targetConfig.inMemoryIdentifier = "hotfix-evidence-cache-target-" + nonce
        targetConfig.objectTypes = [
            HotfixContractNoSkipModel.self,
            BigSyncPendingMutation.self,
        ] + BigSyncLocalRecordEvidence.objectTypes
        let assetDirectory = FileManager.default.temporaryDirectory
            .appendingPathComponent("hotfix-evidence-cache-assets-" + nonce)
        realmFixtureOwner.ownDirectory(assetDirectory)
        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistence,
            targetRealmConfigurations: [targetConfig],
            excludedClassNames: [],
            recordZoneID: CKRecordZone.ID(
                zoneName: "hotfix-evidence-cache-zone",
                ownerName: CKCurrentUserDefaultName
            ),
            logger: Logger(label: "HotfixEvidenceCacheTests"),
            startSetupTask: false,
            assetDirectoryURL: assetDirectory
        )
        realmFixtureOwner.own(adapter)
        try await adapter.resetSyncCaches()
        let target = try XCTUnwrap(adapter.realmProvider?.targetReaderRealms?.first)
        let context = BigSyncRecordRebaseContext(
            namespace: "ns-" + nonce,
            account: "acct-" + nonce,
            binding: "bind-" + nonce
        )

        // Populate cache with a clean inspection.
        let initial = try adapter.inspectRecordEvidenceCached(in: target, context: context).inspection
        XCTAssertTrue(initial.isConsistent)
        XCTAssertEqual(initial.unresolvedSubmissionCount, 0)

        // Commit a target write through the adapter's target-write helper and
        // inspect immediately in the same sync pass (without yielding to the
        // runloop for async Realm notification delivery).
        let recordName = HotfixContractNoSkipModel.className() + ".item-1"
        try await adapter.writeTargetRealmPreservingEvidenceCache(target) {
            let submission = BigSyncRecordSubmission()
            submission.id = BigSyncRecordPayload.identity([context.namespace, recordName])
            submission.recordName = recordName
            submission.namespace = context.namespace
            submission.generation = "gen-1"
            submission.schemaSignature = try XCTUnwrap(
                try BigSyncCompiledRecordContract.compile(HotfixContractNoSkipModel.self)?.signature
            )
            target.add(submission, update: .modified)
        }

        // `target.refresh()` returns false here because `target` itself
        // committed the write; cache must still reflect the new submission.
        let afterWrite = try adapter.inspectRecordEvidenceCached(in: target, context: context).inspection
        XCTAssertEqual(afterWrite.unresolvedSubmissionCount, 1)
    }

#if DEBUG
    @BigSyncBackgroundActor
    func testEvidenceInspectionCacheInvalidatesBeforeAsyncCommitSettlement() async throws {
        let nonce = UUID().uuidString
        var persistence = RealmSwiftAdapter.defaultPersistenceConfiguration()
        persistence.inMemoryIdentifier = "hotfix-evidence-midcommit-tracking-" + nonce
        var targetConfig = Realm.Configuration()
        targetConfig.inMemoryIdentifier = "hotfix-evidence-midcommit-target-" + nonce
        targetConfig.objectTypes = [
            HotfixContractNoSkipModel.self,
            BigSyncPendingMutation.self,
        ] + BigSyncLocalRecordEvidence.objectTypes
        let assetDirectory = FileManager.default.temporaryDirectory
            .appendingPathComponent("hotfix-evidence-midcommit-assets-" + nonce)
        realmFixtureOwner.ownDirectory(assetDirectory)
        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistence,
            targetRealmConfigurations: [targetConfig],
            excludedClassNames: [],
            recordZoneID: CKRecordZone.ID(
                zoneName: "hotfix-evidence-midcommit-zone",
                ownerName: CKCurrentUserDefaultName
            ),
            logger: Logger(label: "HotfixEvidenceMidCommitTests"),
            startSetupTask: false,
            assetDirectoryURL: assetDirectory
        )
        realmFixtureOwner.own(adapter)
        try await adapter.resetSyncCaches()
        let target = try XCTUnwrap(adapter.realmProvider?.targetReaderRealms?.first)
        let context = BigSyncRecordRebaseContext(
            namespace: "ns-" + nonce,
            account: "acct-" + nonce,
            binding: "bind-" + nonce
        )

        // Populate cache with a clean inspection.
        let initial = try adapter.inspectRecordEvidenceCached(in: target, context: context).inspection
        XCTAssertTrue(initial.isConsistent)
        XCTAssertEqual(initial.unresolvedSubmissionCount, 0)
        let nativeIdentity = ObjectIdentifier(ObjectiveCSupport.convert(object: target))
        let preWriteVersion = adapter.evidenceInspectionCache.version(for: nativeIdentity)
        XCTAssertNotNil(
            adapter.evidenceInspectionCache.cached(
                for: nativeIdentity,
                context: context,
                version: preWriteVersion
            )
        )

        final class MidCommitProbe: @unchecked Sendable {
            let lock = NSLock()
            var didObserveSubmit = false
            var cachedWasNilAtSubmit = false
            var versionAdvancedAtSubmit = false
            var interleavedTask: Task<Int, Error>?
        }
        let probe = MidCommitProbe()
        let recordName = HotfixContractNoSkipModel.className() + ".item-1"
        try await RealmWriteLifecycleObservation.$didSubmitCommit.withValue({
            let cachedAtSubmit = adapter.evidenceInspectionCache.cached(
                for: nativeIdentity,
                context: context,
                version: preWriteVersion
            )
            let versionAtSubmit = adapter.evidenceInspectionCache.version(for: nativeIdentity)
            let task = Task { @BigSyncBackgroundActor in
                let liveTarget = try XCTUnwrap(adapter.realmProvider?.targetReaderRealms?.first)
                let inspection = try adapter.inspectRecordEvidenceCached(in: liveTarget, context: context).inspection
                return inspection.unresolvedSubmissionCount
            }
            probe.lock.withLock {
                probe.didObserveSubmit = true
                probe.cachedWasNilAtSubmit = (cachedAtSubmit == nil)
                probe.versionAdvancedAtSubmit = (versionAtSubmit != preWriteVersion)
                probe.interleavedTask = task
            }
        }) {
            try await adapter.writeTargetRealmPreservingEvidenceCache(target) {
                let submission = BigSyncRecordSubmission()
                submission.id = BigSyncRecordPayload.identity([context.namespace, recordName])
                submission.recordName = recordName
                submission.namespace = context.namespace
                submission.generation = "gen-1"
                submission.schemaSignature = try XCTUnwrap(
                    try BigSyncCompiledRecordContract.compile(HotfixContractNoSkipModel.self)?.signature
                )
                target.add(submission, update: .modified)
            }
        }

        let (observedSubmit, cachedWasNil, versionAdvanced, interleavedTask) = probe.lock.withLock {
            (probe.didObserveSubmit, probe.cachedWasNilAtSubmit, probe.versionAdvancedAtSubmit, probe.interleavedTask)
        }
        XCTAssertTrue(observedSubmit, "Expected commit submission hook to fire")
        XCTAssertTrue(cachedWasNil, "Evidence cache must already be invalidated before commitAsyncWrite settles")
        XCTAssertTrue(versionAdvanced, "Evidence cache version must advance before commitAsyncWrite settles")
        let task = try XCTUnwrap(interleavedTask)
        let interleavedCount = try await task.value
        XCTAssertTrue(
            interleavedCount == 0 || interleavedCount == 1,
            "Interleaved mid-commit read may see pre- or post-commit Realm version, got \(interleavedCount)"
        )
        let postSettlement = try adapter.inspectRecordEvidenceCached(in: target, context: context).inspection
        XCTAssertEqual(
            postSettlement.unresolvedSubmissionCount,
            1,
            "Post-settlement inspection must observe committed submission and not be poisoned by interleaved read"
        )
    }
#endif

    @BigSyncBackgroundActor
    func testEvidenceInspectionCacheKeysByFullRebaseContext() async throws {
        let nonce = UUID().uuidString
        var persistence = RealmSwiftAdapter.defaultPersistenceConfiguration()
        persistence.inMemoryIdentifier = "hotfix-evidence-context-tracking-" + nonce
        var targetConfig = Realm.Configuration()
        targetConfig.inMemoryIdentifier = "hotfix-evidence-context-target-" + nonce
        targetConfig.objectTypes = [
            HotfixContractNoSkipModel.self,
            BigSyncPendingMutation.self,
        ] + BigSyncLocalRecordEvidence.objectTypes
        let assetDirectory = FileManager.default.temporaryDirectory
            .appendingPathComponent("hotfix-evidence-context-assets-" + nonce)
        realmFixtureOwner.ownDirectory(assetDirectory)
        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistence,
            targetRealmConfigurations: [targetConfig],
            excludedClassNames: [],
            recordZoneID: CKRecordZone.ID(
                zoneName: "hotfix-evidence-context-zone",
                ownerName: CKCurrentUserDefaultName
            ),
            logger: Logger(label: "HotfixEvidenceContextTests"),
            startSetupTask: false,
            assetDirectoryURL: assetDirectory
        )
        realmFixtureOwner.own(adapter)
        try await adapter.resetSyncCaches()
        let target = try XCTUnwrap(adapter.realmProvider?.targetReaderRealms?.first)

        let sharedNamespace = "ns-" + nonce
        let contextA = BigSyncRecordRebaseContext(
            namespace: sharedNamespace,
            account: "acct-" + nonce,
            binding: "bind-A-" + nonce
        )
        let contextB = BigSyncRecordRebaseContext(
            namespace: sharedNamespace,
            account: "acct-" + nonce,
            binding: "bind-B-" + nonce
        )
        let recordName = HotfixContractNoSkipModel.className() + ".item-1"
        try await adapter.writeTargetRealmPreservingEvidenceCache(target) {
            let item = HotfixContractNoSkipModel()
            item.id = "item-1"
            item.title = "hello"
            target.add(item, update: .modified)

            let fence = BigSyncRecordBaseline()
            fence.recordName = recordName
            fence.namespace = sharedNamespace
            fence.revision = "rev-1"
            fence.isComparisonInvalidated = true
            target.add(fence, update: .modified)

            let mutation = BigSyncPendingMutation()
            mutation.recordName = recordName
            mutation.entityType = HotfixContractNoSkipModel.className()
            mutation.objectIdentifier = "item-1"
            mutation.replicaBindingGenerationIdentifier = contextA.binding
            mutation.generation = "gen-1"
            target.add(mutation, update: .modified)
        }

        // For contextA the mutation matches contextA.binding, so inspection is clean and cached.
        let inspectionA = try adapter.inspectRecordEvidenceCached(in: target, context: contextA).inspection
        XCTAssertTrue(inspectionA.isConsistent, inspectionA.issues.joined(separator: ","))
        XCTAssertEqual(inspectionA.invalidatedBaselineCount, 1)

        // Same Realm handle and namespace, different binding: must not reuse contextA's cached clean result.
        let inspectionB = try adapter.inspectRecordEvidenceCached(in: target, context: contextB).inspection
        XCTAssertFalse(inspectionB.isConsistent)
        XCTAssertTrue(
            inspectionB.issues.contains("invalidated-comparison-unexplained-live-target:\(recordName)"),
            "Expected unexplained live target issue for binding mismatch, got: \(inspectionB.issues)"
        )
    }

    @BigSyncBackgroundActor
    func testPrepareContractUploadReplaysAndAcknowledgesLegacyAcceptedSubmissionSignature() async throws {
        let nonce = UUID().uuidString
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("hotfix-legacy-sub-" + nonce, isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        realmFixtureOwner.ownDirectory(directory)

        let account = "hotfix-acct-" + nonce
        let binding = "hotfix-bind-" + nonce
        var targetConfig = Realm.Configuration()
        targetConfig.fileURL = directory.appendingPathComponent("target.realm")
        targetConfig.objectTypes = [
            HotfixContractSkippedModel.self,
            BigSyncPendingMutation.self,
        ]
        BigSyncMutationPolicy.enableRecordRebasing(in: &targetConfig)
        BigSyncMutationPolicy(excludedClassNames: []).install(
            configurations: [targetConfig],
            mutationJournalIdentityProvider: {
                .init(
                    installationIdentifier: "hotfix-local",
                    replicaBindingGenerationIdentifier: binding
                )
            }
        )
        var trackingConfig = RealmSwiftAdapter.defaultPersistenceConfiguration()
        trackingConfig.fileURL = directory.appendingPathComponent("tracking.realm")
        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: trackingConfig,
            targetRealmConfigurations: [targetConfig],
            excludedClassNames: [],
            recordZoneID: CKRecordZone.ID(
                zoneName: "hotfix-legacy-sub-zone",
                ownerName: CKCurrentUserDefaultName
            ),
            logger: Logger(label: "HotfixLegacySubmissionTests"),
            startSetupTask: false,
            assetDirectoryURL: directory.appendingPathComponent("assets", isDirectory: true)
        )
        realmFixtureOwner.own(adapter)
        adapter.mergePolicy = .custom
        try await adapter.resetSyncCaches()
        adapter.invalidateTokens()
        try await adapter.activateReplicaBinding(
            accountScopeIdentifier: account,
            replicaBindingGenerationIdentifier: binding
        )
        try await adapter.activateTransportNamespace(
            containerIdentifier: "iCloud.test.hotfix-legacy-sub",
            databaseScope: .private
        )
        let target = try XCTUnwrap(adapter.realmProvider?.targetReaderRealms?.first)
        let context = try XCTUnwrap(adapter.recordRebaseContext)
        let compiled = try XCTUnwrap(try BigSyncCompiledRecordContract.compile(HotfixContractSkippedModel()))
        let legacySignatures = compiled.legacyAcceptedSignatures.sorted()
        XCTAssertFalse(legacySignatures.isEmpty)
        let recordName = HotfixContractSkippedModel.className() + ".item-1"

        for (index, legacySignature) in legacySignatures.enumerated() {
            try await adapter.writeTargetRealmPreservingEvidenceCache(target) {
                let item = target.object(ofType: HotfixContractSkippedModel.self, forPrimaryKey: "item-1")
                    ?? HotfixContractSkippedModel()
                if item.realm == nil {
                    item.id = "item-1"
                    target.add(item)
                }
                item.title = "hello-\(index)"
                item.localOnlyNote = "unsynced-\(index)"
                item.refreshChangeMetadata(
                    explicitlyModified: true,
                    at: Date(timeIntervalSinceReferenceDate: TimeInterval(100 + index))
                )
            }
            try await adapter.didFinishImport()

            let initialPrepared = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
            XCTAssertEqual(initialPrepared.count, 1)
            XCTAssertEqual(initialPrepared.first?.requiresAcceptanceCheck, false)

            // Simulate a pre-upgrade submission persisted under each legacy accepted contract signature.
            try await adapter.writeTargetRealmPreservingEvidenceCache(target) {
                let submitted = try XCTUnwrap(
                    target.objects(BigSyncRecordSubmission.self).first(where: { $0.recordName == recordName })
                )
                submitted.schemaSignature = legacySignature
            }

            let replayed = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
            XCTAssertEqual(replayed.count, 1)
            XCTAssertEqual(replayed.first?.requiresAcceptanceCheck, true)
            XCTAssertEqual(replayed.first?.comparisonBase?.schemaSignature, legacySignature)
            XCTAssertEqual(replayed.first?.generation, initialPrepared.first?.generation)

            try await adapter.didUpload(
                savedRecords: replayed.map(\.record),
                matchingPreparedUploads: replayed
            )
            XCTAssertTrue(target.objects(BigSyncRecordSubmission.self).isEmpty)
            XCTAssertTrue(target.objects(BigSyncPendingMutation.self).isEmpty)
            let installedBaseline = try XCTUnwrap(
                target.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: recordName)
            )
            XCTAssertEqual(installedBaseline.schemaSignature, compiled.signature)
            let afterAck = try adapter.inspectRecordEvidenceCached(in: target, context: context).inspection
            XCTAssertTrue(afterAck.isConsistent, afterAck.issues.joined(separator: ","))
            XCTAssertEqual(afterAck.unresolvedSubmissionCount, 0)
        }

        // Unrecognized valid-hex schema-upgrade submission signatures must not fail
        // consistency audit as corrupt evidence, must preserve submission debt, and
        // must still be retired and restaged cleanly on upload preparation.
        try await adapter.writeTargetRealmPreservingEvidenceCache(target) {
            let item = try XCTUnwrap(target.object(ofType: HotfixContractSkippedModel.self, forPrimaryKey: "item-1"))
            item.title = "updated"
            item.refreshChangeMetadata(explicitlyModified: true, at: Date(timeIntervalSinceReferenceDate: 200))
        }
        try await adapter.didFinishImport()
        let secondPrepared = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
        XCTAssertEqual(secondPrepared.count, 1)
        try await adapter.writeTargetRealmPreservingEvidenceCache(target) {
            let submitted = try XCTUnwrap(
                target.objects(BigSyncRecordSubmission.self).first(where: { $0.recordName == recordName })
            )
            submitted.schemaSignature = String(repeating: "f", count: 64)
        }
        let upgradeSubmissionInspection = try adapter.inspectRecordEvidenceCached(in: target, context: context).inspection
        XCTAssertTrue(
            upgradeSubmissionInspection.isConsistent,
            "Valid-hex superseded schema submission must not report corruption: \(upgradeSubmissionInspection.issues)"
        )
        XCTAssertEqual(upgradeSubmissionInspection.unresolvedSubmissionCount, 1)

        // Malformed non-hex submission signatures must still fail consistency inspection.
        try await adapter.writeTargetRealmPreservingEvidenceCache(target) {
            let submitted = try XCTUnwrap(
                target.objects(BigSyncRecordSubmission.self).first(where: { $0.recordName == recordName })
            )
            submitted.schemaSignature = "corrupt-non-hex"
        }
        let corruptSubmissionInspection = try adapter.inspectRecordEvidenceCached(in: target, context: context).inspection
        XCTAssertFalse(corruptSubmissionInspection.isConsistent)
        XCTAssertTrue(
            corruptSubmissionInspection.issues.contains("active-submission-representation-inconsistent:\(recordName)"),
            "Expected corrupt signature issue, got: \(corruptSubmissionInspection.issues)"
        )
        XCTAssertEqual(corruptSubmissionInspection.unresolvedSubmissionCount, 1)

        // Restore valid-hex superseded signature and verify prepareContractUpload retires & restages cleanly.
        try await adapter.writeTargetRealmPreservingEvidenceCache(target) {
            let submitted = try XCTUnwrap(
                target.objects(BigSyncRecordSubmission.self).first(where: { $0.recordName == recordName })
            )
            submitted.schemaSignature = String(repeating: "f", count: 64)
        }
        let restaged = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
        XCTAssertEqual(restaged.count, 1)
        XCTAssertEqual(restaged.first?.requiresAcceptanceCheck, false)
        XCTAssertEqual(restaged.first?.comparisonBase?.schemaSignature, compiled.signature)
    }

    @BigSyncBackgroundActor
    func testSupersededHexSignatureSubmissionStillValidatesIdentityAndGeneration() async throws {
        let nonce = UUID().uuidString
        var persistence = RealmSwiftAdapter.defaultPersistenceConfiguration()
        persistence.inMemoryIdentifier = "hotfix-superseded-sub-tracking-" + nonce
        var targetConfig = Realm.Configuration()
        targetConfig.inMemoryIdentifier = "hotfix-superseded-sub-target-" + nonce
        targetConfig.objectTypes = [
            HotfixContractNoSkipModel.self,
            BigSyncPendingMutation.self,
        ] + BigSyncLocalRecordEvidence.objectTypes
        let assetDirectory = FileManager.default.temporaryDirectory
            .appendingPathComponent("hotfix-superseded-sub-assets-" + nonce)
        realmFixtureOwner.ownDirectory(assetDirectory)
        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistence,
            targetRealmConfigurations: [targetConfig],
            excludedClassNames: [],
            recordZoneID: CKRecordZone.ID(
                zoneName: "hotfix-superseded-sub-zone",
                ownerName: CKCurrentUserDefaultName
            ),
            logger: Logger(label: "HotfixSupersededSubmissionTests"),
            startSetupTask: false,
            assetDirectoryURL: assetDirectory
        )
        realmFixtureOwner.own(adapter)
        try await adapter.resetSyncCaches()
        let target = try XCTUnwrap(adapter.realmProvider?.targetReaderRealms?.first)
        let context = BigSyncRecordRebaseContext(
            namespace: "ns-" + nonce,
            account: "acct-" + nonce,
            binding: "bind-" + nonce
        )
        let recordName = HotfixContractNoSkipModel.className() + ".item-1"
        let expectedID = BigSyncRecordPayload.identity([context.namespace, recordName])
        let supersededHexSignature = String(repeating: "f", count: 64)

        // Seed an eligible pending mutation so orphaned-active-submission does not fire.
        try await adapter.writeTargetRealmPreservingEvidenceCache(target) {
            let mutation = BigSyncPendingMutation()
            mutation.recordName = recordName
            mutation.entityType = HotfixContractNoSkipModel.className()
            mutation.objectIdentifier = "item-1"
            mutation.replicaBindingGenerationIdentifier = context.binding
            mutation.generation = "gen-1"
            target.add(mutation, update: .modified)

            let submission = BigSyncRecordSubmission()
            submission.id = expectedID
            submission.recordName = recordName
            submission.namespace = context.namespace
            submission.generation = ""
            submission.schemaSignature = supersededHexSignature
            target.add(submission, update: .modified)
        }

        // Valid-hex superseded signature with empty generation must fail consistency audit.
        let emptyGenerationInspection = try adapter.inspectRecordEvidenceCached(in: target, context: context).inspection
        XCTAssertFalse(emptyGenerationInspection.isConsistent)
        XCTAssertTrue(
            emptyGenerationInspection.issues.contains("active-submission-representation-inconsistent:\(recordName)"),
            "Empty generation on superseded-signature submission must fail audit, got: \(emptyGenerationInspection.issues)"
        )

        // Valid-hex superseded signature with mismatched primary-key id must also fail consistency audit.
        try await adapter.writeTargetRealmPreservingEvidenceCache(target) {
            target.delete(target.objects(BigSyncRecordSubmission.self))
            let submission = BigSyncRecordSubmission()
            submission.id = "wrong-submission-id"
            submission.recordName = recordName
            submission.namespace = context.namespace
            submission.generation = "gen-1"
            submission.schemaSignature = supersededHexSignature
            target.add(submission, update: .modified)
        }

        let wrongIDInspection = try adapter.inspectRecordEvidenceCached(in: target, context: context).inspection
        XCTAssertFalse(wrongIDInspection.isConsistent)
        XCTAssertTrue(
            wrongIDInspection.issues.contains("active-submission-representation-inconsistent:\(recordName)"),
            "Mismatched id on superseded-signature submission must fail audit, got: \(wrongIDInspection.issues)"
        )

        // With matching id, non-empty generation, and valid-hex superseded signature, inspection is clean.
        try await adapter.writeTargetRealmPreservingEvidenceCache(target) {
            target.delete(target.objects(BigSyncRecordSubmission.self))
            let submission = BigSyncRecordSubmission()
            submission.id = expectedID
            submission.recordName = recordName
            submission.namespace = context.namespace
            submission.generation = "gen-1"
            submission.schemaSignature = supersededHexSignature
            target.add(submission, update: .modified)
        }

        let validSupersededInspection = try adapter.inspectRecordEvidenceCached(in: target, context: context).inspection
        XCTAssertTrue(
            validSupersededInspection.isConsistent,
            "Valid superseded-signature submission should pass consistency audit, got: \(validSupersededInspection.issues)"
        )
        XCTAssertEqual(validSupersededInspection.unresolvedSubmissionCount, 1)
    }
}
