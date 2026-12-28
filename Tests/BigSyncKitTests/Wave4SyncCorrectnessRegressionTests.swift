import CloudKit
import Foundation
import Logging
import RealmSwift
import RealmSwiftGaps
import XCTest
@testable import BigSyncKit

private enum Wave4IntChoice: Int, PersistableEnum {
    case zero = 0
    case one = 1
    case two = 2
}

@objc(Wave4FloatModel)
private final class Wave4FloatModel: Object, ChangeMetadataRecordable {
    override class func shouldIncludeInDefaultSchema() -> Bool { false }
    @Persisted(primaryKey: true) var id = "f1"
    @Persisted var floatScalar: Float = 0
    @Persisted var doubleScalar: Double = 0
    @Persisted var floatList: List<Float>
    @Persisted var doubleList: List<Double>
    @Persisted var floatSet: MutableSet<Float>
    @Persisted var doubleSet: MutableSet<Double>
    @Persisted var floatMap: Map<String, Float>
    @Persisted var doubleMap: Map<String, Double>
    @Persisted var createdAt = Date(timeIntervalSinceReferenceDate: 1)
    @Persisted var modifiedAt = Date(timeIntervalSinceReferenceDate: 1)
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false
}

@objc(Wave4CollectionShapesRow)
private final class Wave4CollectionShapesRow: Object, ChangeMetadataRecordable {
    override class func shouldIncludeInDefaultSchema() -> Bool { false }
    @Persisted(primaryKey: true) var id = "c1"
    @Persisted var int8List: List<Int8>
    @Persisted var int16List: List<Int16>
    @Persisted var int32List: List<Int32>
    @Persisted var int64List: List<Int64>
    @Persisted var int64Set: MutableSet<Int64>
    @Persisted var int32Map: Map<String, Int32>
    @Persisted var enumList: List<Wave4IntChoice>
    @Persisted var enumSet: MutableSet<Wave4IntChoice>
    @Persisted var enumMap: Map<String, Wave4IntChoice>
    @Persisted var urlList: List<URL>
    @Persisted var urlSet: MutableSet<URL>
    @Persisted var urlMap: Map<String, URL>
    @Persisted var createdAt = Date(timeIntervalSinceReferenceDate: 1)
    @Persisted var modifiedAt = Date(timeIntervalSinceReferenceDate: 1)
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false
}

@objc(Wave4DataBlobRow)
private final class Wave4DataBlobRow: Object, ChangeMetadataRecordable {
    override class func shouldIncludeInDefaultSchema() -> Bool { false }
    @Persisted(primaryKey: true) var id = "d1"
    @Persisted var blob = Data()
    @Persisted var createdAt = Date(timeIntervalSinceReferenceDate: 1)
    @Persisted var modifiedAt = Date(timeIntervalSinceReferenceDate: 1)
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false
}

@objc(Wave4PhysicalSemanticRow)
private final class Wave4PhysicalSemanticRow: Object,
    ChangeMetadataRecordable,
    BigSyncRecordContractProviding,
    BigSyncInboundSemanticIdentityValidating {
    override class func shouldIncludeInDefaultSchema() -> Bool { false }
    static let bigSyncRecordContract = BigSyncRecordContract(
        policy: .independentFields,
        deletion: .physical,
        expectedFields: ["title", "isDeleted"]
    )
    @Persisted(primaryKey: true) var id = "p1"
    @Persisted var title = "local"
    @Persisted var createdAt = Date(timeIntervalSinceReferenceDate: 1)
    @Persisted var modifiedAt = Date(timeIntervalSinceReferenceDate: 1)
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false

    static func validateInboundSemanticRecord(_ record: CKRecord) throws {
        guard record["title"] is String else {
            throw NSError(domain: "Wave4SemanticRecord", code: 1)
        }
    }

    static func validateInboundSemanticReplacement(_ record: CKRecord, existingObject: Object?) throws {
        guard let existing = existingObject as? Wave4PhysicalSemanticRow else { return }
        guard let incomingTitle = record["title"] as? String,
              incomingTitle == existing.title else {
            throw NSError(domain: "Wave4SemanticCollision", code: 1)
        }
    }
}

final class Wave4SyncCorrectnessRegressionTests: XCTestCase {
    private let zoneID = CKRecordZone.ID(zoneName: "wave4-zone")

    @BigSyncBackgroundActor
    private lazy var realmFixtureOwner = RealmAdapterFixtureOwner(testCase: self)

    @BigSyncBackgroundActor
    private func makeFixture(
        objectTypes: [Object.Type]
    ) async throws -> (adapter: RealmSwiftAdapter, target: Realm, tempDir: URL) {
        let dir = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitWave4-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
        var config = Realm.Configuration()
        config.inMemoryIdentifier = "wave4-target-" + UUID().uuidString
        config.objectTypes = objectTypes + [BigSyncPendingMutation.self]
        BigSyncMutationPolicy.enableRecordRebasing(in: &config)
        BigSyncMutationPolicy(excludedClassNames: []).install(
            configurations: [config],
            mutationJournalIdentityProvider: {
                BigSyncMutationJournalIdentity(
                    installationIdentifier: "local",
                    replicaBindingGenerationIdentifier: "binding"
                )
            }
        )
        var tracking = RealmSwiftAdapter.defaultPersistenceConfiguration()
        tracking.inMemoryIdentifier = "wave4-tracking-" + UUID().uuidString
        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: tracking,
            targetRealmConfigurations: [config],
            excludedClassNames: [],
            recordZoneID: zoneID,
            logger: Logger(label: "wave4-tests"),
            startSetupTask: false,
            assetDirectoryURL: dir.appendingPathComponent("assets", isDirectory: true)
        )
        realmFixtureOwner.own(adapter)
        adapter.mergePolicy = .custom
        try await adapter.resetSyncCaches()
        adapter.invalidateTokens()
        try await adapter.activateReplicaBinding(
            accountScopeIdentifier: "acct-wave4",
            replicaBindingGenerationIdentifier: "binding"
        )
        try await adapter.activateTransportNamespace(
            containerIdentifier: "iCloud.test.wave4",
            databaseScope: .private
        )
        let target = try XCTUnwrap(adapter.realmProvider?.targetReaderRealms?.first)
        return (adapter, target, dir)
    }

    @BigSyncBackgroundActor
    func testFloatAndDoubleNumericCodecAcceptsDoubleBridgedFloatAndRejectsNonFiniteOrBoolean() async throws {
        XCTAssertEqual(BigSyncCloudKitNumericCodec.decodeFloat(NSNumber(value: Double(0.3))), Float(0.3))
        XCTAssertEqual(BigSyncCloudKitNumericCodec.decodeDouble(NSNumber(value: Double(0.3))), Double(0.3))
        XCTAssertNil(BigSyncCloudKitNumericCodec.decodeFloat(NSNumber(value: Double.nan)))
        XCTAssertNil(BigSyncCloudKitNumericCodec.decodeFloat(NSNumber(value: Double.infinity)))
        XCTAssertNil(BigSyncCloudKitNumericCodec.decodeFloat(NSNumber(value: -Double.infinity)))
        XCTAssertNil(BigSyncCloudKitNumericCodec.decodeFloat(NSNumber(value: Double(1e300))))
        XCTAssertNil(BigSyncCloudKitNumericCodec.decodeFloat(NSNumber(value: true)))
        XCTAssertNil(BigSyncCloudKitNumericCodec.decodeDouble(NSNumber(value: Double.nan)))
        XCTAssertNil(BigSyncCloudKitNumericCodec.decodeDouble(NSNumber(value: Double.infinity)))
        XCTAssertNil(BigSyncCloudKitNumericCodec.decodeDouble(NSNumber(value: true)))

        let (adapter, target, dir) = try await makeFixture(objectTypes: [Wave4FloatModel.self])
        defer { try? FileManager.default.removeItem(at: dir) }
        let recordID = CKRecord.ID(recordName: "Wave4FloatModel.f1", zoneID: zoneID)
        let record = CKRecord(recordType: Wave4FloatModel.className(), recordID: recordID)
        record["floatScalar"] = NSNumber(value: Double(0.3))
        record["doubleScalar"] = NSNumber(value: Double(0.3))
        record["floatList"] = [NSNumber(value: Double(0.3))] as CKRecordValue
        record["doubleList"] = [NSNumber(value: Double(0.3))] as CKRecordValue
        record["floatSet"] = [NSNumber(value: Double(0.3))] as CKRecordValue
        record["doubleSet"] = [NSNumber(value: Double(0.3))] as CKRecordValue
        record["floatMap"] = try encodedCloudKitMap(["k": NSNumber(value: Double(0.3))]) as CKRecordValue
        record["doubleMap"] = try encodedCloudKitMap(["k": NSNumber(value: Double(0.3))]) as CKRecordValue
        record["createdAt"] = Date(timeIntervalSinceReferenceDate: 1) as CKRecordValue
        record["modifiedAt"] = Date(timeIntervalSinceReferenceDate: 1) as CKRecordValue
        record["isDeleted"] = false as CKRecordValue

        let model = Wave4FloatModel()
        try target.write {
            target.add(model)
            _ = try adapter.applyChanges(
                in: record,
                to: model,
                syncedEntityID: recordID.recordName,
                syncedEntityState: .synced,
                entityType: Wave4FloatModel.className(),
                isNewlyCreatedReceiver: true
            )
        }
        XCTAssertEqual(model.floatScalar, Float(0.3))
        XCTAssertEqual(model.doubleScalar, Double(0.3))
        XCTAssertEqual(Array(model.floatList), [Float(0.3)])
        XCTAssertEqual(Set(model.floatSet), Set([Float(0.3)]))
        XCTAssertEqual(model.floatMap["k"], Float(0.3))
        XCTAssertFalse(adapter.hasChanges(record: record, object: model))

        let badRecord = CKRecord(recordType: Wave4FloatModel.className(), recordID: recordID)
        badRecord["floatScalar"] = NSNumber(value: Double.nan)
        badRecord["createdAt"] = Date(timeIntervalSinceReferenceDate: 1) as CKRecordValue
        badRecord["modifiedAt"] = Date(timeIntervalSinceReferenceDate: 100) as CKRecordValue
        badRecord["explicitlyModifiedAt"] = Date(timeIntervalSinceReferenceDate: 100) as CKRecordValue
        badRecord["isDeleted"] = false as CKRecordValue
        XCTAssertThrowsError(try target.write {
            _ = try adapter.applyChanges(
                in: badRecord,
                to: model,
                syncedEntityID: recordID.recordName,
                syncedEntityState: .synced,
                entityType: Wave4FloatModel.className(),
                isNewlyCreatedReceiver: false
            )
        })
    }

    @BigSyncBackgroundActor
    func testPhysicalContractSemanticIdentityPreservesIdentityRecordTypeInDeletionSelection() async throws {
        let (adapter, target, dir) = try await makeFixture(objectTypes: [Wave4PhysicalSemanticRow.self])
        defer { try? FileManager.default.removeItem(at: dir) }

        let row = Wave4PhysicalSemanticRow()
        row.id = "p1"
        row.title = "local-title"
        try target.write {
            target.add(row)
            row.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        try target.write {
            row.isDeleted = true
            row.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let deletions = try await adapter.selectRecordDeletions(
            limit: 10,
            restrictedToEntityType: Wave4PhysicalSemanticRow.className()
        )
        let deletion = try XCTUnwrap(deletions.first)
        XCTAssertNotNil(deletion.evidence)
        XCTAssertEqual(deletion.identityRecordType, Wave4PhysicalSemanticRow.className())
    }

    @BigSyncBackgroundActor
    func testCollectionsSupportIntWidthsPersistableEnumAndURLAcrossUploadComparisonAndApply() async throws {
        let (adapter, target, dir) = try await makeFixture(objectTypes: [Wave4CollectionShapesRow.self])
        defer { try? FileManager.default.removeItem(at: dir) }

        let urlA = try XCTUnwrap(URL(string: "https://example.org/a"))
        let urlB = try XCTUnwrap(URL(string: "https://example.org/b"))
        let row = Wave4CollectionShapesRow()
        row.id = "c1"
        row.int8List.append(objectsIn: [0, 7])
        row.int16List.append(objectsIn: [1, 300])
        row.int32List.append(objectsIn: [0, 50_000])
        row.int64List.append(objectsIn: [1, 1_000_000_000_000])
        row.int64Set.insert(objectsIn: [0, 99])
        row.int32Map["a"] = 1
        row.int32Map["z"] = 0
        row.enumList.append(objectsIn: [.zero, .two])
        row.enumSet.insert(objectsIn: [.one, .two])
        row.enumMap["choice"] = .one
        row.urlList.append(objectsIn: [urlA, urlB])
        row.urlSet.insert(objectsIn: [urlA, urlB])
        row.urlMap["home"] = urlA
        try target.write { target.add(row) }

        let recordID = CKRecord.ID(recordName: "Wave4CollectionShapesRow.c1", zoneID: zoneID)
        let evidenceRecord = try BigSyncRecordPayload.record(from: row, recordID: recordID)
        XCTAssertFalse(adapter.hasChanges(record: evidenceRecord, object: row))

        let receiver = Wave4CollectionShapesRow()
        receiver.id = "c2"
        try target.write {
            target.add(receiver)
            _ = try adapter.applyChanges(
                in: evidenceRecord,
                to: receiver,
                syncedEntityID: "Wave4CollectionShapesRow.c2",
                syncedEntityState: .synced,
                entityType: Wave4CollectionShapesRow.className(),
                isNewlyCreatedReceiver: true
            )
        }
        XCTAssertEqual(Array(receiver.int8List), [0, 7])
        XCTAssertEqual(Array(receiver.int16List), [1, 300])
        XCTAssertEqual(Array(receiver.int32List), [0, 50_000])
        XCTAssertEqual(Array(receiver.int64List), [1, 1_000_000_000_000])
        XCTAssertEqual(Set(receiver.int64Set), Set([0, 99]))
        XCTAssertEqual(receiver.int32Map["a"], 1)
        XCTAssertEqual(receiver.int32Map["z"], 0)
        XCTAssertEqual(Array(receiver.enumList), [.zero, .two])
        XCTAssertEqual(Set(receiver.enumSet), Set([.one, .two]))
        XCTAssertEqual(receiver.enumMap["choice"], .one)
        XCTAssertEqual(Array(receiver.urlList), [urlA, urlB])
        XCTAssertEqual(Set(receiver.urlSet), Set([urlA, urlB]))
        XCTAssertEqual(receiver.urlMap["home"], urlA)
        XCTAssertFalse(adapter.hasChanges(record: evidenceRecord, object: receiver))
    }

    @BigSyncBackgroundActor
    func testNonContractDataModelUsesAssetPreparationWindow() async throws {
        let (adapter, target, dir) = try await makeFixture(objectTypes: [Wave4DataBlobRow.self])
        defer { try? FileManager.default.removeItem(at: dir) }

        let row = Wave4DataBlobRow()
        row.id = "d1"
        row.blob = Data(repeating: 0xAB, count: 128)
        try target.write {
            target.add(row)
            row.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let tracking = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        let syncedEntity = try XCTUnwrap(tracking.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: "Wave4DataBlobRow.d1"
        ))
        let window = PersistentAssetManager.PreparationWindow()
        let record = try XCTUnwrap(try adapter.recordToUpload(
            syncedEntity: syncedEntity,
            isDummyRecord: false,
            targetReadSnapshot: target.freeze(),
            assetWindow: window
        ))
        let assetURL = try XCTUnwrap((record["blob"] as? CKAsset)?.fileURL)
        XCTAssertTrue(FileManager.default.fileExists(atPath: assetURL.path))
        adapter.persistentAssetManager.finish(window, keeping: [])
        XCTAssertFalse(FileManager.default.fileExists(atPath: assetURL.path))
    }

    func testPreparedRecordDeletionSupportsBothEvidenceAndIdentityRecordType() {
        let recordID = CKRecord.ID(recordName: "Wave4PhysicalSemanticRow.p1", zoneID: zoneID)
        let context = BigSyncRecordRebaseContext(
            namespace: "ns",
            account: "acct",
            binding: "binding",
            preservationNamespace: "pns"
        )
        let cut = BigSyncRecordEvidenceCut(context: context, cancellationGeneration: 1)
        let evidence = BigSyncPreparedDeletionEvidence(
            recordID: recordID,
            entityType: Wave4PhysicalSemanticRow.className(),
            cut: cut,
            revision: "rev-1",
            submissionIdentity: "sub-1",
            schemaSignature: "sig-1"
        )
        let deletion = PreparedRecordDeletion(
            recordID: recordID,
            generation: "gen-1",
            evidence: evidence,
            identityRecordType: Wave4PhysicalSemanticRow.className()
        )
        XCTAssertNotNil(deletion.evidence)
        XCTAssertEqual(deletion.evidence?.submissionIdentity, "sub-1")
        XCTAssertEqual(deletion.identityRecordType, Wave4PhysicalSemanticRow.className())
    }
}
