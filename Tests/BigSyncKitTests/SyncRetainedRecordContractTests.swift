import CloudKit
import Foundation
import Logging
import RealmSwift
import RealmSwiftGaps
import XCTest
@testable import BigSyncKit

#if DEBUG
private actor PriorityReplayStore: CloudKitRecordStore, CloudKitRecordFetching {
    private(set) var lookups = [CKRecord.ID]()
    private(set) var saves = [String]()
    private(set) var deletes = [CKRecord.ID]()
    private let beforeAssetRead: (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    private(set) var uploadedBytes: Data?

    init(beforeAssetRead: (@BigSyncBackgroundActor @Sendable () async throws -> Void)? = nil) {
        self.beforeAssetRead = beforeAssetRead
    }

    func fetchRecords(with recordIDs: [CKRecord.ID]) async throws -> [CKRecord.ID: Result<CKRecord, Error>] {
        lookups += recordIDs
        return Dictionary(uniqueKeysWithValues: recordIDs.map { ($0, .failure(CKError(.unknownItem))) })
    }

    func modifyRecords(saving records: [CKRecord], deleting recordIDs: [CKRecord.ID],
        savePolicy: CKModifyRecordsOperation.RecordSavePolicy, atomically: Bool)
        async throws -> CloudKitRecordMutationResults {
        if let beforeAssetRead, let asset = records.first?["bytes"] as? CKAsset {
            try await beforeAssetRead()
            uploadedBytes = try Data(contentsOf: XCTUnwrap(asset.fileURL))
        }
        saves += records.map(\.recordType)
        deletes += recordIDs
        return .init(saveResults: Dictionary(uniqueKeysWithValues: records.map { ($0.recordID, .success($0)) }),
                     deleteResults: Dictionary(uniqueKeysWithValues: recordIDs.map { ($0, .success(())) }))
    }
}

private final class ConflictDecisionAuthorityStore: NSObject, KeyValueStore {
    private var values: [String: Any] = [:]
    func object(forKey key: String) -> Any? { values[key] }
    func bool(forKey key: String) -> Bool { values[key] as? Bool ?? false }
    func set(value: Any?, forKey key: String) { values[key] = value }
    func set(boolValue: Bool, forKey key: String) { values[key] = boolValue }
    func removeObject(forKey key: String) { values.removeValue(forKey: key) }
    func synchronize() -> Bool { true }
}

/// Account validation needs identity providers only. Any accidental transport
/// request fails rather than contacting CloudKit or claiming server acceptance.
private final class ConflictDecisionAuthorityTransport: NSObject,
    CloudKitDatabaseAdapter, CloudKitChangeFeed, CloudKitSubscriptionStore,
    CloudKitZoneStore, CloudKitRecordStore, @unchecked Sendable {
    private enum Failure: Error { case unexpectedTransport }
    var databaseScope: CKDatabase.Scope { .private }
    func databaseChanges(since cursor: DatabaseChangeCursor?, resultsLimit: Int?)
        async throws -> CloudKitDatabaseChangePage { throw Failure.unexpectedTransport }
    func recordZoneChanges(in zoneID: CKRecordZone.ID, since cursor: RecordZoneChangeCursor?,
        desiredKeys: [CKRecord.FieldKey]?, resultsLimit: Int?)
        async throws -> CloudKitRecordZoneChangePage { throw Failure.unexpectedTransport }
    func subscription(withID identifier: CKSubscription.ID) async throws -> CKSubscription? {
        throw Failure.unexpectedTransport
    }
    func save(subscription: CKSubscription) async throws -> CKSubscription { throw Failure.unexpectedTransport }
    func deleteSubscription(withID identifier: CKSubscription.ID) async throws { throw Failure.unexpectedTransport }
    func recordZone(withID identifier: CKRecordZone.ID) async throws -> CKRecordZone { throw Failure.unexpectedTransport }
    func save(recordZone: CKRecordZone) async throws -> CKRecordZone { throw Failure.unexpectedTransport }
    func deleteRecordZone(withID identifier: CKRecordZone.ID) async throws { throw Failure.unexpectedTransport }
    func modifyRecords(saving records: [CKRecord], deleting recordIDs: [CKRecord.ID],
        savePolicy: CKModifyRecordsOperation.RecordSavePolicy, atomically: Bool)
        async throws -> CloudKitRecordMutationResults { throw Failure.unexpectedTransport }
}

/// A protocol fake that can reject one independently saved record while
/// retaining successful siblings. It archives every accepted record so the
/// integration test can inspect server state after a real adapter drain.
private actor JournalDrainTransport: CloudKitZoneStore, CloudKitRecordStore, CloudKitRecordFetching {
    struct Call: Sendable {
        let savedNames: [String]
        let deletedNames: [String]
    }

    private var rejectedRecordNames: Set<String>
    private var rejectionCode: CKError.Code
    private var rejectionUnderlyingCode: Int?
    private var conflictServerRecords = [String: Data]()
    private var records = [String: Data]()
    private var calls = [Call]()
    private var deleteFailure: Error?
    func failDeletes(_ error: Error) { deleteFailure = error }

    init(
        rejecting recordNames: Set<String> = [],
        code: CKError.Code = .quotaExceeded,
        underlyingProviderDetailCode: Int? = nil
    ) {
        rejectedRecordNames = recordNames
        rejectionCode = code
        rejectionUnderlyingCode = underlyingProviderDetailCode
    }

    func reject(
        _ recordNames: Set<String>,
        code: CKError.Code = .quotaExceeded,
        underlyingProviderDetailCode: Int? = nil
    ) {
        rejectedRecordNames = recordNames
        rejectionCode = code
        rejectionUnderlyingCode = underlyingProviderDetailCode
    }

    func conflictOnce(with serverRecord: CKRecord) throws {
        conflictServerRecords[serverRecord.recordID.recordName] = try NSKeyedArchiver.archivedData(
            withRootObject: serverRecord, requiringSecureCoding: true)
    }
    func history() -> [Call] { calls }

    func seed(_ record: CKRecord) throws {
        records[record.recordID.recordName] = try NSKeyedArchiver.archivedData(
            withRootObject: record, requiringSecureCoding: true)
    }

    func serverRecord(named name: String) throws -> CKRecord? {
        guard let data = records[name] else { return nil }
        return try NSKeyedUnarchiver.unarchivedObject(ofClass: CKRecord.self, from: data)
    }

    func recordZone(withID identifier: CKRecordZone.ID) async throws -> CKRecordZone {
        CKRecordZone(zoneID: identifier)
    }
    func save(recordZone: CKRecordZone) async throws -> CKRecordZone { recordZone }
    func deleteRecordZone(withID identifier: CKRecordZone.ID) async throws {}

    func fetchRecords(with recordIDs: [CKRecord.ID]) async throws -> [CKRecord.ID: Result<CKRecord, Error>] {
        Dictionary(uniqueKeysWithValues: recordIDs.map { recordID in
            guard let data = records[recordID.recordName],
                  let record = try? NSKeyedUnarchiver.unarchivedObject(ofClass: CKRecord.self, from: data) else {
                return (recordID, .failure(CKError(.unknownItem)))
            }
            return (recordID, .success(record))
        })
    }

    func modifyRecords(saving recordsToSave: [CKRecord], deleting recordIDs: [CKRecord.ID],
        savePolicy: CKModifyRecordsOperation.RecordSavePolicy, atomically: Bool)
        async throws -> CloudKitRecordMutationResults {
        calls.append(.init(savedNames: recordsToSave.map { $0.recordID.recordName },
                           deletedNames: recordIDs.map(\.recordName)))
        var saves = [CKRecord.ID: Result<CKRecord, Error>]()
        var deletes = [CKRecord.ID: Result<Void, Error>]()
        for record in recordsToSave {
            if let conflictBytes = conflictServerRecords.removeValue(forKey: record.recordID.recordName) {
                guard let serverRecord = try NSKeyedUnarchiver.unarchivedObject(
                    ofClass: CKRecord.self, from: conflictBytes) else {
                    throw CocoaError(.coderReadCorrupt)
                }
                records[record.recordID.recordName] = conflictBytes
                saves[record.recordID] = .failure(CKError(.serverRecordChanged, userInfo: [
                    CKRecordChangedErrorServerRecordKey: serverRecord,
                ]))
            } else if rejectedRecordNames.contains(record.recordID.recordName) {
                let userInfo: [String: Any] = rejectionUnderlyingCode.map {
                    [NSUnderlyingErrorKey: NSError(domain: "CKInternalErrorDomain", code: $0)]
                } ?? [:]
                saves[record.recordID] = .failure(CKError(rejectionCode, userInfo: userInfo))
            } else {
                let bytes = try NSKeyedArchiver.archivedData(withRootObject: record, requiringSecureCoding: true)
                records[record.recordID.recordName] = bytes
                guard let saved = try NSKeyedUnarchiver.unarchivedObject(
                    ofClass: CKRecord.self, from: bytes) else {
                    throw CocoaError(.coderReadCorrupt)
                }
                saves[record.recordID] = .success(saved)
            }
        }
        if !recordIDs.isEmpty, let deleteFailure { throw deleteFailure }
        for recordID in recordIDs {
            if records.removeValue(forKey: recordID.recordName) == nil {
                deletes[recordID] = .failure(CKError(.unknownItem))
            } else {
                deletes[recordID] = .success(())
            }
        }
        return .init(saveResults: saves, deleteResults: deletes)
    }
}
#endif

@objc(RevokingContractNote)
private final class RevokingContractNote: Object, ChangeMetadataRecordable, BigSyncRecordContractProviding {
    override class func shouldIncludeInDefaultSchema() -> Bool { false }
    // A synchronous getter can reenter the same Realm. Keep this one-shot
    // callback on the validating thread and clear it before recursive calls.
    static var onContract: (() -> Void)? {
        get { Thread.current.threadDictionary["RevokingContractNote.hook"] as? () -> Void }
        set { Thread.current.threadDictionary["RevokingContractNote.hook"] = newValue }
    }
    @TaskLocal static var duringDisappearance: (() -> Void)?
    static var bigSyncRecordContract: BigSyncRecordContract {
        onContract?()
        duringDisappearance?()
        return BigSyncRecordContract(policy: .independentFields, deletion: .versionedNote, preserveConflictingFields: ["text"])
    }
    @Persisted(primaryKey: true) var id = UUID()
    @Persisted var text = ""
    @Persisted var createdAt = Date()
    @Persisted var modifiedAt = Date()
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false
}

@objc(RetainedContractRow)
private final class RetainedContractRow: Object, ChangeMetadataRecordable, BigSyncRecordContractProviding {
    override class func shouldIncludeInDefaultSchema() -> Bool { false }

    static let bigSyncRecordContract = BigSyncRecordContract(
        policy: .lifetimeBundle(lifetimeField: "epoch", independentFields: ["title"]),
        deletion: .retained, semanticMetadataFields: ["createdAt"],
        expectedFields: ["epoch", "title", "count", "isDeleted", "createdAt", "bytes", "members", "counts"])
    @Persisted(primaryKey: true) var id = "article"
    @Persisted var epoch = "E0"
    @Persisted var title = "original"
    @Persisted var count = 0
    @Persisted var bytes = Data()
    @Persisted var members: MutableSet<String>
    @Persisted var counts: Map<String, Int>
    @Persisted var createdAt = Date(timeIntervalSinceReferenceDate: 1)
    @Persisted var modifiedAt = Date(timeIntervalSinceReferenceDate: 1)
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false
}

@objc(ContractRecoveryNote)
private final class ContractRecoveryNote: Object, ChangeMetadataRecordable, BigSyncRecordContractProviding {
    override class func shouldIncludeInDefaultSchema() -> Bool { false }

    static let bigSyncRecordContract = BigSyncRecordContract(
        policy: .independentFields, preserveConflictingFields: ["text"])
    @Persisted(primaryKey: true) var id = UUID()
    @Persisted var text = "original"
    @Persisted var isDone: Bool?
    @Persisted var createdAt = Date(timeIntervalSinceReferenceDate: 1)
    @Persisted var modifiedAt = Date(timeIntervalSinceReferenceDate: 1)
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false
}

@objc(UnadoptedContractRow)
private final class UnadoptedContractRow: Object, ChangeMetadataRecordable {
    override class func shouldIncludeInDefaultSchema() -> Bool { false }

    @Persisted(primaryKey: true) var id = "plain"
    @Persisted var text = "local"
    @Persisted var createdAt = Date(timeIntervalSinceReferenceDate: 1)
    @Persisted var modifiedAt = Date(timeIntervalSinceReferenceDate: 1)
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false
}

@objc(BoundContractControl)
private final class BoundContractControl: Object, ChangeMetadataRecordable,
    BigSyncRecordContractProviding, BigSyncInboundSemanticReplacementValidating,
    BigSyncInboundPendingSemanticReplacementValidating {
    override class func shouldIncludeInDefaultSchema() -> Bool { false }

    static let bigSyncRecordContract = BigSyncRecordContract(
        policy: .lifetimeBundle(lifetimeField: "epoch", independentFields: []), deletion: .retained)
    @Persisted(primaryKey: true) var id = "control"
    @Persisted var epoch = "E0"
    @Persisted var digest = ""
    @Persisted var createdAt = Date(timeIntervalSinceReferenceDate: 1)
    @Persisted var modifiedAt = Date(timeIntervalSinceReferenceDate: 1)
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false
    static func validateInboundSemanticReplacement(_ record: CKRecord, existingObject: Object?) throws {
        guard let local = existingObject as? BoundContractControl else { return }
        if record["epoch"] as? String == local.epoch, !local.digest.isEmpty,
           record["digest"] as? String != local.digest { throw CocoaError(.coderReadCorrupt) }
    }
    static func validateInboundSemanticPredecessorOfPendingMutation(
        _ record: CKRecord, existingObject: Object
    ) throws {
        guard let local = existingObject as? BoundContractControl,
              record["epoch"] as? String == local.epoch,
              record["digest"] as? String == "", !local.digest.isEmpty else {
            throw CocoaError(.coderReadCorrupt)
        }
    }
}

final class SyncRetainedRecordContractTests: XCTestCase {
    @BigSyncBackgroundActor
    private lazy var realmFixtureOwner = RealmAdapterFixtureOwner(testCase: self)

    private let nonce = UUID(uuidString: "00000000-0000-0000-0000-000000000001")!

    @BigSyncBackgroundActor
    private func fixture(priorities: [String] = [], noteAuthority: Bool = false, revokingModel: Bool = false) async throws -> (RealmSwiftAdapter, Realm) {
        var config = Realm.Configuration()
        config.inMemoryIdentifier = "retained-target-" + UUID().uuidString
        config.objectTypes = [RetainedContractRow.self, BoundContractControl.self, ContractRecoveryNote.self,
                              UnadoptedContractRow.self, W1VersionedNote.self, BigSyncPendingMutation.self]
        if revokingModel { config.objectTypes?.append(RevokingContractNote.self) }
        BigSyncMutationPolicy.enableRecordRebasing(in: &config)
        BigSyncMutationPolicy(excludedClassNames: []).install(configurations: [config],
            mutationJournalIdentityProvider: {
                var identity = BigSyncMutationJournalIdentity(installationIdentifier: "local",
                    replicaBindingGenerationIdentifier: "binding")
                guard noteAuthority else { return identity }
                identity.recordAuthority = (BigSyncRecordTransport(containerIdentifier: "iCloud.test.retained-contract",
                    databaseScopeRawValue: CKDatabase.Scope.private.rawValue, zoneID: .init(zoneName: "retained-contract")),
                    "account")
                return identity
            })
        var tracking = RealmSwiftAdapter.defaultPersistenceConfiguration()
        tracking.inMemoryIdentifier = "retained-tracking-" + UUID().uuidString
        let adapter = RealmSwiftAdapter(persistenceRealmConfiguration: tracking,
            targetRealmConfigurations: [config], excludedClassNames: [], priorityEntityTypeNames: priorities,
            recordZoneID: .init(zoneName: "retained-contract"), logger: Logger(label: "RetainedContractTests"), startSetupTask: false)
        realmFixtureOwner.own(adapter)
        adapter.mergePolicy = .custom
        try await adapter.resetSyncCaches()
        adapter.invalidateTokens()
        try await adapter.activateReplicaBinding(accountScopeIdentifier: "account", replicaBindingGenerationIdentifier: "binding")
        try await adapter.activateTransportNamespace(containerIdentifier: "iCloud.test.retained-contract", databaseScope: .private)
        return (adapter, try XCTUnwrap(adapter.realmProvider?.targetReaderRealms?.first))
    }

    private func record(_ adapter: RealmSwiftAdapter, epoch: String = "E0", title: String = "original",
                        count: Int = 0, deleted: Bool = false, time: Double = 10, created: Double = 1) -> CKRecord {
        let record = CKRecord(recordType: RetainedContractRow.className(),
            recordID: .init(recordName: RetainedContractRow.className() + ".article", zoneID: adapter.recordZoneID))
        record["epoch"] = epoch as CKRecordValue
        record["title"] = title as CKRecordValue
        record["count"] = count as CKRecordValue
        record["bytes"] = Data() as CKRecordValue
        record["isDeleted"] = deleted as CKRecordValue
        record["createdAt"] = Date(timeIntervalSinceReferenceDate: created) as CKRecordValue
        record["modifiedAt"] = Date(timeIntervalSinceReferenceDate: time) as CKRecordValue
        record["explicitlyModifiedAt"] = Date(timeIntervalSinceReferenceDate: time) as CKRecordValue
        return record
    }

    @BigSyncBackgroundActor
    private func deliver(_ records: [CKRecord], to adapter: RealmSwiftAdapter) async throws -> [InboundLiveResult] {
        let results = try await adapter.saveChanges(in: records, forceSave: false)
        try await adapter.persistImportedChanges()
        try await adapter.didFinishImport()
        return results
    }

    private func value(_ realm: Realm) throws -> RetainedContractRow {
        try XCTUnwrap(realm.object(ofType: RetainedContractRow.self, forPrimaryKey: "article"))
    }

    @BigSyncBackgroundActor
    private func requireQuiet(_ adapter: RealmSwiftAdapter) async throws {
        try await adapter.didFinishImport()
        let saves = try await adapter.prepareUploadBatch(limit: 50)
        let deletes = try await adapter.prepareDeletionBatch(limit: 50)
        XCTAssertTrue(saves.records.isEmpty)
        XCTAssertTrue(deletes.recordIDs.isEmpty)
        XCTAssertFalse(try adapter.hasPendingChangesAtTerminalBoundary())
    }

    @BigSyncBackgroundActor
    func testRetainedSubmissionMustStillAuthorizeTransportAfterPreparation() async throws {
        let (adapter, realm) = try await fixture()
        let object = RetainedContractRow()
        try realm.write {
            realm.add(object)
            object.title = "first"
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let prepared = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
        XCTAssertEqual(prepared.count, 1)
        let submission = try XCTUnwrap(realm.objects(BigSyncRecordSubmission.self).first)
        let original = submission.payload
        try realm.write {
            object.title = "later"
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        // The original candidate could already have reached the server.
        XCTAssertNoThrow(try adapter.validateCurrentUploadTargets(prepared))
        try realm.write { submission.payload = Data("replacement".utf8) }
        XCTAssertThrowsError(try adapter.validateCurrentUploadTargets(prepared)) {
            XCTAssertTrue($0 is RealmSwiftInboundTargetChangedError)
        }
        try realm.write { submission.payload = original }
        XCTAssertNoThrow(try adapter.validateCurrentUploadTargets(prepared))
        try realm.write { realm.delete(submission) }
        XCTAssertThrowsError(try adapter.validateCurrentUploadTargets(prepared)) {
            XCTAssertTrue($0 is RealmSwiftInboundTargetChangedError)
        }
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).count, 1)
        XCTAssertEqual(object.title, "later")
    }

    @BigSyncBackgroundActor
    func testClearIsASaveAndItsAcknowledgementRetainsTheRow() async throws {
        let (adapter, realm) = try await fixture()
        _ = try await deliver([record(adapter, count: 7)], to: adapter)
        let object = try value(realm)
        let oldRevision = try XCTUnwrap(realm.objects(BigSyncRecordBaseline.self).first).revision
        try realm.write {
            object.epoch = try BigSyncLifetimeID.next(after: object.epoch, nonce: nonce)
            object.count = 0
            object.isDeleted = true
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        XCTAssertEqual(realm.objects(BigSyncRecordBaseline.self).first?.revision, oldRevision)
        XCTAssertEqual(realm.objects(BigSyncRecordBaseline.self).first?.isComparisonInvalidated, false)
        try await adapter.didFinishImport()
        let deletes = try await adapter.prepareDeletionBatch(limit: 10)
        XCTAssertTrue(deletes.recordIDs.isEmpty)
        let saves = try await adapter.prepareUploadBatch(limit: 10)
        XCTAssertEqual(saves.records.count, 1)
        XCTAssertEqual(saves.records.first?["isDeleted"] as? Bool, true)
        XCTAssertEqual(realm.objects(BigSyncRecordSubmission.self).count, 1)
        try await adapter.acknowledgeUploadedRecords(saves.records, from: saves)
        try await adapter.cleanUp()
        XCTAssertTrue(try value(realm).isDeleted)
        XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
        let revision = realm.objects(BigSyncRecordBaseline.self).first?.revision
        try await requireQuiet(adapter)
        XCTAssertEqual(realm.objects(BigSyncRecordBaseline.self).first?.revision, revision)
    }

    @BigSyncBackgroundActor
    func testLateSavedClearDoesNotAcknowledgeReopenedLifetime() async throws {
        let (adapter, realm) = try await fixture()
        _ = try await deliver([record(adapter)], to: adapter)
        let object = try value(realm)
        try realm.write {
            object.epoch = try BigSyncLifetimeID.next(after: object.epoch, nonce: nonce)
            object.isDeleted = true
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let clear = try await adapter.prepareUploadBatch(limit: 10)
        try realm.write {
            object.epoch = try BigSyncLifetimeID.next(after: object.epoch, nonce: nonce)
            object.isDeleted = false
            object.count = 3
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let successor = object.epoch
        try await adapter.acknowledgeUploadedRecords(clear.records, from: clear)
        try await adapter.didFinishImport()
        XCTAssertFalse(object.isDeleted)
        XCTAssertEqual(object.epoch, successor)
        let next = try await adapter.prepareUploadBatch(limit: 10)
        XCTAssertEqual(next.records.count, 1)
        XCTAssertEqual(next.records.first?["count"] as? Int, 3)
        try await adapter.acknowledgeUploadedRecords(next.records, from: next)
        try await requireQuiet(adapter)
    }

    @BigSyncBackgroundActor
    func testIdenticalContractReplayAdvancesEvidenceWithoutReportingNewData() async throws {
        let (adapter, realm) = try await fixture()
        let incoming = record(adapter)
        let inserted = try await deliver([incoming], to: adapter)
        XCTAssertTrue(InboundProcessingOutcomes(liveResults: inserted).appliedModelChanges)
        let replay = try await deliver([incoming], to: adapter)
        XCTAssertFalse(InboundProcessingOutcomes(liveResults: replay).appliedModelChanges)
        XCTAssertEqual(try value(realm).title, "original")
        let edited = try await deliver([record(adapter, title: "edited", time: 20)], to: adapter)
        XCTAssertTrue(InboundProcessingOutcomes(liveResults: edited).appliedModelChanges)
        XCTAssertEqual(try value(realm).title, "edited")
    }

    @BigSyncBackgroundActor
    func testReceivedClearThenReopenCanEachReachQuietState() async throws {
        let (adapter, realm) = try await fixture()
        let first = try BigSyncLifetimeID.next(after: "E0", nonce: nonce)
        let second = try BigSyncLifetimeID.next(after: first, nonce: nonce)
        _ = try await deliver([record(adapter, epoch: first, deleted: true)], to: adapter)
        XCTAssertTrue(try value(realm).isDeleted)
        XCTAssertFalse(try XCTUnwrap(realm.objects(BigSyncRecordBaseline.self).first).isComparisonInvalidated)
        try await adapter.cleanUp()
        _ = try value(realm)
        _ = try await deliver([record(adapter, epoch: second)], to: adapter)
        XCTAssertFalse(try value(realm).isDeleted)
        try await requireQuiet(adapter)
    }

    @BigSyncBackgroundActor
    func testIndependentTitleDoesNotKeepPredecessorCreatedAt() async throws {
        let (adapter, realm) = try await fixture()
        _ = try await deliver([record(adapter, count: 7, created: 1)], to: adapter)
        let object = try value(realm)
        try realm.write { object.title = "mine"; object.refreshChangeMetadata(explicitlyModified: true) }
        let next = try BigSyncLifetimeID.next(after: "E0", nonce: nonce)
        _ = try await deliver([record(adapter, epoch: next, created: 99)], to: adapter)
        XCTAssertEqual(object.title, "mine")
        XCTAssertEqual(object.createdAt, Date(timeIntervalSinceReferenceDate: 99))
        XCTAssertEqual(object.count, 0)
        XCTAssertEqual(object.epoch, next)
    }

    @BigSyncBackgroundActor
    func testOlderClearCannotUndoAcknowledgedReopen() async throws {
        let (adapter, realm) = try await fixture()
        let clear = try BigSyncLifetimeID.next(after: "E0", nonce: nonce)
        let live = try BigSyncLifetimeID.next(after: clear, nonce: nonce)
        _ = try await deliver([record(adapter, epoch: live, count: 3)], to: adapter)
        _ = try await deliver([record(adapter, epoch: clear, deleted: true, time: 9_999)], to: adapter)
        XCTAssertFalse(try value(realm).isDeleted)
        XCTAssertEqual(try value(realm).epoch, live)
        let save = try await adapter.prepareUploadBatch(limit: 10)
        XCTAssertEqual(save.records.first?["epoch"] as? String, live)
        try await adapter.acknowledgeUploadedRecords(save.records, from: save)
        try await requireQuiet(adapter)
    }

    // Missing comparison evidence is not permission to reverse the reset's
    // own order. These simulate absent, invalidated and unusable local evidence
    // without inventing a server baseline or changing a user mutation journal.
    @BigSyncBackgroundActor
    private func makeComparisonEvidenceUnusable(_ mode: Int, in realm: Realm) throws {
        let baseline = try XCTUnwrap(realm.objects(BigSyncRecordBaseline.self).first)
        try realm.write {
            switch mode {
            case 0: realm.delete(baseline)
            case 1: baseline.isComparisonInvalidated = true
            case 2: baseline.namespace = "previous-transport-namespace"
            default: baseline.schemaSignature = "previous-contract-signature"
            }
        }
    }

    @BigSyncBackgroundActor
    func testMissingComparisonEvidenceCannotRollBackAcknowledgedReopen() async throws {
        for mode in 0..<4 {
            let (adapter, realm) = try await fixture()
            let clear = try BigSyncLifetimeID.next(after: "E0", nonce: nonce)
            let live = try BigSyncLifetimeID.next(after: clear, nonce: nonce)
            _ = try await deliver([record(adapter, epoch: live, count: 3, created: 99)], to: adapter)
            XCTAssertTrue(realm.objects(BigSyncPendingMutation.self).isEmpty)
            try makeComparisonEvidenceUnusable(mode, in: realm)
            _ = try await deliver([record(adapter, epoch: clear, title: "incoming title",
                deleted: true, time: 9_999)], to: adapter)
            let object = try value(realm)
            XCTAssertEqual(object.epoch, live, "evidence mode \(mode)")
            XCTAssertFalse(object.isDeleted)
            XCTAssertEqual(object.count, 3)
            XCTAssertEqual(object.createdAt, Date(timeIntervalSinceReferenceDate: 99))
            XCTAssertEqual(object.title, "incoming title")
            XCTAssertFalse(realm.objects(BigSyncPendingMutation.self).isEmpty)
            let save = try await adapter.prepareUploadBatch(limit: 10)
            XCTAssertEqual(save.records.count, 1)
            XCTAssertEqual(save.records.first?["epoch"] as? String, live)
            try await adapter.acknowledgeUploadedRecords(save.records, from: save)
            let revision = realm.objects(BigSyncRecordBaseline.self).first?.revision
            try await requireQuiet(adapter)
            XCTAssertEqual(realm.objects(BigSyncRecordBaseline.self).first?.revision, revision)
        }
    }

    @BigSyncBackgroundActor
    func testMissingComparisonEvidenceCannotResurrectNewerClear() async throws {
        for mode in 0..<4 {
            let (adapter, realm) = try await fixture()
            let live = try BigSyncLifetimeID.next(after: "E0", nonce: nonce)
            let clear = try BigSyncLifetimeID.next(after: live, nonce: nonce)
            _ = try await deliver([record(adapter, epoch: clear, deleted: true, created: 99)], to: adapter)
            XCTAssertTrue(realm.objects(BigSyncPendingMutation.self).isEmpty)
            try makeComparisonEvidenceUnusable(mode, in: realm)
            _ = try await deliver([record(adapter, epoch: live, count: 7, time: 9_999)], to: adapter)
            let object = try value(realm)
            XCTAssertEqual(object.epoch, clear, "evidence mode \(mode)")
            XCTAssertTrue(object.isDeleted)
            XCTAssertEqual(object.count, 0)
            XCTAssertEqual(object.createdAt, Date(timeIntervalSinceReferenceDate: 99))
            let deletes = try await adapter.prepareDeletionBatch(limit: 10)
            XCTAssertTrue(deletes.recordIDs.isEmpty)
            let save = try await adapter.prepareUploadBatch(limit: 10)
            XCTAssertEqual(save.records.count, 1)
            XCTAssertEqual(save.records.first?["epoch"] as? String, clear)
            try await adapter.acknowledgeUploadedRecords(save.records, from: save)
            try await requireQuiet(adapter)
        }
    }

    @BigSyncBackgroundActor
    func testMissingComparisonEvidenceStillAcceptsGenuineSuccessor() async throws {
        let (adapter, realm) = try await fixture()
        let live = try BigSyncLifetimeID.next(after: "E0", nonce: nonce)
        let clear = try BigSyncLifetimeID.next(after: live, nonce: nonce)
        _ = try await deliver([record(adapter, epoch: live, count: 7)], to: adapter)
        try makeComparisonEvidenceUnusable(0, in: realm)
        _ = try await deliver([record(adapter, epoch: clear, deleted: true)], to: adapter)
        XCTAssertEqual(try value(realm).epoch, clear)
        XCTAssertTrue(try value(realm).isDeleted)
        XCTAssertEqual(try value(realm).count, 0)
        try await requireQuiet(adapter)
    }

    @BigSyncBackgroundActor
    func testPhysicalDeletionIsQuarantinedWithoutInventingLifecycle() async throws {
        let (adapter, realm) = try await fixture()
        let incoming = record(adapter, count: 3)
        _ = try await deliver([incoming], to: adapter)
        let revision = realm.objects(BigSyncRecordBaseline.self).first?.revision
        let outcomes = try await adapter.deleteRecords(with: [incoming.recordID])
        guard case let .quarantined(lineage) = outcomes.first?.disposition else { return XCTFail("Expected durable quarantine") }
        XCTAssertNotNil(adapter.realmProvider?.persistenceRealm?.object(ofType: BigSyncInboundSemanticQuarantine.self, forPrimaryKey: lineage))
        XCTAssertFalse(try value(realm).isDeleted)
        XCTAssertEqual(realm.objects(BigSyncRecordBaseline.self).first?.revision, revision)
        try await adapter.cleanUp()
        XCTAssertEqual(try value(realm).count, 3)
    }

    @BigSyncBackgroundActor
    func testLostFirstUploadReplyPreservesLaterTypingWhenServerValueReturns() async throws {
        let (adapter, realm) = try await fixture()
        let object = RetainedContractRow()
        try realm.write {
            realm.add(object)
            object.title = "V1"
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let sent = try await adapter.prepareUploadBatch(limit: 10)
        XCTAssertEqual(sent.records.count, 1)
        // Capture a separate server-owned copy before upload temporary files
        // are retired. A fetched CloudKit asset has independent file storage.
        let accepted = try BigSyncRecordPayload.encode(try XCTUnwrap(sent.records.first))
        try realm.write { object.title = "V2"; object.refreshChangeMetadata(explicitlyModified: true) }
        try await adapter.didFinishImport()
        let retry = try await adapter.prepareUploadBatch(limit: 10)
        XCTAssertEqual(retry.records.first?["title"] as? String, "V1")
        let serverCopy = try BigSyncRecordPayload.decode(accepted)
        _ = try await deliver([serverCopy], to: adapter)
        XCTAssertEqual(object.title, "V2")
        XCTAssertTrue(realm.objects(BigSyncRecordConflict.self).isEmpty)
        let latest = try await adapter.prepareUploadBatch(limit: 10)
        XCTAssertEqual(latest.records.first?["title"] as? String, "V2")
        try await adapter.acknowledgeUploadedRecords(latest.records, from: latest)
        try await requireQuiet(adapter)
    }

    @BigSyncBackgroundActor
    func testSubmittedAssetsAreIndependentOfTemporaryAssetFiles() async throws {
        let (adapter, realm) = try await fixture()
        let object = RetainedContractRow()
        let data = Data(repeating: 42, count: 1024)
        try realm.write { realm.add(object); object.bytes = data; object.refreshChangeMetadata(explicitlyModified: true) }
        try await adapter.didFinishImport()
        let first = try await adapter.prepareUploadBatch(limit: 10)
        let firstAsset = try XCTUnwrap(first.records.first?["bytes"] as? CKAsset)
        if let url = firstAsset.fileURL { try FileManager.default.removeItem(at: url) }
        // didFinishImport clears the manager's path cache as it does after an
        // interrupted upload. The durable candidate must rematerialize bytes.
        try await adapter.didFinishImport()
        let retry = try await adapter.prepareUploadBatch(limit: 10)
        let asset = try XCTUnwrap(retry.records.first?["bytes"] as? CKAsset)
        XCTAssertEqual(try Data(contentsOf: XCTUnwrap(asset.fileURL)), data)
    }

    @BigSyncBackgroundActor
    func testTerminalAssetCleanupIsolatesLiveOwnersAndReclaimsAbandonedSlots() throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString, isDirectory: true)
        realmFixtureOwner.ownDirectory(root)
        var first: PersistentAssetManager? = PersistentAssetManager(identifier: "shared", rootDirectoryURL: root)
        var second: PersistentAssetManager? = PersistentAssetManager(identifier: "shared", rootDirectoryURL: root)
        let firstBytes = Data([1, 2, 3])
        let firstURL = try XCTUnwrap(first).store(data: firstBytes, forRecordID: "row", propertyName: "bytes")
        let secondURL = try XCTUnwrap(second).store(data: Data([4]), forRecordID: "row", propertyName: "bytes")
        XCTAssertNotEqual(firstURL.deletingLastPathComponent(), secondURL.deletingLastPathComponent())

        try XCTUnwrap(second).clearAssetFiles()
        XCTAssertFalse(FileManager.default.fileExists(atPath: secondURL.path))
        XCTAssertEqual(try Data(contentsOf: firstURL), firstBytes)

        let abandonedURL = try XCTUnwrap(second).store(data: Data([5]), forRecordID: "row", propertyName: "bytes")
        first = nil
        second = nil
        let restarted = PersistentAssetManager(identifier: "shared", rootDirectoryURL: root)
        restarted.clearAssetFiles()
        XCTAssertFalse(FileManager.default.fileExists(atPath: firstURL.path))
        XCTAssertFalse(FileManager.default.fileExists(atPath: abandonedURL.path))
    }

    @BigSyncBackgroundActor
    func testUnbasedConflictPreservesBothValuesAndHasAResolutionPath() async throws {
        let (adapter, realm) = try await fixture()
        let object = RetainedContractRow()
        try realm.write { realm.add(object); object.title = "mine"; object.refreshChangeMetadata(explicitlyModified: true) }
        let remote = record(adapter, title: "theirs")
        let first = try await deliver([remote], to: adapter)
        guard case let .quarantined(lineage) = first.first?.disposition else { return XCTFail("Expected preserved conflict") }
        XCTAssertNotNil(adapter.realmProvider?.persistenceRealm?.object(ofType: BigSyncInboundSemanticQuarantine.self, forPrimaryKey: lineage))
        XCTAssertEqual(object.title, "mine")
        _ = try await deliver([remote], to: adapter)
        XCTAssertEqual(realm.objects(BigSyncRecordConflict.self).count, 1, "Redelivery must not grow preservation history")
        let snapshot = try XCTUnwrap(try adapter.unresolvedRecordConflicts().first)
        let blocked = try await adapter.prepareUploadBatch(limit: 10)
        XCTAssertTrue(blocked.records.isEmpty)
        XCTAssertThrowsError(try adapter.hasPendingChangesAtTerminalBoundary())
        try await adapter.resolveRecordConflict(id: snapshot.id, expectedGeneration: snapshot.generation, choice: .keepLocal)
        XCTAssertTrue(try adapter.unresolvedRecordConflicts().isEmpty)
        XCTAssertEqual(object.title, "mine")
        let saves = try await adapter.prepareUploadBatch(limit: 10)
        XCTAssertEqual(saves.records.count, 1)
        try await adapter.acknowledgeUploadedRecords(saves.records, from: saves)
        try await requireQuiet(adapter)
        XCTAssertTrue(adapter.realmProvider?.persistenceRealm?.objects(BigSyncInboundSemanticQuarantine.self).isEmpty == true)
    }

    @BigSyncBackgroundActor
    func testNewIncomingConflictSupersedesCapturedDecisionAndRefresh() async throws {
        let (adapter, realm, object, old) = try await unbasedRecoveryFixture()
        let second = record(adapter, title: "second", time: 30)
        _ = try await deliver([second], to: adapter)
        _ = try await deliver([second], to: adapter)
        let reviews = try adapter.unresolvedRecordConflicts()
        XCTAssertEqual(reviews.count, 1)
        let current = try XCTUnwrap(reviews.first)
        XCTAssertEqual(current.incomingTitle, "second")
        XCTAssertEqual(current.generation, old.generation)
        XCTAssertNotEqual(current.id, old.id)
        for choice in [BigSyncRecordConflictChoice.useIncoming, .keepLocal] {
            do {
                try await adapter.resolveRecordConflict(id: old.id,
                    expectedGeneration: old.generation, choice: choice)
                XCTFail("Superseded review was accepted")
            } catch BigSyncRecordContractError.staleConflict {}
        }
        do {
            try await adapter.refreshRecordConflict(old.id)
            XCTFail("Refresh cannot promote a superseded server version")
        } catch BigSyncRecordContractError.staleConflict {}
        XCTAssertEqual(object.title, "mine")
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, old.generation)
        XCTAssertEqual(try exportedConflictValues(adapter).count, 2)
        try await adapter.resolveRecordConflict(id: current.id,
            expectedGeneration: current.generation, choice: .useIncoming)
        XCTAssertEqual(object.title, "second")
        XCTAssertTrue(try adapter.unresolvedRecordConflicts().isEmpty)
        XCTAssertEqual(try exportedConflictValues(adapter).count, 2)
    }

#if DEBUG
    @BigSyncBackgroundActor
    func testTerminalImportCleanupDuringConflictDecisionPreservesIncomingAsset() async throws {
        let (adapter, realm) = try await fixture()
        let object = RetainedContractRow()
        try realm.write {
            realm.add(object)
            object.title = "mine"
            object.bytes = Data([1])
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let incomingBytes = Data([2, 3, 4])
        let remote = record(adapter, title: "theirs")
        let sourceURL = try adapter.persistentAssetManager.store(data: incomingBytes,
            forRecordID: remote.recordID.recordName, propertyName: "bytes")
        remote["bytes"] = CKAsset(fileURL: sourceURL)
        defer {
            adapter._testBeforeRecordConflictDecisionWrite = nil
            adapter.persistentAssetManager.clearAssetFiles()
        }
        _ = try await deliver([remote], to: adapter)
        XCTAssertFalse(FileManager.default.fileExists(atPath: sourceURL.path))
        let review = try XCTUnwrap(try adapter.unresolvedRecordConflicts().first)
        adapter._testBeforeRecordConflictDecisionWrite = {
            try await adapter.didFinishImport()
        }

        try await adapter.resolveRecordConflict(id: review.id, expectedGeneration: review.generation,
            choice: .useIncoming, reviewedSnapshot: review)

        XCTAssertEqual(object.title, "theirs")
        XCTAssertEqual(object.bytes, incomingBytes)
        XCTAssertFalse(adapter.hasCurrentRecordConflict(id: review.id))
    }

    @BigSyncBackgroundActor
    func testDecisionUsesCommittedPayloadDuringAnotherOwnersProvisionalEdit() async throws {
        let (adapter, realm, object, old) = try await unbasedRecoveryFixture()
        let row = try XCTUnwrap(realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: old.id))
        let replacement = try BigSyncRecordPayload.encode(record(adapter, title: "uncommitted"))
        try realm.beginWrite()
        defer {
            adapter._testBeforeRecordConflictDecisionWrite = nil
            if realm.isInWriteTransaction { realm.cancelWrite() }
        }
        row.incomingPayload = replacement
        adapter._testBeforeRecordConflictDecisionWrite = {
            XCTAssertTrue(realm.isInWriteTransaction)
            if realm.isInWriteTransaction { realm.cancelWrite() }
        }
        try await adapter.resolveRecordConflict(id: old.id, expectedGeneration: old.generation,
            choice: .useIncoming, reviewedSnapshot: old)
        XCTAssertEqual(object.title, "theirs")
        XCTAssertFalse(adapter.hasCurrentRecordConflict(id: old.id))
    }

    @BigSyncBackgroundActor
    func testDecisionRejectsPayloadChangedUnderSameIDDuringWriterWait() async throws {
        let (adapter, realm, object, old) = try await unbasedRecoveryFixture()
        let replacement = try BigSyncRecordPayload.encode(record(adapter, title: "different", time: 31))
        adapter._testBeforeRecordConflictDecisionWrite = {
            let current = try XCTUnwrap(realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: old.id))
            try realm.write { current.incomingPayload = replacement }
        }
        defer { adapter._testBeforeRecordConflictDecisionWrite = nil }
        do {
            try await adapter.resolveRecordConflict(id: old.id, expectedGeneration: old.generation, choice: .useIncoming)
            XCTFail("Archive bytes changed during admission")
        } catch BigSyncRecordContractError.staleConflict {}
        XCTAssertEqual(object.title, "mine")
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, old.generation)
        XCTAssertTrue(adapter.hasCurrentRecordConflict(id: old.id))
    }

    @BigSyncBackgroundActor
    func testConflictRechecksCurrentReviewAfterWriterWait() async throws {
        let (adapter, realm, object, old) = try await unbasedRecoveryFixture()
        let second = record(adapter, title: "second", time: 30)
        adapter._testBeforeRecordConflictDecisionWrite = {
            _ = try await adapter.saveChanges(in: [second], forceSave: false)
        }
        defer { adapter._testBeforeRecordConflictDecisionWrite = nil }
        do {
            try await adapter.resolveRecordConflict(id: old.id,
                expectedGeneration: old.generation, choice: .useIncoming)
            XCTFail("A decision lost authority while waiting for the writer")
        } catch BigSyncRecordContractError.staleConflict {}
        XCTAssertEqual(object.title, "mine")
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, old.generation)
        XCTAssertEqual(try adapter.unresolvedRecordConflicts().first?.incomingTitle, "second")
    }

#endif

    @BigSyncBackgroundActor
    func testReviewFailsClosedWhenAdapterLosesItsTransportContext() async throws {
        let (adapter, _, _, old) = try await unbasedRecoveryFixture()
        adapter.mergePolicy = .server
        XCTAssertFalse(adapter.hasCurrentRecordConflict(id: old.id))
        XCTAssertThrowsError(try adapter.conflictReviews(allowUnreadable: true))
        XCTAssertThrowsError(try adapter.exportPreservedRecordConflicts())
        XCTAssertTrue(try adapter.unresolvedRecordConflicts().isEmpty)
        adapter.mergePolicy = .custom
        XCTAssertEqual(try adapter.conflictReviews(allowUnreadable: true).conflicts.first?.id, old.id)
    }

    @BigSyncBackgroundActor
    func testArchivedPayloadReplacedAfterPreviewRequiresAnotherReview() async throws {
        let (adapter, realm, object, old) = try await unbasedRecoveryFixture()
        let row = try XCTUnwrap(realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: old.id))
        let replacement = try BigSyncRecordPayload.encode(record(adapter, title: "changed since preview"))
        try realm.write { row.incomingPayload = replacement }
        do {
            try await adapter.refreshRecordConflict(old.id, reviewedSnapshot: old)
            XCTFail("Refresh used an unseen version")
        } catch BigSyncRecordContractError.staleConflict {}
        do {
            try await adapter.resolveRecordConflict(id: old.id, expectedGeneration: old.generation,
                choice: .useIncoming, reviewedSnapshot: old)
            XCTFail("Decision used an unseen version")
        } catch BigSyncRecordContractError.staleConflict {}
        XCTAssertEqual(object.title, "mine")
        XCTAssertFalse(row.isResolved)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, old.generation)
        let latest = try XCTUnwrap(try adapter.conflictReviews(allowUnreadable: true).conflicts.first)
        XCTAssertEqual(latest.incomingTitle, "changed since preview")
        try await adapter.resolveRecordConflict(id: latest.id, expectedGeneration: latest.generation,
            choice: .useIncoming, reviewedSnapshot: latest)
        XCTAssertEqual(object.title, "changed since preview")
    }

    @BigSyncBackgroundActor
    func testUnreadableSiblingKeepsRawExportAndHealthyDecisionAvailable() async throws {
        let (adapter, realm, object, old) = try await unbasedRecoveryFixture()
        let row = try XCTUnwrap(realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: old.id))
        let damaged = Data("damaged".utf8)
        try realm.write {
            let sibling = BigSyncRecordConflict(value: row)
            sibling.id = "unreadable"
            sibling.recordName = "RetainedContractRow.unreadable"
            sibling.incomingPayload = damaged
            realm.add(sibling)
        }
        XCTAssertThrowsError(try adapter.unresolvedRecordConflicts())
        let reviews = try adapter.conflictReviews(allowUnreadable: true)
        XCTAssertEqual(reviews.conflicts.map(\.id), [old.id])
        XCTAssertEqual(reviews.unreadableCount, 1)
        XCTAssertTrue(adapter.hasCurrentRecordConflict(id: old.id))
        try await adapter.resolveRecordConflict(id: old.id, expectedGeneration: old.generation, choice: .useIncoming)
        XCTAssertEqual(object.title, "theirs")
        XCTAssertFalse(adapter.hasCurrentRecordConflict(id: old.id))
        try await adapter.discardResolvedRecordConflictArchives()
        let exported = try exportedConflictValues(adapter)
        XCTAssertEqual(exported.count, 1)
        XCTAssertEqual(exported.first?["incomingPayload"] as? Data, damaged)
        XCTAssertEqual(try adapter.conflictReviews(allowUnreadable: true).unreadableCount, 1)
    }

    @BigSyncBackgroundActor
    func testReviewKeepsByteDistinctRecordNamesAndRejectsChangedLocalEvidence() async throws {
        let (adapter, realm, object, old) = try await unbasedRecoveryFixture()
        let row = try XCTUnwrap(realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: old.id))
        let names = ["RetainedContractRow.é", "RetainedContractRow.e\u{301}"]
        try realm.write {
            for (index, name) in names.enumerated() {
                let sibling = BigSyncRecordConflict(value: row)
                sibling.id = "other-\(index)"
                sibling.recordName = name
                realm.add(sibling)
            }
        }
        let reviews = try adapter.conflictReviews(allowUnreadable: true)
        XCTAssertEqual(reviews.unreadableCount, 2)
        XCTAssertEqual(reviews.conflicts.map(\.id), [old.id])
        let originalLocal = row.localPayload
        let replacement = try BigSyncRecordPayload.encode(record(adapter, title: "another local version"))
        try realm.write { row.localPayload = replacement }
        do {
            try await adapter.resolveRecordConflict(id: old.id, expectedGeneration: old.generation,
                choice: .useIncoming, reviewedSnapshot: old)
            XCTFail("A decision cannot reuse a preview of different local evidence")
        } catch BigSyncRecordContractError.staleConflict {}
        XCTAssertEqual(object.title, "mine")
        try realm.write { row.localPayload = originalLocal }
        try await adapter.refreshRecordConflict(old.id, reviewedSnapshot: old)
        XCTAssertTrue(adapter.hasCurrentRecordConflict(id: old.id))
    }

    @BigSyncBackgroundActor
    func testForeignRecordArchiveCannotBeRelabeledByRefreshOrResolution() async throws {
        let (adapter, realm, object, old) = try await unbasedRecoveryFixture()
        let row = try XCTUnwrap(realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: old.id))
        let other = CKRecord(recordType: row.entityType, recordID:
            .init(recordName: row.recordName + "-other", zoneID: adapter.recordZoneID))
        try realm.write { row.incomingPayload = try BigSyncRecordPayload.encode(other) }
        let reviews = try adapter.conflictReviews(allowUnreadable: true)
        XCTAssertTrue(reviews.conflicts.isEmpty)
        XCTAssertEqual(reviews.unreadableCount, 1)
        do {
            try await adapter.refreshRecordConflict(old.id)
            XCTFail("Refresh relabeled a foreign payload")
        } catch BigSyncRecordContractError.staleConflict {}
        do {
            try await adapter.resolveRecordConflict(id: old.id, expectedGeneration: old.generation, choice: .useIncoming)
            XCTFail("An unrelated record was applied")
        } catch BigSyncRecordContractError.staleConflict {}
        XCTAssertEqual(realm.objects(BigSyncRecordConflict.self).count, 1)
        XCTAssertFalse(row.isResolved)
        XCTAssertEqual(object.title, "mine")
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, old.generation)
    }

    @BigSyncBackgroundActor
    func testConflictWithIncompatibleCodecCannotBeReinterpretedOrRelabeled() async throws {
        let (adapter, realm, object, old) = try await unbasedRecoveryFixture()
        let row = try XCTUnwrap(realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: old.id))
        try realm.write { row.schemaSignature = String(repeating: "0", count: 64) }
        do {
            try await adapter.resolveRecordConflict(id: old.id, expectedGeneration: old.generation, choice: .useIncoming)
            XCTFail("An incompatible preview was applied")
        } catch BigSyncRecordContractError.staleConflict {}
        do {
            try await adapter.refreshRecordConflict(old.id)
            XCTFail("Refresh cannot give obsolete bytes a new codec signature")
        } catch BigSyncRecordContractError.staleConflict {}
        XCTAssertEqual(object.title, "mine")
        XCTAssertFalse(row.isResolved)
    }

    @BigSyncBackgroundActor
    func testHistoricalArchivesSurviveAdmissionWithoutGrantingTransportAuthority() async throws {
        let (adapter, realm, _, old) = try await unbasedRecoveryFixture()
        let context = try XCTUnwrap(adapter.recordRebaseContext)
        let row = try XCTUnwrap(realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: old.id))
        let previous = context.preservationNamespace + "3:old"
        try realm.write {
            row.namespace = previous
            let other = BigSyncRecordConflict(value: row)
            other.id = "other"
            other.namespace = "foreign-" + previous
            realm.add(other)
            let resolved = BigSyncRecordConflict(value: row)
            resolved.id = "resolved"
            resolved.isResolved = true
            realm.add(resolved)
            let stale = BigSyncRecordSubmission()
            stale.recordName = "retired"
            stale.namespace = previous
            stale.id = BigSyncRecordPayload.identity([previous, stale.recordName])
            realm.add(stale)
            var budget = BigSyncEvidenceBudget(context: context, limit: 42)
            try budget.admit(42, in: realm)
            XCTAssertEqual(budget.used, 42)
        }
        XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
        XCTAssertEqual(realm.objects(BigSyncRecordConflict.self).count, 3)
        XCTAssertTrue(try adapter.unresolvedRecordConflicts().isEmpty)
        let exported = try exportedConflictValues(adapter)
        XCTAssertEqual(Set(exported.compactMap { $0["id"] as? String }), [old.id, "resolved"])
        XCTAssertTrue(exported.allSatisfy { $0["historicalBinding"] as? Bool == true })
        do {
            try await adapter.resolveRecordConflict(id: old.id, expectedGeneration: old.generation, choice: .useIncoming)
            XCTFail("Prior binding authorized a decision")
        } catch BigSyncRecordContractError.staleConflict {}
    }

#if DEBUG
    @BigSyncBackgroundActor
    func testOlderDeliveriesForOneRecordStillConsumeArchiveCapacity() async throws {
        let (adapter, realm, object, old) = try await unbasedRecoveryFixture()
        let context = try XCTUnwrap(adapter.recordRebaseContext)
        let original = try XCTUnwrap(realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: old.id))
        let size = original.localPayload.count + original.incomingPayload.count
        try realm.write {
            for index in 1...BigSyncRecordEvidenceLimits.maximumConflictCount {
                let copy = BigSyncRecordConflict(value: original)
                copy.id = "older-\(index)"
                copy.createdAt = original.createdAt.addingTimeInterval(-Double(index))
                realm.add(copy)
            }
            var budget = BigSyncEvidenceBudget(context: context, limit: size)
            XCTAssertThrowsError(try budget.admit(1, in: realm)) {
                XCTAssertEqual($0 as? BigSyncRecordContractError, .evidenceCapacityExceeded)
            }
            var newDelivery = BigSyncEvidenceBudget(context: context)
            XCTAssertThrowsError(try newDelivery.admit(size, in: realm, as: .conflict(replacingID: nil))) {
                XCTAssertEqual($0 as? BigSyncRecordContractError, .evidenceCapacityExceeded)
            }
            var replacement = BigSyncEvidenceBudget(context: context, limit: size)
            try replacement.admit(size, in: realm, as: .conflict(replacingID: old.id))
            var growing = BigSyncEvidenceBudget(context: context, limit: size)
            XCTAssertThrowsError(try growing.admit(size + 1, in: realm, as: .conflict(replacingID: old.id)))
            object.title = "new typing"
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        XCTAssertEqual(try adapter.unresolvedRecordConflicts().map(\.id), [old.id])
        try await adapter.refreshRecordConflict(old.id)
        let current = try XCTUnwrap(try adapter.unresolvedRecordConflicts().first)
        XCTAssertNotEqual(current.id, old.id)
        try await adapter.resolveRecordConflict(id: current.id, expectedGeneration: current.generation, choice: .useIncoming)
        XCTAssertTrue(try adapter.unresolvedRecordConflicts().isEmpty)
        XCTAssertEqual(realm.objects(BigSyncRecordConflict.self).count, BigSyncRecordEvidenceLimits.maximumConflictCount + 2)
    }

    @BigSyncBackgroundActor
    func testConflictRefreshCanReplaceReviewAtCapacity() async throws {
        let (adapter, realm, object, old) = try await unbasedRecoveryFixture()
        let context = try XCTUnwrap(adapter.recordRebaseContext)
        let original = try XCTUnwrap(realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: old.id))
        let count = BigSyncRecordEvidenceLimits.maximumConflictCount
        try realm.write {
            for index in 1..<count {
                let copy = BigSyncRecordConflict(value: original)
                copy.id = "sibling-\(index)"
                copy.recordName = "sibling-\(index)"
                realm.add(copy)
            }
            let size = original.localPayload.count + original.incomingPayload.count
            var budget = BigSyncEvidenceBudget(context: context, limit: count * size)
            try budget.admit(size, in: realm, as: .conflict(replacingID: original.id))
            XCTAssertEqual(budget.used, count * size)
            var extra = BigSyncEvidenceBudget(context: context)
            XCTAssertThrowsError(try extra.admit(1, in: realm, as: .conflict(replacingID: nil))) {
                XCTAssertEqual($0 as? BigSyncRecordContractError, .evidenceCapacityExceeded)
            }
            object.title = "new typing"
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.refreshRecordConflict(old.id)
        let current = try XCTUnwrap(BigSyncConflictReview.current(in: realm, namespace: context.namespace,
            name: original.recordName))
        XCTAssertNotEqual(current.id, old.id)
        XCTAssertTrue(original.isResolved)
        try await adapter.resolveRecordConflict(id: current.id, expectedGeneration: current.generation,
            choice: .useIncoming)
        XCTAssertEqual(object.title, "theirs")
        XCTAssertEqual(BigSyncConflictReview.currentRows(in: realm, namespace: context.namespace).count, count - 1)
    }

    @BigSyncBackgroundActor
    func testCapacityIsStillReportedWhenFinalCheckBlocksLastSibling() async throws {
        let (adapter, realm) = try await fixture()
        let context = try XCTUnwrap(adapter.recordRebaseContext)
        try realm.write {
            for key in ["a", "b"] {
                let object = RetainedContractRow()
                object.id = key
                if key == "a" { object.bytes = Data(repeating: 2, count: 65536) }
                realm.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }
        try await adapter.didFinishImport()
        adapter._testEvidenceByteLimit = 32_768
        adapter._testBeforePreparedMutationGenerationRecheck = {
            try realm.write {
                let row = BigSyncRecordConflict()
                row.id = "new-conflict"
                row.namespace = context.namespace
                row.recordName = RetainedContractRow.className() + ".b"
                realm.add(row)
            }
        }
        defer {
            adapter._testEvidenceByteLimit = nil
            adapter._testBeforePreparedMutationGenerationRecheck = nil
        }
        do {
            _ = try await adapter.prepareUploadBatch(limit: 10)
            XCTFail("The final check must not turn partial capacity into an empty queue")
        } catch BigSyncRecordContractError.evidenceCapacityExceeded {}
        XCTAssertEqual(realm.objects(BigSyncRecordSubmission.self).count, 1)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).count, 2)
    }

    @BigSyncBackgroundActor
    func testMalformedSubmissionCannotBeRetiredAsAnObsoleteCandidate() async throws {
        for wrongNamespace in [true, false] {
            let (adapter, realm) = try await fixture()
            let object = RetainedContractRow()
            try realm.write {
                realm.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
            try await adapter.didFinishImport()
            let batch = try await adapter.prepareUploadBatch(limit: 1)
            let name = try XCTUnwrap(batch.records.first?.recordID.recordName)
            let row = try XCTUnwrap(realm.objects(BigSyncRecordSubmission.self).first)
            let generation = row.generation
            try realm.write {
                let context = try XCTUnwrap(adapter.recordRebaseContext)
                if wrongNamespace {
                    row.namespace = context.preservationNamespace + "3:old"
                } else {
                    row.recordName = name + "-other"
                }
                row.comparisonRevision = "obsolete"
                // An earlier sibling may have triggered historical cleanup
                // before the damaged slot is reached in the window.
                var budget = BigSyncEvidenceBudget(context: context)
                try budget.admit(1, in: realm)
                XCTAssertFalse(row.isInvalidated)
            }
            guard !row.isInvalidated else { return }
            let identity = row.candidateIdentity
            do {
                _ = try await adapter.prepareUploadBatch(limit: 1)
                XCTFail("Corrupt evidence must not be retired or sent")
            } catch BigSyncRecordRebaseError.inconsistentReceipt(let rejected) {
                XCTAssertEqual(rejected, name)
            }
            XCTAssertEqual(realm.objects(BigSyncRecordSubmission.self).first?.candidateIdentity, identity)
            XCTAssertEqual(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)?.generation, generation)
        }
    }

    @BigSyncBackgroundActor
    func testAcknowledgementForwardsSuccessorWrittenDuringReceiptValidation() async throws {
        let (adapter, realm) = try await fixture()
        let row = RetainedContractRow()
        try realm.write {
            realm.add(row)
            row.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let batch = try await adapter.prepareUploadBatch(limit: 1)
        let name = try XCTUnwrap(batch.records.first?.recordID.recordName)
        let original = try XCTUnwrap(realm.objects(BigSyncPendingMutation.self).first?.generation)
        var successor: String?
        adapter._testAfterComparisonReceiptIdentityValidation = {
            guard realm.isInWriteTransaction, successor == nil else { return }
            row.title = "newer"
            row.refreshChangeMetadata(explicitlyModified: true)
            successor = realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)?.generation
        }
        defer { adapter._testAfterComparisonReceiptIdentityValidation = nil }
        try await adapter.acknowledgeUploadedRecords(batch.records, from: batch)
        let expected = try XCTUnwrap(successor)
        XCTAssertNotEqual(original, expected)
        XCTAssertEqual(row.title, "newer")
        XCTAssertEqual(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)?.generation, expected)
        let next = try await adapter.prepareUploadBatch(limit: 1)
        XCTAssertEqual(next.records.first?["title"] as? String, "newer")
    }

    @BigSyncBackgroundActor
    private func replaySynchronizer(_ adapter: RealmSwiftAdapter, store: PriorityReplayStore,
                                    accountCheck: @escaping @BigSyncBackgroundActor @Sendable () throws -> Void = {})
        -> CloudKitSynchronizer {
        let sync = CloudKitSynchronizer(identifier: UUID().uuidString,
            containerIdentifier: "iCloud.test.retained-contract", database: ConflictDecisionAuthorityTransport(),
            recordZoneID: adapter.recordZoneID, keyValueStore: ConflictDecisionAuthorityStore(),
            accountIdentifierProvider: { try await accountCheck(); return "account" }, accountStatusProvider: { .available },
            recordStore: store, logger: Logger(label: "PriorityReplayTests"))
        addTeardownBlock { @BigSyncBackgroundActor in await sync.cancelSynchronizationAndWait() }
        return sync
    }

    @BigSyncBackgroundActor
    func testPhysicalDeletionUndoneDuringAccountCheckNeverReachesTransport() async throws {
        try await assertUndoBeforeTransport(ContractRecoveryNote(), hasEvidence: true)
    }

    @BigSyncBackgroundActor
    func testLegacyDeletionUndoneDuringAccountCheckNeverReachesTransport() async throws {
        try await assertUndoBeforeTransport(UnadoptedContractRow(), hasEvidence: false)
    }

    @BigSyncBackgroundActor
    private func assertUndoBeforeTransport<Note: Object & ChangeMetadataRecordable>(
        _ note: Note, hasEvidence: Bool
    ) async throws {
        let (adapter, realm) = try await fixture()
        try realm.write {
            realm.add(note)
            note.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let batch = try await adapter.prepareUploadBatch(limit: 1)
        try await adapter.acknowledgeUploadedRecords(batch.records, from: batch)
        try realm.write {
            note.isDeleted = true
            note.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let prepared = try await adapter.preparedRecordDeletions(limit: 1, restrictedToEntityType: nil)
        let deletion = try XCTUnwrap(prepared.first)
        XCTAssertEqual(deletion.evidence != nil, hasEvidence)
        try adapter.validateCurrentDeletionTargets(prepared, admittedRecords: nil)
        let store = PriorityReplayStore()
        let sync = replaySynchronizer(adapter, store: store) {
            guard note.isDeleted else { return }
            try realm.write {
                note.isDeleted = false
                note.refreshChangeMetadata(explicitlyModified: true)
            }
        }
        let runID = await sync.changeRequestProcessor.beginRun()
        sync.synchronizationRunID = runID
        sync.accountScopeAuthorityFence.clear()
        sync.activeRunContext = .init(attemptID: sync.synchronizationAttemptID, runID: runID,
            accountIdentifier: "account", accountScopeIdentifier: CloudKitSynchronizer.accountScopeIdentifier(for: "account"))
        do {
            try await sync.uploadDeletionsUsingAsyncStore(adapter: adapter, restrictedToEntityType: nil,
                attemptID: sync.synchronizationAttemptID) { error in
                if let error { throw error }
            }
            XCTFail("Undone deletion should fail the final transport check")
        } catch is RealmSwiftInboundTargetChangedError {}
        XCTAssertFalse(note.isDeleted)
        XCTAssertNotEqual(deletion.generation, realm.objects(BigSyncPendingMutation.self).first?.generation)
        let sent = await store.deletes
        XCTAssertTrue(sent.isEmpty)
        try await adapter.didFinishImport()
        let retry = try await adapter.prepareUploadBatch(limit: 1)
        XCTAssertEqual(retry.records.first?.recordID, deletion.recordID)
    }

    @BigSyncBackgroundActor
    func testDisappearancePreservesBaselineChangedDuringSubmissionValidation() async throws {
        let (adapter, realm) = try await fixture()
        let note = ContractRecoveryNote()
        try realm.write {
            realm.add(note)
            note.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let batch = try await adapter.prepareUploadBatch(limit: 1)
        try await adapter.acknowledgeUploadedRecords(batch.records, from: batch)
        try realm.write {
            note.text = "edited"
            note.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let staged = try await adapter.prepareUploadBatch(limit: 1)
        let id = try XCTUnwrap(staged.records.first?.recordID)
        let cut = try adapter.currentRecordEvidenceCut()
        let base = try XCTUnwrap(realm.objects(BigSyncRecordBaseline.self).first)
        let revision = base.revision
        let submitted = try XCTUnwrap(realm.objects(BigSyncRecordSubmission.self).first)
        let identity = try submitted.checkedCandidateIdentity()
        let generation = try XCTUnwrap(realm.objects(BigSyncPendingMutation.self).first?.generation)
        var fired = false
        adapter._testBeforeSubmissionValidation = {
            fired = true
            base.revision = "successor"
        }
        defer { adapter._testBeforeSubmissionValidation = nil }
        let fence = try realm.write {
            try adapter.commitPhysicalDisappearance(recordID: id, type: ContractRecoveryNote.self, cut: cut,
                expectedRevision: revision, expectedSubmissionIdentity: identity, in: realm)
        }
        XCTAssertTrue(fired)
        XCTAssertNil(fence)
        XCTAssertEqual(base.revision, "successor")
        XCTAssertFalse(base.isComparisonInvalidated)
        XCTAssertFalse(submitted.isInvalidated)
        XCTAssertEqual(try submitted.checkedCandidateIdentity(), identity)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, generation)
    }

    @BigSyncBackgroundActor
    func testAuditReportsCanonicallyEquivalentAcceptedBaselineKeys() async throws {
        let (adapter, realm) = try await fixture()
        let incoming = record(adapter)
        _ = try await deliver([incoming], to: adapter)
        let name = incoming.recordID.recordName
        let base = try XCTUnwrap(realm.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name))
        let revision = base.revision
        let count = base.fields.count
        try realm.write {
            base.fields["\u{e9}"] = Data(repeating: 1, count: 32)
            base.fields["e\u{301}"] = Data(repeating: 2, count: 32)
        }
        XCTAssertEqual(base.fields.count, count + 2)
        let audit = try await adapter.auditSynchronizationState(serverRecords: [incoming])
        XCTAssertFalse(audit.isClean)
        XCTAssertTrue(audit.issues.contains("accepted-comparison-undecodable:\(name)"))
        XCTAssertEqual(base.revision, revision)
        XCTAssertEqual(base.fields.count, count + 2)
    }

    @BigSyncBackgroundActor
    func testCapacityDrainSkipsPreviouslyAttemptedSubmissionBeforeApplyingLimit() async throws {
        let (adapter, realm) = try await fixture()
        let notes = [ContractRecoveryNote(), ContractRecoveryNote()]
        try realm.write {
            for note in notes {
                realm.add(note)
                note.refreshChangeMetadata(explicitlyModified: true)
            }
        }
        try await adapter.didFinishImport()
        let batch = try await adapter.prepareUploadBatch(limit: 2)
        try await adapter.acknowledgeUploadedRecords(batch.records, from: batch)
        try realm.write {
            for note in notes {
                note.text = "interrupted"
                note.refreshChangeMetadata(explicitlyModified: true)
            }
        }
        try await adapter.didFinishImport()
        _ = try await adapter.prepareUploadBatch(limit: 2)
        try realm.write {
            for note in notes {
                note.isDeleted = true
                note.refreshChangeMetadata(explicitlyModified: true)
            }
        }
        try await adapter.didFinishImport()
        let blocked = Set([RetainedContractRow.className()])
        let first = try await adapter.selectRecordDeletions(limit: 1, restrictedToEntityType: nil,
            freeingCapacityFor: blocked)
        let attempted = try XCTUnwrap(first.first?.evidence?.submissionIdentity)
        let second = try await adapter.selectRecordDeletions(limit: 1, restrictedToEntityType: nil,
            freeingCapacityFor: blocked, excludingSubmissions: [attempted])
        XCTAssertEqual(second.count, 1)
        XCTAssertNotEqual(first.first?.recordID, second.first?.recordID)
        XCTAssertEqual(realm.objects(BigSyncRecordSubmission.self).count, 2)
    }

    @BigSyncBackgroundActor
    func testPriorityDrainFreesOnlyPhysicalDeleteSlotsBeforeRetryingSave() async throws {
        try await exercisePriorityDrain(oversized: false)
    }

    @BigSyncBackgroundActor
    func testOversizedPrioritySaveDoesNotSendUnrelatedPhysicalDeletes() async throws {
        try await exercisePriorityDrain(oversized: true)
    }

    @BigSyncBackgroundActor
    private func exercisePriorityDrain(oversized: Bool) async throws {
        let priority = RetainedContractRow.className()
        let (adapter, realm) = try await fixture(priorities: [priority])
        let note = ContractRecoveryNote()
        try realm.write {
            realm.add(note)
            note.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let initial = try await adapter.prepareUploadBatch(limit: 1)
        try await adapter.acknowledgeUploadedRecords(initial.records, from: initial)
        try realm.write {
            note.text = String(repeating: "prior", count: 8192)
            note.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        _ = try await adapter.prepareUploadBatch(limit: 1)
        let prior = try XCTUnwrap(realm.objects(BigSyncRecordSubmission.self).first)
        adapter._testEvidenceByteLimit = prior.payload.count
        defer { adapter._testEvidenceByteLimit = nil }
        try realm.write {
            note.isDeleted = true
            note.refreshChangeMetadata(explicitlyModified: true)
            let row = RetainedContractRow()
            if oversized { row.bytes = Data(repeating: 1, count: prior.payload.count + 1) }
            realm.add(row)
            row.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let automatic = try await adapter.preparedRecordDeletions(limit: 1, restrictedToEntityType: nil)
        XCTAssertTrue(automatic.isEmpty)
        let deletes = try await adapter.preparedRecordDeletions(limit: 1, restrictedToEntityType: ContractRecoveryNote.className())
        XCTAssertEqual(deletes.count, 1)
        XCTAssertEqual(deletes.first?.recordID.recordName, prior.recordName)
        do {
            _ = try await adapter.preparedRecordsToUpload(limit: 1, restrictedToEntityType: priority)
            XCTFail("Restricted save preparation must preserve the phase boundary")
        } catch BigSyncRecordContractError.evidenceCapacityExceeded {}
        let store = PriorityReplayStore()
        let sync = replaySynchronizer(adapter, store: store)
        do {
            try await sync.uploadRecordsUsingAsyncStore(adapter: adapter, restrictedToEntityType: priority,
                attemptID: sync.synchronizationAttemptID) { error in
                if let error { throw error }
            }
            XCTAssertFalse(oversized)
        } catch BigSyncRecordContractError.evidenceCapacityExceeded {
            XCTAssertTrue(oversized)
        }
        let sent = await store.deletes
        let saved = await store.saves
        if oversized {
            XCTAssertTrue(sent.isEmpty)
            XCTAssertTrue(saved.isEmpty)
            XCTAssertFalse(prior.isInvalidated)
            XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).count, 2)
            return
        }
        XCTAssertEqual(sent, deletes.map(\.recordID))
        XCTAssertEqual(saved, [priority])
        XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
        XCTAssertTrue(realm.objects(BigSyncPendingMutation.self).isEmpty)
    }

    @BigSyncBackgroundActor
    func testVersionedNoteDeletionsShareOneArchiveScanPerWriter() async throws {
        let (adapter, realm) = try await fixture(noteAuthority: true)
        let notes = (0..<8).map { _ in W1VersionedNote() }
        try realm.write {
            for note in notes {
                realm.add(note)
                note.text = "before"
                note.refreshChangeMetadata(explicitlyModified: true)
            }
        }
        try await adapter.didFinishImport()
        let batch = try await adapter.prepareUploadBatch(limit: 8)
        try await adapter.acknowledgeUploadedRecords(batch.records, from: batch)
        try realm.write { for note in notes { try note.deleteVersionedNote() } }
        try await adapter.didFinishImport()
        adapter._testUploadBudgetScanCount = 0
        adapter._testUploadStagingWrites = 0
        let deletes = try await adapter.prepareUploadBatch(limit: 8)
        XCTAssertEqual(deletes.records.count, 8)
        XCTAssertEqual(adapter._testUploadStagingWrites, 1)
        XCTAssertEqual(adapter._testUploadBudgetScanCount, 1)
    }

    @BigSyncBackgroundActor
    func testPhysicalDeletionRetiresUndoFenceOnlyForAcceptedTombstone() async throws {
        let (adapter, realm) = try await fixture()
        let deleted = ContractRecoveryNote()
        let edited = ContractRecoveryNote()
        try realm.write {
            for note in [deleted, edited] {
                realm.add(note)
                note.refreshChangeMetadata(explicitlyModified: true)
            }
        }
        try await adapter.didFinishImport()
        let batch = try await adapter.prepareUploadBatch(limit: 2)
        XCTAssertEqual(batch.records.count, 2)
        try await adapter.acknowledgeUploadedRecords(batch.records, from: batch)
        XCTAssertTrue(realm.objects(BigSyncPendingMutation.self).isEmpty)

        try realm.write {
            edited.text = "local edit"
            edited.refreshChangeMetadata(explicitlyModified: true)
        }
        let deletedName = try XCTUnwrap(BigSyncRecordIdentity.recordName(for: deleted))
        let editedName = try XCTUnwrap(BigSyncRecordIdentity.recordName(for: edited))
        let pendingEdit = try XCTUnwrap(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: editedName))
        let generation = pendingEdit.generation
        let deletedFence = BigSyncInboundReplacementFence(in: realm, recordNames: [deletedName])
        let editedFence = BigSyncInboundReplacementFence(in: realm, recordNames: [editedName])
        let ids = [deletedName, editedName].map { CKRecord.ID(recordName: $0, zoneID: adapter.recordZoneID) }

        let outcomes = try await adapter.deleteRecords(with: ids)

        XCTAssertEqual(outcomes.map(\.disposition), [
            .appliedTombstone, .preservedNewerLive(generation: generation)
        ])
        XCTAssertTrue(deleted.isDeleted)
        XCTAssertFalse(deletedFence.isCurrent)
        XCTAssertFalse(edited.isDeleted)
        XCTAssertEqual(edited.text, "local edit")
        XCTAssertTrue(editedFence.isCurrent)
        XCTAssertEqual(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: editedName)?.generation, generation)
    }

    @BigSyncBackgroundActor
    func testDisappearancePreservesTrackingDirtiedByContractGetter() async throws {
        let (adapter, realm) = try await fixture(noteAuthority: true, revokingModel: true)
        let row = RevokingContractNote()
        try realm.write {
            realm.add(row)
            row.text = "keep this edit"
            row.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let batch = try await adapter.prepareUploadBatch(limit: 1)
        try await adapter.acknowledgeUploadedRecords(batch.records, from: batch)
        let id = try XCTUnwrap(batch.records.first?.recordID)
        let tracking = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        let tracked = try XCTUnwrap(tracking.object(ofType: SyncedEntity.self, forPrimaryKey: id.recordName))
        XCTAssertTrue(realm.objects(BigSyncPendingMutation.self).isEmpty)
        let edit = {
            guard realm.isInWriteTransaction, tracked.entityState == .synced else { return }
            do {
                try tracking.write {
                    tracked.entityState = .changed
                    tracked.setPendingMutation(generation: "legacy-edit", replicaBindingGenerationIdentifier: "binding")
                }
            } catch { XCTFail("\(error)") }
        }
        let result = try await RevokingContractNote.$duringDisappearance.withValue(edit) {
            try await adapter.reconcilePhysicalDeletion(recordID: id, type: RevokingContractNote.self, in: realm)
        }
        XCTAssertFalse(row.isDeleted)
        XCTAssertEqual(row.text, "keep this edit")
        guard case let .preservedNewerLive(generation) = result else { return XCTFail("Lost legacy edit") }
        XCTAssertEqual(tracked.pendingGeneration, generation)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, generation)
    }

    @BigSyncBackgroundActor
    func testFinalUploadCheckRejectsNoteRevokedByContractGetter() async throws {
        let (adapter, realm) = try await fixture(noteAuthority: true, revokingModel: true)
        let row = RevokingContractNote()
        try realm.write {
            realm.add(row)
            row.text = "revoked"
            row.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let batch = try await adapter.preparedRecordsToUpload(limit: 1, restrictedToEntityType: nil)
        XCTAssertEqual(batch.first?.record["text"] as? String, "revoked")
        RevokingContractNote.onContract = {
            RevokingContractNote.onContract = nil
            do { try realm.write { try row.deleteVersionedNote() } } catch { XCTFail("\(error)") }
        }
        defer { RevokingContractNote.onContract = nil }
        XCTAssertThrowsError(try adapter.validateCurrentUploadTargets(batch))
        XCTAssertTrue(row.isDeleted)
        XCTAssertEqual(row.text, "")
        XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
    }

    @BigSyncBackgroundActor
    func testObsoleteSubmissionRejectsCanonicallyEquivalentFieldKeys() async throws {
        let (adapter, realm) = try await fixture()
        let object = RetainedContractRow()
        try realm.write {
            realm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        _ = try await adapter.prepareUploadBatch(limit: 1)
        let slot = try XCTUnwrap(realm.objects(BigSyncRecordSubmission.self).first)
        let generation = slot.generation
        let count = slot.fields.count
        try realm.write {
            slot.comparisonRevision = "obsolete"
            slot.fields["\u{e9}"] = Data([1])
            slot.fields["e\u{301}"] = Data([2])
        }
        XCTAssertEqual(slot.fields.count, count + 2)
        XCTAssertNil(slot.candidateIdentity)
        do {
            _ = try await adapter.prepareUploadBatch(limit: 1)
            XCTFail("Ambiguous evidence must not be replaced")
        } catch BigSyncRecordRebaseError.inconsistentReceipt(let name) {
            XCTAssertEqual(name, slot.recordName)
        }
        XCTAssertFalse(slot.isInvalidated)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, generation)
    }

    @BigSyncBackgroundActor
    func testFullBudgetExaminesEachFreshCandidateOnlyOnce() async throws {
        @BigSyncBackgroundActor final class Visits { var count = 0 }
        let (adapter, realm) = try await fixture()
        let visits = Visits()
        let size = BigSyncUploadWindow.size
        try realm.write {
            for index in 0..<size {
                let object = RetainedContractRow()
                object.id = "item-\(index)"
                realm.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }
        try await adapter.didFinishImport()
        adapter._testEvidenceByteLimit = 0
        adapter._testAfterUploadPreparationIdentityValidation = { visits.count += 1 }
        defer {
            adapter._testEvidenceByteLimit = nil
            adapter._testAfterUploadPreparationIdentityValidation = nil
        }
        do {
            _ = try await adapter.prepareUploadBatch(limit: size)
            XCTFail("A full evidence budget must signal backpressure")
        } catch BigSyncRecordContractError.evidenceCapacityExceeded {}
        XCTAssertEqual(visits.count, size)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).count, size)
        XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
    }

    @BigSyncBackgroundActor
    func testRolledBackCapacityHintRechecksReplacementsAndCommittedChanges() async throws {
        let (adapter, realm) = try await fixture()
        let context = try XCTUnwrap(adapter.recordRebaseContext)
        let previous = BigSyncRecordSubmission()
        previous.id = "existing"
        previous.namespace = context.namespace
        previous.payload = Data(repeating: 1, count: 42)
        try realm.write { realm.add(previous) }
        let rejections = BigSyncEvidenceBudget.SubmissionRejections()
        enum Rollback: Error { case rejected }
        do {
            try realm.write {
                var budget = BigSyncEvidenceBudget(context: context, limit: 42)
                XCTAssertThrowsError(try budget.admit(1, in: realm))
                XCTAssertEqual(budget.used, 42)
                rejections.remember(budget, in: realm)
                throw Rollback.rejected
            }
        } catch Rollback.rejected {}
        XCTAssertEqual(rejections.bytes(in: realm.freeze(), context: context), 42)
        XCTAssertEqual(rejections.scanCount, 1)
        do {
            try realm.write {
                var budget = BigSyncEvidenceBudget(context: context, limit: 42)
                budget.rejections = rejections
                XCTAssertThrowsError(try budget.admit(1, in: realm))
                XCTAssertEqual(budget.used, 42)
                rejections.remember(budget, in: realm)
                try budget.admit(42, in: realm, as: .submission(replacing: previous))
                XCTAssertEqual(budget.used, 42)
                throw Rollback.rejected
            }
        } catch Rollback.rejected {}
        XCTAssertEqual(rejections.bytes(in: realm.freeze(), context: context), 42)
        XCTAssertEqual(rejections.scanCount, 2, "Only the live writer needs a new count")
        // The committed Realm handle is unchanged until this write ends.
        // A callback has already freed space in the live transaction.
        try realm.write {
            realm.delete(previous)
            var budget = BigSyncEvidenceBudget(context: context, limit: 42)
            budget.rejections = rejections
            try budget.admit(42, in: realm)
            XCTAssertEqual(budget.used, 42)
        }
        try realm.write {
            var budget = BigSyncEvidenceBudget(context: context, limit: 42)
            budget.rejections = rejections
            try budget.admit(42, in: realm)
            XCTAssertEqual(budget.used, 42)
        }
    }

    @BigSyncBackgroundActor
    func testRollbackDiscardsTemporaryArchiveBytesBeforeNextSibling() async throws {
        let (adapter, realm) = try await fixture()
        let context = try XCTUnwrap(adapter.recordRebaseContext)
        try realm.write {
            for key in ["a", "b"] {
                let row = RetainedContractRow()
                row.id = key
                realm.add(row)
                row.refreshChangeMetadata(explicitlyModified: true)
            }
        }
        try await adapter.didFinishImport()
        adapter._testEvidenceByteLimit = 32_768
        adapter._testAfterUploadPreparationIdentityValidation = { [weak adapter] in
            adapter?._testAfterUploadPreparationIdentityValidation = nil
            let transient = BigSyncRecordConflict()
            transient.id = "transient"
            transient.namespace = context.namespace
            transient.recordName = "unrelated"
            transient.localPayload = Data(repeating: 1, count: 32_768)
            realm.add(transient)
        }
        defer {
            adapter._testAfterUploadPreparationIdentityValidation = nil
            adapter._testEvidenceByteLimit = nil
        }
        let batch = try await adapter.prepareUploadBatch(limit: 1)
        XCTAssertEqual(batch.records.map { $0.recordID.recordName }, [RetainedContractRow.className() + ".b"])
        XCTAssertTrue(realm.objects(BigSyncRecordConflict.self).isEmpty)
        XCTAssertEqual(realm.objects(BigSyncRecordSubmission.self).count, 1)
    }

    @BigSyncBackgroundActor
    func testReplayedAssetRetainsOnlySubmittedBytesDuringLaterEdits() async throws {
        let (adapter, realm) = try await fixture()
        let row = RetainedContractRow()
        try realm.write {
            row.bytes = Data([1])
            realm.add(row)
            row.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        _ = try await adapter.prepareUploadBatch(limit: 1)
        try realm.write {
            row.bytes = Data([2])
            row.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let replay = try await adapter.prepareUploadBatch(limit: 1)
        let url = try XCTUnwrap((replay.records.first?["bytes"] as? CKAsset)?.fileURL)
        XCTAssertEqual(try Data(contentsOf: url), Data([1]))
        let files = try FileManager.default.contentsOfDirectory(atPath: url.deletingLastPathComponent().path)
        XCTAssertEqual(files.filter { $0.hasPrefix("record-") }, [url.lastPathComponent])
        XCTAssertEqual(row.bytes, Data([2]))
    }

    @BigSyncBackgroundActor
    func testOverlappingImportCannotRetireFilesBeingReadByTransport() async throws {
        let (adapter, realm) = try await fixture()
        let row = RetainedContractRow()
        try realm.write {
            row.bytes = Data([7, 8])
            realm.add(row)
            row.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let store = PriorityReplayStore { try await adapter.didFinishImport() }
        let sync = replaySynchronizer(adapter, store: store)
        try await sync.uploadRecordsUsingAsyncStore(adapter: adapter, restrictedToEntityType: nil,
            attemptID: sync.synchronizationAttemptID) { error in
                if let error { throw error }
            }
        let uploaded = await store.uploadedBytes
        XCTAssertEqual(uploaded, row.bytes)
        try await requireQuiet(adapter)
    }

    @BigSyncBackgroundActor
    func testTerminalCleanupDuringSelectionRejectsStalePathsAndAllowsReplay() async throws {
        let (adapter, realm) = try await fixture()
        let row = RetainedContractRow()
        try realm.write {
            row.bytes = Data([3, 4])
            realm.add(row)
            row.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        adapter._testAfterUploadRecordSelection = {
            adapter._testAfterUploadRecordSelection = nil
            try await adapter.didFinishImport()
        }
        defer { adapter._testAfterUploadRecordSelection = nil }
        do {
            _ = try await adapter.prepareUploadBatch(limit: 1)
            XCTFail("The selected attachment was retired during preparation")
        } catch is CancellationError {}
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).count, 1)
        let retry = try await adapter.prepareUploadBatch(limit: 1)
        let url = try XCTUnwrap((retry.records.first?["bytes"] as? CKAsset)?.fileURL)
        XCTAssertEqual(try Data(contentsOf: url), row.bytes)
    }

    @BigSyncBackgroundActor
    func testRejectionPreservesAssetsReusedByAnotherPreparation() async throws {
        let (adapter, _) = try await fixture()
        let manager = adapter.persistentAssetManager
        defer { manager.clearAssetFiles() }
        let window = PersistentAssetManager.PreparationWindow()
        let bytes = Data([1, 2, 3])
        let url = try manager.store(data: bytes, forRecordID: "row", propertyName: "bytes", window: window)
        let replay = try manager.store(data: bytes, forRecordID: "row", propertyName: "bytes")
        XCTAssertEqual(url, replay)
        manager.finish(window, keeping: [])
        XCTAssertEqual(try Data(contentsOf: replay), bytes)

        let first = PersistentAssetManager.PreparationWindow()
        let second = PersistentAssetManager.PreparationWindow()
        let shared = try manager.store(data: bytes, forRecordID: "other", propertyName: "bytes", window: first)
        XCTAssertEqual(try manager.store(data: bytes, forRecordID: "other", propertyName: "bytes", window: second), shared)
        manager.finish(first, keeping: [])
        XCTAssertEqual(try Data(contentsOf: shared), bytes)
        manager.finish(second, keeping: [])
        XCTAssertFalse(FileManager.default.fileExists(atPath: shared.path))
    }

    @BigSyncBackgroundActor
    func testRejectedWindowsReleaseOnlyTheirOwnStagedAssets() async throws {
        let (adapter, realm) = try await fixture()
        let count = 1 + 2 * BigSyncUploadWindow.size
        try realm.write {
            for index in 0..<count {
                let row = RetainedContractRow()
                row.id = "asset-\(index)"
                row.bytes = Data(repeating: UInt8(truncatingIfNeeded: index), count: 1024)
                realm.add(row)
                row.refreshChangeMetadata(explicitlyModified: true)
            }
        }
        try await adapter.didFinishImport()
        let manager = adapter.persistentAssetManager
        let prior = try manager.store(data: Data(repeating: 0, count: 1024),
            forRecordID: RetainedContractRow.className() + ".asset-0", propertyName: "bytes")
        let directory = prior.deletingLastPathComponent()
        func stagedFiles() throws -> [String] {
            try FileManager.default.contentsOfDirectory(atPath: directory.path).filter { $0.hasPrefix("record-") }
        }
        adapter._testEvidenceByteLimit = 256
        defer {
            adapter._testEvidenceByteLimit = nil
            manager.clearAssetFiles()
        }
        do {
            _ = try await adapter.prepareUploadBatch(limit: BigSyncUploadWindow.size)
            XCTFail("The archive cannot admit even one attachment")
        } catch BigSyncRecordContractError.evidenceCapacityExceeded {}
        XCTAssertEqual(try stagedFiles(), [prior.lastPathComponent])
        XCTAssertEqual(try Data(contentsOf: prior), Data(repeating: 0, count: 1024))
        XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).count, count)

        adapter._testEvidenceByteLimit = nil
        let retry = try await adapter.prepareUploadBatch(limit: 2)
        XCTAssertEqual(retry.records.count, 2)
        for record in retry.records {
            let url = try XCTUnwrap((record["bytes"] as? CKAsset)?.fileURL)
            let suffix = try XCTUnwrap(record.recordID.recordName.split(separator: "-").last)
            let index = try XCTUnwrap(UInt8(suffix))
            XCTAssertEqual(try Data(contentsOf: url), Data(repeating: index, count: 1024))
        }
    }

    @BigSyncBackgroundActor
    func testOneSlotFullArchiveScansOnlyTwicePerUnchangedRealmVersion() async throws {
        let (adapter, realm) = try await fixture()
        let count = 1 + 2 * BigSyncUploadWindow.size
        let context = try XCTUnwrap(adapter.recordRebaseContext)
        try realm.write {
            for index in 0..<count {
                let object = RetainedContractRow()
                object.id = "full-\(index)"
                object.isDeleted = !index.isMultiple(of: 2)
                realm.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }
        try await adapter.didFinishImport()
        let archived = BigSyncRecordConflict()
        archived.id = "unrelated"
        archived.recordName = archived.id
        archived.namespace = context.namespace
        archived.localPayload = Data(repeating: 7, count: 32_768)
        try realm.write { realm.add(archived) }
        defer { adapter._testEvidenceByteLimit = nil }
        for headroom in [0, 1, 256] {
            adapter._testEvidenceByteLimit = archived.localPayload.count + headroom
            adapter._testUploadBudgetScanCount = 0
            adapter._testUploadStagingWrites = 0
            adapter._testUploadMaterializations = 0
            do {
                _ = try await adapter.prepareUploadBatch(limit: 1)
                XCTFail("A full archive must report backpressure")
            } catch BigSyncRecordContractError.evidenceCapacityExceeded {}
            XCTAssertEqual(adapter._testUploadBudgetScanCount, 2)
            XCTAssertEqual(adapter._testUploadStagingWrites, 1)
            XCTAssertEqual(adapter._testUploadMaterializations, headroom == 256 ? count : 1)
        }
        XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).count, count)
    }

    @BigSyncBackgroundActor
    func testReplayRejectsDeletionAndSameKeyReplacementInsideValidation() async throws {
        for replace in [false, true] {
            let (adapter, realm) = try await fixture()
            let object = RetainedContractRow()
            try realm.write {
                realm.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
            try await adapter.didFinishImport()
            let first = try await adapter.prepareUploadBatch(limit: 1)
            let record = try XCTUnwrap(first.records.first)
            let context = try XCTUnwrap(adapter.recordRebaseContext)
            let submitted = try XCTUnwrap(realm.objects(BigSyncRecordSubmission.self).first)
            let id = submitted.id
            adapter._testBeforeSubmissionValidation = {
                let live = try XCTUnwrap(realm.object(ofType: BigSyncRecordSubmission.self, forPrimaryKey: id))
                let successor = BigSyncRecordSubmission(value: live)
                realm.delete(live)
                if replace { realm.add(successor) }
            }
            defer { adapter._testBeforeSubmissionValidation = nil }
            try realm.write {
                XCTAssertThrowsError(try adapter.validatedSubmissionRecord(submitted, recordID: record.recordID,
                    type: RetainedContractRow.self, context: context)) {
                    XCTAssertTrue($0 is RealmSwiftInboundTargetChangedError)
                }
            }
            XCTAssertEqual(realm.objects(BigSyncRecordSubmission.self).count, replace ? 1 : 0)
            XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).count, 1)
        }
    }

    @BigSyncBackgroundActor
    func testPriorityDrainReplaysOnlyTheInterruptedSubmissionBeforeRetryingPriority() async throws {
        let priority = RetainedContractRow.className()
        let (adapter, realm) = try await fixture(priorities: [priority])
        let note = ContractRecoveryNote()
        note.text = String(repeating: "archived", count: 8192)
        try realm.write {
            realm.add(note)
            note.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let interrupted = try await adapter.prepareUploadBatch(limit: 1)
        let prior = try XCTUnwrap(realm.objects(BigSyncRecordSubmission.self).first)
        let identity = prior.candidateIdentity
        adapter._testEvidenceByteLimit = prior.payload.count
        defer { adapter._testEvidenceByteLimit = nil }
        try realm.write {
            let row = RetainedContractRow()
            realm.add(row)
            row.refreshChangeMetadata(explicitlyModified: true)
            let unrelated = ContractRecoveryNote()
            realm.add(unrelated)
            unrelated.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        do {
            _ = try await adapter.preparedRecordsToUpload(limit: 4, restrictedToEntityType: priority)
            XCTFail("A public restricted query must not cross entity types")
        } catch BigSyncRecordContractError.evidenceCapacityExceeded {}
        let retry = try await adapter.prepareDrainUploads(limit: 4, restrictedToEntityType: priority)
        XCTAssertEqual(retry.map { $0.record.recordID }, interrupted.records.map(\.recordID))
        XCTAssertEqual(retry.first?.comparisonBase?.submissionIdentity, identity)
        XCTAssertTrue(try XCTUnwrap(retry.first).requiresAcceptanceCheck)
        XCTAssertEqual(realm.objects(BigSyncRecordSubmission.self).count, 1)
        let store = PriorityReplayStore()
        let sync = replaySynchronizer(adapter, store: store)
        try await sync.uploadRecordsUsingAsyncStore(adapter: adapter, restrictedToEntityType: priority,
            attemptID: sync.synchronizationAttemptID) { error in
                if let error { throw error }
            }
        let lookups = await store.lookups
        let saves = await store.saves
        XCTAssertEqual(lookups, interrupted.records.map(\.recordID))
        XCTAssertEqual(saves, [ContractRecoveryNote.className(), priority])
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).count, 1)
        XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
    }

    @BigSyncBackgroundActor
    func testPriorityDrainCanReplaceInterruptedLiveNoteWithScrubbedDeletion() async throws {
        let priority = RetainedContractRow.className()
        let (adapter, realm) = try await fixture(priorities: [priority])
        let note = W1VersionedNote()
        note.text = String(repeating: "private", count: 8192)
        note.attachment = "private context"
        try realm.write {
            realm.add(note)
            note.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let original = try await adapter.preparedRecordsToUpload(limit: 1, restrictedToEntityType: nil)
        let prior = try XCTUnwrap(realm.objects(BigSyncRecordSubmission.self).first)
        adapter._testEvidenceByteLimit = prior.payload.count
        defer { adapter._testEvidenceByteLimit = nil }
        try realm.write {
            // A legacy writer queued a deletion without retiring the live slot.
            note.isDeleted = true
            note.refreshChangeMetadata(explicitlyModified: true)
            let row = RetainedContractRow()
            realm.add(row)
            row.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        XCTAssertThrowsError(try adapter.validateCurrentUploadTargets(original))
        let deletion = try await adapter.prepareDrainUploads(limit: 1, restrictedToEntityType: priority)
        let marker = try XCTUnwrap(deletion.first)
        XCTAssertEqual(marker.record.recordID, original.first?.record.recordID)
        XCTAssertNotEqual(marker.generation, original.first?.generation)
        XCTAssertFalse(marker.requiresAcceptanceCheck)
        XCTAssertEqual(marker.record["text"] as? String, "")
        XCTAssertNil(marker.record["attachment"])
        XCTAssertEqual(marker.record["isDeleted"] as? Bool, true)
        XCTAssertTrue(note.text.isEmpty)
        XCTAssertNil(note.attachment)
        try await adapter.didUpload(savedRecords: [marker.record], matchingPreparedUploads: deletion)
        let next = try await adapter.prepareDrainUploads(limit: 1, restrictedToEntityType: priority)
        XCTAssertEqual(next.map { $0.record.recordType }, [priority])
        try await adapter.didUpload(savedRecords: next.map(\.record), matchingPreparedUploads: next)
        try await requireQuiet(adapter)
    }

    @BigSyncBackgroundActor
    func testStagedUploadRequiresOriginalComparisonRevisionAtTransport() async throws {
        let (adapter, realm) = try await fixture()
        let row = RetainedContractRow()
        try realm.write {
            realm.add(row)
            row.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let batch = try await adapter.preparedRecordsToUpload(limit: 1, restrictedToEntityType: nil)
        let item = try XCTUnwrap(batch.first)
        let proof = try XCTUnwrap(item.comparisonBase)
        try adapter.validateCurrentUploadTargets(batch)
        try realm.write {
            let baseline = BigSyncRecordBaseline()
            baseline.recordName = item.record.recordID.recordName
            baseline.namespace = proof.context.namespace
            baseline.revision = "advanced-during-account-check"
            realm.add(baseline)
        }
        XCTAssertThrowsError(try adapter.validateCurrentUploadTargets(batch)) {
            XCTAssertTrue($0 is RealmSwiftInboundTargetChangedError)
        }
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, item.generation)
        XCTAssertEqual(realm.objects(BigSyncRecordSubmission.self).first?.candidateIdentity, proof.submissionIdentity)
    }

    @BigSyncBackgroundActor
    func testPriorityDrainBatchesObsoleteSubmissionsAgainstOneLiveBudget() async throws {
        let priority = RetainedContractRow.className()
        let (adapter, realm) = try await fixture(priorities: [priority])
        let notes = (0..<8).map { _ in ContractRecoveryNote() }
        try realm.write {
            for note in notes {
                realm.add(note)
                note.refreshChangeMetadata(explicitlyModified: true)
            }
        }
        try await adapter.didFinishImport()
        let batch = try await adapter.prepareUploadBatch(limit: notes.count)
        XCTAssertEqual(batch.records.count, notes.count)
        let slots = realm.objects(BigSyncRecordSubmission.self)
        let identities = Set(slots.map(\.candidateIdentity))
        adapter._testEvidenceByteLimit = slots.reduce(0) { $0 + $1.payload.count }
        defer { adapter._testEvidenceByteLimit = nil }
        try realm.write {
            for slot in slots {
                let base = BigSyncRecordBaseline()
                base.recordName = slot.recordName
                base.namespace = slot.namespace
                base.revision = "advanced"
                realm.add(base)
            }
            for note in notes {
                note.text = String(repeating: "larger", count: 1024)
                note.refreshChangeMetadata(explicitlyModified: true)
            }
            let row = RetainedContractRow()
            realm.add(row)
            row.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        adapter._testUploadBudgetScanCount = 0
        do {
            _ = try await adapter.prepareDrainUploads(limit: notes.count, restrictedToEntityType: priority)
            XCTFail("No replacement fits")
        } catch BigSyncRecordContractError.evidenceCapacityExceeded {}
        XCTAssertEqual(adapter._testUploadBudgetScanCount, 2, "One priority scan and one replacement scan")
        XCTAssertEqual(Set(slots.map(\.candidateIdentity)), identities)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).count, notes.count + 1)

        // A hard failure on every optional replacement must still let the
        // owning drain look for physical deletes for the priority save.
        let archiveLimit = try XCTUnwrap(adapter._testEvidenceByteLimit)
        try realm.write {
            for note in notes {
                note.text = String(repeating: "x", count: archiveLimit + 1)
                note.refreshChangeMetadata(explicitlyModified: true)
            }
        }
        try await adapter.didFinishImport()
        let blocked = try await adapter.selectRecordUploads(limit: notes.count,
            restrictedToEntityType: priority, allowExistingSlotFallback: true)
        XCTAssertTrue(blocked.items.isEmpty)
        XCTAssertEqual(blocked.blockedTypes, [priority])
        XCTAssertEqual(Set(slots.map(\.candidateIdentity)), identities)

        // A sibling callback can revoke the earlier replacement while it
        // waits for this group's live budget scan. Roll the whole write back.
        @BigSyncBackgroundActor final class Visits { var count = 0 }
        let visits = Visits()
        adapter._testAfterUploadPreparationIdentityValidation = {
            visits.count += 1
            if visits.count == 2 {
                for slot in realm.objects(BigSyncRecordSubmission.self) { slot.generation = "replaced" }
            }
        }
        defer { adapter._testAfterUploadPreparationIdentityValidation = nil }
        do {
            _ = try await adapter.preparedRecordsToUpload(limit: notes.count,
                                                          restrictedToEntityType: ContractRecoveryNote.className())
            XCTFail("A changed submission must not be overwritten")
        } catch is RealmSwiftInboundTargetChangedError {}
        XCTAssertEqual(Set(slots.map(\.candidateIdentity)), identities)
    }

    @BigSyncBackgroundActor
    func testPriorityDrainPreservesCapacityFailureWithoutReplay() async throws {
        let priority = RetainedContractRow.className()
        let (adapter, realm) = try await fixture(priorities: [priority])
        try realm.write {
            let row = RetainedContractRow()
            realm.add(row)
            row.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        adapter._testEvidenceByteLimit = 0
        defer { adapter._testEvidenceByteLimit = nil }
        do {
            _ = try await adapter.prepareDrainUploads(limit: 1, restrictedToEntityType: nil)
            XCTFail("No archived work can free space")
        } catch BigSyncRecordContractError.evidenceCapacityExceeded {}
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).count, 1)
    }

    @BigSyncBackgroundActor
    func testSiblingCallbackAdvancingComparisonBaseRollsBackEarlierSubmission() async throws {
        @BigSyncBackgroundActor final class Visits { var count = 0 }
        let visits = Visits()
        let (adapter, realm) = try await fixture()
        let context = try XCTUnwrap(adapter.recordRebaseContext)
        try realm.write {
            for id in ["a", "b"] {
                let row = RetainedContractRow()
                row.id = id
                realm.add(row)
                row.refreshChangeMetadata(explicitlyModified: true)
            }
        }
        try await adapter.didFinishImport()
        adapter._testAfterUploadPreparationIdentityValidation = {
            visits.count += 1
            guard visits.count == 2 else { return }
            let baseline = BigSyncRecordBaseline()
            baseline.recordName = RetainedContractRow.className() + ".a"
            baseline.namespace = context.namespace
            baseline.revision = "newer"
            realm.add(baseline)
        }
        defer { adapter._testAfterUploadPreparationIdentityValidation = nil }
        do {
            _ = try await adapter.prepareUploadBatch(limit: 2)
            XCTFail("An earlier comparison base moved during staging")
        } catch is RealmSwiftInboundTargetChangedError {}
        XCTAssertEqual(visits.count, 2)
        XCTAssertTrue(realm.objects(BigSyncRecordBaseline.self).isEmpty)
        XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).count, 2)
    }

    @BigSyncBackgroundActor
    func testSiblingCallbackCannotOvercommitEvidence() async throws {
        @BigSyncBackgroundActor final class Visits { var count = 0 }
        let visits = Visits()
        let (adapter, realm) = try await fixture()
        let context = try XCTUnwrap(adapter.recordRebaseContext)
        try realm.write {
            for id in ["a", "b"] {
                let row = RetainedContractRow()
                row.id = id
                realm.add(row)
                row.refreshChangeMetadata(explicitlyModified: true)
            }
        }
        try await adapter.didFinishImport()
        adapter._testEvidenceByteLimit = 32_768
        adapter._testAfterUploadPreparationIdentityValidation = {
            visits.count += 1
            guard visits.count == 2 else { return }
            let added = BigSyncRecordConflict()
            added.id = "unrelated"
            added.namespace = context.namespace
            added.localPayload = Data(repeating: 1, count: 32_768)
            realm.add(added)
        }
        defer {
            adapter._testAfterUploadPreparationIdentityValidation = nil
            adapter._testEvidenceByteLimit = nil
        }
        do {
            _ = try await adapter.prepareUploadBatch(limit: 2)
            XCTFail("The second callback consumed the remaining space")
        } catch BigSyncRecordContractError.evidenceCapacityExceeded {}
        XCTAssertEqual(visits.count, 2)
        XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
        XCTAssertTrue(realm.objects(BigSyncRecordConflict.self).isEmpty)
    }

    @BigSyncBackgroundActor
    func testOneSlotAfterCapacityMissStagesOnlyFirstFittingSibling() async throws {
        let (adapter, realm) = try await fixture()
        try realm.write {
            for key in ["a", "b", "c", "d"] {
                let object = RetainedContractRow()
                object.id = key
                if key == "a" { object.bytes = Data(repeating: 2, count: 65536) }
                realm.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }
        try await adapter.didFinishImport()
        adapter._testEvidenceByteLimit = 32_768
        defer { adapter._testEvidenceByteLimit = nil }
        let batch = try await adapter.prepareUploadBatch(limit: 1)
        let first = RetainedContractRow.className() + ".b"
        XCTAssertEqual(batch.records.map { $0.recordID.recordName }, [first])
        XCTAssertEqual(adapter._testUploadBudgetScanCount, 3)
        XCTAssertEqual(Array(realm.objects(BigSyncRecordSubmission.self).map(\.recordName)), [first])
        try await adapter.acknowledgeUploadedRecords(batch.records, from: batch)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).count, 3)
        XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
    }

    @BigSyncBackgroundActor
    func testUploadCapacityDrainsSmallerBatches() async throws {
        let (adapter, realm) = try await fixture()
        try realm.write {
            for key in ["a", "b", "c"] {
                let object = RetainedContractRow()
                object.id = key
                object.bytes = Data(repeating: 1, count: 65536)
                realm.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }
        try await adapter.didFinishImport()
        adapter._testEvidenceByteLimit = 100_000
        defer { adapter._testEvidenceByteLimit = nil }
        for remaining in [3, 2, 1] {
            let batch = try await adapter.prepareUploadBatch(limit: 10)
            XCTAssertEqual(batch.records.count, 1)
            XCTAssertEqual(realm.objects(BigSyncRecordSubmission.self).count, 1)
            XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).count, remaining)
            try await adapter.acknowledgeUploadedRecords(batch.records, from: batch)
        }
        try await requireQuiet(adapter)
    }

    @BigSyncBackgroundActor
    func testCapacityRejectsSingleOversizeButAllowsLaterSibling() async throws {
        let (adapter, realm) = try await fixture()
        try realm.write {
            for key in ["a", "b"] {
                let object = RetainedContractRow()
                object.id = key
                if key == "a" { object.bytes = Data(repeating: 2, count: 65536) }
                realm.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }
        try await adapter.didFinishImport()
        adapter._testEvidenceByteLimit = 32_768
        defer { adapter._testEvidenceByteLimit = nil }
        let batch = try await adapter.prepareUploadBatch(limit: 10)
        XCTAssertEqual(batch.records.map { $0.recordID.recordName }, [RetainedContractRow.className() + ".b"])
        try await adapter.acknowledgeUploadedRecords(batch.records, from: batch)
        do {
            _ = try await adapter.prepareUploadBatch(limit: 10)
            XCTFail("An oversized record cannot look like an empty queue")
        } catch BigSyncRecordContractError.evidenceCapacityExceeded {}
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).count, 1)
        XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
    }

#endif

    @BigSyncBackgroundActor
    func testPlainRowsDoNotSplitContractStagingWindow() async throws {
        let (adapter, realm) = try await fixture()
        try realm.write {
            for index in 0..<6 {
                let contract = RetainedContractRow()
                contract.id = "contract-\(index)"
                let plain = UnadoptedContractRow()
                plain.id = "plain-\(index)"
                realm.add(contract)
                contract.refreshChangeMetadata(explicitlyModified: true)
                realm.add(plain)
                plain.refreshChangeMetadata(explicitlyModified: true)
            }
        }
        try await adapter.didFinishImport()
        // Journal discovery may group types. Interleave explicitly so this
        // exercises the same staging window on every Realm version.
        let selected = try await adapter.preparedRecordsToUpload(limit: 12, restrictedToEntityType: nil)
        let contracts = selected.filter { $0.record.recordType == RetainedContractRow.className() }
        let plain = selected.filter { $0.record.recordType == UnadoptedContractRow.className() }
        XCTAssertEqual(contracts.count, 6)
        XCTAssertEqual(plain.count, 6)
        let mixed = zip(contracts, plain).flatMap { [$0.0, $0.1] }
#if DEBUG
        adapter._testUploadStagingWrites = 0
#endif
        let staged = try await adapter.stageUploadWindow(mixed, rejections: .init(),
            existingSlotsOnly: false, validateOwner: {})
        XCTAssertEqual(staged.map(\.record.recordID), mixed.map(\.record.recordID))
#if DEBUG
        XCTAssertEqual(adapter._testUploadStagingWrites, 1)
#endif
        XCTAssertNoThrow(try adapter.validateCurrentUploadTargets(staged))
    }

    @BigSyncBackgroundActor
    func testBoundedUploadWindowsAndStableConfiguration() async throws {
        let (adapter, realm) = try await fixture()
        let facts = BigSyncRealmConfiguration.facts(for: realm)
        XCTAssertTrue(facts === BigSyncRealmConfiguration.facts(for: realm))
        XCTAssertTrue(facts.hasCompleteEvidence && facts.hasJournal && facts.hasRecordBaselines)
        XCTAssertEqual(facts.identity, BigSyncMutationTrackingRegistry.identity(for: realm.configuration))
        let count = BigSyncUploadWindow.size + 3
        try realm.write {
            for index in 0..<count {
                let row = RetainedContractRow()
                row.id = String(index)
                realm.add(row)
                row.refreshChangeMetadata(explicitlyModified: true)
            }
        }
        try await adapter.didFinishImport()
        let first = try await adapter.prepareUploadBatch(limit: count - 1)
        XCTAssertEqual(Set(first.records.map(\.recordID)).count, count - 1)
        XCTAssertEqual(realm.objects(BigSyncRecordSubmission.self).count, count - 1)
        try await adapter.acknowledgeUploadedRecords(first.records, from: first)
        let last = try await adapter.prepareUploadBatch(limit: 1)
        XCTAssertEqual(last.records.count, 1)
        try await adapter.acknowledgeUploadedRecords(last.records, from: last)
        try await requireQuiet(adapter)
    }

    func testEncodedArchiveMustFitSingleRealmBlob() throws {
        let record = CKRecord(recordType: "LargeEvidence")
        record["bytes"] = Data(repeating: 7, count: 16_777_200) as CKRecordValue
        XCTAssertThrowsError(try BigSyncRecordPayload.encode(record)) { error in
            XCTAssertEqual(error as? BigSyncRecordContractError, .evidenceCapacityExceeded)
        }
    }

    func testEvidenceIdentityRetainsLengthFramedUTF8AndLowercaseHex() {
        XCTAssertEqual(BigSyncRecordPayload.identity(["bigsync-conflict-v1", "未読:🌿", ""]),
                       "47b48ebc4b4ccf9c5971f07fc0a327aca65ee089de96d87bbb9c6d6deecfff8a")
    }

    func testConflictPreviewDecodesArchivedReadingHistoryCounts() throws {
        let record = CKRecord(recordType: "ArticleReadControlV2")
        record["stableSentenceCount"] = BigSyncStringEncodedIntegerCodec.encode(13) as CKRecordValue
        record["stableSegmentCount"] = BigSyncStringEncodedIntegerCodec.encode(49) as CKRecordValue
        let restored = try BigSyncRecordPayload.decode(BigSyncRecordPayload.encode(record))
        XCTAssertEqual(BigSyncConflictReview.details(restored),
                       [Int64(13).formatted() + " sentences", Int64(49).formatted() + " segments"])
        restored["stableSegmentCount"] = "049" as CKRecordValue
        XCTAssertEqual(BigSyncConflictReview.details(restored), [Int64(13).formatted() + " sentences"])
    }

    func testConflictPreviewShowsProgressWithIdenticalTitles() {
        let record = CKRecord(recordType: "ArticleReadingProgress")
        record["title"] = "Story" as CKRecordValue
        record["fractionalCompletion"] = 0.5 as CKRecordValue
        record["wordsRead"] = 100 as CKRecordValue
        let before = BigSyncConflictReview.details(record)
        record["wordsRead"] = 120 as CKRecordValue
        XCTAssertEqual(before.count, 2)
        XCTAssertNotEqual(before, BigSyncConflictReview.details(record))
    }

    @BigSyncBackgroundActor
    func testStaleConflictDecisionCannotDiscardNewTyping() async throws {
        let (adapter, realm) = try await fixture()
        let object = RetainedContractRow()
        try realm.write { realm.add(object); object.title = "mine"; object.refreshChangeMetadata(explicitlyModified: true) }
        _ = try await deliver([record(adapter, title: "theirs")], to: adapter)
        let old = try XCTUnwrap(try adapter.unresolvedRecordConflicts().first)
        try realm.write { object.title = "new typing"; object.refreshChangeMetadata(explicitlyModified: true) }
        do {
            try await adapter.resolveRecordConflict(id: old.id, expectedGeneration: old.generation, choice: .useIncoming)
            XCTFail("A stale UI choice cannot overwrite new typing")
        } catch BigSyncRecordContractError.staleConflict { }
        XCTAssertEqual(object.title, "new typing")
        try await adapter.refreshRecordConflict(old.id)
        let current = try XCTUnwrap(try adapter.unresolvedRecordConflicts().first)
        XCTAssertNotEqual(current.generation, old.generation)
        try await adapter.resolveRecordConflict(id: current.id, expectedGeneration: current.generation, choice: .useIncoming)
        XCTAssertEqual(object.title, "theirs")
    }

    @BigSyncBackgroundActor
    func testSchemaMismatchPreservesInsteadOfReinterpretingBaseline() async throws {
        let (adapter, realm) = try await fixture()
        _ = try await deliver([record(adapter)], to: adapter)
        let object = try value(realm)
        try realm.write {
            realm.objects(BigSyncRecordBaseline.self).first?.schemaSignature = "old-codec"
            object.title = "mine"
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        _ = try await deliver([record(adapter, title: "remote")], to: adapter)
        XCTAssertEqual(object.title, "mine")
        XCTAssertEqual(try adapter.unresolvedRecordConflicts().count, 1)
    }

    private func tagged(_ record: CKRecord, _ tag: String) throws -> CKRecord {
        let copy = try BigSyncRecordPayload.decode(BigSyncRecordPayload.encode(record))
        guard copy.responds(to: NSSelectorFromString("setRecordChangeTag:")) else {
            throw NSError(domain: "RetainedContractFixture", code: 1,
                userInfo: [NSLocalizedDescriptionKey: "CloudKit SDK cannot set test recordChangeTag"])
        }
        _ = copy.perform(NSSelectorFromString("setRecordChangeTag:"), with: tag as NSString)
        let decoded = try BigSyncRecordPayload.decode(BigSyncRecordPayload.encode(copy))
        XCTAssertEqual(decoded.recordChangeTag, tag)
        return decoded
    }

    @BigSyncBackgroundActor
    func testUnresolvedComparisonConflictDoesNotSynthesizeSyncedEntityOrOverwriteEncodedRecord() async throws {
        // Case 1: Unbased conflict on a never-uploaded local row must not synthesize
        // a `.synced` SyncedEntity or store the unaccepted remote record's system fields.
        do {
            let (adapter, realm) = try await fixture()
            let object = RetainedContractRow()
            try realm.write {
                realm.add(object)
                object.title = "mine"
                object.refreshChangeMetadata(explicitlyModified: true)
            }
            let conflicting = try tagged(record(adapter, title: "theirs"), "conflicting-unbased")
            let outcomes = try await deliver([conflicting], to: adapter)
            guard case let .quarantined(lineage) = outcomes.first?.disposition else {
                return XCTFail("Expected unresolved conflict to quarantine incoming record")
            }
            let tracking = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
            XCTAssertNotNil(tracking.object(ofType: BigSyncInboundSemanticQuarantine.self, forPrimaryKey: lineage))
            XCTAssertEqual(try adapter.unresolvedRecordConflicts().count, 1)
            let tracked = try XCTUnwrap(tracking.object(ofType: SyncedEntity.self, forPrimaryKey: conflicting.recordID.recordName))
            XCTAssertEqual(tracked.entityState, .new)
            XCTAssertNil(tracked.encodedRecord, "Unaccepted conflicting server record must not populate SyncedEntity.encodedRecord")
        }

        // Case 2: Unresolved conflict on a previously synced row must preserve
        // the prior accepted SyncedEntity.encodedRecord and change tag.
        do {
            let (adapter, realm) = try await fixture()
            let accepted = try tagged(record(adapter, title: "original"), "accepted-tag")
            _ = try await deliver([accepted], to: adapter)
            let tracking = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
            let tracked = try XCTUnwrap(tracking.object(ofType: SyncedEntity.self, forPrimaryKey: accepted.recordID.recordName))
            XCTAssertEqual(tracked.entityState, .synced)
            let originalEncoded = try XCTUnwrap(tracked.encodedRecord)
            XCTAssertEqual(adapter.getRecord(for: tracked)?.recordChangeTag, "accepted-tag")

            let object = try value(realm)
            try realm.write {
                realm.objects(BigSyncRecordBaseline.self).first?.schemaSignature = "old-codec"
                object.title = "mine"
                object.refreshChangeMetadata(explicitlyModified: true)
            }
            let conflicting = try tagged(record(adapter, title: "remote"), "conflicting-tag")
            let outcomes = try await deliver([conflicting], to: adapter)
            guard case let .quarantined(lineage) = outcomes.first?.disposition else {
                return XCTFail("Expected unresolved schema-mismatch conflict to quarantine incoming record")
            }
            XCTAssertNotNil(tracking.object(ofType: BigSyncInboundSemanticQuarantine.self, forPrimaryKey: lineage))
            XCTAssertEqual(try adapter.unresolvedRecordConflicts().count, 1)
            XCTAssertEqual(tracked.encodedRecord, originalEncoded, "Conflicting server record must not overwrite prior accepted encodedRecord")
            XCTAssertEqual(adapter.getRecord(for: tracked)?.recordChangeTag, "accepted-tag")
        }
    }

    @BigSyncBackgroundActor
    func testIndependentNoteTextAndTaskDoNotCreateRecoveryCopy() async throws {
        let (adapter, realm) = try await fixture()
        let note = ContractRecoveryNote()
        try realm.write { realm.add(note); note.refreshChangeMetadata(explicitlyModified: true) }
        try await adapter.didFinishImport()
        let baseline = try await adapter.prepareUploadBatch(limit: 10)
        try await adapter.acknowledgeUploadedRecords(baseline.records, from: baseline)
        try realm.write { note.text = "mine"; note.refreshChangeMetadata(explicitlyModified: true) }
        let incoming = try XCTUnwrap(baseline.records.first?.copy() as? CKRecord)
        incoming["isDone"] = true as CKRecordValue
        _ = try await deliver([incoming], to: adapter)
        XCTAssertEqual(note.text, "mine")
        XCTAssertEqual(note.isDone, true)
        XCTAssertEqual(realm.objects(ContractRecoveryNote.self).count, 1)
    }

    @BigSyncBackgroundActor
    func testSameTextCollisionPreservesLosingVersionOnce() async throws {
        let (adapter, realm) = try await fixture()
        let note = ContractRecoveryNote()
        try realm.write { realm.add(note); note.refreshChangeMetadata(explicitlyModified: true, at: Date(timeIntervalSinceReferenceDate: 10)) }
        try await adapter.didFinishImport()
        let baseline = try await adapter.prepareUploadBatch(limit: 10)
        try await adapter.acknowledgeUploadedRecords(baseline.records, from: baseline)
        try realm.write { note.text = "mine"; note.refreshChangeMetadata(explicitlyModified: true, at: Date(timeIntervalSinceReferenceDate: 20)) }
        let incoming = try XCTUnwrap(baseline.records.first?.copy() as? CKRecord)
        incoming["text"] = "theirs" as CKRecordValue
        incoming["modifiedAt"] = Date(timeIntervalSinceReferenceDate: 30) as CKRecordValue
        incoming["explicitlyModifiedAt"] = Date(timeIntervalSinceReferenceDate: 30) as CKRecordValue
        _ = try await deliver([incoming], to: adapter)
        _ = try await deliver([incoming], to: adapter)
        XCTAssertEqual(Set(realm.objects(ContractRecoveryNote.self).map(\.text)), ["mine", "theirs"])
        XCTAssertEqual(realm.objects(ContractRecoveryNote.self).count, 2)
    }

    @BigSyncBackgroundActor
    func testEvidenceTableDoesNotAdoptOrdinaryModels() async throws {
        let (adapter, realm) = try await fixture()
        let object = UnadoptedContractRow()
        try realm.write { realm.add(object); object.refreshChangeMetadata(explicitlyModified: true) }
        try await adapter.didFinishImport()
        let saves = try await adapter.prepareUploadBatch(limit: 10)
        XCTAssertEqual(saves.records.count, 1)
        XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
        try await adapter.acknowledgeUploadedRecords(saves.records, from: saves)
        XCTAssertTrue(realm.objects(BigSyncRecordBaseline.self).isEmpty)
    }

    func testAtomicGroupsCannotProduceAMixedSnapshot() throws {
        func fields(_ a: String, _ b: String) -> [String: Data] { ["a": Data(a.utf8), "b": Data(b.utf8)] }
        let contract = BigSyncRecordContract(policy: .independentFields, atomicFieldGroups: [["a", "b"]])
        let result = try BigSyncRecordReconciliationPlanner.plan(base: fields("0", "0"),
            local: fields("1", "0"), remote: fields("0", "2"), policy: contract.policy,
            contract: contract, pending: true, existing: true, localDeleted: false, remoteDeleted: false,
            localLifetime: nil, remoteLifetime: nil, preferRemote: true)
        guard case let .commit(transition) = result else { return XCTFail("Expected complete group") }
        XCTAssertEqual(transition.incomingFields, ["a", "b"])
    }
    @BigSyncBackgroundActor
    func testAdoptedInboundCannotSilentlyUseWrongMergePolicy() async throws {
        let (adapter, realm) = try await fixture()
        adapter.mergePolicy = .server
        do {
            _ = try await deliver([record(adapter)], to: adapter)
            XCTFail("An adopted model cannot silently use legacy merging")
        } catch BigSyncRecordContractError.invalidDeclaration { }
        XCTAssertTrue(realm.objects(RetainedContractRow.self).isEmpty)
    }

    @BigSyncBackgroundActor
    func testCanonicalContractValidationRequiresEveryEvidenceTable() async throws {
        let (_, realm) = try await fixture()
        try BigSyncRecordContract.validate(configuration: realm.configuration)
        var partial = realm.configuration
        partial.objectTypes = partial.objectTypes?.filter { $0.className() != BigSyncRecordSubmission.className() }
        XCTAssertThrowsError(try BigSyncRecordContract.validate(configuration: partial))
    }

    @BigSyncBackgroundActor
    func testBoundPendingPredecessorAcceptsOnlyBaselineAndRetiresUncertainty() async throws {
        let (adapter, realm) = try await fixture()
        let control = BoundContractControl()
        try realm.write { realm.add(control); control.refreshChangeMetadata(explicitlyModified: true) }
        try await adapter.didFinishImport()
        let first = try await adapter.prepareUploadBatch(limit: 10)
        let unbound = try BigSyncRecordPayload.encode(try XCTUnwrap(first.records.first))
        try realm.write { control.digest = "bound"; control.refreshChangeMetadata(explicitlyModified: true) }
        let boundGeneration = try XCTUnwrap(
            realm.objects(BigSyncPendingMutation.self).first?.generation
        )
        let accepted = try await deliver([BigSyncRecordPayload.decode(unbound)], to: adapter)
        XCTAssertEqual(
            accepted.map(\.disposition),
            [.preservedPendingLocal(generation: boundGeneration)]
        )
        XCTAssertEqual(control.digest, "bound")
        XCTAssertEqual(
            realm.objects(BigSyncPendingMutation.self).first?.generation,
            boundGeneration,
            "Accepting server baseline evidence must not relabel the pending semantic extension"
        )
        XCTAssertTrue(realm.objects(BigSyncRecordSubmission.self).isEmpty)
        let bound = try await adapter.prepareUploadBatch(limit: 10)
        XCTAssertEqual(bound.records.first?["digest"] as? String, "bound")
        try await adapter.acknowledgeUploadedRecords(bound.records, from: bound)
        try await requireQuiet(adapter)
    }

    @BigSyncBackgroundActor
    func testRecoveryCopyRedeliveryPreservesUserEditsToTheCopy() async throws {
        let (adapter, realm) = try await fixture()
        let note = ContractRecoveryNote()
        try realm.write { realm.add(note); note.text = "losing"; note.refreshChangeMetadata(explicitlyModified: true) }
        let source = CKRecord(recordType: ContractRecoveryNote.className(),
            recordID: .init(recordName: ContractRecoveryNote.className() + "." + note.id.uuidString,
                            zoneID: adapter.recordZoneID))
        let context = BigSyncRecordRebaseContext(namespace: "test", account: "account", binding: "binding")
        try realm.write {
            try BigSyncRecordEvidenceStore(context: context, realm: realm)
                .preserveNoteCopy(losingObject: note, record: source, fieldNames: ["text"])
        }
        let copy = try XCTUnwrap(realm.objects(ContractRecoveryNote.self).first { $0.id != note.id })
        try realm.write {
            copy.text = "user refined recovery copy"
            try BigSyncRecordEvidenceStore(context: context, realm: realm)
                .preserveNoteCopy(losingObject: note, record: source, fieldNames: ["text"])
        }
        XCTAssertEqual(copy.text, "user refined recovery copy")
        XCTAssertEqual(realm.objects(ContractRecoveryNote.self).count, 2)
    }

    @BigSyncBackgroundActor
    func testAcceptedCASSystemFieldsCommitWithTheBaseline() async throws {
        let (adapter, realm) = try await fixture()
        let incoming = record(adapter)
        _ = try await deliver([incoming], to: adapter)
        let row = try XCTUnwrap(realm.objects(BigSyncRecordBaseline.self).first)
        let archived = try XCTUnwrap(row.acceptedSystemFields)
        let restored = try BigSyncRecordPayload.record(systemFields: archived)
        XCTAssertEqual(restored.recordID, incoming.recordID)
        XCTAssertEqual(restored.recordType, incoming.recordType)
        XCTAssertEqual(restored.recordChangeTag, row.serverChangeTag)
        XCTAssertTrue(restored.allKeys().isEmpty, "Accepted CAS evidence must not retain payload history")
        let revision = row.revision
        _ = try await deliver([incoming], to: adapter)
        XCTAssertEqual(row.revision, revision)
    }

    @BigSyncBackgroundActor
    func testLargeArchivePreservesBothBinaryPlistLayersAndPayloads() async throws {
        let (adapter, realm) = try await fixture()
        let context = try XCTUnwrap(adapter.recordRebaseContext)
        let payload = Data(repeating: 0xA7, count: ConflictExportBuffer.memoryLimit + 1)
        let timestamp = Date(timeIntervalSinceReferenceDate: 123.125)
        try realm.write {
            let row = BigSyncRecordConflict()
            row.id = "large"
            row.namespace = context.namespace
            row.localPayload = payload
            row.incomingPayload = Data([1, 2, 3])
            row.createdAt = timestamp
            realm.add(row)
        }
        let archive = try adapter.exportPreservedRecordConflicts()
        let envelope = try BigSyncConflictArchive.encode(archives: [archive], format: "ManabiSyncRecovery-v1")
        var format = PropertyListSerialization.PropertyListFormat.xml
        let decoded = try XCTUnwrap(PropertyListSerialization.propertyList(
            from: envelope, format: &format) as? [String: Any])
        XCTAssertEqual(format, .binary)
        XCTAssertEqual(decoded["format"] as? String, "ManabiSyncRecovery-v1")
        let inner = try XCTUnwrap((decoded["archives"] as? [Data])?.first)
        XCTAssertEqual(inner, archive)
        let container = try XCTUnwrap(PropertyListSerialization.propertyList(
            from: inner, format: &format) as? [String: Any])
        XCTAssertEqual(format, .binary)
        XCTAssertEqual(container["format"] as? String, "BigSyncPreservedConflicts-v1")
        let row = try XCTUnwrap((container["records"] as? [[String: Any]])?.first)
        XCTAssertEqual(row["createdAt"] as? Date, timestamp)
        XCTAssertEqual(row["localPayload"] as? Data, payload)
        XCTAssertEqual(row["incomingPayload"] as? Data, Data([1, 2, 3]))
    }

    @BigSyncBackgroundActor
    func testConflictArchivePruningCannotDiscardUnresolvedWork() async throws {
        let (adapter, realm) = try await fixture()
        let object = RetainedContractRow()
        try realm.write {
            realm.add(object)
            object.title = "private local work"
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        _ = try await deliver([record(adapter, title: "remote work")], to: adapter)
        let conflict = try XCTUnwrap(try adapter.unresolvedRecordConflicts().first)
        let archive = try adapter.exportPreservedRecordConflicts()
        XCTAssertFalse(archive.isEmpty)
        try await adapter.discardResolvedRecordConflictArchives()
        XCTAssertEqual(try adapter.unresolvedRecordConflicts().count, 1)
        try await adapter.resolveRecordConflict(id: conflict.id,
            expectedGeneration: conflict.generation, choice: .keepLocal)
        XCTAssertTrue(try adapter.unresolvedRecordConflicts().isEmpty)
        XCTAssertEqual(object.title, "private local work")
        try await adapter.discardResolvedRecordConflictArchives()
        XCTAssertTrue(realm.objects(BigSyncRecordConflict.self).isEmpty)
        XCTAssertFalse(realm.objects(BigSyncPendingMutation.self).isEmpty)
    }

    @BigSyncBackgroundActor
    func testUnbasedRecoveryCannotReverseAnOrderedLifetime() async throws {
        let (adapter, realm) = try await fixture()
        let initial = RetainedContractRow()
        let successor = try BigSyncLifetimeID.next(after: initial.epoch)
        try realm.write {
            realm.add(initial)
            initial.title = "local title without an accepted base"
            initial.refreshChangeMetadata(explicitlyModified: true)
        }
        _ = try await deliver([record(adapter, epoch: successor, deleted: true)], to: adapter)
        let conflict = try XCTUnwrap(try adapter.unresolvedRecordConflicts().first)
        XCTAssertEqual(conflict.requiredChoice, .useIncoming)
        XCTAssertEqual(conflict.incomingLifetime, successor)
        XCTAssertTrue(conflict.incomingIsDeleted)
        do {
            try await adapter.resolveRecordConflict(id: conflict.id,
                expectedGeneration: conflict.generation, choice: .keepLocal)
            XCTFail("A record choice cannot roll back the shared lifecycle order")
        } catch BigSyncRecordContractError.staleConflict { }
        XCTAssertEqual(initial.epoch, "E0")
        try await adapter.resolveRecordConflict(id: conflict.id,
            expectedGeneration: conflict.generation, choice: .useIncoming)
        XCTAssertEqual(initial.epoch, successor)
        XCTAssertTrue(initial.isDeleted)
        XCTAssertTrue(try adapter.unresolvedRecordConflicts().isEmpty)
        XCTAssertFalse(try adapter.exportPreservedRecordConflicts().isEmpty)
    }

    @BigSyncBackgroundActor
    func testDeletedRecoveryNoteCannotBeRecreatedAfterPhysicalCleanup() async throws {
        let (adapter, realm) = try await fixture()
        let note = ContractRecoveryNote()
        try realm.write { realm.add(note); note.text = "losing"; note.refreshChangeMetadata(explicitlyModified: true) }
        let source = CKRecord(recordType: ContractRecoveryNote.className(),
            recordID: .init(recordName: ContractRecoveryNote.className() + "." + note.id.uuidString,
                            zoneID: adapter.recordZoneID))
        let context = BigSyncRecordRebaseContext(namespace: "test", account: "account", binding: "binding")
        try realm.write {
            try BigSyncRecordEvidenceStore(context: context, realm: realm)
                .preserveNoteCopy(losingObject: note, record: source, fieldNames: ["text"])
        }
        let copy = try XCTUnwrap(realm.objects(ContractRecoveryNote.self).first { $0.id != note.id })
        let receipt = try XCTUnwrap(realm.objects(BigSyncRecordConflict.self).where { $0.isPreservationReceipt }.first)
        let receiptID = receipt.id
        // The source row remains live. Only the user's recovery copy is gone,
        // as it would be after a successful ordinary note-deletion cleanup.
        try realm.write { realm.delete(copy) }
        try await adapter.discardResolvedRecordConflictArchives()
        XCTAssertNotNil(realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: receiptID))
        try realm.write {
            try BigSyncRecordEvidenceStore(context: context, realm: realm)
                .preserveNoteCopy(losingObject: note, record: source, fieldNames: ["text"])
        }
        XCTAssertEqual(realm.objects(ContractRecoveryNote.self).count, 1)
        XCTAssertEqual(realm.objects(BigSyncRecordConflict.self).where { $0.isPreservationReceipt }.count, 1)
        XCTAssertTrue(try adapter.unresolvedRecordConflicts().isEmpty)
    }


    @BigSyncBackgroundActor
    private final class RecoveryAuthority {
        enum Failure: Error { case revoked }
        var calls = 0
        let revokeAtTransaction: Bool
        let revokeOnValidation: Int
        init(revokeAtTransaction: Bool = true, revokeOnValidation: Int = 2) {
            self.revokeAtTransaction = revokeAtTransaction
            self.revokeOnValidation = revokeOnValidation
        }
        func validate() throws {
            calls += 1
            if revokeAtTransaction && calls >= revokeOnValidation { throw Failure.revoked }
        }
    }

    @BigSyncBackgroundActor
    private func unbasedRecoveryFixture(commitPage: Bool = false, stagedCandidate: Bool = false) async throws -> (RealmSwiftAdapter, Realm, RetainedContractRow, BigSyncRecordConflictSnapshot) {
        let (adapter, realm) = try await fixture()
        let object = RetainedContractRow()
        try realm.write {
            realm.add(object)
            object.title = "mine"
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        if stagedCandidate {
            try await adapter.didFinishImport()
            let batch = try await adapter.prepareUploadBatch(limit: 10)
            XCTAssertEqual(batch.records.count, 1)
            XCTAssertEqual(realm.objects(BigSyncRecordSubmission.self).count, 1)
        }
        let results = try await deliver([record(adapter, title: "theirs")], to: adapter)
        if commitPage {
            let first = RecordZoneChangeCursor(serializedData: Data("conflict-page".utf8))
            try await adapter.commitInboundPage(.init(previousCursor: nil, nextCursor: first,
                liveResults: results, deletionResults: []))
            // Advance the head so the quarantine's exact receipt is collectible
            // after retirement, rather than protected as the current feed head.
            try await adapter.commitInboundPage(.init(previousCursor: first,
                nextCursor: .init(serializedData: Data("successor-page".utf8)),
                liveResults: [], deletionResults: []))
        }
        return (adapter, realm, object, try XCTUnwrap(try adapter.unresolvedRecordConflicts().first))
    }

#if DEBUG
    @BigSyncBackgroundActor
    func testConflictRefreshRollsBackAfterSynchronousAccountFencePoison() async throws {
        try await assertRecoveryEvidenceRollsBackAfterAccountFencePoison(discarding: false)
    }

    @BigSyncBackgroundActor
    func testConflictArchiveDiscardRollsBackAfterSynchronousAccountFencePoison() async throws {
        try await assertRecoveryEvidenceRollsBackAfterAccountFencePoison(discarding: true)
    }

    @BigSyncBackgroundActor
    private func assertRecoveryEvidenceRollsBackAfterAccountFencePoison(discarding: Bool) async throws {
        let (adapter, realm, object, conflict) = try await unbasedRecoveryFixture()
        if discarding {
            try await adapter.resolveRecordConflict(id: conflict.id,
                expectedGeneration: conflict.generation, choice: .keepLocal)
        } else {
            try realm.write {
                object.title = "new typing"
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }
        let transport = ConflictDecisionAuthorityTransport()
        let synchronizer = CloudKitSynchronizer(
            identifier: "recovery-evidence-final-authority-" + UUID().uuidString,
            containerIdentifier: "iCloud.test.recovery-evidence-final-authority",
            database: transport, recordZoneID: adapter.recordZoneID,
            keyValueStore: ConflictDecisionAuthorityStore(),
            accountIdentifierProvider: { "account" },
            accountStatusProvider: { .available },
            logger: Logger(label: "RecoveryEvidenceAuthorityTests"))
        addTeardownBlock { @BigSyncBackgroundActor in
            adapter._testAfterConflictRecoveryEvidenceMutation = nil
            await synchronizer.cancelSynchronizationAndWait()
        }
        try await synchronizer._test_validateSynchronizationAccount()
        let lease = try XCTUnwrap(synchronizer.accountScopeLease())
        let fence = synchronizer.accountScopeAuthorityFence
        let context = try XCTUnwrap(adapter.recordRebaseContext)
        let archive = try XCTUnwrap(realm.object(ofType: BigSyncRecordConflict.self,
            forPrimaryKey: conflict.id))
        let originalLocal = archive.localPayload
        let originalIncoming = archive.incomingPayload
        let originalResolved = archive.isResolved
        let originalFields = try BigSyncRecordFingerprint.fields(of: object)
        let generation = try XCTUnwrap(realm.objects(BigSyncPendingMutation.self).first).generation
        let baselineCount = realm.objects(BigSyncRecordBaseline.self).count
        let submissionCount = realm.objects(BigSyncRecordSubmission.self).count
        var reachedProvisionalMutation = false
        adapter._testAfterConflictRecoveryEvidenceMutation = {
            if discarding {
                XCTAssertNil(realm.object(ofType: BigSyncRecordConflict.self,
                    forPrimaryKey: conflict.id), "The retained archive is provisionally deleted")
            } else {
                XCTAssertEqual(realm.objects(BigSyncRecordConflict.self).count, 2)
                XCTAssertEqual(realm.object(ofType: BigSyncRecordConflict.self,
                    forPrimaryKey: conflict.id)?.isResolved, true)
                XCTAssertEqual(realm.objects(BigSyncRecordConflict.self)
                    .where { !$0.isResolved }.first?.generation, generation,
                    "The replacement review archives the current successor edit")
            }
            // This is the fence poisoned synchronously by CKAccountChanged.
            // The actor-owned adapter namespace intentionally remains current.
            fence.poison()
        }
        do {
            if discarding {
                try await adapter.discardResolvedRecordConflictArchives(validateAuthority: {
                    try synchronizer.validateAccountScopeLease(lease)
                })
            } else {
                try await adapter.refreshRecordConflict(conflict.id, validateAuthority: {
                    try synchronizer.validateAccountScopeLease(lease)
                })
            }
            XCTFail("Revoked account authority must roll back the provisional evidence mutation")
        } catch BigSyncAccountScopeLeaseError.unavailable {
            reachedProvisionalMutation = true
        }
        adapter._testAfterConflictRecoveryEvidenceMutation = nil
        XCTAssertTrue(reachedProvisionalMutation)
        XCTAssertTrue(fence.rejectsAuthority)
        XCTAssertEqual(adapter.recordRebaseContext, context)
        XCTAssertFalse(realm.isInWriteTransaction)
        let retained = try XCTUnwrap(realm.object(ofType: BigSyncRecordConflict.self,
            forPrimaryKey: conflict.id))
        XCTAssertEqual(realm.objects(BigSyncRecordConflict.self).count, 1)
        XCTAssertEqual(retained.localPayload, originalLocal)
        XCTAssertEqual(retained.incomingPayload, originalIncoming)
        XCTAssertEqual(retained.isResolved, originalResolved)
        XCTAssertEqual(try BigSyncRecordFingerprint.fields(of: object), originalFields)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, generation)
        XCTAssertEqual(realm.objects(BigSyncRecordBaseline.self).count, baselineCount)
        XCTAssertEqual(realm.objects(BigSyncRecordSubmission.self).count, submissionCount)
        await synchronizer.cancelSynchronizationAndWait()
    }



    @BigSyncBackgroundActor
    func testDefaultConflictResolutionRejectsCancellationResetAndFreshRetry() async throws {
        for choice: BigSyncRecordConflictChoice in [.keepLocal, .useIncoming] {
            let (adapter, realm, object, conflict) = try await unbasedRecoveryFixture(
                commitPage: true, stagedCandidate: true)
            let originalFields = try BigSyncRecordFingerprint.fields(of: object)
            let pending = try XCTUnwrap(realm.objects(BigSyncPendingMutation.self).first).generation
            let submission = try XCTUnwrap(realm.objects(BigSyncRecordSubmission.self).first).candidateIdentity
            let tracking = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
            let quarantine = try XCTUnwrap(tracking.objects(BigSyncInboundSemanticQuarantine.self).first)
            let lineageID = quarantine.lineageID
            let receiptID = quarantine.committedPageReceiptID
            adapter._testBeforeRecordConflictDecisionWrite = {
                adapter.cancelSynchronization()
                try adapter.prepareForFencedMigrationAfterCancellation()
            }
            defer { adapter._testBeforeRecordConflictDecisionWrite = nil }
            do {
                try await adapter.resolveRecordConflict(id: conflict.id,
                    expectedGeneration: conflict.generation, choice: choice)
                XCTFail("Default conflict authority adopted a successor cancellation generation")
            } catch is CancellationError { }
            XCTAssertEqual(try BigSyncRecordFingerprint.fields(of: object), originalFields)
            XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, pending)
            XCTAssertEqual(realm.objects(BigSyncRecordSubmission.self).first?.candidateIdentity, submission)
            XCTAssertTrue(realm.objects(BigSyncRecordBaseline.self).isEmpty)
            XCTAssertEqual(try adapter.unresolvedRecordConflicts().map(\.id), [conflict.id])
            XCTAssertNotNil(tracking.object(ofType: BigSyncInboundSemanticQuarantine.self, forPrimaryKey: lineageID))
            XCTAssertNotNil(tracking.object(ofType: BigSyncInboundPageReceipt.self, forPrimaryKey: receiptID))

            adapter._testBeforeRecordConflictDecisionWrite = nil
            try await adapter.unsetCancellation()
            try await adapter.resolveRecordConflict(id: conflict.id,
                expectedGeneration: conflict.generation, choice: choice)
            XCTAssertEqual(object.title, choice == .keepLocal ? "mine" : "theirs")
            XCTAssertTrue(try adapter.unresolvedRecordConflicts().isEmpty)
            XCTAssertNil(tracking.object(ofType: BigSyncInboundSemanticQuarantine.self, forPrimaryKey: lineageID))
            XCTAssertNil(tracking.object(ofType: BigSyncInboundPageReceipt.self, forPrimaryKey: receiptID))
        }
    }

    @BigSyncBackgroundActor
    func testDefaultConflictRefreshRejectsCancellationResetAndFreshRetry() async throws {
        let (adapter, realm, object, conflict) = try await unbasedRecoveryFixture()
        try realm.write {
            object.title = "new typing"
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let pending = try XCTUnwrap(realm.objects(BigSyncPendingMutation.self).first).generation
        adapter._testAfterConflictRecoveryEvidenceMutation = {
            XCTAssertEqual(realm.object(ofType: BigSyncRecordConflict.self,
                forPrimaryKey: conflict.id)?.isResolved, true)
            adapter.cancelSynchronization()
            try adapter.prepareForFencedMigrationAfterCancellation()
        }
        defer { adapter._testAfterConflictRecoveryEvidenceMutation = nil }
        do {
            try await adapter.refreshRecordConflict(conflict.id)
            XCTFail("Default refresh authority adopted a successor cancellation generation")
        } catch is CancellationError { }
        XCTAssertEqual(try adapter.unresolvedRecordConflicts().map(\.id), [conflict.id])
        XCTAssertEqual(try adapter.unresolvedRecordConflicts().first?.generation, conflict.generation)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, pending)
        XCTAssertEqual(object.title, "new typing")

        adapter._testAfterConflictRecoveryEvidenceMutation = nil
        try await adapter.unsetCancellation()
        try await adapter.refreshRecordConflict(conflict.id)
        let fresh = try XCTUnwrap(try adapter.unresolvedRecordConflicts().first)
        XCTAssertEqual(fresh.generation, pending)
        XCTAssertEqual(object.title, "new typing")
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, pending)
    }

    @BigSyncBackgroundActor
    func testDefaultConflictArchiveCleanupRejectsCancellationResetAndFreshRetry() async throws {
        let (adapter, realm, _, conflict) = try await unbasedRecoveryFixture()
        let tracking = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        let quarantine = try XCTUnwrap(tracking.objects(BigSyncInboundSemanticQuarantine.self).first)
        let residual = BigSyncInboundSemanticQuarantine(value: quarantine)
        let lineageID = residual.lineageID
        try await adapter.resolveRecordConflict(id: conflict.id,
            expectedGeneration: conflict.generation, choice: .keepLocal)
        try tracking.write { tracking.add(residual, update: .modified) }
        let archive = try XCTUnwrap(realm.objects(BigSyncRecordConflict.self).first).localPayload
        let pending = realm.objects(BigSyncPendingMutation.self).first?.generation
        adapter._testAfterConflictRecoveryEvidenceMutation = {
            XCTAssertTrue(realm.objects(BigSyncRecordConflict.self).isEmpty,
                "Archive deletion must be provisional before owner retirement")
            adapter.cancelSynchronization()
            try adapter.prepareForFencedMigrationAfterCancellation()
        }
        defer { adapter._testAfterConflictRecoveryEvidenceMutation = nil }
        do {
            try await adapter.discardResolvedRecordConflictArchives()
            XCTFail("Default archive authority retired old evidence under a successor owner")
        } catch is CancellationError { }
        // Tracking retired under valid authority before this target write.
        XCTAssertNil(tracking.object(ofType: BigSyncInboundSemanticQuarantine.self, forPrimaryKey: lineageID))
        XCTAssertEqual(realm.objects(BigSyncRecordConflict.self).first?.localPayload, archive)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, pending)

        adapter._testAfterConflictRecoveryEvidenceMutation = nil
        try await adapter.unsetCancellation()
        try await adapter.discardResolvedRecordConflictArchives()
        XCTAssertNil(tracking.object(ofType: BigSyncInboundSemanticQuarantine.self, forPrimaryKey: lineageID))
        XCTAssertTrue(realm.objects(BigSyncRecordConflict.self).isEmpty)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, pending)
    }

    @BigSyncBackgroundActor
    func testConflictDecisionRollsBackAfterSynchronousAccountFencePoison() async throws {
        for choice: BigSyncRecordConflictChoice in [.keepLocal, .useIncoming] {
            let (adapter, realm, object, conflict) = try await unbasedRecoveryFixture(
                commitPage: true, stagedCandidate: true)
            let transport = ConflictDecisionAuthorityTransport()
            let synchronizer = CloudKitSynchronizer(
                identifier: "conflict-final-authority-" + UUID().uuidString,
                containerIdentifier: "iCloud.test.conflict-final-authority",
                database: transport, recordZoneID: adapter.recordZoneID,
                keyValueStore: ConflictDecisionAuthorityStore(),
                accountIdentifierProvider: { "account" },
                accountStatusProvider: { .available },
                logger: Logger(label: "ConflictDecisionAuthorityTests"))
            addTeardownBlock { @BigSyncBackgroundActor in
                adapter._testAfterComparisonApplication = nil
                await synchronizer.cancelSynchronizationAndWait()
            }
            try await synchronizer._test_validateSynchronizationAccount()
            let lease = try XCTUnwrap(synchronizer.accountScopeLease())
            try synchronizer.validateAccountScopeLease(lease)
            let fence = synchronizer.accountScopeAuthorityFence
            let context = try XCTUnwrap(adapter.recordRebaseContext)
            let originalFields = try BigSyncRecordFingerprint.fields(of: object)
            let originalModifiedAt = object.modifiedAt
            let originalExplicitlyModifiedAt = object.explicitlyModifiedAt
            let pendingGeneration = try XCTUnwrap(realm.objects(BigSyncPendingMutation.self).first).generation
            let candidateIdentity = try XCTUnwrap(realm.objects(BigSyncRecordSubmission.self).first).candidateIdentity
            let unresolvedIDs = try adapter.unresolvedRecordConflicts().map(\.id)
            let tracking = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
            let quarantine = try XCTUnwrap(tracking.objects(BigSyncInboundSemanticQuarantine.self).first)
            let lineageID = quarantine.lineageID
            let pageReceiptID = quarantine.committedPageReceiptID
            XCTAssertFalse(pageReceiptID.isEmpty)
            XCTAssertTrue(realm.objects(BigSyncRecordBaseline.self).isEmpty)

            // Use the very fence poisoned by the production CKAccountChanged
            // observer. Avoid a global notification that would revoke unrelated
            // synchronizers in the composed test process. No observer task is
            // scheduled; adapter binding remains unchanged during this write.
            adapter._testAfterComparisonApplication = { _ in fence.poison() }
            do {
                try await adapter.resolveRecordConflict(id: conflict.id,
                    expectedGeneration: conflict.generation, choice: choice,
                    validateAuthority: { try synchronizer.validateAccountScopeLease(lease) })
                XCTFail("The account lease was revoked while the complete decision was provisional")
            } catch BigSyncAccountScopeLeaseError.unavailable { }
            adapter._testAfterComparisonApplication = nil

            XCTAssertTrue(fence.rejectsAuthority)
            XCTAssertEqual(adapter.recordRebaseContext, context)
            XCTAssertFalse(realm.isInWriteTransaction, "The poisoned decision must release its writer")
            // This assertion is a read-only observation after rollback. The
            // transaction-only journal verifier deliberately preconditions on
            // an owning write; use the adapter's supported committed-read cut.
            try adapter.validateRecordEvidenceCut(adapter.currentRecordEvidenceCut(), in: realm)
            XCTAssertEqual(try BigSyncRecordFingerprint.fields(of: object), originalFields)
            XCTAssertEqual(object.modifiedAt, originalModifiedAt)
            XCTAssertEqual(object.explicitlyModifiedAt, originalExplicitlyModifiedAt)
            XCTAssertTrue(realm.objects(BigSyncRecordBaseline.self).isEmpty)
            XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, pendingGeneration)
            XCTAssertEqual(try adapter.unresolvedRecordConflicts().map(\.id), unresolvedIDs)
            XCTAssertEqual(realm.objects(BigSyncRecordSubmission.self).first?.candidateIdentity, candidateIdentity)
            XCTAssertEqual(tracking.object(ofType: BigSyncInboundSemanticQuarantine.self,
                forPrimaryKey: lineageID)?.committedPageReceiptID, pageReceiptID)
            XCTAssertNotNil(tracking.object(ofType: BigSyncInboundPageReceipt.self,
                forPrimaryKey: pageReceiptID))
            await synchronizer.cancelSynchronizationAndWait()
        }
    }
#endif

    @BigSyncBackgroundActor
    func testRevokedResolutionAuthorityCannotCommitEitherChoice() async throws {
        for choice: BigSyncRecordConflictChoice in [.keepLocal, .useIncoming] {
            let (adapter, realm, object, conflict) = try await unbasedRecoveryFixture()
            let pending = try XCTUnwrap(realm.objects(BigSyncPendingMutation.self).first).generation
            do {
                try await adapter.resolveRecordConflict(id: conflict.id,
                    expectedGeneration: conflict.generation, choice: choice,
                    validateAuthority: {
                        if realm.isInWriteTransaction { throw RecoveryAuthority.Failure.revoked }
                    })
                XCTFail("A revoked lease must abort the target transaction")
            } catch RecoveryAuthority.Failure.revoked { }
            XCTAssertFalse(realm.isInWriteTransaction)
            XCTAssertEqual(object.title, "mine")
            XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, pending)
            XCTAssertEqual(try adapter.unresolvedRecordConflicts().map(\.id), [conflict.id])
            XCTAssertTrue(realm.objects(BigSyncRecordBaseline.self).isEmpty)
        }
    }

    @BigSyncBackgroundActor
    func testRevokedRefreshAuthorityCannotRetireOrReplaceEvidence() async throws {
        let (adapter, realm, object, conflict) = try await unbasedRecoveryFixture()
        try realm.write {
            object.title = "new typing"
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let pending = try XCTUnwrap(realm.objects(BigSyncPendingMutation.self).first).generation
        do {
            try await adapter.refreshRecordConflict(conflict.id, validateAuthority: {
                if realm.isInWriteTransaction { throw RecoveryAuthority.Failure.revoked }
            })
            XCTFail("Refreshing evidence must revalidate authority inside its transaction")
        } catch RecoveryAuthority.Failure.revoked { }
        XCTAssertFalse(realm.isInWriteTransaction)
        XCTAssertEqual(realm.objects(BigSyncRecordConflict.self).count, 1)
        XCTAssertEqual(try adapter.unresolvedRecordConflicts().first?.id, conflict.id)
        XCTAssertEqual(try adapter.unresolvedRecordConflicts().first?.generation, conflict.generation)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, pending)
        XCTAssertEqual(object.title, "new typing")
    }

    @BigSyncBackgroundActor
    func testRevokedPruneAuthorityCannotDeleteRetainedArchives() async throws {
        let (adapter, realm, _, conflict) = try await unbasedRecoveryFixture()
        try await adapter.resolveRecordConflict(id: conflict.id,
            expectedGeneration: conflict.generation, choice: .keepLocal)
        let before = try XCTUnwrap(realm.objects(BigSyncRecordConflict.self).first).localPayload
        let authority = RecoveryAuthority()
        do {
            try await adapter.discardResolvedRecordConflictArchives(
                validateAuthority: { try authority.validate() })
            XCTFail("Archive cleanup must revalidate authority inside its transaction")
        } catch RecoveryAuthority.Failure.revoked { }
        XCTAssertEqual(authority.calls, 2)
        XCTAssertEqual(realm.objects(BigSyncRecordConflict.self).count, 1)
        XCTAssertEqual(realm.objects(BigSyncRecordConflict.self).first?.localPayload, before)
        XCTAssertFalse(realm.objects(BigSyncPendingMutation.self).isEmpty)
    }

    @BigSyncBackgroundActor
    func testCurrentRecoveryAuthorityCanResolveAndDrain() async throws {
        let (adapter, _, object, conflict) = try await unbasedRecoveryFixture()
        let authority = RecoveryAuthority(revokeAtTransaction: false)
        try await adapter.resolveRecordConflict(id: conflict.id,
            expectedGeneration: conflict.generation, choice: .keepLocal,
            validateAuthority: { try authority.validate() })
        XCTAssertGreaterThanOrEqual(authority.calls, 2)
        XCTAssertEqual(object.title, "mine")
        let batch = try await adapter.prepareUploadBatch(limit: 20)
        try await adapter.acknowledgeUploadedRecords(batch.records, from: batch)
        try await requireQuiet(adapter)
    }

    @BigSyncBackgroundActor
    func testRevokedPruneCannotRetireCrashPrefixQuarantine() async throws {
        let (adapter, realm, _, conflict) = try await unbasedRecoveryFixture()
        let tracking = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        let original = try XCTUnwrap(tracking.objects(BigSyncInboundSemanticQuarantine.self).first)
        let residual = BigSyncInboundSemanticQuarantine(value: original)
        let lineage = residual.lineageID
        try await adapter.resolveRecordConflict(id: conflict.id,
            expectedGeneration: conflict.generation, choice: .keepLocal)
        // Reproduce the durable target / unretired tracking crash prefix.
        // This is persisted model state, not a patched implementation.
        try tracking.write { tracking.add(residual, update: .modified) }
        let pending = realm.objects(BigSyncPendingMutation.self).first?.generation
        let authority = RecoveryAuthority()
        do {
            try await adapter.discardResolvedRecordConflictArchives(
                validateAuthority: { try authority.validate() })
            XCTFail("Revoked archive cleanup must not consume quarantine evidence")
        } catch RecoveryAuthority.Failure.revoked { }
        XCTAssertNotNil(tracking.object(ofType: BigSyncInboundSemanticQuarantine.self, forPrimaryKey: lineage))
        XCTAssertEqual(realm.objects(BigSyncRecordConflict.self).count, 1)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, pending)
        // A fresh authorized retry must converge, not merely block forever.
        try await adapter.discardResolvedRecordConflictArchives()
        XCTAssertNil(tracking.object(ofType: BigSyncInboundSemanticQuarantine.self, forPrimaryKey: lineage))
        XCTAssertTrue(realm.objects(BigSyncRecordConflict.self).isEmpty)
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, pending)
    }

    @BigSyncBackgroundActor
    func testRecoveryAuthorityRevokedAfterTargetCommitPreservesQuarantineForRetry() async throws {
        let (adapter, realm, object, conflict) = try await unbasedRecoveryFixture()
        let tracking = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        let lineage = try XCTUnwrap(tracking.objects(BigSyncInboundSemanticQuarantine.self).first).lineageID
        do {
            try await adapter.resolveRecordConflict(id: conflict.id,
                expectedGeneration: conflict.generation, choice: .keepLocal,
                validateAuthority: {
                    // Revoke only after the durable target decision. Additional
                    // checks while that decision is provisional retain authority.
                    if !realm.isInWriteTransaction,
                       realm.object(ofType: BigSyncRecordConflict.self,
                                    forPrimaryKey: conflict.id)?.isResolved == true {
                        throw RecoveryAuthority.Failure.revoked
                    }
                })
            XCTFail("A later tracking write must not reuse the target write's authority check")
        } catch RecoveryAuthority.Failure.revoked { }
        XCTAssertEqual(object.title, "mine")
        XCTAssertEqual(realm.objects(BigSyncRecordConflict.self).first?.isResolved, true)
        XCTAssertNotNil(tracking.object(ofType: BigSyncInboundSemanticQuarantine.self, forPrimaryKey: lineage))
        let committedMutation = try XCTUnwrap(realm.objects(BigSyncPendingMutation.self).first)
        let committedGeneration = committedMutation.generation
        let committedRecordName = committedMutation.recordName
        try await adapter.discardResolvedRecordConflictArchives()
        XCTAssertNil(tracking.object(ofType: BigSyncInboundSemanticQuarantine.self, forPrimaryKey: lineage))
        // Fresh normal import replays the durable target journal after the
        // retired caller was rejected before tracking publication.
        try await adapter.didFinishImport()
        let batch = try await adapter.prepareUploadBatch(limit: 10)
        XCTAssertEqual(batch.records.count, 1)
        XCTAssertEqual(batch.matchingGenerations[committedRecordName], committedGeneration)
        try await adapter.acknowledgeUploadedRecords(batch.records, from: batch)
        try await requireQuiet(adapter)
    }

    @BigSyncBackgroundActor
    func testConflictRefreshTracksAcceptedRevisionAfterLateUploadAcknowledgement() async throws {
        let (adapter, realm) = try await fixture()
        let object = RetainedContractRow()
        try realm.write {
            realm.add(object)
            object.title = "first submitted version"
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let firstUpload = try await adapter.prepareUploadBatch(limit: 10)
        let sent = try XCTUnwrap(firstUpload.records.first)
        // A server response owns its asset bytes independently of temporary
        // upload files retired by an intervening import.
        let saved = try BigSyncRecordPayload.decode(BigSyncRecordPayload.encode(sent))
        try realm.write {
            object.title = "later local edit"
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        _ = try await deliver([record(adapter, title: "independent remote creation")], to: adapter)
        let old = try XCTUnwrap(try adapter.unresolvedRecordConflicts().first)
        XCTAssertNil(realm.objects(BigSyncRecordBaseline.self).first)
        let generation = try XCTUnwrap(realm.objects(BigSyncPendingMutation.self).first).generation

        // The earlier V1 save is now acknowledged, without acknowledging V2.
        try await adapter.acknowledgeUploadedRecords([saved], from: firstUpload)
        let accepted = try XCTUnwrap(realm.objects(BigSyncRecordBaseline.self).first)
        let acceptedRevision = accepted.revision
        XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, generation)
        XCTAssertEqual(object.title, "later local edit")
        do {
            try await adapter.resolveRecordConflict(id: old.id,
                expectedGeneration: old.generation, choice: .keepLocal)
            XCTFail("The old displayed comparison revision must remain stale")
        } catch BigSyncRecordContractError.staleConflict { }

        try await adapter.refreshRecordConflict(old.id)
        let refreshed = try XCTUnwrap(try adapter.unresolvedRecordConflicts().first)
        XCTAssertNotEqual(refreshed.id, old.id, "Changed accepted evidence requires a fresh immutable review identity")
        XCTAssertEqual(refreshed.generation, generation, "An acknowledgement need not change newer local intent")
        XCTAssertEqual(realm.object(ofType: BigSyncRecordConflict.self,
            forPrimaryKey: refreshed.id)?.comparisonRevision, acceptedRevision)
        // A second refresh with unchanged evidence must not grow the archive.
        let count = realm.objects(BigSyncRecordConflict.self).count
        try await adapter.refreshRecordConflict(refreshed.id)
        XCTAssertEqual(realm.objects(BigSyncRecordConflict.self).count, count)
        do {
            try await adapter.resolveRecordConflict(id: refreshed.id,
                expectedGeneration: refreshed.generation, choice: .keepLocal)
        } catch {
            XCTFail("Fresh review must resolve after the accepted baseline changes: \(error)")
            return
        }
        XCTAssertEqual(object.title, "later local edit")
        let final = try await adapter.prepareUploadBatch(limit: 10)
        try await adapter.acknowledgeUploadedRecords(final.records, from: final)
        try await requireQuiet(adapter)
    }

    @BigSyncBackgroundActor
    private final class ResolutionDuringPruning {
        let realm: Realm
        let resolved: BigSyncRecordConflict
        let accepted: BigSyncRecordBaseline
        let pending: BigSyncPendingMutation
        var didCommitResolution = false
        var calls = 0
        init(realm: Realm, resolved: BigSyncRecordConflict,
             accepted: BigSyncRecordBaseline, pending: BigSyncPendingMutation) {
            self.realm = realm
            self.resolved = resolved
            self.accepted = accepted
            self.pending = pending
        }
        func validate() throws {
            calls += 1
            guard calls == 2 else { return }
            // The pruning operation has already selected resolved A and is
            // entering the tracking write on a different Realm. Commit B's
            // complete target resolution now. These rows were recorded from
            // an actual keep-local resolution, not hand-invented evidence.
            // This phase can commit during pruning's asynchronous wait.
            try realm.write {
                realm.add(resolved, update: .modified)
                realm.add(accepted, update: .modified)
                realm.add(pending, update: .modified)
            }
            didCommitResolution = true
        }
    }

    @BigSyncBackgroundActor
    func testArchivePruningCannotConsumeResolutionOutsideItsRetiredSnapshot() async throws {
        let (adapter, realm, _, firstConflict) = try await unbasedRecoveryFixture()
        try await adapter.resolveRecordConflict(id: firstConflict.id,
            expectedGeneration: firstConflict.generation, choice: .keepLocal)
        let second = RetainedContractRow()
        second.id = "second-article"
        let remote = CKRecord(recordType: RetainedContractRow.className(),
            recordID: .init(recordName: RetainedContractRow.className() + "." + second.id,
                            zoneID: adapter.recordZoneID))
        let payload = record(adapter, title: "second incoming")
        for key in payload.allKeys() { remote[key] = payload[key] }
        try realm.write {
            realm.add(second)
            second.title = "second local"
            second.refreshChangeMetadata(explicitlyModified: true)
        }
        _ = try await deliver([remote], to: adapter)
        let secondConflict = try XCTUnwrap(try adapter.unresolvedRecordConflicts().first)
        XCTAssertNotEqual(firstConflict.id, secondConflict.id)
        let tracking = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        let scope = "record-conflict:" + secondConflict.id
        let quarantine = BigSyncInboundSemanticQuarantine(value: try XCTUnwrap(
            tracking.objects(BigSyncInboundSemanticQuarantine.self)
                .filter("semanticScopeIdentifier == %@", scope).first))
        let lineage = quarantine.lineageID
        let beforeConflict = BigSyncRecordConflict(value: try XCTUnwrap(realm.object(
            ofType: BigSyncRecordConflict.self, forPrimaryKey: secondConflict.id)))
        let beforePending = BigSyncPendingMutation(value: try XCTUnwrap(realm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: secondConflict.recordName)))
        // Record the real target state produced by resolving B. Restore the
        // preceding snapshot, then replay that committed state at the event
        // boundary. The only injected component is event ordering.
        try await adapter.resolveRecordConflict(id: secondConflict.id,
            expectedGeneration: secondConflict.generation, choice: .keepLocal)
        let resolved = BigSyncRecordConflict(value: try XCTUnwrap(realm.object(
            ofType: BigSyncRecordConflict.self, forPrimaryKey: secondConflict.id)))
        let accepted = BigSyncRecordBaseline(value: try XCTUnwrap(realm.object(
            ofType: BigSyncRecordBaseline.self, forPrimaryKey: secondConflict.recordName)))
        let pending = BigSyncPendingMutation(value: try XCTUnwrap(realm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: secondConflict.recordName)))
        let generation = pending.generation
        try realm.write {
            realm.delete(try XCTUnwrap(realm.object(ofType: BigSyncRecordBaseline.self,
                                                  forPrimaryKey: secondConflict.recordName)))
            realm.add(beforeConflict, update: .modified)
            realm.add(beforePending, update: .modified)
        }
        try tracking.write { tracking.add(quarantine, update: .modified) }
        let event = ResolutionDuringPruning(realm: realm, resolved: resolved,
                                           accepted: accepted, pending: pending)
        try await adapter.discardResolvedRecordConflictArchives(validateAuthority: { try event.validate() })
        XCTAssertTrue(event.didCommitResolution)
        XCTAssertNil(realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: firstConflict.id))
        XCTAssertNotNil(tracking.object(ofType: BigSyncInboundSemanticQuarantine.self, forPrimaryKey: lineage))
        XCTAssertNotNil(realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: secondConflict.id),
                        "The resolution is still the only durable authority for retiring its quarantine")
        XCTAssertEqual(realm.object(ofType: BigSyncPendingMutation.self,
            forPrimaryKey: secondConflict.recordName)?.generation, generation)
        try await adapter.discardResolvedRecordConflictArchives()
        XCTAssertNil(tracking.object(ofType: BigSyncInboundSemanticQuarantine.self, forPrimaryKey: lineage),
                     "An authorized retry must retire B before discarding its resolution evidence")
        XCTAssertNil(realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: secondConflict.id))
        XCTAssertEqual(second.title, "second local")
    }

}

// Real Realm notification reentry at the public archive-cleanup boundary.
// The signal write changes only fixture-owned local archive metadata; it does
// not fabricate a submitted/accepted record or mutate a pending journal.
private final class CleanupRefreshAuthority: @unchecked Sendable {
    enum Mode: Sendable { case live, revokeLease, cancelTask, cancelAdapterGeneration, replaceAccount }
    enum Failure: Error { case revoked, holdTrackingCleanup }
    let mode: Mode
    private let lock = NSLock()
    private var seeded = false
    private var observed = false
    private var armed = false

    init(_ mode: Mode) { self.mode = mode }
    func armOnce() -> Bool {
        lock.lock(); defer { lock.unlock() }
        guard !seeded else { return false }
        seeded = true; armed = true
        return true
    }
    func receiveChange() {
        lock.lock()
        let shouldObserve = armed && !observed
        if shouldObserve { observed = true }
        lock.unlock()
        if shouldObserve, mode == .cancelTask {
            withUnsafeCurrentTask { $0?.cancel() }
        }
    }
    var didObserve: Bool {
        lock.lock(); defer { lock.unlock() }
        return observed
    }
    func validate() throws {
        if mode == .revokeLease && didObserve { throw Failure.revoked }
    }
}

extension SyncRetainedRecordContractTests {
    @BigSyncBackgroundActor
    private struct CleanupRefreshFixture {
        let adapter: RealmSwiftAdapter
        let target: Realm
        let tracking: Realm
        let conflictID: String
        let lineageID: String
        let pageReceiptID: String
        let originalTitle: String
        let pendingGeneration: String?
    }

    @BigSyncBackgroundActor
    private func cleanupRefreshFixture() async throws -> CleanupRefreshFixture {
        let (adapter, target, object, conflict) = try await unbasedRecoveryFixture(commitPage: true)
        let tracking = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        let quarantine = try XCTUnwrap(tracking.objects(BigSyncInboundSemanticQuarantine.self).first)
        let lineage = quarantine.lineageID
        let pageReceiptID = quarantine.committedPageReceiptID
        XCTAssertFalse(pageReceiptID.isEmpty)
        XCTAssertEqual(tracking.object(ofType: BigSyncInboundPageReceipt.self,
            forPrimaryKey: pageReceiptID)?.isHead, false)
        do {
            try await adapter.resolveRecordConflict(
                id: conflict.id, expectedGeneration: conflict.generation,
                choice: .keepLocal, validateAuthority: {
                    // Preserve the actual committed target / unretired tracking
                    // prefix. This predicate is tied to state, not call count.
                    if !target.isInWriteTransaction,
                       target.object(ofType: BigSyncRecordConflict.self,
                                     forPrimaryKey: conflict.id)?.isResolved == true {
                        throw CleanupRefreshAuthority.Failure.holdTrackingCleanup
                    }
                }
            )
            XCTFail("Expected the tracking phase to remain pending")
        } catch CleanupRefreshAuthority.Failure.holdTrackingCleanup { }
        XCTAssertTrue(try XCTUnwrap(target.object(
            ofType: BigSyncRecordConflict.self, forPrimaryKey: conflict.id)).isResolved)
        XCTAssertNotNil(tracking.object(ofType: BigSyncInboundSemanticQuarantine.self,
                                       forPrimaryKey: lineage))
        return .init(adapter: adapter, target: target, tracking: tracking,
                     conflictID: conflict.id, lineageID: lineage, pageReceiptID: pageReceiptID,
                     originalTitle: object.title,
                     pendingGeneration: target.objects(BigSyncPendingMutation.self).first?.generation)
    }

    @BigSyncBackgroundActor
    private func exerciseCleanupRefresh(
        mode: CleanupRefreshAuthority.Mode, retry: Bool = false
    ) async throws {
        let fixture = try await cleanupRefreshFixture()
        let authority = CleanupRefreshAuthority(mode)
        let writerQueue = DispatchQueue(label: "test.cleanup-refresh." + UUID().uuidString)
        let configuration = fixture.target.configuration
        let conflictID = fixture.conflictID
        let priorAutorefresh = fixture.target.autorefresh
        fixture.target.autorefresh = false
        let observation = fixture.target.observe { notification, _ in
            if case .didChange = notification {
                let previouslyObserved = authority.didObserve
                authority.receiveChange()
                guard !previouslyObserved, authority.didObserve else { return }
                if mode == .cancelAdapterGeneration {
                    fixture.adapter.cancelSynchronization()
                    // Restore the Boolean immediately: rejection must depend
                    // on the captured generation, not merely cancelSync.
                    do { try fixture.adapter.prepareForFencedMigrationAfterCancellation() }
                    catch { XCTFail("Could not restore adapter cancellation flag: \(error)") }
                } else if mode == .replaceAccount {
                    fixture.adapter.activeAccountScopeIdentifier = "replacement-account"
                }
            }
        }
        defer {
            observation.invalidate()
            fixture.target.autorefresh = priorAutorefresh
        }
        let request = Task { @BigSyncBackgroundActor in
            try await fixture.adapter.discardResolvedRecordConflictArchives(validateAuthority: {
                try authority.validate()
                guard fixture.tracking.isInWriteTransaction, authority.armOnce() else { return }
                // The private cleanup has selected its initial candidates and
                // holds the *tracking* writer. A separate scheduler commits the
                // target metadata; the ensuing target refresh delivers the real
                // notification which revokes the caller or cancels this task.
                try writerQueue.sync {
                    let writer = try Realm(configuration: configuration, queue: writerQueue)
                    try writer.write {
                        let row = try XCTUnwrap(writer.object(
                            ofType: BigSyncRecordConflict.self, forPrimaryKey: conflictID))
                        row.createdAt = row.createdAt.addingTimeInterval(1)
                    }
                }
            })
        }
        addTeardownBlock { request.cancel(); _ = await request.result }
        let outcome = await request.result
        XCTAssertTrue(authority.didObserve, "Must exercise real target refresh notification delivery")
        if mode == .live {
            try outcome.get()
            XCTAssertNil(fixture.tracking.object(ofType: BigSyncInboundSemanticQuarantine.self,
                                                 forPrimaryKey: fixture.lineageID))
            XCTAssertNil(fixture.target.object(ofType: BigSyncRecordConflict.self,
                                               forPrimaryKey: fixture.conflictID))
        } else {
            switch outcome {
            case .success: XCTFail("Revoked cleanup must not publish success")
            case .failure(let error):
                if mode == .cancelTask { XCTAssertTrue(error is CancellationError) }
                else if mode == .revokeLease { XCTAssertTrue(error is CleanupRefreshAuthority.Failure) }
                else { XCTAssertTrue(error is CancellationError) }
            }
            XCTAssertEqual(request.isCancelled, mode == .cancelTask)
            XCTAssertNotNil(fixture.tracking.object(ofType: BigSyncInboundSemanticQuarantine.self,
                                                    forPrimaryKey: fixture.lineageID))
            XCTAssertNotNil(fixture.tracking.object(ofType: BigSyncInboundPageReceipt.self,
                forPrimaryKey: fixture.pageReceiptID), "Rejected cleanup must retain its exact committed page proof")
            XCTAssertTrue(try XCTUnwrap(fixture.target.object(
                ofType: BigSyncRecordConflict.self, forPrimaryKey: fixture.conflictID)).isResolved,
                "Reject cleanup, not the previously committed target decision")
            if retry {
                observation.invalidate()
                fixture.adapter.activeAccountScopeIdentifier = "account"
                try await fixture.adapter.unsetCancellation()
                try await fixture.adapter.discardResolvedRecordConflictArchives()
                XCTAssertNil(fixture.tracking.object(ofType: BigSyncInboundSemanticQuarantine.self,
                                                     forPrimaryKey: fixture.lineageID))
                XCTAssertNil(fixture.target.object(ofType: BigSyncRecordConflict.self,
                                                   forPrimaryKey: fixture.conflictID))
            }
        }
        if mode == .live || retry {
            XCTAssertNil(fixture.tracking.object(ofType: BigSyncInboundPageReceipt.self,
                forPrimaryKey: fixture.pageReceiptID))
        }
        XCTAssertNotNil(fixture.tracking.object(ofType: BigSyncInboundPageReceipt.self,
            forPrimaryKey: BigSyncInboundPageReceipt.canonicalID), "Current feed head remains protected")
        XCTAssertEqual(try value(fixture.target).title, fixture.originalTitle)
        XCTAssertEqual(fixture.target.objects(BigSyncPendingMutation.self).first?.generation,
                       fixture.pendingGeneration)
    }

    @BigSyncBackgroundActor
    func testRefreshRevocationCannotRetireResolvedQuarantineOrArchive() async throws {
        try await exerciseCleanupRefresh(mode: .revokeLease)
    }

    @BigSyncBackgroundActor
    func testRefreshTaskCancellationCannotRetireResolvedQuarantineOrArchive() async throws {
        try await exerciseCleanupRefresh(mode: .cancelTask)
    }

    @BigSyncBackgroundActor
    func testCurrentRefreshCleanupStillRetiresQuarantineAndArchive() async throws {
        try await exerciseCleanupRefresh(mode: .live)
    }

    @BigSyncBackgroundActor
    func testRefreshAdapterGenerationRevocationPreservesPageReceiptAndRetries() async throws {
        try await exerciseCleanupRefresh(mode: .cancelAdapterGeneration, retry: true)
    }

    @BigSyncBackgroundActor
    func testRefreshAccountContextRevocationPreservesPageReceiptAndRetries() async throws {
        try await exerciseCleanupRefresh(mode: .replaceAccount, retry: true)
    }

    @BigSyncBackgroundActor
    func testRefreshRejectedCleanupCanRetryWithoutChangingCommittedDecision() async throws {
        try await exerciseCleanupRefresh(mode: .revokeLease, retry: true)
    }
}

extension SyncRetainedRecordContractTests {
    @BigSyncBackgroundActor
    private func exportedConflictValues(_ adapter: RealmSwiftAdapter) throws -> [[String: Any]] {
        let bytes = try adapter.exportPreservedRecordConflicts()
        let archive = try XCTUnwrap(PropertyListSerialization.propertyList(
            from: bytes, format: nil) as? [String: Any])
        XCTAssertEqual(archive["format"] as? String, "BigSyncPreservedConflicts-v1")
        return try XCTUnwrap(archive["records"] as? [[String: Any]])
    }

    @BigSyncBackgroundActor
    func testConflictPreviewIgnoresAnotherOwnersProvisionalResolution() async throws {
        for commits in [false, true] {
            let (adapter, realm, object, original) = try await unbasedRecoveryFixture()
            let pending = realm.objects(BigSyncPendingMutation.self).first?.generation
            let archived = try XCTUnwrap(realm.object(
                ofType: BigSyncRecordConflict.self, forPrimaryKey: original.id))
            try realm.beginWrite()
            defer { if realm.isInWriteTransaction { realm.cancelWrite() } }
            // This local fixture transition models another owner's pending
            // archive update, not an acknowledged conflict-resolution command.
            archived.isResolved = true
            XCTAssertTrue(adapter.hasCurrentRecordConflict(id: original.id))
            let during = try adapter.unresolvedRecordConflicts()
            XCTAssertEqual(during.map(\.id), [original.id])
            XCTAssertEqual(during.first?.localTitle, original.localTitle)
            XCTAssertEqual(during.first?.incomingTitle, original.incomingTitle)
            XCTAssertEqual(during.first?.generation, original.generation)
            XCTAssertTrue(realm.isInWriteTransaction)
            if commits { try realm.commitWrite() } else { realm.cancelWrite() }
            let after = try adapter.unresolvedRecordConflicts()
            XCTAssertEqual(after.map(\.id), commits ? [] : [original.id])
            XCTAssertEqual(object.title, "mine")
            XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, pending)
        }
    }

    @BigSyncBackgroundActor
    func testConflictExportExcludesProvisionalPayloadAndRemoval() async throws {
        for removesRow in [false, true] {
            for commits in [false, true] {
                let (adapter, realm, object, original) = try await unbasedRecoveryFixture()
                let before = try XCTUnwrap(try exportedConflictValues(adapter).first)
                let pending = realm.objects(BigSyncPendingMutation.self).first?.generation
                let archived = try XCTUnwrap(realm.object(
                    ofType: BigSyncRecordConflict.self, forPrimaryKey: original.id))
                let provisional = Data("private provisional archive bytes".utf8)
                try realm.beginWrite()
                defer { if realm.isInWriteTransaction { realm.cancelWrite() } }
                if removesRow { realm.delete(archived) }
                else { archived.localPayload = provisional }
                let during = try exportedConflictValues(adapter)
                XCTAssertEqual(during.count, 1)
                XCTAssertEqual(NSDictionary(dictionary: try XCTUnwrap(during.first)),
                               NSDictionary(dictionary: before))
                XCTAssertTrue(realm.isInWriteTransaction, "Export must not settle the held owner")
                if commits { try realm.commitWrite() } else { realm.cancelWrite() }
                let after = try exportedConflictValues(adapter)
                if removesRow && commits {
                    XCTAssertTrue(after.isEmpty)
                } else {
                    XCTAssertEqual(after.first?["localPayload"] as? Data,
                                   commits ? provisional : before["localPayload"] as? Data)
                }
                XCTAssertEqual(object.title, "mine")
                XCTAssertEqual(realm.objects(BigSyncPendingMutation.self).first?.generation, pending)
            }
        }
    }
}


extension SyncRetainedRecordContractTests {
    private enum RetainedAcknowledgementRetryGuard { case wrongTag, wrongContext, newerGeneration }

    @BigSyncBackgroundActor
    func testRetainedCleanupIdentityCallbackPreservesSuccessorJournalAndPageEvidence() async throws {
        let (adapter, target) = try await fixture()
        _ = try await deliver([record(adapter)], to: adapter)
        let object = try value(target)
        try target.write {
            object.epoch = try BigSyncLifetimeID.next(after: object.epoch, nonce: nonce)
            object.isDeleted = true
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let name = RetainedContractRow.className() + ".article"
        let recordID = CKRecord.ID(recordName: name, zoneID: adapter.recordZoneID)
        let deletionResults = try await adapter.deleteRecords(with: [recordID])
        guard case .quarantined(let lineage) = try XCTUnwrap(deletionResults.first).disposition else {
            return XCTFail("A retained physical deletion must supply quarantine evidence")
        }
        let cursor = RecordZoneChangeCursor(serializedData: Data("identity-callback-deletion".utf8))
        try await adapter.commitInboundPage(.init(previousCursor: nil, nextCursor: cursor,
            liveResults: [], deletionResults: deletionResults))
        try await adapter.commitInboundPage(.init(previousCursor: cursor,
            nextCursor: .init(serializedData: Data("identity-callback-successor".utf8)),
            liveResults: [], deletionResults: []))
        let tracking = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        let receiptID = try XCTUnwrap(tracking.object(ofType: BigSyncInboundSemanticQuarantine.self,
            forPrimaryKey: lineage)).committedPageReceiptID
        let prepared = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
        let sentGeneration = try XCTUnwrap(prepared.first?.generation)
        let saved = try BigSyncRecordPayload.decode(BigSyncRecordPayload.encode(XCTUnwrap(prepared.first).record))
        guard saved.responds(to: NSSelectorFromString("setRecordChangeTag:")) else {
            return XCTFail("CloudKit SDK cannot construct tagged system-field fixture")
        }
        _ = saved.perform(NSSelectorFromString("setRecordChangeTag:"), with: "identity-callback-accepted" as NSString)
        var armed = false
        var successorGeneration: String?
        adapter._testAfterAcceptedRetainedDeletionTrackingAdmission = { armed = true }
        adapter._testAfterComparisonReceiptIdentityValidation = {
            guard armed else { return }
            armed = false
            // The registry's identity provider is an equivalent synchronous
            // callout. It changes local intent without replacing this owner or
            // the comparison revision already accepted by the target phase.
            try target.write {
                object.title = "successor committed during identity validation"
                object.refreshChangeMetadata(explicitlyModified: true)
            }
            successorGeneration = target.object(ofType: BigSyncPendingMutation.self,
                forPrimaryKey: name)?.generation
        }
        defer {
            adapter._testAfterAcceptedRetainedDeletionTrackingAdmission = nil
            adapter._testAfterComparisonReceiptIdentityValidation = nil
        }
        do {
            try await adapter.didUpload(savedRecords: [saved], matchingPreparedUploads: prepared)
            XCTFail("A stale target cut retired evidence belonging to a successor")
        } catch let error as RealmSwiftAdapter.RetainedDeletionQuarantineNeedsFreshPreparation {
            XCTAssertEqual(error.recordNames, [name])
        }
        let successor = try XCTUnwrap(successorGeneration)
        XCTAssertNotEqual(successor, sentGeneration)
        XCTAssertEqual(target.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)?.generation, successor)
        XCTAssertEqual(tracking.object(ofType: SyncedEntity.self, forPrimaryKey: name)?.pendingGeneration, sentGeneration,
            "Rejected quarantine cleanup rolls back its tracking acknowledgement")
        XCTAssertNotNil(tracking.object(ofType: BigSyncInboundSemanticQuarantine.self, forPrimaryKey: lineage))
        XCTAssertNotNil(tracking.object(ofType: BigSyncInboundPageReceipt.self, forPrimaryKey: receiptID))
        adapter._testAfterAcceptedRetainedDeletionTrackingAdmission = nil
        adapter._testAfterComparisonReceiptIdentityValidation = nil
        try await adapter.didFinishImport()
        XCTAssertEqual(tracking.object(ofType: SyncedEntity.self, forPrimaryKey: name)?.pendingGeneration, successor)
        XCTAssertEqual(object.title, "successor committed during identity validation")
        let current = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
        XCTAssertEqual(current.first?.generation, successor)
        let fresh = try BigSyncRecordPayload.decode(BigSyncRecordPayload.encode(XCTUnwrap(current.first).record))
        _ = fresh.perform(NSSelectorFromString("setRecordChangeTag:"), with: "identity-callback-successor-accepted" as NSString)
        try await adapter.didUpload(savedRecords: [fresh], matchingPreparedUploads: current)
        XCTAssertTrue(target.objects(BigSyncPendingMutation.self).isEmpty)
        XCTAssertNil(tracking.object(ofType: BigSyncInboundSemanticQuarantine.self, forPrimaryKey: lineage))
        XCTAssertNil(tracking.object(ofType: BigSyncInboundPageReceipt.self, forPrimaryKey: receiptID))
        XCTAssertNotNil(tracking.object(ofType: BigSyncInboundPageReceipt.self,
            forPrimaryKey: BigSyncInboundPageReceipt.canonicalID))
        XCTAssertEqual(object.title, "successor committed during identity validation")
        try await requireQuiet(adapter)
    }

    @BigSyncBackgroundActor
    private func exerciseRetainedAcknowledgementRefresh(
        mode: CleanupRefreshAuthority.Mode,
        retryGuard: RetainedAcknowledgementRetryGuard? = nil
    ) async throws {
        let (adapter, target) = try await fixture()
        _ = try await deliver([record(adapter)], to: adapter)
        let object = try value(target)
        try target.write {
            object.epoch = try BigSyncLifetimeID.next(after: object.epoch, nonce: nonce)
            object.isDeleted = true
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let initialPrepared = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
        let recordForDeletion = try XCTUnwrap(initialPrepared.first?.record)
        let results = try await adapter.deleteRecords(with: [recordForDeletion.recordID])
        guard case .quarantined(let lineage) = try XCTUnwrap(results.first).disposition else {
            return XCTFail("A real retained physical deletion must create quarantine evidence")
        }
        let cursor = RecordZoneChangeCursor(serializedData: Data("retained-deletion-page".utf8))
        try await adapter.commitInboundPage(.init(previousCursor: nil, nextCursor: cursor,
            liveResults: [], deletionResults: results))
        try await adapter.commitInboundPage(.init(previousCursor: cursor,
            nextCursor: .init(serializedData: Data("retained-successor-page".utf8)),
            liveResults: [], deletionResults: []))
        // Bind the exact already-committed page before supplying its restoring
        // response. A received old tag alone cannot order later deletions.
        // Server-response bytes must outlive the prepared upload files retired
        // by an intervening didFinishImport in the newer-generation retry.
        func acceptedResponse(_ record: CKRecord, tag: String) throws -> CKRecord {
            let copy = try BigSyncRecordPayload.decode(BigSyncRecordPayload.encode(record))
            guard copy.responds(to: NSSelectorFromString("setRecordChangeTag:")) else {
                throw CocoaError(.coderValueNotFound)
            }
            _ = copy.perform(NSSelectorFromString("setRecordChangeTag:"), with: tag as NSString)
            let result = try BigSyncRecordPayload.decode(BigSyncRecordPayload.encode(copy))
            XCTAssertEqual(result.recordChangeTag, tag)
            return result
        }
        let prepared = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
        let saved = try acceptedResponse(XCTUnwrap(prepared.first).record, tag: "accepted-after-deletion")
        let tracking = try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        let originalGeneration = try XCTUnwrap(target.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: saved.recordID.recordName)?.generation)
        let originalTrackingState = try XCTUnwrap(tracking.object(
            ofType: SyncedEntity.self, forPrimaryKey: saved.recordID.recordName)).entityState
        let receiptID = try XCTUnwrap(tracking.object(ofType: BigSyncInboundSemanticQuarantine.self,
            forPrimaryKey: lineage)).committedPageReceiptID
        XCTAssertFalse(receiptID.isEmpty)
        XCTAssertEqual(tracking.object(ofType: BigSyncInboundPageReceipt.self,
            forPrimaryKey: receiptID)?.isHead, false)
        var expectedTitle = object.title
        let epoch = object.epoch
        let authority = CleanupRefreshAuthority(mode)
        let writerQueue = DispatchQueue(label: "test.retained-ack-refresh." + UUID().uuidString)
        let configuration = target.configuration
        let priorAutorefresh = target.autorefresh
        target.autorefresh = false
        let observation = target.observe { notification, _ in
            guard case .didChange = notification, !authority.didObserve else { return }
            authority.receiveChange()
            guard authority.didObserve else { return }
            if mode == .cancelAdapterGeneration {
                adapter.cancelSynchronization()
                do { try adapter.prepareForFencedMigrationAfterCancellation() }
                catch { XCTFail("Could not restore cancellation flag: \(error)") }
            } else if mode == .replaceAccount {
                adapter.activeAccountScopeIdentifier = "replacement-account"
            }
        }
        adapter._testAfterAcceptedRetainedDeletionTrackingAdmission = {
            XCTAssertTrue(tracking.isInWriteTransaction)
            XCTAssertEqual(target.object(ofType: BigSyncPendingMutation.self,
                forPrimaryKey: saved.recordID.recordName)?.generation, originalGeneration)
            XCTAssertEqual(tracking.object(ofType: SyncedEntity.self,
                forPrimaryKey: saved.recordID.recordName)?.entityState, .synced)
            guard authority.armOnce() else { return }
            // Tracking acknowledgement is provisional in this transaction.
            // The target journal remains intact until acknowledgement and
            // quarantine retirement commit together. Deliver real refresh
            // notification revocation before that tracking commit.
            try writerQueue.sync {
                let writer = try Realm(configuration: configuration, queue: writerQueue)
                try writer.write {
                    let row = try XCTUnwrap(writer.object(ofType: RetainedContractRow.self,
                        forPrimaryKey: "article"))
                    row.modifiedAt = row.modifiedAt.addingTimeInterval(1)
                }
            }
        }
        defer {
            adapter._testAfterAcceptedRetainedDeletionTrackingAdmission = nil
            observation.invalidate()
            target.autorefresh = priorAutorefresh
        }
        let request = Task { @BigSyncBackgroundActor in
            try await adapter.didUpload(savedRecords: [saved], matchingPreparedUploads: prepared)
        }
        addTeardownBlock { request.cancel(); _ = await request.result }
        let outcome = await request.result
        switch outcome {
        case .success:
            XCTAssertEqual(mode, .live, "Revoked accepted-deletion cleanup must reject")
        case .failure(let error):
            XCTAssertNotEqual(mode, .live)
            XCTAssertTrue(error is CancellationError)
        }
        XCTAssertEqual(request.isCancelled, mode == .cancelTask)
        XCTAssertTrue(authority.didObserve, "Must deliver a real refresh before tracking settlement")
        if mode == .live {
            XCTAssertEqual(tracking.object(ofType: SyncedEntity.self,
                forPrimaryKey: saved.recordID.recordName)?.entityState, .synced)
            XCTAssertNil(tracking.object(ofType: SyncedEntity.self,
                forPrimaryKey: saved.recordID.recordName)?.pendingGeneration)
            XCTAssertTrue(target.objects(BigSyncPendingMutation.self).isEmpty)
        } else {
            XCTAssertEqual(tracking.object(ofType: SyncedEntity.self,
                forPrimaryKey: saved.recordID.recordName)?.entityState, originalTrackingState)
            XCTAssertEqual(tracking.object(ofType: SyncedEntity.self,
                forPrimaryKey: saved.recordID.recordName)?.pendingGeneration, originalGeneration)
            XCTAssertEqual(target.object(ofType: BigSyncPendingMutation.self,
                forPrimaryKey: saved.recordID.recordName)?.generation, originalGeneration)
        }
        if mode != .live {
            XCTAssertNotNil(tracking.object(ofType: BigSyncInboundSemanticQuarantine.self,
                forPrimaryKey: lineage))
            XCTAssertNotNil(tracking.object(ofType: BigSyncInboundPageReceipt.self,
                forPrimaryKey: receiptID))
            observation.invalidate()
            adapter._testAfterAcceptedRetainedDeletionTrackingAdmission = nil
            adapter.activeAccountScopeIdentifier = "account"
            try await adapter.unsetCancellation()
            // These variants exercise revoked preparation under different
            // reply/local inputs. Current-owner guards are covered separately
            // by the W1 preparation tests; cancellation is the authority here.
            if let retryGuard {
                switch retryGuard {
                case .wrongTag:
                    let mismatched = try BigSyncRecordPayload.decode(BigSyncRecordPayload.encode(saved))
                    guard mismatched.responds(to: NSSelectorFromString("setRecordChangeTag:")) else {
                        return XCTFail("CloudKit SDK cannot construct tagged system-field fixture")
                    }
                    _ = mismatched.perform(NSSelectorFromString("setRecordChangeTag:"),
                        with: "different-accepted-tag" as NSString)
                    let wrongTag = try BigSyncRecordPayload.decode(BigSyncRecordPayload.encode(mismatched))
                    XCTAssertEqual(wrongTag.recordChangeTag, "different-accepted-tag")
                    do {
                        try await adapter.didUpload(savedRecords: [wrongTag], matchingPreparedUploads: prepared)
                        XCTFail("A revoked prepared cleanup must not be revived")
                    } catch { XCTAssertTrue(error is CancellationError) }
                case .wrongContext:
                    adapter.activeAccountScopeIdentifier = "replacement-account"
                    do {
                        try await adapter.didUpload(savedRecords: [saved], matchingPreparedUploads: prepared)
                        XCTFail("A revoked prepared cleanup must not be revived")
                    } catch { XCTAssertTrue(error is CancellationError) }
                    adapter.activeAccountScopeIdentifier = "account"
                case .newerGeneration:
                    try target.write {
                        object.title = "newer retained intent"
                        object.refreshChangeMetadata(explicitlyModified: true)
                    }
                    try await adapter.didFinishImport()
                    let generation = try XCTUnwrap(target.objects(BigSyncPendingMutation.self).first?.generation)
                    do {
                        try await adapter.didUpload(savedRecords: [saved], matchingPreparedUploads: prepared)
                        XCTFail("A revoked prepared cleanup must not be revived")
                    } catch { XCTAssertTrue(error is CancellationError) }
                    XCTAssertEqual(target.objects(BigSyncPendingMutation.self).first?.generation, generation)
                    XCTAssertEqual(tracking.object(ofType: SyncedEntity.self,
                        forPrimaryKey: saved.recordID.recordName)?.pendingGeneration, generation)
                    expectedTitle = object.title
                }
                XCTAssertNotNil(tracking.object(ofType: BigSyncInboundSemanticQuarantine.self,
                    forPrimaryKey: lineage), "An ineligible retry must preserve quarantine evidence")
                XCTAssertNotNil(tracking.object(ofType: BigSyncInboundPageReceipt.self,
                    forPrimaryKey: receiptID))
            }
            // A replaced/cancelled attempt does not renew an old prepared
            // cleanup. Retained journal input permits a fresh preparation and
            // a new simulated server-restoring response in the healthy attempt.
            let current = try await adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
            XCTAssertFalse(current.isEmpty)
            let freshResponses = try current.map {
                try acceptedResponse($0.record, tag: "accepted-current-retry")
            }
            try await adapter.didUpload(savedRecords: freshResponses, matchingPreparedUploads: current)
        }
        XCTAssertNil(tracking.object(ofType: BigSyncInboundSemanticQuarantine.self,
            forPrimaryKey: lineage))
        XCTAssertNil(tracking.object(ofType: BigSyncInboundPageReceipt.self,
            forPrimaryKey: receiptID))
        XCTAssertNotNil(tracking.object(ofType: BigSyncInboundPageReceipt.self,
            forPrimaryKey: BigSyncInboundPageReceipt.canonicalID))
        XCTAssertTrue(try value(target).isDeleted)
        XCTAssertEqual(try value(target).epoch, epoch)
        XCTAssertEqual(try value(target).title, expectedTitle)
        try await requireQuiet(adapter)
    }

    @BigSyncBackgroundActor
    func testAcceptedRetainedDeletionRefreshGenerationRevocationPreservesReceiptsAndRetries() async throws {
        try await exerciseRetainedAcknowledgementRefresh(mode: .cancelAdapterGeneration)
    }

    @BigSyncBackgroundActor
    func testAcceptedRetainedDeletionRefreshTaskCancellationPreservesReceiptsAndRetries() async throws {
        try await exerciseRetainedAcknowledgementRefresh(mode: .cancelTask)
    }

    @BigSyncBackgroundActor
    func testAcceptedRetainedDeletionRefreshAccountRevocationPreservesReceiptsAndRetries() async throws {
        try await exerciseRetainedAcknowledgementRefresh(mode: .replaceAccount)
    }

    @BigSyncBackgroundActor
    func testAcceptedRetainedDeletionRetryRejectsWrongChangeTag() async throws {
        try await exerciseRetainedAcknowledgementRefresh(mode: .cancelAdapterGeneration, retryGuard: .wrongTag)
    }

    @BigSyncBackgroundActor
    func testAcceptedRetainedDeletionRetryRejectsWrongContext() async throws {
        try await exerciseRetainedAcknowledgementRefresh(mode: .cancelAdapterGeneration, retryGuard: .wrongContext)
    }

    @BigSyncBackgroundActor
    func testAcceptedRetainedDeletionRetryPreservesNewerPendingGeneration() async throws {
        try await exerciseRetainedAcknowledgementRefresh(mode: .cancelAdapterGeneration, retryGuard: .newerGeneration)
    }

    @BigSyncBackgroundActor
    func testCurrentAcceptedRetainedDeletionRefreshRetiresOnlyHistoricalReceipt() async throws {
        try await exerciseRetainedAcknowledgementRefresh(mode: .live)
    }
}

extension SyncRetainedRecordContractTests {
    @BigSyncBackgroundActor
    private func exerciseConcurrentLegacyLifetimeBundles(
        winningEpoch: String, losingEpoch: String
    ) async throws {
        let (leftAdapter, leftRealm) = try await fixture()
        let (rightAdapter, rightRealm) = try await fixture()
        // Both real adapters establish the same comparison ancestor before
        // either authors its independent legacy lifetime transition.
        _ = try await deliver([record(leftAdapter, epoch: "shared-base", count: 7)], to: leftAdapter)
        _ = try await deliver([record(rightAdapter, epoch: "shared-base", count: 7)], to: rightAdapter)
        let left = try value(leftRealm), right = try value(rightRealm)
        let timestamp = Date(timeIntervalSinceReferenceDate: 50)
        try leftRealm.write {
            left.epoch = winningEpoch
            left.count = 0
            left.isDeleted = true
            left.refreshChangeMetadata(explicitlyModified: true, at: timestamp)
        }
        try rightRealm.write {
            right.epoch = losingEpoch
            right.count = 9
            right.isDeleted = false
            right.refreshChangeMetadata(explicitlyModified: true, at: timestamp)
        }
        try await leftAdapter.didFinishImport()
        try await rightAdapter.didFinishImport()
        let leftPrepared = try await leftAdapter.prepareUploadBatch(limit: 10)
        let rightPrepared = try await rightAdapter.prepareUploadBatch(limit: 10)
        XCTAssertEqual(leftPrepared.records.count, 1)
        XCTAssertEqual(rightPrepared.records.count, 1)
        func retained(_ record: CKRecord) throws -> CKRecord {
            let bytes = try NSKeyedArchiver.archivedData(withRootObject: record,
                                                       requiringSecureCoding: true)
            let copy = try XCTUnwrap(NSKeyedUnarchiver.unarchivedObject(ofClass: CKRecord.self,
                                                                      from: bytes))
            for key in copy.allKeys() {
                if let asset = copy[key] as? CKAsset {
                    copy[key] = try Data(contentsOf: XCTUnwrap(asset.fileURL)) as NSData
                }
            }
            return copy
        }
        // Preserve exact adapter payloads before the subsequent imports retire
        // their operation-owned asset files. No tags or evidence rows are made.
        let leftIncoming = try retained(XCTUnwrap(leftPrepared.records.first))
        let rightIncoming = try retained(XCTUnwrap(rightPrepared.records.first))
        _ = try await deliver([rightIncoming], to: leftAdapter)
        _ = try await deliver([leftIncoming], to: rightAdapter)
        for object in [left, right] {
            XCTAssertEqual(Data(object.epoch.utf8), Data(winningEpoch.utf8),
                           "Both replicas must select the same literal legacy lifetime")
            XCTAssertTrue(object.isDeleted)
            XCTAssertEqual(object.count, 0, "Deletion and its read-count bundle cannot split across lifetimes")
        }
        let leftCurrent = try await leftAdapter.prepareUploadBatch(limit: 10)
        let rightCurrent = try await rightAdapter.prepareUploadBatch(limit: 10)
        XCTAssertEqual(leftCurrent.records.count, 1,
                       "The winning local bundle must still be retransmitted over the accepted losing base")
        XCTAssertLessThanOrEqual(rightCurrent.records.count, 1)
        for batch in [leftCurrent, rightCurrent] {
            for record in batch.records {
                XCTAssertEqual(Data(try XCTUnwrap(record["epoch"] as? String).utf8), Data(winningEpoch.utf8))
                XCTAssertEqual((record["isDeleted"] as? NSNumber)?.boolValue, true)
            }
        }
        try await leftAdapter.acknowledgeUploadedRecords(leftCurrent.records, from: leftCurrent)
        try await rightAdapter.acknowledgeUploadedRecords(rightCurrent.records, from: rightCurrent)
        try await leftAdapter.cleanUp()
        try await rightAdapter.cleanUp()
        try await requireQuiet(leftAdapter)
        try await requireQuiet(rightAdapter)
        XCTAssertTrue(try value(leftRealm).isDeleted)
        XCTAssertTrue(try value(rightRealm).isDeleted)
    }

    @BigSyncBackgroundActor
    func testConcurrentCanonicallyEquivalentLegacyLifetimesConvergeOnOneByteExactDeletionBundle()
    async throws {
        let winning = "legacy-\u{00E9}"
        let losing = "legacy-e\u{0301}"
        XCTAssertEqual(winning, losing)
        XCTAssertNotEqual(Data(winning.utf8), Data(losing.utf8))
        try BigSyncLifetimeID.validate(winning)
        try BigSyncLifetimeID.validate(losing)
        try await exerciseConcurrentLegacyLifetimeBundles(winningEpoch: winning, losingEpoch: losing)
    }

    @BigSyncBackgroundActor
    func testConcurrentASCIILegacyLifetimesKeepExistingDeterministicArbitration() async throws {
        try await exerciseConcurrentLegacyLifetimeBundles(winningEpoch: "legacy-z", losingEpoch: "legacy-a")
    }
}

#if DEBUG
extension SyncRetainedRecordContractTests {
    @BigSyncBackgroundActor
    private func journalDrainFixture(
        label: String,
        priorities: [String]
    ) async throws -> (RealmSwiftAdapter, Realm) {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("journal-drain-" + label + "-" + UUID().uuidString)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        realmFixtureOwner.ownDirectory(directory)
        var target = Realm.Configuration()
        target.fileURL = directory.appendingPathComponent("target.realm")
        target.objectTypes = [RetainedContractRow.self, ContractRecoveryNote.self,
                              UnadoptedContractRow.self,
                              BigSyncPendingMutation.self]
        BigSyncMutationPolicy.enableRecordRebasing(in: &target)
        BigSyncMutationPolicy(excludedClassNames: []).install(
            configurations: [target],
            mutationJournalIdentityProvider: {
                BigSyncMutationJournalIdentity(
                    installationIdentifier: "journal-drain-" + label,
                    replicaBindingGenerationIdentifier: "journal-drain-binding"
                )
            }
        )
        var tracking = RealmSwiftAdapter.defaultPersistenceConfiguration()
        tracking.fileURL = directory.appendingPathComponent("tracking.realm")
        return try await openJournalDrainAdapter(target: target, tracking: tracking,
            zone: .init(zoneName: "journal-drain-" + label), priorities: priorities)
    }

    @BigSyncBackgroundActor
    private func openJournalDrainAdapter(target: Realm.Configuration, tracking: Realm.Configuration,
                                         zone: CKRecordZone.ID, priorities: [String]) async throws -> (RealmSwiftAdapter, Realm) {
        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: tracking,
            targetRealmConfigurations: [target],
            excludedClassNames: [],
            priorityEntityTypeNames: priorities,
            recordZoneID: zone,
            logger: Logger(label: "JournalDrainTests"),
            startSetupTask: false
        )
        realmFixtureOwner.own(adapter)
        adapter.mergePolicy = .custom
        try await adapter.ensureSetup()
        try await adapter.activateReplicaBinding(
            accountScopeIdentifier: "journal-drain-account",
            replicaBindingGenerationIdentifier: "journal-drain-binding"
        )
        try await adapter.activateTransportNamespace(
            containerIdentifier: "iCloud.test.journal-drain", databaseScope: .private
        )
        return (adapter, try XCTUnwrap(adapter.realmProvider?.targetReaderRealms?.first))
    }

    @BigSyncBackgroundActor
    private func reopenJournalDrainAdapter(
        from original: RealmSwiftAdapter,
        priorities: [String]
    ) async throws -> (RealmSwiftAdapter, Realm) {
        let target = try XCTUnwrap(original.targetRealmConfigurations.first)
        original.invalidateTokens()
        original.realmProvider?.targetReaderRealms?.first?.invalidate()
        original.realmProvider?.persistenceRealm?.invalidate()
        original.realmProvider = nil
        let evicted = await Task { @RealmBackgroundActor in
            await RealmBackgroundActor.shared.removeCachedRealm(for: target)
        }.value
        XCTAssertTrue(evicted)
        return try await openJournalDrainAdapter(target: target, tracking: original.persistenceRealmConfiguration,
            zone: original.recordZoneID, priorities: priorities)
    }

    @BigSyncBackgroundActor
    private func journalDrainSynchronizer(
        _ adapter: RealmSwiftAdapter,
        transport: JournalDrainTransport
    ) -> CloudKitSynchronizer {
        let identity = ConflictDecisionAuthorityTransport()
        let synchronizer = CloudKitSynchronizer(
            identifier: UUID().uuidString,
            containerIdentifier: "iCloud.test.journal-drain",
            database: identity,
            recordZoneID: adapter.recordZoneID,
            keyValueStore: ConflictDecisionAuthorityStore(),
            accountIdentifierProvider: { "journal-drain-account" },
            accountStatusProvider: { .available },
            changeFeed: identity,
            subscriptionStore: identity,
            zoneStore: transport,
            recordStore: transport,
            backupDetectionBaseURL: adapter.persistenceRealmConfiguration.fileURL?.deletingLastPathComponent(),
            logger: Logger(label: "JournalDrainSync")
        )
        synchronizer.addModelAdapter(adapter)
        addTeardownBlock { @BigSyncBackgroundActor in
            await synchronizer.cancelSynchronizationAndWait()
        }
        return synchronizer
    }

    private func journalDrainProgressRecord(
        zoneID: CKRecordZone.ID,
        id: String,
        text: String
    ) -> CKRecord {
        let record = CKRecord(
            recordType: UnadoptedContractRow.className(),
            recordID: .init(recordName: UnadoptedContractRow.className() + "." + id, zoneID: zoneID)
        )
        record["id"] = id as CKRecordValue
        record["text"] = text as CKRecordValue
        record["createdAt"] = Date(timeIntervalSinceReferenceDate: 1) as CKRecordValue
        record["modifiedAt"] = Date(timeIntervalSinceReferenceDate: 1) as CKRecordValue
        record["explicitlyModifiedAt"] = Date(timeIntervalSinceReferenceDate: 1) as CKRecordValue
        record["isDeleted"] = false as CKRecordValue
        return record
    }

    @BigSyncBackgroundActor
    private func seedProgressDeletion(
        _ adapter: RealmSwiftAdapter,
        realm: Realm,
        transport: JournalDrainTransport
    ) async throws -> (String, String) {
        let deletedRecord = journalDrainProgressRecord(
            zoneID: adapter.recordZoneID, id: "will-delete", text: "server value"
        )
        try await transport.seed(deletedRecord)
        _ = try await deliver([deletedRecord], to: adapter)
        let progressID = "independent-progress"
        var progressGeneration = ""
        var deletionGeneration = ""
        try realm.write {
            let progress = UnadoptedContractRow()
            progress.id = progressID
            progress.text = "unsent progress"
            realm.add(progress)
            progress.refreshChangeMetadata(explicitlyModified: true)
            let deleted = try XCTUnwrap(realm.object(
                ofType: UnadoptedContractRow.self, forPrimaryKey: "will-delete"))
            deleted.isDeleted = true
            deleted.refreshChangeMetadata(explicitlyModified: true)
            progressGeneration = try XCTUnwrap(realm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: UnadoptedContractRow.className() + "." + progressID)?.generation)
            deletionGeneration = try XCTUnwrap(realm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: deletedRecord.recordID.recordName)?.generation)
        }
        try await adapter.didFinishImport()
        return (progressGeneration, deletionGeneration)
    }

    @BigSyncBackgroundActor
    func testRejectedSavePreservesLaterDeletionBackoff() async throws {
        let limited = CKError(.requestRateLimited, userInfo: [CKErrorRetryAfterKey: 72])
        try await verifyDeletionBackoff(limited)
        try await verifyDeletionBackoff(NSError(domain: "BigSyncKit.CloudKitOperationRevalidation",
            code: 1, userInfo: [NSUnderlyingErrorKey: CKError(.accountTemporarilyUnavailable),
                                NSMultipleUnderlyingErrorsKey: [limited]]))
    }

    @BigSyncBackgroundActor
    private func verifyDeletionBackoff(_ error: Error) async throws {
        let (adapter, realm) = try await journalDrainFixture(
            label: "blocked-deletion", priorities: [RetainedContractRow.className()])
        let row = RetainedContractRow()
        try realm.write {
            realm.add(row)
            row.refreshChangeMetadata(explicitlyModified: true)
        }
        let name = RetainedContractRow.className() + "." + row.id
        let transport = JournalDrainTransport(rejecting: [name])
        let (_, deletion) = try await seedProgressDeletion(adapter, realm: realm, transport: transport)
        await transport.failDeletes(error)
        do {
            try await journalDrainSynchronizer(adapter, transport: transport).synchronizeAdapter(adapter)
            XCTFail("The failed delete must stop this pass")
        } catch let error as CKError {
            let constraints = CloudKitRetryConstraints(error)
            XCTAssertTrue(constraints.codes.contains(.quotaExceeded))
            XCTAssertTrue(constraints.codes.contains(.requestRateLimited))
            XCTAssertEqual(constraints.serverMinimum, 72)
        }
        realm.refresh()
        XCTAssertNotNil(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name))
        XCTAssertEqual(realm.object(ofType: BigSyncPendingMutation.self,
            forPrimaryKey: UnadoptedContractRow.className() + ".will-delete")?.generation, deletion)
        let history = await transport.history()
        XCTAssertEqual(history.count, 2)
    }

    @BigSyncBackgroundActor
    func testRejectedSaveLeavesConstrainedZoneUnavailableUnwrapped() async throws {
        let (adapter, realm) = try await journalDrainFixture(
            label: "constrained-zone-unavailable", priorities: [RetainedContractRow.className()]
        )
        let row = RetainedContractRow()
        try realm.write {
            realm.add(row)
            row.refreshChangeMetadata(explicitlyModified: true)
        }
        let name = RetainedContractRow.className() + "." + row.id
        let transport = JournalDrainTransport(rejecting: [name])
        _ = try await seedProgressDeletion(adapter, realm: realm, transport: transport)
        let limited = CKError(.requestRateLimited, userInfo: [CKErrorRetryAfterKey: 72])
        let zoneLoss = ChangeFeedMigrationError.constrainedZoneUnavailable(
            adapter.recordZoneID, .encryptedDataReset, limited
        )
        await transport.failDeletes(zoneLoss)
        let synchronizer = journalDrainSynchronizer(adapter, transport: transport)
        do {
            try await synchronizer.synchronizeAdapter(adapter)
            XCTFail("Constrained zone loss must stop this pass")
        } catch let error as ChangeFeedMigrationError {
            XCTAssertEqual(error.deletionKind, .encryptedDataReset)
            XCTAssertEqual(synchronizer.syncHealthCategory(for: error), .terminalZoneUnavailable)
            let constraints = CloudKitRetryConstraints(error)
            XCTAssertTrue(constraints.codes.contains(.requestRateLimited))
            XCTAssertEqual(constraints.serverMinimum, 72)
        }
    }

    @BigSyncBackgroundActor
    func testQuotaRejectedPriorityKeepsLaterWorkDurableAndStillSendsPhysicalDeletion() async throws {
        // Keep the deletion outside the priority list. The rejected save
        // must not shadow it during unrestricted deletion selection.
        let priorities = [RetainedContractRow.className(), ContractRecoveryNote.className()]
        let (adapter, realm) = try await journalDrainFixture(
            label: "quota", priorities: priorities
        )
        let accepted = RetainedContractRow()
        accepted.id = "accepted"
        let rejected = RetainedContractRow()
        rejected.id = "quota-rejected"
        let laterPriority = ContractRecoveryNote()
        laterPriority.id = UUID(uuidString: "C0000000-0000-0000-0000-000000000001")!
        laterPriority.text = "later priority"
        try realm.write {
            for row in [accepted, rejected] {
                realm.add(row)
                row.refreshChangeMetadata(explicitlyModified: true)
            }
            realm.add(laterPriority)
            laterPriority.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let acceptedName = RetainedContractRow.className() + ".accepted"
        let rejectedName = RetainedContractRow.className() + ".quota-rejected"
        XCTAssertNotNil(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: acceptedName))
        let rejectedGeneration = try XCTUnwrap(realm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: rejectedName)?.generation)
        let laterPriorityName = ContractRecoveryNote.className() + "." + laterPriority.id.uuidString
        let laterPriorityGeneration = try XCTUnwrap(realm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: laterPriorityName)?.generation)
        let transport = JournalDrainTransport(rejecting: [rejectedName])
        let (progressGeneration, deletionGeneration) = try await seedProgressDeletion(
            adapter, realm: realm, transport: transport
        )

        do {
            try await journalDrainSynchronizer(adapter, transport: transport).synchronizeAdapter(adapter)
            XCTFail("A rejected priority save must still report failure")
        } catch let error as CKError {
            let failures = try XCTUnwrap(error.userInfo[CKPartialErrorsByItemIDKey]
                as? [CKRecord.ID: NSError])
            XCTAssertEqual(failures[.init(recordName: rejectedName, zoneID: adapter.recordZoneID)]?.code,
                           CKError.quotaExceeded.rawValue)
        }

        realm.refresh()
        XCTAssertNil(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: acceptedName),
            "The successful sibling's exact generation should be acknowledged")
        XCTAssertEqual(realm.object(ofType: BigSyncPendingMutation.self,
            forPrimaryKey: rejectedName)?.generation, rejectedGeneration)
        XCTAssertEqual(realm.object(ofType: BigSyncPendingMutation.self,
            forPrimaryKey: laterPriorityName)?.generation, laterPriorityGeneration)
        XCTAssertEqual(realm.object(ofType: BigSyncPendingMutation.self,
            forPrimaryKey: UnadoptedContractRow.className() + ".independent-progress")?.generation,
            progressGeneration)
        XCTAssertNil(realm.object(ofType: BigSyncPendingMutation.self,
            forPrimaryKey: UnadoptedContractRow.className() + ".will-delete"),
            "A physical deletion can settle while quota-blocked saves remain pending")
        let firstHistory = await transport.history()
        guard firstHistory.count == 2 else {
            XCTFail("Expected a failed priority save followed by the physical deletion")
            return
        }
        XCTAssertEqual(Set(firstHistory[0].savedNames), [acceptedName, rejectedName])
        XCTAssertTrue(firstHistory[0].deletedNames.isEmpty)
        XCTAssertEqual(firstHistory[1].deletedNames, [UnadoptedContractRow.className() + ".will-delete"])
        XCTAssertTrue(firstHistory[1].savedNames.isEmpty)
        XCTAssertFalse(deletionGeneration.isEmpty)

        let (reopened, reopenedRealm) = try await reopenJournalDrainAdapter(
            from: adapter, priorities: priorities
        )
        reopenedRealm.refresh()
        XCTAssertEqual(reopenedRealm.object(ofType: BigSyncPendingMutation.self,
            forPrimaryKey: rejectedName)?.generation, rejectedGeneration)
        XCTAssertEqual(reopenedRealm.object(ofType: BigSyncPendingMutation.self,
            forPrimaryKey: laterPriorityName)?.generation, laterPriorityGeneration)
        XCTAssertEqual(reopenedRealm.object(ofType: BigSyncPendingMutation.self,
            forPrimaryKey: UnadoptedContractRow.className() + ".independent-progress")?.generation,
            progressGeneration)
        XCTAssertNil(reopenedRealm.object(ofType: BigSyncPendingMutation.self,
            forPrimaryKey: UnadoptedContractRow.className() + ".will-delete"))

        await transport.reject([])
        try await journalDrainSynchronizer(reopened, transport: transport).synchronizeAdapter(reopened)
        reopenedRealm.refresh()
        XCTAssertTrue(reopenedRealm.objects(BigSyncPendingMutation.self).isEmpty)
        let acceptedServer = try await transport.serverRecord(named: acceptedName)
        let rejectedServer = try await transport.serverRecord(named: rejectedName)
        let laterPriorityServer = try await transport.serverRecord(named: laterPriorityName)
        let progressServer = try await transport.serverRecord(named:
            UnadoptedContractRow.className() + ".independent-progress")
        let deletedServer = try await transport.serverRecord(named:
            UnadoptedContractRow.className() + ".will-delete")
        XCTAssertNotNil(acceptedServer)
        XCTAssertEqual(rejectedServer?["title"] as? String, "original")
        XCTAssertEqual(laterPriorityServer?["text"] as? String, "later priority")
        XCTAssertEqual(progressServer?["text"] as? String, "unsent progress")
        XCTAssertNil(deletedServer)
    }

    @BigSyncBackgroundActor
    func testInvalidArgumentsPriorityFailureStillSendsLaterPriorityAndRetainsRejectedGeneration() async throws {
        let priorities = [RetainedContractRow.className(), ContractRecoveryNote.className()]
        let (adapter, realm) = try await journalDrainFixture(
            label: "invalid-arguments", priorities: priorities
        )
        let rejected = RetainedContractRow()
        rejected.id = "invalid-rejected"
        let laterPriority = ContractRecoveryNote()
        laterPriority.id = UUID(uuidString: "C0000000-0000-0000-0000-000000000002")!
        laterPriority.text = "later priority survives"
        let progress = UnadoptedContractRow()
        progress.id = "unrestricted"
        let progressName = UnadoptedContractRow.className() + "." + progress.id
        try realm.write {
            realm.add(progress)
            progress.refreshChangeMetadata(explicitlyModified: true)
            realm.add(rejected)
            rejected.refreshChangeMetadata(explicitlyModified: true)
            realm.add(laterPriority)
            laterPriority.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let rejectedName = RetainedContractRow.className() + ".invalid-rejected"
        let laterPriorityName = ContractRecoveryNote.className() + "." + laterPriority.id.uuidString
        let rejectedGeneration = try XCTUnwrap(realm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: rejectedName)?.generation)
        XCTAssertNotNil(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: laterPriorityName))
        let transport = JournalDrainTransport(rejecting: [rejectedName], code: .invalidArguments)
        do {
            try await journalDrainSynchronizer(adapter, transport: transport).synchronizeAdapter(adapter)
            XCTFail("A rejected priority save must still report failure")
        } catch let error as CKError {
            let failures = try XCTUnwrap(error.userInfo[CKPartialErrorsByItemIDKey]
                as? [CKRecord.ID: NSError])
            XCTAssertEqual(failures[.init(recordName: rejectedName, zoneID: adapter.recordZoneID)]?.code,
                           CKError.invalidArguments.rawValue)
        }
        realm.refresh()
        XCTAssertEqual(realm.object(ofType: BigSyncPendingMutation.self,
            forPrimaryKey: rejectedName)?.generation, rejectedGeneration)
        XCTAssertNil(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: laterPriorityName),
            "The later explicit priority type should have uploaded successfully")
        let firstHistory = await transport.history()
        XCTAssertEqual(firstHistory.map(\.savedNames), [[rejectedName], [laterPriorityName], [progressName]])
        XCTAssertNil(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: progressName))

        let (reopened, reopenedRealm) = try await reopenJournalDrainAdapter(
            from: adapter, priorities: priorities
        )
        reopenedRealm.refresh()
        XCTAssertEqual(reopenedRealm.object(ofType: BigSyncPendingMutation.self,
            forPrimaryKey: rejectedName)?.generation, rejectedGeneration)
        XCTAssertNil(reopenedRealm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: laterPriorityName))
        await transport.reject([])
        try await journalDrainSynchronizer(reopened, transport: transport).synchronizeAdapter(reopened)
        reopenedRealm.refresh()
        XCTAssertTrue(reopenedRealm.objects(BigSyncPendingMutation.self).isEmpty)
        let rejectedServer = try await transport.serverRecord(named: rejectedName)
        let laterPriorityServer = try await transport.serverRecord(named: laterPriorityName)
        XCTAssertEqual(rejectedServer?["title"] as? String, "original")
        XCTAssertEqual(laterPriorityServer?["text"] as? String, "later priority survives")
    }

    @BigSyncBackgroundActor
    func testInvalidArgumentsUnrestrictedFailureStillDrainsIndependentNonPriorityType() async throws {
        let (adapter, realm) = try await journalDrainFixture(
            label: "unrestricted-invalid", priorities: []
        )
        let rejected = RetainedContractRow()
        rejected.id = "schema-rejected"
        let independent = UnadoptedContractRow()
        independent.id = "independent-unrestricted"
        try realm.write {
            realm.add(rejected)
            rejected.refreshChangeMetadata(explicitlyModified: true)
            realm.add(independent)
            independent.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let rejectedName = RetainedContractRow.className() + "." + rejected.id
        let independentName = UnadoptedContractRow.className() + "." + independent.id
        let rejectedGeneration = try XCTUnwrap(realm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: rejectedName)?.generation)
        let transport = JournalDrainTransport(
            rejecting: [rejectedName], code: .invalidArguments, underlyingProviderDetailCode: 2006
        )
        let synchronizer = journalDrainSynchronizer(adapter, transport: transport)
        synchronizer.batchSize = 1
        do {
            try await synchronizer.synchronizeAdapter(adapter)
            XCTFail("A rejected non-priority save must still report failure")
        } catch let error as CKError {
            let failures = try XCTUnwrap(error.userInfo[CKPartialErrorsByItemIDKey]
                as? [CKRecord.ID: NSError])
            XCTAssertEqual(failures[.init(recordName: rejectedName, zoneID: adapter.recordZoneID)]?.code,
                           CKError.invalidArguments.rawValue)
        }
        realm.refresh()
        XCTAssertEqual(realm.object(ofType: BigSyncPendingMutation.self,
            forPrimaryKey: rejectedName)?.generation, rejectedGeneration)
        XCTAssertNil(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: independentName),
            "Independent non-priority saves must still drain after another non-priority type is rejected")
        let independentServer = try await transport.serverRecord(named: independentName)
        XCTAssertNotNil(independentServer)

        let (reopened, reopenedRealm) = try await reopenJournalDrainAdapter(from: adapter, priorities: [])
        await transport.reject([])
        try await journalDrainSynchronizer(reopened, transport: transport).synchronizeAdapter(reopened)
        reopenedRealm.refresh()
        XCTAssertTrue(reopenedRealm.objects(BigSyncPendingMutation.self).isEmpty)
        let rejectedServer = try await transport.serverRecord(named: rejectedName)
        XCTAssertEqual(rejectedServer?["title"] as? String, "original")
    }

    @BigSyncBackgroundActor
    func testQuotaExceededWithResolvedConflictSiblingAndProviderDetailStillSendsPhysicalDeletion() async throws {
        let priorities = [RetainedContractRow.className()]
        let (adapter, realm) = try await journalDrainFixture(
            label: "quota-conflict-sibling", priorities: priorities
        )
        let conflictedName = RetainedContractRow.className() + ".conflicted"
        let baseRecord = CKRecord(
            recordType: RetainedContractRow.className(),
            recordID: .init(recordName: conflictedName, zoneID: adapter.recordZoneID)
        )
        baseRecord["epoch"] = "E0" as CKRecordValue
        baseRecord["title"] = "original" as CKRecordValue
        baseRecord["count"] = 0 as CKRecordValue
        baseRecord["bytes"] = Data() as CKRecordValue
        baseRecord["createdAt"] = Date(timeIntervalSinceReferenceDate: 1) as CKRecordValue
        baseRecord["modifiedAt"] = Date(timeIntervalSinceReferenceDate: 1) as CKRecordValue
        baseRecord["explicitlyModifiedAt"] = Date(timeIntervalSinceReferenceDate: 1) as CKRecordValue
        baseRecord["isDeleted"] = false as CKRecordValue
        _ = try await deliver([baseRecord], to: adapter)

        let rejected = RetainedContractRow()
        rejected.id = "quota-sibling"
        try realm.write {
            let conflicted = try XCTUnwrap(realm.object(
                ofType: RetainedContractRow.self, forPrimaryKey: "conflicted"))
            conflicted.title = "local-title"
            conflicted.refreshChangeMetadata(explicitlyModified: true)
            realm.add(rejected)
            rejected.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let rejectedName = RetainedContractRow.className() + ".quota-sibling"
        let rejectedGeneration = try XCTUnwrap(realm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: rejectedName)?.generation)

        let serverUpdate = CKRecord(
            recordType: RetainedContractRow.className(),
            recordID: .init(recordName: conflictedName, zoneID: adapter.recordZoneID)
        )
        serverUpdate["epoch"] = "E0" as CKRecordValue
        serverUpdate["title"] = "original" as CKRecordValue
        serverUpdate["count"] = 5 as CKRecordValue
        serverUpdate["bytes"] = Data() as CKRecordValue
        serverUpdate["createdAt"] = Date(timeIntervalSinceReferenceDate: 1) as CKRecordValue
        serverUpdate["modifiedAt"] = Date(timeIntervalSinceReferenceDate: 20) as CKRecordValue
        serverUpdate["explicitlyModifiedAt"] = Date(timeIntervalSinceReferenceDate: 20) as CKRecordValue
        serverUpdate["isDeleted"] = false as CKRecordValue

        let transport = JournalDrainTransport(
            rejecting: [rejectedName], code: .quotaExceeded, underlyingProviderDetailCode: 2035
        )
        try await transport.conflictOnce(with: serverUpdate)
        let (_, deletionGeneration) = try await seedProgressDeletion(
            adapter, realm: realm, transport: transport
        )
        XCTAssertFalse(deletionGeneration.isEmpty)

        let synchronizer = journalDrainSynchronizer(adapter, transport: transport)
        synchronizer.syncing = true
        defer { synchronizer.syncing = false }
        do {
            try await synchronizer.synchronizeAdapter(adapter)
            XCTFail("Quota rejection must still report failure")
        } catch let error as CKError {
            let failures = try XCTUnwrap(error.userInfo[CKPartialErrorsByItemIDKey]
                as? [CKRecord.ID: NSError])
            XCTAssertEqual(failures[.init(recordName: rejectedName, zoneID: adapter.recordZoneID)]?.code,
                           CKError.quotaExceeded.rawValue)
        }

        realm.refresh()
        let rebased = try XCTUnwrap(realm.object(ofType: RetainedContractRow.self, forPrimaryKey: "conflicted"))
        XCTAssertEqual(rebased.title, "local-title")
        XCTAssertEqual(rebased.count, 5)
        XCTAssertNotNil(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: conflictedName))
        XCTAssertEqual(realm.object(ofType: BigSyncPendingMutation.self,
            forPrimaryKey: rejectedName)?.generation, rejectedGeneration)
        XCTAssertNil(realm.object(ofType: BigSyncPendingMutation.self,
            forPrimaryKey: UnadoptedContractRow.className() + ".will-delete"),
            "Physical deletion must still drain when quotaExceeded carries CKInternalErrorDomain 2035 alongside a rebased conflict sibling")
        let deletedServer = try await transport.serverRecord(named: UnadoptedContractRow.className() + ".will-delete")
        XCTAssertNil(deletedServer)
    }

    @BigSyncBackgroundActor
    func testInvalidArgumentsUnrestrictedMixedBatchRebasesAndUploadsConflictSibling() async throws {
        try await checkInvalidArgumentsWithConflict(sameType: false, batchSize: 10, priorities: [])
    }

    @BigSyncBackgroundActor
    func testInvalidArgumentsRebasesAndUploadsSameTypeConflictSibling() async throws {
        try await checkInvalidArgumentsWithConflict(sameType: true, batchSize: 10, priorities: [])
    }

    @BigSyncBackgroundActor
    func testInvalidArgumentsDoesNotStarveNextPriorityRowAtBatchSizeOne() async throws {
        try await checkInvalidArgumentsWithConflict(
            sameType: true, batchSize: 1, priorities: [RetainedContractRow.className()])
    }

    @BigSyncBackgroundActor
    private func checkInvalidArgumentsWithConflict(
        sameType: Bool, batchSize: Int, priorities: [String]
    ) async throws {
        let (adapter, realm) = try await journalDrainFixture(
            label: "mixed-conflict", priorities: priorities
        )
        let conflictedName = RetainedContractRow.className() + ".mixed-conflicted"
        let baseRecord = CKRecord(
            recordType: RetainedContractRow.className(),
            recordID: .init(recordName: conflictedName, zoneID: adapter.recordZoneID)
        )
        baseRecord["epoch"] = "E0" as CKRecordValue
        baseRecord["title"] = "original" as CKRecordValue
        baseRecord["count"] = 0 as CKRecordValue
        baseRecord["bytes"] = Data() as CKRecordValue
        baseRecord["createdAt"] = Date(timeIntervalSinceReferenceDate: 1) as CKRecordValue
        baseRecord["modifiedAt"] = Date(timeIntervalSinceReferenceDate: 1) as CKRecordValue
        baseRecord["explicitlyModifiedAt"] = Date(timeIntervalSinceReferenceDate: 1) as CKRecordValue
        baseRecord["isDeleted"] = false as CKRecordValue
        _ = try await deliver([baseRecord], to: adapter)

        // The new row precedes the modified row even when the batch holds one.
        let rejectedID = "mixed-rejected"
        let rejectedType = sameType ? RetainedContractRow.className() : UnadoptedContractRow.className()
        try realm.write {
            let conflicted = try XCTUnwrap(realm.object(
                ofType: RetainedContractRow.self, forPrimaryKey: "mixed-conflicted"))
            conflicted.title = "local-title"
            conflicted.refreshChangeMetadata(explicitlyModified: true)
            if sameType {
                let rejected = RetainedContractRow()
                rejected.id = rejectedID
                realm.add(rejected)
                rejected.refreshChangeMetadata(explicitlyModified: true)
            } else {
                let rejected = UnadoptedContractRow()
                rejected.id = rejectedID
                realm.add(rejected)
                rejected.refreshChangeMetadata(explicitlyModified: true)
            }
        }
        try await adapter.didFinishImport()
        let rejectedName = rejectedType + "." + rejectedID
        let rejectedGeneration = try XCTUnwrap(realm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: rejectedName)?.generation)

        let serverUpdate = CKRecord(
            recordType: RetainedContractRow.className(),
            recordID: .init(recordName: conflictedName, zoneID: adapter.recordZoneID)
        )
        serverUpdate["epoch"] = "E0" as CKRecordValue
        serverUpdate["title"] = "original" as CKRecordValue
        serverUpdate["count"] = 5 as CKRecordValue
        serverUpdate["bytes"] = Data() as CKRecordValue
        serverUpdate["createdAt"] = Date(timeIntervalSinceReferenceDate: 1) as CKRecordValue
        serverUpdate["modifiedAt"] = Date(timeIntervalSinceReferenceDate: 20) as CKRecordValue
        serverUpdate["explicitlyModifiedAt"] = Date(timeIntervalSinceReferenceDate: 20) as CKRecordValue
        serverUpdate["isDeleted"] = false as CKRecordValue

        let transport = JournalDrainTransport(
            rejecting: [rejectedName], code: .invalidArguments, underlyingProviderDetailCode: 2006
        )
        try await transport.conflictOnce(with: serverUpdate)
        let synchronizer = journalDrainSynchronizer(adapter, transport: transport)
        synchronizer.syncing = true
        defer { synchronizer.syncing = false }
        synchronizer.batchSize = batchSize
        do {
            try await synchronizer.synchronizeAdapter(adapter)
            XCTFail("A rejected save must still report failure")
        } catch let error as CKError {
            let failures = try XCTUnwrap(error.userInfo[CKPartialErrorsByItemIDKey]
                as? [CKRecord.ID: NSError])
            XCTAssertEqual(Set(failures.keys), [.init(recordName: rejectedName, zoneID: adapter.recordZoneID)])
            XCTAssertEqual(failures[.init(recordName: rejectedName, zoneID: adapter.recordZoneID)]?.code,
                           CKError.invalidArguments.rawValue)
        }

        realm.refresh()
        let rebased = try XCTUnwrap(realm.object(ofType: RetainedContractRow.self, forPrimaryKey: "mixed-conflicted"))
        XCTAssertEqual(rebased.title, "local-title")
        XCTAssertEqual(rebased.count, 5)
        XCTAssertNil(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: conflictedName),
            "The rebased sibling must upload and acknowledge after invalidArguments")
        XCTAssertEqual(realm.object(ofType: BigSyncPendingMutation.self,
            forPrimaryKey: rejectedName)?.generation, rejectedGeneration)
        let uploadedServer = try await transport.serverRecord(named: conflictedName)
        XCTAssertEqual(uploadedServer?["title"] as? String, "local-title")
        XCTAssertEqual(uploadedServer?["count"] as? Int, 5)
        let history = await transport.history()
        if batchSize == 1 {
            XCTAssertEqual(history.map(\.savedNames), [[rejectedName], [conflictedName], [conflictedName]])
        } else {
            XCTAssertEqual(history.map { Set($0.savedNames) }, [[rejectedName, conflictedName], [conflictedName]])
        }
    }

    @BigSyncBackgroundActor
    func testSelectRecordDeletionsRespectsRestrictedTypeEvenWhenBypassingRejectedSaves() async throws {
        let (adapter, realm) = try await journalDrainFixture(
            label: "restricted-deletion-bypass", priorities: [RetainedContractRow.className()]
        )
        let deleted = journalDrainProgressRecord(
            zoneID: adapter.recordZoneID, id: "other-type-delete", text: "bye"
        )
        _ = try await deliver([deleted], to: adapter)
        try realm.write {
            let row = try XCTUnwrap(realm.object(ofType: UnadoptedContractRow.self, forPrimaryKey: "other-type-delete"))
            row.isDeleted = true
            row.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()
        let restricted = try await adapter.selectRecordDeletions(
            limit: 10,
            restrictedToEntityType: ContractRecoveryNote.className(),
            bypassRejectedSaves: true
        )
        XCTAssertTrue(restricted.isEmpty)
        let matching = try await adapter.selectRecordDeletions(
            limit: 10,
            restrictedToEntityType: UnadoptedContractRow.className(),
            bypassRejectedSaves: true
        )
        XCTAssertEqual(matching.map(\.recordID.recordName), [deleted.recordID.recordName])
    }

    @BigSyncBackgroundActor
    func testSchemaWideInvalidArgumentsEscalatesTypeAfterBoundedZeroProgressBatches() async throws {
        let (adapter, realm) = try await journalDrainFixture(
            label: "schema-wide-escalation", priorities: [RetainedContractRow.className()]
        )
        let rejectedIDs = (0..<30).map { String(format: "schema-%02d", $0) }
        let rejectedNames = Set(rejectedIDs.map { RetainedContractRow.className() + "." + $0 })
        let healthy = UnadoptedContractRow()
        healthy.id = "healthy-after-escalation"
        let healthyName = UnadoptedContractRow.className() + "." + healthy.id
        try realm.write {
            for id in rejectedIDs {
                let row = RetainedContractRow()
                row.id = id
                realm.add(row)
                row.refreshChangeMetadata(explicitlyModified: true)
            }
            realm.add(healthy)
            healthy.refreshChangeMetadata(explicitlyModified: true)
        }
        try await adapter.didFinishImport()

        let transport = JournalDrainTransport(
            rejecting: rejectedNames, code: .invalidArguments, underlyingProviderDetailCode: 2006
        )
        let synchronizer = journalDrainSynchronizer(adapter, transport: transport)
        synchronizer.syncing = true
        defer { synchronizer.syncing = false }
        synchronizer.batchSize = 10
        do {
            try await synchronizer.synchronizeAdapter(adapter)
            XCTFail("Schema-rejected saves must still report failure")
        } catch let error as CKError {
            let failures = try XCTUnwrap(error.userInfo[CKPartialErrorsByItemIDKey]
                as? [CKRecord.ID: NSError])
            XCTAssertEqual(failures.count, 20)
            XCTAssertTrue(failures.values.allSatisfy { $0.code == CKError.invalidArguments.rawValue })
        }

        realm.refresh()
        XCTAssertNil(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: healthyName),
            "Independent healthy type must still upload after escalating a schema-rejected type")
        let healthyServer = try await transport.serverRecord(named: healthyName)
        XCTAssertNotNil(healthyServer)
        for name in rejectedNames {
            XCTAssertNotNil(realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name))
        }
        let history = await transport.history()
        XCTAssertEqual(history.count, 3,
            "Escalation after 20 zero-progress rejections should skip the third batch of 10 bad rows and upload the healthy type")
        XCTAssertEqual(history.last?.savedNames, [healthyName])

        // Deferral is scoped to the failed attempt. Once the server accepts
        // the schema, both the rejected and never-submitted rows must drain.
        await transport.reject([])
        try await synchronizer.synchronizeAdapter(adapter)
        realm.refresh()
        XCTAssertTrue(realm.objects(BigSyncPendingMutation.self).isEmpty)
        let retried = await transport.history().dropFirst(history.count)
        XCTAssertEqual(Set(retried.flatMap(\.savedNames)), rejectedNames)
    }
}
#endif
