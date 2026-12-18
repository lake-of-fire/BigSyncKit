import CloudKit
import Foundation
import Logging
import RealmSwift
import RealmSwiftGaps
import XCTest
@testable import BigSyncKit

@objc(IncomingRepresentationSemanticRecord)
private final class IncomingRepresentationSemanticRecord: Object, ChangeMetadataRecordable,
    BigSyncRecordContractProviding, BigSyncInboundSemanticRecordValidating,
    BigSyncInboundSemanticReplacementValidating {
    static let bigSyncRecordContract = BigSyncRecordContract(
        policy: .lifetimeBundle(lifetimeField: "epoch", independentFields: []),
        incomingRepresentation: .init(
            identity: "semantic-defaults-v1",
            fields: [
                "count": .compatibilityDefault(.integer(0)),
                "enabled": .compatibilityDefault(.boolean(false)),
                "isDeleted": .compatibilityDefault(.boolean(false)),
            ]
        )
    )

    @Persisted(primaryKey: true) var id = ""
    @Persisted var epoch = "E0"
    @Persisted var payload = "constructor-payload"
    @Persisted var count = 37
    @Persisted var enabled = true
    @Persisted var optionalText: String?
    @Persisted var createdAt = Date()
    @Persisted var modifiedAt = Date()
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false

    enum Failure: Error { case invalid }

    static func validateInboundSemanticRecord(_ record: CKRecord) throws {
        guard record["epoch"] as? String == "E0",
              let payload = record["payload"] as? String,
              ["accepted", "accepted-next"].contains(payload) else {
            throw Failure.invalid
        }
    }

    static func validateInboundSemanticReplacement(
        _ record: CKRecord,
        existingObject: Object?
    ) throws {
        _ = try inboundSemanticReplacementDisposition(
            record,
            existingObject: existingObject
        )
    }

    static func inboundSemanticReplacementDisposition(
        _ record: CKRecord,
        existingObject: Object?
    ) throws -> BigSyncInboundSemanticReplacementDisposition {
        try validateInboundSemanticRecord(record)
        guard let existing = existingObject as? Self else {
            return .applyIncomingRecord
        }
        guard record.recordID.recordName == className() + "." + existing.id else {
            throw Failure.invalid
        }
        return .preferIncomingRecord
    }
}

final class IncomingRepresentationSemanticRecordTests: XCTestCase {
    @BigSyncBackgroundActor
    private lazy var realmFixtureOwner = RealmAdapterFixtureOwner(testCase: self)

    private struct Fixture {
        let adapter: RealmSwiftAdapter
        let realm: Realm
        let zone: CKRecordZone.ID

        var recordName: String {
            IncomingRepresentationSemanticRecord.className() + ".semantic"
        }
    }

    @BigSyncBackgroundActor
    private func fixture() async throws -> Fixture {
        let nonce = UUID().uuidString
        var target = Realm.Configuration()
        target.inMemoryIdentifier = "incoming-semantic-target-" + nonce
        target.objectTypes = [
            IncomingRepresentationSemanticRecord.self,
            BigSyncPendingMutation.self,
        ]
        BigSyncMutationPolicy.enableRecordRebasing(in: &target)
        BigSyncMutationPolicy(excludedClassNames: []).install(
            configurations: [target],
            mutationJournalIdentityProvider: {
                .init(
                    installationIdentifier: "incoming-semantic-local",
                    replicaBindingGenerationIdentifier: "incoming-semantic-binding"
                )
            }
        )

        var tracking = RealmSwiftAdapter.defaultPersistenceConfiguration()
        tracking.inMemoryIdentifier = "incoming-semantic-tracking-" + nonce
        let zone = CKRecordZone.ID(
            zoneName: "incoming-semantic-" + nonce,
            ownerName: CKCurrentUserDefaultName
        )
        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: tracking,
            targetRealmConfigurations: [target],
            excludedClassNames: [],
            recordZoneID: zone,
            logger: Logger(label: "IncomingRepresentationSemanticRecordTests"),
            startSetupTask: false
        )
        realmFixtureOwner.own(adapter)
        adapter.mergePolicy = .custom
        try await adapter.resetSyncCaches()
        adapter.invalidateTokens()
        try await adapter.activateReplicaBinding(
            accountScopeIdentifier: "incoming-semantic-account",
            replicaBindingGenerationIdentifier: "incoming-semantic-binding"
        )
        try await adapter.activateTransportNamespace(
            containerIdentifier: "iCloud.test.incoming-semantic",
            databaseScope: .private
        )
        return Fixture(
            adapter: adapter,
            realm: try XCTUnwrap(
                adapter.realmProvider?.targetReaderRealmPerSchemaName[
                    IncomingRepresentationSemanticRecord.className()
                ]
            ),
            zone: zone
        )
    }

    private func record(_ fixture: Fixture, time: TimeInterval = 10) -> CKRecord {
        let record = CKRecord(
            recordType: IncomingRepresentationSemanticRecord.className(),
            recordID: .init(recordName: fixture.recordName, zoneID: fixture.zone)
        )
        record["epoch"] = "E0" as CKRecordValue
        record["payload"] = "accepted" as CKRecordValue
        let date = Date(timeIntervalSinceReferenceDate: time)
        record["createdAt"] = Date(timeIntervalSinceReferenceDate: 1) as CKRecordValue
        record["modifiedAt"] = date as CKRecordValue
        record["explicitlyModifiedAt"] = date as CKRecordValue
        // count, enabled, optionalText and isDeleted are intentionally omitted.
        return record
    }

    @BigSyncBackgroundActor
    private func deliver(
        _ record: CKRecord,
        to adapter: RealmSwiftAdapter
    ) async throws {
        _ = try await adapter.saveChanges(in: [record], forceSave: false)
        try await adapter.persistImportedChanges()
        try await adapter.didFinishImport()
    }

    @BigSyncBackgroundActor
    func testOrdinaryApplyAndComparisonShareReleasedOmissionsAndPresentFieldCodec() async throws {
        let fixture = try await fixture()
        defer { fixture.adapter.invalidateTokens() }
        let omitted = record(fixture)
        // Transport must never overwrite the receiver's already-admitted PK.
        omitted["id"] = "untrusted-wire-id" as CKRecordValue
        try assertOrdinaryAndComparisonParity(adapter: fixture.adapter, record: omitted,
                                                    expectedCount: 0, expectedEnabled: false,
                                                    expectedOptionalText: nil)
        let present = record(fixture, time: 20)
        present["count"] = 12 as CKRecordValue
        present["enabled"] = true as CKRecordValue
        present["optionalText"] = "remote-text" as CKRecordValue
        try assertOrdinaryAndComparisonParity(adapter: fixture.adapter, record: present,
                                                    expectedCount: 12, expectedEnabled: true,
                                                    expectedOptionalText: "remote-text")
        XCTAssertTrue(fixture.realm.objects(BigSyncPendingMutation.self).isEmpty)
        XCTAssertTrue(fixture.realm.objects(BigSyncRecordBaseline.self).isEmpty,
                      "Decoding alone does not accept a transactional baseline")
    }

    @BigSyncBackgroundActor
    private func assertOrdinaryAndComparisonParity(
        adapter: RealmSwiftAdapter, record: CKRecord,
        expectedCount: Int, expectedEnabled: Bool, expectedOptionalText: String?
    ) throws {
        let receiver = IncomingRepresentationSemanticRecord()
        receiver.id = "admitted-id"
        receiver.count = 99
        receiver.enabled = true
        receiver.optionalText = "stale-local-text"
        let relationships = try adapter.applyChanges(
            in: record, to: receiver, syncedEntityID: record.recordID.recordName,
            syncedEntityState: .synced, entityType: IncomingRepresentationSemanticRecord.className(),
            isNewlyCreatedReceiver: false, acceptsServerSnapshot: true
        )
        let comparison = try XCTUnwrap(adapter.decodedComparisonObject(
            record, type: IncomingRepresentationSemanticRecord.self
        ) as? IncomingRepresentationSemanticRecord)
        XCTAssertEqual(receiver.id, "admitted-id")
        XCTAssertEqual(comparison.id, "")
        XCTAssertEqual(receiver.count, expectedCount)
        XCTAssertEqual(receiver.enabled, expectedEnabled)
        XCTAssertEqual(receiver.optionalText, expectedOptionalText)
        XCTAssertEqual(try BigSyncRecordFingerprint.fields(of: receiver),
                       try BigSyncRecordFingerprint.fields(of: comparison))
        XCTAssertTrue(relationships.isEmpty)
    }

    @BigSyncBackgroundActor
    func testPreferIncomingAppliesDeclaredDefaultsToExistingManagedValues() async throws {
        let fixture = try await fixture()
        defer { fixture.adapter.invalidateTokens() }
        let incoming = record(fixture)

        try await deliver(incoming, to: fixture.adapter)
        let object = try XCTUnwrap(
            fixture.realm.object(
                ofType: IncomingRepresentationSemanticRecord.self,
                forPrimaryKey: "semantic"
            )
        )
        let baseline = try XCTUnwrap(
            fixture.realm.object(
                ofType: BigSyncRecordBaseline.self,
                forPrimaryKey: fixture.recordName
            )
        )

        try await fixture.realm.asyncWrite {
            object.count = 37
            object.enabled = true
        }
        XCTAssertTrue(fixture.realm.objects(BigSyncPendingMutation.self).isEmpty)

        try await deliver(record(fixture, time: 20), to: fixture.adapter)
        fixture.realm.refresh()

        XCTAssertEqual(object.count, 0)
        XCTAssertFalse(object.enabled)
        XCTAssertNil(object.optionalText)
        XCTAssertFalse(object.isDeleted)
        XCTAssertEqual(
            try baseline.checkedFieldDigests(),
            try BigSyncRecordFingerprint.fields(of: object)
        )
        let decoded = try fixture.adapter.decodedComparisonObject(
            incoming,
            type: IncomingRepresentationSemanticRecord.self
        )
        XCTAssertEqual(
            try baseline.checkedFieldDigests(),
            try BigSyncRecordFingerprint.fields(of: decoded)
        )
        XCTAssertTrue(fixture.realm.objects(BigSyncPendingMutation.self).isEmpty)
        XCTAssertTrue(fixture.realm.objects(BigSyncRecordSubmission.self).isEmpty)
    }

    @BigSyncBackgroundActor
    func testPreferIncomingAdvancesAcceptedBaseAndRotatesPendingGeneration() async throws {
        let fixture = try await fixture()
        defer { fixture.adapter.invalidateTokens() }

        try await deliver(record(fixture), to: fixture.adapter)
        let object = try XCTUnwrap(
            fixture.realm.object(
                ofType: IncomingRepresentationSemanticRecord.self,
                forPrimaryKey: "semantic"
            )
        )
        let baseline = try XCTUnwrap(
            fixture.realm.object(
                ofType: BigSyncRecordBaseline.self,
                forPrimaryKey: fixture.recordName
            )
        )
        let originalRevision = baseline.revision

        try await fixture.realm.asyncWrite {
            object.payload = "local-pending"
            object.count = 37
            object.enabled = true
            object.refreshChangeMetadata(explicitlyModified: true, at: Date())
        }
        let originalGeneration = try XCTUnwrap(
            fixture.realm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: fixture.recordName
            )?.generation
        )

        let incoming = record(fixture, time: 20)
        incoming["payload"] = "accepted-next" as CKRecordValue
        try await deliver(incoming, to: fixture.adapter)
        fixture.realm.refresh()

        XCTAssertEqual(object.payload, "accepted-next")
        XCTAssertEqual(object.count, 0)
        XCTAssertFalse(object.enabled)
        XCTAssertNotEqual(baseline.revision, originalRevision)
        XCTAssertEqual(try baseline.checkedFieldDigests(), try BigSyncRecordFingerprint.fields(of: object))
        let decoded = try fixture.adapter.decodedComparisonObject(
            incoming,
            type: IncomingRepresentationSemanticRecord.self
        )
        XCTAssertEqual(try baseline.checkedFieldDigests(), try BigSyncRecordFingerprint.fields(of: decoded))
        XCTAssertNotEqual(
            fixture.realm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: fixture.recordName
            )?.generation,
            originalGeneration
        )
    }

    @BigSyncBackgroundActor
    func testMalformedFieldRollsBackCompatibilityDefaultsInSemanticWrite() async throws {
        let fixture = try await fixture()
        defer { fixture.adapter.invalidateTokens() }

        try await deliver(record(fixture), to: fixture.adapter)
        let object = try XCTUnwrap(
            fixture.realm.object(
                ofType: IncomingRepresentationSemanticRecord.self,
                forPrimaryKey: "semantic"
            )
        )
        try await fixture.realm.asyncWrite {
            object.count = 37
            object.enabled = true
        }
        let baseline = try XCTUnwrap(
            fixture.realm.object(
                ofType: BigSyncRecordBaseline.self,
                forPrimaryKey: fixture.recordName
            )
        )
        let revision = baseline.revision
        let fields = try baseline.checkedFieldDigests()

        let malformed = record(fixture, time: 20)
        malformed["optionalText"] = 42 as CKRecordValue
        do {
            try await deliver(malformed, to: fixture.adapter)
            XCTFail("A malformed field must reject the semantic target transaction")
        } catch {
            XCTAssertTrue(error is RealmSwiftRemoteRecordDecodingError)
        }
        fixture.realm.refresh()

        XCTAssertEqual(object.count, 37)
        XCTAssertTrue(object.enabled)
        XCTAssertEqual(baseline.revision, revision)
        XCTAssertEqual(try baseline.checkedFieldDigests(), fields)
        XCTAssertTrue(fixture.realm.objects(BigSyncPendingMutation.self).isEmpty)
        XCTAssertTrue(fixture.realm.objects(BigSyncRecordSubmission.self).isEmpty)
    }
}

@objc(IncomingIdentityCollisionRecord)
private final class IncomingIdentityCollisionRecord: Object, ChangeMetadataRecordable,
    BigSyncInboundSemanticIdentityValidating {
    @Persisted(primaryKey: true) var id = "shared"
    @Persisted var address = ""
    @Persisted var createdAt = Date()
    @Persisted var modifiedAt = Date()
    @Persisted var explicitlyModifiedAt: Date?
    @Persisted var isDeleted = false

    enum Failure: Error { case invalidAddress, identityCollision }

    static func validateInboundSemanticRecord(_ record: CKRecord) throws {
        guard let address = record["address"] as? String, !address.isEmpty else {
            throw Failure.invalidAddress
        }
    }

    static func validateInboundSemanticReplacement(_ record: CKRecord, existingObject: Object?) throws {
        try validateInboundSemanticRecord(record)
        guard let existingObject else { return }
        guard let existing = existingObject as? IncomingIdentityCollisionRecord,
              let address = record["address"] as? String, existing.address == address else {
            throw Failure.identityCollision
        }
    }
}

final class IncomingIdentityCollisionTests: XCTestCase {
    @BigSyncBackgroundActor
    private lazy var realmFixtureOwner = RealmAdapterFixtureOwner(testCase: self)

    private struct Fixture {
        let adapter: RealmSwiftAdapter
        let target: Realm
        let tracking: Realm

        var recordName: String { IncomingIdentityCollisionRecord.className() + ".shared" }

        func record(address: String) -> CKRecord {
            let record = CKRecord(
                recordType: IncomingIdentityCollisionRecord.className(),
                recordID: .init(recordName: recordName, zoneID: adapter.recordZoneID)
            )
            record["address"] = address as CKRecordValue
            let date = Date(timeIntervalSinceReferenceDate: 10)
            record["createdAt"] = date as CKRecordValue
            record["modifiedAt"] = date as CKRecordValue
            return record
        }
    }

    @BigSyncBackgroundActor
    private func fixture() async throws -> Fixture {
        let nonce = UUID().uuidString
        var target = Realm.Configuration()
        target.inMemoryIdentifier = "incoming-identity-target-" + nonce
        target.objectTypes = [IncomingIdentityCollisionRecord.self, BigSyncPendingMutation.self]
        BigSyncMutationPolicy(excludedClassNames: []).install(
            configurations: [target],
            mutationJournalIdentityProvider: {
                .init(installationIdentifier: "identity-local", replicaBindingGenerationIdentifier: "identity-binding")
            }
        )
        var tracking = RealmSwiftAdapter.defaultPersistenceConfiguration()
        tracking.inMemoryIdentifier = "incoming-identity-tracking-" + nonce
        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: tracking,
            targetRealmConfigurations: [target],
            excludedClassNames: [],
            recordZoneID: .init(zoneName: "incoming-identity-" + nonce),
            logger: Logger(label: "IncomingIdentityCollisionTests"),
            startSetupTask: false
        )
        realmFixtureOwner.own(adapter)
        try await adapter.resetSyncCaches()
        adapter.invalidateTokens()
        try await adapter.activateReplicaBinding(
            accountScopeIdentifier: "identity-account", replicaBindingGenerationIdentifier: "identity-binding"
        )
        try await adapter.activateTransportNamespace(containerIdentifier: "iCloud.test.identity", databaseScope: .private)
        return Fixture(
            adapter: adapter,
            target: try XCTUnwrap(adapter.realmProvider?.targetReaderRealms?.first),
            tracking: try XCTUnwrap(adapter.realmProvider?.persistenceRealm)
        )
    }

    @BigSyncBackgroundActor
    func testImportRechecksIdentityInsideWriteAndBlocksUploadUntilLaterPage() async throws {
        let fixture = try await fixture()
        let localAddress = "https://example.com/local"
        fixture.adapter._testBeforeImportedRecordTargetWrite = {
            fixture.adapter._testBeforeImportedRecordTargetWrite = nil
            try await fixture.target.asyncWrite {
                let value = IncomingIdentityCollisionRecord()
                value.address = localAddress
                fixture.target.add(value)
                value.refreshChangeMetadata(explicitlyModified: true, at: Date())
            }
        }
        let collision = try await fixture.adapter.saveChanges(
            in: [fixture.record(address: "https://example.com/remote")], forceSave: true
        )
        guard case .quarantined = try XCTUnwrap(collision.first).disposition else {
            return XCTFail("An object inserted after selection must be validated inside the write")
        }
        XCTAssertEqual(fixture.target.object(ofType: IncomingIdentityCollisionRecord.self, forPrimaryKey: "shared")?.address,
                       localAddress)
        XCTAssertNil(fixture.tracking.object(ofType: SyncedEntity.self, forPrimaryKey: fixture.recordName)?.encodedRecord)
        let generation = try XCTUnwrap(
            fixture.target.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: fixture.recordName)?.generation
        )
        let blockedUploads = try await fixture.adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
        XCTAssertTrue(blockedUploads.isEmpty)
        XCTAssertFalse(try fixture.adapter.hasPendingChangesAtTerminalBoundary())
        let blockers = try await fixture.adapter.semanticPublicationBlockers()
        XCTAssertTrue(blockers.contains { $0.code == "inbound-semantic-quarantine" })

        let first = RecordZoneChangeCursor(serializedData: Data("identity-collision".utf8))
        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: nil, nextCursor: first, liveResults: collision, deletionResults: []
        ))
        let recovery = try await fixture.adapter.saveChanges(in: [fixture.record(address: localAddress)], forceSave: true)
        XCTAssertEqual(recovery.first?.disposition, .preservedPendingLocal(generation: generation))
        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: first, nextCursor: .init(serializedData: Data("identity-recovered".utf8)),
            liveResults: recovery, deletionResults: []
        ))
        let resumedUploads = try await fixture.adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
        XCTAssertEqual(resumedUploads.map(\.generation), [generation])
    }

    @BigSyncBackgroundActor
    func testPendingTombstoneRejectsDifferentIdentityDuringImportAndConflictRebase() async throws {
        let fixture = try await fixture()
        let sameIdentity = fixture.record(address: "https://example.com/local")
        _ = try await fixture.adapter.saveChanges(in: [sameIdentity], forceSave: true)
        let value = try XCTUnwrap(fixture.target.object(ofType: IncomingIdentityCollisionRecord.self, forPrimaryKey: "shared"))
        try await fixture.target.asyncWrite {
            value.isDeleted = true
            value.refreshChangeMetadata(explicitlyModified: true, at: Date())
        }
        _ = try await fixture.adapter._test_forwardPendingMutations(in: fixture.target)
        let entity = try XCTUnwrap(fixture.tracking.object(ofType: SyncedEntity.self, forPrimaryKey: fixture.recordName))
        let generation = try XCTUnwrap(entity.pendingGeneration)
        let acceptedSystemFields = try XCTUnwrap(entity.encodedRecord)
        XCTAssertEqual(entity.entityState, .deletedLocally)
        let matching = try await fixture.adapter.saveChanges(in: [sameIdentity], forceSave: true)
        XCTAssertEqual(matching.first?.disposition, .preservedPendingLocal(generation: generation))

        let differentIdentity = fixture.record(address: "https://example.com/remote")
        try await fixture.adapter.rebasePendingDeletionMetadata(
            using: [differentIdentity], matchingPreparedGenerations: [fixture.recordName: generation]
        )
        XCTAssertEqual(fixture.tracking.objects(BigSyncInboundSemanticQuarantine.self).count, 1)
        let collision = try await fixture.adapter.saveChanges(in: [differentIdentity], forceSave: true)
        guard case .quarantined = try XCTUnwrap(collision.first).disposition else {
            return XCTFail("Pending deletion must still validate the server object's identity")
        }
        XCTAssertEqual(entity.encodedRecord, acceptedSystemFields)
        XCTAssertEqual(entity.entityState, .deletedLocally)
        XCTAssertEqual(entity.pendingGeneration, generation)
        XCTAssertTrue(value.isDeleted)
        XCTAssertEqual(value.address, "https://example.com/local")
        let blocked = try await fixture.adapter.preparedRecordDeletions(limit: 10, restrictedToEntityType: nil)
        XCTAssertTrue(blocked.isEmpty)
        XCTAssertFalse(try fixture.adapter.hasPendingChangesAtTerminalBoundary())

        try await fixture.adapter.activateTransportNamespace(containerIdentifier: "iCloud.test.other", databaseScope: .private)
        let otherNamespace = try await fixture.adapter.preparedRecordDeletions(limit: 10, restrictedToEntityType: nil)
        XCTAssertEqual(otherNamespace.map(\.generation), [generation])
    }

    @BigSyncBackgroundActor
    func testCoalescedPageClearsDirectCollisionWithoutReceivingRejectedRevision() async throws {
        let fixture = try await fixture()
        let local = fixture.record(address: "https://example.com/local")
        let remote = fixture.record(address: "https://example.com/remote")
        _ = try await fixture.adapter.saveChanges(in: [local], forceSave: true)
        _ = try await fixture.adapter.saveChanges(in: [remote], forceSave: true)
        let quarantines = fixture.tracking.objects(BigSyncInboundSemanticQuarantine.self)
        XCTAssertEqual(try XCTUnwrap(quarantines.first).committedPageSequence, 0)

        let validated = try await fixture.adapter.validateAuthoritativeOwnUploadRecords([local])
        XCTAssertEqual(validated.first?.disposition, .validatedAuthoritativeOwnUpload)
        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: nil, nextCursor: .init(serializedData: Data("coalesced-live".utf8)),
            liveResults: validated, deletionResults: []
        ))
        XCTAssertTrue(quarantines.isEmpty)
    }

    @BigSyncBackgroundActor
    func testPreparedPagesCannotRetireOrBindANewerCollisionObservation() async throws {
        let fixture = try await fixture()
        let local = fixture.record(address: "https://example.com/local")
        let remote = fixture.record(address: "https://example.com/remote")
        _ = try await fixture.adapter.saveChanges(in: [local], forceSave: true)
        let oldCollision = try await fixture.adapter.saveChanges(in: [remote], forceSave: true)
        let staleRecovery = try await fixture.adapter.saveChanges(in: [local], forceSave: true)
        let newerCollision = try await fixture.adapter.saveChanges(in: [remote], forceSave: true)
        XCTAssertEqual(oldCollision.first?.disposition, newerCollision.first?.disposition)

        let first = RecordZoneChangeCursor(serializedData: Data("stale-recovery".utf8))
        do {
            try await fixture.adapter.commitInboundPage(.init(
                previousCursor: nil, nextCursor: first, liveResults: oldCollision, deletionResults: []
            ))
            XCTFail("An older rejected page must not bind the newer observation")
        } catch let error as RealmSwiftInboundPageCommitError {
            let row = try XCTUnwrap(fixture.tracking.objects(BigSyncInboundSemanticQuarantine.self).first)
            XCTAssertEqual(error, .quarantineObservationChanged(lineageID: row.lineageID))
        }
        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: nil, nextCursor: first, liveResults: staleRecovery, deletionResults: []
        ))
        let quarantines = fixture.tracking.objects(BigSyncInboundSemanticQuarantine.self)
        XCTAssertEqual(try XCTUnwrap(quarantines.first).committedPageSequence, 0)

        let freshRecovery = try await fixture.adapter.saveChanges(in: [local], forceSave: true)
        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: first, nextCursor: .init(serializedData: Data("fresh-recovery".utf8)),
            liveResults: freshRecovery, deletionResults: []
        ))
        XCTAssertTrue(quarantines.isEmpty)
    }

    @BigSyncBackgroundActor
    func testAmbiguousRemoteDeletePreservesUnjournaledObjectAcrossTargetWriteWait() async throws {
        let fixture = try await fixture()
        let local = fixture.record(address: "https://example.com/local")
        _ = try await fixture.adapter.saveChanges(in: [local], forceSave: true)
        fixture.adapter._testBeforeRemoteDeletionTargetWrite = {
            fixture.adapter._testBeforeRemoteDeletionTargetWrite = nil
            let collision = fixture.record(address: "https://example.com/remote")
            _ = try await fixture.adapter.saveChanges(in: [collision], forceSave: true)
        }
        let deletion = try await fixture.adapter.deleteRecords(with: [local.recordID])
        guard case let .quarantined(lineageID) = try XCTUnwrap(deletion.first).disposition else {
            return XCTFail("An ID-only deletion cannot establish which colliding object was deleted")
        }
        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: nil, nextCursor: .init(serializedData: Data("ambiguous-deletion".utf8)),
            liveResults: [], deletionResults: deletion
        ))

        let value = try XCTUnwrap(fixture.target.object(ofType: IncomingIdentityCollisionRecord.self, forPrimaryKey: "shared"))
        XCTAssertFalse(value.isDeleted)
        XCTAssertEqual(value.address, "https://example.com/local")
        XCTAssertTrue(fixture.target.objects(BigSyncPendingMutation.self).isEmpty)
        let quarantine = fixture.tracking.object(ofType: BigSyncInboundSemanticQuarantine.self, forPrimaryKey: lineageID)
        XCTAssertEqual(quarantine?.validationCode, BigSyncAmbiguousIdentityDeletion.validationCode)
        XCTAssertEqual(quarantine?.committedPageSequence, 1)
    }

    @BigSyncBackgroundActor
    func testCommittedAbsenceCanRequeuePendingLocalValueAfterDirectCollision() async throws {
        let fixture = try await fixture()
        let local = fixture.record(address: "https://example.com/local")
        _ = try await fixture.adapter.saveChanges(in: [local], forceSave: true)
        let value = try XCTUnwrap(fixture.target.object(ofType: IncomingIdentityCollisionRecord.self, forPrimaryKey: "shared"))
        try await fixture.target.asyncWrite {
            value.refreshChangeMetadata(explicitlyModified: true, at: Date())
        }
        let generation = try XCTUnwrap(fixture.target.objects(BigSyncPendingMutation.self).first?.generation)
        _ = try await fixture.adapter.saveChanges(in: [fixture.record(address: "https://example.com/remote")], forceSave: true)
        let deletion = try await fixture.adapter.deleteRecords(with: [local.recordID])
        XCTAssertEqual(deletion.first?.disposition, .preservedNewerLive(generation: generation))
        XCTAssertFalse(value.isDeleted)
        XCTAssertFalse(fixture.tracking.objects(BigSyncInboundSemanticQuarantine.self).isEmpty)

        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: nil, nextCursor: .init(serializedData: Data("committed-absence".utf8)),
            liveResults: [], deletionResults: deletion
        ))
        XCTAssertTrue(fixture.tracking.objects(BigSyncInboundSemanticQuarantine.self).isEmpty)
        let uploads = try await fixture.adapter.preparedRecordsToUpload(limit: 10, restrictedToEntityType: nil)
        XCTAssertEqual(uploads.map(\.generation), [generation])
        XCTAssertNil(uploads.first?.record.recordChangeTag)
    }

    @BigSyncBackgroundActor
    func testConfirmedEmptySlotRetiresTrackingOnlyDeleteAndRecoversOnPageReplay() async throws {
        let fixture = try await fixture()
        let remote = fixture.record(address: "https://example.com/remote")
        try await fixture.tracking.asyncWrite {
            let entity = SyncedEntity(entityType: remote.recordType, identifier: fixture.recordName,
                                      state: SyncedEntityState.deletedLocally.rawValue)
            entity.setPendingMutation(generation: "legacy-delete", replicaBindingGenerationIdentifier: "identity-binding")
            fixture.tracking.add(entity)
        }
        let lookup = try await fixture.adapter.saveChanges(in: [remote], forceSave: true)
        guard case .quarantined = try XCTUnwrap(lookup.first).disposition else {
            return XCTFail("A tracking-only deletion cannot authorize erasing a live server record")
        }
        let deletion = try await fixture.adapter.deleteRecords(with: [remote.recordID])
        XCTAssertEqual(deletion.first?.disposition, .alreadyDeleted)
        XCTAssertNil(fixture.tracking.object(ofType: SyncedEntity.self, forPrimaryKey: fixture.recordName))
        let quarantines = fixture.tracking.objects(BigSyncInboundSemanticQuarantine.self)
        XCTAssertFalse(quarantines.isEmpty)

        // Replay the same feed event after the tracking write survived but
        // its cursor commit did not.
        let replay = try await fixture.adapter.deleteRecords(with: [remote.recordID])
        XCTAssertEqual(replay.first?.disposition, .alreadyDeleted)
        try await fixture.adapter.commitInboundPage(.init(
            previousCursor: nil, nextCursor: .init(serializedData: Data("legacy-delete-absence".utf8)),
            liveResults: [], deletionResults: replay
        ))
        XCTAssertTrue(quarantines.isEmpty)
        XCTAssertTrue(fixture.target.objects(BigSyncPendingMutation.self).isEmpty)
        XCTAssertTrue(fixture.target.objects(IncomingIdentityCollisionRecord.self).isEmpty)
    }
}
