import XCTest
#if os(iOS)
import UIKit
#endif
import CloudKit
import CoreFoundation
import CryptoKit
import Logging
@_spi(CloudKitE2E) @testable import BigSyncKit
import RealmSwift
import RealmSwiftGaps

extension BigSyncKitTests {
    @BigSyncBackgroundActor
    func testAssetDirectoryCreationCanRecoverOnSameManager() async throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        let owner = RealmAdapterFixtureOwner(testCase: self)
        owner.ownDirectory(root)
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
        let collision = root.appendingPathComponent("assets")
        try Data([0]).write(to: collision)
        let manager = PersistentAssetManager(identifier: "assets", rootDirectoryURL: root)
        XCTAssertThrowsError(try manager.store(data: Data([1]), forRecordID: "row", propertyName: "data"))
        try FileManager.default.moveItem(at: collision, to: root.appendingPathComponent("previous"))
        let url = try manager.store(data: Data([1]), forRecordID: "row", propertyName: "data")
        XCTAssertEqual(try Data(contentsOf: url), Data([1]))
    }

    @BigSyncBackgroundActor
    func testStalePriorityBindingDoesNotStarveCurrentUnprioritizedWork()
    async throws {
        let priorityType = BigSyncTrackedObject.className()
        let fixture = try await makeRealmAdapterFixture(
            priorityEntityTypeNames: [priorityType]
        )
        let activeBinding = String(repeating: "c", count: 64)
        BigSyncMutationPolicy(excludedClassNames: []).install(
            configurations: [fixture.targetRealm.configuration],
            mutationJournalIdentityProvider: {
                BigSyncMutationJournalIdentity(
                    installationIdentifier: "priority-binding-installation",
                    replicaBindingGenerationIdentifier: activeBinding
                )
            }
        )
        try await fixture.adapter.activateReplicaBinding(
            accountScopeIdentifier: "transport-account",
            replicaBindingGenerationIdentifier: activeBinding
        )

        let current = BigSyncSemanticallyValidatedObject()
        current.id = "current-unprioritized"
        current.semanticValue = "valid"
        current.immutableNonce = "nonce"
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(current)
            current.refreshChangeMetadata(explicitlyModified: true)
        }
        _ = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )

        let stale = SyncedEntity(
            entityType: priorityType,
            identifier: priorityType + ".stale-priority",
            state: SyncedEntityState.new.rawValue
        )
        stale.setPendingMutation(
            generation: "stale-generation",
            replicaBindingGenerationIdentifier:
                String(repeating: "d", count: 64)
        )
        try await fixture.persistenceRealm.asyncWrite {
            fixture.persistenceRealm.add(stale)
        }
        fixture.adapter.updateHasChanges(realm: fixture.persistenceRealm)

        XCTAssertEqual(fixture.adapter.hasChangesCount, 1)
        let prepared = try await fixture.adapter.preparedRecordsToUpload(
            limit: 10,
            restrictedToEntityType: nil
        )
        XCTAssertEqual(
            prepared.map(\.record.recordID.recordName),
            [
                BigSyncSemanticallyValidatedObject.className()
                    + ".current-unprioritized",
            ]
        )
    }

    @BigSyncBackgroundActor
    func testUnattributedMutationIsRejectedWhenReplicaBindingIsActive()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let activeBinding = String(repeating: "e", count: 64)
        try await fixture.adapter.activateReplicaBinding(
            accountScopeIdentifier: "transport-account",
            replicaBindingGenerationIdentifier: activeBinding
        )
        let object = BigSyncTrackedObject(
            id: "unattributed",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let recordName = BigSyncTrackedObject.className()
            + ".unattributed"
        XCTAssertNil(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        )?.replicaBindingGenerationIdentifier)
        _ = try await fixture.adapter._test_forwardPendingMutations(
            in: fixture.targetRealm
        )
        let uploads = try await fixture.adapter
            .preparedRecordsToUpload(
                limit: 10,
                restrictedToEntityType: nil
            )
        XCTAssertTrue(uploads.isEmpty)
        XCTAssertFalse(
            try fixture.adapter.hasPendingChangesAtTerminalBoundary()
        )
        XCTAssertNotNil(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        ))
    }

    @BigSyncBackgroundActor
    func testPendingPortGenerationOwnsSubsequentLocalMutations()
    async throws {
        let store = DictionaryKeyValueStore()
        let key = "pending-port-local-mutations"
        let installation = "pending-port-installation"
        let initial = try BigSyncReplicaBindingStateStore.prepare(
            store: store,
            key: key,
            installationIdentifier: installation
        )
        _ = try BigSyncReplicaBindingStateStore.bindInitialAccount(
            "account-a",
            store: store,
            key: key
        )
        var configuration = Realm.Configuration()
        configuration.inMemoryIdentifier =
            "pending-port-local-mutations-\(UUID().uuidString)"
        configuration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        BigSyncMutationPolicy(excludedClassNames: []).install(
            configurations: [configuration],
            mutationJournalIdentityProvider: {
                guard let binding = try? BigSyncReplicaBindingStateStore.load(
                    store: store,
                    key: key
                ) else { return nil }
                return BigSyncMutationJournalIdentity(
                    installationIdentifier: installation,
                    replicaBindingGenerationIdentifier:
                        binding.mutationGenerationIdentifier
                )
            }
        )
        let realm = try await Realm(
            configuration: configuration,
            actor: BigSyncBackgroundActor.shared
        )
        let object = BigSyncTrackedObject(
            id: "pending-port-local-mutations",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        try await realm.asyncWrite {
            realm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let recordName = BigSyncTrackedObject.className()
            + ".pending-port-local-mutations"
        let prePortGeneration = try XCTUnwrap(realm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        ))
        let prePortGenerationID = prePortGeneration.generation
        XCTAssertEqual(
            prePortGeneration.replicaBindingGenerationIdentifier,
            initial.activeGenerationIdentifier
        )

        let port = try BigSyncReplicaBindingStateStore.requirePort(
            sourceAccountScopeIdentifier: "account-a",
            destinationAccountScopeIdentifier: "account-b",
            store: store,
            key: key
        )
        try await realm.asyncWrite {
            object.tags.append("written-while-port-is-pending")
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let pendingPortGeneration = try XCTUnwrap(realm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        ))

        XCTAssertNotEqual(
            pendingPortGeneration.generation,
            prePortGenerationID
        )
        XCTAssertEqual(
            pendingPortGeneration.replicaBindingGenerationIdentifier,
            port.bindingGenerationIdentifier
        )
        XCTAssertTrue(pendingPortGeneration.generation.contains(
            ":binding:\(port.bindingGenerationIdentifier):"
        ))
    }

    func testPendingPortRejectsSemanticallyAlteredBindingGeneration()
    throws {
        let store = DictionaryKeyValueStore()
        let key = "pending-port-corrupt-generation"
        _ = try BigSyncReplicaBindingStateStore.prepare(
            store: store,
            key: key,
            installationIdentifier: "pending-port-installation"
        )
        _ = try BigSyncReplicaBindingStateStore.bindInitialAccount(
            "account-a",
            store: store,
            key: key
        )
        _ = try BigSyncReplicaBindingStateStore.requirePort(
            sourceAccountScopeIdentifier: "account-a",
            destinationAccountScopeIdentifier: "account-b",
            store: store,
            key: key
        )

        var persisted = try XCTUnwrap(
            store.object(forKey: key) as? [String: Any]
        )
        persisted["pendingBindingGenerationIdentifier"] =
            String(repeating: "0", count: 64)
        store.set(value: persisted, forKey: key)

        XCTAssertThrowsError(
            try BigSyncReplicaBindingStateStore.load(
                store: store,
                key: key
            )
        ) { error in
            XCTAssertEqual(
                error as? BigSyncReplicaBindingError,
                .corrupt
            )
        }
    }

    @BigSyncBackgroundActor
    func testRestoreRotatesReplicaBindingAndNewMutationUsesIt()
    async throws {
        let store = DictionaryKeyValueStore()
        let key = "replica-binding-restore"
        let first = try BigSyncReplicaBindingStateStore.prepare(
            store: store,
            key: key,
            installationIdentifier: "installation-before-restore"
        )
        _ = try BigSyncReplicaBindingStateStore.bindInitialAccount(
            "account-before-restore",
            store: store,
            key: key
        )
        let restored = try BigSyncReplicaBindingStateStore.prepare(
            store: store,
            key: key,
            installationIdentifier: "installation-after-restore"
        )
        XCTAssertNotEqual(
            restored.activeGenerationIdentifier,
            first.activeGenerationIdentifier
        )
        XCTAssertNil(restored.activeAccountScopeIdentifier)
        XCTAssertEqual(
            restored.restoredDatasetOwnerAccountScopeIdentifier,
            "account-before-restore"
        )
        XCTAssertNil(restored.pendingPort)

        var configuration = Realm.Configuration()
        configuration.inMemoryIdentifier =
            "restored-binding-journal-\(UUID().uuidString)"
        configuration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        BigSyncMutationPolicy(excludedClassNames: []).install(
            configurations: [configuration],
            mutationJournalIdentityProvider: {
                BigSyncMutationJournalIdentity(
                    installationIdentifier: "installation-after-restore",
                    replicaBindingGenerationIdentifier:
                        restored.activeGenerationIdentifier
                )
            }
        )
        let realm = try await Realm(
            configuration: configuration,
            actor: BigSyncBackgroundActor.shared
        )
        let object = BigSyncTrackedObject(
            id: "post-restore-mutation",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        try await realm.asyncWrite {
            realm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let mutation = try XCTUnwrap(realm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: BigSyncTrackedObject.className()
                + ".post-restore-mutation"
        ))
        XCTAssertEqual(
            mutation.replicaBindingGenerationIdentifier,
            restored.activeGenerationIdentifier
        )
    }

    @BigSyncBackgroundActor
    func testScopedUploadRequiresJournalEntityTypeToMatchPreparedRecord() async throws {
        let entityType = BigSyncTrackedObject.className()
        let fixture = try await makeRealmAdapterFixture(
            accountScopePropertyByClassName: [entityType: "cloudKitAccountScopeIdentifier"]
        )
        try await fixture.adapter.activateAccountScope("account-a")
        let object = BigSyncTrackedObject(
            id: "scoped-upload",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        object.cloudKitAccountScopeIdentifier = "account-a"
        try fixture.targetRealm.write {
            fixture.targetRealm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        _ = try await fixture.adapter._test_forwardPendingMutations(in: fixture.targetRealm)
        let recordName = entityType + "." + object.id
        let tracked = try XCTUnwrap(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self, forPrimaryKey: recordName
        ))
        let pending = try XCTUnwrap(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self, forPrimaryKey: recordName
        ))
        XCTAssertEqual(tracked.pendingGeneration, pending.generation)

        let healthy = try await fixture.adapter.prepareUploadBatch(limit: 1)
        XCTAssertEqual(healthy.records.map(\.recordID.recordName), [recordName])

        try fixture.targetRealm.write {
            pending.entityType = "UnknownUnscopedEntity"
            pending.accountScopeIdentifier = "account-b"
        }
        let rejected = try await fixture.adapter.prepareUploadBatch(limit: 1)
        XCTAssertTrue(rejected.records.isEmpty)
        XCTAssertEqual(tracked.pendingGeneration, pending.generation)
    }

    @BigSyncBackgroundActor
    func testInboundRecordWithForeignAccountScopeIsRejected()
    async throws {
        let fixture = try await makeRealmAdapterFixture(
            accountScopePropertyByClassName: [
                BigSyncTrackedObject.className():
                    "cloudKitAccountScopeIdentifier",
            ]
        )
        try await fixture.adapter.activateAccountScope("account-a")
        let recordName = BigSyncTrackedObject.className()
            + ".foreign-inbound"
        let record = CKRecord(
            recordType: BigSyncTrackedObject.className(),
            recordID: CKRecord.ID(
                recordName: recordName,
                zoneID: fixture.adapter.recordZoneID
            )
        )
        record["cloudKitAccountScopeIdentifier"] =
            "account-b" as CKRecordValue

        do {
            _ = try await fixture.adapter.saveChanges(
                in: [record],
                forceSave: false
            )
            XCTFail("Expected foreign account scope to be rejected")
        } catch let error as RealmSwiftAdapterError {
            guard case let .accountScopeMismatch(
                entityType,
                expected,
                actual
            ) = error else {
                XCTFail("Unexpected adapter error: \(error)")
                return
            }
            XCTAssertEqual(entityType, BigSyncTrackedObject.className())
            XCTAssertEqual(expected, "account-a")
            XCTAssertEqual(actual, "account-b")
        }

        XCTAssertNil(fixture.targetRealm.object(
            ofType: BigSyncTrackedObject.self,
            forPrimaryKey: "foreign-inbound"
        ))
        XCTAssertNil(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: recordName
        ))
    }

    @BigSyncBackgroundActor
    func testSyncHealthPersistsAcrossSynchronizerRecreation() async throws {
        let identifier = "sync-health-\(UUID().uuidString)"
        let fileURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("\(identifier).plist")
        let first = makeSynchronizer(
            keyValueStore: FileKeyValueStore(fileURL: fileURL),
            identifier: identifier,
            accountIdentifierProvider: { "health-account" }
        )
        let successAt = Date(timeIntervalSinceReferenceDate: 123_456)
        first.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
        try first._test_recordSyncHealth(
            .succeeded,
            accountIdentifier: "health-account",
            now: successAt
        )

        let reopened = CloudKitSynchronizer(
            identifier: identifier,
            containerIdentifier: "iCloud.test",
            database: FakeCloudKitDatabase(),
            recordZoneID: first.recordZoneID,
            keyValueStore: FileKeyValueStore(fileURL: fileURL),
            accountIdentifierProvider: { "health-account" },
            logger: Logger(label: "BigSyncKitTests")
        )
        let snapshot = try await reopened.syncHealthSnapshot()
        XCTAssertEqual(snapshot?.category, .succeeded)
        XCTAssertEqual(snapshot?.lastSuccessAt, successAt)
        XCTAssertNil(snapshot?.lastFailureAt)
    }

    @BigSyncBackgroundActor
    func testSyncHealthDoesNotCrossAccountScopes() async throws {
        let store = DictionaryKeyValueStore()
        let identifier = "sync-health-\(UUID().uuidString)"
        let synchronizer = makeSynchronizer(
            keyValueStore: store,
            identifier: identifier,
            accountIdentifierProvider: { "first-account" }
        )
        synchronizer.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
        try synchronizer._test_recordSyncHealth(
            .failed,
            accountIdentifier: "first-account",
            now: Date(timeIntervalSinceReferenceDate: 100)
        )
        let differentAccount = makeSynchronizer(
            keyValueStore: store,
            identifier: identifier,
            accountIdentifierProvider: { "second-account" }
        )
        let snapshot = try await differentAccount.syncHealthSnapshot()
        XCTAssertNil(snapshot)
    }

    @BigSyncBackgroundActor
    func testSyncHealthMapsTerminalCategoriesAndPreservesRetryDate() async throws {
        let synchronizer = makeSynchronizer()
        XCTAssertEqual(
            synchronizer.syncHealthCategory(for: CloudKitSynchronizer.SyncError.notAuthenticated),
            .notAuthenticated
        )
        XCTAssertEqual(
            synchronizer.syncHealthCategory(for: CloudKitSynchronizer.SyncError.higherModelVersionFound),
            .higherModelVersion
        )
        XCTAssertEqual(
            synchronizer.syncHealthCategory(
                for: ChangeFeedMigrationError.establishedZoneUnavailable(
                    CKRecordZone.ID(zoneName: "health-terminal"),
                    .unknown
                )
            ),
            .terminalZoneUnavailable
        )
        XCTAssertEqual(
            synchronizer.syncHealthCategory(for: TestSynchronizationError.initialSetupFailed),
            .failed
        )
        XCTAssertEqual(
            synchronizer.syncHealthCategory(for: CancellationError()),
            .idle
        )

        let retryNotBefore = Date(timeIntervalSinceReferenceDate: 456_789)
        synchronizer.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
        try synchronizer._test_recordSyncHealth(
            .transientRetry,
            accountIdentifier: "test-account",
            retryNotBefore: retryNotBefore,
            now: Date(timeIntervalSinceReferenceDate: 456_700)
        )
        let snapshot = try await synchronizer.syncHealthSnapshot()
        XCTAssertEqual(snapshot?.retryNotBefore, retryNotBefore)
    }

    func testFileKeyValueStorePersistsPropertyListValuesAndRemovals() throws {
        let fileURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
            .appendingPathComponent("state.plist")
        let firstStore = FileKeyValueStore(fileURL: fileURL)
        firstStore.set(value: "value", forKey: "string")
        firstStore.set(value: Data([1, 2, 3]), forKey: "data")
        firstStore.set(value: ["key": "value"], forKey: "dictionary")
        firstStore.set(boolValue: true, forKey: "flag")
        XCTAssertTrue(firstStore.synchronize())

        let reopenedStore = FileKeyValueStore(fileURL: fileURL)
        XCTAssertEqual(reopenedStore.object(forKey: "string") as? String, "value")
        XCTAssertEqual(reopenedStore.object(forKey: "data") as? Data, Data([1, 2, 3]))
        XCTAssertEqual(
            reopenedStore.object(forKey: "dictionary") as? [String: String],
            ["key": "value"]
        )
        XCTAssertTrue(reopenedStore.bool(forKey: "flag"))

        reopenedStore.removeObject(forKey: "string")
        XCTAssertNil(FileKeyValueStore(fileURL: fileURL).object(forKey: "string"))
    }

    func testFileKeyValueStoreDoesNotShareStateAcrossFileURLs() {
        let rootURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
        let firstStore = FileKeyValueStore(
            fileURL: rootURL.appendingPathComponent("first.plist")
        )
        let secondStore = FileKeyValueStore(
            fileURL: rootURL.appendingPathComponent("second.plist")
        )

        firstStore.set(value: "first", forKey: "client")

        XCTAssertEqual(firstStore.object(forKey: "client") as? String, "first")
        XCTAssertNil(secondStore.object(forKey: "client"))
    }

    func testFileKeyValueStoreCanPersistWithoutAtomicReplacement() {
        let fileURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
            .appendingPathComponent("state.plist")
        let firstStore = FileKeyValueStore(
            fileURL: fileURL,
            writesAtomically: false
        )
        firstStore.set(value: "value", forKey: "key")

        XCTAssertFalse(firstStore.writesAtomically)
        XCTAssertEqual(
            FileKeyValueStore(fileURL: fileURL).object(forKey: "key") as? String,
            "value"
        )
    }

    func testInterruptedDurableOperationRetriesWrappedPOSIXError() throws {
        var attempts = 0
        let value: String = try bigSyncRetryingInterruptedOperation {
            attempts += 1
            if attempts < 3 {
                throw NSError(
                    domain: NSCocoaErrorDomain,
                    code: CocoaError.fileWriteUnknown.rawValue,
                    userInfo: [
                        NSUnderlyingErrorKey: NSError(
                            domain: NSPOSIXErrorDomain,
                            code: Int(EINTR)
                        )
                    ]
                )
            }
            return "durable"
        }

        XCTAssertEqual(value, "durable")
        XCTAssertEqual(attempts, 3)
    }

    func testInterruptedDurableOperationDoesNotRetryOtherFailures() {
        var attempts = 0
        XCTAssertThrowsError(
            try bigSyncRetryingInterruptedOperation {
                attempts += 1
                throw POSIXError(.EIO)
            }
        )
        XCTAssertEqual(attempts, 1)
    }

    func testFileKeyValueStoreReloadsPeerWritesAndMergesIndependentMutations() {
        let fileURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
            .appendingPathComponent("state.plist")
        let firstStore = FileKeyValueStore(fileURL: fileURL)
        let secondStore = FileKeyValueStore(fileURL: fileURL)

        firstStore.set(value: "first", forKey: "first")
        XCTAssertEqual(secondStore.object(forKey: "first") as? String, "first")

        secondStore.set(value: "second", forKey: "second")
        XCTAssertEqual(firstStore.object(forKey: "second") as? String, "second")

        DispatchQueue.concurrentPerform(iterations: 32) { index in
            let store = index.isMultiple(of: 2) ? firstStore : secondStore
            store.set(value: index, forKey: "concurrent-\(index)")
        }
        let reopenedStore = FileKeyValueStore(fileURL: fileURL)
        XCTAssertEqual(reopenedStore.object(forKey: "first") as? String, "first")
        XCTAssertEqual(reopenedStore.object(forKey: "second") as? String, "second")
        for index in 0..<32 {
            XCTAssertEqual(
                reopenedStore.object(forKey: "concurrent-\(index)") as? Int,
                index
            )
        }
    }

    func testFileKeyValueStoreRejoinsLockDomainAfterExternalReplacement()
    throws {
        let rootURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
        let fileURL = rootURL.appendingPathComponent("state.plist")
        let firstStore = FileKeyValueStore(fileURL: fileURL)
        let secondStore = FileKeyValueStore(fileURL: fileURL)
        firstStore.set(value: "initial", forKey: "initial")

        let lockURL = fileURL.appendingPathExtension("lock")
        let displacedLockURL = rootURL.appendingPathComponent(
            "displaced-state.plist.lock"
        )
        try FileManager.default.moveItem(
            at: lockURL,
            to: displacedLockURL
        )
        try Data().write(to: lockURL)

        // Both live stores still hold the displaced inode. Each must detect
        // the path replacement after flock, reopen the current lock file, and
        // preserve the peer's independent mutation.
        firstStore.set(value: "first", forKey: "first")
        secondStore.set(value: "second", forKey: "second")

        let reopenedStore = FileKeyValueStore(fileURL: fileURL)
        XCTAssertEqual(
            reopenedStore.object(forKey: "initial") as? String,
            "initial"
        )
        XCTAssertEqual(
            reopenedStore.object(forKey: "first") as? String,
            "first"
        )
        XCTAssertEqual(
            reopenedStore.object(forKey: "second") as? String,
            "second"
        )
    }

    func testFileKeyValueStoreFailsClosedForMalformedExistingPlist() throws {
        let fileURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
            .appendingPathComponent("state.plist")
        try FileManager.default.createDirectory(
            at: fileURL.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )
        try Data("not a property list".utf8).write(to: fileURL)

        let store = FileKeyValueStore(fileURL: fileURL)
        XCTAssertNotNil(store.object(forKey: "missing"))
        XCTAssertFalse(store.synchronize())
        XCTAssertNotNil(store.lastPersistenceError)

        store.set(value: "must not overwrite corrupt state", forKey: "new")
        XCTAssertEqual(try Data(contentsOf: fileURL), Data("not a property list".utf8))
        XCTAssertFalse(store.synchronize())
    }

    func testFileKeyValueStoreRecoversAfterMalformedPlistIsRepairedExternally() throws {
        let fileURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
            .appendingPathComponent("state.plist")
        try FileManager.default.createDirectory(
            at: fileURL.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )
        try Data("not a property list".utf8).write(to: fileURL)
        let store = FileKeyValueStore(fileURL: fileURL)
        XCTAssertFalse(store.synchronize())

        let repaired = try PropertyListSerialization.data(
            fromPropertyList: ["key": "value"],
            format: .binary,
            options: 0
        )
        try repaired.write(to: fileURL, options: .atomic)

        XCTAssertTrue(store.synchronize())
        XCTAssertNil(store.lastPersistenceError)
        XCTAssertEqual(store.object(forKey: "key") as? String, "value")
    }

    func testFileKeyValueStoreSurfacesWriteFailureInsteadOfOnlyAsserting() throws {
        let parentFile = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
        try Data().write(to: parentFile)
        let store = FileKeyValueStore(
            fileURL: parentFile.appendingPathComponent("state.plist")
        )

        store.set(value: "value", forKey: "key")

        XCTAssertFalse(store.synchronize())
        XCTAssertNotNil(store.lastPersistenceError)
    }

    func testFileKeyValueStorePrepareForUseProvesMissingNamespaceWritable() throws {
        let fileURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
            .appendingPathComponent("state.plist")
        let store = FileKeyValueStore(fileURL: fileURL)

        try store.prepareForUse()

        XCTAssertTrue(FileManager.default.fileExists(atPath: fileURL.path))
        XCTAssertNoThrow(try store.validateDurability())
        XCTAssertNotNil(
            try PropertyListSerialization.propertyList(
                from: Data(contentsOf: fileURL),
                options: [],
                format: nil
            ) as? [String: Any]
        )
    }

    func testFileKeyValueStorePrepareForUseCannotEraseFailedMutation() throws {
        let fileURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
            .appendingPathComponent("state.plist")
        let initial = FileKeyValueStore(fileURL: fileURL)
        try initial.setDurably(value: "old", forKey: "value")
        let store = FileKeyValueStore(
            fileURL: fileURL,
            beforeAtomicReplace: {
                throw NSError(domain: "BigSyncKitTests.AtomicReplace", code: 9)
            }
        )
        XCTAssertThrowsError(
            try store.setDurably(value: "new", forKey: "value")
        )

        XCTAssertThrowsError(try store.prepareForUse())
        XCTAssertThrowsError(try store.validateDurability())
        XCTAssertEqual(
            try FileKeyValueStore(fileURL: fileURL)
                .durableObject(forKey: "value") as? String,
            "old"
        )
    }

    func testFileKeyValueStoreAtomicFailurePreservesOldSnapshotAndCleansTemporaryFile()
    throws {
        let rootURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
        let fileURL = rootURL.appendingPathComponent("state.plist")
        let initialStore = FileKeyValueStore(fileURL: fileURL)
        try initialStore.setDurably(value: "old", forKey: "value")
        let expectedFailure = NSError(
            domain: "BigSyncKitTests.AtomicReplace",
            code: 1
        )
        let failingStore = FileKeyValueStore(
            fileURL: fileURL,
            beforeAtomicReplace: { throw expectedFailure }
        )

        XCTAssertThrowsError(
            try failingStore.setDurably(value: "new", forKey: "value")
        )
        XCTAssertEqual(
            try FileKeyValueStore(fileURL: fileURL)
                .durableObject(forKey: "value") as? String,
            "old"
        )
        XCTAssertFalse(failingStore.synchronize())
        XCTAssertFalse(
            try FileManager.default.contentsOfDirectory(atPath: rootURL.path)
                .contains { $0.hasPrefix(".state.plist.") && $0.hasSuffix(".tmp") }
        )
    }

    func testFileKeyValueStoreExternalRepairDoesNotMaskFailedMutation() throws {
        let fileURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
            .appendingPathComponent("state.plist")
        let store = FileKeyValueStore(
            fileURL: fileURL,
            beforeAtomicReplace: {
                throw NSError(domain: "BigSyncKitTests.AtomicReplace", code: 2)
            }
        )
        XCTAssertThrowsError(
            try store.setDurably(value: "uncommitted", forKey: "value")
        )
        let repairedData = try PropertyListSerialization.data(
            fromPropertyList: ["value": "external-repair"],
            format: .binary,
            options: 0
        )
        try FileManager.default.createDirectory(
            at: fileURL.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )
        try repairedData.write(to: fileURL, options: .atomic)

        XCTAssertEqual(store.object(forKey: "value") as? String, "external-repair")
        XCTAssertFalse(store.synchronize())
        XCTAssertThrowsError(try store.validateDurability())
    }

    func testCanonicalDurableNamespaceDrivesTrackingAndFileStatePaths() {
        let zoneID = CKRecordZone.ID(
            zoneName: "canonical-zone",
            ownerName: CKCurrentUserDefaultName
        )
        let namespace = CloudKitSynchronizer.makeDurableStateNamespace(
            identifier: "canonical-client",
            containerIdentifier: "iCloud.canonical",
            databaseScope: .private,
            recordZoneID: zoneID
        )
        let trackingPath = DefaultRealmSwiftAdapterProvider.realmPath(
            appGroup: nil,
            zoneID: zoneID,
            persistenceNamespace: namespace
        )
        let expectedTrackingDigest = SHA256.hash(data: Data(namespace.utf8))
            .map { String(format: "%02x", $0) }
            .joined()
        let applicationSupportURL = URL(fileURLWithPath: "/ApplicationSupport")
        let stateDirectory = CloudKitSynchronizer
            .productionLocalStateDirectoryURL(
                applicationSupportURL: applicationSupportURL,
                durableStateNamespace: namespace
            )

        XCTAssertTrue(trackingPath.hasSuffix(
            "/\(expectedTrackingDigest)-\(zoneID.zoneName).realm"
        ))
        XCTAssertEqual(
            stateDirectory.deletingLastPathComponent().lastPathComponent,
            "LocalState"
        )
        XCTAssertEqual(stateDirectory.lastPathComponent, namespace)
    }

    @BigSyncBackgroundActor
    func testDurableAccountCommitFailureStopsBeforeCloudKitTransport() async throws {
        let fileURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKitTests-\(UUID().uuidString)")
            .appendingPathComponent("state.plist")
        try FileKeyValueStore(fileURL: fileURL).prepareForUse()
        let failingStore = FileKeyValueStore(
            fileURL: fileURL,
            beforeAtomicReplace: {
                throw NSError(domain: "BigSyncKitTests.AtomicReplace", code: 3)
            }
        )
        let database = FakeCloudKitDatabase()
        let synchronizer = makeSynchronizer(
            database: database,
            keyValueStore: failingStore
        )
        synchronizer.addModelAdapter(FakeModelAdapter(
            zoneID: synchronizer.recordZoneID,
            priorities: []
        ))

        do {
            _ = try await synchronizer.synchronize()
            XCTFail("Expected the durable account publication to fail")
        } catch {
            XCTAssertEqual(
                (error as NSError).domain,
                "BigSyncKitTests.AtomicReplace"
            )
        }

        XCTAssertEqual(database.subscriptionFetchCount, 0)
        XCTAssertEqual(database.databaseChangeFetchCount, 0)
        XCTAssertEqual(database.recordZoneChangeFetchCount, 0)
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
        XCTAssertFalse(failingStore.synchronize())
    }

    func testServerComparisonTreatsOmittedEmptyCollectionsAsEqual() {
        let adapter = makeRelationshipComparisonAdapter()
        let parent = BigSyncRelationshipParent()
        parent.id = "parent"
        parent.createdAt = Date(timeIntervalSinceReferenceDate: 1_000)
        parent.modifiedAt = Date(timeIntervalSinceReferenceDate: 2_000)
        let record = makeRelationshipParentRecord(
            parent: parent,
            zoneID: adapter.recordZoneID
        )

        XCTAssertFalse(adapter.hasChanges(record: record, object: parent))
    }

    func testRelationshipComparisonPreservesByteDistinctUnicodeKeys() {
        let adapter = makeRelationshipComparisonAdapter()
        let child = BigSyncRelationshipChild()
        child.id = "\u{00e9}"
        let parent = BigSyncRelationshipParent()
        parent.id = "unicode"
        parent.children.append(child)
        parent.relatedChildren.insert(child)
        parent.favoriteChild = child
        let prefix = BigSyncRelationshipChild.className() + "."
        let replacement = prefix + "e\u{0301}"
        for property in ["children", "relatedChildren", "favoriteChild"] {
            let record = makeRelationshipParentRecord(parent: parent, zoneID: adapter.recordZoneID,
                childRecordNames: [prefix + child.id])
            XCTAssertFalse(adapter.hasChanges(record: record, object: parent))
            if property == "favoriteChild" {
                record[property] = replacement as CKRecordValue
            } else {
                record[property] = [replacement] as CKRecordValue
            }
            XCTAssertTrue(adapter.hasChanges(record: record, object: parent), property)
        }
    }

    func testServerComparisonAcceptsRecordNameRelationships() {
        let adapter = makeRelationshipComparisonAdapter()
        let child = BigSyncRelationshipChild()
        child.id = "child"
        let parent = BigSyncRelationshipParent()
        parent.id = "parent"
        parent.createdAt = Date(timeIntervalSinceReferenceDate: 1_000)
        parent.modifiedAt = Date(timeIntervalSinceReferenceDate: 2_000)
        parent.children.append(child)
        parent.relatedChildren.insert(child)
        parent.favoriteChild = child
        let record = makeRelationshipParentRecord(
            parent: parent,
            zoneID: adapter.recordZoneID,
            childRecordNames: [BigSyncRelationshipChild.className() + ".child"]
        )

        XCTAssertFalse(adapter.hasChanges(record: record, object: parent))
        record["favoriteChild"] = BigSyncRelationshipChild.className()
            + ".different" as CKRecordValue
        XCTAssertTrue(adapter.hasChanges(record: record, object: parent))
    }

    @BigSyncBackgroundActor
    func testAdapterProviderUsesExplicitTrackingDirectory() {
        let identifier = UUID().uuidString
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("BigSyncKit-isolation-\(identifier)")
        var targetConfiguration = Realm.Configuration()
        targetConfiguration.inMemoryIdentifier = "target-\(identifier)"
        targetConfiguration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        let provider = DefaultRealmSwiftAdapterProvider(
            targetConfigurations: [targetConfiguration],
            excludedClassNames: [],
            zoneID: CKRecordZone.ID(zoneName: "isolated-zone"),
            persistenceNamespace: "isolated-client",
            persistenceDirectoryURL: directory,
            assetDirectoryURL: directory.appendingPathComponent("assets"),
            logger: Logger(label: "BigSyncKitTests")
        )

        realmFixtureOwner.ownDirectory(directory)
        realmFixtureOwner.own(provider.adapter)

        XCTAssertEqual(
            provider.persistenceConfiguration.fileURL?
                .deletingLastPathComponent().standardizedFileURL,
            directory.standardizedFileURL
        )
        XCTAssertEqual(
            provider.adapter.persistenceRealmConfiguration.fileURL,
            provider.persistenceConfiguration.fileURL
        )
    }

    @BigSyncBackgroundActor
    func testSynchronizationAuditAcceptsCleanImportedRecord() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let record = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: "audited",
            zoneID: fixture.adapter.recordZoneID
        )
        let date = Date(timeIntervalSinceReferenceDate: 9_000)
        record["createdAt"] = date as CKRecordValue
        record["modifiedAt"] = date as CKRecordValue
        record["explicitlyModifiedAt"] = date as CKRecordValue
        record["isDeleted"] = false as CKRecordValue
        record["initialCloudKitSyncEligible"] = true as CKRecordValue
        record["cloudKitAccountScopeIdentifier"] = "" as CKRecordValue
        record["ordinaryScalarInteger"] = NSNumber(value: Int64(0))
        record["scalarInteger"] = BigSyncStringEncodedIntegerCodec.encode(0)
            as CKRecordValue

        _ = try await fixture.adapter.saveChanges(in: [record], forceSave: true)
        let audit = try await fixture.adapter.auditSynchronizationState(
            serverRecords: [record]
        )

        XCTAssertTrue(audit.isClean, audit.issues.joined(separator: "\n"))
        XCTAssertEqual(audit.ownedServerRecordCount, 1)
        XCTAssertEqual(audit.localObjectCount, 1)
        XCTAssertEqual(audit.trackingRecordCount, 1)
    }

    @BigSyncBackgroundActor
    func testSynchronizationAuditFlagsServerRecordWithoutTracking() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let record = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: "untracked-server-record",
            zoneID: fixture.adapter.recordZoneID
        )

        let audit = try await fixture.adapter.auditSynchronizationState(
            serverRecords: [record]
        )
        let recordName = BigSyncTrackedObject.className() + ".untracked-server-record"

        XCTAssertFalse(audit.isClean)
        XCTAssertTrue(audit.issues.contains("server-record-missing-locally:\(recordName)"))
        XCTAssertTrue(audit.issues.contains("server-record-missing-tracking:\(recordName)"))
    }

    @BigSyncBackgroundActor
    func testSynchronizationAuditFlagsSurplusTrackingRecord() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let recordName = BigSyncTrackedObject.className() + ".surplus-tracking"
        try await fixture.persistenceRealm.asyncWrite {
            fixture.persistenceRealm.add(
                SyncedEntity(
                    entityType: BigSyncTrackedObject.className(),
                    identifier: recordName,
                    state: SyncedEntityState.synced.rawValue
                )
            )
        }
        let record = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: "surplus-tracking",
            zoneID: fixture.adapter.recordZoneID
        )

        let audit = try await fixture.adapter.auditSynchronizationState(
            serverRecords: [record]
        )

        XCTAssertFalse(audit.isClean)
        XCTAssertTrue(audit.issues.contains("server-record-missing-locally:\(recordName)"))
        XCTAssertTrue(audit.issues.contains("tracking-record-missing-locally:\(recordName)"))

        let trackingOnlyAudit = try await fixture.adapter
            .auditSynchronizationState(serverRecords: [])
        XCTAssertEqual(trackingOnlyAudit.trackingRecordCount, 1)
        XCTAssertTrue(
            trackingOnlyAudit.issues.contains(
                "tracking-record-missing-locally:\(recordName)"
            )
        )
        XCTAssertTrue(
            trackingOnlyAudit.issues.contains(
                "tracking-record-missing-on-server:\(recordName)"
            )
        )
    }

    @BigSyncBackgroundActor
    func testSynchronizationAuditIgnoresInactiveAccountObjectsAndJournal()
    async throws {
        let fixture = try await makeRealmAdapterFixture(
            accountScopePropertyByClassName: [
                BigSyncTrackedObject.className():
                    "cloudKitAccountScopeIdentifier",
            ]
        )
        try await fixture.adapter.activateAccountScope("account-a")
        let inactiveObject = BigSyncTrackedObject(
            id: "inactive-account",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        inactiveObject.cloudKitAccountScopeIdentifier = "account-b"
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(inactiveObject)
            inactiveObject.refreshChangeMetadata(explicitlyModified: true)
        }

        let audit = try await fixture.adapter.auditSynchronizationState(
            serverRecords: []
        )

        XCTAssertTrue(audit.isClean, audit.issues.joined(separator: "\n"))
        XCTAssertEqual(audit.localObjectCount, 0)
        XCTAssertEqual(audit.pendingMutationCount, 0)
        XCTAssertEqual(
            fixture.targetRealm.objects(BigSyncPendingMutation.self).count,
            1,
            "The audit must filter inactive work without mutating its journal"
        )
    }

    func testRefreshChangeMetadataUsesSuppliedTimestampForJournalAndMetadata() throws {
        var configuration = Realm.Configuration()
        configuration.inMemoryIdentifier = "timestamped-tracking-\(UUID().uuidString)"
        configuration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        BigSyncMutationTracking.install(
            configurations: [configuration],
            excludedClassNames: []
        )
        let realm = try Realm(configuration: configuration)
        let object = BigSyncTrackedObject(
            id: "timestamped",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        let timestamp = Date(timeIntervalSinceReferenceDate: 42_000)

        try realm.write {
            realm.add(object)
            object.refreshChangeMetadata(
                explicitlyModified: true,
                at: timestamp
            )
        }

        XCTAssertEqual(object.modifiedAt, timestamp)
        XCTAssertEqual(object.explicitlyModifiedAt, timestamp)
        XCTAssertEqual(
            realm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: BigSyncTrackedObject.className() + ".timestamped"
            )?.changedAt,
            timestamp
        )
    }

    func testEarlyMutationTrackingInstallationJournalsBeforeAdapterSetup() throws {
        var configuration = Realm.Configuration()
        configuration.inMemoryIdentifier = "early-tracking-\(UUID().uuidString)"
        configuration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        BigSyncMutationTracking.install(
            configurations: [configuration],
            excludedClassNames: []
        )
        let realm = try Realm(configuration: configuration)
        let object = BigSyncTrackedObject(
            id: "created-before-adapter",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )

        try realm.write {
            realm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }

        let recordName = BigSyncTrackedObject.className()
            + ".created-before-adapter"
        XCTAssertNotNil(
            realm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )
        )
    }

    func testCloudKitRecordNameValidationRejectsInvalidIdentifiers() throws {
        XCTAssertNoThrow(
            try RealmSwiftAdapter.validateCloudKitRecordName(
                String(repeating: "a", count: 255)
            )
        )
        XCTAssertThrowsError(
            try RealmSwiftAdapter.validateCloudKitRecordName("")
        ) {
            XCTAssertEqual($0 as? BigSyncCloudKitRecordNameError, .empty)
        }
        XCTAssertThrowsError(
            try RealmSwiftAdapter.validateCloudKitRecordName("_reserved")
        ) {
            XCTAssertEqual(
                $0 as? BigSyncCloudKitRecordNameError,
                .reservedPrefix
            )
        }
        XCTAssertThrowsError(
            try RealmSwiftAdapter.validateCloudKitRecordName("日本語")
        )
        XCTAssertThrowsError(
            try RealmSwiftAdapter.validateCloudKitRecordName(
                String(repeating: "a", count: 256)
            )
        )
    }

    @BigSyncBackgroundActor
    func testMalformedInboundRecordIdentifierFailsWithoutPublishingTrackingState() async throws {
        let fixture = try await makeRealmAdapterFixture()
        let malformedRecordName = "WrongType.remote-object"
        let record = CKRecord(
            recordType: BigSyncTrackedObject.className(),
            recordID: CKRecord.ID(
                recordName: malformedRecordName,
                zoneID: fixture.adapter.recordZoneID
            )
        )

        do {
            _ = try await fixture.adapter.saveChanges(
                in: [record],
                forceSave: true
            )
            XCTFail("Expected the malformed record identifier to fail")
        } catch RealmSwiftAdapterError.malformedRecordIdentifier(
            let recordName,
            let entityType
        ) {
            XCTAssertEqual(recordName, malformedRecordName)
            XCTAssertEqual(entityType, BigSyncTrackedObject.className())
        }

        XCTAssertNil(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: malformedRecordName
            )
        )
        XCTAssertTrue(
            fixture.targetRealm.objects(BigSyncTrackedObject.self).isEmpty
        )
    }

    @BigSyncBackgroundActor
    func testMalformedInboundDeletionPrimaryKeyFailsWithoutPublishingTrackingState()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let entityType = BigSyncIntegerKeyedObject.className()
        let malformedRecordName = entityType + ".not-an-integer"
        let recordID = CKRecord.ID(
            recordName: malformedRecordName,
            zoneID: fixture.adapter.recordZoneID
        )

        do {
            _ = try await fixture.adapter.deleteRecords(with: [recordID])
            XCTFail("Expected the malformed deletion identifier to fail")
        } catch RealmSwiftAdapterError.malformedRecordIdentifier(
            let recordName,
            let reportedEntityType
        ) {
            XCTAssertEqual(recordName, malformedRecordName)
            XCTAssertEqual(reportedEntityType, entityType)
        }

        XCTAssertNil(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: malformedRecordName
        ))
        XCTAssertTrue(
            fixture.targetRealm.objects(BigSyncIntegerKeyedObject.self).isEmpty
        )
    }

    @BigSyncBackgroundActor
    func testExcludedRecordTypeIsNotImportedFromCloudKit() async throws {
        let identifier = UUID().uuidString
        var persistenceConfiguration = RealmSwiftAdapter
            .defaultPersistenceConfiguration()
        persistenceConfiguration.inMemoryIdentifier =
            "excluded-import-persistence-\(identifier)"
        var targetConfiguration = Realm.Configuration()
        targetConfiguration.inMemoryIdentifier =
            "excluded-import-target-\(identifier)"
        targetConfiguration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]
        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistenceConfiguration,
            targetRealmConfigurations: [targetConfiguration],
            excludedClassNames: [BigSyncTrackedObject.className()],
            recordZoneID: CKRecordZone.ID(zoneName: "excluded-import"),
            logger: Logger(label: "BigSyncKitTests"),
            startSetupTask: false
        )
        realmFixtureOwner.own(adapter)
        try await adapter.resetSyncCaches()
        let record = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: "remote",
            zoneID: adapter.recordZoneID
        )

        _ = try await adapter.saveChanges(in: [record], forceSave: true)

        let targetRealm = try XCTUnwrap(
            adapter.realmProvider?.targetReaderRealms?.first
        )
        let persistenceRealm = try XCTUnwrap(
            adapter.realmProvider?.persistenceRealm
        )
        XCTAssertTrue(targetRealm.objects(BigSyncTrackedObject.self).isEmpty)
        XCTAssertNil(
            persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: record.recordID.recordName
            )
        )
    }

    @BigSyncBackgroundActor
    func testSetupRetiresTrackingForNewlyExcludedTypeAndFailsClosed()
    async throws {
        let identifier = UUID().uuidString
        var persistenceConfiguration = RealmSwiftAdapter
            .defaultPersistenceConfiguration()
        persistenceConfiguration.inMemoryIdentifier =
            "excluded-transition-persistence-\(identifier)"
        var targetConfiguration = Realm.Configuration()
        targetConfiguration.inMemoryIdentifier =
            "excluded-transition-target-\(identifier)"
        targetConfiguration.objectTypes = [
            BigSyncTrackedObject.self,
            BigSyncPendingMutation.self,
        ]

        let persistenceRealm = try await Realm(
            configuration: persistenceConfiguration,
            actor: BigSyncBackgroundActor.shared
        )
        let targetRealm = try await Realm(
            configuration: targetConfiguration,
            actor: BigSyncBackgroundActor.shared
        )
        let recordName = BigSyncTrackedObject.className() + ".excluded"
        let trackedObject = BigSyncTrackedObject(
            id: "excluded",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        try await targetRealm.asyncWrite {
            targetRealm.add(trackedObject)
            targetRealm.add(
                BigSyncPendingMutation(
                    recordName: recordName,
                    entityType: BigSyncTrackedObject.className(),
                    objectIdentifier: trackedObject.id
                )
            )
        }
        try await persistenceRealm.asyncWrite {
            let staleEntities = (0..<3).map { index in
                let entity = SyncedEntity(
                    entityType: BigSyncTrackedObject.className(),
                    identifier: index == 0
                        ? recordName
                        : recordName + "-\(index)",
                    state: SyncedEntityState.changed.rawValue
                )
                entity.pendingGeneration = UUID().uuidString
                persistenceRealm.add(entity)
                return entity
            }
            let relationship = PendingRelationship()
            relationship.relationshipName = "favoriteChild"
            relationship.targetIdentifier = "unused"
            relationship.forSyncedEntity = staleEntities[0]
            persistenceRealm.add(relationship)
        }
        XCTAssertEqual(persistenceRealm.objects(SyncedEntity.self).count, 3)
        XCTAssertEqual(
            persistenceRealm.objects(PendingRelationship.self).count,
            1
        )

        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistenceConfiguration,
            targetRealmConfigurations: [targetConfiguration],
            excludedClassNames: [BigSyncTrackedObject.className()],
            recordZoneID: CKRecordZone.ID(
                zoneName: "excluded-transition"
            ),
            logger: Logger(label: "BigSyncKitTests"),
            startSetupTask: false
        )
        realmFixtureOwner.own(adapter)
        try await adapter.unsetCancellation()
        persistenceRealm.refresh()
        targetRealm.refresh()

        XCTAssertNil(
            persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )
        )
        XCTAssertTrue(persistenceRealm.objects(SyncedEntity.self).isEmpty)
        XCTAssertTrue(
            persistenceRealm.objects(PendingRelationship.self).isEmpty
        )
        XCTAssertNil(
            targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )
        )

        // Preparation also fails closed if corrupt or externally authored
        // tracking rows appear after the versioned setup reconciliation.
        try await persistenceRealm.asyncWrite {
            let upload = SyncedEntity(
                entityType: BigSyncTrackedObject.className(),
                identifier: recordName + "-upload",
                state: SyncedEntityState.changed.rawValue
            )
            upload.pendingGeneration = UUID().uuidString
            persistenceRealm.add(upload)
            let deletion = SyncedEntity(
                entityType: BigSyncTrackedObject.className(),
                identifier: recordName + "-deletion",
                state: SyncedEntityState.deletedLocally.rawValue
            )
            deletion.pendingGeneration = UUID().uuidString
            persistenceRealm.add(deletion)
        }

        let preparedUploads = try await adapter.preparedRecordsToUpload(
            limit: 100,
            restrictedToEntityType: nil
        )
        let preparedDeletions = try await adapter.preparedRecordDeletions(
            limit: 100,
            restrictedToEntityType: nil
        )
        XCTAssertTrue(preparedUploads.isEmpty)
        XCTAssertTrue(preparedDeletions.isEmpty)
        XCTAssertFalse(try adapter.hasPendingChangesAtTerminalBoundary())
    }

    @BigSyncBackgroundActor
    func testSetupRetiresRemovedTypeBeforeDeterminingInitialState()
    async throws {
        let identifier = UUID().uuidString
        var persistenceConfiguration = RealmSwiftAdapter
            .defaultPersistenceConfiguration()
        persistenceConfiguration.inMemoryIdentifier =
            "removed-transition-persistence-\(identifier)"
        var targetConfiguration = Realm.Configuration()
        targetConfiguration.inMemoryIdentifier =
            "removed-transition-target-\(identifier)"
        targetConfiguration.objectTypes = [BigSyncPendingMutation.self]

        let persistenceRealm = try await Realm(
            configuration: persistenceConfiguration,
            actor: BigSyncBackgroundActor.shared
        )
        let targetRealm = try await Realm(
            configuration: targetConfiguration,
            actor: BigSyncBackgroundActor.shared
        )
        let recordName = BigSyncTrackedObject.className() + ".removed"
        try await targetRealm.asyncWrite {
            targetRealm.add(
                BigSyncPendingMutation(
                    recordName: recordName,
                    entityType: BigSyncTrackedObject.className(),
                    objectIdentifier: "removed"
                )
            )
        }
        try await persistenceRealm.asyncWrite {
            let staleEntity = SyncedEntity(
                entityType: BigSyncTrackedObject.className(),
                identifier: recordName,
                state: SyncedEntityState.changed.rawValue
            )
            staleEntity.pendingGeneration = UUID().uuidString
            persistenceRealm.add(staleEntity)
            let relationship = PendingRelationship()
            relationship.relationshipName = "children"
            relationship.targetIdentifier = "unused"
            relationship.forSyncedEntity = staleEntity
            persistenceRealm.add(relationship)
        }
        XCTAssertEqual(persistenceRealm.objects(SyncedEntity.self).count, 1)
        XCTAssertEqual(
            persistenceRealm.objects(PendingRelationship.self).count,
            1
        )

        let adapter = RealmSwiftAdapter(
            persistenceRealmConfiguration: persistenceConfiguration,
            targetRealmConfigurations: [targetConfiguration],
            excludedClassNames: [],
            recordZoneID: CKRecordZone.ID(zoneName: "removed-transition"),
            logger: Logger(label: "BigSyncKitTests"),
            startSetupTask: false
        )
        realmFixtureOwner.own(adapter)
        let delegate = FakeModelAdapterDelegate()
        adapter.modelAdapterDelegate = delegate
        try await adapter.unsetCancellation()
        persistenceRealm.refresh()
        targetRealm.refresh()

        XCTAssertEqual(delegate.initialSetupCount, 1)
        XCTAssertTrue(persistenceRealm.objects(SyncedEntity.self).isEmpty)
        XCTAssertTrue(
            persistenceRealm.objects(PendingRelationship.self).isEmpty
        )
        XCTAssertTrue(
            targetRealm.objects(BigSyncPendingMutation.self).isEmpty
        )
        XCTAssertFalse(try adapter.hasPendingChangesAtTerminalBoundary())
    }

    func testPersistentAssetFilePrefixDoesNotExposeRecordNameAsAPath() {
        let recordName = "MediaTranscript.https://example.com/a/b?x=1"
        let prefix = PersistentAssetManager.fileNamePrefix(
            forRecordID: recordName
        )

        XCTAssertTrue(prefix.hasPrefix("record-"))
        XCTAssertFalse(prefix.contains(recordName))
        XCTAssertFalse(prefix.contains("/"))
        XCTAssertEqual(prefix.count, "record-".count + 64)
    }

    func testTerminalAssetCleanupRemovesSupersededPendingRecordVersions()
    throws {
        let manager = PersistentAssetManager(identifier: UUID().uuidString)
        let firstURL = try manager.store(
            data: Data("first".utf8),
            forRecordID: "AssetRecord.pending",
            propertyName: "payload"
        )
        let secondURL = try manager.store(
            data: Data("second".utf8),
            forRecordID: "AssetRecord.pending",
            propertyName: "payload"
        )
        XCTAssertTrue(FileManager.default.fileExists(atPath: firstURL.path))
        XCTAssertTrue(FileManager.default.fileExists(atPath: secondURL.path))

        manager.clearAssetFiles()

        XCTAssertFalse(FileManager.default.fileExists(atPath: firstURL.path))
        XCTAssertFalse(FileManager.default.fileExists(atPath: secondURL.path))
    }

    @BigSyncBackgroundActor
    func testPendingAssetRematerializesAfterTerminalAttemptCleanup()
    async throws {
        let diagnosticPrefix = "MR-UNDO-NATIVE asset-retry"
        print("\(diagnosticPrefix) body-entered")
        defer { print("\(diagnosticPrefix) body-exited") }
        print("\(diagnosticPrefix) fixture-open-started")
        let fixture = try await makeRealmAdapterFixture()
        fixture.adapter._testJournalForwardingTrace = { print("\($0) fixture=asset-retry") }
        defer { fixture.adapter._testJournalForwardingTrace = nil }
        print("\(diagnosticPrefix) fixture-open-completed")
        print("\(diagnosticPrefix) forced-setup-started")
        try await fixture.adapter._test_setup()
        let expectedData = Data("durable-asset-payload".utf8)
        let objectID = "asset-retry"
        let configuration = fixture.targetRealm.configuration
        try await Task { @RealmBackgroundActor in
            print("\(diagnosticPrefix) writer-transaction-started")
            try await RealmBackgroundActor.shared.write(configuration: configuration) { writer in
                let object = BigSyncTrackedObject(
                    id: objectID, createdAt: Date(), modifiedAt: Date(), explicitlyModifiedAt: nil
                )
                object.payload = expectedData
                writer.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }
        }.value
        let targetRealm = try XCTUnwrap(fixture.adapter.realmProvider?.targetReaderRealms?.first)
        print("\(diagnosticPrefix) reader-refresh-started")
        await targetRealm.asyncRefresh()
        // The live journal observer may already have forwarded this generation;
        // explicitly drain once more so the assertion is insensitive to that
        // scheduling race while still exercising the production boundary.
        print("\(diagnosticPrefix) journal-forward-started")
        _ = try await fixture.adapter._test_forwardPendingMutations(
            in: targetRealm
        )
        let recordName = BigSyncTrackedObject.className() + "." + objectID
        XCTAssertNotNil(
            targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )
        )
        let persistenceRealm = try XCTUnwrap(fixture.adapter.realmProvider?.persistenceRealm)
        persistenceRealm.refresh()
        XCTAssertNotNil(
            persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: recordName
            )
        )

        print("\(diagnosticPrefix) asset-materialization-started")
        let firstPreparedRecords = try await fixture.adapter.preparedRecordsToUpload(
            limit: 1,
            restrictedToEntityType: nil
        )
        let first = try XCTUnwrap(firstPreparedRecords.first)
        let firstGeneration = first.generation
        let firstAsset = try XCTUnwrap(first.record["payload"] as? CKAsset)
        let firstURL = try XCTUnwrap(firstAsset.fileURL)
        XCTAssertEqual(try Data(contentsOf: firstURL), expectedData)

        print("\(diagnosticPrefix) import-finalization-started")
        try await fixture.adapter.didFinishImport(progress: {
            print("\(diagnosticPrefix) progress \($0)")
        })
        print("\(diagnosticPrefix) import-finalization-completed")
        XCTAssertFalse(FileManager.default.fileExists(atPath: firstURL.path))

        print("\(diagnosticPrefix) asset-materialization-started")
        let retryPreparedRecords = try await fixture.adapter.preparedRecordsToUpload(
            limit: 1,
            restrictedToEntityType: nil
        )
        let retry = try XCTUnwrap(retryPreparedRecords.first)
        let retryAsset = try XCTUnwrap(retry.record["payload"] as? CKAsset)
        let retryURL = try XCTUnwrap(retryAsset.fileURL)
        XCTAssertEqual(retry.generation, firstGeneration)
        XCTAssertEqual(try Data(contentsOf: retryURL), expectedData)
    }

    @BigSyncBackgroundActor
    func testUnreadableInboundAssetRejectsChunkWithoutLocalMutation()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let localData = Data("local-value".utf8)
        let object = BigSyncTrackedObject(
            id: "missing-inbound-asset",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        object.payload = localData
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }

        let record = makeRecord(
            type: BigSyncTrackedObject.className(),
            id: object.id,
            zoneID: fixture.adapter.recordZoneID
        )
        let remoteDate = Date().addingTimeInterval(60)
        record["modifiedAt"] = remoteDate as CKRecordValue
        record["explicitlyModifiedAt"] = remoteDate as CKRecordValue
        let missingURL = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString)
        record["payload"] = CKAsset(fileURL: missingURL)

        do {
            _ = try await fixture.adapter.saveChanges(
                in: [record],
                forceSave: true
            )
            XCTFail("Expected unreadable CKAsset rejection")
        } catch is RealmSwiftRemoteRecordDecodingError {
            // Expected.
        }

        XCTAssertEqual(object.payload, localData)
        XCTAssertNil(
            fixture.persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: record.recordID.recordName
            )
        )
    }

    func testTrackingRealmPathIsNamespacedBeyondTheZoneName() {
        let zoneID = CKRecordZone.ID(
            zoneName: "shared-zone-name",
            ownerName: CKCurrentUserDefaultName
        )
        let first = DefaultRealmSwiftAdapterProvider.realmPath(
            appGroup: nil,
            zoneID: zoneID,
            persistenceNamespace: "container-a|sync-a|private"
        )
        let second = DefaultRealmSwiftAdapterProvider.realmPath(
            appGroup: nil,
            zoneID: zoneID,
            persistenceNamespace: "container-b|sync-a|private"
        )

        XCTAssertNotEqual(first, second)
        XCTAssertTrue(first.hasSuffix("-shared-zone-name.realm"))
        XCTAssertFalse(first.contains("container-a"))
    }

    @BigSyncBackgroundActor
    func testSynchronizationRequestDuringActiveRunSchedulesOneTailRun()
    async {
        let synchronizer = makeSynchronizer()
        synchronizer.addModelAdapter(FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "tail-run"),
            priorities: []
        ))
        synchronizer.syncing = true
        synchronizer.synchronizationDrainIsActive = true
        let firstAttemptID = synchronizer.synchronizationAttemptID

        synchronizer.beginSynchronization()
        synchronizer.beginSynchronization()
        XCTAssertTrue(synchronizer.synchronizationRequestedWhileRunning)

        await synchronizer.changesFinishedSynchronizing()

        XCTAssertTrue(synchronizer.syncing)
        XCTAssertFalse(synchronizer.synchronizationRequestedWhileRunning)
        XCTAssertNotEqual(
            synchronizer.synchronizationAttemptID,
            firstAttemptID
        )
        await synchronizer.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testAwaitableSynchronizationReturnsOnlyAtTerminalBoundary() async
    throws {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "awaitable-terminal"),
            priorities: []
        ))
        let synchronization = Task { @BigSyncBackgroundActor in
            try await synchronizer.synchronize()
        }
        for _ in 0..<1_000 where synchronizer.activeRunContext == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        XCTAssertNotNil(synchronizer.activeRunContext)
        synchronizer.synchronizationDrainDidImportChanges = true

        await synchronizer.changesFinishedSynchronizing()
        let result = try await synchronization.value
        let expectedAccountScope =
            try await synchronizer.cloudKitAccountScopeIdentifier()

        XCTAssertTrue(result.didImportChanges)
        XCTAssertNotNil(result.receipt)
        XCTAssertEqual(
            result.receipt?.accountScopeIdentifier,
            expectedAccountScope
        )
        XCTAssertFalse(synchronizer.syncing)
        await synchronizer.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testBlockedDomainPublicationWithholdsTerminalReceipt() async throws {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "blocked-publication"),
            priorities: []
        ))
        synchronizer.domainPrepublicationHandler = { context in
            XCTAssertTrue(synchronizer.syncing)
            XCTAssertTrue(synchronizer.synchronizationDrainIsActive)
            XCTAssertNotNil(synchronizer.activeRunContext)
            XCTAssertNil(synchronizer.activeReceiptAuthorizationID)
            return [.init(code: "test-blocker")]
        }
        let synchronization = Task { @BigSyncBackgroundActor in
            try await synchronizer.synchronize()
        }
        for _ in 0..<1_000 where synchronizer.activeRunContext == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        await synchronizer.changesFinishedSynchronizing()
        let result = try await synchronization.value

        XCTAssertNil(result.receipt)
        XCTAssertEqual(
            result.publicationState,
            .blocked([.init(code: "test-blocker")])
        )
        XCTAssertFalse(synchronizer.syncing)
        XCTAssertFalse(synchronizer.synchronizationDrainIsActive)
    }

    @BigSyncBackgroundActor
    func testPrepublicationMutationDrainsBeforeBlockedPublication()
    async throws {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        let adapter = FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "blocked-after-tail-drain"),
            priorities: []
        )
        synchronizer.addModelAdapter(adapter)
        synchronizer.domainPrepublicationHandler = { _ in
            adapter.domainHookInvocationCount += 1
            if adapter.domainHookInvocationCount == 1 {
                adapter.terminalPendingChanges = true
            }
            return [.init(code: "domain-blocker")]
        }
        let synchronization = Task { @BigSyncBackgroundActor in
            try await synchronizer.synchronize()
        }
        for _ in 0..<1_000 where synchronizer.activeRunContext == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        let firstAttemptID = synchronizer.synchronizationAttemptID

        await synchronizer.changesFinishedSynchronizing()

        XCTAssertTrue(synchronizer.syncing)
        XCTAssertTrue(synchronizer.synchronizationDrainIsActive)
        XCTAssertNotEqual(
            synchronizer.synchronizationAttemptID,
            firstAttemptID
        )
        XCTAssertNil(synchronizer.activeReceiptAuthorizationID)

        for _ in 0..<1_000 where synchronizer.activeRunContext?.attemptID
                != synchronizer.synchronizationAttemptID {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        XCTAssertEqual(
            synchronizer.activeRunContext?.attemptID,
            synchronizer.synchronizationAttemptID
        )

        adapter.terminalPendingChanges = false
        await synchronizer.changesFinishedSynchronizing()
        let result = try await synchronization.value

        XCTAssertEqual(adapter.domainHookInvocationCount, 2)
        XCTAssertNil(result.receipt)
        XCTAssertEqual(
            result.publicationState,
            .blocked([.init(code: "domain-blocker")])
        )
        XCTAssertFalse(synchronizer.syncing)
    }

    @BigSyncBackgroundActor
    func testPublicationCombinesDomainAndAdapterBlockers() async throws {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        let adapter = FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "combined-blockers"),
            priorities: []
        )
        adapter.semanticBlockers = [.init(code: "adapter-blocker")]
        synchronizer.addModelAdapter(adapter)
        synchronizer.domainPrepublicationHandler = { _ in
            [.init(code: "domain-blocker")]
        }
        let synchronization = Task { @BigSyncBackgroundActor in
            try await synchronizer.synchronize()
        }
        for _ in 0..<1_000 where synchronizer.activeRunContext == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }

        await synchronizer.changesFinishedSynchronizing()
        let result = try await synchronization.value

        XCTAssertNil(result.receipt)
        XCTAssertEqual(
            result.publicationState,
            .blocked([
                .init(code: "domain-blocker"),
                .init(code: "adapter-blocker"),
            ])
        )
    }

    @BigSyncBackgroundActor
    func testTerminalNotificationReentrancyStartsAnIndependentDrain() async
    throws {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "terminal-reentrancy"),
            priorities: []
        ))
        synchronizer.beginSynchronization()
        for _ in 0..<1_000 where synchronizer.activeRunContext == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        XCTAssertNotNil(synchronizer.activeRunContext)
        let firstAttemptID = synchronizer.synchronizationAttemptID
        let observation = TerminalCallbackObservation(synchronizer: synchronizer)
        NotificationCenter.default.addObserver(
            observation,
            selector: #selector(observation.synchronizerDidSynchronize(_:)),
            name: .SynchronizerDidSynchronize,
            object: synchronizer
        )
        defer { NotificationCenter.default.removeObserver(observation) }

        await synchronizer.changesFinishedSynchronizing()

        XCTAssertTrue(observation.sawCompletedDrain)
        XCTAssertTrue(synchronizer.syncing)
        XCTAssertTrue(synchronizer.synchronizationDrainIsActive)
        XCTAssertNotEqual(synchronizer.synchronizationAttemptID, firstAttemptID)
        await synchronizer.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testTerminalForwardingFailureWithholdsSynchronizationReceipt() async {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        let adapter = FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "terminal-forwarding-failure"),
            priorities: []
        )
        adapter.didFinishImportHandler = {
            throw TestSynchronizationError.terminalForwardingFailed
        }
        synchronizer.addModelAdapter(adapter)

        let synchronization = Task { @BigSyncBackgroundActor in
            try await synchronizer.synchronize()
        }
        for _ in 0..<1_000 where synchronizer.activeRunContext == nil {
            try? await Task.sleep(nanoseconds: 1_000_000)
        }

        await synchronizer.changesFinishedSynchronizing()

        do {
            _ = try await synchronization.value
            XCTFail("Expected final journal forwarding failure")
        } catch TestSynchronizationError.terminalForwardingFailed {
        } catch {
            XCTFail("Unexpected error: \(error)")
        }
        XCTAssertNil(synchronizer.activeReceiptAuthorizationID)
        XCTAssertFalse(synchronizer.syncing)
    }

    @BigSyncBackgroundActor
    func testPostCleanupJournalForwardingFailureWithholdsReceipt() async {
        // Review finding 2: the second forwarding boundary is the only call that
        // sees a mutation committed while cleanup was running.
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        let adapter = FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "post-cleanup-forwarding"),
            priorities: []
        )
        adapter.didFinishImportHandler = { [weak adapter] in
            if adapter?.didFinishImportCount == 2 {
                throw TestSynchronizationError.terminalForwardingFailed
            }
        }
        synchronizer.addModelAdapter(adapter)

        let synchronization = Task { @BigSyncBackgroundActor in
            try await synchronizer.synchronize()
        }
        for _ in 0..<1_000 where synchronizer.activeRunContext == nil {
            try? await Task.sleep(nanoseconds: 1_000_000)
        }

        await synchronizer.changesFinishedSynchronizing()

        do {
            _ = try await synchronization.value
            XCTFail("Expected post-cleanup journal forwarding failure")
        } catch TestSynchronizationError.terminalForwardingFailed {
        } catch {
            XCTFail("Unexpected error: \(error)")
        }
        XCTAssertGreaterThanOrEqual(adapter.didFinishImportCount, 2)
        XCTAssertTrue(adapter.events.contains("cleanUp"))
        XCTAssertNil(synchronizer.activeReceiptAuthorizationID)
        XCTAssertFalse(synchronizer.syncing)
    }

    @BigSyncBackgroundActor
    func testLocalWorkForwardedDuringTerminalFailureStartsOneTailDrain() async {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        let adapter = FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "failure-tail-local-work"),
            priorities: []
        )
        synchronizer.addModelAdapter(adapter)
        adapter.didFinishImportHandler = { [weak adapter] in
            await adapter?.modelAdapterDelegate?.hasChangesToUpload()
        }
        synchronizer.syncing = true
        synchronizer.synchronizationDrainIsActive = true
        let failedAttemptID = synchronizer.synchronizationAttemptID

        await synchronizer.failSynchronization(
            error: TestSynchronizationError.terminalForwardingFailed,
            for: failedAttemptID
        )

        XCTAssertNotEqual(synchronizer.synchronizationAttemptID, failedAttemptID)
        XCTAssertTrue(synchronizer.syncing)
        XCTAssertFalse(synchronizer.synchronizationRequestedWhileRunning)
        await synchronizer.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testPendingDatasetPortDoesNotStartDoomedTailDrain() async {
        let synchronizer = makeSynchronizer()
        let adapter = FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "pending-port-tail"),
            priorities: []
        )
        synchronizer.addModelAdapter(adapter)
        adapter.didFinishImportHandler = { [weak adapter] in
            await adapter?.modelAdapterDelegate?.hasChangesToUpload()
        }
        synchronizer.syncing = true
        synchronizer.synchronizationDrainIsActive = true
        let failedAttemptID = synchronizer.synchronizationAttemptID
        let requirement = BigSyncCloudAccountPortRequirement(
            transitionID: UUID(),
            bindingGenerationIdentifier: String(repeating: "f", count: 64),
            sourceAccountScopeIdentifier: "account-a",
            destinationAccountScopeIdentifier: "account-b",
            detectedAt: Date()
        )

        await synchronizer.failSynchronization(
            error: BigSyncCloudAccountPortError.required(requirement),
            for: failedAttemptID
        )

        XCTAssertEqual(synchronizer.synchronizationAttemptID, failedAttemptID)
        XCTAssertFalse(synchronizer.syncing)
        XCTAssertFalse(synchronizer.synchronizationRequestedWhileRunning)
    }

    func testCloudKitRetryBackoffNeverUndercutsServerRetryAfter() {
        XCTAssertEqual(
            CloudKitRetryBackoff.delay(
                serverMinimum: 120,
                consecutiveFailures: 1,
                randomUnit: 0
            ),
            120
        )
        XCTAssertGreaterThanOrEqual(
            CloudKitRetryBackoff.delay(
                serverMinimum: 120,
                consecutiveFailures: 20,
                randomUnit: 1
            ),
            120
        )
    }

    func testRetrySleepChunksHugeFiniteServerDelayWithoutOverflow() {
        let directConversionLimit = Double(UInt64.max) / 1_000_000_000
        let hugeDelay = max(
            directConversionLimit * 2,
            Double.greatestFiniteMagnitude
        )

        XCTAssertEqual(
            BigSyncRetrySleep.nextChunkNanoseconds(
                remainingSeconds: hugeDelay
            ),
            3_600_000_000_000
        )
    }

    func testRetrySleepChunksInfiniteDelayConservatively() {
        XCTAssertEqual(
            BigSyncRetrySleep.nextChunkNanoseconds(
                remainingSeconds: .infinity
            ),
            3_600_000_000_000
        )
    }

    func testRetrySleepPreservesOrdinaryAndFractionalMinimums() {
        XCTAssertEqual(
            BigSyncRetrySleep.nextChunkNanoseconds(
                remainingSeconds: 1
            ),
            1_000_000_000
        )
        XCTAssertEqual(
            BigSyncRetrySleep.nextChunkNanoseconds(
                remainingSeconds: 0.000_000_000_1
            ),
            1,
            "Fractional nanoseconds must round upward, never shorten the retry minimum"
        )
        XCTAssertEqual(
            BigSyncRetrySleep.nextChunkNanoseconds(
                remainingSeconds: BigSyncRetrySleep.maximumChunkSeconds
            ),
            3_600_000_000_000
        )
    }

    func testRetrySleepRejectsNonpositiveOrNaNChunks() {
        XCTAssertNil(
            BigSyncRetrySleep.nextChunkNanoseconds(
                remainingSeconds: 0
            )
        )
        XCTAssertNil(
            BigSyncRetrySleep.nextChunkNanoseconds(
                remainingSeconds: -1
            )
        )
        XCTAssertNil(
            BigSyncRetrySleep.nextChunkNanoseconds(
                remainingSeconds: .nan
            )
        )
    }

    func testHugeRetrySleepSuspendsAndRemainsCancellable() async {
        let task = Task {
            try await BigSyncRetrySleep.sleep(
                for: Double.greatestFiniteMagnitude
            )
        }
        await Task.yield()
        task.cancel()

        do {
            try await task.value
            XCTFail("Cancelling a huge retry sleep must terminate it")
        } catch is CancellationError {
            // Expected: huge finite delays are chunked, not overflow-converted.
        } catch {
            XCTFail("Unexpected retry sleep error: \(error)")
        }
    }

    @BigSyncBackgroundActor
    func testHugePersistedRetryDeadlineIsCancellableWithoutOverflow() async {
        let store = DictionaryKeyValueStore()
        let database = FakeCloudKitDatabase()
        let sync = CloudKitSynchronizer(
            identifier: "huge-retry-" + UUID().uuidString,
            containerIdentifier: "iCloud.test",
            database: database,
            recordZoneID: CloudKitSynchronizer.defaultCustomZoneID,
            keyValueStore: store,
            accountIdentifierProvider: { database.accountIdentifier },
            logger: Logger(label: "BigSyncKitTests")
        )
        let context = CloudKitSynchronizer.RunContext(
            attemptID: sync.synchronizationAttemptID,
            runID: sync.synchronizationRunID,
            accountIdentifier: "test-account",
            accountScopeIdentifier: "test-account-scope"
        )
        sync.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
        sync.activeRunContext = context
        sync.persistTransientRetryState(
            context: context,
            notBefore: Date().addingTimeInterval(
                Double.greatestFiniteMagnitude
            ),
            consecutiveFailures: 1
        )

        let task = Task { @BigSyncBackgroundActor in
            try await sync.waitForPersistedTransientRetryIfNeeded(
                context: context
            )
        }
        await Task.yield()
        task.cancel()

        do {
            try await task.value
            XCTFail("Cancelling a restored huge retry sleep must terminate it")
        } catch is CancellationError {
            // Expected.
        } catch {
            XCTFail("Unexpected restored retry error: \(error)")
        }
    }

    func testCloudKitRetryBackoffGrowsAndCapsWithoutServerDirection() {
        XCTAssertEqual(
            CloudKitRetryBackoff.delay(
                serverMinimum: nil,
                consecutiveFailures: 1
            ),
            5
        )
        XCTAssertEqual(
            CloudKitRetryBackoff.delay(
                serverMinimum: nil,
                consecutiveFailures: 2
            ),
            10
        )
        XCTAssertEqual(
            CloudKitRetryBackoff.delay(
                serverMinimum: nil,
                consecutiveFailures: 99
            ),
            300
        )
    }

    @BigSyncBackgroundActor
    func testTransientRetryDeadlinePersistsAndIsAccountScoped() async throws {
        let store = DictionaryKeyValueStore()
        let database = FakeCloudKitDatabase()
        let identifier = "retry-state-\(UUID().uuidString)"
        func make() -> CloudKitSynchronizer {
            CloudKitSynchronizer(
                identifier: identifier,
                containerIdentifier: "iCloud.test",
                database: database,
                recordZoneID: CloudKitSynchronizer.defaultCustomZoneID,
                keyValueStore: store,
                accountIdentifierProvider: { database.accountIdentifier },
                logger: Logger(label: "BigSyncKitTests")
            )
        }
        let first = make()
        let notBefore = Date().addingTimeInterval(600)
        let context = CloudKitSynchronizer.RunContext(
            attemptID: UUID(),
            runID: UUID(),
            accountIdentifier: "test-account",
            accountScopeIdentifier: "scope-a"
        )
        first.persistTransientRetryState(
            context: context,
            notBefore: notBefore,
            consecutiveFailures: 3
        )

        let relaunched = make()
        let persistedNotBefore = try XCTUnwrap(
            relaunched._test_persistedTransientRetryNotBefore(
                accountScopeIdentifier: "scope-a"
            )
        )
        XCTAssertEqual(
            persistedNotBefore.timeIntervalSince1970,
            notBefore.timeIntervalSince1970,
            accuracy: 0.001
        )

        let otherAccount = CloudKitSynchronizer.RunContext(
            attemptID: relaunched.synchronizationAttemptID,
            runID: relaunched.synchronizationRunID,
            accountIdentifier: "other-account",
            accountScopeIdentifier: "scope-b"
        )
        relaunched.accountScopeAuthorityFence.clear()
        relaunched.activeRunContext = otherAccount
        try await relaunched.waitForPersistedTransientRetryIfNeeded(
            context: otherAccount
        )
        XCTAssertNil(
            relaunched._test_persistedTransientRetryNotBefore(
                accountScopeIdentifier: "scope-a"
            )
        )
    }

    @BigSyncBackgroundActor
    func testCompletedSynchronizationResetsTransientRetryBackoff() async {
        let synchronizer = makeSynchronizer()
        synchronizer.syncing = true
        synchronizer.synchronizationDrainIsActive = true
        synchronizer.consecutiveTransientCloudKitFailures = 4
        synchronizer.accountScopeAuthorityFence.clear() // Controlled fixture starts with validated authority.
        synchronizer.activeRunContext = CloudKitSynchronizer.RunContext(
            attemptID: synchronizer.synchronizationAttemptID,
            runID: synchronizer.synchronizationRunID,
            accountIdentifier: "test-account",
            accountScopeIdentifier: "test-account-scope"
        )

        await synchronizer.changesFinishedSynchronizing()

        XCTAssertEqual(synchronizer.consecutiveTransientCloudKitFailures, 0)
    }

    @BigSyncBackgroundActor
    func testServerDirectedRetryIsScheduledNoEarlierThanCloudKitMinimumAndCancellationClearsIt() async {
        let synchronizer = makeSynchronizer()
        synchronizer.syncing = true
        let startedAt = Date()
        await synchronizer.failSynchronization(
            error: CKError(
                .requestRateLimited,
                userInfo: [CKErrorRetryAfterKey: 1.0]
            ),
            for: synchronizer.synchronizationAttemptID
        )

        XCTAssertGreaterThanOrEqual(
            synchronizer.retrySleepUntil ?? .distantPast,
            startedAt.addingTimeInterval(1)
        )
        XCTAssertEqual(synchronizer.consecutiveTransientCloudKitFailures, 1)

        await synchronizer.cancelSynchronizationAndWait()

        XCTAssertNil(synchronizer.retrySleepUntil)
        XCTAssertEqual(synchronizer.consecutiveTransientCloudKitFailures, 0)
    }

    @BigSyncBackgroundActor
    func testTerminalPendingStateSchedulesTailRunAndWithholdsReceipt() async {
        // Zero newly-forwarded journal rows do not prove the adapter is empty.
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        let adapter = FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "terminal-pending-state"),
            priorities: []
        )
        adapter.didFinishImportHandler = { [weak adapter] in
            if adapter?.didFinishImportCount == 2 {
                adapter?.terminalPendingChanges = true
            }
        }
        synchronizer.addModelAdapter(adapter)
        synchronizer.syncing = true
        synchronizer.synchronizationDrainIsActive = true
        let firstAttemptID = synchronizer.synchronizationAttemptID

        await synchronizer.changesFinishedSynchronizing()

        XCTAssertEqual(adapter.didFinishImportCount, 2)
        XCTAssertTrue(adapter.events.contains("terminalPendingState"))
        XCTAssertTrue(synchronizer.syncing)
        XCTAssertNotEqual(synchronizer.synchronizationAttemptID, firstAttemptID)
        XCTAssertNil(synchronizer.activeReceiptAuthorizationID)
        await synchronizer.cancelSynchronizationAndWait()
    }

    @BigSyncBackgroundActor
    func testDeletedZoneIsTerminalBeforeProviderCanResetTracking() async {
        let database = FakeCloudKitDatabase()
        database.databaseDeletedZoneIDs = [
            CKRecordZone.ID(zoneName: "deleted-zone")
        ]
        let deletedZoneID = CKRecordZone.ID(zoneName: "deleted-zone")
        let synchronizer = CloudKitSynchronizer(
            identifier: "deleted-zone-reset-failure",
            containerIdentifier: "iCloud.test",
            database: database,
            recordZoneID: deletedZoneID,
            keyValueStore: DictionaryKeyValueStore(),
            accountIdentifierProvider: { "test-account" },
            accountStatusProvider: { .available },
            logger: Logger(label: "BigSyncKitTests")
        )
#if DEBUG
        synchronizer._allowRecordZoneRebindingForTesting()
#endif
        synchronizer.addModelAdapter(FakeModelAdapter(
            zoneID: deletedZoneID,
            priorities: []
        ))

        do {
            _ = try await synchronizer.synchronize()
            XCTFail("Expected deleted zone to become terminal")
        } catch ChangeFeedMigrationError.establishedZoneUnavailable(
            let zoneID,
            let kind
        ) {
            XCTAssertEqual(zoneID.zoneName, "deleted-zone")
            XCTAssertEqual(kind, .deleted)
        } catch {
            XCTFail("Unexpected error: \(error)")
        }
        XCTAssertNil(synchronizer.storedDatabaseToken)
    }

    @BigSyncBackgroundActor
    func testUnrelatedDatabaseZoneDeletionNeverAffectsSoleAdapter()
    async throws {
        let configuredZoneID = CKRecordZone.ID(
            zoneName: "configured-private-zone"
        )
        let unrelatedZoneID = CKRecordZone.ID(
            zoneName: "unrelated-private-zone"
        )
        let database = FakeCloudKitDatabase()
        database.databaseDeletedZoneIDs = [unrelatedZoneID]
        database.completesEmptyZoneChangeOperation = true
        let synchronizer = CloudKitSynchronizer(
            identifier: UUID().uuidString,
            containerIdentifier: "iCloud.test",
            database: database,
            recordZoneID: configuredZoneID,
            keyValueStore: DictionaryKeyValueStore(),
            accountIdentifierProvider: { "test-account" },
            accountStatusProvider: { .available },
            logger: Logger(label: "BigSyncKitTests")
        )
#if DEBUG
        synchronizer._allowRecordZoneRebindingForTesting()
#endif
        synchronizer.addModelAdapter(FakeModelAdapter(
            zoneID: configuredZoneID,
            priorities: []
        ))

        let result = try await synchronizer.synchronize()

        XCTAssertNotNil(result.receipt)
        XCTAssertFalse(try synchronizer.configuredZoneIsTerminal(configuredZoneID))
    }

    @BigSyncBackgroundActor
    func testAccountSwitchDuringCleanupPreventsSuccessfulReceipt() async
    throws {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(
            database: database,
            accountIdentifierProvider: { database.accountIdentifier }
        )
        let adapter = FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "cleanup-zone"),
            priorities: []
        )
        adapter.cleanUpHandler = {
            database.accountIdentifier = "different-account"
        }
        synchronizer.addModelAdapter(adapter)
        let synchronization = Task { @BigSyncBackgroundActor in
            try await synchronizer.synchronize()
        }
        for _ in 0..<1_000 where synchronizer.activeRunContext == nil {
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        XCTAssertNotNil(synchronizer.activeRunContext)

        await synchronizer.changesFinishedSynchronizing()

        do {
            _ = try await synchronization.value
            XCTFail("Expected account switch to fail terminal cleanup")
        } catch OneOffRecordZoneResetError.cloudKitAccountChanged {
        } catch {
            XCTFail("Unexpected error: \(error)")
        }
        XCTAssertTrue(adapter.events.contains("cleanUp"))
        XCTAssertFalse(synchronizer.syncing)
    }

    @BigSyncBackgroundActor
    func testAccountSwitchBeforeDeletedZonePublicationSkipsDelegateNotification()
    async {
        final class RecordingDelegate: CloudKitSynchronizerDelegate {
            private(set) var deletedZoneCount = 0
            func synchronizerWillFetchChanges(
                _ synchronizer: CloudKitSynchronizer,
                in recordZone: CKRecordZone.ID
            ) {}
            func synchronizerWillUploadChanges(
                _ synchronizer: CloudKitSynchronizer,
                to recordZone: CKRecordZone.ID
            ) {}
            func synchronizerDidSync(_ synchronizer: CloudKitSynchronizer) {}
            func synchronizerDidfailToSync(
                _ synchronizer: CloudKitSynchronizer,
                error: Error
            ) {}
            func synchronizer(
                _ synchronizer: CloudKitSynchronizer,
                zoneIDWasDeleted zoneID: CKRecordZone.ID
            ) {
                deletedZoneCount += 1
            }
        }

        let database = FakeCloudKitDatabase()
        database.databaseDeletedZoneIDs = [
            CKRecordZone.ID(zoneName: "stale-deleted-zone")
        ]
        database.accountIdentifierAfterNextDatabaseChangesFetch = "account-b"
        let delegate = RecordingDelegate()
        let staleDeletedZoneID = CKRecordZone.ID(
            zoneName: "stale-deleted-zone"
        )
        let synchronizer = CloudKitSynchronizer(
            identifier: UUID().uuidString,
            containerIdentifier: "iCloud.test",
            database: database,
            recordZoneID: staleDeletedZoneID,
            keyValueStore: DictionaryKeyValueStore(),
            accountIdentifierProvider: { database.accountIdentifier },
            accountStatusProvider: { .available },
            logger: Logger(label: "BigSyncKitTests")
        )
#if DEBUG
        synchronizer._allowRecordZoneRebindingForTesting()
#endif
        synchronizer.delegate = delegate
        synchronizer.addModelAdapter(FakeModelAdapter(
            zoneID: staleDeletedZoneID,
            priorities: []
        ))

        // Review finding 4: the account check runs inside a callback-owned Task.
        // Bound the assertion so a discarded thrown error is reported as a hang.
        let finished = expectation(description: "stale callback failed the run")
        var didComplete = false
        var observedError: Error?
        let synchronization = Task { @BigSyncBackgroundActor in
            defer {
                didComplete = true
                finished.fulfill()
            }
            do {
                _ = try await synchronizer.synchronize()
            } catch {
                observedError = error
            }
        }
        await fulfillment(of: [finished], timeout: 5)
        guard didComplete else {
            synchronization.cancel()
            await synchronizer.cancelSynchronizationAndWait()
            XCTFail("Stale database callback abandoned the synchronization run")
            return
        }
        guard let resetError = observedError as? OneOffRecordZoneResetError else {
            if let observedError {
                XCTFail("Unexpected error: \(observedError)")
            } else {
                XCTFail("Expected account replacement to fail the stale callback")
            }
            return
        }
        guard case .cloudKitAccountChanged = resetError else {
            XCTFail("Unexpected reset error: \(resetError)")
            return
        }
        XCTAssertEqual(delegate.deletedZoneCount, 0)
    }

    @BigSyncBackgroundActor
    func testAccountSwitchDuringUploadPreparationSkipsCloudKitMutation()
    async {
        // Review finding 3: adapter preparation can suspend after the run's last
        // account check. The mutating CloudKit operation must perform its own
        // final preflight.
        let database = FakeCloudKitDatabase()
        let zoneID = CKRecordZone.ID(
            zoneName: "upload-account-preflight",
            ownerName: CKCurrentUserDefaultName
        )
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: [],
            uploadedByEntity: [
                "Item": [makeRecord(type: "Item", id: "1", zoneID: zoneID)]
            ]
        )
        adapter.recordsToUploadHandler = {
            database.accountIdentifier = "account-b"
        }
        let synchronizer = makeSynchronizer(
            database: database,
            accountIdentifierProvider: { database.accountIdentifier }
        )
        synchronizer.addModelAdapter(adapter)

        do {
            _ = try await synchronizer.synchronize()
            XCTFail("Expected account replacement before upload")
        } catch OneOffRecordZoneResetError.cloudKitAccountChanged {
        } catch {
            XCTFail("Unexpected error: \(error)")
        }
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
    }

    @BigSyncBackgroundActor
    func testAccountSwitchInUploadCallbackFailsRunInsteadOfHanging() async {
        // Review finding 4: CloudKit can complete after the account changes. The
        // callback's final validation must resolve the awaiting upload bridge.
        let database = FakeCloudKitDatabase()
        database.accountIdentifierAfterNextModifyRecords = "account-b"
        let zoneID = CKRecordZone.ID(
            zoneName: "upload-callback-account-switch",
            ownerName: CKCurrentUserDefaultName
        )
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: [],
            uploadedByEntity: [
                "Item": [makeRecord(type: "Item", id: "1", zoneID: zoneID)]
            ]
        )
        let synchronizer = makeSynchronizer(
            database: database,
            accountIdentifierProvider: { database.accountIdentifier }
        )
        synchronizer.addModelAdapter(adapter)

        let finished = expectation(description: "upload callback failed the run")
        var didComplete = false
        var observedError: Error?
        let synchronization = Task { @BigSyncBackgroundActor in
            defer {
                didComplete = true
                finished.fulfill()
            }
            do {
                _ = try await synchronizer.synchronize()
            } catch {
                observedError = error
            }
        }
        await fulfillment(of: [finished], timeout: 5)
        guard didComplete else {
            synchronization.cancel()
            await synchronizer.cancelSynchronizationAndWait()
            XCTFail("Upload callback abandoned the synchronization run")
            return
        }
        guard let resetError = observedError as? OneOffRecordZoneResetError else {
            if let observedError {
                XCTFail("Unexpected error: \(observedError)")
            } else {
                XCTFail("Expected account replacement during upload callback")
            }
            return
        }
        guard case .cloudKitAccountChanged = resetError else {
            XCTFail("Unexpected reset error: \(resetError)")
            return
        }
        XCTAssertEqual(database.modifyRecordsOperationCount, 1)
        XCTAssertFalse(adapter.events.contains { $0.hasPrefix("didUpload:") },
            "A callback for the replaced account cannot acknowledge an upload")
        XCTAssertFalse(synchronizer.synchronizationDrainIsActive)
        XCTAssertFalse(synchronizer.syncing)
    }

    @BigSyncBackgroundActor
    func testCancellingStalledAsyncRecordMutationReleasesSynchronization()
    async {
        let database = FakeCloudKitDatabase()
        database.completesModifyOperations = false
        let zoneID = CKRecordZone.ID(
            zoneName: "stalled-async-record-mutation",
            ownerName: CKCurrentUserDefaultName
        )
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: [],
            uploadedByEntity: [
                "Item": [makeRecord(type: "Item", id: "1", zoneID: zoneID)]
            ]
        )
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(adapter)

        let synchronization = Task { @BigSyncBackgroundActor in
            try await synchronizer.synchronize()
        }
        for _ in 0..<5_000 where database.modifyRecordsOperationCount == 0 {
            try? await Task.sleep(nanoseconds: 1_000_000)
        }
        XCTAssertEqual(database.modifyRecordsOperationCount, 1)

        await synchronizer.cancelSynchronizationAndWait()
        do {
            _ = try await synchronization.value
            XCTFail("Expected cancellation while the record mutation was stalled")
        } catch is CancellationError {
            // Expected: the async CloudKit mutation belongs to the cancelled
            // synchronization task and cannot publish a stale acknowledgement.
        } catch {
            XCTFail("Unexpected error: \(error)")
        }

        XCTAssertFalse(
            adapter.events.contains(where: { $0.hasPrefix("didUpload:") })
        )
        XCTAssertFalse(synchronizer.syncing)
    }

    @BigSyncBackgroundActor
    func testAccountSwitchInDeletionCallbackFailsRunInsteadOfHanging() async {
        // Review finding 4: the deletion callback has the same unstructured-task
        // boundary as uploads and must resolve its awaiting attempt on failure.
        let database = FakeCloudKitDatabase()
        database.accountIdentifierAfterNextModifyRecords = "account-b"
        let zoneID = CKRecordZone.ID(
            zoneName: "deletion-callback-account-switch",
            ownerName: CKCurrentUserDefaultName
        )
        let recordID = CKRecord.ID(
            recordName: "Item.1",
            zoneID: zoneID
        )
        let adapter = FakeModelAdapter(
            zoneID: zoneID,
            priorities: [],
            deletedByEntity: ["Item": [recordID]]
        )
        let synchronizer = makeSynchronizer(
            database: database,
            accountIdentifierProvider: { database.accountIdentifier }
        )
        synchronizer.addModelAdapter(adapter)

        let finished = expectation(
            description: "deletion callback failed the run"
        )
        var didComplete = false
        var observedError: Error?
        let synchronization = Task { @BigSyncBackgroundActor in
            defer {
                didComplete = true
                finished.fulfill()
            }
            do {
                _ = try await synchronizer.synchronize()
            } catch {
                observedError = error
            }
        }
        await fulfillment(of: [finished], timeout: 5)
        guard didComplete else {
            synchronization.cancel()
            await synchronizer.cancelSynchronizationAndWait()
            XCTFail("Deletion callback abandoned the synchronization run")
            return
        }
        guard let resetError = observedError as? OneOffRecordZoneResetError else {
            if let observedError {
                XCTFail("Unexpected error: \(observedError)")
            } else {
                XCTFail("Expected account replacement during deletion callback")
            }
            return
        }
        guard case .cloudKitAccountChanged = resetError else {
            XCTFail("Unexpected reset error: \(resetError)")
            return
        }
        XCTAssertEqual(database.modifyRecordsOperationCount, 1)
        XCTAssertFalse(adapter.events.contains { $0.hasPrefix("didDelete:") },
            "A callback for the replaced account cannot acknowledge a deletion")
        XCTAssertFalse(synchronizer.synchronizationDrainIsActive)
        XCTAssertFalse(synchronizer.syncing)
    }

    @BigSyncBackgroundActor
    func testCancellationBarrierResumesAwaitingSynchronization() async {
        let database = FakeCloudKitDatabase()
        database.completesFetchDatabaseChanges = false
        let synchronizer = makeSynchronizer(database: database)
        synchronizer.addModelAdapter(FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "cancellation-barrier"),
            priorities: []
        ))
        let synchronization = Task { @BigSyncBackgroundActor in
            try await synchronizer.synchronize()
        }
        for _ in 0..<1_000 where !synchronizer.syncing {
            try? await Task.sleep(nanoseconds: 1_000_000)
        }

        await synchronizer.cancelSynchronizationAndWait()

        do {
            _ = try await synchronization.value
            XCTFail("Expected synchronization cancellation")
        } catch is CancellationError {
        } catch {
            XCTFail("Unexpected error: \(error)")
        }
        XCTAssertFalse(synchronizer.syncing)
    }

    @BigSyncBackgroundActor
    func testPublicCacheResetCannotBypassCancellationBarrier() async throws {
        let database = FakeCloudKitDatabase()
        // This scenario needs synchronization to reach the terminal import
        // barrier before reset is requested.  The fake database deliberately
        // leaves an empty zone-change operation open unless a test opts into
        // its completion, so the barrier test must close that operation here.
        database.completesEmptyZoneChangeOperation = true
        let synchronizer = makeSynchronizer(database: database)
        let gate = AsyncGate()
        let enteredTerminalImport = expectation(
            description: "terminal import entered"
        )
        let adapter = FakeModelAdapter(
            zoneID: CKRecordZone.ID(zoneName: "public-reset-barrier"),
            priorities: []
        )
        adapter.didFinishImportHandler = {
            enteredTerminalImport.fulfill()
            await gate.wait()
        }
        synchronizer.addModelAdapter(adapter)
        let synchronization = Task { @BigSyncBackgroundActor in
            try await synchronizer.synchronize()
        }
        await fulfillment(of: [enteredTerminalImport], timeout: 5)

        let reset = Task { @BigSyncBackgroundActor in
            try await synchronizer.resetSyncCaches(
                cancelSynchronization: false,
                includingAdapters: true
            )
        }
        try await Task.sleep(nanoseconds: 100_000_000)
        XCTAssertFalse(adapter.events.contains("resetSyncCaches"))

        await gate.open()
        try await reset.value
        XCTAssertTrue(adapter.events.contains("resetSyncCaches"))
        do {
            _ = try await synchronization.value
            XCTFail("Expected synchronization cancellation")
        } catch is CancellationError {
        } catch {
            XCTFail("Unexpected error: \(error)")
        }
    }

    @BigSyncBackgroundActor
    func testRestoredBackupUsesProvenanceMigrationAndDoesNotResurrectMissingServerRecord()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let store = DictionaryKeyValueStore()
        let identifier = "restore-provenance-\(UUID().uuidString)"
        let installedBase = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let restoredBase = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let targetObject = BigSyncTrackedObject(
            id: "server-deleted-after-backup",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        let recordName = BigSyncTrackedObject.className() + "." + targetObject.id
        let copiedOutboxObject = BigSyncTrackedObject(
            id: "acknowledged-after-backup",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        copiedOutboxObject.tags.append("historical-edit")
        let copiedOutboxRecordName = BigSyncTrackedObject.className()
            + "." + copiedOutboxObject.id
        let copiedGeneration = "copied-backup-generation"
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(targetObject)
            fixture.targetRealm.add(copiedOutboxObject)
            fixture.targetRealm.add(BigSyncPendingMutation(
                recordName: copiedOutboxRecordName,
                entityType: BigSyncTrackedObject.className(),
                objectIdentifier: copiedOutboxObject.id,
                generation: copiedGeneration,
                changedAt: .distantFuture
            ))
        }
        try await fixture.persistenceRealm.asyncWrite {
            fixture.persistenceRealm.add(SyncedEntity(
                entityType: BigSyncTrackedObject.className(),
                identifier: recordName,
                state: SyncedEntityState.synced.rawValue
            ))
            let copiedTracking = SyncedEntity(
                entityType: BigSyncTrackedObject.className(),
                identifier: copiedOutboxRecordName,
                state: SyncedEntityState.changed.rawValue
            )
            copiedTracking.pendingGeneration = copiedGeneration
            fixture.persistenceRealm.add(copiedTracking)
        }

        // The installed client writes the backed-up marker and an excluded
        // sentinel. The restored client sees the marker in the same store but
        // no sentinel in its restored filesystem root.
        let installed = makeSynchronizer(
            database: database,
            keyValueStore: store,
            identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID,
            backupDetectionBaseURL: installedBase
        )
        let installedSentinel = BackupDetection.defaultSentinelURL(
            namespace: installed.durableStateNamespace,
            sharedBaseURL: installedBase
        )
        let restoredSentinel = BackupDetection.defaultSentinelURL(
            namespace: installed.durableStateNamespace,
            sharedBaseURL: restoredBase
        )
        let restoredMarker = BackupDetection.markerURL(
            sentinelURL: restoredSentinel
        )
        try FileManager.default.createDirectory(
            at: restoredMarker.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )
        try FileManager.default.copyItem(
            at: BackupDetection.markerURL(sentinelURL: installedSentinel),
            to: restoredMarker
        )
        let restored = makeSynchronizer(
            database: database,
            keyValueStore: store,
            identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID,
            backupDetectionBaseURL: restoredBase
        )
        let scope = CloudKitSynchronizer.accountScopeIdentifier(
            for: database.accountIdentifier
        )
        try restored.markConfiguredZoneTerminal(
            fixture.adapter.recordZoneID,
            kind: .purged,
            accountScopeIdentifier: scope
        )
        restored.persistTransientRetryState(
            context: .init(
                attemptID: UUID(),
                runID: UUID(),
                accountIdentifier: database.accountIdentifier,
                accountScopeIdentifier: scope
            ),
            notBefore: Date().addingTimeInterval(600),
            consecutiveFailures: 2
        )
        restored.addModelAdapter(fixture.adapter)

        let result = try await restored.synchronize()

        XCTAssertNotNil(result.receipt)
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
        XCTAssertNotNil(fixture.targetRealm.object(
            ofType: BigSyncTrackedObject.self,
            forPrimaryKey: targetObject.id
        ))
        XCTAssertNotNil(fixture.targetRealm.object(
            ofType: BigSyncTrackedObject.self,
            forPrimaryKey: copiedOutboxObject.id
        ))
        XCTAssertNil(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: copiedOutboxRecordName
        ))
        XCTAssertNil(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: recordName
        ))
        XCTAssertNil(fixture.persistenceRealm.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: copiedOutboxRecordName
        ))
        XCTAssertNil(restored._test_persistedTransientRetryNotBefore(
            accountScopeIdentifier: scope
        ))
        XCTAssertFalse(BackupDetection.restoreResetIsRequired(
            namespace: restored.durableStateNamespace,
            sharedSentinelBaseURL: restoredBase
        ))
    }

    @BigSyncBackgroundActor
    func testBackupDetectionRetryInvalidatesAuthorityBeforeCloudKitWork()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let store = DictionaryKeyValueStore()
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let identifier = "restore-retry-authority-\(UUID().uuidString)"
        let installedBase = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let restoredBase = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)

        let installed = makeSynchronizer(
            database: database,
            keyValueStore: store,
            identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID,
            backupDetectionBaseURL: installedBase
        )
        try await installed._test_validateSynchronizationAccount()
        let copiedLease = try XCTUnwrap(installed.accountScopeLease())
        let installedSentinel = BackupDetection.defaultSentinelURL(
            namespace: installed.durableStateNamespace,
            sharedBaseURL: installedBase
        )
        let restoredSentinel = BackupDetection.defaultSentinelURL(
            namespace: installed.durableStateNamespace,
            sharedBaseURL: restoredBase
        )
        let restoredMarker = BackupDetection.markerURL(
            sentinelURL: restoredSentinel
        )
        try FileManager.default.createDirectory(
            at: restoredMarker.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )
        try FileManager.default.copyItem(
            at: BackupDetection.markerURL(sentinelURL: installedSentinel),
            to: restoredMarker
        )

        let restored = makeSynchronizer(
            database: database,
            keyValueStore: store,
            identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID,
            backupDetectionBaseURL: restoredBase
        )
        // Construction-time restore detection now revokes the copied lease
        // immediately. A later retry must keep authority unavailable before
        // entering the application-domain invalidation handler.
        XCTAssertNil(try restored.accountScopeLease())
        restored._test_requireBackupDetectionRetry(
            TestSynchronizationError.backupDetectionFailed
        )
        let barrierRecorder = RestoreAuthorityBarrierRecorder(
            failuresRemaining: 1
        )
        restored.accountScopeInvalidationHandler = { reason in
            let leaseWasInvalidated: Bool
            do {
                leaseWasInvalidated = try restored.accountScopeLease() == nil
            } catch {
                leaseWasInvalidated = false
            }
            let operationCount = database.databaseChangeFetchCount
                + database.recordZoneChangeFetchCount
                + database.modifyRecordsOperationCount
                + database.recordZoneFetchCount
                + database.savedZoneCount
                + database.subscriptionFetchCount
                + database.modifySubscriptionOperationCount
            try await barrierRecorder.record(
                reason: reason,
                leaseWasInvalidated: leaseWasInvalidated,
                cloudKitOperationCount: operationCount
            )
        }
        restored.addModelAdapter(fixture.adapter)

        do {
            _ = try await restored.synchronize()
            XCTFail("Expected restore-domain invalidation to fail closed")
        } catch TestSynchronizationError.accountScopeInvalidationFailed {
        }
        XCTAssertNil(try restored.accountScopeLease())
        XCTAssertEqual(database.databaseChangeFetchCount, 0)
        XCTAssertEqual(database.recordZoneChangeFetchCount, 0)
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
        XCTAssertEqual(database.recordZoneFetchCount, 0)
        XCTAssertEqual(database.savedZoneCount, 0)
        XCTAssertEqual(database.subscriptionFetchCount, 0)
        XCTAssertEqual(database.modifySubscriptionOperationCount, 0)
        XCTAssertTrue(BackupDetection.restoreResetIsRequired(
            namespace: restored.durableStateNamespace,
            sharedSentinelBaseURL: restoredBase
        ))

        let result = try await restored.synchronize()

        XCTAssertNotNil(result.receipt)
        let barrierEvents = await barrierRecorder.snapshot()
        XCTAssertEqual(
            barrierEvents,
            Array(repeating: .init(
                reason: .restoreDetected,
                leaseWasInvalidated: true,
                cloudKitOperationCount: 0
            ), count: 2)
        )
        let freshLease = try XCTUnwrap(restored.accountScopeLease())
        XCTAssertEqual(
            freshLease.invalidationGeneration,
            copiedLease.invalidationGeneration + 1
        )
        XCTAssertNoThrow(try restored.validateAccountScopeLease(freshLease))
        XCTAssertThrowsError(
            try restored.validateAccountScopeLease(copiedLease)
        ) { error in
            XCTAssertEqual(
                error as? BigSyncAccountScopeLeaseError,
                .stale
            )
        }
    }

    @BigSyncBackgroundActor
    func testRestoredBackupKeepsAndUploadsMutationCreatedByCurrentProcess()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let store = DictionaryKeyValueStore()
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let identifier = "restore-current-mutation-\(UUID().uuidString)"
        let installedBase = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let restoredBase = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)

        let installed = makeSynchronizer(
            database: database,
            keyValueStore: store,
            identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID,
            backupDetectionBaseURL: installedBase
        )
        let installedSentinel = BackupDetection.defaultSentinelURL(
            namespace: installed.durableStateNamespace,
            sharedBaseURL: installedBase
        )
        let restoredSentinel = BackupDetection.defaultSentinelURL(
            namespace: installed.durableStateNamespace,
            sharedBaseURL: restoredBase
        )
        let restoredMarker = BackupDetection.markerURL(
            sentinelURL: restoredSentinel
        )
        try FileManager.default.createDirectory(
            at: restoredMarker.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )
        try FileManager.default.copyItem(
            at: BackupDetection.markerURL(sentinelURL: installedSentinel),
            to: restoredMarker
        )

        // This edit happened after the restored process launched. Its opaque
        // generation carries the current process identity and must not be
        // mistaken for an outbox entry copied from the old installation.
        let object = BigSyncTrackedObject(
            id: "edited-after-restore-launch",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        object.tags.append("current-process-edit")
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let recordName = BigSyncTrackedObject.className() + "." + object.id
        let currentGeneration = try XCTUnwrap(
            fixture.targetRealm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            )?.generation
        )
        XCTAssertTrue(
            BigSyncPendingMutation.wasCreatedInCurrentProcess(
                currentGeneration
            )
        )

        let restored = makeSynchronizer(
            database: database,
            keyValueStore: store,
            identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID,
            backupDetectionBaseURL: restoredBase
        )
        restored.addModelAdapter(fixture.adapter)

        let result = try await restored.synchronize()

        XCTAssertNotNil(result.receipt)
        XCTAssertGreaterThanOrEqual(database.modifyRecordsOperationCount, 1)
        XCTAssertEqual(
            database.record(for: CKRecord.ID(
                recordName: recordName,
                zoneID: fixture.adapter.recordZoneID
            ))?["tags"] as? [String],
            ["current-process-edit"]
        )
        XCTAssertNil(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        ))
        XCTAssertFalse(BackupDetection.restoreResetIsRequired(
            namespace: restored.durableStateNamespace,
            sharedSentinelBaseURL: restoredBase
        ))
    }

    @BigSyncBackgroundActor
    func testRestoredBackupKeepsPostDetectionMutationFromAnotherProcessSession()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let store = DictionaryKeyValueStore()
        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let identifier = "restore-shared-host-mutation-\(UUID().uuidString)"
        let installedBase = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let restoredBase = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let installed = makeSynchronizer(
            database: database,
            keyValueStore: store,
            identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID,
            backupDetectionBaseURL: installedBase
        )
        let installedSentinel = BackupDetection.defaultSentinelURL(
            namespace: installed.durableStateNamespace,
            sharedBaseURL: installedBase
        )
        let restoredSentinel = BackupDetection.defaultSentinelURL(
            namespace: installed.durableStateNamespace,
            sharedBaseURL: restoredBase
        )
        let restoredMarker = BackupDetection.markerURL(
            sentinelURL: restoredSentinel
        )
        try FileManager.default.createDirectory(
            at: restoredMarker.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )
        try FileManager.default.copyItem(
            at: BackupDetection.markerURL(sentinelURL: installedSentinel),
            to: restoredMarker
        )

        // Constructing the restored synchronizer publishes the restore event
        // and a fresh backup-excluded installation identity. Model a mutation
        // written afterwards by another process in the same app group: its
        // process differs, but its installation identity is shared.
        let restored = makeSynchronizer(
            database: database,
            keyValueStore: store,
            identifier: identifier,
            recordZoneID: fixture.adapter.recordZoneID,
            backupDetectionBaseURL: restoredBase
        )
        let restoredInstallationIdentifier = try XCTUnwrap(
            BackupDetection.installationIdentifier(
            namespace: restored.durableStateNamespace,
            sharedSentinelBaseURL: restoredBase
            )
        )
        BigSyncMutationTracking.install(
            configurations: [fixture.targetRealm.configuration],
            excludedClassNames: [],
            installationIdentifier: restoredInstallationIdentifier
        )
        let object = BigSyncTrackedObject(
            id: "shared-host-post-restore-edit",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: Date()
        )
        object.tags.append("shared-host-edit")
        let recordName = BigSyncTrackedObject.className() + "." + object.id
        let generation = BigSyncPendingMutation.makeGeneration(
            installationIdentifier: restoredInstallationIdentifier
        )
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
            fixture.targetRealm.add(BigSyncPendingMutation(
                recordName: recordName,
                entityType: BigSyncTrackedObject.className(),
                objectIdentifier: object.id,
                generation: generation,
                changedAt: .distantPast
            ))
        }
        restored.addModelAdapter(fixture.adapter)

        let result = try await restored.synchronize()

        XCTAssertNotNil(result.receipt)
        XCTAssertGreaterThanOrEqual(database.modifyRecordsOperationCount, 1)
        XCTAssertEqual(
            database.record(for: CKRecord.ID(
                recordName: recordName,
                zoneID: fixture.adapter.recordZoneID
            ))?["tags"] as? [String],
            ["shared-host-edit"]
        )
        XCTAssertNil(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        ))
    }

    @BigSyncBackgroundActor
    func testInitialImportDiscoversPreexistingUnjournaledObjectOnce()
    async throws {
        let fixture = try await makeRealmAdapterFixture()
        let object = BigSyncTrackedObject(
            id: "preexisting-before-bigsync",
            createdAt: Date(),
            modifiedAt: Date(),
            explicitlyModifiedAt: nil
        )
        object.tags.append("initial-import")
        try await fixture.targetRealm.asyncWrite {
            fixture.targetRealm.add(object)
        }
        let recordName = BigSyncTrackedObject.className() + "." + object.id
        XCTAssertNil(fixture.targetRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        ))

        let database = FakeCloudKitDatabase()
        database.completesEmptyZoneChangeOperation = true
        let synchronizer = makeSynchronizer(
            database: database,
            recordZoneID: fixture.adapter.recordZoneID
        )
        synchronizer.addModelAdapter(fixture.adapter)

        let result = try await synchronizer.synchronize()

        XCTAssertNotNil(result.receipt)
        XCTAssertGreaterThanOrEqual(database.modifyRecordsOperationCount, 1)
        XCTAssertEqual(
            database.record(for: CKRecord.ID(
                recordName: recordName,
                zoneID: fixture.adapter.recordZoneID
            ))?["tags"] as? [String],
            ["initial-import"]
        )
    }

    @BigSyncBackgroundActor
    func testDeviceIdentifierIsProcessSessionScopedNotRestoredMetadata()
    async throws {
        let store = DictionaryKeyValueStore()
        let identifier = "device-session-\(UUID().uuidString)"
        let first = makeSynchronizer(
            keyValueStore: store,
            identifier: identifier
        )
        let firstIdentifier = first.deviceIdentifier
        // Model a pre-cutover backup containing the old persisted optimization
        // tag. A fresh synchronizer must not adopt it and suppress records
        // written by the original installation.
        first.deviceUUID = firstIdentifier

        let restored = makeSynchronizer(
            keyValueStore: store,
            identifier: identifier
        )

        XCTAssertNotEqual(restored.deviceIdentifier, firstIdentifier)
        XCTAssertEqual(first.deviceUUID, firstIdentifier)
    }

    @BigSyncBackgroundActor
    func testFreshRestoreEventSupersedesCopiedPendingRestoreEnvelope()
    throws {
        let store = DictionaryKeyValueStore()
        let synchronizer = makeSynchronizer(keyValueStore: store)
        let context = CloudKitSynchronizer.RunContext(
            attemptID: UUID(),
            runID: UUID(),
            accountIdentifier: "restore-account",
            accountScopeIdentifier: CloudKitSynchronizer
                .accountScopeIdentifier(for: "restore-account")
        )
        let firstEventIdentifier = UUID().uuidString
        let secondEventIdentifier = UUID().uuidString
        try synchronizer.requestChangeFeedRecovery(
            context: context,
            mode: .backupRestore,
            backupRestoreEventIdentifier: firstEventIdentifier
        )
        let first = try XCTUnwrap(store.propertyListEntries.first(where: {
            $0.key.contains("ChangeFeedMigration.v3")
        })?.value)
        let firstEpoch = try XCTUnwrap(
            (first["epoch"] as? NSNumber)?.intValue
        )

        try synchronizer.requestChangeFeedRecovery(
            context: context,
            mode: .backupRestore,
            backupRestoreEventIdentifier: secondEventIdentifier
        )
        let replaced = try XCTUnwrap(store.propertyListEntries.first(where: {
            $0.key.contains("ChangeFeedMigration.v3")
        })?.value)

        XCTAssertEqual(
            replaced["backupRestoreEventIdentifier"] as? String,
            secondEventIdentifier
        )
        XCTAssertEqual(
            (replaced["epoch"] as? NSNumber)?.intValue,
            firstEpoch + 1
        )
        XCTAssertEqual(replaced["phase"] as? String, "requested")
    }

    @BigSyncBackgroundActor
    func testRestoredBackupRetainsEventAndTerminalFenceWhenRecoveryEnvelopeIsNotDurable()
    async throws {
        let store = DictionaryKeyValueStore()
        let database = FakeCloudKitDatabase()
        let identifier = "restore-undurable-\(UUID().uuidString)"
        let zoneID = CKRecordZone.ID(
            zoneName: "restore-undurable-zone",
            ownerName: CKCurrentUserDefaultName
        )
        let installedBase = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let restoredBase = FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
        let installed = makeSynchronizer(
            database: database,
            keyValueStore: store,
            identifier: identifier,
            recordZoneID: zoneID,
            backupDetectionBaseURL: installedBase
        )
        let installedSentinel = BackupDetection.defaultSentinelURL(
            namespace: installed.durableStateNamespace,
            sharedBaseURL: installedBase
        )
        let restoredSentinel = BackupDetection.defaultSentinelURL(
            namespace: installed.durableStateNamespace,
            sharedBaseURL: restoredBase
        )
        let restoredMarker = BackupDetection.markerURL(
            sentinelURL: restoredSentinel
        )
        try FileManager.default.createDirectory(
            at: restoredMarker.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )
        try FileManager.default.copyItem(
            at: BackupDetection.markerURL(sentinelURL: installedSentinel),
            to: restoredMarker
        )
        let restored = makeSynchronizer(
            database: database,
            keyValueStore: store,
            identifier: identifier,
            recordZoneID: zoneID,
            backupDetectionBaseURL: restoredBase
        )
        restored.addModelAdapter(FakeModelAdapter(
            zoneID: zoneID,
            priorities: []
        ))
        let scope = CloudKitSynchronizer.accountScopeIdentifier(
            for: database.accountIdentifier
        )
        try restored.markConfiguredZoneTerminal(
            zoneID,
            kind: .purged,
            accountScopeIdentifier: scope
        )
        store.synchronizesDurably = false

        do {
            _ = try await restored.synchronize()
            XCTFail("Expected restore recovery durability failure")
        } catch let error as ChangeFeedMigrationPersistenceError {
            XCTAssertEqual(error, .stateNotDurable)
        } catch let error as DurableKeyValueStoreError {
            guard case .unavailable = error else {
                return XCTFail("Expected an unavailable durable store, got \(error)")
            }
        }

        XCTAssertTrue(BackupDetection.restoreResetIsRequired(
            namespace: restored.durableStateNamespace,
            sharedSentinelBaseURL: restoredBase
        ))
        restored.activeRunContext = CloudKitSynchronizer.RunContext(
            attemptID: restored.synchronizationAttemptID,
            runID: restored.synchronizationRunID,
            accountIdentifier: database.accountIdentifier,
            accountScopeIdentifier: scope
        )
        XCTAssertThrowsError(try restored.configuredZoneIsTerminal(zoneID))
        store.synchronizesDurably = true
        XCTAssertTrue(try restored.configuredZoneIsTerminal(zoneID))
        XCTAssertEqual(database.subscriptionFetchCount, 0)
        XCTAssertEqual(database.databaseChangeFetchCount, 0)
        XCTAssertEqual(database.recordZoneChangeFetchCount, 0)
        XCTAssertEqual(database.recordZoneFetchCount, 0)
        XCTAssertEqual(database.savedZoneCount, 0)
        XCTAssertEqual(database.modifyRecordsOperationCount, 0)
    }
}
