import CloudKit
import Darwin
import Foundation
import RealmSwift
import XCTest
@testable import BigSyncKit

@objc(InstallationIdentityMutationObject)
private final class InstallationIdentityMutationObject: Object,
    ChangeMetadataRecordable {
    @Persisted(primaryKey: true) var id = ""
    @Persisted var isDeleted = false
    @Persisted var createdAt = Date()
    @Persisted var modifiedAt = Date()
    @Persisted var explicitlyModifiedAt: Date?
}

final class BackupDetectionTests: XCTestCase {
    private final class Store: NSObject, KeyValueStore {
        func object(forKey key: String) -> Any? { nil }
        func bool(forKey key: String) -> Bool { false }
        func set(value: Any?, forKey key: String) {}
        func set(boolValue: Bool, forKey key: String) {}
        func removeObject(forKey key: String) {}
        func synchronize() -> Bool { true }
    }

    private final class InspectionErrorFileManager: FileManager, @unchecked Sendable {
        let failingPath: String

        init(failingPath: String) {
            self.failingPath = failingPath
            super.init()
        }

        override func attributesOfItem(atPath path: String) throws -> [FileAttributeKey: Any] {
            if path == failingPath {
                throw CocoaError(.fileReadNoPermission)
            }
            return try super.attributesOfItem(atPath: path)
        }
    }

    private final class IntentRemovalErrorFileManager: FileManager, @unchecked Sendable {
        let intentURL: URL

        init(intentURL: URL) {
            self.intentURL = intentURL
            super.init()
        }

        override func removeItem(at url: URL) throws {
            if url == intentURL {
                throw CocoaError(.fileWriteNoPermission)
            }
            try super.removeItem(at: url)
        }
    }

    private let store = Store()

    private final class CountingDurableStore: NSObject,
        DurableKeyValueStore {
        let base: FileKeyValueStore
        private(set) var durableReadCount = 0

        init(base: FileKeyValueStore) {
            self.base = base
        }

        func object(forKey key: String) -> Any? {
            base.object(forKey: key)
        }

        func bool(forKey key: String) -> Bool {
            base.bool(forKey: key)
        }

        func set(value: Any?, forKey key: String) {
            base.set(value: value, forKey: key)
        }

        func set(boolValue: Bool, forKey key: String) {
            base.set(boolValue: boolValue, forKey: key)
        }

        func removeObject(forKey key: String) {
            base.removeObject(forKey: key)
        }

        func synchronize() -> Bool { base.synchronize() }
        func prepareForUse() throws { try base.prepareForUse() }
        func validateDurability() throws { try base.validateDurability() }

        func durableObject(forKey key: String) throws -> Any? {
            durableReadCount += 1
            return try base.durableObject(forKey: key)
        }

        func setDurably(value: Any?, forKey key: String) throws {
            try base.setDurably(value: value, forKey: key)
        }

        func removeDurably(forKey key: String) throws {
            try base.removeDurably(forKey: key)
        }
    }

    private func temporaryRoot() -> URL {
        FileManager.default.temporaryDirectory
            .appendingPathComponent(UUID().uuidString, isDirectory: true)
    }

    private func simulateRestoredMarker(from installed: URL, to restored: URL) throws {
        let source = BackupDetection.markerURL(sentinelURL: installed)
        let destination = BackupDetection.markerURL(sentinelURL: restored)
        try FileManager.default.createDirectory(
            at: destination.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )
        try FileManager.default.copyItem(at: source, to: destination)
    }

    func testReusableMutationIdentityProviderObservesPeerBindingRotation()
    throws {
        let identity = BigSyncClientIdentity(
            synchronizerName: "reusable-mutation-identity",
            containerName: "container",
            recordZoneID: CKRecordZone.ID(
                zoneName: "zone",
                ownerName: CKCurrentUserDefaultName
            ),
            sharedStateBaseURL: temporaryRoot()
        )
        let initialBinding = try identity
            .prepareReplicaBindingGenerationIdentifier()
        let provider = identity.makeMutationJournalIdentityProvider()
        XCTAssertEqual(
            provider()?.replicaBindingGenerationIdentifier,
            initialBinding
        )

        let peerStore = FileKeyValueStore(
            fileURL: identity.synchronizationStateFileURL
        )
        let key = identity.durableStateNamespace + ".ReplicaBinding.v1"
        _ = try BigSyncReplicaBindingStateStore.bindInitialAccount(
            "account-a",
            store: peerStore,
            key: key
        )
        let port = try BigSyncReplicaBindingStateStore.requirePort(
            sourceAccountScopeIdentifier: "account-a",
            destinationAccountScopeIdentifier: "account-b",
            store: peerStore,
            key: key
        )

        XCTAssertEqual(
            provider()?.replicaBindingGenerationIdentifier,
            port.bindingGenerationIdentifier
        )
    }

    func testMutationIdentityReaderLoadsOneBindingSnapshotPerGeneration()
    throws {
        let identity = BigSyncClientIdentity(
            synchronizerName: "counted-mutation-identity",
            containerName: "container",
            recordZoneID: CKRecordZone.ID(
                zoneName: "zone",
                ownerName: CKCurrentUserDefaultName
            ),
            sharedStateBaseURL: temporaryRoot()
        )
        let binding = try identity
            .prepareReplicaBindingGenerationIdentifier()
        let store = CountingDurableStore(base: FileKeyValueStore(
            fileURL: identity.synchronizationStateFileURL
        ))
        let reader = BigSyncMutationJournalIdentityReader(
            clientIdentity: identity,
            store: store,
            key: identity.durableStateNamespace + ".ReplicaBinding.v1"
        )

        XCTAssertEqual(
            reader.current()?.replicaBindingGenerationIdentifier,
            binding
        )
        XCTAssertEqual(store.durableReadCount, 1)
        XCTAssertEqual(
            reader.current()?.replicaBindingGenerationIdentifier,
            binding
        )
        XCTAssertEqual(store.durableReadCount, 2)
    }

    func testMutationJournalIdentityPerformanceBenchmark() throws {
        guard ProcessInfo.processInfo.environment[
            "BIGSYNC_RUN_MUTATION_BENCHMARK"
        ] == "1" else {
            throw XCTSkip(
                "Set BIGSYNC_RUN_MUTATION_BENCHMARK=1 to measure mutation identity overhead."
            )
        }

        let iterationCount = 1_000
        let root = temporaryRoot()
        let identity = BigSyncClientIdentity(
            synchronizerName: "mutation-identity-benchmark",
            containerName: "container",
            recordZoneID: CKRecordZone.ID(
                zoneName: "zone",
                ownerName: CKCurrentUserDefaultName
            ),
            sharedStateBaseURL: root
        )
        _ = try identity.prepareReplicaBindingGenerationIdentifier()
        let countedStore = CountingDurableStore(base: FileKeyValueStore(
            fileURL: identity.synchronizationStateFileURL
        ))
        let reader = BigSyncMutationJournalIdentityReader(
            clientIdentity: identity,
            store: countedStore,
            key: identity.durableStateNamespace + ".ReplicaBinding.v1"
        )

        func measure(
            label: String,
            install: (Realm.Configuration) -> Void
        ) throws -> UInt64 {
            var configuration = Realm.Configuration()
            configuration.inMemoryIdentifier =
                "mutation-identity-benchmark-\(label)-\(UUID().uuidString)"
            configuration.objectTypes = [
                InstallationIdentityMutationObject.self,
                BigSyncPendingMutation.self,
            ]
            install(configuration)
            let realm = try Realm(configuration: configuration)
            let object = InstallationIdentityMutationObject()
            object.id = label
            try realm.write {
                realm.add(object)
                object.refreshChangeMetadata(explicitlyModified: true)
            }

            let start = DispatchTime.now().uptimeNanoseconds
            try realm.write {
                for offset in 1 ... iterationCount {
                    object.modifiedAt = Date(
                        timeIntervalSince1970: TimeInterval(offset)
                    )
                    object.refreshChangeMetadata(
                        explicitlyModified: true,
                        at: object.modifiedAt
                    )
                }
            }
            return DispatchTime.now().uptimeNanoseconds - start
        }

        let fixedDuration = try measure(label: "fixed") { configuration in
            BigSyncMutationPolicy(excludedClassNames: []).install(
                configurations: [configuration],
                installationIdentifier: "fixed-installation"
            )
        }
        let readsBeforeDurableMeasurement = countedStore.durableReadCount
        let durableDuration = try measure(label: "durable") { configuration in
            BigSyncMutationPolicy(excludedClassNames: []).install(
                configurations: [configuration],
                mutationJournalIdentityProvider: { reader.current() }
            )
        }
        let measuredDurableReads = countedStore.durableReadCount
            - readsBeforeDurableMeasurement

        XCTAssertEqual(measuredDurableReads, iterationCount + 1)
        print(
            "BigSync mutation identity benchmark: iterations=\(iterationCount) "
                + "fixed_ns_per_refresh=\(fixedDuration / UInt64(iterationCount)) "
                + "durable_ns_per_refresh=\(durableDuration / UInt64(iterationCount)) "
                + "durable_binding_reads=\(measuredDurableReads)"
        )
    }

    func testFirstRunRegularLaunchAndRestoredBackup() throws {
        let namespace = "container.private.owner.zone"
        let installed = temporaryRoot().appendingPathComponent("installed")
        let restored = temporaryRoot().appendingPathComponent("restored")

        XCTAssertEqual(
            try BackupDetection.run(store: store, namespace: namespace, sentinelURL: installed),
            .firstRun
        )
        XCTAssertTrue(FileManager.default.fileExists(atPath: installed.path))
        XCTAssertTrue(FileManager.default.fileExists(
            atPath: BackupDetection.markerURL(sentinelURL: installed).path
        ))
        XCTAssertEqual(
            try BackupDetection.run(store: store, namespace: namespace, sentinelURL: installed),
            .regularLaunch
        )

        try simulateRestoredMarker(from: installed, to: restored)
        XCTAssertEqual(
            try BackupDetection.run(store: store, namespace: namespace, sentinelURL: restored),
            .restoredFromBackup
        )
        XCTAssertNotNil(BackupDetection.restoreResetEventIdentifier(sentinelURL: restored))
        XCTAssertTrue(FileManager.default.fileExists(atPath: restored.path))
    }

    func testInaccessibleBackupArtifactsCannotPublishAnotherInstallation() throws {
        let sentinel = temporaryRoot().appendingPathComponent("installed")
        let marker = BackupDetection.markerURL(sentinelURL: sentinel)
        let namespace = "backup-inspection"
        _ = try BackupDetection.run(store: store, namespace: namespace, sentinelURL: sentinel)
        let original = try Data(contentsOf: sentinel)
        let originalMarker = try Data(contentsOf: marker)
        for artifact in [sentinel, marker] {
            XCTAssertThrowsError(try BackupDetection.run(
                store: store, namespace: namespace,
                fileManager: InspectionErrorFileManager(failingPath: artifact.path),
                sentinelURL: sentinel
            )) { error in
                XCTAssertEqual((error as? CocoaError)?.code, .fileReadNoPermission)
            }
            XCTAssertEqual(try Data(contentsOf: sentinel), original)
            XCTAssertEqual(try Data(contentsOf: marker), originalMarker)
            XCTAssertNil(BackupDetection.restoreResetEventIdentifier(sentinelURL: sentinel))
        }
        XCTAssertEqual(try BackupDetection.run(store: store, namespace: namespace, sentinelURL: sentinel), .regularLaunch)
    }

    func testAutomaticRestoreInvalidatesPreparedInstallationAndJournalIdentity() throws {
        let root = temporaryRoot()
        let identity = BigSyncClientIdentity(synchronizerName: "cached-restore", containerName: "container",
            recordZoneID: .init(zoneName: "zone"), sharedStateBaseURL: root)
        _ = try identity.prepareReplicaBindingGenerationIdentifier()
        let provider = identity.makeMutationJournalIdentityProvider()
        let original = try XCTUnwrap(provider())
        let sentinel = BackupDetection.defaultSentinelURL(namespace: identity.durableStateNamespace, sharedBaseURL: root)
        try FileManager.default.moveItem(at: sentinel, to: root.appendingPathComponent("old-sentinel"))
        XCTAssertEqual(try BackupDetection.run(
            store: store, namespace: identity.durableStateNamespace, sentinelURL: sentinel
        ), .restoredFromBackup)
        let replacement = try XCTUnwrap(identity.currentInstallationIdentifier())
        XCTAssertNotEqual(replacement, original.installationIdentifier)
        XCTAssertNil(provider())
        _ = try identity.prepareReplicaBindingGenerationIdentifier()
        XCTAssertEqual(provider()?.installationIdentifier, replacement)
    }

    func testInstallationIdentityIsStableUntilRestoreAndThenRotates() throws {
        let namespace = "container.private.owner.zone"
        let installed = temporaryRoot().appendingPathComponent("installed")
        let restored = temporaryRoot().appendingPathComponent("restored")
        _ = try BackupDetection.run(
            store: store,
            namespace: namespace,
            sentinelURL: installed
        )
        let installedIdentifier = try XCTUnwrap(
            BackupDetection.installationIdentifier(sentinelURL: installed)
        )
        _ = try BackupDetection.run(
            store: store,
            namespace: namespace,
            sentinelURL: installed
        )
        XCTAssertEqual(
            BackupDetection.installationIdentifier(sentinelURL: installed),
            installedIdentifier
        )

        try simulateRestoredMarker(from: installed, to: restored)
        _ = try BackupDetection.run(
            store: store,
            namespace: namespace,
            sentinelURL: restored
        )
        let restoredIdentifier = try XCTUnwrap(
            BackupDetection.installationIdentifier(sentinelURL: restored)
        )
        XCTAssertNotEqual(restoredIdentifier, installedIdentifier)
    }

    func testManualRestorePublishesEventAndRotatesInstallationIdentity() throws {
        let namespace = "container.private.owner.zone"
        let base = temporaryRoot()
        _ = try BackupDetection.run(
            store: store,
            namespace: namespace,
            sharedSentinelBaseURL: base
        )
        let oldIdentifier = try XCTUnwrap(
            BackupDetection.installationIdentifier(
                namespace: namespace,
                sharedSentinelBaseURL: base
            )
        )

        let newIdentifier = try BackupDetection.beginManualRestore(
            namespace: namespace,
            transactionIdentifier: UUID(),
            sharedSentinelBaseURL: base
        ).newInstallationIdentifier

        XCTAssertNotEqual(newIdentifier, oldIdentifier)
        XCTAssertEqual(
            BackupDetection.installationIdentifier(
                namespace: namespace,
                sharedSentinelBaseURL: base
            ),
            newIdentifier
        )
        XCTAssertTrue(BackupDetection.restoreResetIsRequired(
            namespace: namespace,
            sharedSentinelBaseURL: base
        ))
    }

    func testManualRestoreResumesEventBeforeSentinelForSameTransaction() throws {
        let namespace = "manual-event-before-sentinel"
        let base = temporaryRoot()
        _ = try BackupDetection.run(store: store, namespace: namespace, sharedSentinelBaseURL: base)
        let transactionIdentifier = UUID()

        XCTAssertThrowsError(try BackupDetection.beginManualRestore(
            namespace: namespace,
            transactionIdentifier: transactionIdentifier,
            sharedSentinelBaseURL: base,
            sentinelPublisher: { _, _ in throw CocoaError(.fileWriteUnknown) }
        ))
        let eventIdentifier = try XCTUnwrap(BackupDetection.restoreResetEventIdentifier(
            namespace: namespace,
            sharedSentinelBaseURL: base
        ))

        let receipt = try BackupDetection.beginManualRestore(
            namespace: namespace,
            transactionIdentifier: transactionIdentifier,
            sharedSentinelBaseURL: base
        )
        XCTAssertEqual(receipt.transactionIdentifier, transactionIdentifier)
        XCTAssertEqual(receipt.restoreEventIdentifier.uuidString.lowercased(), eventIdentifier)
        XCTAssertEqual(
            BackupDetection.installationIdentifier(namespace: namespace, sharedSentinelBaseURL: base),
            receipt.newInstallationIdentifier
        )
    }

    func testManualRestoreReturnsSameReceiptAfterSentinelBeforeCallerJournal() throws {
        let namespace = "manual-sentinel-before-journal"
        let base = temporaryRoot()
        _ = try BackupDetection.run(store: store, namespace: namespace, sharedSentinelBaseURL: base)
        let transactionIdentifier = UUID()

        let first = try BackupDetection.beginManualRestore(
            namespace: namespace,
            transactionIdentifier: transactionIdentifier,
            sharedSentinelBaseURL: base
        )
        let resumed = try BackupDetection.beginManualRestore(
            namespace: namespace,
            transactionIdentifier: transactionIdentifier,
            sharedSentinelBaseURL: base
        )
        XCTAssertEqual(resumed, first)
    }

    func testManualRestoreReturnsSameReceiptAfterPeerAcknowledgesEventBeforeCallerJournal()
    throws {
        let base = temporaryRoot()
        let identity = BigSyncClientIdentity(
            synchronizerName: "manual-event-ack-before-journal",
            containerName: "container",
            recordZoneID: CKRecordZone.ID(
                zoneName: "zone",
                ownerName: CKCurrentUserDefaultName
            ),
            sharedStateBaseURL: base
        )
        _ = try identity.prepareInstallation()
        let transactionIdentifier = UUID()
        var replacementCount = 0

        let first = try identity.withManualBackupRestore(
            transactionIdentifier: transactionIdentifier,
            {
                replacementCount += 1
            }
        )
        let sentinelURL = BackupDetection.defaultSentinelURL(
            namespace: identity.durableStateNamespace,
            sharedBaseURL: base
        )
        let completedReceiptURL = BackupDetection
            .completedManualRestoreReceiptURL(sentinelURL: sentinelURL)
        XCTAssertEqual(
            try completedReceiptURL.resourceValues(
                forKeys: [.isExcludedFromBackupKey]
            ).isExcludedFromBackup,
            true
        )
        try BackupDetection.markRestoreResetCompleted(
            namespace: identity.durableStateNamespace,
            expectedEventIdentifier:
                first.restoreEventIdentifier.uuidString.lowercased(),
            sharedSentinelBaseURL: base
        )
        XCTAssertFalse(BackupDetection.restoreResetIsRequired(
            namespace: identity.durableStateNamespace,
            sharedSentinelBaseURL: base
        ))
        XCTAssertThrowsError(try identity.cancelManualBackupRestoreIntent(
            transactionIdentifier: transactionIdentifier
        )) { error in
            guard let restoreError = error as? BigSyncManualBackupRestoreError,
                  case .handoffPending(let receipt) = restoreError else {
                return XCTFail("A completed handoff must never authorize rollback")
            }
            XCTAssertEqual(receipt, first)
        }

        let completedBytes = try Data(contentsOf: completedReceiptURL)
        let rawReceipt = try XCTUnwrap(BackupDetection.manualRestoreReceipt(at: completedReceiptURL))
        XCTAssertThrowsError(try BackupDetection.cancelManualRestoreIntent(
            namespace: identity.durableStateNamespace,
            receipt: rawReceipt, sharedSentinelBaseURL: base
        )) { error in
            XCTAssertEqual(error as? BackupDetection.Error, .manualRestoreStateAmbiguous)
        }
        XCTAssertEqual(try Data(contentsOf: completedReceiptURL), completedBytes)

        let resumed = try identity.withManualBackupRestore(
            transactionIdentifier: transactionIdentifier,
            {
                replacementCount += 1
            }
        )

        XCTAssertEqual(resumed, first)
        XCTAssertEqual(replacementCount, 1)
        XCTAssertEqual(
            identity.currentInstallationIdentifier(),
            first.newInstallationIdentifier
        )

        let next = try identity.withManualBackupRestore(
            transactionIdentifier: UUID(),
            {
                replacementCount += 1
            }
        )
        XCTAssertNotEqual(next, first)
        XCTAssertEqual(
            next.oldInstallationIdentifier,
            first.newInstallationIdentifier
        )
        XCTAssertEqual(replacementCount, 2)
    }

    func testSecondRestoreResumesAfterSentinelRotationBeforeReceiptReplacement() throws {
        let namespace = "second-restore-post-sentinel-crash"
        let base = temporaryRoot()
        _ = try BackupDetection.run(
            store: store,
            namespace: namespace,
            sharedSentinelBaseURL: base
        )
        let first = try BackupDetection.beginManualRestore(
            namespace: namespace,
            transactionIdentifier: UUID(),
            sharedSentinelBaseURL: base
        )
        try BackupDetection.markRestoreResetCompleted(
            namespace: namespace,
            expectedEventIdentifier: first.restoreEventIdentifier.uuidString.lowercased(),
            sharedSentinelBaseURL: base
        )
        let secondTransaction = UUID()
        XCTAssertThrowsError(try BackupDetection.beginManualRestore(
            namespace: namespace,
            transactionIdentifier: secondTransaction,
            sharedSentinelBaseURL: base,
            sentinelPublisher: { sentinel, _ in
                let intent = try XCTUnwrap(BackupDetection.manualRestoreIntentReceipt(
                    namespace: namespace,
                    sharedSentinelBaseURL: base
                ))
                // Model the durable prefix after publication of the new sentinel.
                try Data(("BigSyncKit installation v1\n" + intent.newInstallationIdentifier + "\n").utf8)
                    .write(to: sentinel)
                let handle = try FileHandle(forWritingTo: sentinel)
                try handle.synchronize()
                try handle.close()
                throw CocoaError(.fileWriteUnknown)
            }
        ))
        guard case .resumeEvent(let pending) = try BackupDetection.manualRestorePreflight(
            namespace: namespace,
            transactionIdentifier: secondTransaction,
            sharedSentinelBaseURL: base
        ) else { return XCTFail("The newer durable event must own recovery") }
        XCTAssertEqual(pending.oldInstallationIdentifier, first.newInstallationIdentifier)
        let resumed = try BackupDetection.beginManualRestore(
            namespace: namespace,
            transactionIdentifier: secondTransaction,
            sharedSentinelBaseURL: base
        )
        XCTAssertEqual(resumed, pending)
        XCTAssertEqual(try BackupDetection.manualRestorePreflight(
            namespace: namespace,
            transactionIdentifier: secondTransaction,
            sharedSentinelBaseURL: base
        ), .completed(resumed))
    }

    func testCompletedManualRestoreOutranksMatchingCleanupResidue() throws {
        let base = temporaryRoot()
        let identity = BigSyncClientIdentity(
            synchronizerName: "completed-restore-residue",
            containerName: "container",
            recordZoneID: CKRecordZone.ID(
                zoneName: "zone",
                ownerName: CKCurrentUserDefaultName
            ),
            sharedStateBaseURL: base
        )
        _ = try identity.prepareInstallation()
        let transactionIdentifier = UUID()
        var replacementCount = 0
        let completed = try identity.withManualBackupRestore(
            transactionIdentifier: transactionIdentifier,
            { replacementCount += 1 }
        )
        try BackupDetection.markRestoreResetCompleted(
            namespace: identity.durableStateNamespace,
            expectedEventIdentifier:
                completed.restoreEventIdentifier.uuidString.lowercased(),
            sharedSentinelBaseURL: base
        )

        let sentinelURL = BackupDetection.defaultSentinelURL(
            namespace: identity.durableStateNamespace,
            sharedBaseURL: base
        )
        let completedURL = BackupDetection.completedManualRestoreReceiptURL(
            sentinelURL: sentinelURL
        )
        try FileManager.default.copyItem(
            at: completedURL,
            to: BackupDetection.manualRestoreIntentURL(
                sentinelURL: sentinelURL
            )
        )

        let resumed = try identity.withManualBackupRestore(
            transactionIdentifier: transactionIdentifier,
            { replacementCount += 1 }
        )
        XCTAssertEqual(resumed, completed)
        XCTAssertEqual(replacementCount, 1)

        try FileManager.default.copyItem(
            at: completedURL,
            to: BackupDetection.restoreEventURL(sentinelURL: sentinelURL)
        )
        guard case .completed(let preflight) = try BackupDetection
            .manualRestorePreflight(
                namespace: identity.durableStateNamespace,
                transactionIdentifier: transactionIdentifier,
                sharedSentinelBaseURL: base
            ) else {
            return XCTFail("Matching cleanup residue must retain completion")
        }
        XCTAssertEqual(
            preflight.transactionIdentifier,
            completed.transactionIdentifier
        )
        XCTAssertEqual(
            preflight.restoreEventIdentifier,
            completed.restoreEventIdentifier
        )
        XCTAssertEqual(
            preflight.newInstallationIdentifier,
            completed.newInstallationIdentifier
        )
    }

    func testCompletedManualRestoreRejectsConflictingCleanupResidue() throws {
        let namespace = "completed-restore-conflicting-residue"
        let base = temporaryRoot()
        _ = try BackupDetection.run(
            store: store,
            namespace: namespace,
            sharedSentinelBaseURL: base
        )
        let completed = try BackupDetection.beginManualRestore(
            namespace: namespace,
            transactionIdentifier: UUID(),
            sharedSentinelBaseURL: base
        )
        try BackupDetection.markRestoreResetCompleted(
            namespace: namespace,
            expectedEventIdentifier:
                completed.restoreEventIdentifier.uuidString.lowercased(),
            sharedSentinelBaseURL: base
        )
        let sentinelURL = BackupDetection.defaultSentinelURL(
            namespace: namespace,
            sharedBaseURL: base
        )
        let conflictingReceipt = [
            "BigSyncKit manual restore v1",
            UUID().uuidString,
            completed.restoreEventIdentifier.uuidString,
            completed.oldInstallationIdentifier,
            completed.newInstallationIdentifier,
            "end",
        ].joined(separator: "\n")
        try Data(conflictingReceipt.utf8).write(
            to: BackupDetection.manualRestoreIntentURL(
                sentinelURL: sentinelURL
            )
        )

        XCTAssertThrowsError(try BackupDetection.manualRestorePreflight(
            namespace: namespace,
            transactionIdentifier: completed.transactionIdentifier,
            sharedSentinelBaseURL: base
        )) { error in
            XCTAssertEqual(
                error as? BackupDetection.Error,
                .manualRestoreStateAmbiguous
            )
        }
    }

    func testManualRestoreRejectsMismatchedTransactionWithoutRotatingIdentity() throws {
        let namespace = "manual-mismatched-transaction"
        let base = temporaryRoot()
        _ = try BackupDetection.run(store: store, namespace: namespace, sharedSentinelBaseURL: base)
        let first = try BackupDetection.beginManualRestore(
            namespace: namespace,
            transactionIdentifier: UUID(),
            sharedSentinelBaseURL: base
        )

        XCTAssertThrowsError(try BackupDetection.beginManualRestore(
            namespace: namespace,
            transactionIdentifier: UUID(),
            sharedSentinelBaseURL: base
        )) { error in
            XCTAssertEqual(
                error as? BackupDetection.Error,
                .manualRestoreTransactionMismatch
            )
        }
        XCTAssertEqual(
            BackupDetection.installationIdentifier(namespace: namespace, sharedSentinelBaseURL: base),
            first.newInstallationIdentifier
        )
    }

    func testClientIdentityLetsCallerJournalRestoreReplacementForResumedTransaction() throws {
        let base = temporaryRoot()
        let identity = BigSyncClientIdentity(
            synchronizerName: "manual-resume",
            containerName: "container",
            recordZoneID: CKRecordZone.ID(zoneName: "zone", ownerName: CKCurrentUserDefaultName),
            sharedStateBaseURL: base
        )
        _ = try identity.prepareInstallation()
        let transactionIdentifier = UUID()

        // Fault-inject the prefix where the durable event exists but sentinel
        // rotation has not yet completed.
        XCTAssertThrowsError(try BackupDetection.beginManualRestore(
            namespace: identity.durableStateNamespace,
            transactionIdentifier: transactionIdentifier,
            sharedSentinelBaseURL: base,
            sentinelPublisher: { _, _ in throw CocoaError(.fileWriteUnknown) }
        ))
        var replacementInvocationCount = 0
        let receipt = try identity.withManualBackupRestore(
            transactionIdentifier: transactionIdentifier,
            {
                replacementInvocationCount += 1
            }
        )
        XCTAssertEqual(replacementInvocationCount, 1)
        XCTAssertEqual(identity.currentInstallationIdentifier(), receipt.newInstallationIdentifier)

        // The completed receipt proves that replacement and identity
        // publication finished. Retrying the token must not replace again.
        _ = try identity.withManualBackupRestore(
            transactionIdentifier: transactionIdentifier,
            {
                replacementInvocationCount += 1
            }
        )
        XCTAssertEqual(replacementInvocationCount, 1)
    }

    func testClientIdentityNeverRollsBackAfterRestoreEventPublication() throws {
        let base = temporaryRoot()
        let identity = BigSyncClientIdentity(
            synchronizerName: "manual-event-publication-failure",
            containerName: "container",
            recordZoneID: CKRecordZone.ID(
                zoneName: "zone",
                ownerName: CKCurrentUserDefaultName
            ),
            sharedStateBaseURL: base
        )
        _ = try identity.prepareInstallation()
        let transactionIdentifier = UUID()
        var replacementCount = 0
        var rollbackCount = 0
        var pendingReceipt: BigSyncManualBackupRestoreReceipt?

        XCTAssertThrowsError(try identity.withManualBackupRestore(
            transactionIdentifier: transactionIdentifier,
            {
                replacementCount += 1
            },
            rollback: {
                rollbackCount += 1
            },
            sentinelPublisher: { _, _ in
                throw CocoaError(.fileWriteUnknown)
            }
        )) { error in
            guard let restoreError = error as? BigSyncManualBackupRestoreError,
                  case .handoffPending(let receipt) = restoreError else {
                return XCTFail("Expected a resumable handoff-pending error")
            }
            pendingReceipt = receipt
        }

        XCTAssertEqual(replacementCount, 1)
        XCTAssertEqual(rollbackCount, 0)
        XCTAssertEqual(pendingReceipt?.transactionIdentifier, transactionIdentifier)
        XCTAssertTrue(BackupDetection.restoreResetIsRequired(
            namespace: identity.durableStateNamespace,
            sharedSentinelBaseURL: base
        ))

        let resumed = try identity.withManualBackupRestore(
            transactionIdentifier: transactionIdentifier,
            {
                // A caller whose durable journal says replacementInstalled
                // supplies this no-op closure on resume.
            },
            rollback: {
                rollbackCount += 1
            }
        )
        XCTAssertEqual(resumed, pendingReceipt)
        XCTAssertEqual(rollbackCount, 0)
        XCTAssertEqual(
            identity.currentInstallationIdentifier(),
            resumed.newInstallationIdentifier
        )
    }

    func testCompletedManualRestoreRetiresIntentWithoutReplayingReplacement() throws {
        let (identity, receipt, intentURL) = try completedManualRestoreWithLiveIntent()
        let resumed = try identity.withManualBackupRestore(
            transactionIdentifier: receipt.transactionIdentifier,
            { XCTFail("A completed restore must not replay replacement") },
            rollback: { XCTFail("A completed restore must not roll back") }
        )

        XCTAssertEqual(resumed, receipt)
        XCTAssertFalse(FileManager.default.fileExists(atPath: intentURL.path))
        XCTAssertEqual(try identity.prepareInstallation(), receipt.newInstallationIdentifier)
    }

    func testPublishedRestoreResumeRetiresIntentAfterInstalledValidation() throws {
        let (identity, receipt, intentURL) = try completedManualRestoreWithLiveIntent()
        var validated = false
        let resumed = try identity.resumePublishedManualBackupRestore(
            transactionIdentifier: receipt.transactionIdentifier
        ) { durableReceipt in
            XCTAssertEqual(durableReceipt, receipt)
            XCTAssertTrue(FileManager.default.fileExists(atPath: intentURL.path))
            validated = true
        }

        XCTAssertTrue(validated)
        XCTAssertEqual(resumed, receipt)
        XCTAssertFalse(FileManager.default.fileExists(atPath: intentURL.path))
        XCTAssertEqual(try identity.prepareInstallation(), receipt.newInstallationIdentifier)
    }

    func testPublishedRestoreResumePreservesAnIntentThatChangedDuringValidation() throws {
        let (identity, receipt, intentURL) = try completedManualRestoreWithLiveIntent()
        let intent = try String(contentsOf: intentURL, encoding: .utf8)
        let conflictingIntent = Data(intent.replacingOccurrences(
            of: receipt.restoreEventIdentifier.uuidString.lowercased(),
            with: UUID().uuidString.lowercased()
        ).utf8)
        XCTAssertNotEqual(conflictingIntent, Data(intent.utf8))

        XCTAssertThrowsError(try identity.resumePublishedManualBackupRestore(
            transactionIdentifier: receipt.transactionIdentifier
        ) { durableReceipt in
            XCTAssertEqual(durableReceipt, receipt)
            try conflictingIntent.write(to: intentURL, options: .atomic)
        }) { error in
            XCTAssertEqual(error as? BigSyncManualBackupRestoreError, .stateAmbiguous)
        }
        XCTAssertEqual(try Data(contentsOf: intentURL), conflictingIntent)
        XCTAssertThrowsError(try identity.prepareInstallation()) { error in
            XCTAssertEqual(error as? BigSyncManualBackupRestoreError, .stateAmbiguous)
        }
    }

    private func completedManualRestoreWithLiveIntent() throws
        -> (BigSyncClientIdentity, BigSyncManualBackupRestoreReceipt, URL) {
        let base = temporaryRoot()
        let identity = BigSyncClientIdentity(
            synchronizerName: "completed-restore-before-intent-retirement",
            containerName: "container",
            recordZoneID: CKRecordZone.ID(zoneName: "zone", ownerName: CKCurrentUserDefaultName),
            sharedStateBaseURL: base
        )
        let oldInstallation = try identity.prepareInstallation()
        let transactionIdentifier = UUID()
        let sentinel = BackupDetection.defaultSentinelURL(
            namespace: identity.durableStateNamespace,
            sharedBaseURL: base
        )
        let intentURL = BackupDetection.manualRestoreIntentURL(sentinelURL: sentinel)
        let fileManager = IntentRemovalErrorFileManager(intentURL: intentURL)
        XCTAssertThrowsError(try BackupDetection.beginManualRestore(
            namespace: identity.durableStateNamespace,
            transactionIdentifier: transactionIdentifier,
            sharedSentinelBaseURL: base,
            fileManager: fileManager
        )) { error in
            XCTAssertEqual((error as? CocoaError)?.code, .fileWriteNoPermission)
        }

        let completedURL = BackupDetection.completedManualRestoreReceiptURL(sentinelURL: sentinel)
        let rawReceipt = try XCTUnwrap(BackupDetection.manualRestoreReceipt(at: completedURL))
        XCTAssertEqual(rawReceipt.transactionIdentifier, transactionIdentifier)
        XCTAssertEqual(rawReceipt.oldInstallationIdentifier, oldInstallation)
        XCTAssertEqual(rawReceipt, BackupDetection.manualRestoreReceipt(at: intentURL))
        let eventURL = BackupDetection.restoreEventURL(sentinelURL: sentinel)
        XCTAssertEqual(rawReceipt, BackupDetection.manualRestoreReceipt(at: eventURL))
        XCTAssertEqual(
            BackupDetection.installationIdentifier(sentinelURL: sentinel),
            rawReceipt.newInstallationIdentifier
        )

        let receipt = BigSyncManualBackupRestoreReceipt(
            transactionIdentifier: rawReceipt.transactionIdentifier,
            restoreEventIdentifier: rawReceipt.restoreEventIdentifier,
            oldInstallationIdentifier: rawReceipt.oldInstallationIdentifier,
            newInstallationIdentifier: rawReceipt.newInstallationIdentifier
        )
        XCTAssertThrowsError(try identity.prepareInstallation()) { error in
            XCTAssertEqual(error as? BigSyncManualBackupRestoreError, .handoffPending(receipt))
        }
        return (identity, receipt, intentURL)
    }

    func testPublishedRestoreResumeRequiresDurableEventAndValidatesBeforeSentinel() throws {
        struct InvalidInstalledGeneration: Error {}

        let identity = BigSyncClientIdentity(
            synchronizerName: "published-restore-installed-validation",
            containerName: "container",
            recordZoneID: CKRecordZone.ID(zoneName: "zone", ownerName: CKCurrentUserDefaultName),
            sharedStateBaseURL: temporaryRoot()
        )
        let oldInstallation = try identity.prepareInstallation()
        let transactionIdentifier = UUID()
        XCTAssertThrowsError(try identity.resumePublishedManualBackupRestore(
            transactionIdentifier: transactionIdentifier
        ) { _ in XCTFail("No event means there is no installed generation to validate") }) { error in
            XCTAssertEqual(error as? BigSyncManualBackupRestoreError, .stateAmbiguous)
        }
        XCTAssertEqual(identity.currentInstallationIdentifier(), oldInstallation)

        var publishedReceipt: BigSyncManualBackupRestoreReceipt?
        XCTAssertThrowsError(try identity.withManualBackupRestore(
            transactionIdentifier: transactionIdentifier,
            {},
            sentinelPublisher: { _, _ in throw CocoaError(.fileWriteUnknown) }
        )) { error in
            guard let restoreError = error as? BigSyncManualBackupRestoreError,
                  case .handoffPending(let receipt) = restoreError else {
                return XCTFail("Expected a durable event before sentinel publication")
            }
            publishedReceipt = receipt
        }
        let expected = try XCTUnwrap(publishedReceipt)
        XCTAssertThrowsError(try identity.resumePublishedManualBackupRestore(
            transactionIdentifier: transactionIdentifier
        ) { receipt in
            XCTAssertEqual(receipt, expected)
            throw InvalidInstalledGeneration()
        }) { error in
            XCTAssertTrue(error is InvalidInstalledGeneration)
        }
        XCTAssertNil(identity.currentInstallationIdentifier(), "Failed validation must leave the identity fenced")

        let resumed = try identity.resumePublishedManualBackupRestore(
            transactionIdentifier: transactionIdentifier
        ) { receipt in
            XCTAssertEqual(receipt, expected)
        }
        XCTAssertEqual(resumed, expected)
        XCTAssertEqual(identity.currentInstallationIdentifier(), expected.newInstallationIdentifier)
    }

    func testPeerInstallationCannotOpenReplacementUnderOldIdentity() throws {
        let base = temporaryRoot()
        let identity = BigSyncClientIdentity(
            synchronizerName: "manual-peer-publication-fence",
            containerName: "container",
            recordZoneID: CKRecordZone.ID(
                zoneName: "zone",
                ownerName: CKCurrentUserDefaultName
            ),
            sharedStateBaseURL: base
        )
        _ = try identity.prepareInstallation()
        let transactionIdentifier = UUID()
        var pendingReceipt: BigSyncManualBackupRestoreReceipt?

        XCTAssertThrowsError(try identity.withManualBackupRestore(
            transactionIdentifier: transactionIdentifier,
            {},
            sentinelPublisher: { _, _ in
                throw CocoaError(.fileWriteUnknown)
            }
        )) { error in
            guard let restoreError = error as? BigSyncManualBackupRestoreError,
                  case .handoffPending(let receipt) = restoreError else {
                return XCTFail("Expected handoffPending")
            }
            pendingReceipt = receipt
        }

        let peerIdentity = BigSyncClientIdentity(
            synchronizerName: "manual-peer-publication-fence",
            containerName: "container",
            recordZoneID: CKRecordZone.ID(
                zoneName: "zone",
                ownerName: CKCurrentUserDefaultName
            ),
            sharedStateBaseURL: base
        )
        XCTAssertNil(peerIdentity.currentInstallationIdentifier())
        XCTAssertThrowsError(try peerIdentity.prepareInstallation()) { error in
            guard let restoreError = error as? BigSyncManualBackupRestoreError,
                  case .handoffPending(let receipt) = restoreError else {
                return XCTFail("Expected the peer to be fenced by handoffPending")
            }
            XCTAssertEqual(receipt, pendingReceipt)
        }

        let completed = try identity.withManualBackupRestore(
            transactionIdentifier: transactionIdentifier,
            {}
        )
        XCTAssertEqual(completed, pendingReceipt)
        XCTAssertEqual(
            try peerIdentity.prepareInstallation(),
            completed.newInstallationIdentifier
        )
    }

    func testDurableIntentFencesPeerBeforeReplacementOrEvent() throws {
        let base = temporaryRoot()
        let identity = BigSyncClientIdentity(
            synchronizerName: "manual-pre-replacement-fence",
            containerName: "container",
            recordZoneID: CKRecordZone.ID(
                zoneName: "zone",
                ownerName: CKCurrentUserDefaultName
            ),
            sharedStateBaseURL: base
        )
        _ = try identity.prepareInstallation()
        let transactionIdentifier = UUID()
        let intent = try BackupDetection.prepareManualRestoreIntent(
            namespace: identity.durableStateNamespace,
            transactionIdentifier: transactionIdentifier,
            sharedSentinelBaseURL: base
        )

        let peer = BigSyncClientIdentity(
            synchronizerName: "manual-pre-replacement-fence",
            containerName: "container",
            recordZoneID: CKRecordZone.ID(
                zoneName: "zone",
                ownerName: CKCurrentUserDefaultName
            ),
            sharedStateBaseURL: base
        )
        XCTAssertNil(peer.currentInstallationIdentifier())
        XCTAssertThrowsError(try peer.prepareInstallation()) { error in
            guard let restoreError = error as? BigSyncManualBackupRestoreError,
                  restoreError == .stateAmbiguous else {
                return XCTFail("Expected the durable intent to fence the peer")
            }
        }

        try BackupDetection.cancelManualRestoreIntent(
            namespace: identity.durableStateNamespace,
            receipt: intent,
            sharedSentinelBaseURL: base
        )
        XCTAssertNotNil(try peer.prepareInstallation())
    }

    func testPendingManualRestoreIntentFencesIdentityUntilRollbackCancelsIt() throws {
        struct ReplacementFailure: Error {}

        let base = temporaryRoot()
        let identity = BigSyncClientIdentity(
            synchronizerName: "manual-intent-fence",
            containerName: "container",
            recordZoneID: CKRecordZone.ID(
                zoneName: "zone",
                ownerName: CKCurrentUserDefaultName
            ),
            sharedStateBaseURL: base
        )
        let originalInstallationIdentifier = try identity.prepareInstallation()
        let leaseURL = BackupDetection.defaultSentinelURL(
            namespace: identity.durableStateNamespace,
            sharedBaseURL: base
        ).appendingPathExtension("lease")
        XCTAssertEqual(
            BigSyncClientIdentityLeaseRegistry
                .cachedInstallationIdentifier(at: leaseURL),
            originalInstallationIdentifier
        )
        let transactionIdentifier = UUID()
        _ = try BackupDetection.prepareManualRestoreIntent(
            namespace: identity.durableStateNamespace,
            transactionIdentifier: transactionIdentifier,
            sharedSentinelBaseURL: base
        )

        XCTAssertNil(
            BigSyncClientIdentityLeaseRegistry
                .cachedInstallationIdentifier(at: leaseURL)
        )
        XCTAssertNil(identity.currentInstallationIdentifier())
        XCTAssertThrowsError(try identity.prepareInstallation()) { error in
            XCTAssertEqual(
                error as? BigSyncManualBackupRestoreError,
                .stateAmbiguous
            )
        }

        var rollbackCount = 0
        XCTAssertThrowsError(try identity.withManualBackupRestore(
            transactionIdentifier: transactionIdentifier,
            {
                throw ReplacementFailure()
            },
            rollback: {
                rollbackCount += 1
            }
        )) { error in
            XCTAssertTrue(error is ReplacementFailure)
        }

        XCTAssertEqual(rollbackCount, 1)
        XCTAssertFalse(BackupDetection.manualRestoreIntentIsRequired(
            namespace: identity.durableStateNamespace,
            sharedSentinelBaseURL: base
        ))
        XCTAssertEqual(
            try identity.prepareInstallation(),
            originalInstallationIdentifier
        )
        XCTAssertEqual(
            BigSyncClientIdentityLeaseRegistry
                .cachedInstallationIdentifier(at: leaseURL),
            originalInstallationIdentifier
        )
    }

    func testManualRestorePublishesIntentBeforeReplacementAndCancelsAfterRollback()
    throws {
        struct ReplacementFailure: Error {}

        let base = temporaryRoot()
        let identity = BigSyncClientIdentity(
            synchronizerName: "manual-intent-order",
            containerName: "container",
            recordZoneID: CKRecordZone.ID(
                zoneName: "zone",
                ownerName: CKCurrentUserDefaultName
            ),
            sharedStateBaseURL: base
        )
        let original = try identity.prepareInstallation()
        let transactionIdentifier = UUID()
        var replacementObservedFence = false
        var rollbackObservedFence = false

        XCTAssertThrowsError(try identity.withManualBackupRestore(
            transactionIdentifier: transactionIdentifier,
            {
                replacementObservedFence =
                    identity.currentInstallationIdentifier() == nil
                    && BackupDetection.manualRestoreIntentIsRequired(
                        namespace: identity.durableStateNamespace,
                        sharedSentinelBaseURL: base
                    )
                throw ReplacementFailure()
            },
            rollback: {
                rollbackObservedFence =
                    identity.currentInstallationIdentifier() == nil
                    && BackupDetection.manualRestoreIntentIsRequired(
                        namespace: identity.durableStateNamespace,
                        sharedSentinelBaseURL: base
                    )
            }
        )) { error in
            XCTAssertTrue(error is ReplacementFailure)
        }

        XCTAssertTrue(replacementObservedFence)
        XCTAssertTrue(rollbackObservedFence)
        XCTAssertFalse(BackupDetection.manualRestoreIntentIsRequired(
            namespace: identity.durableStateNamespace,
            sharedSentinelBaseURL: base
        ))
        XCTAssertEqual(identity.currentInstallationIdentifier(), original)
    }

    func testCancelAbsentManualIntentBeforeFirstInstallationIsIdempotent() throws {
        let base = temporaryRoot()
        let identity = BigSyncClientIdentity(
            synchronizerName: "cancel-before-first-installation",
            containerName: "container",
            recordZoneID: CKRecordZone.ID(zoneName: "zone", ownerName: CKCurrentUserDefaultName),
            sharedStateBaseURL: base
        )
        let sentinel = BackupDetection.defaultSentinelURL(
            namespace: identity.durableStateNamespace, sharedBaseURL: base
        )
        let transaction = UUID()
        for identifier in [transaction, transaction, UUID()] {
            try identity.cancelManualBackupRestoreIntent(transactionIdentifier: identifier)
            XCTAssertNil(identity.currentInstallationIdentifier())
            for url in [sentinel, BackupDetection.markerURL(sentinelURL: sentinel),
                        BackupDetection.manualRestoreIntentURL(sentinelURL: sentinel),
                        BackupDetection.restoreEventURL(sentinelURL: sentinel),
                        BackupDetection.completedManualRestoreReceiptURL(sentinelURL: sentinel)] {
                XCTAssertFalse(FileManager.default.fileExists(atPath: url.path))
            }
        }
        // Cancellation alone cannot grant normal restore admission.
        var replacementCount = 0
        XCTAssertThrowsError(try identity.withManualBackupRestore(
            transactionIdentifier: transaction, { replacementCount += 1 }
        )) { error in
            XCTAssertEqual(error as? BigSyncManualBackupRestoreError, .stateAmbiguous)
        }
        XCTAssertEqual(replacementCount, 0)
        XCTAssertFalse(FileManager.default.fileExists(atPath: sentinel.path))
        let installation = try identity.prepareInstallation()
        XCTAssertEqual(identity.currentInstallationIdentifier(), installation)
    }

    func testCancelMalformedOrphanManualRecordsWithoutSentinelRemainsFenced() throws {
        for kind in 0..<3 {
            let base = temporaryRoot()
            let identity = BigSyncClientIdentity(
                synchronizerName: "cancel-malformed-orphan",
                containerName: "container",
                recordZoneID: CKRecordZone.ID(zoneName: "zone", ownerName: CKCurrentUserDefaultName),
                sharedStateBaseURL: base
            )
            let sentinel = BackupDetection.defaultSentinelURL(
                namespace: identity.durableStateNamespace, sharedBaseURL: base
            )
            let artifacts = [BackupDetection.manualRestoreIntentURL(sentinelURL: sentinel),
                             BackupDetection.restoreEventURL(sentinelURL: sentinel),
                             BackupDetection.completedManualRestoreReceiptURL(sentinelURL: sentinel)]
            try FileManager.default.createDirectory(at: base, withIntermediateDirectories: true)
            let bytes = Data("malformed orphan manual record".utf8)
            try bytes.write(to: artifacts[kind], options: .atomic)
            for _ in 0..<2 {
                XCTAssertThrowsError(try identity.cancelManualBackupRestoreIntent(
                    transactionIdentifier: UUID()
                )) { error in
                    XCTAssertEqual(error as? BigSyncManualBackupRestoreError, .stateAmbiguous)
                }
                XCTAssertEqual(try Data(contentsOf: artifacts[kind]), bytes)
                XCTAssertFalse(FileManager.default.fileExists(atPath: sentinel.path))
                XCTAssertNil(identity.currentInstallationIdentifier())
            }
        }
    }

    func testCancelValidOrphanManualRecordsWithoutSentinelRemainsFenced() throws {
        let source = temporaryRoot()
        let namespace = "cancel-valid-orphan-source"
        _ = try BackupDetection.run(store: store, namespace: namespace, sharedSentinelBaseURL: source)
        let transaction = UUID()
        _ = try BackupDetection.prepareManualRestoreIntent(
            namespace: namespace, transactionIdentifier: transaction, sharedSentinelBaseURL: source
        )
        let sourceSentinel = BackupDetection.defaultSentinelURL(
            namespace: namespace, sharedBaseURL: source
        )
        let intentBytes = try Data(contentsOf: BackupDetection.manualRestoreIntentURL(
            sentinelURL: sourceSentinel
        ))
        _ = try BackupDetection.beginManualRestore(
            namespace: namespace, transactionIdentifier: transaction, sharedSentinelBaseURL: source
        )
        let records = [intentBytes,
                       try Data(contentsOf: BackupDetection.restoreEventURL(sentinelURL: sourceSentinel)),
                       try Data(contentsOf: BackupDetection.completedManualRestoreReceiptURL(
                           sentinelURL: sourceSentinel
                       ))]
        for kind in 0..<3 {
            let base = temporaryRoot()
            let identity = BigSyncClientIdentity(
                synchronizerName: "cancel-valid-orphan",
                containerName: "container",
                recordZoneID: CKRecordZone.ID(zoneName: "zone", ownerName: CKCurrentUserDefaultName),
                sharedStateBaseURL: base
            )
            let sentinel = BackupDetection.defaultSentinelURL(
                namespace: identity.durableStateNamespace, sharedBaseURL: base
            )
            let artifacts = [BackupDetection.manualRestoreIntentURL(sentinelURL: sentinel),
                             BackupDetection.restoreEventURL(sentinelURL: sentinel),
                             BackupDetection.completedManualRestoreReceiptURL(sentinelURL: sentinel)]
            try FileManager.default.createDirectory(at: base, withIntermediateDirectories: true)
            try records[kind].write(to: artifacts[kind], options: .atomic)
            XCTAssertNotNil(BackupDetection.manualRestoreReceipt(at: artifacts[kind]))
            for identifier in [transaction, UUID()] {
                XCTAssertThrowsError(try identity.cancelManualBackupRestoreIntent(
                    transactionIdentifier: identifier
                )) { error in
                    XCTAssertEqual(error as? BigSyncManualBackupRestoreError, .stateAmbiguous)
                }
                XCTAssertEqual(try Data(contentsOf: artifacts[kind]), records[kind])
                XCTAssertFalse(FileManager.default.fileExists(atPath: sentinel.path))
                XCTAssertNil(identity.currentInstallationIdentifier())
            }
        }
    }

    func testCancelDanglingOrphanManualRecordsWithoutSentinelRemainsFenced() throws {
        for kind in 0..<3 {
            let base = temporaryRoot()
            let identity = BigSyncClientIdentity(
                synchronizerName: "cancel-dangling-orphan",
                containerName: "container",
                recordZoneID: CKRecordZone.ID(zoneName: "zone", ownerName: CKCurrentUserDefaultName),
                sharedStateBaseURL: base
            )
            let sentinel = BackupDetection.defaultSentinelURL(
                namespace: identity.durableStateNamespace, sharedBaseURL: base
            )
            let artifacts = [BackupDetection.manualRestoreIntentURL(sentinelURL: sentinel),
                             BackupDetection.restoreEventURL(sentinelURL: sentinel),
                             BackupDetection.completedManualRestoreReceiptURL(sentinelURL: sentinel)]
            try FileManager.default.createDirectory(at: base, withIntermediateDirectories: true)
            let destination = base.appendingPathComponent("missing-receipt").path
            try FileManager.default.createSymbolicLink(
                atPath: artifacts[kind].path, withDestinationPath: destination
            )
            XCTAssertThrowsError(try identity.cancelManualBackupRestoreIntent(
                transactionIdentifier: UUID()
            )) { error in
                XCTAssertEqual(error as? BigSyncManualBackupRestoreError, .stateAmbiguous)
            }
            XCTAssertEqual(
                try FileManager.default.destinationOfSymbolicLink(atPath: artifacts[kind].path),
                destination
            )
            XCTAssertFalse(FileManager.default.fileExists(atPath: sentinel.path))
            XCTAssertNil(identity.currentInstallationIdentifier())
        }
    }

    func testPublicManualRestoreRejectsDanglingMixedCompanions() throws {
        try assertMixedManualRestoreCompanionsRemainFenced(dangling: true)
    }

    func testPublicManualRestoreRejectsMalformedMixedCompanions() throws {
        try assertMixedManualRestoreCompanionsRemainFenced(dangling: false)
    }

    private func assertMixedManualRestoreCompanionsRemainFenced(dangling: Bool) throws {
        for kind in 0..<2 {
            let base = temporaryRoot()
            let identity = BigSyncClientIdentity(
                synchronizerName: "mixed-manual-artifacts",
                containerName: "container",
                recordZoneID: CKRecordZone.ID(zoneName: "zone", ownerName: CKCurrentUserDefaultName),
                sharedStateBaseURL: base
            )
            let installation = try identity.prepareInstallation()
            let transaction = UUID()
            let receipt = try BackupDetection.prepareManualRestoreIntent(
                namespace: identity.durableStateNamespace,
                transactionIdentifier: transaction, sharedSentinelBaseURL: base
            )
            XCTAssertEqual(receipt.oldInstallationIdentifier, installation)
            let sentinel = BackupDetection.defaultSentinelURL(
                namespace: identity.durableStateNamespace, sharedBaseURL: base
            )
            let intent = BackupDetection.manualRestoreIntentURL(sentinelURL: sentinel)
            let companion = [BackupDetection.restoreEventURL(sentinelURL: sentinel),
                             BackupDetection.completedManualRestoreReceiptURL(sentinelURL: sentinel)][kind]
            let sentinelBytes = try Data(contentsOf: sentinel)
            let intentBytes = try Data(contentsOf: intent)
            let malformedBytes = Data("malformed mixed companion".utf8)
            let destination = base.appendingPathComponent("missing-companion").path
            if dangling {
                try FileManager.default.createSymbolicLink(
                    atPath: companion.path, withDestinationPath: destination
                )
            } else {
                try malformedBytes.write(to: companion, options: .atomic)
            }
            for _ in 0..<2 {
                XCTAssertThrowsError(try identity.cancelManualBackupRestoreIntent(
                    transactionIdentifier: transaction
                )) { error in
                    XCTAssertEqual(error as? BigSyncManualBackupRestoreError, .stateAmbiguous)
                }
                // Direct raw cancellation must inspect companions itself;
                // public preflight is not a substitute for its locked check.
                XCTAssertThrowsError(try BackupDetection.cancelManualRestoreIntent(
                    namespace: identity.durableStateNamespace,
                    receipt: receipt, sharedSentinelBaseURL: base
                )) { error in
                    XCTAssertEqual(error as? BackupDetection.Error, .manualRestoreStateAmbiguous)
                }
                var replacementCount = 0
                var rollbackCount = 0
                XCTAssertThrowsError(try identity.withManualBackupRestore(
                    transactionIdentifier: transaction,
                    { replacementCount += 1 },
                    rollback: { rollbackCount += 1 }
                )) { error in
                    XCTAssertEqual(error as? BigSyncManualBackupRestoreError, .stateAmbiguous)
                }
                XCTAssertEqual(replacementCount, 0)
                XCTAssertEqual(rollbackCount, 0)
                XCTAssertEqual(try Data(contentsOf: sentinel), sentinelBytes)
                XCTAssertEqual(try Data(contentsOf: intent), intentBytes)
                if dangling {
                    XCTAssertEqual(try FileManager.default.destinationOfSymbolicLink(
                        atPath: companion.path
                    ), destination)
                } else {
                    XCTAssertEqual(try Data(contentsOf: companion), malformedBytes)
                }
                XCTAssertEqual(BackupDetection.installationIdentifier(sentinelURL: sentinel), installation)
                XCTAssertNil(identity.currentInstallationIdentifier())
                XCTAssertNil(identity.currentMutationJournalIdentity())
            }
        }
    }

    func testManualRestoreInspectionErrorsRemainAmbiguousWithMatchingIntent() throws {
        let namespace = "mixed-inspection-error"
        let base = temporaryRoot()
        _ = try BackupDetection.run(store: store, namespace: namespace, sharedSentinelBaseURL: base)
        let transaction = UUID()
        let receipt = try BackupDetection.prepareManualRestoreIntent(
            namespace: namespace, transactionIdentifier: transaction, sharedSentinelBaseURL: base
        )
        let sentinel = BackupDetection.defaultSentinelURL(namespace: namespace, sharedBaseURL: base)
        let intent = BackupDetection.manualRestoreIntentURL(sentinelURL: sentinel)
        let sentinelBytes = try Data(contentsOf: sentinel)
        let intentBytes = try Data(contentsOf: intent)
        for artifact in [intent, BackupDetection.restoreEventURL(sentinelURL: sentinel),
                         BackupDetection.completedManualRestoreReceiptURL(sentinelURL: sentinel)] {
            let manager = InspectionErrorFileManager(failingPath: artifact.path)
            for cancellation in [false, true] {
                XCTAssertThrowsError(try BackupDetection.manualRestorePreflight(
                    namespace: namespace, transactionIdentifier: transaction,
                    sharedSentinelBaseURL: base, fileManager: manager,
                    allowsAbsentManualRecordsForCancellation: cancellation
                )) { error in
                    XCTAssertEqual(error as? BackupDetection.Error, .manualRestoreStateAmbiguous)
                }
            }
            XCTAssertThrowsError(try BackupDetection.cancelManualRestoreIntent(
                namespace: namespace, receipt: receipt,
                sharedSentinelBaseURL: base, fileManager: manager
            )) { error in
                XCTAssertEqual(error as? BackupDetection.Error, .manualRestoreStateAmbiguous)
            }
            XCTAssertEqual(try Data(contentsOf: sentinel), sentinelBytes)
            XCTAssertEqual(try Data(contentsOf: intent), intentBytes)
        }
    }

    func testRawAndPublicCancellationRejectValidEventBeforeIdentityPublication() throws {
        let base = temporaryRoot()
        let identity = BigSyncClientIdentity(
            synchronizerName: "cancel-valid-event",
            containerName: "container",
            recordZoneID: CKRecordZone.ID(zoneName: "zone", ownerName: CKCurrentUserDefaultName),
            sharedStateBaseURL: base
        )
        _ = try identity.prepareInstallation()
        let transaction = UUID()
        let receipt = try BackupDetection.prepareManualRestoreIntent(
            namespace: identity.durableStateNamespace,
            transactionIdentifier: transaction, sharedSentinelBaseURL: base
        )
        XCTAssertThrowsError(try BackupDetection.beginManualRestore(
            namespace: identity.durableStateNamespace,
            transactionIdentifier: transaction, sharedSentinelBaseURL: base,
            sentinelPublisher: { _, _ in throw CocoaError(.fileWriteUnknown) }
        ))
        let sentinel = BackupDetection.defaultSentinelURL(
            namespace: identity.durableStateNamespace, sharedBaseURL: base
        )
        let artifacts = [sentinel, BackupDetection.manualRestoreIntentURL(sentinelURL: sentinel),
                         BackupDetection.restoreEventURL(sentinelURL: sentinel)]
        let bytes = try artifacts.map { try Data(contentsOf: $0) }
        XCTAssertThrowsError(try identity.cancelManualBackupRestoreIntent(
            transactionIdentifier: transaction
        )) { error in
            guard let error = error as? BigSyncManualBackupRestoreError,
                  case .handoffPending(let pending) = error else {
                return XCTFail("A valid event must remain noncancellable")
            }
            XCTAssertEqual(pending.transactionIdentifier, transaction)
        }
        XCTAssertThrowsError(try BackupDetection.cancelManualRestoreIntent(
            namespace: identity.durableStateNamespace,
            receipt: receipt, sharedSentinelBaseURL: base
        )) { error in
            XCTAssertEqual(error as? BackupDetection.Error, .manualRestoreStateAmbiguous)
        }
        for (artifact, original) in zip(artifacts, bytes) {
            XCTAssertEqual(try Data(contentsOf: artifact), original)
        }
        XCTAssertNil(identity.currentInstallationIdentifier())
    }

    func testRawManualIntentCancellationPreservesCompletedPredecessorAndIsIdempotent() throws {
        let namespace = "cancel-successor-intent"
        let base = temporaryRoot()
        _ = try BackupDetection.run(store: store, namespace: namespace, sharedSentinelBaseURL: base)
        let predecessor = try BackupDetection.beginManualRestore(
            namespace: namespace, transactionIdentifier: UUID(), sharedSentinelBaseURL: base
        )
        try BackupDetection.markRestoreResetCompleted(
            namespace: namespace,
            expectedEventIdentifier: predecessor.restoreEventIdentifier.uuidString.lowercased(),
            sharedSentinelBaseURL: base
        )
        let sentinel = BackupDetection.defaultSentinelURL(namespace: namespace, sharedBaseURL: base)
        let completed = BackupDetection.completedManualRestoreReceiptURL(sentinelURL: sentinel)
        let sentinelBytes = try Data(contentsOf: sentinel)
        let completedBytes = try Data(contentsOf: completed)
        let successor = try BackupDetection.prepareManualRestoreIntent(
            namespace: namespace, transactionIdentifier: UUID(), sharedSentinelBaseURL: base
        )
        XCTAssertEqual(successor.oldInstallationIdentifier, predecessor.newInstallationIdentifier)
        for _ in 0..<2 {
            try BackupDetection.cancelManualRestoreIntent(
                namespace: namespace, receipt: successor, sharedSentinelBaseURL: base
            )
            XCTAssertFalse(FileManager.default.fileExists(atPath:
                BackupDetection.manualRestoreIntentURL(sentinelURL: sentinel).path
            ))
            XCTAssertEqual(try Data(contentsOf: sentinel), sentinelBytes)
            XCTAssertEqual(try Data(contentsOf: completed), completedBytes)
        }
    }

    func testCancelMarkerOnlyRestorePreservesEvidenceWithoutPublishingIdentity() throws {
        let base = temporaryRoot()
        let identity = BigSyncClientIdentity(
            synchronizerName: "cancel-marker-only",
            containerName: "container",
            recordZoneID: CKRecordZone.ID(zoneName: "zone", ownerName: CKCurrentUserDefaultName),
            sharedStateBaseURL: base
        )
        let sentinel = BackupDetection.defaultSentinelURL(
            namespace: identity.durableStateNamespace, sharedBaseURL: base
        )
        let installed = temporaryRoot().appendingPathComponent("installed")
        _ = try BackupDetection.run(
            store: store, namespace: identity.durableStateNamespace, sentinelURL: installed
        )
        try simulateRestoredMarker(from: installed, to: sentinel)
        let marker = BackupDetection.markerURL(sentinelURL: sentinel)
        let bytes = try Data(contentsOf: marker)
        let transaction = UUID()
        for _ in 0..<2 {
            try identity.cancelManualBackupRestoreIntent(transactionIdentifier: transaction)
            XCTAssertEqual(try Data(contentsOf: marker), bytes)
            XCTAssertFalse(FileManager.default.fileExists(atPath: sentinel.path))
            XCTAssertNil(identity.currentInstallationIdentifier())
            XCTAssertNil(identity.currentMutationJournalIdentity())
            XCTAssertFalse(FileManager.default.fileExists(
                atPath: identity.synchronizationStateFileURL.path
            ))
            for url in [BackupDetection.manualRestoreIntentURL(sentinelURL: sentinel),
                        BackupDetection.restoreEventURL(sentinelURL: sentinel),
                        BackupDetection.completedManualRestoreReceiptURL(sentinelURL: sentinel)] {
                XCTAssertFalse(FileManager.default.fileExists(atPath: url.path))
            }
        }
        // Ordinary startup must still recognize the restored marker.
        _ = try identity.prepareInstallation()
        XCTAssertEqual(try Data(contentsOf: marker), bytes)
        XCTAssertTrue(BackupDetection.restoreResetIsRequired(
            namespace: identity.durableStateNamespace, sharedSentinelBaseURL: base
        ))
        XCTAssertNotNil(BackupDetection.restoreResetEventIdentifier(
            namespace: identity.durableStateNamespace, sharedSentinelBaseURL: base
        ))
    }

    func testCancelMismatchedManualIntentPreservesFenceAndBytes() throws {
        let base = temporaryRoot()
        let identity = BigSyncClientIdentity(
            synchronizerName: "cancel-mismatched-intent",
            containerName: "container",
            recordZoneID: CKRecordZone.ID(zoneName: "zone", ownerName: CKCurrentUserDefaultName),
            sharedStateBaseURL: base
        )
        let installation = try identity.prepareInstallation()
        let transaction = UUID()
        _ = try BackupDetection.prepareManualRestoreIntent(
            namespace: identity.durableStateNamespace,
            transactionIdentifier: transaction, sharedSentinelBaseURL: base
        )
        let sentinel = BackupDetection.defaultSentinelURL(
            namespace: identity.durableStateNamespace, sharedBaseURL: base
        )
        let intent = BackupDetection.manualRestoreIntentURL(sentinelURL: sentinel)
        let sentinelBytes = try Data(contentsOf: sentinel)
        let intentBytes = try Data(contentsOf: intent)
        XCTAssertThrowsError(try identity.cancelManualBackupRestoreIntent(
            transactionIdentifier: UUID()
        )) { error in
            XCTAssertEqual(error as? BigSyncManualBackupRestoreError, .transactionMismatch)
        }
        XCTAssertNil(identity.currentInstallationIdentifier())
        XCTAssertEqual(try Data(contentsOf: sentinel), sentinelBytes)
        XCTAssertEqual(try Data(contentsOf: intent), intentBytes)
        try identity.cancelManualBackupRestoreIntent(transactionIdentifier: transaction)
        XCTAssertFalse(FileManager.default.fileExists(atPath: intent.path))
        XCTAssertEqual(try Data(contentsOf: sentinel), sentinelBytes)
        XCTAssertEqual(identity.currentInstallationIdentifier(), installation)
    }

    func testClientIdentityRejectsMismatchedTransactionBeforeReplacement() throws {
        let base = temporaryRoot()
        let identity = BigSyncClientIdentity(
            synchronizerName: "manual-mismatch",
            containerName: "container",
            recordZoneID: CKRecordZone.ID(zoneName: "zone", ownerName: CKCurrentUserDefaultName),
            sharedStateBaseURL: base
        )
        _ = try identity.prepareInstallation()
        _ = try identity.withManualBackupRestore(
            transactionIdentifier: UUID(),
            {}
        )
        var replacementInvocationCount = 0
        XCTAssertThrowsError(try identity.withManualBackupRestore(
            transactionIdentifier: UUID(),
            {
                replacementInvocationCount += 1
            }
        )) { error in
            XCTAssertEqual(
                error as? BigSyncManualBackupRestoreError,
                .transactionMismatch
            )
        }
        XCTAssertEqual(replacementInvocationCount, 0)
    }

    func testClientIdentityRejectsMalformedRestoreEventBeforeReplacement() throws {
        let base = temporaryRoot()
        let identity = BigSyncClientIdentity(
            synchronizerName: "manual-malformed-event",
            containerName: "container",
            recordZoneID: CKRecordZone.ID(
                zoneName: "zone",
                ownerName: CKCurrentUserDefaultName
            ),
            sharedStateBaseURL: base
        )
        _ = try identity.prepareInstallation()
        let originalInstallationIdentifier = try XCTUnwrap(
            identity.currentInstallationIdentifier()
        )
        let sentinelURL = BackupDetection.defaultSentinelURL(
            namespace: identity.durableStateNamespace,
            sharedBaseURL: base
        )
        let eventURL = BackupDetection.restoreEventURL(sentinelURL: sentinelURL)
        try Data("incomplete manual restore receipt".utf8).write(
            to: eventURL,
            options: .atomic
        )
        var replacementInvocationCount = 0
        var rollbackInvocationCount = 0

        XCTAssertThrowsError(try identity.withManualBackupRestore(
            transactionIdentifier: UUID(),
            {
                replacementInvocationCount += 1
            },
            rollback: {
                rollbackInvocationCount += 1
            }
        )) { error in
            XCTAssertEqual(
                error as? BigSyncManualBackupRestoreError,
                .stateAmbiguous
            )
        }

        XCTAssertEqual(replacementInvocationCount, 0)
        XCTAssertEqual(rollbackInvocationCount, 0)
        XCTAssertNil(identity.currentInstallationIdentifier())
        XCTAssertEqual(
            BackupDetection.installationIdentifier(
                namespace: identity.durableStateNamespace,
                sharedSentinelBaseURL: base
            ),
            originalInstallationIdentifier
        )
        XCTAssertTrue(BackupDetection.restoreResetIsRequired(
            namespace: identity.durableStateNamespace,
            sharedSentinelBaseURL: base
        ))
    }

    func testManualRestoreDefersWhileAnotherClientHoldsSharedLease() throws {
        let namespace = "container.private.owner.zone"
        let base = temporaryRoot()
        let identity = BigSyncClientIdentity(
            synchronizerName: "lease-test",
            containerName: "container",
            recordZoneID: CKRecordZone.ID(
                zoneName: namespace,
                ownerName: CKCurrentUserDefaultName
            ),
            sharedStateBaseURL: base
        )
        _ = try identity.prepareInstallation()
        let leaseURL = BackupDetection.defaultSentinelURL(
            namespace: identity.durableStateNamespace,
            sharedBaseURL: base
        ).appendingPathExtension("lease")
        let peerDescriptor = Darwin.open(leaseURL.path, O_RDWR)
        XCTAssertGreaterThanOrEqual(peerDescriptor, 0)
        defer { Darwin.close(peerDescriptor) }
        XCTAssertEqual(flock(peerDescriptor, LOCK_SH), 0)

        var replacementRan = false
        XCTAssertThrowsError(try identity.withManualBackupRestore {
            replacementRan = true
        }) { error in
            XCTAssertEqual(
                error as? BigSyncClientIdentityLeaseError,
                .restoreInProgress
            )
        }
        XCTAssertFalse(replacementRan)

        XCTAssertEqual(flock(peerDescriptor, LOCK_UN), 0)
        let exclusiveProbeDescriptor = Darwin.open(leaseURL.path, O_RDWR)
        XCTAssertGreaterThanOrEqual(exclusiveProbeDescriptor, 0)
        XCTAssertEqual(
            flock(exclusiveProbeDescriptor, LOCK_EX | LOCK_NB),
            BigSyncClientIdentityLeaseRegistry.platformRetainsSharedLock ? -1 : 0,
            "A failed upgrade preserves the platform's idle restore fence"
        )
        Darwin.close(exclusiveProbeDescriptor)

        let replacementInstallation = try identity.withManualBackupRestore {
            replacementRan = true
        }
        XCTAssertTrue(replacementRan)
        XCTAssertEqual(
            identity.currentInstallationIdentifier(),
            replacementInstallation
        )
    }

    func testFailedReplacementRollsBackBeforeExclusiveLeaseIsReleased() throws {
        struct ExpectedFailure: Error {}
        let base = temporaryRoot()
        let identity = BigSyncClientIdentity(
            synchronizerName: "rollback-lease-test",
            containerName: "container",
            recordZoneID: CKRecordZone.ID(
                zoneName: "zone",
                ownerName: CKCurrentUserDefaultName
            ),
            sharedStateBaseURL: base
        )
        _ = try identity.prepareInstallation()
        let originalInstallationIdentifier = try XCTUnwrap(
            identity.currentInstallationIdentifier()
        )
        let leaseURL = BackupDetection.defaultSentinelURL(
            namespace: identity.durableStateNamespace,
            sharedBaseURL: base
        ).appendingPathExtension("lease")
        var rollbackRanUnderExclusiveLease = false
        var rollbackCount = 0

        XCTAssertThrowsError(try identity.withManualBackupRestore({
            throw ExpectedFailure()
        }, rollback: {
            rollbackCount += 1
            let peerDescriptor = Darwin.open(leaseURL.path, O_RDWR)
            XCTAssertGreaterThanOrEqual(peerDescriptor, 0)
            defer { Darwin.close(peerDescriptor) }
            rollbackRanUnderExclusiveLease = flock(
                peerDescriptor,
                LOCK_SH | LOCK_NB
            ) == -1
        })) { error in
            XCTAssertTrue(error is ExpectedFailure)
        }

        XCTAssertTrue(rollbackRanUnderExclusiveLease)
        XCTAssertEqual(rollbackCount, 1)
        XCTAssertEqual(
            identity.currentInstallationIdentifier(),
            originalInstallationIdentifier
        )
        XCTAssertFalse(BackupDetection.restoreResetIsRequired(
            namespace: identity.durableStateNamespace,
            sharedSentinelBaseURL: base
        ))
        let peerDescriptor = Darwin.open(leaseURL.path, O_RDWR)
        XCTAssertGreaterThanOrEqual(peerDescriptor, 0)
        defer { Darwin.close(peerDescriptor) }
        XCTAssertEqual(flock(peerDescriptor, LOCK_SH | LOCK_NB), 0)
    }

    func testRollbackFailurePropagatesWhileExclusiveLeaseIsHeld() throws {
        struct ReplacementFailure: Error {}
        struct RollbackFailure: Error {}
        let base = temporaryRoot()
        let identity = BigSyncClientIdentity(
            synchronizerName: "throwing-rollback-lease-test",
            containerName: "container",
            recordZoneID: CKRecordZone.ID(
                zoneName: "zone",
                ownerName: CKCurrentUserDefaultName
            ),
            sharedStateBaseURL: base
        )
        _ = try identity.prepareInstallation()
        let leaseURL = BackupDetection.defaultSentinelURL(
            namespace: identity.durableStateNamespace,
            sharedBaseURL: base
        ).appendingPathExtension("lease")
        var rollbackHeldExclusiveLease = false

        XCTAssertThrowsError(try identity.withManualBackupRestore({
            throw ReplacementFailure()
        }, rollback: {
            let peerDescriptor = Darwin.open(leaseURL.path, O_RDWR)
            XCTAssertGreaterThanOrEqual(peerDescriptor, 0)
            defer { Darwin.close(peerDescriptor) }
            rollbackHeldExclusiveLease = flock(
                peerDescriptor,
                LOCK_SH | LOCK_NB
            ) == -1
            throw RollbackFailure()
        })) { error in
            XCTAssertTrue(error is RollbackFailure)
        }

        XCTAssertTrue(rollbackHeldExclusiveLease)
        let peerDescriptor = Darwin.open(leaseURL.path, O_RDWR)
        XCTAssertGreaterThanOrEqual(peerDescriptor, 0)
        defer { Darwin.close(peerDescriptor) }
        XCTAssertEqual(flock(peerDescriptor, LOCK_SH | LOCK_NB), 0)
    }

    func testMutationGenerationObservesInstallationRotationAcrossProcesses()
    throws {
        let namespace = "container.private.owner.zone"
        let base = temporaryRoot()
        _ = try BackupDetection.run(
            store: store,
            namespace: namespace,
            sharedSentinelBaseURL: base
        )
        var configuration = Realm.Configuration()
        configuration.inMemoryIdentifier = UUID().uuidString
        configuration.objectTypes = [
            InstallationIdentityMutationObject.self,
            BigSyncPendingMutation.self,
        ]
        BigSyncMutationTracking.install(
            configurations: [configuration],
            excludedClassNames: [],
            installationIdentifierProvider: {
                BackupDetection.installationIdentifier(
                    namespace: namespace,
                    sharedSentinelBaseURL: base
                )
            }
        )
        let realm = try Realm(configuration: configuration)
        let object = InstallationIdentityMutationObject()
        object.id = "object"
        try realm.write {
            realm.add(object)
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let firstGeneration = try XCTUnwrap(
            realm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: InstallationIdentityMutationObject.className()
                    + ".object"
            )?.generation
        )
        let firstInstallation = try XCTUnwrap(
            BackupDetection.installationIdentifier(
                namespace: namespace,
                sharedSentinelBaseURL: base
            )
        )
        XCTAssertTrue(BigSyncPendingMutation.wasCreatedInInstallation(
            firstGeneration,
            installationIdentifier: firstInstallation
        ))

        let secondInstallation = try BackupDetection.beginManualRestore(
            namespace: namespace,
            transactionIdentifier: UUID(),
            sharedSentinelBaseURL: base
        ).newInstallationIdentifier
        try realm.write {
            object.refreshChangeMetadata(explicitlyModified: true)
        }
        let secondGeneration = try XCTUnwrap(
            realm.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: InstallationIdentityMutationObject.className()
                    + ".object"
            )?.generation
        )

        XCTAssertNotEqual(secondInstallation, firstInstallation)
        XCTAssertTrue(BigSyncPendingMutation.wasCreatedInInstallation(
            secondGeneration,
            installationIdentifier: secondInstallation
        ))
        XCTAssertFalse(BigSyncPendingMutation.wasCreatedInInstallation(
            secondGeneration,
            installationIdentifier: firstInstallation
        ))
    }

    func testFailedManualRestoreLeavesDurableRecoveryEvidence() throws {
        let namespace = "container.private.owner.zone"
        let base = temporaryRoot()
        _ = try BackupDetection.run(
            store: store,
            namespace: namespace,
            sharedSentinelBaseURL: base
        )
        let sentinelURL = BackupDetection.defaultSentinelURL(
            namespace: namespace,
            sharedBaseURL: base
        )
        let oldIdentifier = try XCTUnwrap(
            BackupDetection.installationIdentifier(sentinelURL: sentinelURL)
        )

        XCTAssertThrowsError(try BackupDetection.beginManualRestore(
            namespace: namespace,
            transactionIdentifier: UUID(),
            sharedSentinelBaseURL: base,
            sentinelPublisher: { _, _ in
                throw CocoaError(.fileWriteUnknown)
            }
        ))

        XCTAssertEqual(
            BackupDetection.installationIdentifier(sentinelURL: sentinelURL),
            oldIdentifier
        )
        XCTAssertEqual(
            try sentinelURL.resourceValues(
                forKeys: [.isExcludedFromBackupKey]
            ).isExcludedFromBackup,
            true
        )
        XCTAssertTrue(BackupDetection.restoreResetIsRequired(
            namespace: namespace,
            sharedSentinelBaseURL: base
        ))
        XCTAssertEqual(
            try BackupDetection.run(
                store: store,
                namespace: namespace,
                sharedSentinelBaseURL: base
            ),
            .regularLaunch
        )
    }

    func testRestoreEventPersistsUntilThatNamespaceAcknowledgesIt() throws {
        let namespace = "container.private.owner.zone"
        let installed = temporaryRoot().appendingPathComponent("installed")
        let restored = temporaryRoot().appendingPathComponent("restored")
        _ = try BackupDetection.run(store: store, namespace: namespace, sentinelURL: installed)
        try simulateRestoredMarker(from: installed, to: restored)

        XCTAssertEqual(
            try BackupDetection.run(store: store, namespace: namespace, sentinelURL: restored),
            .restoredFromBackup
        )
        let event = try XCTUnwrap(BackupDetection.restoreResetEventIdentifier(sentinelURL: restored))

        XCTAssertEqual(
            try BackupDetection.run(store: store, namespace: namespace, sentinelURL: restored),
            .regularLaunch
        )
        XCTAssertEqual(BackupDetection.restoreResetEventIdentifier(sentinelURL: restored), event)

        try BackupDetection.markRestoreResetCompleted(
            sentinelURL: restored,
            expectedEventIdentifier: event
        )
        XCTAssertNil(BackupDetection.restoreResetEventIdentifier(sentinelURL: restored))
    }

    func testRestoreAcknowledgementCannotDeleteANewerEvent() throws {
        let namespace = "container.private.owner.zone"
        let installed = temporaryRoot().appendingPathComponent("installed")
        let restored = temporaryRoot().appendingPathComponent("restored")
        _ = try BackupDetection.run(
            store: store,
            namespace: namespace,
            sentinelURL: installed
        )
        try simulateRestoredMarker(from: installed, to: restored)
        _ = try BackupDetection.run(
            store: store,
            namespace: namespace,
            sentinelURL: restored
        )
        let first = try XCTUnwrap(
            BackupDetection.restoreResetEventIdentifier(sentinelURL: restored)
        )
        let second = UUID().uuidString.lowercased()
        try Data("\(second)\n".utf8).write(
            to: BackupDetection.restoreEventURL(sentinelURL: restored),
            options: .atomic
        )

        XCTAssertThrowsError(try BackupDetection.markRestoreResetCompleted(
            sentinelURL: restored,
            expectedEventIdentifier: first
        ))
        XCTAssertEqual(
            BackupDetection.restoreResetEventIdentifier(sentinelURL: restored),
            second
        )
    }

    func testASecondRestoreReplacesTheCopiedRecoveryEvent() throws {
        let namespace = "container.private.owner.zone"
        let installed = temporaryRoot().appendingPathComponent("installed")
        let firstRestore = temporaryRoot().appendingPathComponent("restored-1")
        let secondRestore = temporaryRoot().appendingPathComponent("restored-2")
        _ = try BackupDetection.run(
            store: store,
            namespace: namespace,
            sentinelURL: installed
        )
        try simulateRestoredMarker(from: installed, to: firstRestore)
        XCTAssertEqual(try BackupDetection.run(
            store: store,
            namespace: namespace,
            sentinelURL: firstRestore
        ), .restoredFromBackup)
        let firstEvent = try XCTUnwrap(
            BackupDetection.restoreResetEventIdentifier(
                sentinelURL: firstRestore
            )
        )

        let secondMarker = BackupDetection.markerURL(
            sentinelURL: secondRestore
        )
        try FileManager.default.createDirectory(
            at: secondMarker.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )
        try FileManager.default.copyItem(
            at: BackupDetection.markerURL(sentinelURL: firstRestore),
            to: secondMarker
        )
        try FileManager.default.copyItem(
            at: BackupDetection.restoreEventURL(sentinelURL: firstRestore),
            to: BackupDetection.restoreEventURL(sentinelURL: secondRestore)
        )

        XCTAssertEqual(try BackupDetection.run(
            store: store,
            namespace: namespace,
            sentinelURL: secondRestore
        ), .restoredFromBackup)
        XCTAssertNotEqual(
            BackupDetection.restoreResetEventIdentifier(
                sentinelURL: secondRestore
            ),
            firstEvent
        )
    }

    func testFailedRestoreEventAcknowledgementRemainsRequired() throws {
        let namespace = "container.private.owner.zone"
        let installed = temporaryRoot().appendingPathComponent("installed")
        let restored = temporaryRoot().appendingPathComponent("restored")
        _ = try BackupDetection.run(
            store: store,
            namespace: namespace,
            sentinelURL: installed
        )
        try simulateRestoredMarker(from: installed, to: restored)
        _ = try BackupDetection.run(
            store: store,
            namespace: namespace,
            sentinelURL: restored
        )
        let event = try XCTUnwrap(
            BackupDetection.restoreResetEventIdentifier(sentinelURL: restored)
        )

        XCTAssertThrowsError(try BackupDetection.markRestoreResetCompleted(
            sentinelURL: restored,
            expectedEventIdentifier: event,
            completionSynchronizer: { _ in throw CocoaError(.fileWriteUnknown) }
        )) { error in
            XCTAssertEqual(
                error as? BackupDetection.Error,
                .restoreEventAcknowledgementVerificationFailed
            )
        }
        XCTAssertEqual(
            BackupDetection.restoreResetEventIdentifier(sentinelURL: restored),
            event
        )
    }

    func testMalformedRestoreEventFailsClosedAsRecoveryRequired() throws {
        let namespace = "container.private.owner.zone"
        let base = temporaryRoot()
        let sentinel = BackupDetection.defaultSentinelURL(
            namespace: namespace,
            sharedBaseURL: base
        )
        let eventURL = BackupDetection.restoreEventURL(sentinelURL: sentinel)
        try FileManager.default.createDirectory(
            at: eventURL.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )
        try Data([0xFF, 0x00]).write(to: eventURL, options: .atomic)

        XCTAssertNil(BackupDetection.restoreResetEventIdentifier(
            sentinelURL: sentinel
        ))
        XCTAssertTrue(BackupDetection.restoreResetIsRequired(
            namespace: namespace,
            sharedSentinelBaseURL: base
        ))
    }

    func testNamespacesSharingBaseRemainIndependent() throws {
        let sharedBase = temporaryRoot()
        let restoredBase = temporaryRoot()
        let first = "container.private.owner.first"
        let second = "container.private.owner.second"
        let firstInstalled = BackupDetection.defaultSentinelURL(namespace: first, sharedBaseURL: sharedBase)
        let firstRestored = BackupDetection.defaultSentinelURL(namespace: first, sharedBaseURL: restoredBase)

        _ = try BackupDetection.run(store: store, namespace: first, sharedSentinelBaseURL: sharedBase)
        try simulateRestoredMarker(from: firstInstalled, to: firstRestored)
        XCTAssertEqual(
            try BackupDetection.run(store: store, namespace: first, sharedSentinelBaseURL: restoredBase),
            .restoredFromBackup
        )
        let firstEvent = try XCTUnwrap(
            BackupDetection.restoreResetEventIdentifier(
                namespace: first,
                sharedSentinelBaseURL: restoredBase
            )
        )
        try BackupDetection.markRestoreResetCompleted(
            namespace: first,
            expectedEventIdentifier: firstEvent,
            sharedSentinelBaseURL: restoredBase
        )

        XCTAssertEqual(
            try BackupDetection.run(store: store, namespace: second, sharedSentinelBaseURL: restoredBase),
            .firstRun
        )
        XCTAssertFalse(BackupDetection.restoreResetIsRequired(
            namespace: second,
            sharedSentinelBaseURL: restoredBase
        ))
    }

    func testLaterClientReceivesItsOwnRestoreEventAfterFirstClientAcknowledges() throws {
        let first = "container.private.owner.first"
        let second = "container.private.owner.second"
        let installedBase = temporaryRoot()
        let restoredBase = temporaryRoot()
        let firstInstalled = BackupDetection.defaultSentinelURL(namespace: first, sharedBaseURL: installedBase)
        let secondInstalled = BackupDetection.defaultSentinelURL(namespace: second, sharedBaseURL: installedBase)
        let firstRestored = BackupDetection.defaultSentinelURL(namespace: first, sharedBaseURL: restoredBase)
        let secondRestored = BackupDetection.defaultSentinelURL(namespace: second, sharedBaseURL: restoredBase)

        _ = try BackupDetection.run(store: store, namespace: first, sharedSentinelBaseURL: installedBase)
        _ = try BackupDetection.run(store: store, namespace: second, sharedSentinelBaseURL: installedBase)
        try simulateRestoredMarker(from: firstInstalled, to: firstRestored)
        try simulateRestoredMarker(from: secondInstalled, to: secondRestored)

        XCTAssertEqual(try BackupDetection.run(
            store: store, namespace: first, sharedSentinelBaseURL: restoredBase
        ), .restoredFromBackup)
        let firstEvent = try XCTUnwrap(
            BackupDetection.restoreResetEventIdentifier(
                namespace: first,
                sharedSentinelBaseURL: restoredBase
            )
        )
        try BackupDetection.markRestoreResetCompleted(
            namespace: first,
            expectedEventIdentifier: firstEvent,
            sharedSentinelBaseURL: restoredBase
        )

        XCTAssertEqual(try BackupDetection.run(
            store: store, namespace: second, sharedSentinelBaseURL: restoredBase
        ), .restoredFromBackup)
        XCTAssertNil(BackupDetection.restoreResetEventIdentifier(
            namespace: first, sharedSentinelBaseURL: restoredBase
        ))
        XCTAssertNotNil(BackupDetection.restoreResetEventIdentifier(
            namespace: second, sharedSentinelBaseURL: restoredBase
        ))
    }

    func testFailedRestoreEventPersistenceLeavesSentinelAbsent() throws {
        let namespace = "container.private.owner.zone"
        let installed = temporaryRoot().appendingPathComponent("installed")
        let restored = temporaryRoot().appendingPathComponent("restored")
        _ = try BackupDetection.run(store: store, namespace: namespace, sentinelURL: installed)
        try simulateRestoredMarker(from: installed, to: restored)

        XCTAssertThrowsError(try BackupDetection.run(
            store: store,
            namespace: namespace,
            sentinelURL: restored,
            eventWriter: { _, _ in }
        )) { error in
            XCTAssertEqual(error as? BackupDetection.Error, .restoreEventPersistenceVerificationFailed)
        }
        XCTAssertFalse(FileManager.default.fileExists(atPath: restored.path))
    }

    func testFailedMarkerWriteCannotCreateFalseRestoreState() throws {
        let namespace = "container.private.owner.zone"
        let sentinel = temporaryRoot().appendingPathComponent("installed")
        let marker = BackupDetection.markerURL(sentinelURL: sentinel)

        XCTAssertThrowsError(try BackupDetection.run(
            store: store,
            namespace: namespace,
            sentinelURL: sentinel,
            markerWriter: { url, _ in
                try Data("partial marker".utf8).write(to: url, options: .atomic)
            }
        )) { error in
            XCTAssertEqual(error as? BackupDetection.Error, .markerPersistenceVerificationFailed)
        }
        XCTAssertTrue(FileManager.default.fileExists(atPath: sentinel.path))
        XCTAssertFalse(FileManager.default.fileExists(atPath: marker.path))

        let restoredSentinel = temporaryRoot().appendingPathComponent("restored")
        XCTAssertEqual(
            try BackupDetection.run(store: store, namespace: namespace, sentinelURL: restoredSentinel),
            .firstRun
        )
        XCTAssertNil(BackupDetection.restoreResetEventIdentifier(sentinelURL: restoredSentinel))
    }

    func testMarkerIsPublishedOnlyAfterFinalSentinelIsBackupExcluded() throws {
        let namespace = "container.private.owner.zone"
        let sentinel = temporaryRoot().appendingPathComponent("installed")
        var markerObservedExcludedSentinel = false

        XCTAssertEqual(try BackupDetection.run(
            store: store,
            namespace: namespace,
            sentinelURL: sentinel,
            markerWriter: { url, data in
                markerObservedExcludedSentinel = try sentinel.resourceValues(
                    forKeys: [.isExcludedFromBackupKey]
                ).isExcludedFromBackup == true
                try data.write(to: url, options: .atomic)
            }
        ), .firstRun)

        XCTAssertTrue(markerObservedExcludedSentinel)
        XCTAssertEqual(try sentinel.resourceValues(
            forKeys: [.isExcludedFromBackupKey]
        ).isExcludedFromBackup, true)
    }

    func testPreviouslyShippedUnexcludedSentinelWithMarkerFailsClosedAsRestore() throws {
        let namespace = "container.private.owner.zone"
        let installed = temporaryRoot().appendingPathComponent("installed")
        let restored = temporaryRoot().appendingPathComponent("restored")
        _ = try BackupDetection.run(
            store: store,
            namespace: namespace,
            sentinelURL: installed
        )
        try simulateRestoredMarker(from: installed, to: restored)
        try Data("previously shipped unsafe sentinel".utf8).write(
            to: restored,
            options: .atomic
        )
        XCTAssertNotEqual(try restored.resourceValues(
            forKeys: [.isExcludedFromBackupKey]
        ).isExcludedFromBackup, true)

        XCTAssertEqual(try BackupDetection.run(
            store: store,
            namespace: namespace,
            sentinelURL: restored
        ), .restoredFromBackup)
        XCTAssertNotNil(BackupDetection.restoreResetEventIdentifier(
            sentinelURL: restored
        ))
        XCTAssertEqual(try URL(fileURLWithPath: restored.path).resourceValues(
            forKeys: [.isExcludedFromBackupKey]
        ).isExcludedFromBackup, true)
    }
}
