import CloudKit
import Realm
import RealmSwift
import Combine
import Logging
#if DEBUG
import Darwin
#endif

public enum BigSyncDatasetConflictResolutionMode: Sendable {
    case adoptRemote
    case replaceRemoteWithLocal
}

private typealias BigSyncSynchronizationDeadline =
    BigSyncDeadlineRace<CloudKitSynchronizer.SynchronizationResult?>
private typealias BigSyncDeadlineOutcome = BigSyncSynchronizationDeadline.Outcome
private typealias BigSyncSynchronizationErrorHandler = @BigSyncBackgroundActor @Sendable (any Error) -> Void

/// A domain publication must be replayed by a fresh request with live
/// authority. An automatic tail would retain the failed request's context.
public struct BigSyncDomainPublicationRequiresNewRequest: Error, Sendable {
    public init() {}
}

@BigSyncBackgroundActor
private final class BigSyncSynchronizationErrorCapture {
    var error: (any Error)?
}

#if DEBUG
public enum BigSyncDebugDiagnosticEvent: String, Sendable {
    case appBackground, appForeground, remoteNotificationStarted
    case syncWorkerStarted, syncWorkerSettled
    case syncDeadlineStarted, syncDeadlineElapsed, syncCompleted, syncCancelled
    case syncAttemptCancelled, syncAttemptSettled
    case uploadAckChunkRequested, uploadAckChunkAdmitted, uploadAckChunkBodyStarted
    case uploadAckChunkCommitSubmitted
    case uploadAckChunkSettled, uploadAckChunkFailed
    case inboundApplyStarted, inboundApplySettled
    case backgroundExecutionStarted, backgroundExecutionInterrupted, backgroundExecutionSettled
}

/// Local development diagnostics only. Callers provide static event labels,
/// random correlation IDs, and aggregate counts or durations; no user or
/// record identity belongs in this log.
public enum BigSyncDebugDiagnostics {
    @TaskLocal public static var correlationID: UUID?

    private static let store = BigSyncDebugDiagnosticsStore(
        fileURL: FileManager.default.urls(
            for: .applicationSupportDirectory,
            in: .userDomainMask
        )[0]
            .appendingPathComponent("ManabiReader", isDirectory: true)
            .appendingPathComponent("debug-sync-diagnostics.log"),
        retainPreviousSession: true
    )

    public static func record(
        _ event: BigSyncDebugDiagnosticEvent,
        correlationID: UUID? = nil,
        count: Int? = nil,
        elapsedMilliseconds: UInt64? = nil
    ) {
        store.append(
            event: event,
            correlationID: correlationID ?? self.correlationID ?? UUID(),
            count: count,
            elapsedMilliseconds: elapsedMilliseconds
        )
    }

    public static func withCorrelationID<Result>(
        _ id: UUID,
        operation: () async throws -> Result
    ) async rethrows -> Result {
        try await $correlationID.withValue(id, operation: operation)
    }

    public static func exportText() -> String { store.snapshot() }

    static func currentOrNewCorrelationID() -> UUID { correlationID ?? UUID() }
}

final class BigSyncDebugDiagnosticsStore: @unchecked Sendable {
    private let fileURL: URL
    private let previousFileURL: URL
    private let maximumBytes: Int
    private let lock = NSLock()

    init(fileURL: URL, maximumBytes: Int = 64 * 1024, retainPreviousSession: Bool = false) {
        self.fileURL = fileURL
        previousFileURL = fileURL.appendingPathExtension("previous")
        self.maximumBytes = max(256, maximumBytes)
        if retainPreviousSession { rotateSession() }
    }

    func append(
        event: BigSyncDebugDiagnosticEvent,
        correlationID: UUID,
        count: Int?,
        elapsedMilliseconds: UInt64?
    ) {
        let uptime = DispatchTime.now().uptimeNanoseconds / 1_000_000
        var line = "uptime_ms=\(uptime) correlation=\(correlationID.uuidString) event=\(event.rawValue)"
        if let count { line += " count=\(count)" }
        if let elapsedMilliseconds { line += " elapsed_ms=\(elapsedMilliseconds)" }
        line += "\n"
        let bytes = Array(line.utf8)
        guard bytes.count <= maximumBytes else { return }
        lock.lock()
        defer { lock.unlock() }
        do {
            try FileManager.default.createDirectory(
                at: fileURL.deletingLastPathComponent(),
                withIntermediateDirectories: true
            )
            let attributes = try? FileManager.default.attributesOfItem(atPath: fileURL.path)
            let size = (attributes?[.size] as? NSNumber)?.intValue ?? 0
            if size + bytes.count > maximumBytes {
                // Preserve the previous process's crash evidence until the next
                // launch. Only replace this session's bounded log, atomically,
                // with this short record; normal events remain O_APPEND writes.
                try Data(bytes).write(to: fileURL, options: .atomic)
                return
            }
            let descriptor = open(fileURL.path, O_CREAT | O_WRONLY | O_APPEND, S_IRUSR | S_IWUSR)
            guard descriptor >= 0 else { return }
            defer { close(descriptor) }
            var offset = 0
            while offset < bytes.count {
                let written = bytes.withUnsafeBytes { buffer in
                    Darwin.write(descriptor, buffer.baseAddress!.advanced(by: offset), bytes.count - offset)
                }
                if written < 0 {
                    if errno == EINTR { continue }
                    return
                }
                guard written > 0 else { return }
                offset += written
            }
        } catch {
            // Diagnostics never alter synchronization, Realm writes, or app flow.
        }
    }

    func snapshot() -> String {
        lock.lock()
        defer { lock.unlock() }
        let previous = (try? Data(contentsOf: previousFileURL)) ?? Data()
        let current = (try? Data(contentsOf: fileURL)) ?? Data()
        return String(decoding: previous + current, as: UTF8.self)
    }

    private func rotateSession() {
        lock.lock()
        defer { lock.unlock() }
        rotateSessionContents()
    }

    private func rotateSessionContents() {
        do {
            guard FileManager.default.fileExists(atPath: fileURL.path) else { return }
            try? FileManager.default.removeItem(at: previousFileURL)
            try FileManager.default.moveItem(at: fileURL, to: previousFileURL)
        } catch {
            // Best effort: a failed diagnostic rotation cannot block sync.
        }
    }
}
#endif

/// Immutable failure evidence only; these identifiers grant no sync authority.
@_spi(CloudKitE2E)
public struct BigSyncSynchronizationFailure: Sendable {
    public enum Category: String, Sendable {
        case failed, attemptCancellation, explicitSynchronizationCancellation, requestCancellation
    }

    public let category: Category
    public let requestIdentifier: UUID
    public let attemptIdentifier: UUID
    public let runIdentifier: UUID?
    public let lastProgressStage: String?
    public let errorType: String
    public let errorDomain: String
    public let errorCode: Int
    public let errorDescription: String
    public let settlementTaskIsCancelled: Bool

    internal init(
        category: Category, requestIdentifier: UUID, attemptIdentifier: UUID,
        runIdentifier: UUID?, lastProgressStage: String?, error: Error
    ) {
        let bridged = error as NSError
        self.category = category
        self.requestIdentifier = requestIdentifier
        self.attemptIdentifier = attemptIdentifier
        self.runIdentifier = runIdentifier
        self.lastProgressStage = lastProgressStage
        errorType = String(reflecting: type(of: error))
        errorDomain = bridged.domain
        errorCode = bridged.code
        errorDescription = String(describing: error)
        settlementTaskIsCancelled = Task.isCancelled
    }
}

internal typealias BigSyncSynchronizationFailureHandler =
    @BigSyncBackgroundActor @Sendable (BigSyncSynchronizationFailure) -> Void

#if DEBUG
@BigSyncBackgroundActor
private final class BigSyncSynchronizationFailureCapture {
    var failure: BigSyncSynchronizationFailure?
}

/// DEBUG qualification surface for callers that must distinguish an actual
/// deadline from a completed request that legitimately produced no receipt.
/// This does not expose or transfer synchronization authority.
@_spi(CloudKitE2E)
public enum BigSyncCloudKitE2EDeadlineOutcome: Sendable {
    case completed(CloudKitSynchronizer.SynchronizationResult?)
    case failed(BigSyncSynchronizationFailure)
    case timedOut
    case cancelled
}
#endif

public struct BigSyncBackgroundWorkerConfiguration {
#if DEBUG
    @_spi(CloudKitE2E)
    public enum ProcessKillCheckpoint: String, Sendable {
        case localAcknowledgementBeforeTerminalPublication
        case terminalEvidenceBeforeCompletionDelivery
    }

    @_spi(CloudKitE2E)
    public typealias ProcessKillCheckpointHandler =
        @BigSyncBackgroundActor @Sendable (ProcessKillCheckpoint) async throws -> Void
#endif
    public typealias SynchronizationCompletionHandler =
        @BigSyncBackgroundActor @Sendable (
            CloudKitSynchronizer.SynchronizationResult
        ) async -> Void
    public typealias SynchronizationWillConsumeServerChangesHandler =
        CloudKitSynchronizer
            .SynchronizationWillConsumeServerChangesHandler
    public typealias DomainPrepublicationHandler =
        CloudKitSynchronizer.DomainPrepublicationHandler
    public typealias DomainPublicationScopeIdentifierProvider =
        CloudKitSynchronizer.DomainPublicationScopeIdentifierProvider
    public typealias DurablePublicationEvidenceHandler =
        @BigSyncBackgroundActor @Sendable (
            BigSyncDurablePublicationEvidence?
        ) async throws -> Void
    public typealias AccountScopeInvalidationHandler =
        @BigSyncBackgroundActor @Sendable (
            BigSyncAccountScopeInvalidationReason
        ) async throws -> Void
    public typealias InitialReplicaBindingAdmissionHandler =
        @BigSyncBackgroundActor @Sendable (
            BigSyncInitialReplicaBindingContext
        ) async throws -> Void

    let synchronizerName: String
    let containerName: String
    let configurations: [Realm.Configuration]
    let excludedClassNames: [String]
    let accountScopePropertyByClassName: [String: String]
    let priorityClassNames: [String]
    let suiteName: String?
    let recordZoneID: CKRecordZone.ID?
    /// Optional stable identity for durable local state while the active
    /// CloudKit transport zone is replaced or migrated.
    let durableStateRecordZoneID: CKRecordZone.ID?
    let logger: Logging.Logger
    let localState: BigSyncLocalStateConfiguration?
    let performsAccountAvailabilityPreflight: Bool
    let accountIdentifierProvider: CloudKitSynchronizer.AccountIdentifierProvider?
    let progressHandler: CloudKitSynchronizer.ProgressHandler?
    let synchronizationCompletionHandler: SynchronizationCompletionHandler?
    let synchronizationWillConsumeServerChangesHandler:
        SynchronizationWillConsumeServerChangesHandler?
    let domainPrepublicationHandler: DomainPrepublicationHandler?
    let domainPublicationScopeIdentifierProvider:
        DomainPublicationScopeIdentifierProvider?
    let durablePublicationEvidenceHandler:
        DurablePublicationEvidenceHandler?
    let accountScopeInvalidationHandler: AccountScopeInvalidationHandler?
    let initialReplicaBindingAdmissionHandler:
        InitialReplicaBindingAdmissionHandler?
    let accountReplacementPolicy: BigSyncCloudAccountReplacementPolicy
    let compatibilityVersion: Int
    var changeFeedOverride: (any CloudKitChangeFeed)?
    var recordStoreOverride: (any CloudKitRecordStore)?
#if DEBUG
    var processKillCheckpointHandler: ProcessKillCheckpointHandler?
#endif
    /// Production synchronizers never delete CloudKit zones. Only an isolated
    /// per-run test client may opt into deleting its own disposable zone.
    private(set) var allowsDisposableZoneDeletion: Bool

    public init(
        synchronizerName: String,
        containerName: String,
        configurations: [Realm.Configuration],
        mutationPolicy: BigSyncMutationPolicy,
        priorityObjectTypes: [RealmSwift.Object.Type] = [],
        suiteName: String? = nil,
        recordZoneID: CKRecordZone.ID? = nil,
        durableStateRecordZoneID: CKRecordZone.ID? = nil,
        localState: BigSyncLocalStateConfiguration? = nil,
        performsAccountAvailabilityPreflight: Bool = true,
        accountIdentifierProvider: CloudKitSynchronizer.AccountIdentifierProvider? = nil,
        progressHandler: CloudKitSynchronizer.ProgressHandler? = nil,
        synchronizationWillConsumeServerChangesHandler:
            SynchronizationWillConsumeServerChangesHandler? = nil,
        domainPrepublicationHandler: DomainPrepublicationHandler? = nil,
        domainPublicationScopeIdentifierProvider:
            DomainPublicationScopeIdentifierProvider? = nil,
        durablePublicationEvidenceHandler:
            DurablePublicationEvidenceHandler? = nil,
        synchronizationCompletionHandler: SynchronizationCompletionHandler? = nil,
        accountScopeInvalidationHandler: AccountScopeInvalidationHandler? = nil,
        initialReplicaBindingAdmissionHandler:
            InitialReplicaBindingAdmissionHandler? = nil,
        accountReplacementPolicy: BigSyncCloudAccountReplacementPolicy =
            .serverReconciliation,
        compatibilityVersion: Int = 0,
        logger: Logging.Logger
    ) throws {
        let zoneID = recordZoneID ?? CloudKitSynchronizer.defaultCustomZoneID
        let durableStateZoneID = durableStateRecordZoneID ?? zoneID
        let sharedStateBaseURL: URL
        if let localState {
            sharedStateBaseURL = localState.trackingRealmDirectoryURL
                .deletingLastPathComponent()
                .appendingPathComponent(
                    "BigSyncKitBackupDetection",
                    isDirectory: true
                )
        } else if let suiteName {
            guard let groupContainerURL = FileManager.default
                .containerURL(
                    forSecurityApplicationGroupIdentifier: suiteName
                ) else {
                preconditionFailure(
                    "BigSyncKit cannot resolve the configured App Group \(suiteName)"
                )
            }
            sharedStateBaseURL = groupContainerURL
                .appendingPathComponent("Library", isDirectory: true)
                .appendingPathComponent(
                    "Application Support",
                    isDirectory: true
                )
                .appendingPathComponent("BigSyncKit", isDirectory: true)
        } else {
            sharedStateBaseURL = FileManager.default.urls(
                for: .applicationSupportDirectory,
                in: .userDomainMask
            )[0].appendingPathComponent("BigSyncKit", isDirectory: true)
        }
        let clientIdentity = BigSyncClientIdentity(
            synchronizerName: synchronizerName,
            containerName: containerName,
            recordZoneID: durableStateZoneID,
            databaseScope: .private,
            sharedStateBaseURL: sharedStateBaseURL
        )
        let installationIdentifier: String
        do {
            installationIdentifier = try clientIdentity.prepareInstallation()
        } catch {
            throw error
        }
        let mutationJournalIdentityProvider:
            (@Sendable () throws -> BigSyncMutationJournalIdentity?)?
        if accountReplacementPolicy.usesDatasetReplicaBinding {
            let replicaBindingStore: any KeyValueStore =
                localState?.keyValueStore
                ?? FileKeyValueStore(
                    fileURL: clientIdentity.synchronizationStateFileURL
                )
            let replicaBindingKey = clientIdentity.durableStateNamespace
                + ".ReplicaBinding.v1"
            do {
                if let durableStore = replicaBindingStore
                    as? any DurableKeyValueStore {
                    try durableStore.prepareForUse()
                } else {
                    try replicaBindingStore.bigSyncValidateDurability()
                }
                _ = try BigSyncReplicaBindingStateStore.prepare(
                    store: replicaBindingStore,
                    key: replicaBindingKey,
                    installationIdentifier: installationIdentifier
                )
            } catch {
                throw error
            }
            let mutationIdentityReader =
                BigSyncMutationJournalIdentityReader(
                    clientIdentity: clientIdentity,
                    store: replicaBindingStore,
                    key: replicaBindingKey
                )
            mutationJournalIdentityProvider = {
                try mutationIdentityReader.currentThrowing()
            }
        } else {
            mutationJournalIdentityProvider = nil
        }
        if let mutationJournalIdentityProvider {
            mutationPolicy.install(
                configurations: configurations,
                mutationJournalIdentityProvider:
                    mutationJournalIdentityProvider
            )
        } else {
            mutationPolicy.install(
                configurations: configurations,
                installationIdentifierProvider: {
                    clientIdentity.currentInstallationIdentifier()
                }
            )
        }
        self.synchronizerName = synchronizerName
        self.containerName = containerName
        self.configurations = configurations
        self.excludedClassNames = mutationPolicy.excludedClassNames
        self.accountScopePropertyByClassName =
            mutationPolicy.accountScopePropertyByClassName
        self.priorityClassNames = priorityObjectTypes.map { $0.className() }
        self.suiteName = suiteName
        self.recordZoneID = recordZoneID
        self.durableStateRecordZoneID = durableStateRecordZoneID
        self.localState = localState
        self.performsAccountAvailabilityPreflight =
            performsAccountAvailabilityPreflight
        self.accountIdentifierProvider = accountIdentifierProvider
        self.progressHandler = progressHandler
        self.synchronizationWillConsumeServerChangesHandler =
            synchronizationWillConsumeServerChangesHandler
        self.domainPrepublicationHandler = domainPrepublicationHandler
        self.domainPublicationScopeIdentifierProvider =
            domainPublicationScopeIdentifierProvider
        self.durablePublicationEvidenceHandler =
            durablePublicationEvidenceHandler
        self.synchronizationCompletionHandler = synchronizationCompletionHandler
        self.accountScopeInvalidationHandler = accountScopeInvalidationHandler
        self.initialReplicaBindingAdmissionHandler =
            initialReplicaBindingAdmissionHandler
        self.accountReplacementPolicy = accountReplacementPolicy
        self.compatibilityVersion = compatibilityVersion
        self.changeFeedOverride = nil
        self.recordStoreOverride = nil
#if DEBUG
        self.processKillCheckpointHandler = nil
#endif
        self.allowsDisposableZoneDeletion = false
        self.logger = logger
    }

#if DEBUG
    /// Installs an observable transport wrapper for the isolated E2E client.
    /// Production configurations always use the default CloudKit transport.
    @_spi(CloudKitE2E)
    public mutating func installCloudKitE2ETransport(
        changeFeed: any CloudKitChangeFeed,
        recordStore: any CloudKitRecordStore
    ) {
        changeFeedOverride = changeFeed
        recordStoreOverride = recordStore
    }

    /// Installs deterministic process-death pauses at already-durable BigSync
    /// boundaries. The handler is E2E-only and production configurations have
    /// no corresponding opt-in surface.
    @_spi(CloudKitE2E)
    public mutating func installCloudKitE2EProcessKillCheckpointHandler(
        _ handler: @escaping ProcessKillCheckpointHandler
    ) {
        processKillCheckpointHandler = handler
    }

    /// Grants the destructive zone-deletion capability only to Manabi's
    /// isolated, per-run CloudKit E2E client. This is SPI rather than a public
    /// boolean so an ordinary debug synchronizer cannot opt an arbitrary app
    /// zone into deletion.
    @_spi(CloudKitE2E)
    @discardableResult
    public mutating func authorizeDisposableZoneDeletionForE2E(runID: UUID) -> Bool {
        let canonicalRunID = runID.uuidString.lowercased()
        let expectedZoneName = "ManabiPlatform.e2e.v2.\(canonicalRunID)"
        guard let recordZoneID,
              recordZoneID.ownerName == CKCurrentUserDefaultName,
              recordZoneID.zoneName == expectedZoneName,
              synchronizerName == "\(expectedZoneName).cleanup",
              let localState else {
            return false
        }

        let trackingParent = localState.trackingRealmDirectoryURL
            .standardizedFileURL
            .deletingLastPathComponent()
        let assetParent = localState.assetDirectoryURL
            .standardizedFileURL
            .deletingLastPathComponent()
        let phase = trackingParent.lastPathComponent
        let runRoot = trackingParent.deletingLastPathComponent()
        guard trackingParent == assetParent,
              phase == "cleanup",
              runRoot.lastPathComponent == canonicalRunID,
              runRoot.deletingLastPathComponent().lastPathComponent == "CloudKitE2E" else {
            return false
        }
        allowsDisposableZoneDeletion = true
        return true
    }
#endif

}

@globalActor
public actor BigSyncBackgroundActor {
    public static let shared = BigSyncBackgroundActor()
    private static let initialSynchronizationDelayNanoseconds: UInt64 = 10_000_000_000

    private weak var synchronizerDelegate: RealmSwiftAdapterDelegate?
    private let accountAvailabilityGate: CloudKitAccountAvailabilityGate
    @BigSyncBackgroundActor
    private var initialSynchronizationTask: Task<Void, Never>?
    @BigSyncBackgroundActor
    private var accountAvailabilityRetryTask: Task<Void, Never>? {
        didSet { if accountAvailabilityRetryTask == nil { retryOwner = nil } }
    }
    @BigSyncBackgroundActor
    private var retryOwner: (@Sendable () -> Bool)?
    @BigSyncBackgroundActor
    private var resumeDeferredRetry = false
    @BigSyncBackgroundActor
    private var accountRetryStopGeneration = UUID()
    @BigSyncBackgroundActor
    private var publicationRestorationTask: Task<Void, Never>?
    @BigSyncBackgroundActor
    private var publicationRestorationAttemptID = UUID()
    @BigSyncBackgroundActor
    private var publicationRestorationDidSucceed = true
    @BigSyncBackgroundActor
    private var publicationRestorationOperation: (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
#if DEBUG
    @BigSyncBackgroundActor
    private var cloudKitE2ELastRestoredPublicationEvidence:
        BigSyncDurablePublicationEvidence?
#endif
    @BigSyncBackgroundActor
    private var performsAccountAvailabilityPreflight = true
    @BigSyncBackgroundActor
    public private(set) var realmSynchronizer: CloudKitSynchronizer?
    @BigSyncBackgroundActor
    public private(set) var logger: Logging.Logger?

    public init() {
        accountAvailabilityGate = CloudKitAccountAvailabilityGate()
    }

    init(accountAvailabilityGate: CloudKitAccountAvailabilityGate) {
        self.accountAvailabilityGate = accountAvailabilityGate
    }

    @BigSyncBackgroundActor
    public func configure(_ configuration: BigSyncBackgroundWorkerConfiguration) throws {
        precondition(
            realmSynchronizer == nil,
            "BigSyncKit worker configuration is one-shot; await shutdown before introducing runtime replacement"
        )
        logger = configuration.logger

        let accountStatusProvider:
            CloudKitSynchronizer.AccountStatusProvider? =
                configuration.performsAccountAvailabilityPreflight
                    ? nil
                    : { @Sendable in .available }
        let synchronizer = try CloudKitSynchronizer.privateSynchronizer(
            synchronizerName: configuration.synchronizerName,
            containerName: configuration.containerName,
            configurations: configuration.configurations,
            excludedClassNames: configuration.excludedClassNames,
            accountScopePropertyByClassName:
                configuration.accountScopePropertyByClassName,
            priorityClassNames: configuration.priorityClassNames,
            committedInboundIdentityDeliveryEnabled:
                configuration.domainPrepublicationHandler != nil,
            suiteName: configuration.suiteName,
            recordZoneID: configuration.recordZoneID,
            durableStateRecordZoneID:
                configuration.durableStateRecordZoneID,
            localState: configuration.localState,
            accountIdentifierProvider: configuration.accountIdentifierProvider,
            accountStatusProvider: accountStatusProvider,
            progressHandler: configuration.progressHandler,
            changeFeed: configuration.changeFeedOverride,
            recordStore: configuration.recordStoreOverride,
            allowsDisposableZoneDeletion: configuration.allowsDisposableZoneDeletion,
            initialReplicaBindingAdmissionHandler:
                configuration.initialReplicaBindingAdmissionHandler,
            accountReplacementPolicy: configuration.accountReplacementPolicy,
            compatibilityVersion: configuration.compatibilityVersion,
            logger: configuration.logger
        )

        realmSynchronizer = synchronizer
        synchronizer.synchronizationWillConsumeServerChangesHandler =
            configuration.synchronizationWillConsumeServerChangesHandler
        synchronizer.domainPrepublicationHandler =
            configuration.domainPrepublicationHandler
        synchronizer.domainPublicationScopeIdentifierProvider =
            configuration.domainPublicationScopeIdentifierProvider
        synchronizer.accountScopeInvalidationHandler =
            configuration.accountScopeInvalidationHandler
#if DEBUG
        synchronizer.processKillCheckpointHandler =
            configuration.processKillCheckpointHandler
#endif
        performsAccountAvailabilityPreflight =
            configuration.performsAccountAvailabilityPreflight
        synchronizer.synchronizationCompletionHandler =
            configuration.synchronizationCompletionHandler
#if DEBUG
        cloudKitE2ELastRestoredPublicationEvidence = nil
#endif

        installPublicationRestoration(
            for: synchronizer,
            deliveringTo: configuration.durablePublicationEvidenceHandler
        )

        (synchronizer.modelAdapters.first as? RealmSwiftAdapter)?.mergePolicy = .custom

        let compatibilityVersion = synchronizer.compatibilityVersion
        configuration.logger.info("QSCloudKitSynchronizer >> Local compatibility version: \(compatibilityVersion)")

        scheduleInitialSynchronization(for: synchronizer)
    }

    @BigSyncBackgroundActor
    private func scheduleInitialSynchronization(
        for synchronizer: CloudKitSynchronizer,
        delayNanoseconds: UInt64 = BigSyncBackgroundActor.initialSynchronizationDelayNanoseconds
    ) {
        initialSynchronizationTask?.cancel()
        initialSynchronizationTask = Task(priority: .utility) { @BigSyncBackgroundActor [weak self] in
            do {
                try await Task.sleep(nanoseconds: delayNanoseconds)
            } catch {
                return
            }
            guard !Task.isCancelled, let self, self.realmSynchronizer === synchronizer else { return }
            _ = await self.synchronizeCloudKit(
                expectedSynchronizer: synchronizer, wakeup: self.initialSynchronizationTask
            )
        }
    }

    @BigSyncBackgroundActor
    private func installPublicationRestoration(
        for synchronizer: CloudKitSynchronizer,
        deliveringTo restorationHandler: BigSyncBackgroundWorkerConfiguration.DurablePublicationEvidenceHandler?
    ) {
        synchronizer.hasSupersededColdStartPublicationRestoration = false
        if let restorationHandler {
            publicationRestorationDidSucceed = false
            publicationRestorationOperation = { [weak self] in
                let delivered = try await synchronizer.restoreDurablePublicationEvidence(
                    deliveringTo: { evidence in
                        try await restorationHandler(evidence)
#if DEBUG
                        await self?.recordRestoredPublicationEvidence(evidence)
#endif
                    }
                )
                guard delivered else { throw CancellationError() }
            }
            startPublicationRestorationIfNeeded()
        } else {
            publicationRestorationTask = nil
            publicationRestorationOperation = nil
            publicationRestorationDidSucceed = true
        }
    }

#if DEBUG
    @BigSyncBackgroundActor
    private func recordRestoredPublicationEvidence(
        _ evidence: BigSyncDurablePublicationEvidence?
    ) {
        cloudKitE2ELastRestoredPublicationEvidence = evidence
    }

    /// Waits only for configuration's pre-sync restoration task. It does not
    /// begin or request a synchronization drain.
    @_spi(CloudKitE2E)
    @BigSyncBackgroundActor
    public func awaitCloudKitE2EPublicationRestoration()
        async -> BigSyncDurablePublicationEvidence? {
        await publicationRestorationTask?.value
        guard publicationRestorationDidSucceed else { return nil }
        return cloudKitE2ELastRestoredPublicationEvidence
    }
#endif

    @BigSyncBackgroundActor
    public func hasInboundSemanticQuarantine(
        entityType: String,
        accountScopeIdentifier: String,
        semanticScopeIdentifier: String? = nil
    ) throws -> Bool {
        guard let adapter = realmSynchronizer?.modelAdapters.first
                as? RealmSwiftAdapter else {
            return false
        }
        return try adapter.hasInboundSemanticQuarantine(
            entityType: entityType,
            accountScopeIdentifier: accountScopeIdentifier,
            semanticScopeIdentifier: semanticScopeIdentifier
        )
    }

    @BigSyncBackgroundActor
    public func serverRecordEvidence(
        recordName: String,
        expectedEntityType: String
    ) throws -> BigSyncServerRecordEvidence? {
        guard let adapter = realmSynchronizer?.modelAdapters.first
                as? RealmSwiftAdapter else {
            return nil
        }
        return try adapter.serverRecordEvidence(
            recordName: recordName,
            expectedEntityType: expectedEntityType
        )
    }

    /// Current-account membership catalog at the latest consumed server
    /// boundary. Target-Realm presence is deliberately not consulted.
    @BigSyncBackgroundActor
    public func serverRecordEvidence(
        entityTypes: Set<String>
    ) throws -> [BigSyncServerRecordEvidence] {
        guard let adapter = realmSynchronizer?.modelAdapters.first
                as? RealmSwiftAdapter else {
            throw RealmSwiftAdapterError.setupUnavailable
        }
        return try adapter.serverRecordEvidence(entityTypes: entityTypes)
    }

    @BigSyncBackgroundActor
    public func currentServerBoundaryIdentifier() throws -> String? {
        guard let synchronizer = realmSynchronizer,
              let adapter = synchronizer.modelAdapters.first
                as? RealmSwiftAdapter else {
            return nil
        }
        return try adapter.currentServerBoundaryIdentifier(
            containerIdentifier: synchronizer.containerIdentifier,
            databaseScope: synchronizer.database.databaseScope
        )
    }

#if DEBUG
    @_spi(CloudKitE2E)
    @BigSyncBackgroundActor
    public func cloudKitE2EDurablePublicationEvidence() throws
        -> BigSyncDurablePublicationEvidence? {
        try realmSynchronizer?.cloudKitE2EDurablePublicationEvidence()
    }

    @_spi(CloudKitE2E)
    @BigSyncBackgroundActor
    public func cloudKitE2EPendingTrackingGenerations(
        recordNames: Set<String>
    ) throws -> [String: String] {
        guard let adapter = realmSynchronizer?.modelAdapters.first
                as? RealmSwiftAdapter else {
            throw RealmSwiftAdapterError.setupUnavailable
        }
        return try adapter.cloudKitE2EPendingTrackingGenerations(
            recordNames: recordNames
        )
    }
#endif

    /// Read-only inventory used by account-fenced model cutovers. The
    /// inventory never clears or acknowledges the sole mutation journal.
    @BigSyncBackgroundActor
    public func pendingMutationInventory(
        entityTypes: Set<String>
    ) throws -> [BigSyncPendingMutationInventoryItem] {
        guard let adapter = realmSynchronizer?.modelAdapters.first
                as? RealmSwiftAdapter else {
            throw RealmSwiftAdapterError.setupUnavailable
        }
        return try adapter.pendingMutationInventory(
            entityTypes: entityTypes
        )
    }

    @BigSyncBackgroundActor
    private func startPublicationRestorationIfNeeded() {
        guard publicationRestorationTask == nil,
              !publicationRestorationDidSucceed,
              let synchronizer = realmSynchronizer,
              synchronizer.accountRequestRetryDelayNanoseconds == nil,
              let operation = publicationRestorationOperation else { return }
        let attemptID = UUID()
        let retryStopGeneration = accountRetryStopGeneration
        publicationRestorationAttemptID = attemptID
        publicationRestorationTask = Task(priority: .utility) { @BigSyncBackgroundActor [weak self] in
            do {
                try await operation()
                guard let self, self.publicationRestorationAttemptID == attemptID else { return }
                self.publicationRestorationDidSucceed = true
            } catch {
                guard let self, self.realmSynchronizer === synchronizer else { return }
                let ownsRestoration = self.publicationRestorationAttemptID == attemptID
                // A failure before the first foreground request must not
                // consume that request just joining an already-failed task.
                if ownsRestoration { self.publicationRestorationTask = nil }
                let constraints = CloudKitRetryConstraints(error)
                synchronizer.retainAccountRequestRetryFloor(constraints.serverMinimum)
                if self.accountRetryStopGeneration == retryStopGeneration {
                    let allowsRetry = constraints.allowsAccountAvailabilityRetry
                    if !allowsRetry,
                       constraints.serverMinimum != nil
                           || (ownsRestoration && constraints.blocksAccountOperations) {
                        self.stopAutomaticAccountRetries()
                    } else if allowsRetry, constraints.requiresDeferredRetry {
                        if ownsRestoration {
                            self.scheduleAccountAvailabilityRetry(expectedSynchronizer: synchronizer)
                        } else if let minimum = constraints.serverMinimum, minimum > 0 {
                            self.resumeDeferredRetry = true
                        }
                    }
                }
                guard ownsRestoration else { return }
                if !(error is CancellationError) {
                    self.logger?.error("QSCloudKitSynchronizer >> Could not restore terminal publication evidence: \(error)")
                }
            }
        }
    }

    @BigSyncBackgroundActor
    @discardableResult
    public func synchronizeCloudKit(ifCurrent: @escaping @Sendable () -> Bool = { true })
        async -> CloudKitSynchronizer.SynchronizationResult? {
        guard ifCurrent() else { return nil }
        return await synchronizeCloudKit(failureHandler: nil, ifCurrent: ifCurrent)
    }

    @BigSyncBackgroundActor
    private func synchronizeCloudKit(
        failureHandler: BigSyncSynchronizationFailureHandler?,
        errorHandler: BigSyncSynchronizationErrorHandler? = nil,
        requiredSynchronizer: CloudKitSynchronizer? = nil,
        ifCurrent: @escaping @Sendable () -> Bool = { true }
    ) async -> CloudKitSynchronizer.SynchronizationResult? {
        // A cancelled or superseded caller must not retire valid startup or
        // retry work belonging to another request or worker.
        guard !Task.isCancelled, ifCurrent(),
              requiredSynchronizer == nil || realmSynchronizer === requiredSynchronizer else { return nil }

        guard let realmSynchronizer else {
            // No worker can own a pending wakeup. A configured worker keeps
            // its timers until this request actually wins admission below.
            retireWakeups(winner: nil)
            logger?.warning("QSCloudKitSynchronizer >> Synchronization requested before background synchronizer configuration completed")
            return nil
        }

        return await synchronizeCloudKit(
            expectedSynchronizer: realmSynchronizer,
            failureHandler: failureHandler,
            errorHandler: errorHandler,
            ifCurrent: ifCurrent
        )
    }

    /// Bounds result acceptance from worker-actor entry even when an underlying
    /// CloudKit await does not cooperate with task cancellation. Scheduling may
    /// delay delivery but cannot renew the deadline. The losing request is
    /// cancelled and fenced; shared synchronization may finish for other waiters.
    /// This is not a rollback of CloudKit work already accepted by the server.
    @BigSyncBackgroundActor
    @discardableResult
    public func synchronizeCloudKit(
        deadlineNanoseconds: UInt64
    ) async -> CloudKitSynchronizer.SynchronizationResult? {
        switch await synchronizationDeadlineOutcome(BigSyncSynchronizationDeadline(
            durationNanoseconds: deadlineNanoseconds
        )) {
        case .completed(let result):
            return result
        case .timedOut:
            logger?.warning(
                "QSCloudKitSynchronizer >> Lifecycle synchronization deadline elapsed"
            )
            return nil
        case .cancelled:
            return nil
        }
    }

    /// Await one lifecycle request against the captured worker. A failed drain's
    /// error is delivered only after that drain has settled this waiter.
    @BigSyncBackgroundActor
    public func synchronizeCloudKit(
        untilUptimeNanoseconds deadline: UInt64,
        expectedSynchronizer: CloudKitSynchronizer
    ) async throws -> CloudKitSynchronizer.SynchronizationResult? {
        let failure = BigSyncSynchronizationErrorCapture()
        let outcome = await synchronizationDeadlineOutcome(
            BigSyncSynchronizationDeadline(untilUptimeNanoseconds: deadline),
            errorHandler: { failure.error = $0 },
            requiredSynchronizer: expectedSynchronizer
        )
        switch outcome {
        case .completed(let result):
            if let error = failure.error { throw error }
            return result
        case .timedOut:
            logger?.warning("QSCloudKitSynchronizer >> Lifecycle synchronization deadline elapsed")
            return nil
        case .cancelled:
            throw CancellationError()
        }
    }

    /// Preserve the lifecycle caller’s original budget across launch preparation.
    @BigSyncBackgroundActor
    @discardableResult
    public func synchronizeCloudKit(
        untilUptimeNanoseconds deadline: UInt64
    ) async -> CloudKitSynchronizer.SynchronizationResult? {
        switch await synchronizationDeadlineOutcome(BigSyncSynchronizationDeadline(
            untilUptimeNanoseconds: deadline
        )) {
        case .completed(let result): return result
        case .timedOut, .cancelled: return nil
        }
    }

#if DEBUG
    /// Duration compatibility entry: its budget starts on this worker actor.
    /// A caller with an existing cutoff must use the uptime overload below.
    @_spi(CloudKitE2E)
    @BigSyncBackgroundActor
    public func cloudKitE2ESynchronizeCloudKit(
        deadlineNanoseconds: UInt64
    ) async -> BigSyncCloudKitE2EDeadlineOutcome {
        await cloudKitE2EDeadlineOutcome(BigSyncSynchronizationDeadline(
            durationNanoseconds: deadlineNanoseconds
        ))
    }

    /// Consume the caller's original DispatchTime uptime cutoff without
    /// renewing time spent logging, waiting for this actor, or making retries.
    /// The cutoff belongs to this process/clock, not a durable sync authority.
    /// Expired admission preserves other requests' startup and retry work.
    @_spi(CloudKitE2E)
    @BigSyncBackgroundActor
    public func cloudKitE2ESynchronizeCloudKit(
        untilUptimeNanoseconds deadline: UInt64
    ) async -> BigSyncCloudKitE2EDeadlineOutcome {
        await cloudKitE2EDeadlineOutcome(BigSyncSynchronizationDeadline(
            untilUptimeNanoseconds: deadline
        ))
    }

    @BigSyncBackgroundActor
    private func cloudKitE2EDeadlineOutcome(
        _ race: BigSyncSynchronizationDeadline
    ) async -> BigSyncCloudKitE2EDeadlineOutcome {
        let capture = BigSyncSynchronizationFailureCapture()
        switch await synchronizationDeadlineOutcome(race, failureHandler: { failure in
            capture.failure = failure
        }) {
        case .completed(let result):
            if let failure = capture.failure { return .failed(failure) }
            return .completed(result)
        case .timedOut:
            return .timedOut
        case .cancelled:
            return .cancelled
        }
    }
#endif

    @BigSyncBackgroundActor
    private func synchronizationDeadlineOutcome(
        _ race: BigSyncSynchronizationDeadline,
        failureHandler: BigSyncSynchronizationFailureHandler? = nil,
        errorHandler: BigSyncSynchronizationErrorHandler? = nil,
        requiredSynchronizer: CloudKitSynchronizer? = nil
    ) async -> BigSyncDeadlineOutcome {
        // Constructing the immutable clock owner grants no admission. Do not
        // schedule any request for an already-cancelled lifecycle caller.
        guard !Task.isCancelled else { return .cancelled }

        guard race.remainingNanoseconds > 0 else {
            return Task.isCancelled ? .cancelled : .timedOut
        }
#if DEBUG
        let diagnosticCorrelationID = BigSyncDebugDiagnostics.currentOrNewCorrelationID()
        let diagnosticStartedAt = DispatchTime.now().uptimeNanoseconds
        BigSyncDebugDiagnostics.record(.syncDeadlineStarted, correlationID: diagnosticCorrelationID)
#endif
        let synchronizationTask = Task { @BigSyncBackgroundActor [weak self] in
            guard !Task.isCancelled else {
                await race.resolve(.cancelled)
                return
            }
            guard race.remainingNanoseconds > 0 else {
                await race.resolve(.timedOut)
                return
            }
            let result = await self?.synchronizeCloudKit(
                failureHandler: failureHandler,
                errorHandler: errorHandler,
                requiredSynchronizer: requiredSynchronizer
            )
            await race.resolve(.completed(result))
        }
        let deadlineTask = Task.detached { [race] in
            await race.waitUntilDeadline()
        }

        let outcome = await withTaskCancellationHandler {
            await race.value()
        } onCancel: {
            synchronizationTask.cancel()
#if DEBUG
            BigSyncDebugDiagnostics.record(.syncCancelled, correlationID: diagnosticCorrelationID)
#endif
            // This task settles only the local race actor. It does not cancel,
            // replace, or otherwise mutate a shared synchronizer.
            Task { await race.resolve(.cancelled) }
        }
        synchronizationTask.cancel()
        deadlineTask.cancel()
        // Race settlement and caller delivery are distinct boundaries. If the
        // caller was cancelled after the race won but before this request
        // returned, cancellation still owns delivery and must not be reported
        // as a completed request or lifecycle timeout.
        if Task.isCancelled { return .cancelled }
#if DEBUG
        if case .timedOut = outcome {
            BigSyncDebugDiagnostics.record(
                .syncDeadlineElapsed,
                correlationID: diagnosticCorrelationID,
                elapsedMilliseconds: (DispatchTime.now().uptimeNanoseconds - diagnosticStartedAt) / 1_000_000
            )
        } else if case .completed(_) = outcome {
            BigSyncDebugDiagnostics.record(
                .syncCompleted,
                correlationID: diagnosticCorrelationID,
                elapsedMilliseconds: (DispatchTime.now().uptimeNanoseconds - diagnosticStartedAt) / 1_000_000
            )
        }
#endif
        return outcome
    }

    /// Keep scheduled work cancellable through restoration and preflight.
    /// Only a settled request may supersede another wakeup, and the winner
    /// must release its own handle without cancelling itself.
    @BigSyncBackgroundActor
    private func retireWakeups(winner: Task<Void, Never>?) {
        if initialSynchronizationTask != winner { initialSynchronizationTask?.cancel() }
        if accountAvailabilityRetryTask != winner { accountAvailabilityRetryTask?.cancel() }
        initialSynchronizationTask = nil
        accountAvailabilityRetryTask = nil
        resumeDeferredRetry = false
    }

    /// An account stop invalidates automatic wakeups and preflights already
    /// in progress. A new explicit request can still validate after the floor.
    @BigSyncBackgroundActor
    private func stopAutomaticAccountRetries(winner: Task<Void, Never>? = nil) {
        accountRetryStopGeneration = UUID()
        retireWakeups(winner: winner)
    }

    @BigSyncBackgroundActor
    private func synchronizeCloudKit(
        expectedSynchronizer: CloudKitSynchronizer,
        wakeup: Task<Void, Never>? = nil,
        failureHandler: BigSyncSynchronizationFailureHandler? = nil,
        errorHandler: BigSyncSynchronizationErrorHandler? = nil,
        ifCurrent: @escaping @Sendable () -> Bool = { true }
    ) async -> CloudKitSynchronizer.SynchronizationResult? {
        guard !Task.isCancelled, ifCurrent(),
              realmSynchronizer === expectedSynchronizer else {
            return nil
        }
        let retryStopGeneration = accountRetryStopGeneration
        defer {
            // A newer foreground lifecycle can arrive while the old timer is
            // still sleeping. Adopt only an obsolete owner, keeping the exact
            // timer, the retry budget and the server's minimum delay.
            if wakeup == nil, !Task.isCancelled, ifCurrent(),
               realmSynchronizer === expectedSynchronizer,
               accountRetryStopGeneration == retryStopGeneration,
               expectedSynchronizer.accountRequestRetryDelayNanoseconds != nil {
                if let retryOwner, !retryOwner() {
                    self.retryOwner = ifCurrent
                } else if resumeDeferredRetry, accountAvailabilityRetryTask == nil {
                    scheduleAccountAvailabilityRetry(expectedSynchronizer: expectedSynchronizer, ifCurrent: ifCurrent)
                }
            }
            // A different caller can retain a server floor even after losing
            // admission. If it interrupted the only scheduled wakeup, hand
            // that wakeup to the bounded retry scheduler if retry was
            // authorized. A server floor alone does not grant permission.
            if let wakeup, initialSynchronizationTask == wakeup || accountAvailabilityRetryTask == wakeup {
                if initialSynchronizationTask == wakeup { initialSynchronizationTask = nil }
                let owner = retryOwner ?? ifCurrent
                let wasRetryWakeup = accountAvailabilityRetryTask == wakeup
                if wasRetryWakeup { accountAvailabilityRetryTask = nil }
                if accountAvailabilityRetryTask == nil,
                   wasRetryWakeup || resumeDeferredRetry,
                   expectedSynchronizer.accountRequestRetryDelayNanoseconds != nil {
                    scheduleAccountAvailabilityRetry(expectedSynchronizer: expectedSynchronizer, ifCurrent: owner)
                }
            }
        }
        guard expectedSynchronizer.accountRequestRetryDelayNanoseconds == nil else {
            return nil
        }
        resumeDeferredRetry = false
        // Check durable account-port gate before cold-start publication
        // restoration so an account switch never deadlocks behind restoration.
        guard !expectedSynchronizer
            .reportPendingCloudAccountPortIfNeeded() else {
            return nil
        }
        if expectedSynchronizer.hasSupersededColdStartPublicationRestoration {
            publicationRestorationDidSucceed = true
            publicationRestorationTask?.cancel()
            publicationRestorationTask = nil
        } else if expectedSynchronizer.syncing
            || expectedSynchronizer.synchronizationDrainIsActive {
            // Coalesce into the active synchronization pass without latching
            // `publicationRestorationDidSucceed = true` unless that pass has
            // actually cleared durable publication evidence.
        } else {
            startPublicationRestorationIfNeeded()
            let restorationAttemptID = publicationRestorationAttemptID
            if let restorationTask = publicationRestorationTask {
                await awaitWaiterCancellable(restorationTask)
            }
            guard !Task.isCancelled, ifCurrent(),
                  realmSynchronizer === expectedSynchronizer else {
                return nil
            }
            if publicationRestorationAttemptID == restorationAttemptID {
                publicationRestorationTask = nil
            }
            if expectedSynchronizer.hasSupersededColdStartPublicationRestoration {
                publicationRestorationDidSucceed = true
            }
            guard publicationRestorationDidSucceed else { return nil }
        }
        let containerIdentifier = expectedSynchronizer.containerIdentifier

        // Restoration may have suspended while another preflight was throttled.
        guard !Task.isCancelled, ifCurrent(),
              realmSynchronizer === expectedSynchronizer,
              accountRetryStopGeneration == retryStopGeneration,
              expectedSynchronizer.accountRequestRetryDelayNanoseconds == nil else { return nil }
        if performsAccountAvailabilityPreflight {
            let availability = await accountAvailabilityGate.availability(
                for: containerIdentifier
            )
            guard realmSynchronizer === expectedSynchronizer else { return nil }
            if case .cloudKitFailure(let retryAfter, let allowsRetry) = availability {
                expectedSynchronizer.retainAccountRequestRetryFloor(retryAfter)
                guard accountRetryStopGeneration == retryStopGeneration else { return nil }
                // The settled server result can arrive after this request lost
                // admission. Its deadline and retry restriction still apply.
                if let retryAfter {
                    guard allowsRetry else {
                        stopAutomaticAccountRetries(winner: wakeup)
                        return nil
                    }
                    if retryAfter > 0 { resumeDeferredRetry = true }
                }
            }
            guard !Task.isCancelled, ifCurrent(),
                  accountRetryStopGeneration == retryStopGeneration else { return nil }
            switch availability {
            case .available:
                // Only the drain's admission may retire a successful preflight.
                break
            case .unavailable(let status):
                if status == .couldNotDetermine {
                    retireWakeups(winner: wakeup)
                } else {
                    stopAutomaticAccountRetries(winner: wakeup)
                }
                logger?.info(
                    "QSCloudKitSynchronizer >> Synchronization deferred because iCloud account status is \(status.rawValue)"
                )
                // Apple requires accountTemporarilyUnavailable to remain
                // quiescent until CKAccountChanged. The synchronizer observes
                // that notification and revalidates status before doing any
                // database work. `couldNotDetermine` is different: it may be
                // a transient status-query/network failure with no account
                // transition notification, so retain its bounded poll.
                if status == .couldNotDetermine {
                    scheduleAccountAvailabilityRetry(
                        expectedSynchronizer: expectedSynchronizer,
                        ifCurrent: ifCurrent
                    )
                }
                return nil
            case .failed:
                retireWakeups(winner: wakeup)
                logger?.warning("QSCloudKitSynchronizer >> Synchronization deferred because iCloud account status failed")
                scheduleAccountAvailabilityRetry(
                    expectedSynchronizer: expectedSynchronizer,
                    ifCurrent: ifCurrent
                )
                return nil
            case .cloudKitFailure(_, let allowsRetry):
                if allowsRetry {
                    retireWakeups(winner: wakeup)
                    scheduleAccountAvailabilityRetry(
                        expectedSynchronizer: expectedSynchronizer,
                        ifCurrent: ifCurrent
                    )
                } else {
                    stopAutomaticAccountRetries(winner: wakeup)
                }
                return nil
            }
        }

        guard !Task.isCancelled, ifCurrent(),
              realmSynchronizer === expectedSynchronizer,
              expectedSynchronizer.accountRequestRetryDelayNanoseconds == nil else {
            return nil
        }
        do {
            let result = try await expectedSynchronizer.synchronize(failureHandler: failureHandler) {
                guard ifCurrent(), !Task.isCancelled,
                      self.realmSynchronizer === expectedSynchronizer,
                      self.accountRetryStopGeneration == retryStopGeneration,
                      expectedSynchronizer.accountRequestRetryDelayNanoseconds == nil else { return false }
                self.retireWakeups(winner: wakeup)
                self.accountAvailabilityRetryAttemptCount = 0
                return true
            }
            guard !Task.isCancelled, ifCurrent(),
                  realmSynchronizer === expectedSynchronizer else {
                return nil
            }
            return result
        } catch let error as CancellationError {
            errorHandler?(error)
            return nil
        } catch {
            errorHandler?(error)
            logger?.error(
                "QSCloudKitSynchronizer >> Synchronization failed: \(error)"
            )
            return nil
        }
    }

    @BigSyncBackgroundActor
    private var accountAvailabilityRetryAttemptCount = 0

    @BigSyncBackgroundActor
    private func scheduleAccountAvailabilityRetry(
        expectedSynchronizer: CloudKitSynchronizer,
        ifCurrent: @escaping @Sendable () -> Bool = { true },
        sleep: @escaping @Sendable (UInt64) async throws -> Void = {
            try await Task.sleep(nanoseconds: $0)
        }
    ) {
        guard !Task.isCancelled, ifCurrent(),
              realmSynchronizer === expectedSynchronizer else { return }
        let maxAttempts = 10
        guard accountAvailabilityRetryAttemptCount < maxAttempts else {
            logger?.info("QSCloudKitSynchronizer >> Account availability retry cap reached; waiting for next explicit sync or CKAccountChanged")
            return
        }
        accountAvailabilityRetryAttemptCount += 1
        let delay = max(
            30_000_000_000,
            expectedSynchronizer.accountRequestRetryDelayNanoseconds ?? 0
        )
        accountAvailabilityRetryTask?.cancel()
        retryOwner = ifCurrent
        resumeDeferredRetry = false
        accountAvailabilityRetryTask = Task(priority: .utility) {
            @BigSyncBackgroundActor [weak self, weak expectedSynchronizer] in
            guard !Task.isCancelled, let wakeup = self?.accountAvailabilityRetryTask else { return }
            defer {
                // A failed sleep or an expired lifecycle is no longer a wakeup.
                // Preserve any successor installed while this task was suspended.
                if self?.accountAvailabilityRetryTask == wakeup {
                    self?.accountAvailabilityRetryTask = nil
                }
            }
            do {
                try await sleep(delay)
                // A settled preflight can extend this timer's deadline even
                // when its own caller was cancelled before scheduling a retry.
                // Keep the same task and attempt budget through each extension.
                while !Task.isCancelled,
                      self?.realmSynchronizer === expectedSynchronizer,
                      let remaining = expectedSynchronizer?.accountRequestRetryDelayNanoseconds {
                    try await sleep(remaining)
                }
            } catch {
                return
            }
            // A cancelled timer may already be queued to resume on this
            // actor. It must not clear a newer retry's handle. Promote weak
            // ownership only after sleeping so idle retries retain no worker.
            guard !Task.isCancelled, let self, let expectedSynchronizer,
                  realmSynchronizer === expectedSynchronizer,
                  accountAvailabilityRetryTask == wakeup, let owner = retryOwner, owner() else { return }
            _ = await synchronizeCloudKit(
                expectedSynchronizer: expectedSynchronizer,
                wakeup: wakeup,
                ifCurrent: owner
            )
        }
    }

    @BigSyncBackgroundActor
    public func cancelSynchronization(ifCurrent: @Sendable () -> Bool = { true }) async {
        guard ifCurrent() else { return }
#if DEBUG
        let diagnosticCorrelationID = BigSyncDebugDiagnostics.currentOrNewCorrelationID()
        BigSyncDebugDiagnostics.record(.syncAttemptCancelled, correlationID: diagnosticCorrelationID)
#endif
        let deferred = (resumeDeferredRetry || accountAvailabilityRetryTask != nil)
            && realmSynchronizer?.accountRequestRetryDelayNanoseconds != nil
        retireWakeups(winner: nil)
        resumeDeferredRetry = deferred
        accountAvailabilityRetryAttemptCount = 0
        publicationRestorationAttemptID = UUID()
        publicationRestorationTask?.cancel()
        publicationRestorationTask = nil
        guard let realmSynchronizer else {
            logger?.warning("QSCloudKitSynchronizer >> Cancellation requested before background synchronizer configuration completed")
            return
        }

        await realmSynchronizer.cancelSynchronizationAndWait()
#if DEBUG
        BigSyncDebugDiagnostics.record(.syncAttemptSettled, correlationID: diagnosticCorrelationID)
#endif
    }

    /// Restores the current account's redacted, durable CloudKit health state.
    /// A synchronizer that has not yet been configured, or a snapshot belonging
    /// to another iCloud account, intentionally yields `nil`.
    /// Awaits a shared background task while unblocking only this caller if the
    /// caller's task is cancelled, without cancelling the shared task itself.
    private func awaitWaiterCancellable(_ sharedTask: Task<Void, Never>) async {
        guard !Task.isCancelled else { return }
        let state = WaiterContinuationBox()
        await withTaskCancellationHandler {
            await withCheckedContinuation { (continuation: CheckedContinuation<Void, Never>) in
                if Task.isCancelled {
                    continuation.resume()
                    return
                }
                if !state.install(continuation) {
                    continuation.resume()
                    return
                }
                Task {
                    await sharedTask.value
                    state.resumeIfNeeded()
                }
            }
        } onCancel: {
            state.resumeIfNeeded()
        }
    }

    private final class WaiterContinuationBox: @unchecked Sendable {
        private let lock = NSLock()
        private var continuation: CheckedContinuation<Void, Never>?
        private var resumed = false

        func install(_ continuation: CheckedContinuation<Void, Never>) -> Bool {
            lock.lock()
            defer { lock.unlock() }
            if resumed { return false }
            self.continuation = continuation
            return true
        }

        func resumeIfNeeded() {
            lock.lock()
            guard !resumed else {
                lock.unlock()
                return
            }
            resumed = true
            let cont = continuation
            continuation = nil
            lock.unlock()
            cont?.resume()
        }
    }

    @BigSyncBackgroundActor
    public func cloudKitSyncHealthSnapshot()
        async -> CloudKitSyncHealthSnapshot? {
        guard let realmSynchronizer else { return nil }
        if let offline = realmSynchronizer.offlineSyncHealthSnapshotForCurrentLease() {
            return offline
        }
        if realmSynchronizer.accountValidationRequired
            || realmSynchronizer.cancelledDueToUnauthentication {
            return nil
        }
        do {
            return try await realmSynchronizer.syncHealthSnapshot()
        } catch let error as CKError
                    where error.code == .networkUnavailable
                    || error.code == .networkFailure
                    || error.code == .serviceUnavailable
                    || error.code == .requestRateLimited
                    || error.code == .notAuthenticated
                    || error.code == .accountTemporarilyUnavailable {
            return realmSynchronizer.offlineSyncHealthSnapshotForCurrentLease()
        } catch {
            return nil
        }
    }

    /// Cancels in-flight synchronization, detaches/resets adapter tracking and
    /// zone lifecycle state, and arms the appropriate change-feed migration mode
    /// so a whole-dataset conflict resolution starts from a clean slate.
    @BigSyncBackgroundActor
    public func prepareForDatasetConflictResolution(
        mode: BigSyncDatasetConflictResolutionMode
    ) async throws {
        await cancelSynchronization()
        guard let realmSynchronizer else { return }
        try await realmSynchronizer.prepareForDatasetConflictResolution(mode: mode)
    }

    /// Returns the durable account authority used by account-scoped domain
    /// writers. The lease remains usable while offline until an account,
    /// restore, or installation boundary durably invalidates its generation.
    @BigSyncBackgroundActor
    public func accountScopeLease() throws -> BigSyncAccountScopeLease? {
        guard let realmSynchronizer else { return nil }
        return try realmSynchronizer.accountScopeLease()
    }

    @BigSyncBackgroundActor
    public func pendingCloudAccountPortRequirement() throws
        -> BigSyncCloudAccountPortRequirement? {
        try realmSynchronizer?.pendingCloudAccountPortRequirement()
    }

    @BigSyncBackgroundActor
    public func activateCloudAccountPort(
        _ expected: BigSyncCloudAccountPortRequirement
    ) async throws {
        guard let realmSynchronizer else {
            throw BigSyncCloudAccountPortError.corruptRequirement
        }
        try await realmSynchronizer.activateCloudAccountPort(expected)
    }

    /// Revalidates a lease captured before suspension against the currently
    /// configured synchronizer.
    @BigSyncBackgroundActor
    public func validateAccountScopeLease(
        _ expected: BigSyncAccountScopeLease
    ) throws {
        guard let realmSynchronizer else {
            throw BigSyncAccountScopeLeaseError.unavailable
        }
        try realmSynchronizer.validateAccountScopeLease(expected)
    }

    /// Revalidates an application pre-inbound callback after suspension using
    /// the currently configured synchronizer rather than a separately
    /// reconstructed production identity. This also works for isolated E2E
    /// synchronizers with their own durable local state.
    @BigSyncBackgroundActor
    public func validateSynchronizationBoundaryContext(
        _ context: CloudKitSynchronizer.SynchronizationBoundaryContext
    ) throws {
        guard let realmSynchronizer else {
            throw CancellationError()
        }
        try realmSynchronizer.validateBoundaryContext(context)
    }

    /// Revalidates an application terminal-prepublication callback after
    /// suspension against the exact current synchronization run.
    @BigSyncBackgroundActor
    public func validatePrepublicationBoundaryContext(
        _ context: CloudKitSynchronizer.PrepublicationBoundaryContext
    ) throws {
        guard let realmSynchronizer else {
            throw CancellationError()
        }
        try realmSynchronizer.validateBoundaryContext(context)
    }

    /// Revalidates the active run, durable binding, and exact CloudKit account
    /// across the account-provider suspension.
    @BigSyncBackgroundActor
    public func revalidateSynchronizationBoundaryContext(
        _ context: CloudKitSynchronizer.SynchronizationBoundaryContext
    ) async throws {
        guard let realmSynchronizer else {
            throw CancellationError()
        }
        try await realmSynchronizer.revalidateBoundaryContext(context)
    }

    /// Exact-account revalidation for terminal-prepublication application
    /// mutations.
    @BigSyncBackgroundActor
    public func revalidatePrepublicationBoundaryContext(
        _ context: CloudKitSynchronizer.PrepublicationBoundaryContext
    ) async throws {
        guard let realmSynchronizer else {
            throw CancellationError()
        }
        try await realmSynchronizer.revalidateBoundaryContext(context)
    }

    /// Exact-account revalidation for local writes performed during initial
    /// replica admission.
    @BigSyncBackgroundActor
    public func revalidateInitialReplicaBindingContext(
        _ context: BigSyncInitialReplicaBindingContext
    ) async throws {
        guard let realmSynchronizer else {
            throw CancellationError()
        }
        try await realmSynchronizer
            .revalidateInitialReplicaBindingContext(context)
    }

#if DEBUG
    @BigSyncBackgroundActor
    var _test_hasScheduledInitialSynchronization: Bool {
        initialSynchronizationTask != nil
    }

    @BigSyncBackgroundActor
    var _test_hasPublicationRestorationTask: Bool {
        publicationRestorationTask != nil
    }

    @BigSyncBackgroundActor
    var _test_hasScheduledAccountAvailabilityRetry: Bool {
        accountAvailabilityRetryTask != nil
    }

    @BigSyncBackgroundActor
    func _test_installSynchronizer(
        _ synchronizer: CloudKitSynchronizer,
        performsAccountAvailabilityPreflight: Bool = true,
        synchronizationCompletionHandler:
            BigSyncBackgroundWorkerConfiguration
                .SynchronizationCompletionHandler? = nil
    ) {
        initialSynchronizationTask?.cancel()
        initialSynchronizationTask = nil
        realmSynchronizer = synchronizer
        self.performsAccountAvailabilityPreflight =
            performsAccountAvailabilityPreflight
        synchronizer.synchronizationCompletionHandler =
            synchronizationCompletionHandler
    }

    /// Holds the worker's existing restoration barrier without changing
    /// production configuration or introducing a second admission path.
    @BigSyncBackgroundActor
    func _test_installPublicationRestoration(_ task: Task<Void, Never>) {
        publicationRestorationAttemptID = UUID()
        publicationRestorationDidSucceed = true
        publicationRestorationOperation = nil
        publicationRestorationTask = task
    }

    @BigSyncBackgroundActor
    func _test_installPublicationRestorationHandler(
        _ handler: @escaping BigSyncBackgroundWorkerConfiguration.DurablePublicationEvidenceHandler
    ) {
        guard let realmSynchronizer else {
            preconditionFailure("Install the test synchronizer before restoration")
        }
        precondition(publicationRestorationOperation == nil && publicationRestorationTask == nil)
        installPublicationRestoration(for: realmSynchronizer, deliveringTo: handler)
    }

    @BigSyncBackgroundActor
    func _test_installPublicationRestorationOperation(
        _ operation: @escaping @BigSyncBackgroundActor @Sendable () async throws -> Void
    ) {
        publicationRestorationAttemptID = UUID()
        publicationRestorationTask = nil
        publicationRestorationDidSucceed = false
        publicationRestorationOperation = operation
        startPublicationRestorationIfNeeded()
    }

    /// Hold the same retry sleep used by production, including server floors.
    @BigSyncBackgroundActor
    func _test_scheduleAccountAvailabilityRetry(
        ifCurrent: @escaping @Sendable () -> Bool = { true },
        sleep: @escaping @Sendable (UInt64) async throws -> Void
    ) -> Task<Void, Never>? {
        guard let synchronizer = realmSynchronizer else { return nil }
        scheduleAccountAvailabilityRetry(
            expectedSynchronizer: synchronizer, ifCurrent: ifCurrent, sleep: sleep
        )
        return accountAvailabilityRetryTask
    }

    @BigSyncBackgroundActor
    func _test_runDelayedInitialSynchronization() async {
        guard let realmSynchronizer else { return }
        scheduleInitialSynchronization(for: realmSynchronizer, delayNanoseconds: 0)
        await initialSynchronizationTask?.value
    }

    @BigSyncBackgroundActor
    func _test_scheduleDormantInitialSynchronization() {
        initialSynchronizationTask?.cancel()
        initialSynchronizationTask = Task {
            try? await Task.sleep(nanoseconds: 60_000_000_000)
        }
    }
#endif
}
