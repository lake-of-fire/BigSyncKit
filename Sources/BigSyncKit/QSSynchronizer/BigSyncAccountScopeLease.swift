import CryptoKit
import CoreFoundation
import Foundation

/// Durable transport authority retained while CloudKit is temporarily
/// unreachable. Transitional account-scoped domain writers also use this lease
/// until they move to the stable local-dataset identity.
///
/// `invalidationGeneration` is an ownership epoch. It changes only when
/// account authority is durably invalidated, not on routine validation of the
/// same account. Callers must revalidate the complete value at their final
/// local commit boundary.
public struct BigSyncAccountScopeLease: Sendable, Equatable {
    public let accountScopeIdentifier: String
    public let invalidationGeneration: Int64
    public let validatedAt: Date

    public init(
        accountScopeIdentifier: String,
        invalidationGeneration: Int64,
        validatedAt: Date
    ) {
        self.accountScopeIdentifier = accountScopeIdentifier
        self.invalidationGeneration = invalidationGeneration
        self.validatedAt = validatedAt
    }
}

/// Typed scalar vocabulary shared by the two v1 account-authority envelopes.
/// These are local property-list fields, not CloudKit's Boolean transport.
private enum BigSyncPersistedAccountAuthorityValue {
    static func nonnegativeInteger(_ raw: Any?) -> Int64? {
        guard let number = raw as? NSNumber,
              CFGetTypeID(number) != CFBooleanGetTypeID() else { return nil }
        switch String(cString: number.objCType) {
        case "c", "C", "s", "S", "i", "I", "l", "L", "q", "Q":
            guard let value = Int64(exactly: number), value >= 0 else { return nil }
            return value
        default:
            return nil
        }
    }

    static func boolean(_ raw: Any?) -> Bool? {
        guard let number = raw as? NSNumber,
              CFGetTypeID(number) == CFBooleanGetTypeID() else { return nil }
        return number.boolValue
    }
}

/// Detached decoding of the existing lease envelope. An absent store value
/// remains generation zero; malformed present data must never become absence.
struct BigSyncPersistedAccountScopeLease {
    let generation: Int64
    let lease: BigSyncAccountScopeLease?

    init(generation: Int64, lease: BigSyncAccountScopeLease?) {
        self.generation = generation
        self.lease = lease
    }

    init(persistedValue raw: Any) throws {
        guard let value = raw as? [String: Any],
              BigSyncPersistedAccountAuthorityValue.nonnegativeInteger(value["version"]) == 1,
              let generation = BigSyncPersistedAccountAuthorityValue.nonnegativeInteger(value["generation"]),
              let isValid = BigSyncPersistedAccountAuthorityValue.boolean(value["isValid"]) else {
            throw BigSyncAccountScopeLeaseError.corrupt
        }
        guard isValid else {
            // Invalidation retains its ordering generation, not spendable
            // authority. Ignore old payload fields exactly as before.
            self.init(generation: generation, lease: nil)
            return
        }
        guard let account = value["accountScopeIdentifier"] as? String,
              !account.isEmpty,
              let date = value["validatedAt"] as? Date,
              date.timeIntervalSinceReferenceDate.isFinite else {
            throw BigSyncAccountScopeLeaseError.corrupt
        }
        self.init(generation: generation, lease: BigSyncAccountScopeLease(
            accountScopeIdentifier: account,
            invalidationGeneration: generation,
            validatedAt: date
        ))
    }
}

public enum BigSyncAccountScopeInvalidationReason: Int, Sendable, Equatable {
    case accountChanged
    case accountReplaced
    case restoreDetected
}

/// Controls what BigSync does after proving that the private CloudKit account
/// differs from the account bound to its durable synchronization state.
public enum BigSyncCloudAccountReplacementPolicy: Sendable, Equatable {
    /// Rebuild tracking from the replacement account's server state.
    ///
    /// This preserves BigSyncKit's historical behavior and is appropriate for
    /// clients that treat iCloud accounts as independent data namespaces.
    case serverReconciliation

    /// Keep the admitted local dataset and rebuild an empty replacement
    /// account replica from its durable mutation journal and live local rows.
    /// No old CloudKit zone is copied or deleted.
    case localDatasetRebootstrap

    /// Stop before touching the replacement account's replica.
    ///
    /// Clients with one stable local dataset use this policy while they run an
    /// explicit local-wins port/reseed protocol outside an ordinary sync run.
    case requireExplicitDatasetPort

    var usesDatasetReplicaBinding: Bool {
        self != .serverReconciliation
    }
}

/// Immutable transport evidence supplied before the very first CloudKit
/// replica binding is admitted.
///
/// The callback owns application-specific dataset-head discovery and its
/// durable local state. BigSync revalidates the synchronization attempt,
/// exact account, and unchanged binding generation after the callback returns
/// and before it publishes the account binding or starts ordinary sync work.
public struct BigSyncInitialReplicaBindingContext: Sendable, Equatable {
    public let accountScopeIdentifier: String
    public let replicaBindingGenerationIdentifier: String
    internal let accountIdentifier: String?
    internal let validationAttemptID: UUID?

    public init(
        accountScopeIdentifier: String,
        replicaBindingGenerationIdentifier: String
    ) {
        self.accountScopeIdentifier = accountScopeIdentifier
        self.replicaBindingGenerationIdentifier =
            replicaBindingGenerationIdentifier
        accountIdentifier = nil
        validationAttemptID = nil
    }

    internal init(
        accountIdentifier: String,
        accountScopeIdentifier: String,
        replicaBindingGenerationIdentifier: String,
        validationAttemptID: UUID
    ) {
        self.accountIdentifier = accountIdentifier
        self.accountScopeIdentifier = accountScopeIdentifier
        self.replicaBindingGenerationIdentifier =
            replicaBindingGenerationIdentifier
        self.validationAttemptID = validationAttemptID
    }
}

/// Durable evidence that the current local dataset needs a deliberate port to
/// a different private CloudKit account.
public struct BigSyncCloudAccountPortRequirement: Sendable, Equatable {
    public let transitionID: UUID
    public let bindingGenerationIdentifier: String
    public let sourceAccountScopeIdentifier: String
    public let destinationAccountScopeIdentifier: String
    public let detectedAt: Date

    public init(
        transitionID: UUID,
        bindingGenerationIdentifier: String,
        sourceAccountScopeIdentifier: String,
        destinationAccountScopeIdentifier: String,
        detectedAt: Date
    ) {
        self.transitionID = transitionID
        self.bindingGenerationIdentifier = bindingGenerationIdentifier
        self.sourceAccountScopeIdentifier = sourceAccountScopeIdentifier
        self.destinationAccountScopeIdentifier =
            destinationAccountScopeIdentifier
        self.detectedAt = detectedAt
    }
}

public enum BigSyncReplicaBindingError: Error, LocalizedError, Equatable {
    case corrupt
    case accountMismatch

    public var errorDescription: String? {
        switch self {
        case .corrupt:
            return "The durable CloudKit replica binding is malformed."
        case .accountMismatch:
            return "The CloudKit replica binding belongs to another account."
        }
    }
}

/// One consistent identity sample used to create a durable mutation row.
/// Sampling these fields together prevents a restore from pairing an old
/// installation with a newly rotated replica binding.
public struct BigSyncMutationJournalIdentity: Sendable, Equatable {
    /// Only a verified activation can authorize offline retirement of a staged
    /// archive. Never infer this authority from the archive being inspected.
    var recordAuthority: (transport: BigSyncRecordTransport, account: String)?
    var recordContext: BigSyncRecordRebaseContext? {
        guard let recordAuthority, let binding = replicaBindingGenerationIdentifier else { return nil }
        return recordAuthority.transport.context(account: recordAuthority.account, binding: binding)
    }

    // Authority is sampled alongside the journal identity. It does not
    // change the installation and binding encoded into mutation generations.
    public static func == (lhs: Self, rhs: Self) -> Bool {
        lhs.installationIdentifier == rhs.installationIdentifier
            && lhs.replicaBindingGenerationIdentifier == rhs.replicaBindingGenerationIdentifier
    }

    public let installationIdentifier: String
    public let replicaBindingGenerationIdentifier: String?

    init(installationIdentifier: String, binding: BigSyncReplicaBindingSnapshot, transport: BigSyncRecordTransport) {
        self.init(installationIdentifier: installationIdentifier,
                  replicaBindingGenerationIdentifier: binding.mutationGenerationIdentifier)
        if binding.pendingPort == nil, let account = binding.activeAccountScopeIdentifier {
            recordAuthority = (transport, account)
        }
    }

    public init(
        installationIdentifier: String,
        replicaBindingGenerationIdentifier: String?
    ) {
        self.installationIdentifier = installationIdentifier
        self.replicaBindingGenerationIdentifier =
            replicaBindingGenerationIdentifier
    }
}

struct BigSyncReplicaBindingSnapshot: Sendable, Equatable {
    let installationIdentityDigest: String
    let activeGenerationIdentifier: String
    let activeAccountScopeIdentifier: String?
    /// Exact owner retained while a restored installation awaits fresh
    /// transport admission. This is current restore-transition state, not
    /// compatibility with an unshipped binding format.
    let restoredDatasetOwnerAccountScopeIdentifier: String?
    let pendingPort: BigSyncCloudAccountPortRequirement?

    var mutationGenerationIdentifier: String {
        pendingPort?.bindingGenerationIdentifier
            ?? activeGenerationIdentifier
    }

    var datasetOwnerAccountScopeIdentifier: String? {
        activeAccountScopeIdentifier
            ?? restoredDatasetOwnerAccountScopeIdentifier
    }
}

enum BigSyncReplicaBindingStateStore {
    static let version = 1

    static func prepare(
        store: any KeyValueStore,
        key: String,
        installationIdentifier: String
    ) throws -> BigSyncReplicaBindingSnapshot {
        guard !installationIdentifier.isEmpty else {
            throw BigSyncReplicaBindingError.corrupt
        }
        if let existing = try load(store: store, key: key) {
            let currentInstallationDigest = digest(
                domain: "replica-binding-installation",
                fields: [installationIdentifier]
            )
            guard existing.installationIdentityDigest
                    != currentInstallationDigest else {
                if let fileStore = store as? FileKeyValueStore,
                   try fileStore.prepareReplicaPublicationEpoch(forKey: key) {
                    NotificationCenter.default.post(name: .BigSyncReplicaPublicationAuthorityDidChange, object: nil)
                }
                return existing
            }
            let rotated = BigSyncReplicaBindingSnapshot(
                installationIdentityDigest: currentInstallationDigest,
                activeGenerationIdentifier: digest(
                    domain: "restored-replica-binding",
                    fields: [installationIdentifier]
                ),
                activeAccountScopeIdentifier: nil,
                restoredDatasetOwnerAccountScopeIdentifier:
                    existing.datasetOwnerAccountScopeIdentifier,
                pendingPort: nil
            )
            try persist(rotated, store: store, key: key)
            return rotated
        }
        let snapshot = BigSyncReplicaBindingSnapshot(
            installationIdentityDigest: digest(
                domain: "replica-binding-installation",
                fields: [installationIdentifier]
            ),
            activeGenerationIdentifier: digest(
                domain: "initial-replica-binding",
                fields: [installationIdentifier]
            ),
            activeAccountScopeIdentifier: nil,
            restoredDatasetOwnerAccountScopeIdentifier: nil,
            pendingPort: nil
        )
        try persist(snapshot, store: store, key: key)
        return snapshot
    }

    static func load(
        store: any KeyValueStore,
        key: String
    ) throws -> BigSyncReplicaBindingSnapshot? {
        guard let raw = try store.bigSyncDurableObject(forKey: key) else {
            return nil
        }
        return try decode(raw)
    }

    static func decode(_ raw: Any) throws -> BigSyncReplicaBindingSnapshot {
        _ = try publicationEpoch(from: raw)
        guard let value = raw as? [String: Any],
              BigSyncPersistedAccountAuthorityValue.nonnegativeInteger(value["version"]) == Int64(version),
              let installationIdentityDigest = validDigest(
                value["installationIdentityDigest"]
              ),
              let activeGenerationIdentifier =
                validDigest(value["activeGenerationIdentifier"]) else {
            throw BigSyncReplicaBindingError.corrupt
        }
        // Missing means genuinely unbound. A present malformed owner must
        // not authorize first binding, or erase the owner during restore.
        func accountIdentifier(for key: String) throws -> String? {
            guard let raw = value[key] else { return nil }
            guard let identifier = raw as? String, !identifier.isEmpty else {
                throw BigSyncReplicaBindingError.corrupt
            }
            return identifier
        }
        let activeAccountScopeIdentifier = try accountIdentifier(
            for: "activeAccountScopeIdentifier"
        )
        let restoredDatasetOwnerAccountScopeIdentifier = try accountIdentifier(
            for: "restoredDatasetOwnerAccountScopeIdentifier"
        )
        guard activeAccountScopeIdentifier == nil
                || restoredDatasetOwnerAccountScopeIdentifier == nil else {
            throw BigSyncReplicaBindingError.corrupt
        }

        let pendingKeys = [
            "pendingTransitionID",
            "pendingBindingGenerationIdentifier",
            "pendingSourceAccountScopeIdentifier",
            "pendingDestinationAccountScopeIdentifier",
            "pendingDetectedAt",
        ]
        let presentPendingKeys = pendingKeys.filter { value[$0] != nil }
        let pendingPort: BigSyncCloudAccountPortRequirement?
        if presentPendingKeys.isEmpty {
            pendingPort = nil
        } else {
            guard presentPendingKeys.count == pendingKeys.count,
                  let transitionIDValue =
                    value["pendingTransitionID"] as? String,
                  let transitionID = UUID(uuidString: transitionIDValue),
                  let bindingGenerationIdentifier = validDigest(
                    value["pendingBindingGenerationIdentifier"]
                  ),
                  let sourceAccountScopeIdentifier =
                    value["pendingSourceAccountScopeIdentifier"] as? String,
                  !sourceAccountScopeIdentifier.isEmpty,
                  let destinationAccountScopeIdentifier = value[
                    "pendingDestinationAccountScopeIdentifier"
                  ] as? String,
                  !destinationAccountScopeIdentifier.isEmpty,
                  sourceAccountScopeIdentifier != destinationAccountScopeIdentifier,
                  let detectedAt = value["pendingDetectedAt"] as? Date,
                  detectedAt.timeIntervalSinceReferenceDate.isFinite else {
                throw BigSyncReplicaBindingError.corrupt
            }
            pendingPort = BigSyncCloudAccountPortRequirement(
                transitionID: transitionID,
                bindingGenerationIdentifier:
                    bindingGenerationIdentifier,
                sourceAccountScopeIdentifier:
                    sourceAccountScopeIdentifier,
                destinationAccountScopeIdentifier:
                    destinationAccountScopeIdentifier,
                detectedAt: detectedAt
            )
            let expectedBindingGenerationIdentifier = digest(
                domain: "pending-replica-binding",
                fields: [
                    activeGenerationIdentifier,
                    transitionID.uuidString.lowercased(),
                    sourceAccountScopeIdentifier,
                    destinationAccountScopeIdentifier,
                ]
            )
            guard (activeAccountScopeIdentifier
                    ?? restoredDatasetOwnerAccountScopeIdentifier)
                    == sourceAccountScopeIdentifier,
                  bindingGenerationIdentifier
                    == expectedBindingGenerationIdentifier else {
                throw BigSyncReplicaBindingError.corrupt
            }
        }
        return BigSyncReplicaBindingSnapshot(
            installationIdentityDigest: installationIdentityDigest,
            activeGenerationIdentifier: activeGenerationIdentifier,
            activeAccountScopeIdentifier: activeAccountScopeIdentifier,
            restoredDatasetOwnerAccountScopeIdentifier:
                restoredDatasetOwnerAccountScopeIdentifier,
            pendingPort: pendingPort
        )
    }

    static func bindInitialAccount(
        _ accountScopeIdentifier: String,
        store: any KeyValueStore,
        key: String
    ) throws -> BigSyncReplicaBindingSnapshot {
        guard !accountScopeIdentifier.isEmpty,
              let current = try load(store: store, key: key) else {
            throw BigSyncReplicaBindingError.corrupt
        }
        if let pendingPort = current.pendingPort {
            throw BigSyncCloudAccountPortError.required(pendingPort)
        }
        if let activeAccountScopeIdentifier =
            current.activeAccountScopeIdentifier {
            guard activeAccountScopeIdentifier == accountScopeIdentifier else {
                throw BigSyncReplicaBindingError.accountMismatch
            }
            return current
        }
        if let restoredDatasetOwnerAccountScopeIdentifier =
            current.restoredDatasetOwnerAccountScopeIdentifier,
           restoredDatasetOwnerAccountScopeIdentifier
            != accountScopeIdentifier {
            throw BigSyncReplicaBindingError.accountMismatch
        }
        let updated = BigSyncReplicaBindingSnapshot(
            installationIdentityDigest:
                current.installationIdentityDigest,
            activeGenerationIdentifier:
                current.activeGenerationIdentifier,
            activeAccountScopeIdentifier: accountScopeIdentifier,
            restoredDatasetOwnerAccountScopeIdentifier: nil,
            pendingPort: nil
        )
        try persist(updated, store: store, key: key)
        return updated
    }

    static func requirePort(
        sourceAccountScopeIdentifier: String,
        destinationAccountScopeIdentifier: String,
        store: any KeyValueStore,
        key: String
    ) throws -> BigSyncCloudAccountPortRequirement {
        guard !sourceAccountScopeIdentifier.isEmpty,
              !destinationAccountScopeIdentifier.isEmpty,
              sourceAccountScopeIdentifier
                != destinationAccountScopeIdentifier,
              let current = try load(store: store, key: key),
              current.datasetOwnerAccountScopeIdentifier
                == sourceAccountScopeIdentifier else {
            throw BigSyncReplicaBindingError.corrupt
        }
        // The first pending transition owns its mutation-binding generation
        // until a verified port protocol activates or retires it. Repeated
        // account notifications may report the source, destination, or a
        // third account, but none may replace that generation and strand
        // journal rows written while transport is fenced.
        if let existing = current.pendingPort {
            return existing
        }
        let transitionID = UUID()
        let requirement = BigSyncCloudAccountPortRequirement(
            transitionID: transitionID,
            bindingGenerationIdentifier: digest(
                domain: "pending-replica-binding",
                fields: [
                    current.activeGenerationIdentifier,
                    transitionID.uuidString.lowercased(),
                    sourceAccountScopeIdentifier,
                    destinationAccountScopeIdentifier,
                ]
            ),
            sourceAccountScopeIdentifier: sourceAccountScopeIdentifier,
            destinationAccountScopeIdentifier:
                destinationAccountScopeIdentifier,
            detectedAt: Date()
        )
        let updated = BigSyncReplicaBindingSnapshot(
            installationIdentityDigest:
                current.installationIdentityDigest,
            activeGenerationIdentifier:
                current.activeGenerationIdentifier,
            activeAccountScopeIdentifier:
                current.activeAccountScopeIdentifier,
            restoredDatasetOwnerAccountScopeIdentifier:
                current.restoredDatasetOwnerAccountScopeIdentifier,
            pendingPort: requirement
        )
        try persist(updated, store: store, key: key)
        return requirement
    }

    /// Activates only the exact pending generation after the application has
    /// durably verified its destination replica. Journal cleanup is separate:
    /// rows from the prior generation remain until the verified seed boundary
    /// explicitly retires them.
    static func activatePort(
        _ expected: BigSyncCloudAccountPortRequirement,
        store: any KeyValueStore,
        key: String,
        validateBeforeCommit: () throws -> Void = {}
    ) throws -> BigSyncReplicaBindingSnapshot {
        guard let current = try load(store: store, key: key),
              current.pendingPort == expected,
              current.datasetOwnerAccountScopeIdentifier
                == expected.sourceAccountScopeIdentifier,
              current.activeGenerationIdentifier
                != expected.bindingGenerationIdentifier else {
            throw BigSyncCloudAccountPortError.corruptRequirement
        }
        let activated = BigSyncReplicaBindingSnapshot(
            installationIdentityDigest:
                current.installationIdentityDigest,
            activeGenerationIdentifier:
                expected.bindingGenerationIdentifier,
            activeAccountScopeIdentifier:
                expected.destinationAccountScopeIdentifier,
            restoredDatasetOwnerAccountScopeIdentifier: nil,
            pendingPort: nil
        )
        try validateBeforeCommit()
        try persist(activated, store: store, key: key)
        return activated
    }

    static func cancelPort(
        _ expected: BigSyncCloudAccountPortRequirement,
        store: any KeyValueStore,
        key: String
    ) throws -> BigSyncReplicaBindingSnapshot {
        guard let current = try load(store: store, key: key),
              current.pendingPort == expected,
              current.datasetOwnerAccountScopeIdentifier
                == expected.sourceAccountScopeIdentifier else {
            throw BigSyncCloudAccountPortError.corruptRequirement
        }
        let restored = BigSyncReplicaBindingSnapshot(
            installationIdentityDigest:
                current.installationIdentityDigest,
            activeGenerationIdentifier:
                current.activeGenerationIdentifier,
            activeAccountScopeIdentifier:
                current.activeAccountScopeIdentifier,
            restoredDatasetOwnerAccountScopeIdentifier:
                current.restoredDatasetOwnerAccountScopeIdentifier,
            pendingPort: nil
        )
        try persist(restored, store: store, key: key)
        return restored
    }

    static func installationIdentityDigest(
        for installationIdentifier: String
    ) -> String {
        digest(
            domain: "replica-binding-installation",
            fields: [installationIdentifier]
        )
    }

    private static func persist(
        _ snapshot: BigSyncReplicaBindingSnapshot,
        store: any KeyValueStore,
        key: String
    ) throws {
        var value: [String: Any] = [
            "version": version,
            "installationIdentityDigest":
                snapshot.installationIdentityDigest,
            "activeGenerationIdentifier":
                snapshot.activeGenerationIdentifier,
        ]
        if let activeAccountScopeIdentifier =
            snapshot.activeAccountScopeIdentifier {
            value["activeAccountScopeIdentifier"] =
                activeAccountScopeIdentifier
        }
        if let restoredDatasetOwnerAccountScopeIdentifier =
            snapshot.restoredDatasetOwnerAccountScopeIdentifier {
            value["restoredDatasetOwnerAccountScopeIdentifier"] =
                restoredDatasetOwnerAccountScopeIdentifier
        }
        if let pendingPort = snapshot.pendingPort {
            value["pendingTransitionID"] =
                pendingPort.transitionID.uuidString
            value["pendingBindingGenerationIdentifier"] =
                pendingPort.bindingGenerationIdentifier
            value["pendingSourceAccountScopeIdentifier"] =
                pendingPort.sourceAccountScopeIdentifier
            value["pendingDestinationAccountScopeIdentifier"] =
                pendingPort.destinationAccountScopeIdentifier
            value["pendingDetectedAt"] = pendingPort.detectedAt
        }
        // Keep writes and reads on the same format contract without changing
        // the v1 journal fields or transition policy. The additive local epoch
        // versions publication authority independently of journal attribution.
        _ = try decode(value)
        let previous = try load(store: store, key: key)
        // Publication lifetimes are distinct from journal attribution. Canceling
        // a port may restore the old journal generation, but must not revive an
        // admission captured before that intervening transition.
        value["publicationEpoch"] = UUID().uuidString
        try store.bigSyncSetDurably(value: value, forKey: key)
        if previous != snapshot {
            // Durable mutation and its namespace lock have finished. Observers
            // may revoke capabilities, but must schedule any joining/open work.
            NotificationCenter.default.post(name: .BigSyncReplicaPublicationAuthorityDidChange, object: nil)
        }
    }

    /// Optional only for existing v1 local state. Capture requires preparation
    /// to durably initialize it; malformed epochs never grant authority.
    static func publicationEpoch(from raw: Any) throws -> String? {
        guard let value = raw as? [String: Any] else { throw BigSyncReplicaBindingError.corrupt }
        guard let epoch = value["publicationEpoch"] else { return nil }
        guard let text = epoch as? String, let uuid = UUID(uuidString: text),
              uuid.uuidString == text else { throw BigSyncReplicaBindingError.corrupt }
        return text
    }

    private static func validDigest(_ value: Any?) -> String? {
        guard let value = value as? String,
              value.utf8.count == 64,
              value.utf8.allSatisfy({ byte in
                (48...57).contains(byte) || (97...102).contains(byte)
              }) else { return nil }
        return value
    }

    private static func digest(
        domain: String,
        fields: [String]
    ) -> String {
        var bytes = Data()
        for value in [domain] + fields {
            var length = UInt64(value.utf8.count).bigEndian
            withUnsafeBytes(of: &length) { bytes.append(contentsOf: $0) }
            bytes.append(Data(value.utf8))
        }
        return SHA256.hash(data: bytes).map {
            String(format: "%02x", $0)
        }.joined()
    }
}

final class BigSyncMutationJournalIdentityReader: @unchecked Sendable {
    private let clientIdentity: BigSyncClientIdentity
    private let store: any KeyValueStore
    private let key: String

    // Accessed only inside this reader's FileKeyValueStore instance lock.
    private var cachedIdentity: (fingerprint: FileKeyValueStore.FileStatFingerprint,
                                 identity: BigSyncMutationJournalIdentity)?

    init(
        clientIdentity: BigSyncClientIdentity,
        store: any KeyValueStore,
        key: String
    ) {
        self.clientIdentity = clientIdentity
        self.store = store
        self.key = key
    }

    func current() -> BigSyncMutationJournalIdentity? {
        try? currentThrowing()
    }

    func currentThrowing() throws -> BigSyncMutationJournalIdentity? {
        if BigSyncReplicaPublicationReadScope.isActive {
            guard let borrowed = BigSyncReplicaPublicationReadScope.current(identity: clientIdentity),
                  let fileStore = store as? FileKeyValueStore,
                  borrowed.storeURL == fileStore.fileURL.standardizedFileURL else { return nil }
            return borrowed.identity
        }
        guard let installation = clientIdentity.currentInstallationIdentifier() else { return nil }

        let identity: BigSyncMutationJournalIdentity?
        if let fileStore = store as? FileKeyValueStore {
            // A peer can replace the file while we wait for its lock. Only
            // compare fingerprints from the admitted, validated snapshot.
            identity = try fileStore.withDurableSnapshot { (values, fingerprint) -> BigSyncMutationJournalIdentity? in
                if let fingerprint, let cachedIdentity,
                   cachedIdentity.fingerprint == fingerprint,
                   cachedIdentity.identity.installationIdentifier == installation {
                    return cachedIdentity.identity
                }
                cachedIdentity = nil
                guard let raw = values[key],
                      let identity = try verifiedIdentity(for: installation, rawBinding: raw) else { return nil }
                if let fingerprint { cachedIdentity = (fingerprint, identity) }
                return identity
            }
        } else if let raw = try store.bigSyncDurableObject(forKey: key) {
            identity = try verifiedIdentity(for: installation, rawBinding: raw)
        } else {
            return nil
        }
        guard clientIdentity.currentInstallationIdentifier() == installation else { return nil }
        return identity
    }

    private func verifiedIdentity(for installation: String, rawBinding: Any) throws -> BigSyncMutationJournalIdentity? {
        let binding = try BigSyncReplicaBindingStateStore.decode(rawBinding)
        guard binding.installationIdentityDigest ==
                BigSyncReplicaBindingStateStore.installationIdentityDigest(for: installation) else { return nil }
        return BigSyncMutationJournalIdentity(installationIdentifier: installation,
                                              binding: binding, transport: clientIdentity.recordTransport)
    }
}

public enum BigSyncCloudAccountPortError: Error, LocalizedError, Equatable {
    case required(BigSyncCloudAccountPortRequirement)
    case corruptRequirement
    case initialDatasetAdmissionUnavailable
    case workerRestartRequired

    public var errorDescription: String? {
        switch self {
        case .required:
            return "The local dataset must be ported before synchronizing with this iCloud account."
        case .corruptRequirement:
            return "The durable iCloud account-port requirement is malformed."
        case .initialDatasetAdmissionUnavailable:
            return "Explicit dataset-port mode requires an initial dataset-admission handler."
        case .workerRestartRequired:
            return "The verified dataset port is active; restart the CloudKit worker on its destination zone."
        }
    }
}

public enum BigSyncAccountScopeLeaseError: Error, LocalizedError, Equatable {
    case unavailable
    case stale
    case corrupt

    public var errorDescription: String? {
        switch self {
        case .unavailable:
            return "No validated CloudKit account-scope lease is available."
        case .stale:
            return "The CloudKit account-scope lease was invalidated."
        case .corrupt:
            return "The durable CloudKit account-scope lease is malformed."
        }
    }
}
