import Foundation
import CloudKit

/// A small, redacted account-scoped view of CloudKit synchronization health.
///
/// This is diagnostic state only.  It never participates in mutation
/// discovery, cursor advancement, retry scheduling, or zone recovery.  The
/// account scope is a SHA-256 digest, not an iCloud record name.
public struct CloudKitSyncHealthSnapshot: Sendable, Equatable {
    public enum Category: String, Sendable, Codable {
        case idle
        case syncing
        case succeeded
        case semanticBlocked
        case transientRetry
        case notAuthenticated
        case accountTemporarilyUnavailable
        case higherModelVersion
        case terminalZoneUnavailable
        case failed
    }

    public let category: Category
    public let accountScopeIdentifier: String
    public let lastSuccessAt: Date?
    public let lastFailureAt: Date?
    public let retryNotBefore: Date?
    public let terminalZoneDeletionKind: CloudKitZoneDeletionKind?
    public let updatedAt: Date

    public init(
        category: Category,
        accountScopeIdentifier: String,
        lastSuccessAt: Date? = nil,
        lastFailureAt: Date? = nil,
        retryNotBefore: Date? = nil,
        terminalZoneDeletionKind: CloudKitZoneDeletionKind? = nil,
        updatedAt: Date
    ) {
        self.category = category
        self.accountScopeIdentifier = accountScopeIdentifier
        self.lastSuccessAt = lastSuccessAt
        self.lastFailureAt = lastFailureAt
        self.retryNotBefore = retryNotBefore
        self.terminalZoneDeletionKind = terminalZoneDeletionKind
        self.updatedAt = updatedAt
    }

    fileprivate init?(propertyList: [String: Any]) {
        guard let categoryRawValue = propertyList["category"] as? String,
              let category = Category(rawValue: categoryRawValue),
              let accountScopeIdentifier = propertyList["accountScopeIdentifier"] as? String,
              let updatedAt = propertyList["updatedAt"] as? Date else {
            return nil
        }
        self.init(
            category: category,
            accountScopeIdentifier: accountScopeIdentifier,
            lastSuccessAt: propertyList["lastSuccessAt"] as? Date,
            lastFailureAt: propertyList["lastFailureAt"] as? Date,
            retryNotBefore: propertyList["retryNotBefore"] as? Date,
            terminalZoneDeletionKind: (propertyList[
                "terminalZoneDeletionKind"
            ] as? String).flatMap(CloudKitZoneDeletionKind.init(rawValue:)),
            updatedAt: updatedAt
        )
    }

    fileprivate var propertyList: [String: Any] {
        var result: [String: Any] = [
            "category": category.rawValue,
            "accountScopeIdentifier": accountScopeIdentifier,
            "updatedAt": updatedAt,
        ]
        result["lastSuccessAt"] = lastSuccessAt
        result["lastFailureAt"] = lastFailureAt
        result["retryNotBefore"] = retryNotBefore
        result["terminalZoneDeletionKind"] =
            terminalZoneDeletionKind?.rawValue
        return result
    }
}

public extension Notification.Name {
    /// Posted after an actor-fenced durable sync-health transition.
    static let SynchronizerSyncHealthDidChange = Notification.Name(
        "QSCloudKitSynchronizerSyncHealthDidChangeNotification"
    )
}

public let cloudKitSynchronizerSyncHealthSnapshotKey =
    "CloudKitSynchronizerSyncHealthSnapshotKey"

extension CloudKitSynchronizer {
    private var syncHealthSnapshotKey: String {
        durableStateKey("CloudKitSyncHealth.v2")
    }

    private func persistedSyncHealthSnapshot() -> CloudKitSyncHealthSnapshot? {
        guard let propertyList = keyValueStore.object(forKey: syncHealthSnapshotKey)
            as? [String: Any] else {
            return nil
        }
        return CloudKitSyncHealthSnapshot(propertyList: propertyList)
    }

    /// Returns health only after proving it belongs to the currently active
    /// iCloud account without crossing an account-invalidation boundary. This
    /// read does not require or open mutation authority; a stopped account can
    /// still display its diagnostic state after a fresh, stable identity read.
    @BigSyncBackgroundActor
    public func syncHealthSnapshot() async throws -> CloudKitSyncHealthSnapshot? {
        try Task.checkCancellation()
        let generation = accountScopeAuthorityFence.invalidationGenerationSnapshot
        func validateRead() throws {
            try Task.checkCancellation()
            guard accountScopeAuthorityFence.invalidationGenerationSnapshot == generation else {
                throw CancellationError()
            }
        }
        let accountIdentifier: String
        do {
            accountIdentifier = try await accountIdentifierProvider()
        } catch {
            try validateRead()
            throw error
        }
        try validateRead()
        let accountScopeIdentifier = Self.accountScopeIdentifier(for: accountIdentifier)
        let snapshot = persistedSyncHealthSnapshot()
        // A synchronous store read can also reenter account invalidation.
        // Do not deliver the old account's bytes after either boundary.
        try validateRead()
        guard let snapshot,
              snapshot.accountScopeIdentifier == accountScopeIdentifier else {
            return nil
        }
        return snapshot
    }

    /// Offline display fallback bound to the current (or last durable unrotated)
    /// account-scope lease without issuing a live `fetchUserRecordID` RPC.
    @BigSyncBackgroundActor
    internal func offlineSyncHealthSnapshotForCurrentLease() -> CloudKitSyncHealthSnapshot? {
        guard !accountScopeAuthorityFence.requiresGenerationRotation,
              backupDetectionError == nil,
              !backupRestoreDetected,
              pendingAccountScopeInvalidation == nil else {
            return nil
        }
        let scopeIdentifier: String?
        if let lease = try? accountScopeLease() {
            scopeIdentifier = lease.accountScopeIdentifier
        } else if let persistedLease = try? readAccountScopeLeaseDurably().lease {
            // Persisted AccountScopeLease.v1 remains populated across cold
            // starts and temporary auth/network stops, while .CKAccountChanged,
            // backup restores, and account replacements durably clear it.
            scopeIdentifier = persistedLease.accountScopeIdentifier
        } else {
            scopeIdentifier = nil
        }
        guard let scopeIdentifier,
              let snapshot = persistedSyncHealthSnapshot(),
              snapshot.accountScopeIdentifier == scopeIdentifier else {
            return nil
        }
        return snapshot
    }

    /// Records only a start or terminal state after the caller has validated
    /// the owning attempt/run context.  Retaining timestamps across categories
    /// makes a restart useful without storing an account identifier or token.
    internal func recordSyncHealth(
        _ category: CloudKitSyncHealthSnapshot.Category,
        context: RunContext,
        retryNotBefore: Date? = nil,
        terminalZoneDeletionKind: CloudKitZoneDeletionKind? = nil,
        now: Date = Date()
    ) throws {
        try checkRunContext(context)
        let previous = persistedSyncHealthSnapshot().flatMap {
            $0.accountScopeIdentifier == context.accountScopeIdentifier ? $0 : nil
        }
        let didSucceed = category == .succeeded
        let didFail = category != .idle
            && category != .syncing
            && category != .semanticBlocked
            && !didSucceed
        let snapshot = CloudKitSyncHealthSnapshot(
            category: category,
            accountScopeIdentifier: context.accountScopeIdentifier,
            lastSuccessAt: didSucceed ? now : previous?.lastSuccessAt,
            lastFailureAt: didFail ? now : previous?.lastFailureAt,
            retryNotBefore: category == .transientRetry ? retryNotBefore : nil,
            terminalZoneDeletionKind: terminalZoneDeletionKind,
            updatedAt: now
        )
        // The prior snapshot read is a synchronous callout that can retire
        // this run. Recheck its original ownership immediately before writing.
        try checkRunContext(context)
        try keyValueStore.bigSyncSetDurably(
            value: snapshot.propertyList,
            forKey: syncHealthSnapshotKey
        )
        postNotification(
            .SynchronizerSyncHealthDidChange,
            userInfo: [cloudKitSynchronizerSyncHealthSnapshotKey: snapshot]
        )
    }

    internal func syncHealthCategory(for error: Error) -> CloudKitSyncHealthSnapshot.Category {
        if error is CancellationError {
            return .idle
        }
        if let error = error as? SyncError {
            switch error {
            case .notAuthenticated:
                return .notAuthenticated
            case .higherModelVersionFound:
                return .higherModelVersion
            case .cancelled:
                return .idle
            case .inboundBoundaryChanged:
                return .failed
            }
        }
        if error is ChangeFeedMigrationError {
            return .terminalZoneUnavailable
        }
        if let error = error as? CKError, error.code == .notAuthenticated {
            return .notAuthenticated
        }
        return .failed
    }

#if DEBUG
    @BigSyncBackgroundActor
    internal func _test_recordSyncHealth(
        _ category: CloudKitSyncHealthSnapshot.Category,
        accountIdentifier: String,
        retryNotBefore: Date? = nil,
        now: Date
    ) throws {
        let context = RunContext(
            attemptID: synchronizationAttemptID,
            runID: synchronizationRunID,
            accountIdentifier: accountIdentifier,
            accountScopeIdentifier: Self.accountScopeIdentifier(for: accountIdentifier)
        )
        activeRunContext = context
        cancelSync = false
        try recordSyncHealth(
            category,
            context: context,
            retryNotBefore: retryNotBefore,
            now: now
        )
    }
#endif
}
