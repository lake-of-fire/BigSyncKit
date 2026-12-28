//
//  RealmSwiftAdapter+ObservationAndApply.swift
//  BigSyncKit
//

import Foundation
import CloudKit
#if os(macOS)
import Cocoa
#elseif os(iOS)
import UIKit
#endif
import RealmSwift
import Realm
import Combine
import RealmSwiftGaps
import SwiftUtilities
import Logging
import CryptoKit

extension RealmSwiftAdapter {
    @BigSyncBackgroundActor
    private func observeAppForegroundNotifications() {
#if canImport(UIKit)
        NotificationCenter.default
            .publisher(for: UIApplication.willEnterForegroundNotification)
            .merge(with: NotificationCenter.default
                .publisher(for: UIApplication.didBecomeActiveNotification)
            )
            .sink { @Sendable [weak self] _ in
                guard let self else { return }
                Task { @MainActor [weak self] in
                    guard let self else { return }
                    immediateChecksSubject.send(())
                }
            }
            .store(in: &cancellables)
#endif

        appForegroundCancellable = immediateChecksSubject
            .debounceLeadingTrailing(for: .seconds(6), scheduler: bigSyncKitQueue)
            .sink { @Sendable [weak self] _ in
                guard let self else { return }
                Task(priority: .background) { @BigSyncBackgroundActor [weak self] in
                    guard let self, let persistenceRealm = self.realmProvider?.persistenceRealm else { return }
                    updateHasChanges(realm: persistenceRealm)
                }
            }

        immediateChecksSubject.send(())
    }

    @BigSyncBackgroundActor
    func observeRealmChanges() {
        guard let targetReaderRealms = realmProvider?.targetReaderRealms else { return }

        // Subscribe to the subject with a 6-second debounce
        realmChangesSubject
#if DEBUG
            .debounceLeadingTrailing(for: .seconds(2), scheduler: bigSyncKitQueue)
#else
            .delay(for: .seconds(4), scheduler: bigSyncKitQueue)
            .debounceLeadingTrailing(for: .seconds(10), scheduler: bigSyncKitQueue)
#endif
            .sink { @Sendable [weak self] _ in
                guard let self else { return }
                // This drain shares the actor and tracking Realm with foreground
                // synchronization. Do not demote its admission: a foreground
                // drain can queue behind its already acquired async transaction.
                Task { @BigSyncBackgroundActor [weak self] in
                    self?.startObservedRealmChangesTaskIfNeeded()
                }
            }
            .store(in: &cancellables)

        // Every supported target Realm has the durable record-level journal.
        // Older timestamp metadata is consulted only by the bounded recovery
        // scan above, never by steady-state observation.
        for (idx, targetReaderRealm) in targetReaderRealms.enumerated() {
            let token = targetReaderRealm.objects(BigSyncPendingMutation.self).observe {
                [weak self] changes in
                guard let self else { return }
                switch changes {
                case .initial:
                    return
                case .update(let collection, let deletions, let insertions, let modifications):
                    guard !deletions.isEmpty || !insertions.isEmpty || !modifications.isEmpty else {
                        return
                    }
                    let changedIndexes = Set(insertions).union(modifications)
                    let recordNames = changedIndexes.map {
                        collection[$0].recordName
                    }
                    guard !recordNames.isEmpty else { return }
                    Task { @BigSyncBackgroundActor [weak self] in
                        self?.enqueueObservedJournalRecordNames(
                            recordNames,
                            realmIndex: idx
                        )
                    }
                    return
                case .error(let error):
                    // RealmSwift 20 documents collection observation errors
                    // as unreachable. The durable rows remain available for
                    // the next setup/terminal drain if the runtime ever
                    // violates that contract.
                    assertionFailure(
                        "Unexpected Realm collection observation error: \(error)"
                    )
                    return
                }
            }
            cancellables.insert(AnyCancellable { token.invalidate() })
        }
    }

    @BigSyncBackgroundActor
    private func enqueueObservedJournalRecordNames(
        _ recordNames: [String],
        realmIndex: Int
    ) {
        observedJournalRecordNames[realmIndex, default: []]
            .formUnion(recordNames)
        realmChangesSubject.send(())
    }

    @BigSyncBackgroundActor
    private func startObservedRealmChangesTaskIfNeeded() {
#if DEBUG
        traceJournalForwarding(
            "observed-admission cancelled=\(cancelSync) preparing=\(isPreparingFencedMigration) "
                + "setupInterrupted=\(isSetupInterrupted) "
                + "existingTask=\(String(describing: observedRealmChangesTaskID)) "
                + "queued=\(observedJournalRecordNames.values.reduce(0) { $0 + $1.count })"
        )
#endif
        guard !cancelSync, !isPreparingFencedMigration,
              observedRealmChangesTask == nil else {
#if DEBUG
            traceJournalForwarding("observed-admission-declined")
#endif
            return
        }
        let taskID = UUID()
#if DEBUG
        traceJournalForwarding("observed-admission-accepted task=\(taskID)")
#endif
        observedRealmChangesTaskID = taskID
        // Preserve the admitting task's priority. Callers can wait on a
        // post-write lifecycle barrier rather than this task's value, so Swift
        // cannot donate their priority through a Task.value dependency.
        observedRealmChangesTask = Task {
            @BigSyncBackgroundActor [weak self] in
            guard let self else { return }
#if DEBUG
            traceJournalForwarding(
                "observed-task-entered task=\(taskID) priority=\(Task.currentPriority.rawValue)"
            )
            defer { traceJournalForwarding("observed-task-exited task=\(taskID)") }
#endif
            do {
                try await processObservedRealmChanges()
            } catch is CancellationError {
                // The durable journal names were requeued. unsetCancellation()
                // will signal the processor after the cancellation barrier.
            } catch {
                logger.error(
                    "BigSyncKit mutation journal forwarding failed: \(error)"
                )
            }
            if observedRealmChangesTaskID == taskID {
                observedRealmChangesTask = nil
                observedRealmChangesTaskID = nil
                if !cancelSync, !isPreparingFencedMigration,
                   !observedJournalRecordNames.isEmpty {
                    realmChangesSubject.send(())
                }
            }
        }
    }

    @BigSyncBackgroundActor
    private func processObservedRealmChanges() async throws {
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        guard let targetReaderRealms = realmProvider?.targetReaderRealms else {
#if DEBUG
            traceJournalForwarding("observed-process-no-realms taskCancelled=\(Task.isCancelled)")
#endif
            return
        }
        let observed = observedJournalRecordNames
        observedJournalRecordNames.removeAll(keepingCapacity: true)
#if DEBUG
        traceJournalForwarding(
            "observed-process-entered realms=\(targetReaderRealms.count) "
                + "names=\(observed.values.reduce(0) { $0 + $1.count })"
        )
        defer { traceJournalForwarding("observed-process-exited") }
#endif

        do {
            try validateOwner()
            for (idx, recordNames) in observed
            where idx < targetReaderRealms.count {
                try validateOwner()
                let realm = targetReaderRealms[idx]
                let pending = pendingMutationSnapshots(for: recordNames, in: realm)
                try validateOwner()
                try await forwardPendingMutations(pending, in: realm)
                try validateOwner()
            }
            // Forwarding can suspend after a durable tracking write (for
            // example while waking the synchronizer). Do not acknowledge this
            // batch as complete after a reset has cancelled it: the catch below
            // requeues its durable journal identities for the resumed adapter.
            try validateOwner()
        } catch {
#if DEBUG
            traceJournalForwarding(
                "observed-process-requeue cancelled=\(cancelSync) taskCancelled=\(Task.isCancelled)"
            )
#endif
            for (idx, recordNames) in observed {
                observedJournalRecordNames[idx, default: []]
                    .formUnion(recordNames)
            }
            if !cancelSync {
                realmChangesSubject.send(())
            }
            throw error
        }
    }

    /// Returns a frozen view pinned to this Realm's committed read version.
    /// A reentrant owner may have an open write on the shared live handle; Realm
    /// freezing is keyed from the read transaction version, so provisional
    /// mutations are excluded. Refresh first only when no write owns the handle,
    /// then freeze unconditionally because refresh notification delivery can
    /// itself open a write.
    @BigSyncBackgroundActor
    func committedRealmReadSnapshot(in realm: Realm) -> Realm {
        if !realm.isFrozen && !realm.isInWriteTransaction {
            if realm.refresh() {
                invalidateEvidenceInspectionCache(for: realm)
            }
        }
        return realm.freeze()
    }

    /// Immutable ownership of a split target/tracking operation. A cancelled
    /// attempt remains obsolete even when a successor clears cancelSync again.
    /// Legacy models need this fence too, without opting into record rebasing.
    @BigSyncBackgroundActor
    func operationLifecycleValidator() -> (@BigSyncBackgroundActor @Sendable () throws -> Void) {
        let generation = cancellationGeneration
        let account = activeAccountScopeIdentifier
        let binding = activeReplicaBindingGenerationIdentifier
        let context = recordRebaseContext
        let container = activeContainerIdentifier
        let scope = activeDatabaseScopeRawValue
        return {
            try Task.checkCancellation()
            guard !self.cancelSync, self.cancellationGeneration == generation,
                  self.activeAccountScopeIdentifier == account,
                  self.activeReplicaBindingGenerationIdentifier == binding,
                  self.recordRebaseContext == context,
                  self.activeContainerIdentifier == container,
                  self.activeDatabaseScopeRawValue == scope else {
                throw CancellationError()
            }
        }
    }

    @BigSyncBackgroundActor
    func operationOwnerValidator(
        allowProviderInitialization: Bool = false
    ) -> (@BigSyncBackgroundActor @Sendable () throws -> Void) {
        let validateLifecycle = operationLifecycleValidator()
        let provider = realmProvider
        return {
            try validateLifecycle()
            guard self.realmProvider === provider
                || (allowProviderInitialization && provider == nil) else {
                throw CancellationError()
            }
        }
    }

    @BigSyncBackgroundActor
    func preparationOwnerValidator() -> (@BigSyncBackgroundActor @Sendable () throws -> Void) {
        let validateOwner = operationOwnerValidator()
        let issuer = acknowledgementIssuerID
        return {
            try validateOwner()
            guard self.acknowledgementIssuerID == issuer else { throw CancellationError() }
        }
    }

    @BigSyncBackgroundActor
    func pendingMutationSnapshots(
        for recordNames: some Sequence<String>,
        in realm: Realm
    ) -> [BigSyncPendingMutationSnapshot] {
        let snapshot = committedRealmReadSnapshot(in: realm)
        return recordNames.compactMap { recordName in
            guard let mutation = snapshot.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            ) else { return nil }
            return pendingMutationSnapshot(mutation)
        }
    }

    private func pendingMutationSnapshot(
        _ mutation: BigSyncPendingMutation
    ) -> BigSyncPendingMutationSnapshot {
        BigSyncPendingMutationSnapshot(
            recordName: mutation.recordName,
            entityType: mutation.entityType,
            objectIdentifier: mutation.objectIdentifier,
            accountScopeIdentifier: mutation.accountScopeIdentifier,
            replicaBindingGenerationIdentifier:
                mutation.replicaBindingGenerationIdentifier,
            generation: mutation.generation
        )
    }

    func pendingMutationTargetsDeletedObject(
        _ mutation: BigSyncPendingMutation,
        in realm: Realm
    ) -> Bool {
        guard let objectType = modelTypes[mutation.entityType],
              let primaryKey = objectType.primaryKey()
                ?? objectType.sharedSchema()?.primaryKeyProperty?.name,
              let primaryKeyProperty = objectType.sharedSchema()?.properties
                .first(where: { $0.name == primaryKey }) else {
            return false
        }
        let primaryKeyValue: Any
        switch primaryKeyProperty.type {
        case .string:
            primaryKeyValue = mutation.objectIdentifier
        case .int:
            guard let value = Int64(mutation.objectIdentifier) else { return false }
            primaryKeyValue = value
        case .UUID:
            guard let value = UUID(uuidString: mutation.objectIdentifier) else { return false }
            primaryKeyValue = value
        case .objectId:
            guard let value = try? ObjectId(string: mutation.objectIdentifier) else { return false }
            primaryKeyValue = value
        default:
            return false
        }
        guard let object = realm.object(ofType: objectType, forPrimaryKey: primaryKeyValue) else { return false }
        return BigSyncRecordLifecycle.isPhysicalDeletion(object)
    }

    /// Immediately updates.
    @BigSyncBackgroundActor
    func updateCreatedAndModified(
        notifyDelegate: Bool = true,
        progress: (@BigSyncBackgroundActor @Sendable (String) -> Void)? = nil
    ) async throws {
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        guard let targetReaderRealms = realmProvider?.targetReaderRealms else { return }
        for (index, targetReaderRealm) in targetReaderRealms.enumerated() {
            progress?("adapter-import-target-\(index)-started")
            try validateOwner()
            try await forwardPendingMutations(
                in: targetReaderRealm,
                notifyDelegate: notifyDelegate,
                progress: progress
            )
            try validateOwner()
            progress?("adapter-import-target-\(index)-completed")
            try validateOwner()
        }
    }

    @BigSyncBackgroundActor
    @discardableResult
    func forwardPendingMutations(
        in targetReaderRealm: Realm,
        notifyDelegate: Bool = true,
        progress: (@BigSyncBackgroundActor @Sendable (String) -> Void)? = nil
    ) async throws -> Int {
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        // Freeze the journal boundary so paging does not change which generations
        // this drain promises to forward, while avoiding one O(N) snapshot array.
        progress?("adapter-import-journal-snapshot-started")
        try validateOwner()
        let committedTarget = committedRealmReadSnapshot(
            in: targetReaderRealm
        )
        let mutations = committedTarget.objects(BigSyncPendingMutation.self)
            .sorted(byKeyPath: "recordName")
        let mutationCount = mutations.count
        progress?("adapter-import-journal-snapshot-completed")
        try validateOwner()
        let pageSize = 1_000
        var forwardedCount = 0
        var offset = 0
        while offset < mutationCount {
            try validateOwner()
            let end = min(offset + pageSize, mutationCount)
            var pending = [BigSyncPendingMutationSnapshot]()
            pending.reserveCapacity(end - offset)
            for index in offset..<end {
                pending.append(pendingMutationSnapshot(mutations[index]))
            }
            progress?("adapter-import-journal-page-tracking-started")
            try validateOwner()
            forwardedCount += try await forwardPendingMutations(
                pending,
                in: targetReaderRealm,
                notifyDelegate: false,
                updateStatus: false
            )
            try validateOwner()
            progress?("adapter-import-journal-page-tracking-completed")
            try validateOwner()
            offset = end
            await Task.yield()
        }

        try validateOwner()
        if forwardedCount > 0,
           let persistenceRealm = realmProvider?.persistenceRealm {
            progress?("adapter-import-delegate-started")
            try validateOwner()
            updateHasChanges(realm: persistenceRealm)
            try validateOwner()
            if notifyDelegate {
                await modelAdapterDelegate?.hasChangesToUpload()
            }
            try validateOwner()
            progress?("adapter-import-delegate-completed")
            try validateOwner()
        }
        try validateOwner()
        return forwardedCount
    }

    @BigSyncBackgroundActor
    @discardableResult
    func forwardPendingMutations(
        _ pending: [BigSyncPendingMutationSnapshot],
        in targetReaderRealm: Realm,
        notifyDelegate: Bool = true,
        updateStatus: Bool = true
    ) async throws -> Int {
        let validateOwner = operationOwnerValidator()
        try validateOwner()
#if DEBUG
        let traceOperation = beginJournalForwardingTraceOperation()
        traceJournalForwarding("forward-entered operation=\(traceOperation) pending=\(pending.count)")
        defer { traceJournalForwarding("forward-exited operation=\(traceOperation)") }
#endif
        guard let realmProvider,
              let persistenceRealm = realmProvider.persistenceRealm else {
#if DEBUG
            traceJournalForwarding("forward-no-provider operation=\(traceOperation)")
#endif
            return 0
        }
        guard !pending.isEmpty else {
#if DEBUG
            traceJournalForwarding("forward-empty operation=\(traceOperation)")
#endif
            return 0
        }
        let ignoredGenerationsByRecordName = pending.reduce(into: [String: String]()) {
            result, mutation in
            if self.modelTypes[mutation.entityType] == nil
                || self.excludedClassNames.contains(mutation.entityType) {
                result[mutation.recordName] = mutation.generation
            }
        }
        let trackedPending = pending.filter {
            self.modelTypes[$0.entityType] != nil
                && !self.excludedClassNames.contains($0.entityType)
                && self.pendingMutationIsEligibleForActiveTransport($0)
        }

#if DEBUG
        if _testJournalForwardingTrace != nil {
            traceJournalForwarding(
                "forward-eligibility operation=\(traceOperation) tracked=\(trackedPending.count) "
                    + "ignored=\(ignoredGenerationsByRecordName.count)"
            )
            for mutation in pending {
                let accountMatches = accountScopePropertyByClassName[mutation.entityType] == nil
                    || (activeAccountScopeIdentifier != nil
                        && mutation.accountScopeIdentifier == activeAccountScopeIdentifier)
                let bindingMatches = mutation.replicaBindingGenerationIdentifier
                    == activeReplicaBindingGenerationIdentifier
                traceJournalForwarding(
                    "forward-row operation=\(traceOperation) record=\(mutation.recordName) "
                        + "known=\(modelTypes[mutation.entityType] != nil) "
                        + "excluded=\(excludedClassNames.contains(mutation.entityType)) "
                        + "accountMatches=\(accountMatches) "
                        + "bindingMatches=\(bindingMatches)"
                )
            }
        }
#endif
        var forwardedCount = 0
        for chunk in trackedPending.chunks(ofCount: 1000) {
            try validateOwner()
#if DEBUG
            traceJournalForwarding(
                "before-hook-entered operation=\(traceOperation) "
                    + "installed=\(_testBeforePendingMutationTrackingWrite != nil)"
            )
            try await _testBeforePendingMutationTrackingWrite?()
            traceJournalForwarding("before-hook-returned operation=\(traceOperation)")
#endif
            // Queue behind any persistence transaction already admitted on
            // this actor. A direct `write` can attempt a nested begin while an
            // earlier `asyncWrite` is suspended at its commit boundary.
#if DEBUG
            traceJournalForwarding(
                "tracking-write-requested operation=\(traceOperation) "
                    + "inTransaction=\(persistenceRealm.isInWriteTransaction) chunk=\(chunk.count)"
            )
#endif
            try validateOwner()
            try await persistenceRealm.asyncWritePreservingOwnership {
                try validateOwner()
#if DEBUG
                traceJournalForwarding("tracking-closure-entered operation=\(traceOperation)")
                defer { traceJournalForwarding("tracking-closure-exited operation=\(traceOperation)") }
#endif
                // A frozen/page snapshot can become stale while this task is
                // waiting for the tracking transaction. Re-resolve each
                // identity only after that transaction is acquired, but from
                // the target's committed read version: another suspended target
                // owner may still have provisional journal/object changes on
                // the shared live handle.
#if DEBUG
                traceJournalForwarding("tracking-target-refresh-started operation=\(traceOperation)")
#endif
                let committedTarget = committedRealmReadSnapshot(
                    in: targetReaderRealm
                )
#if DEBUG
                traceJournalForwarding("tracking-target-refresh-completed operation=\(traceOperation)")
#endif
                // Resolve the transport lane only on this final committed cut.
                let currentMutations: [(BigSyncPendingMutationSnapshot, Bool)] =
                    chunk.compactMap { mutation in
                        guard let current = committedTarget.object(
                            ofType: BigSyncPendingMutation.self,
                            forPrimaryKey: mutation.recordName
                        ) else { return nil }
                        return (pendingMutationSnapshot(current),
                                pendingMutationTargetsDeletedObject(current, in: committedTarget))
                    }
#if DEBUG
                traceJournalForwarding(
                    "tracking-live-snapshot operation=\(traceOperation) count=\(currentMutations.count)"
                )
#endif
                try validateOwner()
                for (mutation, isDeletion) in currentMutations {
                    try validateOwner()
                    // The account can change while this task is suspended
                    // waiting for the persistence transaction. Recheck the
                    // committed journal snapshot at the final publication boundary
                    // so old-account work is never copied into the new run's
                    // tracking Realm.
                    guard pendingMutationIsEligibleForActiveTransport(
                        mutation
                    ) else {
                        continue
                    }
                    if let tracked = persistenceRealm.object(
                        ofType: SyncedEntity.self,
                        forPrimaryKey: mutation.recordName
                    ) {
                        if tracked.pendingGeneration == mutation.generation,
                           tracked.pendingReplicaBindingGenerationIdentifier
                               == mutation.replicaBindingGenerationIdentifier,
                           (isDeletion
                                ? tracked.entityState == .deletedLocally
                                : tracked.entityState == .new
                                    || tracked.entityState == .changed) {
                            // A model may adopt retained tombstones while this
                            // exact journal generation is already in the physical
                            // deletion lane. Generation equality proves ownership,
                            // not that the cached transport kind is still current.
                            // Forward the existing generation through updateTracking
                            // when its lane changed; never manufacture a new edit.
                            continue
                        }
                    }
                    updateTracking(
                        objectIdentifier: mutation.objectIdentifier,
                        entityName: mutation.entityType,
                        inserted: false,
                        modified: !isDeletion,
                        deleted: isDeletion,
                        generation: mutation.generation,
                        replicaBindingGenerationIdentifier:
                            mutation.replicaBindingGenerationIdentifier,
                        persistenceRealm: persistenceRealm
                    )
                    forwardedCount += 1
                }
                try validateOwner()
            }
            try validateOwner()
#if DEBUG
            traceJournalForwarding("tracking-write-returned operation=\(traceOperation)")
            traceJournalForwarding(
                "after-hook-entered operation=\(traceOperation) "
                    + "installed=\(_testAfterPendingMutationTrackingWrite != nil)"
            )
            try await _testAfterPendingMutationTrackingWrite?()
            traceJournalForwarding("after-hook-returned operation=\(traceOperation)")
#endif
            try validateOwner()
        }

        try validateOwner()
        if !ignoredGenerationsByRecordName.isEmpty {
            try await writeTargetRealmPreservingEvidenceCache(targetReaderRealm) {
                try validateOwner()
                for (recordName, ignoredGeneration) in ignoredGenerationsByRecordName {
                    try validateOwner()
                    if let mutation = targetReaderRealm.object(
                        ofType: BigSyncPendingMutation.self,
                        forPrimaryKey: recordName
                    ), mutation.generation == ignoredGeneration {
                        targetReaderRealm.delete(mutation)
                    }
                }
                try validateOwner()
            }
            try validateOwner()
        }

        try validateOwner()
        if forwardedCount > 0, updateStatus {
            updateHasChanges(realm: persistenceRealm)
            try validateOwner()
            if notifyDelegate {
                await modelAdapterDelegate?.hasChangesToUpload()
                try validateOwner()
            }
        }
        try validateOwner()
        return forwardedCount
    }

#if DEBUG
    @BigSyncBackgroundActor
    private func enqueueCreatedAndModified(
        in realm: Realm? = nil,
        includeOnlyInitialSyncEligible: Bool = false
    ) async {
        let realms: [Realm]
        if let realm {
            realms = [realm]
        } else {
            realms = realmProvider?.targetReaderRealmObjects ?? []
        }
        for targetReaderRealm in realms {
            for schema in targetReaderRealm.schema.objectSchema where !excludedClassNames.contains(schema.className) {

                guard let objectClass = self.realmObjectClass(name: schema.className) else { continue }
                guard objectClass.conforms(to: ChangeMetadataRecordable.self) else { continue }
                await self.enqueueCreatedAndModified(
                    in: objectClass,
                    schemaName: schema.className,
                    includeOnlyInitialSyncEligible: includeOnlyInitialSyncEligible
                )
            }
        }

        if let persistenceRealm = realmProvider?.persistenceRealm {
            updateHasChanges(realm: persistenceRealm)
        }
    }

    @BigSyncBackgroundActor
    private func enqueueCreatedAndModified(
        in objectClass: Object.Type,
        schemaName: String,
        includeOnlyInitialSyncEligible: Bool = false
    ) async {
        guard let targetReaderRealm = realmProvider?.targetReaderRealmPerSchemaName[schemaName] else {
            //            print("Could not get realms or syncedEntityType for \(schemaName)")
            logger.error("Could not get realms or syncedEntityType for \(schemaName)")
            return
        }

        // TODO: Optimize by not checking records that we just fetched which triggered this to be called

        let lastTrackedChangesAt = await getLastTrackedChangesAt(forEntityType: schemaName) ?? .distantPast
        let createdPredicate = NSPredicate(format: "createdAt > %@ AND explicitlyModifiedAt > %@", lastTrackedChangesAt as NSDate, lastTrackedChangesAt as NSDate)
        // TODO: Slightly possible for this to miss records that are created with the same explicitlyModifiedAt as the last enqueueing but that didn't exist yet the last time it was called
        let modifiedPredicate = NSPredicate(format: "explicitlyModifiedAt > %@ AND createdAt <= %@", lastTrackedChangesAt as NSDate, lastTrackedChangesAt as NSDate)

        let primaryKey = objectClass.primaryKey() ?? objectClass.sharedSchema()?.primaryKeyProperty?.name ?? ""

        let prefix = schemaName + "."
        func pendingChanges(
            matching predicate: NSPredicate
        ) -> (changes: [PendingObjectChange], latestExplicitlyModifiedAt: Date?) {
            var changes: [PendingObjectChange] = []
            var latestExplicitlyModifiedAt: Date?
            var matchingObjects: Results<Object> = targetReaderRealm.objects(
                objectClass
            )
                .filter(predicate)
            if let accountScopeProperty =
                    accountScopePropertyByClassName[schemaName] {
                guard let activeAccountScopeIdentifier else {
                    return ([], nil)
                }
                matchingObjects = matchingObjects.filter(
                    NSPredicate(
                        format: "%K == %@",
                        accountScopeProperty,
                        activeAccountScopeIdentifier
                    )
                )
            }
            if includeOnlyInitialSyncEligible,
               let eligibilityType = objectClass
                    as? CloudKitInitialSyncEligibilityModel.Type {
                matchingObjects = matchingObjects.filter(
                    eligibilityType.initialCloudKitSyncEligibilityPredicate
                )
            }
            for object in matchingObjects {
                let change = PendingObjectChange(
                    objectID: Self.getTargetObjectStringIdentifier(for: object, usingPrimaryKey: primaryKey),
                    modifiedAt: object["modifiedAt"] as? Date,
                    explicitlyModifiedAt: object["explicitlyModifiedAt"] as? Date
                )
                latestExplicitlyModifiedAt = maxDate(latestExplicitlyModifiedAt, change.explicitlyModifiedAt)
                guard let fetchedModified = recentlyFetchedRecordModifiedAts[prefix + change.objectID],
                      let modifiedAt = change.modifiedAt else {
                    changes.append(change)
                    continue
                }
                if modifiedAt != fetchedModified {
                    changes.append(change)
                }
            }
            return (changes, latestExplicitlyModifiedAt)
        }

        let created = pendingChanges(matching: createdPredicate)
        let modified = pendingChanges(matching: modifiedPredicate)
        let filteredCreated = created.changes
        let filteredModified = modified.changes
        let observedCreatedOrModified = created.latestExplicitlyModifiedAt != nil || modified.latestExplicitlyModifiedAt != nil
        if let latestObservedExplicitlyModifiedAt = maxDate(
            created.latestExplicitlyModifiedAt,
            modified.latestExplicitlyModifiedAt
        ) {
            resultsChangeSet.trackedChangeHighWatermarks[schemaName] = max(
                resultsChangeSet.trackedChangeHighWatermarks[schemaName] ?? .distantPast,
                latestObservedExplicitlyModifiedAt
            )
        }

        //        if created.isEmpty && modified.isEmpty {
        //            let (maxCreatedAt, maxModifiedAt) =  (
        //                targetReaderRealm.objects(objectClass as! Object.Type)
        //                    .max(ofProperty: "createdAt") as Date?,
        //                targetReaderRealm.objects(objectClass as! Object.Type)
        //                    .max(ofProperty: "modifiedAt") as Date?
        //            )
        //            debugPrint("Warning: enueueCreatedAndModified called without any matching records to enqueue as created or modified. Object class:", objectClass, "Last tracked changes at:", lastTrackedChangesAt, "Last created at:", maxCreatedAt, "Last modified at:", maxModifiedAt)
        //        }

        if !filteredCreated.isEmpty {
            let insertions = resultsChangeSet.insertions[schemaName, default: ([], nil)]
            let updatedInsertions: (Set<String>, Date?) = (
                insertions.0.union(filteredCreated.map(\.objectID)),
                maxDate(insertions.1, latestExplicitlyModifiedAt(in: filteredCreated))
            )
            resultsChangeSet.insertions[schemaName] = updatedInsertions
        }
        if !filteredModified.isEmpty {
            let modifications = resultsChangeSet.modifications[schemaName, default: ([], nil)]
            let updatedModifications: (Set<String>, Date?) = (
                modifications.0.union(filteredModified.map(\.objectID)),
                maxDate(modifications.1, latestExplicitlyModifiedAt(in: filteredModified))
            )
            resultsChangeSet.modifications[schemaName] = updatedModifications
        }

        // Persist the new lastTrackedChangesAt
        //        await persistenceRealm.asyncRefresh()
        if observedCreatedOrModified {
            for change in filteredCreated {
                recentlyFetchedRecordModifiedAts.removeValue(forKey: prefix + change.objectID)
            }
            for change in filteredModified {
                recentlyFetchedRecordModifiedAts.removeValue(forKey: prefix + change.objectID)
            }

            // The owning caller drains resultsChangeSet before returning. This
            // keeps pre-journal timestamp scans inside the same cancellation
            // barrier instead of launching a second debounced task.
        }
    }

#endif
#if DEBUG
    @BigSyncBackgroundActor
    func _test_installCancellationTasks(
        initial: Task<Void, Never>, setup: Task<Void, Error>, observed: Task<Void, Never>
    ) {
        setupGeneration = UUID()
        initialSetupTask = initial
        setupTask = setup
        observedRealmChangesTask = observed
    }

    @BigSyncBackgroundActor
    var _test_hasInitialSetupTask: Bool { initialSetupTask != nil }

    @BigSyncBackgroundActor
    func _test_enqueueObservedJournalRecordNames(
        _ recordNames: [String],
        realmIndex: Int = 0
    ) {
        enqueueObservedJournalRecordNames(
            recordNames,
            realmIndex: realmIndex
        )
    }

    @BigSyncBackgroundActor
    func _test_processObservedRealmChanges() async throws {
        try await processObservedRealmChanges()
    }

    @BigSyncBackgroundActor
    func _test_startObservedRealmChangesTaskIfNeeded() {
        startObservedRealmChangesTaskIfNeeded()
    }

    @BigSyncBackgroundActor
    func _test_hasPendingObservedRealmChanges() -> Bool {
        !observedJournalRecordNames.isEmpty
    }

    @BigSyncBackgroundActor
    func _test_enqueueCreatedAndModifiedAndProcess(in realm: Realm) async throws {
        await enqueueCreatedAndModified(in: realm)
        try await processEnqueuedChanges()
    }

    @BigSyncBackgroundActor
    func _test_markRecentlyFetchedRecord(entityType: String, identifier: String, modifiedAt: Date) {
        recentlyFetchedRecordModifiedAts[entityType + "." + identifier] = modifiedAt
    }

    @BigSyncBackgroundActor
    @discardableResult
    func _test_forwardPendingMutations(in realm: Realm) async throws -> Int {
        try await forwardPendingMutations(in: realm)
    }

    @BigSyncBackgroundActor
    func _test_setup() async throws {
        // Tests that model relaunch/recovery explicitly force setup. Production
        // readiness checks use the completed-state fast path.
        isSetupInterrupted = true
        try await ensureSetup()
    }
#endif

#if DEBUG
    @BigSyncBackgroundActor
    private func processEnqueuedChanges(notifyDelegate: Bool = true) async throws {
        guard let realmProvider = realmProvider else { return }
        guard let persistenceRealm = realmProvider.persistenceRealm else { return }
        let currentChangeSet: ResultsChangeSet
        currentChangeSet = self.resultsChangeSet
        self.resultsChangeSet = ResultsChangeSet() // Reset for next batch
        guard !currentChangeSet.insertions.isEmpty
                || !currentChangeSet.modifications.isEmpty
                || !currentChangeSet.trackedChangeHighWatermarks.isEmpty else {
            return
        }

        //        if !currentChangeSet.insertions.isEmpty {                            debugPrint("# processEnqueuedChanges INSERT RECS", currentChangeSet.insertions.compactMap { $0 })                        }
        //        if !currentChangeSet.modifications.isEmpty {                            debugPrint("# processEnqueuedChanges MODIFY RECS", currentChangeSet.modifications.values.compactMap { $0 })                        }

        for (schema, identifiers) in currentChangeSet.insertions.mapValues(\.0) {
            guard try await getOrCreateSyncedEntityType(schema) != nil else {
                throw RealmSwiftAdapterError.setupUnavailable
            }

            for chunk in identifiers.chunks(ofCount: 2000) {
                //                await persistenceRealm.asyncRefresh()
                try await persistenceRealm.asyncWritePreservingOwnership {
                    for identifier in chunk {
                        try Task.checkCancellation()
                        guard !cancelSync else { throw CancellationError() }
                        self.updateTracking(
                            objectIdentifier: identifier,
                            entityName: schema,
                            inserted: true,
                            modified: false,
                            deleted: false,
                            persistenceRealm: persistenceRealm
                        )
                    }
                }
            }
        }

        for (schema, identifiers) in currentChangeSet.modifications.mapValues(\.0) {
            guard try await getOrCreateSyncedEntityType(schema) != nil else {
                throw RealmSwiftAdapterError.setupUnavailable
            }

            for chunk in identifiers.chunks(ofCount: 2000) {
                //                await persistenceRealm.asyncRefresh()
                try await persistenceRealm.asyncWritePreservingOwnership {
                    for identifier in chunk {
                        try Task.checkCancellation()
                        guard !cancelSync else { throw CancellationError() }
                        self.updateTracking(
                            objectIdentifier: identifier,
                            entityName: schema,
                            inserted: false,
                            modified: true,
                            deleted: false,
                            persistenceRealm: persistenceRealm
                        )
                    }
                }
            }
        }

        await Task.yield()
        await persistenceRealm.asyncRefresh()

        var lastTrackedChangesAtUpdates: [(String, Date)] = []
        for (schema, latestExplicitlyModifiedAt) in currentChangeSet.trackedChangeHighWatermarks {
            try Task.checkCancellation()
            guard !cancelSync else { throw CancellationError() }
            guard let syncedEntityType = try await getOrCreateSyncedEntityType(schema) else {
                throw RealmSwiftAdapterError.setupUnavailable
            }
            guard !cancelSync else { throw CancellationError() }

            if latestExplicitlyModifiedAt > (syncedEntityType.lastTrackedChangesAt ?? .distantPast) {
                lastTrackedChangesAtUpdates.append((syncedEntityType.entityType, latestExplicitlyModifiedAt))
            }
        }
        try Task.checkCancellation()
        guard !cancelSync else { throw CancellationError() }

        if !lastTrackedChangesAtUpdates.isEmpty {
            try await persistenceRealm.asyncWritePreservingOwnership {
                for (syncedEntityType, latestExplicitlyModifiedAt) in lastTrackedChangesAtUpdates {
                    try Task.checkCancellation()
                    guard !cancelSync else { throw CancellationError() }
                    persistenceRealm.object(ofType: SyncedEntityType.self, forPrimaryKey: syncedEntityType)?.lastTrackedChangesAt = latestExplicitlyModifiedAt
                }
            }
        }

        if hasChanges && notifyDelegate {
            await modelAdapterDelegate?.hasChangesToUpload()
        }
    }

#endif
    public func hasRealmObjectClass(name: String) -> Bool {
        return modelTypes[name] != nil
    }

    func realmObjectClass(name: String) -> Object.Type? {
        return modelTypes[name]
    }

    @BigSyncBackgroundActor
    func updateHasChanges(realm: Realm) {
        let pendingStates = [
            SyncedEntityState.new.rawValue,
            SyncedEntityState.changed.rawValue,
            SyncedEntityState.deletedLocally.rawValue,
        ]
        let ownedEntityTypes = ownedEntityTypeNames.sorted()
        let pending = transportEligiblePendingEntities(
            realm.objects(SyncedEntity.self).where {
                $0.state.in(pendingStates)
                    && $0.entityType.in(ownedEntityTypes)
            }
        )
        // The common idle path only needs to prove that the indexed result is
        // still empty. Avoid recomputing its exact cardinality at every no-op
        // import, acknowledgement, and terminal callback.
        if hasChangesCount == 0, pending.first == nil {
            hasChanges = false
            return
        }
        let quarantinedNames = Array(identityQuarantinedRecordNames(in: realm))
        let results = quarantinedNames.isEmpty ? pending : pending.where { !$0.identifier.in(quarantinedNames) }
        let count: Int
        if accountScopePropertyByClassName.isEmpty {
            count = results.count
        } else {
            var targetReadSnapshots = [String: Realm]()
            var eligibleCount = 0
            for entity in results {
                let entityType = entity.entityType
                if accountScopePropertyByClassName[entityType] == nil {
                    eligibleCount += 1
                    continue
                }
                guard let targetRealm = realmProvider?.targetReaderRealmPerSchemaName[entityType] else {
                    continue
                }
                let targetSnapshot: Realm
                if let existing = targetReadSnapshots[entityType] {
                    targetSnapshot = existing
                } else {
                    let snapshot = committedRealmReadSnapshot(in: targetRealm)
                    targetReadSnapshots[entityType] = snapshot
                    targetSnapshot = snapshot
                }
                guard syncedEntityIsEligibleForActiveAccount(entity, targetReadSnapshot: targetSnapshot) else {
                    continue
                }
                if let generation = entity.pendingGeneration,
                   !preparedGenerationIsEligibleForActiveTransport(
                    recordName: entity.identifier,
                    entityType: entityType,
                    generation: generation,
                    trackingReadSnapshot: realm,
                    targetReadSnapshot: targetSnapshot
                   ) {
                    continue
                }
                eligibleCount += 1
            }
            count = eligibleCount
        }
        let previousCount = hasChangesCount
        hasChangesCount = count
        hasChanges = count > 0
        guard previousCount != count else { return }

        logger.debug(
            "QSCloudKitSynchronizer >> \(count) changed records remaining to upload."
        )
        hasChangesNotificationSequence &+= 1
        let sequence = hasChangesNotificationSequence
        let validateOwner = operationLifecycleValidator()
        Task { @BigSyncBackgroundActor [weak self] in
            guard let self,
                  self.hasChangesNotificationSequence == sequence,
                  (try? validateOwner()) != nil else { return }
            NotificationCenter.default.post(
                name: .SynchronizerChangesRemainingToUpload,
                object: nil,
                userInfo: [
                    "CloudKitSynchronizerChangesRemainingToUploadKey": self.hasChangesCount ?? count
                ]
            )
        }
    }

    @BigSyncBackgroundActor
    func updateTracking(
        objectIdentifier: String,
        entityName: String,
        inserted: Bool,
        modified: Bool,
        deleted: Bool,
        generation: String? = nil,
        replicaBindingGenerationIdentifier: String? = nil,
        persistenceRealm: Realm
    ) {
        let identifier = entityName + "." + objectIdentifier
        let pendingMutation = trackingMutationIdentity(
            generation: generation,
            replicaBindingGenerationIdentifier:
                replicaBindingGenerationIdentifier
        )
        var isNewChange = false

        let syncedEntity = Self.getSyncedEntity(objectIdentifier: identifier, realm: persistenceRealm)
        //        debugPrint("# updateTracking", identifier, "ins", inserted, "mod", modified, "syncedentity exists?", syncedEntity != nil)

        let physicalDeletion = deleted && !(modelTypes[entityName].map {
            BigSyncRecordLifecycle.retainsTombstone($0)
        } ?? false)
        let modified = modified || (deleted && !physicalDeletion)
        if physicalDeletion {
            isNewChange = true

            if let syncedEntity = syncedEntity {
                //                try? realmProvider.persistenceRealm.safeWrite {
                syncedEntity.state = SyncedEntityState.deletedLocally.rawValue
                syncedEntity.setPendingMutation(
                    generation: pendingMutation.generation,
                    replicaBindingGenerationIdentifier:
                        pendingMutation.replicaBindingGenerationIdentifier
                )
            } else {
                // No tracking row does not prove the record was never uploaded:
                // reset/recovery can rebuild the journal before persistence
                // tracking. Preserve an explicit remote tombstone instead of
                // leaving this mutation permanently unforwarded.
                let deletedEntity = SyncedEntity(
                    entityType: entityName,
                    identifier: identifier,
                    state: SyncedEntityState.deletedLocally.rawValue
                )
                deletedEntity.setPendingMutation(
                    generation: pendingMutation.generation,
                    replicaBindingGenerationIdentifier:
                        pendingMutation.replicaBindingGenerationIdentifier
                )
                persistenceRealm.add(deletedEntity, update: .modified)
            }
        } else if syncedEntity == nil {
            let createdEntity = Self.createSyncedEntity(
                entityType: entityName,
                identifier: objectIdentifier,
                modified: false,
                realm: persistenceRealm
            )
            createdEntity.setPendingMutation(
                generation: pendingMutation.generation,
                replicaBindingGenerationIdentifier:
                    pendingMutation.replicaBindingGenerationIdentifier
            )
            //            debugPrint("!! createSyncedEntity for inserted", objectIdentifier)
            if inserted {
                isNewChange = true
            }
        } else if inserted {
            guard let syncedEntity else { return }
            isNewChange = true

            if syncedEntity.state != SyncedEntityState.new.rawValue {
                // Hack to avoid crashing issue: https://github.com/realm/realm-swift/issues/8333
                if let syncedEntity = Self.getSyncedEntity(objectIdentifier: identifier, realm: persistenceRealm), syncedEntity.state != SyncedEntityState.new.rawValue {
                    syncedEntity.state = SyncedEntityState.new.rawValue
                }
            }
            syncedEntity.setPendingMutation(
                generation: pendingMutation.generation,
                replicaBindingGenerationIdentifier:
                    pendingMutation.replicaBindingGenerationIdentifier
            )
        } else {
            guard let syncedEntity else { return }
            isNewChange = true

            if modified && (
                syncedEntity.state == SyncedEntityState.deletedLocally.rawValue ||
                syncedEntity.state == SyncedEntityState.deletedRemotely.rawValue ||
                syncedEntity.state == SyncedEntityState.recreatingRemotely.rawValue
            ) {
                syncedEntity.state = SyncedEntityState.new.rawValue
                syncedEntity.encodedRecord = nil
            } else if modified && syncedEntity.state == SyncedEntityState.awaitingServerEvidence.rawValue {
                syncedEntity.state = syncedEntity.encodedRecord == nil
                    ? SyncedEntityState.new.rawValue
                    : SyncedEntityState.changed.rawValue
            } else if syncedEntity.state == SyncedEntityState.synced.rawValue && modified {
                // Hack to avoid crashing issue: https://github.com/realm/realm-swift/issues/8333
                //                    persistenceRealm.refresh()
                if let syncedEntity = Self.getSyncedEntity(objectIdentifier: identifier, realm: persistenceRealm), syncedEntity.state != SyncedEntityState.changed.rawValue {
                    //                    try? realmProvider.persistenceRealm.safeWrite {
                    syncedEntity.state = SyncedEntityState.changed.rawValue
                    // If state was New (or Modified already) then leave it as that
                }
            }
            if modified {
                syncedEntity.setPendingMutation(
                    generation: pendingMutation.generation,
                    replicaBindingGenerationIdentifier:
                        pendingMutation.replicaBindingGenerationIdentifier
                )
            }
        }

        if !hasChanges && isNewChange {
            hasChanges = true
        }
    }

    @BigSyncBackgroundActor
    func createMissingSyncedEntities() async throws {
        guard let targetReaderRealms = realmProvider?.targetReaderRealms, let persistenceRealm = realmProvider?.persistenceRealm else { return }

        var identifiersPerEntityType = [String: Set<String>]()

        for targetReaderRealm in targetReaderRealms {
            for schema in targetReaderRealm.schema.objectSchema where !excludedClassNames.contains(schema.className) {
                guard let objectClass = self.realmObjectClass(name: schema.className) else {
                    continue
                }

                guard let primaryKeyName = objectClass.primaryKey() ?? objectClass.sharedSchema()?.primaryKeyProperty?.name else {
                    continue
                }

                var objects: Results<Object> = targetReaderRealm.objects(
                    objectClass
                )
                if let eligibilityType = objectClass
                    as? CloudKitInitialSyncEligibilityModel.Type {
                    objects = objects.filter(
                        eligibilityType.initialCloudKitSyncEligibilityPredicate
                    )
                }
                if objects.isEmpty {
                    continue
                }

                var identifierSet = identifiersPerEntityType[schema.className] ?? Set<String>()
                for object in objects {
                    guard !cancelSync else {
                        throw CancellationError()
                    }

                    let identifierSuffix = Self.getTargetObjectStringIdentifier(for: object, usingPrimaryKey: primaryKeyName)
                    identifierSet.insert(schema.className + "." + identifierSuffix)
                }
                identifiersPerEntityType[schema.className] = identifierSet
            }
        }

        guard !identifiersPerEntityType.isEmpty else { return }

        let syncedEntities = persistenceRealm.objects(SyncedEntity.self)
        var missingEntities = [String: [String]]()

        for (entityType, identifierSet) in identifiersPerEntityType {
            guard !cancelSync else {
                throw CancellationError()
            }

            let existingIdentifiers = Set(
                syncedEntities
                    .where { $0.entityType == entityType }
                    .map(\.identifier)
            )
            let missingIdentifiers = identifierSet.subtracting(existingIdentifiers)

            if !missingIdentifiers.isEmpty {
                missingEntities[entityType] = Array(missingIdentifiers)
            }
        }

        for (entityType, identifiers) in missingEntities {
            logger.info("QSCloudKitSynchronizer >> Create \(identifiers.count) missing synced entities for \(entityType)")
            try await createSyncedEntities(entityType: entityType, identifiers: identifiers)
        }
    }

    @BigSyncBackgroundActor
    func createSyncedEntities(entityType: String, identifiers: [String]) async throws {
        //                debugPrint("Create synced entities", entityType, identifiers.count)
        //        logger.info("QSCloudKitSynchronizer >> Creating \(identifiers.count) SyncedEntity records for \(entityType)…")
        for chunk in identifiers.chunks(ofCount: 500) {
            guard let persistenceRealm = realmProvider?.persistenceRealm else { return }
            try await persistenceRealm.asyncWritePreservingOwnership {
                for identifier in chunk {
                    guard !cancelSync else {
                        throw CancellationError()
                    }
                    let syncedEntity = SyncedEntity(entityType: entityType, identifier: identifier, state: SyncedEntityState.new.rawValue)
                    let pendingMutation = trackingMutationIdentity(
                        generation: nil,
                        replicaBindingGenerationIdentifier: nil
                    )
                    syncedEntity.setPendingMutation(
                        generation: pendingMutation.generation,
                        replicaBindingGenerationIdentifier:
                            pendingMutation
                                .replicaBindingGenerationIdentifier
                    )
                    persistenceRealm.add(syncedEntity, update: .modified)
                }
            }
            await Task.yield()
            //            await persistenceRealm.asyncRefresh()
        }
        //        logger.info("QSCloudKitSynchronizer >> Created \(identifiers.count) SyncedEntity records for \(entityType)")
    }

    @BigSyncBackgroundActor
    @discardableResult
    static func createSyncedEntity(entityType: String, identifier: String, modified: Bool, realm: Realm) -> SyncedEntity {
        let syncedEntity = SyncedEntity(entityType: entityType, identifier: "\(entityType).\(identifier)", state: modified ? SyncedEntityState.changed.rawValue : SyncedEntityState.new.rawValue)

        //        realm.refresh()
        realm.add(syncedEntity, update: .modified)
        return syncedEntity
    }

    @BigSyncBackgroundActor
    func writeSyncedEntities(
        syncedEntities: [SyncedEntity],
        realmProvider: RealmProvider,
        validateAuthority: @BigSyncBackgroundActor @Sendable () throws -> Void
    ) async throws {
        try validateAuthority()
        guard let persistenceRealm = realmProvider.persistenceRealm else { return }
        //        await persistenceRealm.asyncRefresh()
        try await persistenceRealm.asyncWritePreservingOwnership {
            try validateAuthority()
            for entity in syncedEntities {
                try validateAuthority()
                // These are selection-time cache candidates. A concurrent
                // journal forward may already have created a newer pending
                // tracking row for the same record; preserve that row.
                guard persistenceRealm.object(
                    ofType: SyncedEntity.self,
                    forPrimaryKey: entity.identifier
                ) == nil else {
                    continue
                }
                persistenceRealm.add(entity)
            }
            try validateAuthority()
        }
        try validateAuthority()
    }

    func getObjectIdentifier(for syncedEntity: SyncedEntity) -> Any? {
        getObjectIdentifier(
            recordName: syncedEntity.identifier,
            entityType: syncedEntity.entityType
        )
    }

    func getObjectIdentifier(recordName: String, entityType: String) -> Any? {
        guard let identifier = objectIdentifier(
            fromCloudKitRecordName: recordName, expectedEntityType: entityType
        ) else { return nil }
        return getObjectIdentifier(stringObjectId: identifier, entityType: entityType)
    }

    func getObjectIdentifier(stringObjectId: String, entityType: String) -> Any? {
        guard let schema = self.realmObjectClass(name: entityType)?.sharedSchema(),
              let keyType = schema.primaryKeyProperty?.type else {
            return nil
        }

        return Self.primaryKeyValue(stringObjectId, type: keyType)
    }

    static func primaryKeyValue(_ stringObjectId: String, type keyType: PropertyType) -> Any? {
        guard !stringObjectId.isEmpty else { return nil }
        // Tracking, journals and comparison evidence use the stored record name
        // as their identity. A typed key must retain the exact spelling emitted
        // by getTargetObjectStringIdentifier; accepting an alias would resolve
        // another record's target while missing its pending generation.
        switch keyType {
        case .int:
            guard let value = Int(stringObjectId),
                  BigSyncStringIdentity.equal(String(value), stringObjectId) else {
                return nil
            }
            return value
        case .objectId:
            guard let value = try? ObjectId(string: stringObjectId),
                  BigSyncStringIdentity.equal(String(describing: value), stringObjectId) else {
                return nil
            }
            return value
        case .string:
            return stringObjectId
        case .UUID:
            guard let value = UUID(uuidString: stringObjectId),
                  BigSyncStringIdentity.equal(String(describing: value), stringObjectId) else {
                return nil
            }
            return value
        default:
            return stringObjectId
        }
    }

    @BigSyncBackgroundActor
    func syncedEntity(for object: Object, realm: Realm) -> SyncedEntity? {
        guard let (_, identifier) = syncedEntityTypeAndIdentifier(for: object) else { return nil }
        return Self.getSyncedEntity(objectIdentifier: identifier, realm: realm)
    }

    @BigSyncBackgroundActor
    func syncedEntityTypeAndIdentifier(for object: Object) -> (String, String)? {
        let entityType = object.objectSchema.className
        guard let objectClass = self.realmObjectClass(name: entityType) else {
            return nil
        }
        let primaryKey = (objectClass.primaryKey() ?? objectClass.sharedSchema()?.primaryKeyProperty?.name)!
        let identifier = object.objectSchema.className + "." + Self.getTargetObjectStringIdentifier(for: object, usingPrimaryKey: primaryKey)
        return (entityType, identifier)
    }

    @inline(__always)
    static func getTargetObjectStringIdentifier(for object: Object, usingPrimaryKey key: String) -> String {
        let objectId = object[key]
        let identifier: String
        if let value = objectId as? String {
            identifier = value
        } else if let value = objectId as? CustomStringConvertible {
            identifier = String(describing: value)
        } else {
            assertionFailure("Expected primary key \(key) on \(object.objectSchema.className) to be string-convertible")
            identifier = objectId as! String
        }
        return identifier
    }

    static func validateCloudKitRecordName(_ recordName: String) throws {
        guard !recordName.isEmpty else {
            throw BigSyncCloudKitRecordNameError.empty
        }
        guard recordName.first != "_" else {
            throw BigSyncCloudKitRecordNameError.reservedPrefix
        }
        guard recordName.unicodeScalars.allSatisfy(\.isASCII) else {
            throw BigSyncCloudKitRecordNameError.nonASCII(recordName)
        }
        guard recordName.count <= 255 else {
            throw BigSyncCloudKitRecordNameError.exceedsMaximumLength(
                actual: recordName.count
            )
        }
    }

    static func getSyncedEntity(objectIdentifier: String, realm: Realm) -> SyncedEntity? {
        return realm.object(ofType: SyncedEntity.self, forPrimaryKey: objectIdentifier)
    }

    @BigSyncBackgroundActor
    func getOrCreateSyncedEntityType(_ entityType: String) async throws -> SyncedEntityType? {
        guard let persistenceRealm = realmProvider?.persistenceRealm else { return nil }

        if let syncedEntityType = persistenceRealm.object(ofType: SyncedEntityType.self, forPrimaryKey: entityType) {
            return syncedEntityType
        }
        let syncedEntityType = SyncedEntityType(
            entityType: entityType
        )
        //        await persistenceRealm.asyncRefresh()
        try await persistenceRealm.asyncWritePreservingOwnership {
            persistenceRealm.add(syncedEntityType, update: .modified)
        }
        return syncedEntityType
    }

    @BigSyncBackgroundActor
    func getLastTrackedChangesAt(forEntityType entityType: String) async -> Date? {
        guard let persistenceRealm = realmProvider?.persistenceRealm else { return nil }

        let syncedEntityType = persistenceRealm.object(ofType: SyncedEntityType.self, forPrimaryKey: entityType)
        return syncedEntityType?.lastTrackedChangesAt
    }

    func shouldIgnore(key: String) -> Bool {
        return cloudKitSynchronizerMetadataKeys.contains(key)
    }

    @BigSyncBackgroundActor
    func applyChanges(
        in record: CKRecord,
        to object: Object,
        syncedEntityID: String,
        syncedEntityState: SyncedEntityState,
        entityType: String,
        isNewlyCreatedReceiver: Bool,
        acceptsServerSnapshot: Bool = false,
        onPreservedLocalValue: () -> Void = {}
    ) throws -> [PendingRelationshipRequest] {
        let objectProperties = object.objectSchema.properties
        var pendingRelationships = [PendingRelationshipRequest]()

        // For newly created receivers whose `skipSyncingProperties()` inspects
        // `url` (e.g. `Bookmark`), populate `url` from the incoming record
        // before querying `skipSyncingProperties()`.
        if isNewlyCreatedReceiver,
           objectProperties.contains(where: { $0.name == "url" && $0.type == .string }),
           let urlString = record["url"] as? String {
            object.setValue(urlString, forKey: "url")
        }

        let skippedKeys: Set<String>
        if let skippable = object as? SyncSkippablePropertiesModel {
            skippedKeys = skippable.skipSyncingProperties() ?? []
        } else {
            skippedKeys = []
        }

        func applyChanges() throws {
            //            logger.info("QSCloudKitSynchronizer >> Applying changes (no conflict): \(object.objectSchema.className) – local explicitly modified=\((object as? ChangeMetadataRecordable)?.explicitlyModifiedAt), remote explicitly modified=\(record["explicitlyModifiedAt"] as? Date)")
            //#if DEBUG
            //            logger.info("QSCloudKitSynchronizer >> Applying changes (no conflict), local object: \(object.debugDescription) – remote object: \(record.debugDescription)")
            //#endif
            try Self.applyTransportedFields(
                adapter: self,
                in: record,
                to: object,
                traversal: .incoming(skippedKeys: skippedKeys),
                syncedEntityIdentifier: syncedEntityID,
                pendingRelationships: &pendingRelationships
            )
        }

        if isNewlyCreatedReceiver
            || acceptsServerSnapshot
            || object is any BigSyncAuthoritativeServerSnapshotModel
            || mergePolicy == .server
            || syncedEntityState == .deletedRemotely
            || syncedEntityState == .recreatingRemotely {
            // A receiver created solely for this admitted inbound record has
            // no local revision to resolve. Constructor timestamps/defaults
            // must never become journaled local authority. Identity, semantic
            // validation and pending-generation fences ran before creation;
            // property processing still runs through the ordinary decoder.
            // A live record delivered after a remote deletion is a recreation
            // in CloudKit change-feed order. The prior tombstone is not a
            // competing local edit, so it must not win timestamp conflict
            // resolution against the recreated record.
            try applyChanges()
        } else if mergePolicy == .custom {
            let acceptRemoteChange: Bool
            if let delegate {
                var recordChanges = [String: Any]()
                for property in objectProperties
                    where !skippedKeys.contains(property.name) {
                    try Task.checkCancellation()
                    if property.type == .linkingObjects {
                        continue
                    }
                    if !shouldIgnore(key: property.name) {
                        if let asset = record[property.name] as? CKAsset {
                            try Task.checkCancellation()
                            // Keeping the local value bypasses download processing,
                            // so validate ownership before asking the merge delegate.
                            let scalarData = property.type == .data && !property.isArray
                                && !property.isSet && !property.isMap
                            guard scalarData || recordProcessingDelegate?.handlesAssetInCustomMerge(
                                propertyName: property.name, recordType: record.recordType
                            ) == true else {
                                throw RealmSwiftRemoteRecordDecodingError.malformedField(
                                    recordName: record.recordID.recordName,
                                    propertyName: property.name,
                                    expected: "a scalar matching the Realm property type"
                                )
                            }
                            // NSNull means an intentional clear. A missing asset
                            // must not authorize a delegate-authored local edit.
                            guard let url = asset.fileURL, let data = NSData(contentsOf: url) else {
                                throw RealmSwiftRemoteRecordDecodingError.malformedField(
                                    recordName: record.recordID.recordName,
                                    propertyName: property.name,
                                    expected: "a readable CloudKit asset"
                                )
                            }
                            recordChanges[property.name] = data
                        } else {
                            recordChanges[property.name] =
                                record[property.name] ?? NSNull()
                        }
                    }
                }
                acceptRemoteChange = delegate.realmSwiftAdapter(
                    self,
                    gotChanges: recordChanges,
                    object: object
                )
            } else {
                acceptRemoteChange = try { adapter, record, object in
                    guard adapter.hasRealmObjectClass(name: object.objectSchema.className) else {
                        logger.warning("QSCloudKitSynchronizer >> No object class found for '\(object.objectSchema.className)' in adapter")
                        return false
                    }
                    // The default merge policy only compares metadata. Avoid
                    // eagerly reading every CKAsset merely to build a delegate
                    // payload that no delegate will consume.
                    let remoteExplicitlyModifiedAt =
                        record["explicitlyModifiedAt"] as? Date
                        ?? .distantPast
                    let localExplicitlyModifiedAt = object["explicitlyModifiedAt"] as? Date ?? .distantPast
                    let result = adapter.nonContractRemoteTimestampWins(
                        record: record,
                        object: object,
                        acceptOnTie: true
                    )
                    try Task.checkCancellation()
                    logger.info("QSCloudKitSynchronizer >> Conflict resolution: \(object.objectSchema.className) \(object.primaryKeyValue ?? "") – local explicitly modified=\(localExplicitlyModifiedAt), remote explicitly modified=\(remoteExplicitlyModifiedAt) => accepted remote: \(result)")
                    //#if DEBUG
                    //                    try Task.checkCancellation()
                    //                    logger.info("QSCloudKitSynchronizer >> Conflict resolution object - local: \(object.description.prefix(5000))")
                    //                    try Task.checkCancellation()
                    //                    logger.info("QSCloudKitSynchronizer >> Conflict resolution object - remote: \(changes.description.prefix(5000))")
                    //#endif
                    return result
                }(self, record, object)
            }

            if acceptRemoteChange {
                if let remoteExplicitlyModifiedAt = record["explicitlyModifiedAt"] as? Date, let localExplicitlyModifiedAt = (object as? ChangeMetadataRecordable)?.explicitlyModifiedAt, remoteExplicitlyModifiedAt < localExplicitlyModifiedAt {
                    logger.warning("QSCloudKitSynchronizer >> WARNING: Applying changes with lower explicitlyModifiedAt: \(object.objectSchema.className) \(object.primaryKeyValue ?? "") – local explicitly modified=\((object as? ChangeMetadataRecordable)?.explicitlyModifiedAt), remote explicitly modified=\(record["explicitlyModifiedAt"] as? Date), syncedEntityState=\(syncedEntityState.rawValue)")
                }

                try applyChanges()
            } else {
                if let remoteExplicitlyModifiedAt = record["explicitlyModifiedAt"] as? Date, let localExplicitlyModifiedAt = (object as? ChangeMetadataRecordable)?.explicitlyModifiedAt, remoteExplicitlyModifiedAt < localExplicitlyModifiedAt {
                    logger.info("QSCloudKitSynchronizer >> Rejecting remote changes with lower explicitlyModifiedAt: \(object.objectSchema.className) \(object.primaryKeyValue ?? "") – local explicitly modified=\((object as? ChangeMetadataRecordable)?.explicitlyModifiedAt), remote explicitly modified=\(record["explicitlyModifiedAt"] as? Date), syncedEntityState=\(syncedEntityState.rawValue)")
                }
                // Choosing the local object is an authoritative conflict
                // decision. Persist that decision through the same target-
                // Realm journal boundary as an ordinary user edit so a later
                // upload cannot be lost after process death. This path is
                // reached only when the selection snapshot had no pending
                // mutation; journaled local values are fenced before entering
                // `applyChanges`.
                guard let changeMetadata = object as? ChangeMetadataRecordable
                else {
                    throw RealmSwiftAdapterError
                        .missingChangeMetadataConformance(
                            entityType: entityType
                        )
                }
                if delegate != nil {
                    // A custom delegate may have intentionally changed the
                    // local object while deciding to keep it. Preserve the
                    // historical authoring behavior for that model-owned merge.
                    try changeMetadata.refreshChangeMetadataThrowing(
                        explicitlyModified: true,
                        at: Date()
                    )
                } else {
                    // The built-in timestamp policy selected an unchanged,
                    // already-authored local value. Retransmit it under a new
                    // journal generation without inventing a new conflict clock.
                    try changeMetadata.journalCurrentValuePreservingChangeMetadata(
                        at: Date()
                    )
                    onPreservedLocalValue()
                }
            }
        }
        return pendingRelationships
    }

    @BigSyncBackgroundActor
    func nonContractRemoteTimestampWins(
        record: CKRecord,
        object: Object,
        acceptOnTie: Bool
    ) -> Bool {
        let remoteExplicitlyModifiedAt =
            record["explicitlyModifiedAt"] as? Date ?? .distantPast
        let localExplicitlyModifiedAt =
            object["explicitlyModifiedAt"] as? Date ?? .distantPast
        let explicitDelta =
            remoteExplicitlyModifiedAt.timeIntervalSince(localExplicitlyModifiedAt)
        if explicitDelta >= 0.001 {
            return true
        }
        if explicitDelta <= -0.001 {
            return false
        }
        let remoteModifiedAt =
            record["modifiedAt"] as? Date ?? .distantPast
        let localModifiedAt =
            object["modifiedAt"] as? Date ?? .distantPast
        let modifiedDelta =
            remoteModifiedAt.timeIntervalSince(localModifiedAt)
        if modifiedDelta >= 0.001 {
            return true
        }
        if modifiedDelta <= -0.001 {
            return false
        }
        return acceptOnTie
    }

    /// Incoming apply snapshots skip fields before conflict selection and
    /// checks cancellation before inspecting each unskipped field. Comparison
    /// decoding samples model-owned skips after transport exclusions, as it did
    /// before sharing this traversal (skips may depend on decoded values).
    enum TransportedFieldTraversal {
        case incoming(skippedKeys: Set<String>)
        case comparison
    }

    /// Shares transport exclusions and released omission rules only. Conflict
    /// admission, capability checks and accepted-baseline transactions remain
    /// with the callers; every present/nil-or-empty field uses the same codec.
    static func applyTransportedFields(
        adapter: RealmSwiftAdapter?,
        in record: CKRecord,
        to object: Object,
        traversal: TransportedFieldTraversal,
        syncedEntityIdentifier: String,
        pendingRelationships: inout [PendingRelationshipRequest]
    ) throws {
        let incomingRepresentation: BigSyncIncomingRepresentationPolicy?
        switch traversal {
        case .incoming:
            incomingRepresentation = (type(of: object) as?
                BigSyncRecordContractProviding.Type)?.bigSyncRecordContract
                .incomingRepresentation
        case .comparison:
            incomingRepresentation = nil
        }
        for property in object.objectSchema.properties {
            if case let .incoming(skippedKeys) = traversal {
                guard !skippedKeys.contains(property.name) else { continue }
                try Task.checkCancellation()
            }
            if cloudKitSynchronizerMetadataKeys.contains(property.name) {
                continue
            }
            if property.name == object.objectSchema.primaryKeyProperty?.name
                || property.type == .linkingObjects {
                continue
            }
            if case .comparison = traversal {
                let skipped = (object as? SyncSkippablePropertiesModel)?
                    .skipSyncingProperties() ?? []
                guard !skipped.contains(property.name) else { continue }
            }
            if record[property.name] == nil {
                let representation: BigSyncIncomingRepresentationPolicy?
                switch traversal {
                case .incoming:
                    representation = incomingRepresentation
                case .comparison:
                    representation = (type(of: object) as?
                        BigSyncRecordContractProviding.Type)?.bigSyncRecordContract
                        .incomingRepresentation
                }
                if let representation,
                   try representation.applyOmission(to: object, property: property) {
                    continue
                }
            }
            try applyChange(
                adapter: adapter,
                property: property,
                record: record,
                object: object,
                syncedEntityIdentifier: syncedEntityIdentifier,
                pendingRelationships: &pendingRelationships
            )
        }
    }

    func applyChange(
        property: Property,
        record: CKRecord,
        object: Object,
        syncedEntityIdentifier: String
    ) throws {
        var pendingRelationships = [PendingRelationshipRequest]()
        try applyChange(
            property: property,
            record: record,
            object: object,
            syncedEntityIdentifier: syncedEntityIdentifier,
            pendingRelationships: &pendingRelationships
        )
    }

    func applyChange(
        property: Property,
        record: CKRecord,
        object: Object,
        syncedEntityIdentifier: String,
        pendingRelationships: inout [PendingRelationshipRequest]
    ) throws {
        try Self.applyChange(adapter: self, property: property, record: record, object: object,
            syncedEntityIdentifier: syncedEntityIdentifier, pendingRelationships: &pendingRelationships)
    }

    static func applyChange(
        adapter: RealmSwiftAdapter?,
        property: Property, record: CKRecord, object: Object,
        syncedEntityIdentifier: String,
        pendingRelationships: inout [PendingRelationshipRequest]
    ) throws {
        let zoneID = adapter?.zoneID ?? record.recordID.zoneID
        let key = property.name
        if key == object.objectSchema.primaryKeyProperty?.name || property.type == .linkingObjects {
            return
        }

        if let recordProcessingDelegate = adapter?.recordProcessingDelegate,
           !recordProcessingDelegate.shouldProcessPropertyInDownload(propertyName: key, object: object, record: record) {
            return
        }

        let value = record[key]
        func malformed(_ expected: String) -> RealmSwiftRemoteRecordDecodingError {
            .malformedField(
                recordName: record.recordID.recordName,
                propertyName: key,
                expected: expected
            )
        }
        if property.type == .object {
            let request = try PendingRelationshipRequest.decode(
                property: property, value: value, record: record, zoneID: zoneID,
                syncedEntityID: syncedEntityIdentifier, adapter: adapter
            )
            pendingRelationships.append(request)
            return
        }
        func requireArray<Element>(
            _ type: Element.Type,
            expected: String
        ) throws -> [Element] {
            guard let result = value as? [Element] else {
                throw malformed(expected)
            }
            return result
        }
        let isCollection = property.isSet || property.isArray || property.isMap
        if isCollection, property.isOptional {
            throw malformed("a Realm collection with nonoptional elements")
        }
        if isCollection, value == nil {
            // Full zone-change fetches use desiredKeys == nil, so an absent
            // collection field is the CloudKit representation of an empty
            // collection. Realm collections cannot be assigned nil.
            switch property.type {
            case .int, .string, .bool, .float, .double, .data, .date, .UUID:
                if property.isMap {
                    object.setValue([String: Any](), forKey: key)
                } else {
                    object.setValue([Any](), forKey: key)
                }
            default:
                throw malformed("a supported Realm collection element type")
            }
            return
        }

        // List/Set support forked from IceCream: https://github.com/caiyue1993/IceCream/blob/master/IceCream/Classes/CKRecordRecoverable.swift
        var recordValue: Any?
        if property.isSet {
            switch property.type {
            case .int:
                let value = try requireArray(Int.self, expected: "an array of integers")
                recordValue = value
            case .string:
                let value = try requireArray(String.self, expected: "an array of strings")
                if object[property.name] is MutableSet<URL> {
                    for item in value {
                        try Task.checkCancellation()
                        guard URL(string: item) != nil else {
                            throw malformed("an array of URL strings")
                        }
                    }
                }
                // Let Realm deduplicate the validated array by stored identity.
                // Swift Set<String> would first collapse byte-distinct Unicode
                // spellings. The common assignment below checks cancellation.
                recordValue = value
            case .bool:
                guard let booleans = BigSyncCloudKitBooleanCodec.decodeArray(value) else {
                    throw malformed("an array of booleans")
                }
                recordValue = booleans
            case .float:
                guard let floats = BigSyncCloudKitNumericCodec.decodeFloatArray(value) else {
                    throw malformed("an array of finite floats")
                }
                var set = Set<Float>()
                try floats.forEach {
                    try Task.checkCancellation()
                    set.insert($0)
                }
                recordValue = set
            case .double:
                guard let doubles = BigSyncCloudKitNumericCodec.decodeDoubleArray(value) else {
                    throw malformed("an array of finite doubles")
                }
                var set = Set<Double>()
                try doubles.forEach {
                    try Task.checkCancellation()
                    set.insert($0)
                }
                recordValue = set
            case .data:
                let value = try requireArray(Data.self, expected: "an array of data values")
                var set = Set<Data>()
                try value.forEach {
                    try Task.checkCancellation()
                    set.insert($0)
                }
                recordValue = set
            case .date:
                let value = try requireArray(Date.self, expected: "an array of dates")
                var set = Set<Date>()
                try value.forEach {
                    try Task.checkCancellation()
                    set.insert($0)
                }
                recordValue = set
            case .UUID:
                let stringArray = try requireArray(
                    String.self,
                    expected: "an array of UUID strings"
                )
                var set = Set<UUID>()
                for string in stringArray {
                    try Task.checkCancellation()
                    guard let uuid = UUID(uuidString: string) else {
                        throw malformed("an array of UUID strings")
                    }
                    set.insert(uuid)
                }
                object.setValue(set, forKey: key)
                return
            default:
                throw malformed("a supported Realm set element type")
            }
            try Task.checkCancellation()
            if let recordValue {
                object.setValue(recordValue, forKey: property.name)
            }
        } else if property.isArray {
            switch property.type {
            case .int:
                let value = try requireArray(Int.self, expected: "an array of integers")
                recordValue = value
            case .string:
                let value = try requireArray(String.self, expected: "an array of strings")
                if object[property.name] is List<URL> {
                    let list = List<URL>()
                    for item in value {
                        try Task.checkCancellation()
                        guard let url = URL(string: item) else {
                            throw malformed("an array of URL strings")
                        }
                        list.append(url)
                    }
                    recordValue = list
                } else {
                    let list = List<String>()
                    for item in value {
                        try Task.checkCancellation()
                        list.append(item)
                    }
                    recordValue = list
                }
            case .bool:
                guard let booleans = BigSyncCloudKitBooleanCodec.decodeArray(value) else {
                    throw malformed("an array of booleans")
                }
                recordValue = booleans
            case .float:
                guard let floats = BigSyncCloudKitNumericCodec.decodeFloatArray(value) else {
                    throw malformed("an array of finite floats")
                }
                let list = List<Float>()
                for item in floats {
                    try Task.checkCancellation()
                    list.append(item)
                }
                recordValue = list
            case .double:
                guard let doubles = BigSyncCloudKitNumericCodec.decodeDoubleArray(value) else {
                    throw malformed("an array of finite doubles")
                }
                let list = List<Double>()
                for item in doubles {
                    try Task.checkCancellation()
                    list.append(item)
                }
                recordValue = list
            case .data:
                let value = try requireArray(Data.self, expected: "an array of data values")
                let list = List<Data>()
                for item in value {
                    try Task.checkCancellation()
                    list.append(item)
                }
                recordValue = list
            case .date:
                let value = try requireArray(Date.self, expected: "an array of dates")
                let list = List<Date>()
                for item in value {
                    try Task.checkCancellation()
                    list.append(item)
                }
                recordValue = list
            case .UUID:
                let value = try requireArray(
                    String.self,
                    expected: "an array of UUID strings"
                )
                let list = List<UUID>()
                let newValues = try value.map {
                    try Task.checkCancellation()
                    guard let uuid = UUID(uuidString: $0) else {
                        throw malformed("an array of UUID strings")
                    }
                    return uuid
                }
                for item in newValues {
                    try Task.checkCancellation()
                    list.append(item)
                }
                recordValue = list
            default:
                throw malformed("a supported Realm list element type")
            }
            try Task.checkCancellation()
            if let recordValue {
                object.setValue(recordValue, forKey: property.name)
            }
        } else if property.isMap {
            guard var result = decodedCloudKitMap(value) else {
                throw malformed("an encoded string-keyed map")
            }
            if property.type == .UUID {
                var converted = [String: UUID]()
                for entry in result {
                    try Task.checkCancellation()
                    guard let string = entry.value as? String,
                          let uuid = UUID(uuidString: string) else {
                        throw malformed("a map of UUID strings")
                    }
                    converted[entry.key] = uuid
                }
                result = converted
            } else {
                let valuesAreValid: Bool
                switch property.type {
                case .int:
                    valuesAreValid = result.values.allSatisfy { $0 is Int }
                case .string:
                    if object[property.name] is Map<String, URL> {
                        var validated = [String: String]()
                        for entry in result {
                            try Task.checkCancellation()
                            guard let string = entry.value as? String,
                                  URL(string: string) != nil else {
                                throw malformed("a map of URL strings")
                            }
                            validated[entry.key] = string
                        }
                        result = validated
                        valuesAreValid = true
                    } else {
                        valuesAreValid = result.values.allSatisfy { $0 is String }
                    }
                case .bool:
                    guard let flags = BigSyncCloudKitBooleanCodec.decodeMap(result) else {
                        throw malformed("a map of booleans")
                    }
                    result = flags
                    valuesAreValid = true
                case .float:
                    guard let floats = BigSyncCloudKitNumericCodec.decodeFloatMap(result) else {
                        throw malformed("a map of finite floats")
                    }
                    result = floats
                    valuesAreValid = true
                case .double:
                    guard let doubles = BigSyncCloudKitNumericCodec.decodeDoubleMap(result) else {
                        throw malformed("a map of finite doubles")
                    }
                    result = doubles
                    valuesAreValid = true
                case .data:
                    valuesAreValid = result.values.allSatisfy { $0 is Data }
                case .date:
                    valuesAreValid = result.values.allSatisfy { $0 is Date }
                default:
                    valuesAreValid = false
                }
                guard valuesAreValid else {
                    throw malformed("a map matching the Realm property type")
                }
            }
            try Task.checkCancellation()
            object.setValue(result, forKey: property.name)
        } else if property.type == .UUID {
            if let uuidString = value as? String,
               let uuid = UUID(uuidString: uuidString) {
                try Task.checkCancellation()
                object.setValue(uuid, forKey: key)
            } else if value != nil {
                throw malformed("a UUID string")
            } else if property.isOptional {
                // The change feed supplies full records (desiredKeys: nil).
                // Absence clears an optional scalar just as it does in the
                // generic decoder. Missing nonoptional fields deliberately
                // retain their compatibility default for older records.
                try Task.checkCancellation()
                object.setValue(nil, forKey: key)
            }
        } else if let asset = value as? CKAsset {
            // Assets encode only scalar Data. Reject an incompatible field
            // before reading bytes or asking Realm's KVC setter to accept
            // NSData for a string/number/date, which raises an Objective-C
            // exception instead of rolling back through the decoding error.
            guard property.type == .data else {
                throw malformed("a scalar matching the Realm property type")
            }
            if let fileURL = asset.fileURL,
               let data = NSData(contentsOf: fileURL) {
                try Task.checkCancellation()
                object.setValue(data, forKey: key)
            } else {
                throw malformed("a readable CloudKit asset")
            }
        } else if property.type == .int,
                  usesStringEncodedIntegerTransport(
                    propertyName: property.name,
                    object: object
                  ) {
            guard let value else {
                if property.isOptional {
                    object.setValue(nil, forKey: key)
                }
                return
            }
            guard let integer = BigSyncStringEncodedIntegerCodec.decode(
                value
            ) else {
                throw malformed("a canonical decimal integer string")
            }
            try Task.checkCancellation()
            object.setValue(NSNumber(value: integer), forKey: key)
        } else if value != nil || property.isOptional == true {
            // If property is not a relationship or value is nil and property is optional.
            // If value is nil and property is non-optional, it is ignored. This is something that could happen
            // when extending an object model with a new non-optional property, when an old record is applied to the object.
            //            let ref = ThreadSafeReference(to: object)
            //            debugPrint("!! applyChange", type(of: object), key, value.debugDescription.prefix(100))
            if let value {
                let isExpectedScalar: Bool
                switch property.type {
                case .int:
                    isExpectedScalar = value is Int
                case .string:
                    isExpectedScalar = value is String
                case .bool:
                    guard let flag = BigSyncCloudKitBooleanCodec.decode(value) else {
                        throw malformed("a boolean or integral zero or one")
                    }
                    try Task.checkCancellation()
                    object.setValue(flag, forKey: key)
                    return
                case .float:
                    guard let decoded = BigSyncCloudKitNumericCodec.decodeFloat(value) else {
                        throw malformed("a finite float")
                    }
                    try Task.checkCancellation()
                    object.setValue(decoded, forKey: key)
                    return
                case .double:
                    guard let decoded = BigSyncCloudKitNumericCodec.decodeDouble(value) else {
                        throw malformed("a finite double")
                    }
                    try Task.checkCancellation()
                    object.setValue(decoded, forKey: key)
                    return
                case .data:
                    isExpectedScalar = value is Data
                case .date:
                    isExpectedScalar = value is Date
                default:
                    isExpectedScalar = false
                }
                guard isExpectedScalar else {
                    throw malformed("a scalar matching the Realm property type")
                }
            }
            try Task.checkCancellation()
            object.setValue(value, forKey: key)
        }
    }

    @BigSyncBackgroundActor
    func persistPendingRelationships(
        _ requests: [PendingRelationshipRequest]
    ) async throws {
        guard !requests.isEmpty else { return }
        let validateOwner = preparationOwnerValidator()
        try validateOwner()
        guard let persistenceRealm = realmProvider?.persistenceRealm else {
            throw RealmSwiftAdapterError.setupUnavailable
        }
        for chunk in requests.chunks(ofCount: 5000) {
            try validateOwner()
            try await persistenceRealm.asyncWritePreservingOwnership {
                try validateOwner()
                try persistPendingRelationships(chunk, in: persistenceRealm)
                try validateOwner()
            }
            try validateOwner()
        }
    }

    @BigSyncBackgroundActor
    func persistPendingRelationships(
        _ requests: some Sequence<PendingRelationshipRequest>,
        in persistenceRealm: Realm
    ) throws {
        for request in requests {
            try Task.checkCancellation()
            guard !cancelSync else { throw CancellationError() }
            guard let parent = persistenceRealm.object(
                ofType: SyncedEntity.self, forPrimaryKey: request.syncedEntityID
            ) else { continue }
            persistenceRealm.delete(PendingRelationship.rows(for: request.name, on: parent, in: persistenceRealm))

            // A single nil target represents the explicit clear of a field.
            let targets = request.targetIdentifiers
            for position in 0..<max(1, targets.count) {
                let row = PendingRelationship()
                row.relationshipName = request.name
                row.forSyncedEntity = parent
                row.targetIdentifier = targets.isEmpty ? nil : targets[position]
                row.position = position
                row.sourceRecordChangeTag = request.sourceRecordChangeTag
                row.expectedModifiedAt = request.expectedModifiedAt
                row.expectedExplicitlyModifiedAt = request.expectedExplicitlyModifiedAt
                persistenceRealm.add(row)
            }
        }
    }

    @BigSyncBackgroundActor
    func applyPendingRelationships(realmProvider: RealmProvider) async throws -> Bool {
        let validatePreparationOwner = preparationOwnerValidator()
        try validatePreparationOwner()
        guard self.realmProvider === realmProvider else { throw CancellationError() }
        guard let persistenceRealm = realmProvider.persistenceRealm else { return false }

        // Realm string primary keys are byte-exact. Swift String equality
        // would group distinct parents or retire a replacement child intent.
        struct RelationshipGroupKey: Hashable, Sendable {
            let syncedEntityID: String
            let relationshipName: String

            static func == (lhs: Self, rhs: Self) -> Bool {
                lhs.relationshipName == rhs.relationshipName
                    && BigSyncStringIdentity.equal(lhs.syncedEntityID, rhs.syncedEntityID)
            }

            func hash(into hasher: inout Hasher) {
                hasher.combine(relationshipName)
                hasher.combine(Data(syncedEntityID.utf8))
            }
        }

        struct RelationshipElement: Equatable, Sendable {
            let position: Int
            let targetIdentifier: String?
            let sourceRecordChangeTag: String?
            let expectedModifiedAt: Date?
            let expectedExplicitlyModifiedAt: Date?

            init(_ row: PendingRelationship) {
                position = row.position
                targetIdentifier = row.targetIdentifier
                sourceRecordChangeTag = row.sourceRecordChangeTag
                expectedModifiedAt = row.expectedModifiedAt
                expectedExplicitlyModifiedAt = row.expectedExplicitlyModifiedAt
            }

            static func matches(_ a: String?, _ b: String?) -> Bool {
                switch (a, b) {
                case let (.some(a), .some(b)): return BigSyncStringIdentity.equal(a, b)
                case (.none, .none): return true
                default: return false
                }
            }

            static func == (lhs: Self, rhs: Self) -> Bool {
                return lhs.position == rhs.position
                    && matches(lhs.targetIdentifier, rhs.targetIdentifier)
                    && matches(lhs.sourceRecordChangeTag, rhs.sourceRecordChangeTag)
                    && lhs.expectedModifiedAt == rhs.expectedModifiedAt
                    && lhs.expectedExplicitlyModifiedAt == rhs.expectedExplicitlyModifiedAt
            }
        }

        struct RelationshipGroup: Sendable {
            let key: RelationshipGroupKey
            let entityType: String
            var elements = [RelationshipElement]()

            // Never infer a partial list, an arbitrary to-one target or a
            // clear from incompatible rows left by an earlier schema.
            func supports(_ property: Property) -> Bool {
                guard property.type == .object, !property.isMap,
                      let first = elements.first, first.position == 0 else { return false }
                let many = property.isArray || property.isSet
                if first.targetIdentifier == nil {
                    return elements.count == 1 && (many || property.isOptional)
                }
                guard many || elements.count == 1 else { return false }
                // Tracking schema 8 had neither positions nor version metadata.
                // Stable sorting keeps the old table order for those migrated rows.
                let legacy = first.sourceRecordChangeTag == nil && first.expectedModifiedAt == nil
                    && first.expectedExplicitlyModifiedAt == nil && elements.allSatisfy { $0.position == 0 }
                return elements.enumerated().allSatisfy { index, element in
                    (legacy || element.position == index) && element.targetIdentifier?.isEmpty == false
                        && RelationshipElement.matches(element.sourceRecordChangeTag, first.sourceRecordChangeTag)
                        && element.expectedModifiedAt == first.expectedModifiedAt
                        && element.expectedExplicitlyModifiedAt == first.expectedExplicitlyModifiedAt
                }
            }

            var expectedModifiedAt: Date? {
                elements.first?.expectedModifiedAt
            }

            var expectedExplicitlyModifiedAt: Date? {
                elements.first?.expectedExplicitlyModifiedAt
            }

            var expectedRecordChangeTag: String? {
                elements.first?.sourceRecordChangeTag
            }
        }

        func currentRelationships(
            for group: RelationshipGroup,
            in trackingRealm: Realm
        ) -> [PendingRelationship]? {
            guard let parent = trackingRealm.object(ofType: SyncedEntity.self,
                                                    forPrimaryKey: group.key.syncedEntityID),
                  parent.entityType == group.entityType else { return nil }
            let current = PendingRelationship.rows(for: group.key.relationshipName, on: parent, in: trackingRealm)
                .sorted { $0.position < $1.position }
            return current.elementsEqual(group.elements, by: { RelationshipElement($0) == $1 }) ? current : nil
        }

        // Only committed deferred intents may reach a target transaction.
        // A different owner can leave the shared tracking handle in a write
        // while this actor resumes; its provisional rows are not import work.
        // Keep this snapshot lexical so no frozen Realm survives a suspension.
        let groups: [RelationshipGroupKey: RelationshipGroup] = try {
            let snapshot = committedRealmReadSnapshot(in: persistenceRealm)
            var groups = [RelationshipGroupKey: RelationshipGroup]()
            for row in snapshot.objects(PendingRelationship.self) {
                try Task.checkCancellation()
                guard let parent = row.forSyncedEntity, !parent.identifier.isEmpty,
                      let name = row.relationshipName, !name.isEmpty else { continue }
                let key = RelationshipGroupKey(syncedEntityID: parent.identifier, relationshipName: name)
                groups[key, default: RelationshipGroup(key: key, entityType: parent.entityType)]
                    .elements.append(RelationshipElement(row))
            }
            for key in groups.keys where (groups[key]?.elements.count ?? 0) > 1 {
                groups[key]?.elements.sort { $0.position < $1.position }
            }
            return groups
        }()

        func datesMatch(_ lhs: Date?, _ rhs: Date?) -> Bool {
            switch (lhs, rhs) {
            case (.none, .none):
                return true
            case let (.some(lhs), .some(rhs)):
                // Realm and CloudKit can round date storage at different
                // sub-millisecond precision.
                return abs(lhs.timeIntervalSince(rhs)) < 0.001
            default:
                return false
            }
        }

        try validatePreparationOwner()
        var didApplyRelationship = false
        for group in groups.values {
            try Task.checkCancellation()
            try validatePreparationOwner()
            guard let originObjectClass = self.realmObjectClass(
                name: group.entityType
            ) else {
                continue
            }
            guard let objectIdentifier = getObjectIdentifier(
                recordName: group.key.syncedEntityID,
                entityType: group.entityType
            ) else {
                throw RealmSwiftAdapterError.malformedRecordIdentifier(
                    recordName: group.key.syncedEntityID,
                    entityType: group.entityType
                )
            }
            guard let targetRealm = realmProvider.targetReaderRealmPerSchemaName[
                originObjectClass.className()
            ] else { continue }
            await refreshTargetRealmPreservingEvidenceCache(targetRealm)
            try Task.checkCancellation()
            try validatePreparationOwner()

            enum RelationshipApplicationOutcome {
                case applied
                case unchanged
                case stale
                case superseded
                case missingObject
                case unsupportedRelationship
            }
            var applicationOutcome = RelationshipApplicationOutcome.applied
#if DEBUG
            try await _testBeforePendingRelationshipTargetWrite?()
#endif
            try await writeTargetRealmPreservingEvidenceCache(targetRealm) {
                try validatePreparationOwner()
                try Task.checkCancellation()
                try validatePreparationOwner()
                // The target transaction owns its current local fields, but
                // owns no tracking write. Re-sample the committed tracking
                // intent and parent together after target admission: an
                // uncommitted deletion/generation must not retire a durable
                // relationship when its owner later rolls back.
                let trackingSnapshot = committedRealmReadSnapshot(in: persistenceRealm)
                try Task.checkCancellation()
                try validatePreparationOwner()
                guard currentRelationships(for: group, in: trackingSnapshot) != nil else {
                    applicationOutcome = .superseded
                    return
                }
                guard let syncedEntity = trackingSnapshot.object(
                    ofType: SyncedEntity.self,
                    forPrimaryKey: group.key.syncedEntityID
                ), syncedEntity.entityType == group.entityType,
                   syncedEntity.entityState != .deletedLocally,
                   syncedEntity.entityState != .deletedRemotely else {
                    applicationOutcome = .stale
                    return
                }
                guard let originObject = targetRealm.object(
                    ofType: originObjectClass,
                    forPrimaryKey: objectIdentifier
                ), let property = originObject.objectSchema.properties.first(
                    where: { $0.name == group.key.relationshipName }
                ), let className = property.objectClassName,
                      let targetObjectClass = realmObjectClass(
                        name: className
                      ) else {
                    applicationOutcome = .missingObject
                    return
                }
                // A mixed-version group has no authoritative first tag. Retain
                // the entire field until a coherent download replaces it.
                guard group.supports(property),
                      let keyType = targetObjectClass.sharedSchema()?.primaryKeyProperty?.type else {
                    applicationOutcome = .unsupportedRelationship
                    return
                }
                let hasPendingMutation = BigSyncRealmConfiguration.facts(for: targetRealm).hasJournal
                    && targetRealm.object(
                        ofType: BigSyncPendingMutation.self,
                        forPrimaryKey: group.key.syncedEntityID
                    ) != nil
                let localMetadataChanged = !datesMatch(
                    originObject["modifiedAt"] as? Date,
                    group.expectedModifiedAt
                ) || !datesMatch(
                    originObject["explicitlyModifiedAt"] as? Date,
                    group.expectedExplicitlyModifiedAt
                )
                let remoteVersionChanged = group.expectedRecordChangeTag != nil
                    && !RelationshipElement.matches(getRecord(for: syncedEntity)?.recordChangeTag,
                                                    group.expectedRecordChangeTag)
                guard !hasPendingMutation,
                      syncedEntity.pendingGeneration == nil,
                      !remoteVersionChanged,
                      !(group.expectedRecordChangeTag != nil
                        && localMetadataChanged) else {
                    applicationOutcome = .stale
                    return
                }
                var targetObjects = [Object]()
                targetObjects.reserveCapacity(group.elements.count)
                var setMembers = Set<Data>()
                for element in group.elements {
                    try Task.checkCancellation()
                    guard let targetIdentifier = element.targetIdentifier else { continue }
                    if property.isSet, !setMembers.insert(Data(targetIdentifier.utf8)).inserted { continue }
                    guard let parsedIdentifier = Self.primaryKeyValue(targetIdentifier, type: keyType),
                          let targetObject = targetRealm.object(
                        ofType: targetObjectClass,
                        forPrimaryKey: parsedIdentifier
                    ) else {
                        applicationOutcome = .missingObject
                        return
                    }
                    targetObjects.append(targetObject)
                }
                if property.isArray {
                    guard let collection = originObject[
                        group.key.relationshipName
                    ]
                        as? RLMSwiftCollectionBase,
                          let array = collection._rlmCollection
                        as? RLMArray<AnyObject> else {
                        applicationOutcome = .unsupportedRelationship
                        return
                    }
                    // Tracking cleanup may have been interrupted after the
                    // previous target write committed. Consume the same intent
                    // without rewriting the links or reporting a second change.
                    if array.count == targetObjects.count,
                       targetObjects.enumerated().allSatisfy({ index, target in
                           (collection._rlmCollection[UInt(index)] as? Object)?.isSameObject(as: target) == true
                       }) {
                        applicationOutcome = .unchanged
                        return
                    }
                    array.removeAllObjects()
                    for targetObject in targetObjects {
                        array.add(targetObject)
                    }
                } else if property.isSet {
                    guard let collection = originObject[
                        group.key.relationshipName
                    ]
                        as? RLMSwiftCollectionBase,
                          let set = collection._rlmCollection
                        as? RLMSet<AnyObject> else {
                        applicationOutcome = .unsupportedRelationship
                        return
                    }
                    if set.count == targetObjects.count,
                       targetObjects.allSatisfy({ set.contains($0) }) {
                        applicationOutcome = .unchanged
                        return
                    }
                    set.removeAllObjects()
                    for targetObject in targetObjects {
                        set.add(targetObject)
                    }
                } else {
                    let current = originObject[group.key.relationshipName] as? Object
                    if let next = targetObjects.first {
                        if current?.isSameObject(as: next) == true {
                            applicationOutcome = .unchanged
                            return
                        }
                    } else if current == nil {
                        applicationOutcome = .unchanged
                        return
                    }
                    originObject.setValue(targetObjects.first, forKey: group.key.relationshipName)
                }
                BigSyncInboundReplacementFence.willReplace(group.key.syncedEntityID, in: targetRealm)
                // Realm KVO can synchronously reenter the adapter during
                // assignment. Reject a retired owner before this write commits.
                try validatePreparationOwner()
            }

#if DEBUG
            try await _testAfterPendingRelationshipTargetWrite?()
#endif
            try validatePreparationOwner()
            if case .unsupportedRelationship = applicationOutcome {
                logger.error(
                    "QSCloudKitSynchronizer >> Retaining deferred relationship \(group.key.relationshipName) for \(group.key.syncedEntityID) because its saved targets or Realm property are incompatible"
                )
                continue
            }
            if case .missingObject = applicationOutcome {
                continue
            }
            if case .superseded = applicationOutcome {
                continue
            }
            if case .applied = applicationOutcome {
                didApplyRelationship = true
            }
#if DEBUG
            try await _testBeforePendingRelationshipTrackingWrite?()
#endif
            try await persistenceRealm.asyncWritePreservingOwnership {
                try validatePreparationOwner()
                try Task.checkCancellation()
                try validatePreparationOwner()
                guard let relationships = currentRelationships(for: group, in: persistenceRealm)
                else { return }
                persistenceRealm.delete(relationships)
                // Deletion emits synchronous invalidation KVO as well.
                try validatePreparationOwner()
            }
            if case .stale = applicationOutcome {
                logger.info(
                    "QSCloudKitSynchronizer >> Discarding deferred relationship \(group.key.relationshipName) for \(group.key.syncedEntityID) after a concurrent local mutation"
                )
            }

            await Task.yield()
            try validatePreparationOwner()
        }
        return didApplyRelationship
    }

    @BigSyncBackgroundActor
    func save(record: CKRecord, for syncedEntity: SyncedEntity) throws {
        try syncedEntity.encodedRecord = encodedRecord(record, onlySystemFields: true)
    }

    @BigSyncBackgroundActor
    func encodedRecord(_ record: CKRecord, onlySystemFields: Bool) throws -> Data {
        let data = NSMutableData()
        let archiver = NSKeyedArchiver(forWritingWith: data)
        try Task.checkCancellation()
        if onlySystemFields {
            record.encodeSystemFields(with: archiver)
        } else {
            record.encode(with: archiver)
        }
        try Task.checkCancellation()
        archiver.finishEncoding()
        try Task.checkCancellation()

        guard let compressed = try ZSTDCompressor.shared.compress(data: data as Data) else {
            throw RealmSwiftAdapterError.systemFieldEncodingFailed(
                recordName: record.recordID.recordName
            )
        }

        return compressed
    }

    @BigSyncBackgroundActor
    func getRecord(for syncedEntity: SyncedEntity) -> CKRecord? {
        guard let recordData = syncedEntity.encodedRecord,
              let decompressed = ZSTDCompressor.shared.decompress(data: recordData),
              let unarchiver = try? NSKeyedUnarchiver(forReadingFrom: decompressed) else {
            return nil
        }
        unarchiver.requiresSecureCoding = true
        defer { unarchiver.finishDecoding() }
        return CKRecord(coder: unarchiver)
    }

    @BigSyncBackgroundActor
    func hasValidServerRecordProof(_ entity: SyncedEntity) -> Bool {
        guard let record = getRecord(for: entity),
              record.recordID.recordName == entity.identifier,
              record.recordID.zoneID == zoneID,
              record.recordChangeTag != nil else {
            return false
        }
        return true
    }

    /// A tracking row that was previously reconciled with CloudKit remains
    /// server-backed evidence even if its optional cached system fields can no
    /// longer be decoded. Never apply this to local-only `.new` work or a
    /// pending local tombstone: their mutation generation is authoritative.
    @BigSyncBackgroundActor
    func hadPriorServerMembership(_ entity: SyncedEntity) -> Bool {
        switch entity.entityState {
        case .synced, .changed, .deletedRemotely, .recreatingRemotely,
             .awaitingServerEvidence:
            return true
        case .new, .deletedLocally:
            return false
        }
    }

    func nextStateToSync(after state: SyncedEntityState) -> SyncedEntityState {
        return SyncedEntityState(rawValue: state.rawValue + 1)!
    }

}
