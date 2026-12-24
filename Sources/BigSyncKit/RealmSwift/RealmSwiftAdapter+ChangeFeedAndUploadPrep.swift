//
//  RealmSwiftAdapter+ChangeFeedAndUploadPrep.swift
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
    // MARK: - Change-feed tracking rebuild

    @BigSyncBackgroundActor
    public func hasChangeFeedEstablishedServerEvidence() async throws -> Bool {
        // Migration ownership must be established before normal setup can scan
        // target objects. Open only the tracking Realm here; `ensureSetup()` can
        // perform broad initial discovery and is intentionally forbidden at
        // this pre-reset boundary.
        let persistenceRealm = try await RealmWriteExecutionProtection.openRealm(
            configuration: persistenceRealmConfiguration,
            actor: BigSyncBackgroundActor.shared
        )
        try Task.checkCancellation()
        let snapshot = committedRealmReadSnapshot(in: persistenceRealm)
        return snapshot.objects(SyncedEntity.self).contains {
            hasValidServerRecordProof($0) || hadPriorServerMembership($0)
        }
    }

    /// The synchronizer calls these hooks inside its account- and attempt-
    /// fenced migration. Keeping the marker and provenance in the tracking
    /// Realm makes a killed process resume safely: target data and its durable
    /// mutation journal are never reset.
    @BigSyncBackgroundActor
    public func prepareChangeFeedReset(
        accountScopeIdentifier: String,
        epoch: Int,
        mode: ChangeFeedResetMode
    ) async throws {
        let persistenceRealm = try await RealmWriteExecutionProtection.openRealm(
            configuration: persistenceRealmConfiguration,
            actor: BigSyncBackgroundActor.shared
        )
        try Task.checkCancellation()
        guard !cancelSync,
              activeAccountScopeIdentifier == accountScopeIdentifier,
              !activeContainerIdentifier.isEmpty else {
            throw CancellationError()
        }
        let expectedCancellationGeneration = cancellationGeneration
        let namespace = InboundPageNamespace(
            accountScopeIdentifier: accountScopeIdentifier,
            containerIdentifier: activeContainerIdentifier,
            databaseScopeRawValue: activeDatabaseScopeRawValue,
            zoneOwnerName: recordZoneID.ownerName,
            zoneName: recordZoneID.zoneName,
            replicaActivationIdentifier:
                activeReplicaBindingGenerationIdentifier
                    ?? Self.unboundReplicaActivationIdentifier,
            changeFeedEpoch: epoch
        )
        // A suspended owner may share the cached handle. Its provisional
        // marker cannot prove that the reset already crossed its durable boundary.
        let preparationIsDurable: Bool = {
            let snapshot = committedRealmReadSnapshot(in: persistenceRealm)
            guard let state = snapshot.object(
                ofType: RebuildProvenanceState.self,
                forPrimaryKey: RebuildProvenanceState.primaryKeyValue
            ), state.accountScopeIdentifier == accountScopeIdentifier,
               state.epoch == epoch,
               changeFeedResetMode(for: state) == mode else { return false }
            return isCompletedChangeFeedReset(state)
                || (state.isActive && state.phase != "requested")
        }()
#if DEBUG
        try _testAfterChangeFeedResetPreparationSnapshot?()
#endif
        try requireCurrentTransport(
            namespace, cancellationGeneration: expectedCancellationGeneration
        )
        if preparationIsDurable {
            // The capture-and-clear transaction already completed for this
            // exact migration. This also leaves an adapter which finished
            // before a peer adapter crashed in `finishing` alone: repeating
            // reset after its provenance was discarded would turn established
            // target objects into fresh local uploads.
            return
        }
        let resetRequired = try await persistenceRealm.asyncWritePreservingOwnership {
            try requireCurrentTransport(
                namespace,
                cancellationGeneration: expectedCancellationGeneration
            )
            let state = persistenceRealm.object(
                ofType: RebuildProvenanceState.self,
                forPrimaryKey: RebuildProvenanceState.primaryKeyValue
            ) ?? RebuildProvenanceState()
            // A peer can commit this exact migration while our write waits.
            // Its durable preparation/completion must not be regressed or reset.
            if state.accountScopeIdentifier == accountScopeIdentifier,
               state.epoch == epoch,
               changeFeedResetMode(for: state) == mode,
               isCompletedChangeFeedReset(state)
                || (state.isActive && state.phase != "requested") {
                return false
            }
            if state.accountScopeIdentifier != accountScopeIdentifier
                || state.epoch != epoch {
                // A stale interrupted migration belongs to a different
                // account/epoch and must not suppress this run's discovery.
                persistenceRealm.delete(
                    persistenceRealm.objects(RebuildProvenance.self)
                )
            }
            // A different account is never allowed to consume another
            // account's provenance. The following reset will overwrite it
            // from the currently configured tracking rows.
            state.accountScopeIdentifier = accountScopeIdentifier
            state.epoch = epoch
            state.mode = mode.rawValue
            state.isActive = true
            state.serverBootstrapStarted = false
            state.phase = "requested"
            persistenceRealm.add(state, update: .modified)
            return true
        }
        try requireCurrentTransport(
            namespace, cancellationGeneration: expectedCancellationGeneration
        )
        guard resetRequired else { return }
        if mode == .backupRestore {
            // These rows are BigSync's historical outbox, not user model data.
            // A backup can contain a generation that the original installation
            // acknowledged later, so replaying it can overwrite newer CloudKit
            // truth or resurrect a remotely deleted record. Target objects are
            // deliberately retained and become uploadable again only after a
            // genuine post-restore user mutation creates a fresh generation.
            try await retireRestoredMutationJournal(
                namespace: namespace,
                cancellationGeneration: expectedCancellationGeneration
            )
        }
        try requireCurrentTransport(
            namespace,
            cancellationGeneration: expectedCancellationGeneration
        )
        try await resetSyncCaches(requiredTransport: namespace, requiredResetMode: mode)
    }

    @BigSyncBackgroundActor
    private func retireRestoredMutationJournal(
        namespace: InboundPageNamespace,
        cancellationGeneration expectedCancellationGeneration: UInt64
    ) async throws {
        var openedRealmIdentities = Set<String>()
        for configuration in targetRealmConfigurations {
            try requireCurrentTransport(
                namespace,
                cancellationGeneration: expectedCancellationGeneration
            )
            let identity = configuration.inMemoryIdentifier
                ?? configuration.fileURL?.standardizedFileURL.path
                ?? "default"
            guard openedRealmIdentities.insert(identity).inserted else {
                continue
            }
            let targetRealm = try await RealmWriteExecutionProtection.openRealm(
                configuration: configuration,
                actor: BigSyncBackgroundActor.shared
            )
            try requireCurrentTransport(
                namespace,
                cancellationGeneration: expectedCancellationGeneration
            )
            // A provisional current edit must not hide committed backup debt
            // that returns if its owner rolls back. Carry detached identities only.
            let restoredMutations: [(recordName: String, generation: String)] = try {
                let snapshot = committedRealmReadSnapshot(in: targetRealm)
                return try snapshot.objects(BigSyncPendingMutation.self).compactMap { mutation in
                    guard try !BigSyncMutationTrackingRegistry
                        .mutationWasCreatedInCurrentTransportIdentity(
                            mutation, realm: snapshot
                        ) else { return nil }
                    return (mutation.recordName, mutation.generation)
                }
            }()
#if DEBUG
            try _testAfterRestoredMutationJournalSnapshot?()
#endif
            try requireCurrentTransport(
                namespace, cancellationGeneration: expectedCancellationGeneration
            )
            guard !restoredMutations.isEmpty else { continue }
            try await writeTargetRealmPreservingEvidenceCache(targetRealm) {
                try requireCurrentTransport(
                    namespace,
                    cancellationGeneration: expectedCancellationGeneration
                )
                let tracksProofs = targetRealm.schema[BigSyncRecordConflict.className()] != nil
                for restoredMutation in restoredMutations {
                    guard let liveMutation = targetRealm.object(
                        ofType: BigSyncPendingMutation.self,
                        forPrimaryKey: restoredMutation.recordName
                    ), liveMutation.generation == restoredMutation.generation,
                       try !BigSyncMutationTrackingRegistry
                        .mutationWasCreatedInCurrentTransportIdentity(
                            liveMutation,
                            realm: targetRealm
                        ) else {
                        continue
                    }
                    if tracksProofs {
                        BigSyncRecordEvidenceStore.discardPendingDeletion(for: liveMutation, in: targetRealm)
                    }
                    targetRealm.delete(liveMutation)
                }
            }
        }
    }

    @BigSyncBackgroundActor
    public func beginChangeFeedServerBootstrap(
        accountScopeIdentifier: String,
        epoch: Int,
        mode: ChangeFeedResetMode
    ) async throws {
        try await ensureSetup()
        guard let persistenceRealm = realmProvider?.persistenceRealm else {
            throw RealmSwiftAdapterError.setupUnavailable
        }
        try Task.checkCancellation()
        guard !cancelSync,
              activeAccountScopeIdentifier == accountScopeIdentifier,
              !activeContainerIdentifier.isEmpty else {
            throw CancellationError()
        }
        let expectedCancellationGeneration = cancellationGeneration
        let namespace = InboundPageNamespace(
            accountScopeIdentifier: accountScopeIdentifier,
            containerIdentifier: activeContainerIdentifier,
            databaseScopeRawValue: activeDatabaseScopeRawValue,
            zoneOwnerName: recordZoneID.ownerName,
            zoneName: recordZoneID.zoneName,
            replicaActivationIdentifier:
                activeReplicaBindingGenerationIdentifier
                    ?? Self.unboundReplicaActivationIdentifier,
            changeFeedEpoch: epoch
        )
        let phaseSnapshot = committedRealmReadSnapshot(in: persistenceRealm)
#if DEBUG
        try _testAfterChangeFeedResetPhaseSnapshot?()
#endif
        try requireCurrentTransport(
            namespace, cancellationGeneration: expectedCancellationGeneration
        )
        if let state = phaseSnapshot.object(
            ofType: RebuildProvenanceState.self,
            forPrimaryKey: RebuildProvenanceState.primaryKeyValue
        ), state.accountScopeIdentifier == accountScopeIdentifier,
           state.epoch == epoch,
           changeFeedResetMode(for: state) == mode,
           isCompletedChangeFeedReset(state) {
            return
        }
        try await persistenceRealm.asyncWritePreservingOwnership {
            try requireCurrentTransport(
                namespace,
                cancellationGeneration: expectedCancellationGeneration
            )
            guard let state = persistenceRealm.object(
                ofType: RebuildProvenanceState.self,
                forPrimaryKey: RebuildProvenanceState.primaryKeyValue
            ), state.accountScopeIdentifier == accountScopeIdentifier,
              state.epoch == epoch,
              changeFeedResetMode(for: state) == mode else {
                throw NSError(
                    domain: "BigSyncKit",
                    code: 1,
                    userInfo: [NSLocalizedDescriptionKey: "Missing or mismatched change-feed rebuild state"]
                )
            }
            if isCompletedChangeFeedReset(state) { return }
            guard state.isActive else {
                throw NSError(domain: "BigSyncKit", code: 1,
                              userInfo: [NSLocalizedDescriptionKey: "Missing or mismatched change-feed rebuild state"])
            }
            state.serverBootstrapStarted = true
            state.phase = "serverBootstrap"
        }
        try requireCurrentTransport(
            namespace, cancellationGeneration: expectedCancellationGeneration
        )
    }

    @BigSyncBackgroundActor
    public func reconcileAfterChangeFeedServerBootstrap(
        accountScopeIdentifier: String,
        epoch: Int,
        mode: ChangeFeedResetMode
    ) async throws {
        try await ensureSetup()
        guard let realmProvider,
              let persistenceRealm = realmProvider.persistenceRealm else {
            throw RealmSwiftAdapterError.setupUnavailable
        }
        try Task.checkCancellation()
        guard !cancelSync,
              activeAccountScopeIdentifier == accountScopeIdentifier,
              !activeContainerIdentifier.isEmpty else {
            throw CancellationError()
        }
        let expectedCancellationGeneration = cancellationGeneration
        let namespace = InboundPageNamespace(
            accountScopeIdentifier: accountScopeIdentifier,
            containerIdentifier: activeContainerIdentifier,
            databaseScopeRawValue: activeDatabaseScopeRawValue,
            zoneOwnerName: recordZoneID.ownerName,
            zoneName: recordZoneID.zoneName,
            replicaActivationIdentifier:
                activeReplicaBindingGenerationIdentifier
                    ?? Self.unboundReplicaActivationIdentifier,
            changeFeedEpoch: epoch
        )
        let phaseSnapshot = committedRealmReadSnapshot(in: persistenceRealm)
#if DEBUG
        try _testAfterChangeFeedResetPhaseSnapshot?()
#endif
        try requireCurrentTransport(
            namespace, cancellationGeneration: expectedCancellationGeneration
        )
        let state = phaseSnapshot.object(
            ofType: RebuildProvenanceState.self,
            forPrimaryKey: RebuildProvenanceState.primaryKeyValue
        )
        if let state,
           state.accountScopeIdentifier == accountScopeIdentifier,
           state.epoch == epoch,
           changeFeedResetMode(for: state) == mode,
           isCompletedChangeFeedReset(state) {
            return
        }
        guard state?.isActive == true,
              state?.serverBootstrapStarted == true,
              state?.accountScopeIdentifier == accountScopeIdentifier,
              state?.epoch == epoch,
              state.map(changeFeedResetMode(for:)) == mode else {
            throw NSError(
                domain: "BigSyncKit",
                code: 2,
                userInfo: [NSLocalizedDescriptionKey: "Change-feed server bootstrap was not established"]
            )
        }

        struct Candidate: Sendable {
            let identifier: String
            let entityType: String
            let objectIdentifier: String
            let targetRealmIdentity: String
            let isDeleted: Bool
            let pendingGeneration: String?
            let pendingReplicaBindingGenerationIdentifier: String?
        }
        var candidates = [Candidate]()
        var targetRealmsByIdentity = [String: Realm]()
        let serverBackedIdentifiers = Set(
            phaseSnapshot.objects(SyncedEntity.self).map(\.identifier)
        )
        for targetRealm in realmProvider.targetReaderRealmObjects {
            let targetRealmIdentity = BigSyncRealmConfiguration.facts(for: targetRealm).identity
            targetRealmsByIdentity[targetRealmIdentity] = targetRealm
            let targetSnapshot = committedRealmReadSnapshot(in: targetRealm)
            let trackingSnapshot = committedRealmReadSnapshot(in: persistenceRealm)
            try requireCurrentTransport(
                namespace,
                cancellationGeneration: expectedCancellationGeneration
            )
            guard let activeState = trackingSnapshot.object(
                ofType: RebuildProvenanceState.self,
                forPrimaryKey: RebuildProvenanceState.primaryKeyValue
            ), activeState.isActive,
               activeState.serverBootstrapStarted,
               activeState.accountScopeIdentifier == accountScopeIdentifier,
               activeState.epoch == epoch,
               changeFeedResetMode(for: activeState) == mode else {
                throw CancellationError()
            }
            struct TargetCandidate: Sendable {
                let identifier: String
                let entityType: String
                let objectIdentifier: String
                let accountScopeIdentifier: String?
                let isDeleted: Bool
            }
            var targetCandidates = [TargetCandidate]()
            for schema in targetSnapshot.schema.objectSchema
            where !excludedClassNames.contains(schema.className) {
                guard let objectType = realmObjectClass(name: schema.className),
                      let primaryKey = objectType.primaryKey()
                        ?? objectType.sharedSchema()?.primaryKeyProperty?.name else {
                    continue
                }
                var objects: Results<Object> = targetSnapshot.objects(objectType)
                if let accountScopeProperty =
                        accountScopePropertyByClassName[schema.className] {
                    objects = objects.filter(
                        NSPredicate(
                            format: "%K == %@",
                            accountScopeProperty,
                            accountScopeIdentifier
                        )
                    )
                }
                if let eligibilityType = objectType as? CloudKitInitialSyncEligibilityModel.Type {
                    objects = objects.filter(eligibilityType.initialCloudKitSyncEligibilityPredicate)
                }
                for object in objects {
                    let objectIdentifier = Self
                        .getTargetObjectStringIdentifier(
                            for: object,
                            usingPrimaryKey: primaryKey
                        )
                    targetCandidates.append(TargetCandidate(
                        identifier: schema.className + "." + objectIdentifier,
                        entityType: schema.className,
                        objectIdentifier: objectIdentifier,
                        accountScopeIdentifier:
                            accountScopePropertyByClassName[schema.className]
                                .flatMap { object[$0] as? String },
                        isDeleted: BigSyncRecordLifecycle.isPhysicalDeletion(object)
                    ))
                }
            }

#if DEBUG
            try _testAfterChangeFeedReconciliationTargetSnapshot?()
#endif
            try requireCurrentTransport(
                namespace, cancellationGeneration: expectedCancellationGeneration
            )

            if mode.reuploadsRetainedLocalData {
                // An encrypted-data reset or an admitted replacement account
                // starts with no usable server membership. Materialize fresh
                // destination-binding journal generations for retained live
                // rows without changing user objects or domain timestamps.
                let changedAt = Date()
                try await writeTargetRealmPreservingEvidenceCache(targetRealm) {
                    try requireCurrentTransport(
                        namespace,
                        cancellationGeneration:
                            expectedCancellationGeneration
                    )
                    let trackingSnapshot = committedRealmReadSnapshot(in: persistenceRealm)
                    try requireCurrentTransport(
                        namespace, cancellationGeneration: expectedCancellationGeneration
                    )
                    guard let activeState = trackingSnapshot.object(
                        ofType: RebuildProvenanceState.self,
                        forPrimaryKey:
                            RebuildProvenanceState.primaryKeyValue
                    ), activeState.isActive,
                       activeState.serverBootstrapStarted,
                       activeState.accountScopeIdentifier
                        == accountScopeIdentifier,
                       activeState.epoch == epoch,
                       changeFeedResetMode(for: activeState) == mode else {
                        throw CancellationError()
                    }
                    for candidate in targetCandidates
                    where !serverBackedIdentifiers.contains(
                        candidate.identifier
                    ) {
                        guard trackingSnapshot.object(
                            ofType: SyncedEntity.self,
                            forPrimaryKey: candidate.identifier
                        ) == nil,
                        let objectType = realmObjectClass(
                            name: candidate.entityType
                        ), let objectIdentifier = getObjectIdentifier(
                            stringObjectId: candidate.objectIdentifier,
                            entityType: candidate.entityType
                        ), let liveObject = targetRealm.object(
                            ofType: objectType,
                            forPrimaryKey: objectIdentifier
                        ), BigSyncRecordLifecycle.isPhysicalDeletion(liveObject)
                            == candidate.isDeleted else {
                            continue
                        }
                        let existingMutation = targetRealm.object(
                            ofType: BigSyncPendingMutation.self,
                            forPrimaryKey: candidate.identifier
                        )
                        if candidate.isDeleted {
                            // The reset server has no corresponding record to
                            // delete. Retain the local tombstone but retire its
                            // obsolete sync-only mutation generation. A local
                            // revival while this write waited owns its new
                            // generation and must remain pending.
                            if let existingMutation,
                               try !BigSyncMutationTrackingRegistry
                                .mutationWasCreatedInCurrentTransportIdentity(
                                    existingMutation,
                                    realm: targetRealm
                                ) {
                                targetRealm.delete(existingMutation)
                            }
                            continue
                        }
                        if let existingMutation {
                            guard try !BigSyncMutationTrackingRegistry
                                .mutationWasCreatedInCurrentTransportIdentity(
                                    existingMutation,
                                    realm: targetRealm
                                ) else {
                                continue
                            }
                            targetRealm.delete(existingMutation)
                        }
                        let mutationGeneration =
                            try BigSyncMutationTrackingRegistry
                                .makeMutationGeneration(in: targetRealm)
                        targetRealm.add(BigSyncPendingMutation(
                            recordName: candidate.identifier,
                            entityType: candidate.entityType,
                            objectIdentifier: candidate.objectIdentifier,
                            accountScopeIdentifier:
                                candidate.accountScopeIdentifier,
                            replicaBindingGenerationIdentifier:
                                mutationGeneration
                                    .replicaBindingGenerationIdentifier,
                            generation: mutationGeneration.generation,
                            changedAt: changedAt
                        ))
                    }
                }
            }

            if (mode == .initialImport || mode == .serverReconciliation),
               BigSyncRecordBaseline.isEnabled(in: targetRealm),
               let comparisonContext = recordRebaseContext {
                // Contract preparation requires target-owned intent, including
                // the bounded legacy discovery that predates journaling. Commit
                // it before publishing tracking, so interruption resumes through
                // ordinary forwarding rather than a tracking-only generation.
                var journalRecordNames = [String]()
                try await writeTargetRealmPreservingEvidenceCache(targetRealm) {
                    try requireCurrentTransport(
                        namespace,
                        cancellationGeneration: expectedCancellationGeneration
                    )
                    guard recordRebaseContext == comparisonContext else {
                        throw CancellationError()
                    }
                    try comparisonContext.validate(in: targetRealm)
                    let trackingSnapshot = committedRealmReadSnapshot(in: persistenceRealm)
                    try requireCurrentTransport(
                        namespace, cancellationGeneration: expectedCancellationGeneration
                    )
                    guard let activeState = trackingSnapshot.object(
                        ofType: RebuildProvenanceState.self,
                        forPrimaryKey: RebuildProvenanceState.primaryKeyValue
                    ), activeState.isActive,
                       activeState.serverBootstrapStarted,
                       activeState.accountScopeIdentifier == accountScopeIdentifier,
                       activeState.epoch == epoch,
                       changeFeedResetMode(for: activeState) == mode else {
                        throw CancellationError()
                    }
                    let changedAt = Date()
                    for candidate in targetCandidates {
                        guard trackingSnapshot.object(
                            ofType: SyncedEntity.self,
                            forPrimaryKey: candidate.identifier
                        ) == nil,
                        let objectType = realmObjectClass(name: candidate.entityType),
                        objectType is BigSyncRecordContractProviding.Type,
                        let objectIdentifier = getObjectIdentifier(
                            stringObjectId: candidate.objectIdentifier,
                            entityType: candidate.entityType
                        ), let object = targetRealm.object(
                            ofType: objectType,
                            forPrimaryKey: objectIdentifier
                        ), BigSyncRecordLifecycle.isPhysicalDeletion(object) == candidate.isDeleted,
                        objectIsEligibleForActiveAccount(object, entityType: candidate.entityType) else {
                            continue
                        }
                        try requireRecordEvidenceSchema(in: targetRealm, entityType: candidate.entityType)
                        guard targetRealm.schema.objectSchema.contains(where: {
                            $0.className == BigSyncPendingMutation.className()
                        }) else {
                            throw BigSyncRecordContractError.missingEvidenceSchema(candidate.entityType)
                        }
                        if let eligibility = objectType as? CloudKitInitialSyncEligibilityModel.Type,
                           !eligibility.initialCloudKitSyncEligibilityPredicate.evaluate(with: object) {
                            continue
                        }
                        if let mutation = targetRealm.object(
                            ofType: BigSyncPendingMutation.self,
                            forPrimaryKey: candidate.identifier
                        ) {
                            // A newer eligible local edit already owns this
                            // intent. Never renew or rebind its generation.
                            if pendingMutationIsEligibleForActiveTransport(mutation) {
                                guard mutation.entityType == candidate.entityType,
                                      mutation.objectIdentifier == candidate.objectIdentifier,
                                      !mutation.generation.isEmpty else {
                                    throw BigSyncRecordRebaseError.inconsistentReceipt(candidate.identifier)
                                }
                                journalRecordNames.append(candidate.identifier)
                            }
                            continue
                        }
                        let provenance = trackingSnapshot.object(
                            ofType: RebuildProvenance.self,
                            forPrimaryKey: candidate.identifier
                        ).flatMap { row -> RebuildProvenance? in
                            row.accountScopeIdentifier == accountScopeIdentifier && row.epoch == epoch
                                ? row : nil
                        }
                        if let provenance, provenance.entityType != candidate.entityType {
                            continue
                        }
                        if let generation = provenance?.priorPendingGeneration {
                            guard !generation.isEmpty,
                                  let provenance,
                                  [SyncedEntityState.new.rawValue,
                                   SyncedEntityState.changed.rawValue,
                                   SyncedEntityState.deletedLocally.rawValue].contains(provenance.priorState),
                                  provenance.priorPendingReplicaBindingGenerationIdentifier
                                    == activeReplicaBindingGenerationIdentifier else {
                                continue
                            }
                            // This exact tracking generation already owned the
                            // local intent; recovery moves it to the sole durable
                            // target journal without minting a successor edit.
                            if candidate.isDeleted {
                                BigSyncRecordBaseline.invalidate(recordName: candidate.identifier, in: targetRealm)
                            }
                            targetRealm.add(BigSyncPendingMutation(
                                recordName: candidate.identifier,
                                entityType: candidate.entityType,
                                objectIdentifier: candidate.objectIdentifier,
                                accountScopeIdentifier: candidate.accountScopeIdentifier,
                                replicaBindingGenerationIdentifier:
                                    provenance.priorPendingReplicaBindingGenerationIdentifier,
                                generation: generation,
                                changedAt: changedAt
                            ))
                        } else {
                            guard mode == .initialImport,
                                  provenance?.hadValidServerRecord != true,
                                  !candidate.isDeleted else { continue }
                            guard let metadata = object as? ChangeMetadataRecordable else {
                                throw RealmSwiftAdapterError.missingChangeMetadataConformance(
                                    entityType: candidate.entityType
                                )
                            }
                            try metadata.journalCurrentValuePreservingChangeMetadata(at: changedAt)
                        }
                        guard let mutation = targetRealm.object(
                            ofType: BigSyncPendingMutation.self,
                            forPrimaryKey: candidate.identifier
                        ), mutation.entityType == candidate.entityType,
                           mutation.objectIdentifier == candidate.objectIdentifier,
                           !mutation.generation.isEmpty,
                           pendingMutationIsEligibleForActiveTransport(mutation) else {
                            throw BigSyncRecordRebaseError.inconsistentReceipt(candidate.identifier)
                        }
                        journalRecordNames.append(candidate.identifier)
                    }
                    try comparisonContext.validate(in: targetRealm)
                }
                let pending = pendingMutationSnapshots(for: journalRecordNames, in: targetRealm)
                try requireCurrentTransport(
                    namespace, cancellationGeneration: expectedCancellationGeneration
                )
                guard self.realmProvider === realmProvider,
                      recordRebaseContext == comparisonContext else {
                    throw CancellationError()
                }
                try await forwardPendingMutations(
                    pending,
                    in: targetRealm,
                    notifyDelegate: false
                )
            }

            let committedTarget = committedRealmReadSnapshot(in: targetRealm)
            try requireCurrentTransport(
                namespace, cancellationGeneration: expectedCancellationGeneration
            )
            candidates.append(contentsOf: targetCandidates.map { candidate in
                let pendingMutation = committedTarget.object(
                    ofType: BigSyncPendingMutation.self,
                    forPrimaryKey: candidate.identifier
                )
                return Candidate(
                    identifier: candidate.identifier,
                    entityType: candidate.entityType,
                    objectIdentifier: candidate.objectIdentifier,
                    targetRealmIdentity: targetRealmIdentity,
                    isDeleted: candidate.isDeleted,
                    pendingGeneration: pendingMutation?.generation,
                    pendingReplicaBindingGenerationIdentifier:
                        pendingMutation?
                            .replicaBindingGenerationIdentifier
                )
            })
        }

#if DEBUG
        try _testBeforeChangeFeedReconciliationTrackingWrite?()
#endif
        try await persistenceRealm.asyncWritePreservingOwnership {
            try requireCurrentTransport(
                namespace,
                cancellationGeneration: expectedCancellationGeneration
            )
            guard let activeState = persistenceRealm.object(
                ofType: RebuildProvenanceState.self,
                forPrimaryKey: RebuildProvenanceState.primaryKeyValue
            ), activeState.isActive,
               activeState.serverBootstrapStarted,
               activeState.accountScopeIdentifier == accountScopeIdentifier,
               activeState.epoch == epoch,
               changeFeedResetMode(for: activeState) == mode else {
                throw CancellationError()
            }
            // One committed target cut per backing Realm for this tracking
            // transaction; avoid repeated refresh work for every candidate.
            var committedTargetsByIdentity = [String: Realm]()
            for candidate in candidates {
                try Task.checkCancellation()
                guard !cancelSync else { throw CancellationError() }
                guard let targetRealm = targetRealmsByIdentity[
                    candidate.targetRealmIdentity
                ], let objectType = realmObjectClass(
                    name: candidate.entityType
                ), let objectIdentifier = getObjectIdentifier(
                    stringObjectId: candidate.objectIdentifier,
                    entityType: candidate.entityType
                ) else { continue }
                let committedTarget: Realm
                if let snapshot = committedTargetsByIdentity[candidate.targetRealmIdentity] {
                    committedTarget = snapshot
                } else {
                    committedTarget = committedRealmReadSnapshot(in: targetRealm)
                    committedTargetsByIdentity[candidate.targetRealmIdentity] = committedTarget
#if DEBUG
                    try _testAfterChangeFeedReconciliationTrackingTargetSnapshot?()
#endif
                }
                try requireCurrentTransport(
                    namespace, cancellationGeneration: expectedCancellationGeneration
                )
                guard let liveObject = committedTarget.object(
                    ofType: objectType,
                    forPrimaryKey: objectIdentifier
                ), BigSyncRecordLifecycle.isPhysicalDeletion(liveObject)
                    == candidate.isDeleted else {
                    continue
                }
                let liveMutation = committedTarget.object(
                    ofType: BigSyncPendingMutation.self,
                    forPrimaryKey: candidate.identifier
                )
                guard liveMutation?.generation
                        == candidate.pendingGeneration,
                      liveMutation?.replicaBindingGenerationIdentifier
                        == candidate
                            .pendingReplicaBindingGenerationIdentifier else {
                    // A newer local edit owns its journal generation and will
                    // be forwarded normally after this rebuild pass.
                    continue
                }
                // Remote imports/deletions and journal forwarding already
                // create tracking rows. They are authoritative and win.
                guard persistenceRealm.object(
                    ofType: SyncedEntity.self,
                    forPrimaryKey: candidate.identifier
                ) == nil else { continue }

                if mode.reuploadsRetainedLocalData {
                    guard !candidate.isDeleted,
                          let generation = candidate.pendingGeneration else {
                        continue
                    }
                    let record = SyncedEntity(
                        entityType: candidate.entityType,
                        identifier: candidate.identifier,
                        state: SyncedEntityState.new.rawValue
                    )
                    record.setPendingMutation(
                        generation: generation,
                        replicaBindingGenerationIdentifier:
                            candidate
                                .pendingReplicaBindingGenerationIdentifier
                    )
                    persistenceRealm.add(record, update: .modified)
                    continue
                }

                let provenance: RebuildProvenance? = persistenceRealm.object(
                    ofType: RebuildProvenance.self,
                    forPrimaryKey: candidate.identifier
                ).flatMap { provenance -> RebuildProvenance? in
                    provenance.accountScopeIdentifier == accountScopeIdentifier
                        && provenance.epoch == epoch ? provenance : nil
                }
                if (mode == .initialImport || mode == .serverReconciliation),
                   BigSyncRecordBaseline.isEnabled(in: targetRealm),
                   recordRebaseContext != nil,
                   objectType is BigSyncRecordContractProviding.Type {
                    // Eligible contract intent was forwarded from its durable
                    // target journal above. Rejected/stale provenance must not
                    // fall through to another tracking-only upload generation.
                    if provenance?.entityType == candidate.entityType,
                       provenance?.hadValidServerRecord == true {
                        persistenceRealm.add(SyncedEntity(
                            entityType: candidate.entityType,
                            identifier: candidate.identifier,
                            state: SyncedEntityState.awaitingServerEvidence.rawValue
                        ), update: .modified)
                    }
                    continue
                }
                if mode != .backupRestore,
                   let generation = provenance?.priorPendingGeneration {
                    // Old pending tracking without a surviving journal is
                    // conservative local intent, never remote absence proof.
                    let record = SyncedEntity(
                        entityType: candidate.entityType,
                        identifier: candidate.identifier,
                        state: candidate.isDeleted
                            ? SyncedEntityState.deletedLocally.rawValue
                            : SyncedEntityState.new.rawValue
                    )
                    record.setPendingMutation(
                        generation: generation,
                        replicaBindingGenerationIdentifier:
                            provenance?
                                .priorPendingReplicaBindingGenerationIdentifier
                    )
                    persistenceRealm.add(record, update: .modified)
                } else if provenance?.hadValidServerRecord == true {
                    // Do not resurrect a stale target object. The transport
                    // must deliver a live record or deletion before this can
                    // transition; uploads and cleanup deliberately ignore it.
                    persistenceRealm.add(SyncedEntity(
                        entityType: candidate.entityType,
                        identifier: candidate.identifier,
                        state: SyncedEntityState.awaitingServerEvidence.rawValue
                    ), update: .modified)
                } else if mode == .initialImport, !candidate.isDeleted {
                    // No old server proof and no durable mutation means this
                    // is the bounded pre-journal/local-only discovery case.
                    let record = SyncedEntity(
                        entityType: candidate.entityType,
                        identifier: candidate.identifier,
                        state: SyncedEntityState.new.rawValue
                    )
                    let pendingMutation = trackingMutationIdentity(
                        generation: nil,
                        replicaBindingGenerationIdentifier: nil
                    )
                    record.setPendingMutation(
                        generation: pendingMutation.generation,
                        replicaBindingGenerationIdentifier:
                            pendingMutation
                                .replicaBindingGenerationIdentifier
                    )
                    persistenceRealm.add(record, update: .modified)
                }
                // A tombstone without journal or server proof is intentionally
                // left untracked. It is neither uploaded nor hard-deleted.
            }
        }
        try requireCurrentTransport(
            namespace, cancellationGeneration: expectedCancellationGeneration
        )
        let statusSnapshot = committedRealmReadSnapshot(in: persistenceRealm)
        try requireCurrentTransport(
            namespace, cancellationGeneration: expectedCancellationGeneration
        )
        updateHasChanges(realm: statusSnapshot)
        try requireCurrentTransport(
            namespace, cancellationGeneration: expectedCancellationGeneration
        )
    }

    @BigSyncBackgroundActor
    public func finishChangeFeedReset(
        accountScopeIdentifier: String,
        epoch: Int,
        mode: ChangeFeedResetMode
    ) async throws {
        let persistenceRealm = if let configuredPersistenceRealm = realmProvider?.persistenceRealm {
            configuredPersistenceRealm
        } else {
            try await RealmWriteExecutionProtection.openRealm(
                configuration: persistenceRealmConfiguration,
                actor: BigSyncBackgroundActor.shared
            )
        }
        try Task.checkCancellation()
        guard !cancelSync,
              activeAccountScopeIdentifier == accountScopeIdentifier,
              !activeContainerIdentifier.isEmpty else {
            throw CancellationError()
        }
        let expectedCancellationGeneration = cancellationGeneration
        let namespace = InboundPageNamespace(
            accountScopeIdentifier: accountScopeIdentifier,
            containerIdentifier: activeContainerIdentifier,
            databaseScopeRawValue: activeDatabaseScopeRawValue,
            zoneOwnerName: recordZoneID.ownerName,
            zoneName: recordZoneID.zoneName,
            replicaActivationIdentifier:
                activeReplicaBindingGenerationIdentifier
                    ?? Self.unboundReplicaActivationIdentifier,
            changeFeedEpoch: epoch
        )
        let phaseSnapshot = committedRealmReadSnapshot(in: persistenceRealm)
#if DEBUG
        try _testAfterChangeFeedResetPhaseSnapshot?()
#endif
        try requireCurrentTransport(
            namespace, cancellationGeneration: expectedCancellationGeneration
        )
        if let state = phaseSnapshot.object(
            ofType: RebuildProvenanceState.self,
            forPrimaryKey: RebuildProvenanceState.primaryKeyValue
        ), state.accountScopeIdentifier == accountScopeIdentifier,
           state.epoch == epoch,
           changeFeedResetMode(for: state) == mode,
           isCompletedChangeFeedReset(state) {
            return
        }
        try await persistenceRealm.asyncWritePreservingOwnership {
            try requireCurrentTransport(
                namespace,
                cancellationGeneration: expectedCancellationGeneration
            )
            guard let state = persistenceRealm.object(
                ofType: RebuildProvenanceState.self,
                forPrimaryKey: RebuildProvenanceState.primaryKeyValue
            ), state.accountScopeIdentifier == accountScopeIdentifier,
              state.epoch == epoch,
              changeFeedResetMode(for: state) == mode else {
                throw NSError(domain: "BigSyncKit", code: 3)
            }
            if isCompletedChangeFeedReset(state) { return }
            guard state.isActive else { throw NSError(domain: "BigSyncKit", code: 3) }
            // A fully traversed nil-token feed is absence evidence. Keep the
            // target object, but remove its neutral tracking row so it cannot
            // be uploaded or hard-deleted. A future explicit local mutation
            // recreates normal tracking through the durable journal.
            persistenceRealm.delete(
                persistenceRealm.objects(SyncedEntity.self).where {
                    $0.state == SyncedEntityState.awaitingServerEvidence.rawValue
                }
            )
            retireQuarantinesAbsentFromCompletedReset(
                namespace: namespace,
                in: persistenceRealm
            )
            persistenceRealm.delete(persistenceRealm.objects(RebuildProvenance.self))
            state.isActive = false
            state.serverBootstrapStarted = false
            state.phase = "complete"
#if DEBUG
            try _testBeforeChangeFeedResetCompletionMarkerWrite?()
#endif
            // Completion and the current recovery signature are one durable
            // transition. Otherwise a process death here leaves `complete`
            // suppressing a later signature's broad recovery forever.
            for markerID in mutationJournalRecoveryMarkerIDs() {
                let marker = persistenceRealm.object(
                    ofType: SyncedEntityType.self,
                    forPrimaryKey: markerID
                ) ?? SyncedEntityType(entityType: markerID)
                marker.recoveryVersion = Self.mutationJournalRecoveryVersion
                persistenceRealm.add(marker, update: .modified)
            }
        }
        try requireCurrentTransport(
            namespace, cancellationGeneration: expectedCancellationGeneration
        )
    }

    /// A fully consumed nil-token traversal is exact absence evidence for this
    /// adapter namespace. Retain only quarantines re-observed and receipted in
    /// the completed activation/epoch; older bindings, epochs, and crash-prefix
    /// rows can no longer describe active server state. Other accounts and
    /// zones remain untouched.
    @BigSyncBackgroundActor
    private func retireQuarantinesAbsentFromCompletedReset(
        namespace: InboundPageNamespace,
        in persistenceRealm: Realm
    ) {
        let candidates = Array(persistenceRealm.objects(
            BigSyncInboundSemanticQuarantine.self
        ).where {
            $0.accountScopeIdentifier == namespace.accountScopeIdentifier
                && $0.containerIdentifier == namespace.containerIdentifier
                && $0.databaseScopeRawValue
                    == namespace.databaseScopeRawValue
                && $0.zoneOwnerName == namespace.zoneOwnerName
                && $0.zoneName == namespace.zoneName
        })
        var candidateReceiptIDs = Set<String>()
        for quarantine in candidates {
            if namespace.matches(quarantine),
               Self.hasValidCommitProof(
                   for: quarantine,
                   namespace: namespace,
                   in: persistenceRealm
               ) {
                continue
            }
            if !quarantine.committedPageReceiptID.isEmpty {
                candidateReceiptIDs.insert(
                    quarantine.committedPageReceiptID
                )
            }
            persistenceRealm.delete(quarantine)
        }
        Self.removeUnreferencedPageReceipts(
            candidateReceiptIDs,
            in: persistenceRealm
        )
    }

    @BigSyncBackgroundActor
    public func isChangeFeedServerBootstrapActive() async -> Bool {
        guard let persistenceRealm = realmProvider?.persistenceRealm else {
            return false
        }
        let snapshot = committedRealmReadSnapshot(in: persistenceRealm)
        let state = snapshot.object(
            ofType: RebuildProvenanceState.self,
            forPrimaryKey: RebuildProvenanceState.primaryKeyValue
        )
        return state?.isActive == true && state?.serverBootstrapStarted == true
    }

    @BigSyncBackgroundActor
    public func changeFeedResetCompletionIsDurable(
        accountScopeIdentifier: String,
        epoch: Int,
        mode: ChangeFeedResetMode
    ) async throws -> Bool {
        let persistenceRealm = try await RealmWriteExecutionProtection.openRealm(
            configuration: persistenceRealmConfiguration,
            actor: BigSyncBackgroundActor.shared
        )
        try Task.checkCancellation()
        let snapshot = committedRealmReadSnapshot(in: persistenceRealm)
        guard let state = snapshot.object(
            ofType: RebuildProvenanceState.self,
            forPrimaryKey: RebuildProvenanceState.primaryKeyValue
        ) else {
            return false
        }
        return state.accountScopeIdentifier == accountScopeIdentifier
            && state.epoch == epoch
            && changeFeedResetMode(for: state) == mode
            && isCompletedChangeFeedReset(state)
    }

    /// `finishing` is coordinated by a synchronizer-wide KVS marker while
    /// completion is committed independently by every adapter. A peer can
    /// therefore still be active after this adapter has committed completion.
    /// Keep this predicate deliberately strict: an inactive state from another
    /// account or epoch must never suppress the current migration.
    func isCompletedChangeFeedReset(
        _ state: RebuildProvenanceState
    ) -> Bool {
        !state.isActive && state.phase == "complete"
    }

    func changeFeedResetMode(
        for state: RebuildProvenanceState
    ) -> ChangeFeedResetMode {
        ChangeFeedResetMode(rawValue: state.mode)
            ?? .serverReconciliation
    }

    private func prioritizedEntityType(
        from entityTypes: some Sequence<String>
    ) -> String? {
        let pendingEntityTypes = Set(entityTypes)
        guard !pendingEntityTypes.isEmpty else { return nil }
        for entityType in priorityEntityTypeNames where pendingEntityTypes.contains(entityType) {
            return entityType
        }
        return nil
    }

    @BigSyncBackgroundActor
    func prioritizedEntityTypeWithPendingUploadOrDeletion(
        excludingRecordNames: [String] = [],
        excludingTypes: Set<String> = []
    ) -> String? {
        guard let persistenceRealm = realmProvider?.persistenceRealm,
              !priorityEntityTypeNames.isEmpty else { return nil }
        let pendingStates = [
            SyncedEntityState.new.rawValue,
            SyncedEntityState.changed.rawValue,
            SyncedEntityState.deletedLocally.rawValue,
        ]
        let trackingSnapshot = committedRealmReadSnapshot(in: persistenceRealm)
        let quarantinedNames = identityQuarantinedRecordNames(in: trackingSnapshot)
        let pendingEntities = transportEligiblePendingEntities(
            trackingSnapshot.objects(SyncedEntity.self),
            excludingRecordNames: excludingRecordNames,
            excludingTypes: excludingTypes)
        for entityType in priorityEntityTypeNames {
            guard !excludingTypes.contains(entityType),
                  isOwnedEntityType(entityType) else { continue }
            let targetSnapshot = realmProvider?.targetReaderRealmPerSchemaName[entityType]
                .map { committedRealmReadSnapshot(in: $0) }
            if pendingEntities.where({
                $0.state.in(pendingStates) && $0.entityType == entityType
            }).contains(where: { entity in
                guard !quarantinedNames.contains(entity.identifier),
                      syncedEntityIsEligibleForActiveAccount(entity, targetReadSnapshot: targetSnapshot),
                      !recordIsBlocked(entity.identifier, entityType: entity.entityType,
                                       targetReadSnapshot: targetSnapshot) else { return false }
                guard let generation = entity.pendingGeneration else {
                    return entity.entityState != .deletedLocally
                }
                return scopedTargetGenerationIsEligibleForActiveTransport(
                    recordName: entity.identifier, entityType: entityType, generation: generation,
                    targetReadSnapshot: targetSnapshot)
            }) {
                return entityType
            }
        }
        return nil
    }

    @BigSyncBackgroundActor
    func recordsToUpload(
        withState state: SyncedEntityState,
        limit: Int,
        restrictedToEntityType restrictedEntityType: String? = nil,
        drainExistingSlotsFor blockedType: String? = nil,
        excludingRecordNames: [String],
        excludingTypes: Set<String> = []
    ) async throws -> (items: [PreparedRecordUpload], rejected: Bool, spaceConstrainedTypes: Set<String>) {
#if DEBUG
        // Read the RealmBackgroundActor-owned debug set before creating or
        // enumerating any live Realm query. Record materialization below is
        // deliberately non-suspending.
        let dummyRecordIdentifiers = await dummyRecordIdentifiers
#endif
        guard let persistenceRealm = realmProvider?.persistenceRealm else { return ([], false, []) }
        // A reentrant owner may hold a provisional write on the shared
        // tracking handle. Selection and generation capture share one durable cut.
        let trackingSnapshot = committedRealmReadSnapshot(in: persistenceRealm)
        let quarantinedNames = identityQuarantinedRecordNames(in: trackingSnapshot)
        let allResults = transportEligiblePendingEntities(
            trackingSnapshot.objects(SyncedEntity.self),
            excludingRecordNames: excludingRecordNames,
            excludingTypes: excludingTypes
        )
        let results: Results<SyncedEntity>
        if let restrictedEntityType {
            results = allResults.where {
                $0.state == state.rawValue && $0.entityType == restrictedEntityType
            }
        } else {
            results = allResults.where { $0.state == state.rawValue }
        }
        let validatePreparation = preparationOwnerValidator()
        let assetGeneration = assetCleanupGeneration
        // The staging writer invokes this again after acquiring Realm's lock,
        // before the evidence encoder can read retired asset paths.
        let validateOwner: @BigSyncBackgroundActor @Sendable () throws -> Void = {
            try validatePreparation()
            guard self.assetCleanupGeneration == assetGeneration else { throw CancellationError() }
        }
        var resultArray = [PreparedRecordUpload]()
        let rejections = BigSyncEvidenceBudget.SubmissionRejections()
#if DEBUG
        defer { _testUploadBudgetScanCount += rejections.scanCount }
#endif
        var window = [PreparedRecordUpload]()
        var windowSnapshots = [String: Realm]()
        var rejected = false
        let count = results.count

        func flush(_ assetWindow: PersistentAssetManager.PreparationWindow) async throws {
            guard !window.isEmpty else { return }
            try validateOwner()
            do {
                let staged = try await stageUploadWindow(window, rejections: rejections,
                    existingSlotsOnly: blockedType != nil, assetWindow: assetWindow, validateOwner: validateOwner)
                resultArray.append(contentsOf: staged)
                if staged.count < window.count { rejected = true }
            } catch BigSyncRecordContractError.evidenceCapacityExceeded {
                rejected = true
            }
            window.removeAll(keepingCapacity: true)
            try validateOwner()
        }

        // Integer indexing on one frozen cut avoids both Swift materialization
        // of the backlog and a native fast enumerator spanning an await.
        func appendUploadRecords(matching include: (String) -> Bool) async throws {
            var offset = 0
            while offset < count && resultArray.count < limit {
                try validateOwner()
                let firstResult = resultArray.count
                let assetWindow = PersistentAssetManager.PreparationWindow()
                defer {
                    // Also runs for all-hint misses, rollback and cancellation.
                    if assetWindow.hasClaims {
                        // An uncertain save replays the archived generation. Its
                        // file may differ from the current row's for the same ID.
                        var kept = Set<String>()
                        for item in resultArray[firstResult...] {
                            for key in item.record.allKeys() {
                                if let url = (item.record[key] as? CKAsset)?.fileURL {
                                    kept.insert(url.lastPathComponent)
                                }
                            }
                        }
                        persistentAssetManager.finish(assetWindow, keeping: kept)
                    }
                }
                let end = offset + min(BigSyncUploadWindow.size, limit - resultArray.count, count - offset)
                while offset < end {
                    let candidate = results[offset]
                    offset += 1
                    let name = candidate.identifier
                    if !quarantinedNames.contains(name), include(name) {
                        try await appendUploadRecords(startingAt: candidate, assetWindow: assetWindow)
                        try validateOwner()
                    }
                }
                windowSnapshots.removeAll(keepingCapacity: true)
                try await flush(assetWindow)
                if rejected && !resultArray.isEmpty { break }
            }
        }

        func appendUploadRecords(startingAt syncedEntity: SyncedEntity,
                                 assetWindow: PersistentAssetManager.PreparationWindow) async throws {
            if let restrictedEntityType, syncedEntity.entityType != restrictedEntityType {
                return
            }
            if resultArray.count >= limit {
                return
            }

            if !isOwnedEntityType(syncedEntity.entityType) {
                return
            }
            if let blockedType {
                // Only this target Realm can free space for the blocked type.
                guard syncedEntity.entityType != blockedType,
                      let targets = realmProvider?.targetReaderRealmPerSchemaName,
                      let blocked = targets[blockedType], targets[syncedEntity.entityType] == blocked else { return }
            }

            let targetSnapshot: Realm?
            if let target = realmProvider?.targetReaderRealmPerSchemaName[syncedEntity.entityType] {
                targetSnapshot = windowSnapshots[syncedEntity.entityType] ?? committedRealmReadSnapshot(in: target)
                windowSnapshots[syncedEntity.entityType] = targetSnapshot
            } else {
                targetSnapshot = nil
            }
            if blockedType != nil {
                guard let targetSnapshot, let context = recordRebaseContext,
                      matchingSubmission(recordName: syncedEntity.identifier,
                                         context: context, in: targetSnapshot) != nil else { return }
            }
            guard syncedEntityIsEligibleForActiveAccount(
                syncedEntity, targetReadSnapshot: targetSnapshot
            ) else { return }

            guard trackingMutationIsEligibleForActiveTransport(
                syncedEntity
            ) else { return }

            guard syncedEntity.state == state.rawValue else { return }
            let entityIdentifier = syncedEntity.identifier
            guard !recordIsBlocked(entityIdentifier, entityType: syncedEntity.entityType,
                targetReadSnapshot: targetSnapshot) else { return }
            let generation = syncedEntity.pendingGeneration
            // The selected row already supplies the tracking generation and
            // binding from this frozen cut. Only scoped models need a target
            // journal lookup before serializing the record.
            if let generation,
               !scopedTargetGenerationIsEligibleForActiveTransport(
                    recordName: entityIdentifier,
                    entityType: syncedEntity.entityType,
                    generation: generation,
                    targetReadSnapshot: targetSnapshot
               ) {
                return
            }
            // Only use the frozen hint to avoid opening a writer for a
            // known miss. Replays, replacements and plain models bypass it.
            var capacityHint: (remaining: Int, type: Object.Type)?
            var archiveLimit = BigSyncRecordEvidenceLimits.maximumRealmBytes
#if DEBUG
            archiveLimit = _testEvidenceByteLimit ?? archiveLimit
#endif
            if let targetSnapshot, let context = recordRebaseContext,
               let bytes = rejections.bytes(in: targetSnapshot, context: context),
               archiveLimit - bytes < BigSyncRecordEvidenceLimits.maximumRecordBytes,
               let type = realmObjectClass(name: syncedEntity.entityType),
               let contract = type as? BigSyncRecordContractProviding.Type,
               contract.bigSyncRecordRebasePolicy != .disabled,
               BigSyncRecordBaseline.isEnabled(in: targetSnapshot),
               matchingSubmission(recordName: syncedEntity.identifier, context: context, in: targetSnapshot) == nil,
               let key = getObjectIdentifier(for: syncedEntity),
               targetSnapshot.object(ofType: type, forPrimaryKey: key) != nil {
                let remaining = archiveLimit - bytes
                guard remaining >= BigSyncRecordPayload.minimumEncodedBytes else {
                    rejected = true
                    return
                }
                capacityHint = (remaining, type)
            }
#if DEBUG
            let isDummyRecord = dummyRecordIdentifiers.contains(entityIdentifier)
#else
            let isDummyRecord = false
#endif
#if DEBUG
            _testUploadMaterializations += 1
#endif
            guard let record = try recordToUpload(
                syncedEntity: syncedEntity,
                isDummyRecord: isDummyRecord,
                targetReadSnapshot: targetSnapshot,
                assetWindow: assetWindow
            ) else {
                // Missing-target recovery may advance the committed cut.
                windowSnapshots.removeAll(keepingCapacity: true)
                try await markCommittedMissingUploadTargetDeleted(syncedEntity)
                return
            }
            // With some headroom, a smaller sibling may still fit. Bound the
            // cost of misses to its own encoded size instead of rescanning
            // the entire live archive. A fitting row must still pass live
            // admission. Only versioned notes carry deletion receipts that
            // can change the encoded payload inside the writer.
            if let capacityHint,
               !(record["isDeleted"] as? Bool == true && BigSyncRecordLifecycle.usesVersionedNoteDeletion(capacityHint.type)) {
                do {
                    let size = try BigSyncRecordPayload.encode(record).count
                    guard size <= capacityHint.remaining else {
                        rejected = true
                        if size <= archiveLimit { rejections.spaceConstrainedTypes.insert(syncedEntity.entityType) }
                        return
                    }
                } catch BigSyncRecordContractError.evidenceCapacityExceeded {
                    rejected = true
                    return
                }
            }
            window.append(.init(record: record, generation: generation,
                comparisonBase: try preparedComparisonBase(for: record, entityType: syncedEntity.entityType,
                    targetReadSnapshot: targetSnapshot)))
        }

#if DEBUG
        // Ensure dummy records are uploaded first.
        if dummyRecordIdentifiers.isEmpty {
            try await appendUploadRecords { _ in true }
        } else {
            try await appendUploadRecords { dummyRecordIdentifiers.contains($0) }
            if resultArray.count < limit {
                try await appendUploadRecords { !dummyRecordIdentifiers.contains($0) }
            }
        }
#else
        try await appendUploadRecords { _ in true }
#endif

        return (resultArray, rejected, rejections.spaceConstrainedTypes)
    }

    /// Missing-target recovery is a separate owned write. Both absence and the
    /// selected tracking generation must remain true after any ownership wait.
    @BigSyncBackgroundActor
    private func markCommittedMissingUploadTargetDeleted(_ selected: SyncedEntity) async throws {
        guard let provider = realmProvider, let tracking = provider.persistenceRealm,
              let type = realmObjectClass(name: selected.entityType),
              !BigSyncRecordLifecycle.retainsTombstone(type),
              let objectID = getObjectIdentifier(for: selected),
              let target = provider.targetReaderRealmPerSchemaName[type.className()] else { return }
        let name = selected.identifier
        let entityType = selected.entityType
        let state = selected.state
        let generation = selected.pendingGeneration
        let binding = selected.pendingReplicaBindingGenerationIdentifier
        let selectedCancellationGeneration = cancellationGeneration
        let selectedAccount = activeAccountScopeIdentifier
        let selectedContext = recordRebaseContext
        let selectedContainer = activeContainerIdentifier
        let selectedDatabaseScope = activeDatabaseScopeRawValue
        let selectedIssuer = acknowledgementIssuerID
#if DEBUG
        try _testBeforeMissingUploadTargetTrackingWrite?()
#endif
        try await tracking.asyncWritePreservingOwnership {
            // Refresh can deliver synchronous notifications. Sample absence
            // before the final owner and exact-generation admission checks.
            let targetSnapshot = committedRealmReadSnapshot(in: target)
            try Task.checkCancellation()
            guard !cancelSync, cancellationGeneration == selectedCancellationGeneration,
                  realmProvider === provider, activeAccountScopeIdentifier == selectedAccount,
                  recordRebaseContext == selectedContext,
                  activeContainerIdentifier == selectedContainer,
                  activeDatabaseScopeRawValue == selectedDatabaseScope,
                  acknowledgementIssuerID == selectedIssuer,
                  activeReplicaBindingGenerationIdentifier == binding else { throw CancellationError() }
            guard let current = tracking.object(ofType: SyncedEntity.self, forPrimaryKey: name),
                  current.entityType == entityType, current.state == state,
                  current.pendingGeneration == generation,
                  current.pendingReplicaBindingGenerationIdentifier == binding,
                  targetSnapshot.object(ofType: type, forPrimaryKey: objectID) == nil else { return }
            current.entityState = .deletedLocally
        }
    }

    @BigSyncBackgroundActor
    func recordToUpload(
        syncedEntity: SyncedEntity,
        isDummyRecord: Bool,
        targetZoneID: CKRecordZone.ID? = nil,
        includeAllProperties: Bool = false,
        targetReadSnapshot: Realm? = nil,
        assetWindow: PersistentAssetManager.PreparationWindow? = nil
    ) throws -> CKRecord? {
        try Self.validateCloudKitRecordName(syncedEntity.identifier)
        let record = if let targetZoneID {
            CKRecord(
                recordType: syncedEntity.entityType,
                recordID: CKRecord.ID(
                    recordName: syncedEntity.identifier,
                    zoneID: targetZoneID
                )
            )
        } else {
            getRecord(for: syncedEntity) ?? CKRecord(
                recordType: syncedEntity.entityType,
                recordID: CKRecord.ID(
                    recordName: syncedEntity.identifier,
                    zoneID: zoneID
                )
            )
        }

        guard let objectClass = self.realmObjectClass(name: syncedEntity.entityType) else {
            return nil
        }
        guard let objectIdentifier = getObjectIdentifier(for: syncedEntity) else {
            throw RealmSwiftAdapterError.malformedRecordIdentifier(
                recordName: syncedEntity.identifier,
                entityType: syncedEntity.entityType
            )
        }
        let target = realmProvider?.targetReaderRealmPerSchemaName[objectClass.className()]
        let targetSnapshot = targetReadSnapshot ?? target.map { committedRealmReadSnapshot(in: $0) }
        let object = targetSnapshot?.object(ofType: objectClass, forPrimaryKey: objectIdentifier)
        let entityState = syncedEntity.state

        guard realmProvider?.persistenceRealm != nil else { return nil }
        guard let object else {
            if BigSyncRecordLifecycle.retainsTombstone(objectClass) {
                throw BigSyncRecordContractError.missingRetainedTarget(syncedEntity.identifier)
            }
            // Selection owns the asynchronous tracking disposition. A serializer
            // must not start a nested write or act on a provisional target absence.
            return nil
        }
        guard objectIsEligibleForActiveAccount(
            object,
            entityType: syncedEntity.entityType
        ) else { return nil }

        if let validator = object as? BigSyncOutboundSemanticObjectValidating,
           let targetRealm = object.realm {
            try validator.validateOutboundSemanticObject(in: targetRealm)
        }

        if try BigSyncCompiledRecordContract.compile(object) != nil {
            try requireRecordEvidenceSchema(in: object.realm!, entityType: object.objectSchema.className)
            guard recordRebaseContext != nil else {
                throw BigSyncRecordContractError.invalidDeclaration(object.objectSchema.className)
            }
            var template = record
            if targetZoneID == nil,
               let base = targetSnapshot?.object(ofType: BigSyncRecordBaseline.self,
                    forPrimaryKey: syncedEntity.identifier) {
                if base.isComparisonInvalidated {
                    // Target disposition committed before the tracking cache may
                    // have been reset. An old encodedRecord is not recreation CAS
                    // authority, including after restart.
                    template = CKRecord(recordType: record.recordType, recordID: record.recordID)
                } else if base.namespace == recordRebaseContext?.namespace,
                          let systemFields = base.acceptedSystemFields {
                    template = try BigSyncRecordPayload.record(systemFields: systemFields)
                    guard template.recordID == record.recordID,
                          template.recordType == record.recordType,
                          template.recordChangeTag == base.serverChangeTag else {
                        throw BigSyncRecordRebaseError.inconsistentReceipt(syncedEntity.identifier)
                    }
                }
            }
            return try BigSyncRecordPayload.record(from: object, recordID: record.recordID,
                template: template, assetManager: forceDataTypeInsteadOfAsset ? nil : persistentAssetManager,
                assetWindow: assetWindow)
        }

        let skippedKeys: Set<String>
        if let skippable = object as? SyncSkippablePropertiesModel {
            skippedKeys = skippable.skipSyncingProperties() ?? []
        } else {
            skippedKeys = []
        }
        let defaultObject: Object? = skippedKeys.isEmpty ? nil : type(of: object).init()

        // Reject unrepresentable maps before building a record or staging
        // assets. The existing dictionary wire format cannot retain these keys.
        for property in object.objectSchema.properties where property.isMap && !skippedKeys.contains(property.name) {
            guard BigSyncStringIdentity.realmMapKeysAreUnambiguous(object[property.name]) else {
                throw RealmSwiftRemoteRecordDecodingError.malformedField(
                    recordName: syncedEntity.identifier, propertyName: property.name,
                    expected: "a scalar Realm map with canonically unique keys for upload")
            }
        }

        //        let changedKeys = (syncedEntity.changedKeys ?? "").components(separatedBy: ",")

        //        var parentKey: String?
        //        if let childObject = object as? ParentKey {
        //            parentKey = type(of: childObject).parentKey()
        //        }

        for property in object.objectSchema.properties {
            guard !cancelSync else { throw CancellationError() }
            func unsupportedProperty() -> RealmSwiftAdapterError {
                .unsupportedUploadProperty(
                    entityType: object.objectSchema.className,
                    propertyName: property.name
                )
            }

            //            if object.objectSchema.className == "HistoryRecord" && property.name == "content" && record.id == "6657C67E-95EC-479B-B5F5-9F7F44EAB1C5" {
            //                debugPrint(property)
            //            }
            if includeAllProperties || entityState == SyncedEntityState.new.rawValue || entityState == SyncedEntityState.changed.rawValue {
                if skippedKeys.contains(property.name) {
                    let defaultValue = defaultObject?[property.name]
                    if let ckValue = defaultValue as? CKRecordValue {
                        record[property.name] = ckValue
                    } else {
                        record[property.name] = nil
                    }
                    continue
                }

                if let recordProcessingDelegate = recordProcessingDelegate,
                   !recordProcessingDelegate.shouldProcessPropertyBeforeUpload(propertyName: property.name, object: object, record: record) {
                    continue
                }

                // Backlinks are derived Realm state, not an unsupported
                // authored collection. Delegates above retain their override.
                guard property.type != .linkingObjects else { continue }

                if property.type == .object, !property.isMap {
                    let value = object[property.name]
                    if property.isArray || property.isSet {
                        var names = [String]()
                        let supported = try Self.visitRelationshipNames(value, property: property) { name in
                            try Self.validateCloudKitRecordName(name)
                            names.append(name)
                            return true
                        }
                        guard supported else { throw unsupportedProperty() }
                        record[property.name] = names.isEmpty ? nil : names as CKRecordValue
                    } else if let value {
                        guard let target = value as? Object, let type = property.objectClassName,
                              let name = BigSyncRecordIdentity.rawRecordName(for: target, entityType: type) else {
                            throw unsupportedProperty()
                        }
                        try Self.validateCloudKitRecordName(name)
                        record[property.name] = name as CKRecordValue
                    } else {
                        record[property.name] = nil
                    }
                } else if property.isSet {
                    let value = object[property.name]
                    switch property.type {
                    case .int:
                        guard let set = value as? MutableSet<Int> else { throw unsupportedProperty() }
                        let array = Array(set)
                        record[property.name] = array.isEmpty ? nil : array as CKRecordValue
                    case .string:
                        guard let set = value as? MutableSet<String> else { throw unsupportedProperty() }
                        let array = Array(set)
                        record[property.name] = array.isEmpty ? nil : array as CKRecordValue
                    case .bool:
                        guard let set = value as? MutableSet<Bool> else { throw unsupportedProperty() }
                        let array = Array(set)
                        record[property.name] = array.isEmpty ? nil : array as CKRecordValue
                    case .float:
                        guard let set = value as? MutableSet<Float> else { throw unsupportedProperty() }
                        let array = Array(set)
                        record[property.name] = array.isEmpty ? nil : array as CKRecordValue
                    case .double:
                        guard let set = value as? MutableSet<Double> else { throw unsupportedProperty() }
                        let array = Array(set)
                        record[property.name] = array.isEmpty ? nil : array as CKRecordValue
                    case .data:
                        guard let set = value as? MutableSet<Data> else { throw unsupportedProperty() }
                        let array = Array(set)
                        record[property.name] = array.isEmpty ? nil : array as CKRecordValue
                    case .date:
                        guard let set = value as? MutableSet<Date> else { throw unsupportedProperty() }
                        let array = Array(set)
                        record[property.name] = array.isEmpty ? nil : array as CKRecordValue
                    case .UUID:
                        guard let set = value as? MutableSet<UUID> else { throw unsupportedProperty() }
                        let array = Array(set.map { $0.uuidString })
                        record[property.name] = array.isEmpty ? nil : array as CKRecordValue
                    default:
                        throw unsupportedProperty()
                    }
                } else if property.isMap {
                    // CloudKit rejects nested arrays and has no native dictionary
                    // value. A binary property list preserves supported Realm
                    // scalar map values in one CloudKit Data field.
                    let mapValue: [String: Any]?
                    switch property.type {
                    case .int:
                        mapValue = (object[property.name] as? Map<String, Int>).map { realmMap in
                            realmMap.reduce(into: [:]) { $0[$1.key] = $1.value }
                        }
                    case .string:
                        mapValue = (object[property.name] as? Map<String, String>).map { realmMap in
                            realmMap.reduce(into: [:]) { $0[$1.key] = $1.value }
                        }
                    case .bool:
                        mapValue = (object[property.name] as? Map<String, Bool>).map { realmMap in
                            realmMap.reduce(into: [:]) { $0[$1.key] = $1.value }
                        }
                    case .float:
                        mapValue = (object[property.name] as? Map<String, Float>).map { realmMap in
                            realmMap.reduce(into: [:]) { $0[$1.key] = $1.value }
                        }
                    case .double:
                        mapValue = (object[property.name] as? Map<String, Double>).map { realmMap in
                            realmMap.reduce(into: [:]) { $0[$1.key] = $1.value }
                        }
                    case .date:
                        mapValue = (object[property.name] as? Map<String, Date>).map { realmMap in
                            realmMap.reduce(into: [:]) { $0[$1.key] = $1.value }
                        }
                    case .data:
                        mapValue = (object[property.name] as? Map<String, Data>).map { realmMap in
                            realmMap.reduce(into: [:]) { $0[$1.key] = $1.value }
                        }
                    case .UUID:
                        mapValue = (object[property.name] as? Map<String, UUID>).map { realmMap in
                            realmMap.reduce(into: [:]) { $0[$1.key] = $1.value.uuidString }
                        }
                    default:
                        mapValue = nil
                    }
                    if let mapValue {
                        // Match Realm's other collection encodings: an empty
                        // collection is represented by an absent CloudKit
                        // field. Comparison and audit paths normalize a remote
                        // empty map to the same semantic value.
                        record[property.name] = mapValue.isEmpty
                            ? nil
                            : try encodedCloudKitMap(mapValue) as CKRecordValue
                    } else {
                        throw RealmSwiftRemoteRecordDecodingError.malformedField(
                            recordName: syncedEntity.identifier,
                            propertyName: property.name,
                            expected: "a supported scalar Realm map for upload"
                        )
                    }
                } else if property.isArray {
                    // Array handling forked from IceCream: https://github.com/caiyue1993/IceCream/blob/b29dfe81e41cc929c8191c3266189a7070cb5bc5/IceCream/Classes/CKRecordConvertible.swift
                    let value = object[property.name]
                    switch property.type {
                    case .int:
                        guard let list = value as? List<Int> else { throw unsupportedProperty() }
                        let array = Array(list)
                        record[property.name] = array.isEmpty ? nil : array as CKRecordValue
                    case .string:
                        let array: [String]
                        if let list = value as? List<String> {
                            array = Array(list)
                        } else if let list = value as? List<URL> {
                            array = list.map(\.absoluteString)
                        } else {
                            throw unsupportedProperty()
                        }
                        record[property.name] = array.isEmpty ? nil : array as CKRecordValue
                    case .bool:
                        guard let list = value as? List<Bool> else { throw unsupportedProperty() }
                        let array = Array(list)
                        record[property.name] = array.isEmpty ? nil : array as CKRecordValue
                    case .float:
                        guard let list = value as? List<Float> else { throw unsupportedProperty() }
                        let array = Array(list)
                        record[property.name] = array.isEmpty ? nil : array as CKRecordValue
                    case .double:
                        guard let list = value as? List<Double> else { throw unsupportedProperty() }
                        let array = Array(list)
                        record[property.name] = array.isEmpty ? nil : array as CKRecordValue
                    case .data:
                        guard let list = value as? List<Data> else { throw unsupportedProperty() }
                        let array = Array(list)
                        record[property.name] = array.isEmpty ? nil : array as CKRecordValue
                    case .date:
                        guard let list = value as? List<Date> else { throw unsupportedProperty() }
                        let array = Array(list)
                        record[property.name] = array.isEmpty ? nil : array as CKRecordValue
                    case .UUID:
                        guard let list = value as? List<UUID> else { throw unsupportedProperty() }
                        let array = Array(list.map { $0.uuidString })
                        record[property.name] = array.isEmpty ? nil : array as CKRecordValue
                    default:
                        throw unsupportedProperty()
                    }
                } else if (
                    property.type != PropertyType.linkingObjects &&
                    !(property.name == (objectClass.primaryKey() ?? objectClass.sharedSchema()?.primaryKeyProperty?.name)!)
                ) {
                    let value = object[property.name]
                    if property.type == PropertyType.data,
                       let data = value as? Data,
                       !forceDataTypeInsteadOfAsset {
                        let fileURL = try self.persistentAssetManager.store(
                            data: data,
                            forRecordID: syncedEntity.identifier,
                            propertyName: property.name
                        )
                        guard !cancelSync else { throw CancellationError() }

                        //                        logger.info("QSCloudKitSynchronizer >> Stored CKAsset data at \(fileURL) for \(property.name) of \(syncedEntity.identifier)")
                        let asset = CKAsset(fileURL: fileURL)
                        record[property.name] = asset
                    } else if value == nil {
                        record[property.name] = nil
                    } else if property.type == PropertyType.int,
                              usesStringEncodedIntegerTransport(
                                propertyName: property.name,
                                object: object
                              ) {
                        guard let number = value as? NSNumber else {
                            throw RealmSwiftAdapterError
                                .malformedStringEncodedInteger(
                                    entityType: object.objectSchema.className,
                                    propertyName: property.name
                                )
                        }
                        record[property.name] =
                            BigSyncStringEncodedIntegerCodec.encode(
                                number.int64Value
                            ) as CKRecordValue
                    } else if property.type == PropertyType.int,
                              let number = value as? NSNumber {
                        // Realm's dynamic accessor can bridge integer zero and
                        // one through a Boolean-shaped NSNumber. CloudKit then
                        // persists those fields as Bool, which is not an exact
                        // representation of the Realm schema and causes strict
                        // semantic validators to reject the downloaded record.
                        // Normalize from the authoritative schema type before
                        // handing the value to CKRecord.
                        record[property.name] = NSNumber(
                            value: number.int64Value
                        )
                    } else if property.type == PropertyType.UUID, let uuid = value as? UUID {
                        record[property.name] = uuid.uuidString as CKRecordValue
                    } else if let recordValue = value as? CKRecordValue {
                        record[property.name] = recordValue
                    } else {
                        // A successful upload would acknowledge the complete
                        // journal generation. Unsupported non-nil values must
                        // fail preparation, not masquerade as a remote clear.
                        throw unsupportedProperty()
                    }
                }

            }
        }

#if DEBUG
        if isDummyRecord {
            for property in object.objectSchema.properties {
                let isNil = record[property.name] == nil
                let isEmptyArrayOrSet = (property.isArray || property.isSet) && ((record[property.name] as? [Any])?.isEmpty ?? false)
                let isEmptyMap = property.isMap && ((record[property.name] as? [String: Any])?.isEmpty ?? false)
                if isNil || isEmptyArrayOrSet || isEmptyMap {
                    if property.isMap {
                        // Store dummy map as 2-tuple: ([keys], [values])
                        switch property.type {
                        case .int:
                            record[property.name] = try encodedCloudKitMap(["dummyKey": 0]) as CKRecordValue
                        case .string:
                            record[property.name] = try encodedCloudKitMap(["dummyKey": "dummy"]) as CKRecordValue
                        case .bool:
                            record[property.name] = try encodedCloudKitMap(["dummyKey": false]) as CKRecordValue
                        case .float:
                            record[property.name] = try encodedCloudKitMap(["dummyKey": Float(0.0)]) as CKRecordValue
                        case .double:
                            record[property.name] = try encodedCloudKitMap(["dummyKey": Double(0.0)]) as CKRecordValue
                        case .date:
                            record[property.name] = try encodedCloudKitMap(["dummyKey": Date()]) as CKRecordValue
                        case .UUID:
                            record[property.name] = try encodedCloudKitMap(["dummyKey": UUID().uuidString]) as CKRecordValue
                        default:
                            fatalError("Unaccounted for property \(property)")
                        }
                    } else if property.isArray || property.isSet {
                        switch property.type {
                        case .int:
                            record[property.name] = [0] as CKRecordValue
                        case .string:
                            record[property.name] = ["dummy"] as CKRecordValue
                        case .bool:
                            record[property.name] = [false] as CKRecordValue
                        case .float:
                            record[property.name] = [Float(0.0)] as CKRecordValue
                        case .double:
                            record[property.name] = [Double(0.0)] as CKRecordValue
                        case .date:
                            record[property.name] = [Date()] as CKRecordValue
                        case .UUID:
                            record[property.name] = [UUID().uuidString] as CKRecordValue
                        default:
                            fatalError("Unaccounted for property \(property)")
                        }
                    } else {
                        switch property.type {
                        case .string:
                            record[property.name] = "dummy" as CKRecordValue
                        case .int:
                            record[property.name] = 0 as CKRecordValue
                        case .bool:
                            record[property.name] = false as CKRecordValue
                        case .date:
                            record[property.name] = Date() as CKRecordValue
                        case .float:
                            record[property.name] = Float(0.0) as CKRecordValue
                        case .double:
                            record[property.name] = Double(0.0) as CKRecordValue
                        case .data:
                            let dummyData = "dummy".data(using: .utf8)!
                            let fileURL = try self.persistentAssetManager.store(
                                data: dummyData,
                                forRecordID: "Dummy.123",
                                propertyName: property.name
                            )
                            let asset = CKAsset(fileURL: fileURL)
                            record[property.name] = asset
                        case .UUID:
                            record[property.name] = UUID().uuidString as CKRecordValue
                        default:
                            fatalError("Unaccounted for property \(property)")
                        }
                    }
                }
            }
        }
#endif

        //        debugPrint("# TO UPLOAD:", record.debugDescription)
        return record
    }

    /// Deletes soft-deleted objects.
    @BigSyncBackgroundActor
    public func cleanUp() async throws {
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        guard let realmProvider,
              let persistenceRealm = realmProvider.persistenceRealm else {
            logger.warning("QSCloudKitSynchronizer >> Cleanup requested before Realm setup completed")
            return
        }

        // One frozen selection prevents deletion from shifting the next page.
        // Never suspend a native Realm enumerator or trust the selection as
        // authority to delete either a target or its tracking row.
        let selection = committedRealmReadSnapshot(in: persistenceRealm)
        let deleted = selection.objects(SyncedEntity.self)
            .where { $0.state == SyncedEntityState.deletedRemotely.rawValue }
        let count = deleted.count
        let pageSize = 256
        for start in stride(from: 0, to: max(1, count), by: pageSize) {
            try validateOwner()
            let page = (start..<min(count, start + pageSize)).compactMap { index -> RemoteDeletionSnapshot? in
                let entity = deleted[index]
                guard !excludedClassNames.contains(entity.entityType) else { return nil }
                let prefix = entity.entityType + "."
                guard entity.identifier.hasPrefix(prefix) else { return nil }
                return RemoteDeletionSnapshot(recordName: entity.identifier, entityType: entity.entityType,
                    objectIdentifier: String(entity.identifier.dropFirst(prefix.count)))
            }
            try await cleanUpPage(page, removeOrphans: start == 0, realmProvider: realmProvider,
                                  persistenceRealm: persistenceRealm, validateOwner: validateOwner)
            try validateOwner()
        }
    }

    @BigSyncBackgroundActor
    private func cleanUpPage(
        _ remotelyDeleted: [RemoteDeletionSnapshot], removeOrphans: Bool,
        realmProvider: RealmProvider, persistenceRealm: Realm,
        validateOwner: @BigSyncBackgroundActor @Sendable () throws -> Void
    ) async throws {
        let deletionsByRealm = Dictionary(grouping: remotelyDeleted) { deletion in
            realmProvider.targetReaderRealmPerSchemaName[deletion.entityType]
                .map { BigSyncRealmConfiguration.facts(for: $0).identity }
        }
        var committedRecordNames = Set<String>()

        for (realmIdentity, deletions) in deletionsByRealm {
            guard realmIdentity != nil,
                  let targetRealm = deletions.lazy.compactMap({
                      realmProvider.targetReaderRealmPerSchemaName[$0.entityType]
                  }).first else {
                continue
            }
#if DEBUG
            try await _testBeforeCleanupTargetWrite?()
#endif
            try await writeTargetRealmPreservingEvidenceCache(targetRealm) {
                let committedTracking = committedRealmReadSnapshot(in: persistenceRealm)
                try validateOwner()
                for deletion in deletions {
                    try Task.checkCancellation()
                    try validateOwner()
                    guard committedTracking.object(
                        ofType: SyncedEntity.self,
                        forPrimaryKey: deletion.recordName
                    )?.entityState == .deletedRemotely else {
                        continue
                    }
                    if BigSyncRealmConfiguration.facts(for: targetRealm).hasJournal,
                       targetRealm.object(
                        ofType: BigSyncPendingMutation.self,
                        forPrimaryKey: deletion.recordName
                    ) != nil {
                        continue
                    }
                    guard let objectClass = realmObjectClass(
                        name: deletion.entityType
                    ), let identifier = getObjectIdentifier(
                            stringObjectId: deletion.objectIdentifier,
                            entityType: deletion.entityType
                          ) else {
                        continue
                    }
                    guard let object = targetRealm.object(
                        ofType: objectClass,
                        forPrimaryKey: identifier
                    ) else {
                        committedRecordNames.insert(deletion.recordName)
                        continue
                    }
                    guard objectIsEligibleForActiveAccount(
                        object, entityType: deletion.entityType
                    ) else { continue }
                    if let softDeletable = object as? SoftDeletable,
                       !softDeletable.isDeleted {
                        continue
                    }
                    if let syncable = object as? any SyncableBase,
                       syncable.needsSyncToAppServer {
                        continue
                    }
                    // A legacy device can still physically delete a note. Only
                    // that confirmed disappearance reaches deletedRemotely.
                    guard !BigSyncRecordLifecycle.retainsTombstone(objectClass)
                            || BigSyncRecordLifecycle.usesVersionedNoteDeletion(objectClass) else { continue }
                    BigSyncInboundReplacementFence.willReplace(deletion.recordName, in: targetRealm)
                    targetRealm.delete(object)
                    committedRecordNames.insert(deletion.recordName)
                }
                try validateOwner()
            }
        }

#if DEBUG
        try await _testBeforeCleanupTrackingWrite?()
#endif
        try validateOwner()
        if committedRecordNames.isEmpty {
            guard removeOrphans, committedRealmReadSnapshot(in: persistenceRealm)
                .objects(PendingRelationship.self).filter("forSyncedEntity == nil").first != nil else { return }
        }
        try await persistenceRealm.asyncWritePreservingOwnership {
            try validateOwner()
            var entitiesToDelete = [SyncedEntity]()
            for recordName in committedRecordNames {
                try Task.checkCancellation()
                try validateOwner()
                if let entity = persistenceRealm.object(
                    ofType: SyncedEntity.self,
                    forPrimaryKey: recordName
                ), entity.entityState == .deletedRemotely,
                   entity.pendingGeneration == nil {
                    entitiesToDelete.append(entity)
                }
            }

            let relationships = persistenceRealm.objects(PendingRelationship.self)
            if removeOrphans {
                persistenceRealm.delete(relationships.filter("forSyncedEntity == nil"))
            }
            if !entitiesToDelete.isEmpty {
                persistenceRealm.delete(relationships.filter("forSyncedEntity.identifier IN %@",
                                                            entitiesToDelete.map(\.identifier)))
            }
            persistenceRealm.delete(entitiesToDelete)
            try validateOwner()
        }
        try validateOwner()
    }

}
