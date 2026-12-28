//
//  RealmSwiftAdapter+ModelAdapter.swift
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
    // MARK: - QSModelAdapter

    @BigSyncBackgroundActor
    public func validateAuthoritativeOwnUploadRecords(
        _ records: [CKRecord]
    ) async throws -> [InboundLiveResult] {
        // Setup can legitimately publish a provider. Preserve scalar ownership
        // before that await, then keep the resulting provider for this operation.
        let setupGeneration = cancellationGeneration
        let setupAccount = activeAccountScopeIdentifier
        let setupBinding = activeReplicaBindingGenerationIdentifier
        let setupContext = recordRebaseContext
        let setupContainer = activeContainerIdentifier
        let setupDatabaseScope = activeDatabaseScopeRawValue
        func validateSetupOwner() throws {
            try Task.checkCancellation()
            guard !cancelSync,
                  cancellationGeneration == setupGeneration,
                  activeAccountScopeIdentifier == setupAccount,
                  activeReplicaBindingGenerationIdentifier == setupBinding,
                  recordRebaseContext == setupContext,
                  activeContainerIdentifier == setupContainer,
                  activeDatabaseScopeRawValue == setupDatabaseScope else {
                throw CancellationError()
            }
        }
        try validateSetupOwner()
        try await ensureSetup()
        try validateSetupOwner()
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        guard let realmProvider,
              let persistenceRealm = realmProvider.persistenceRealm else {
            throw RealmSwiftAdapterError.setupUnavailable
        }
        guard !records.isEmpty else { return [] }

        let importRunIdentifier = UUID().uuidString
        var dispositionsByRecordName = [String: InboundLiveDisposition]()
        var semanticQuarantines = [BigSyncInboundSemanticQuarantine]()
        var priorIdentityObservations = [String: [InboundIdentityQuarantineEvidence.Observation]]()

        for chunk in records.chunks(ofCount: 200) {
            var readerRealmsForChunk = [String: Realm]()
            for recordType in Set(chunk.map(\.recordType)) {
                guard let realm = realmProvider
                    .targetReaderRealmPerSchemaName[recordType] else { continue }
                readerRealmsForChunk[
                    BigSyncRealmConfiguration.facts(for: realm).identity
                ] = realm
            }
            for targetReaderRealm in readerRealmsForChunk.values {
                await refreshTargetRealmPreservingEvidenceCache(targetReaderRealm)
                try validateOwner()
            }

            let identityRecordNames = chunk.compactMap { record in
                realmObjectClass(name: record.recordType) is BigSyncInboundSemanticIdentityValidating.Type
                    ? record.recordID.recordName : nil
            }
            if !identityRecordNames.isEmpty {
                let trackingSnapshot = committedRealmReadSnapshot(in: persistenceRealm)
                priorIdentityObservations.merge(
                    unreceiptedIdentityObservations(for: identityRecordNames, in: trackingSnapshot)
                ) { current, _ in current }
            }

            for record in chunk {
                try validateOwner()
                guard !excludedClassNames.contains(record.recordType) else {
                    dispositionsByRecordName[record.recordID.recordName] =
                        .ignoredExplicitAuthority
                    continue
                }
                try validateInboundAccountScope(record)
                guard let objectClass = realmObjectClass(
                    name: record.recordType
                ) else {
                    dispositionsByRecordName[record.recordID.recordName] =
                        .ignoredExplicitAuthority
                    continue
                }

                let recordValidatingType = objectClass as?
                    BigSyncInboundSemanticRecordValidating.Type
                let replacementValidatingType = objectClass as?
                    BigSyncInboundSemanticReplacementValidating.Type
                if objectClass is BigSyncInboundSemanticIdentityValidating.Type,
                   record.recordID.zoneID != recordZoneID {
                    throw BigSyncRecordRebaseError.inconsistentReceipt(record.recordID.recordName)
                }
                guard recordValidatingType != nil
                        || replacementValidatingType != nil else {
                    dispositionsByRecordName[record.recordID.recordName] =
                        .ignoredExplicitAuthority
                    continue
                }
                let semanticScopeIdentifier = recordValidatingType?
                    .inboundSemanticQuarantineScopeIdentifier(record)

                do {
                    try recordValidatingType?
                        .validateInboundSemanticRecord(record)
                    if replacementValidatingType != nil {
                        guard let objectIdentifier = getObjectIdentifier(
                            recordName: record.recordID.recordName,
                            entityType: record.recordType
                        ) else {
                            throw RealmSwiftAdapterError
                                .malformedRecordIdentifier(
                                    recordName: record.recordID.recordName,
                                    entityType: record.recordType
                                )
                        }
                        let targetSnapshot = realmProvider
                            .targetReaderRealmPerSchemaName[record.recordType].map {
                                committedRealmReadSnapshot(in: $0)
                            }
                        try validateOwner()
                        let existingObject = targetSnapshot?.object(
                            ofType: objectClass, forPrimaryKey: objectIdentifier)
                        let pendingGeneration = targetSnapshot?.object(
                            ofType: BigSyncPendingMutation.self,
                            forPrimaryKey: record.recordID.recordName)?.generation
                        _ = try self.semanticReplacementDisposition(
                            for: record,
                            objectClass: objectClass,
                            existingObject: existingObject,
                            pendingGeneration: pendingGeneration
                        )
                    }
                    try validateOwner()
                    dispositionsByRecordName[record.recordID.recordName] =
                        .validatedAuthoritativeOwnUpload
                } catch {
                    try validateOwner()
                    try BigSyncInboundValidationErrors.rethrowNonSemantic(error)
                    let quarantine = try inboundSemanticQuarantine(
                        for: record,
                        error: error,
                        semanticScopeIdentifier: semanticScopeIdentifier,
                        importRunIdentifier: importRunIdentifier
                    )
                    semanticQuarantines.append(quarantine)
                    dispositionsByRecordName[record.recordID.recordName] =
                        .quarantined(lineageID: quarantine.lineageID)
                    logger.error(
                        "QSCloudKitSynchronizer >> Quarantined malformed authoritative own-upload echo \(record.recordID.recordName): \(String(describing: error))"
                    )
                }
            }
        }

        if !semanticQuarantines.isEmpty {
#if DEBUG
            try await _testBeforeAuthoritativeOwnUploadQuarantineWrite?()
#endif
            try await persistenceRealm.asyncWritePreservingOwnership {
                try validateOwner()
                for quarantine in semanticQuarantines {
                    try validateOwner()
                    persistenceRealm.add(quarantine, update: .modified)
                }
                try validateOwner()
            }
            try validateOwner()
        }
        try validateOwner()
        return records.enumerated().map { ordinal, record in
            inboundLiveResult(
                for: record, ordinal: ordinal,
                disposition: dispositionsByRecordName[record.recordID.recordName] ?? .ignoredExplicitAuthority,
                importRunIdentifier: importRunIdentifier,
                priorObservations: priorIdentityObservations[record.recordID.recordName] ?? []
            )
        }
    }

    nonisolated func semanticReplacementDisposition(
        for record: CKRecord,
        objectClass: Object.Type,
        existingObject: Object?,
        pendingGeneration: String?
    ) throws -> BigSyncInboundSemanticReplacementDisposition {
        guard let validatingType = objectClass as?
                BigSyncInboundSemanticReplacementValidating.Type else {
            return .applyIncomingRecord
        }
        do {
            return try validatingType.inboundSemanticReplacementDisposition(
                record, existingObject: existingObject
            )
        } catch {
            try BigSyncInboundValidationErrors.rethrowNonSemantic(error)
            guard !(objectClass is BigSyncInboundSemanticIdentityValidating.Type),
                  pendingGeneration != nil, let existingObject,
                  let predecessorType = objectClass as?
                    BigSyncInboundPendingSemanticReplacementValidating.Type
            else { throw error }
            try predecessorType.validateInboundSemanticPredecessorOfPendingMutation(
                record, existingObject: existingObject
            )
            // Only the current server metadata is admitted. The final target
            // transaction must still match the selected pending generation;
            // its ordinary journal fence preserves the working value.
            return .applyIncomingRecord
        }
    }

    @BigSyncBackgroundActor
    private var isRestoringBackupServerSnapshot: Bool {
        guard let persistenceRealm = realmProvider?.persistenceRealm else {
            return false
        }
        // This grants authority to replace retained local values. A different
        // writer's provisional bootstrap/completion marker cannot grant or
        // suppress that authority after its transaction rolls back.
        let snapshot = committedRealmReadSnapshot(in: persistenceRealm)
        guard let state = snapshot.object(
            ofType: RebuildProvenanceState.self,
            forPrimaryKey: RebuildProvenanceState.primaryKeyValue
        ) else { return false }
        return state.isActive && state.serverBootstrapStarted
            && state.accountScopeIdentifier == activeAccountScopeIdentifier
            && changeFeedResetMode(for: state) == .backupRestore
    }

    @BigSyncBackgroundActor
    public func saveChanges(
        in records: [CKRecord],
        forceSave: Bool
    ) async throws -> [InboundLiveResult] {
        // Selection, target writes and tracking publication belong to the
        // attempt that selected them, even after a successor clears cancellation.
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        guard let realmProvider = realmProvider else {
            throw RealmSwiftAdapterError.setupUnavailable
        }
        guard !records.isEmpty else { return [] }

        // A retained backup value is not fresh user intent. Apply validated
        // server values without allowing the ordinary timestamp fallback to
        // recreate the copied outbox we deliberately retired. Genuine
        // post-restore journals remain protected by the final write fence.
        let acceptsServerSnapshot = isRestoringBackupServerSnapshot
        let comparisonContext = recordRebaseContext

        //        debugPrint("# To save from icloud:", records.map { $0.recordID.recordName })
        var recordsToSave: [(
            record: CKRecord,
            objectClass: RealmSwift.Object.Type,
            objectIdentifier: Any,
            syncedEntityID: String,
            syncedEntityState: SyncedEntityState,
            entityType: String,
            expectedMutationGeneration: String?,
            expectedModifiedAt: Date?,
            expectedExplicitlyModifiedAt: Date?,
            semanticReplacementDisposition:
                BigSyncInboundSemanticReplacementDisposition
        )] = []
        var syncedEntitiesToCreate = [String: SyncedEntity]()
        var semanticQuarantines = [BigSyncInboundSemanticQuarantine]()
        var dispositionsByRecordName = [String: InboundLiveDisposition]()
        var changedModelNames = Set<String>()
        var recordsWithDeferredRelationships = Set<String>()
        var priorIdentityObservations = [String: [InboundIdentityQuarantineEvidence.Observation]]()
        let importRunIdentifier = UUID().uuidString
        try validateOwner()

        for chunk in records.chunks(ofCount: 200) {
            var readerRealmsForChunk = [String: Realm]()
            for recordType in Set(chunk.map(\.recordType)) {
                guard let realm = realmProvider
                    .targetReaderRealmPerSchemaName[recordType] else { continue }
                readerRealmsForChunk[
                    BigSyncRealmConfiguration.facts(for: realm).identity
                ] = realm
            }
            for targetReaderRealm in readerRealmsForChunk.values {
                await refreshTargetRealmPreservingEvidenceCache(targetReaderRealm)
                try validateOwner()
            }
            guard let persistenceRealm = realmProvider.persistenceRealm else {
                throw RealmSwiftAdapterError.setupUnavailable
            }
            // Tracking state can suppress target admission entirely. Capture
            // one committed snapshot per chunk rather than refreshing/freezing
            // on every single record in the read-only loop.
            let trackingSnapshot = committedRealmReadSnapshot(in: persistenceRealm)
            let identityRecordNames = chunk.compactMap { record in
                realmObjectClass(name: record.recordType) is BigSyncInboundSemanticIdentityValidating.Type
                    ? record.recordID.recordName : nil
            }
            priorIdentityObservations.merge(
                unreceiptedIdentityObservations(for: identityRecordNames, in: trackingSnapshot)
            ) { current, _ in current }
            var remoteRecreationClaims = Set<String>()
            for record in chunk {
                try validateOwner()
                // Exclusions define ownership in both directions. Records for
                // AppSync-owned models must never be imported merely because a
                // stale or older client left them in this CloudKit zone.
                guard !excludedClassNames.contains(record.recordType) else {
                    dispositionsByRecordName[record.recordID.recordName] =
                        .ignoredExplicitAuthority
                    continue
                }
                try validateInboundAccountScope(record)

                guard let objectClass = realmObjectClass(
                    name: record.recordType
                ) else {
                    dispositionsByRecordName[record.recordID.recordName] =
                        .ignoredExplicitAuthority
                    continue
                }
                let validatesIdentity = objectClass is BigSyncInboundSemanticIdentityValidating.Type
                if validatesIdentity, record.recordID.zoneID != recordZoneID {
                    throw BigSyncRecordRebaseError.inconsistentReceipt(record.recordID.recordName)
                }
                if objectClass is BigSyncRecordContractProviding.Type {
                    guard recordRebaseContext != nil,
                          let target = realmProvider.targetReaderRealmPerSchemaName[record.recordType] else {
                        throw BigSyncRecordContractError.invalidDeclaration(record.recordType)
                    }
                    try requireRecordEvidenceSchema(in: target, entityType: record.recordType)
                }
                let semanticScopeIdentifier = (objectClass as?
                    BigSyncInboundSemanticRecordValidating.Type)?
                    .inboundSemanticQuarantineScopeIdentifier(record)
                if let declaration = objectClass as? BigSyncRecordContractProviding.Type {
                    try declaration.bigSyncRecordContract.incomingRepresentation
                        .validatePresence(in: record, for: objectClass.init())
                }
                if let validatingType = objectClass as?
                    BigSyncInboundSemanticRecordValidating.Type {
                    do {
                        try validatingType.validateInboundSemanticRecord(
                            record
                        )
                    } catch {
                        try BigSyncInboundValidationErrors.rethrowNonSemantic(error)
                        let quarantine = try inboundSemanticQuarantine(
                            for: record,
                            error: error,
                            semanticScopeIdentifier:
                                semanticScopeIdentifier,
                            importRunIdentifier: importRunIdentifier
                        )
                        semanticQuarantines.append(quarantine)
                        dispositionsByRecordName[
                            record.recordID.recordName
                        ] = .quarantined(
                            lineageID: quarantine.lineageID
                        )
                        logger.error(
                            "QSCloudKitSynchronizer >> Quarantined malformed \(record.recordType) record \(record.recordID.recordName): \(String(describing: error))"
                        )
                        continue
                    }
                }

                try validateOwner()
                var syncedEntity: SyncedEntity? = Self.getSyncedEntity(
                    objectIdentifier: record.recordID.recordName, realm: trackingSnapshot)
                if syncedEntity == nil {
                    let newSyncedEntity = SyncedEntity(entityType: record.recordType, identifier: record.recordID.recordName, state: SyncedEntityState.synced.rawValue)
                    syncedEntitiesToCreate[newSyncedEntity.identifier] = newSyncedEntity
                    syncedEntity = newSyncedEntity
                }
                // Redelivery must finish persistence publication even when the
                // target object already matches. CloudKit change tags identify
                // the system-field version; synthetic records without one are
                // conservatively finalized again.
                let cachedChangeTag = (syncedEntity.flatMap {
                    getRecord(for: $0)
                })?.recordChangeTag
                let requiresSystemFieldPersistence =
                    syncedEntity?.encodedRecord == nil
                    || record.recordChangeTag == nil
                    || cachedChangeTag != record.recordChangeTag
                try validateOwner()

                if let syncedEntity {
                    // Forwarding is bookkeeping, not a lifecycle decision.
                    // Declared lifetime models must reach the same final target-
                    // transaction comparison before and after deletion forwarding.
                    let reconsidersDeletion = try shouldRebaseTrackedDeletion(syncedEntity)
                    let preservesTrackedDeletion = syncedEntity.entityState == .deletedLocally && !reconsidersDeletion
                    if (!preservesTrackedDeletion || validatesIdentity)
                        && syncedEntity.entityType != "CKShare" {
                        if syncedEntity.entityState == .deletedRemotely {
                            // Claim this identity durably before the next
                            // suspension. Cleanup ignores the claimed state,
                            // while redelivery still treats it as recreation.
                            remoteRecreationClaims.insert(
                                syncedEntity.identifier
                            )
                        }
                        guard syncedEntity.entityType == record.recordType,
                              let objectIdentifier = getObjectIdentifier(
                                for: syncedEntity
                              ) else {
                            throw RealmSwiftAdapterError
                                .malformedRecordIdentifier(
                                    recordName: record.recordID.recordName,
                                    entityType: record.recordType
                                )
                        }
                        try validateOwner()

                        let targetReaderRealm = realmProvider
                            .targetReaderRealmPerSchemaName[objectClass.className()]
                        let targetSnapshot = targetReaderRealm.map {
                            committedRealmReadSnapshot(in: $0)
                        }
                        try validateOwner()
                        let expectedMutationGeneration: String?
                        if targetReaderRealm?.schema.objectSchema.contains(where: {
                            $0.className == BigSyncPendingMutation.className()
                        }) == true {
                            expectedMutationGeneration = targetSnapshot?.object(
                                ofType: BigSyncPendingMutation.self,
                                forPrimaryKey: syncedEntity.identifier
                            )?.generation
                        } else {
                            expectedMutationGeneration = nil
                        }
                        let existingObject = targetSnapshot?.object(
                            ofType: objectClass,
                            forPrimaryKey: objectIdentifier
                        )
                        let semanticReplacementDisposition:
                            BigSyncInboundSemanticReplacementDisposition
                        if objectClass is
                            BigSyncInboundSemanticReplacementValidating.Type {
                            do {
                                if validatesIdentity, preservesTrackedDeletion,
                                   existingObject == nil || expectedMutationGeneration == nil {
                                    throw BigSyncPendingDeletionIdentityUnavailable()
                                }
                                semanticReplacementDisposition =
                                    try self.semanticReplacementDisposition(
                                        for: record,
                                        objectClass: objectClass,
                                        existingObject: existingObject,
                                        pendingGeneration: expectedMutationGeneration
                                    )
                            } catch {
                                try BigSyncInboundValidationErrors.rethrowNonSemantic(error)
                                let quarantine = try inboundSemanticQuarantine(
                                    for: record,
                                    error: error,
                                    semanticScopeIdentifier:
                                        semanticScopeIdentifier,
                                    importRunIdentifier:
                                        importRunIdentifier
                                )
                                semanticQuarantines.append(quarantine)
                                dispositionsByRecordName[
                                    record.recordID.recordName
                                ] = .quarantined(
                                    lineageID: quarantine.lineageID
                                )
                                syncedEntitiesToCreate[
                                    record.recordID.recordName
                                ] = nil
                                logger.error(
                                    "QSCloudKitSynchronizer >> Quarantined immutable collision for \(record.recordType) record \(record.recordID.recordName): \(String(describing: error))"
                                )
                                continue
                            }
                        } else {
                            semanticReplacementDisposition =
                                .applyIncomingRecord
                        }
                        if preservesTrackedDeletion {
                            dispositionsByRecordName[syncedEntity.identifier] = .preservedPendingLocal(
                                generation: syncedEntity.pendingGeneration ?? ""
                            )
                            continue
                        }
                        let expectedModifiedAt =
                            (existingObject as? ChangeMetadataRecordable)?
                                .modifiedAt
                        let expectedExplicitlyModifiedAt =
                            (existingObject as? ChangeMetadataRecordable)?
                                .explicitlyModifiedAt
                        let recordToSave = (
                            record,
                            objectClass,
                            objectIdentifier,
                            syncedEntity.identifier,
                            syncedEntity.entityState,
                            syncedEntity.entityType,
                            expectedMutationGeneration,
                            expectedModifiedAt,
                            expectedExplicitlyModifiedAt,
                            semanticReplacementDisposition
                        )
                        try validateOwner()

                        guard let object = existingObject else {
                            recordsToSave.append(recordToSave)
                            continue
                        }
                        try validateOwner()

                        if objectClass is BigSyncRecordContractProviding.Type
                            || forceSave || requiresSystemFieldPersistence || hasChanges(record: record, object: object) {
                            recordsToSave.append(recordToSave)
                            //                        } else {
                            //                            debugPrint("!! no Changes found with object", record.recordID.recordName)
                        }
                        if dispositionsByRecordName[
                            record.recordID.recordName
                        ] == nil {
                            if let generation = expectedMutationGeneration {
                                dispositionsByRecordName[
                                    record.recordID.recordName
                                ] = .preservedPendingLocal(
                                    generation: generation
                                )
                            } else if semanticReplacementDisposition
                                        == .preserveExistingObject {
                                dispositionsByRecordName[
                                    record.recordID.recordName
                                ] = .preservedImmutable
                            } else {
                                dispositionsByRecordName[
                                    record.recordID.recordName
                                ] = .unchanged
                            }
                        }
                    } else if syncedEntity.entityState == .deletedLocally {
                        dispositionsByRecordName[
                            record.recordID.recordName
                        ] = .preservedPendingLocal(
                            generation: syncedEntity.pendingGeneration ?? ""
                        )
                    } else {
                        dispositionsByRecordName[
                            record.recordID.recordName
                        ] = .ignoredExplicitAuthority
                    }
                } else {
                    throw RealmSwiftAdapterError.unknownInboundEntityType(
                        record.recordType
                    )
                }
            }

            if !remoteRecreationClaims.isEmpty,
               let persistenceRealm = realmProvider.persistenceRealm {
                try await persistenceRealm.asyncWritePreservingOwnership {
                    try validateOwner()
                    for recordName in remoteRecreationClaims {
                        guard let entity = persistenceRealm.object(
                            ofType: SyncedEntity.self,
                            forPrimaryKey: recordName
                        ), entity.entityState == .deletedRemotely else {
                            continue
                        }
                        entity.state = SyncedEntityState
                            .recreatingRemotely.rawValue
                    }
                    try validateOwner()
                }
                try validateOwner()
            }

            try validateOwner()
            await Task.yield()
            try validateOwner()
        }

        if !semanticQuarantines.isEmpty,
           let persistenceRealm = realmProvider.persistenceRealm {
            try await persistenceRealm.asyncWritePreservingOwnership {
                try validateOwner()
                for quarantine in semanticQuarantines {
                    try validateOwner()
                    persistenceRealm.add(quarantine, update: .modified)
                }
                try validateOwner()
            }
            try validateOwner()
        }

        if !recordsToSave.isEmpty {
            for chunk in recordsToSave.chunks(ofCount: 100) {
                try validateOwner()

#if DEBUG
                let fetchedModifiedAts = chunk.compactMap { item -> (String, Date)? in
                    guard let modifiedAt = item.record["modifiedAt"] as? Date else {
                        return nil
                    }
                    return (item.syncedEntityID, modifiedAt)
                }
                for (syncedEntityID, modifiedAt) in fetchedModifiedAts {
                    recentlyFetchedRecordModifiedAts[syncedEntityID] = modifiedAt
                }

#endif
                let safeChunk = chunk.map {
                    RemoteRecordWriteCandidate(
                        record: $0.record,
                        objectType: $0.objectClass,
                        objectIdentifier: $0.objectIdentifier as any Sendable,
                        syncedEntityID: $0.syncedEntityID,
                        syncedEntityState: $0.syncedEntityState,
                        entityType: $0.entityType,
                        expectedMutationGeneration: $0.expectedMutationGeneration,
                        expectedModifiedAt: $0.expectedModifiedAt,
                        expectedExplicitlyModifiedAt: $0.expectedExplicitlyModifiedAt,
                        semanticReplacementDisposition:
                            $0.semanticReplacementDisposition
                    )
                }
                // Encode and compress CloudKit system metadata before any
                // Realm transaction admits its writer lock.
                let encodedSystemFields = try safeChunk.map {
                    try encodedRecord($0.record, onlySystemFields: true)
                }
                do {
#if DEBUG
                    try await _testBeforeImportedRecordTargetWrite?()
#endif
                    // Keep target admission on the adapter's Realm owner so
                    // validation and mutation share a synchronous boundary.
                    let importResult =
                        try await { @BigSyncBackgroundActor () async throws
                            -> (
                                relationships: [PendingRelationshipRequest],
                                appliedRecordNames: Set<String>,
                                changedModelNames: Set<String>,
                                preservedDispositionsByRecordName:
                                    [String: InboundLiveDisposition],
                                retiredPendingGenerations: [String: String],
                                identityQuarantines: [BigSyncInboundSemanticQuarantine]
                            ) in
                            try validateOwner()
                            var relationshipRequests =
                                [PendingRelationshipRequest]()
                            var appliedRecordNames = Set<String>()
                            var changedModelNames = Set<String>()
                            var preservedDispositionsByRecordName =
                                [String: InboundLiveDisposition]()
                            var retiredPendingGenerations = [String: String]()
                            var identityQuarantines = [BigSyncInboundSemanticQuarantine]()
                            guard realmProvider.targetReaderRealms != nil else {
                                return ([], [], [], [:], [:], [])
                            }
                            var candidatesByRealm = [
                                String: (
                                    realm: Realm,
                                    candidates: [RemoteRecordWriteCandidate]
                                )
                            ]()
                            // `Realm` is a value wrapper, so cache by the
                            // schema key that selected this target Realm.
                            // Each schema maps to one target Realm for
                            // the lifetime of this provider.
                            var realmIdentityBySchemaName = [String: String]()
                            for candidate in safeChunk {
                                guard let targetReaderRealm = realmProvider
                                    .targetReaderRealmPerSchemaName[
                                        candidate.objectType.className()
                                    ] else { continue }
                                let schemaName = candidate.objectType.className()
                                let realmIdentity: String
                                if let cachedIdentity = realmIdentityBySchemaName[
                                    schemaName
                                ] {
                                    realmIdentity = cachedIdentity
                                } else {
                                    let resolvedIdentity =
                                        BigSyncRealmConfiguration.facts(for: targetReaderRealm).identity
                                    realmIdentityBySchemaName[schemaName] =
                                        resolvedIdentity
                                    realmIdentity = resolvedIdentity
                                }
                                candidatesByRealm[
                                    realmIdentity,
                                    default: (targetReaderRealm, [])
                                ].candidates.append(candidate)
                            }

                            for group in candidatesByRealm.values {
                                let targetReaderRealm = group.realm
                                try validateOwner()
                                await self.refreshTargetRealmPreservingEvidenceCache(targetReaderRealm)
                                try validateOwner()

                                try await self.writeTargetRealmPreservingEvidenceCache(targetReaderRealm) { [weak self] in
                                    try validateOwner()
                                    guard let self else { return }
                                    try validateOwner()
                                    for candidate in group.candidates {
                                        try validateOwner()

                                        var object = targetReaderRealm.object(
                                            ofType: candidate.objectType,
                                            forPrimaryKey: candidate.objectIdentifier
                                        )
                                        let currentMutationGeneration: String?
                                        if targetReaderRealm.schema.objectSchema.contains(where: {
                                            $0.className == BigSyncPendingMutation.className()
                                        }) {
                                            currentMutationGeneration = targetReaderRealm.object(
                                                ofType: BigSyncPendingMutation.self,
                                                forPrimaryKey: candidate.syncedEntityID
                                            )?.generation
                                        } else {
                                            currentMutationGeneration = nil
                                        }
                                        let currentModifiedAt =
                                            (object as? ChangeMetadataRecordable)?
                                                .modifiedAt
                                        let currentExplicitlyModifiedAt =
                                            (object as? ChangeMetadataRecordable)?
                                                .explicitlyModifiedAt
                                        // Whole-record ordering must be recomputed inside
                                        // the physical write, including a newer local edit
                                        // committed after selection. No field merge or clock
                                        // is involved in these model-owned dispositions.
                                        let replacementDisposition: BigSyncInboundSemanticReplacementDisposition
                                        if let identityType = candidate.objectType as? BigSyncInboundSemanticIdentityValidating.Type {
                                            do {
                                                replacementDisposition = try identityType.inboundSemanticReplacementDisposition(
                                                    candidate.record, existingObject: object
                                                )
                                            } catch {
                                                try BigSyncInboundValidationErrors.rethrowNonSemantic(error)
                                                let quarantine = try self.inboundSemanticQuarantine(
                                                    for: candidate.record,
                                                    error: error,
                                                    semanticScopeIdentifier: identityType.inboundSemanticQuarantineScopeIdentifier(candidate.record),
                                                    importRunIdentifier: importRunIdentifier
                                                )
                                                identityQuarantines.append(quarantine)
                                                preservedDispositionsByRecordName[candidate.syncedEntityID] = .quarantined(lineageID: quarantine.lineageID)
                                                continue
                                            }
                                        } else if candidate.semanticReplacementDisposition == .preferIncomingRecord
                                            || candidate.semanticReplacementDisposition == .preferExistingObject {
                                            replacementDisposition = try self.semanticReplacementDisposition(
                                                for: candidate.record,
                                                objectClass: candidate.objectType,
                                                existingObject: object,
                                                pendingGeneration: currentMutationGeneration)
                                        } else {
                                            // Existing immutable/predecessor admission remains
                                            // bound to the selected journal generation below.
                                            replacementDisposition = candidate.semanticReplacementDisposition
                                        }
                                        let selectsWholeRecord = replacementDisposition == .preferIncomingRecord
                                            || replacementDisposition == .preferExistingObject
                                        // Recompute against the current target and its atomic
                                        // comparison base, not a selection-time field snapshot.
                                        // Unsupported/custom semantic paths keep their old fence.
                                        if let comparisonContext,
                                           replacementDisposition == .applyIncomingRecord {
                                            let result = try self.applyRecordRebase(
                                                record: candidate.record, objectType: candidate.objectType,
                                                objectIdentifier: candidate.objectIdentifier,
                                                existingObject: object, context: comparisonContext,
                                                in: targetReaderRealm)
                                            switch result {
                                            case .notAdopted: break
                                            case let .committed(changed):
                                                if changed {
                                                    changedModelNames.insert(candidate.syncedEntityID)
                                                }
                                                if let priorGeneration = currentMutationGeneration,
                                                   targetReaderRealm.object(
                                                       ofType: BigSyncPendingMutation.self,
                                                       forPrimaryKey: candidate.syncedEntityID
                                                   ) == nil {
                                                    retiredPendingGenerations[candidate.syncedEntityID] =
                                                        priorGeneration
                                                }
                                                appliedRecordNames.insert(candidate.syncedEntityID)
                                                continue
                                            case let .preservedPendingLocal(generation):
                                                preservedDispositionsByRecordName[candidate.syncedEntityID] =
                                                    .preservedPendingLocal(generation: generation)
                                                continue
                                            case .preservedDeletion:
                                                preservedDispositionsByRecordName[candidate.syncedEntityID] =
                                                    .preservedPendingLocal(generation: currentMutationGeneration ?? "")
                                                continue
                                            case let .unresolved(id):
                                                preservedDispositionsByRecordName[candidate.syncedEntityID] =
                                                    .quarantined(lineageID: id)
                                                continue
                                            }
                                        }
                                        guard selectsWholeRecord || (
                                              currentMutationGeneration == candidate.expectedMutationGeneration
                                              && currentModifiedAt == candidate.expectedModifiedAt
                                              && currentExplicitlyModifiedAt == candidate.expectedExplicitlyModifiedAt
                                        ) else {
                                            if let currentMutationGeneration {
                                                preservedDispositionsByRecordName[
                                                    candidate.syncedEntityID
                                                ] = .preservedPendingLocal(
                                                    generation:
                                                        currentMutationGeneration
                                                )
                                            }
                                            guard currentMutationGeneration != nil else {
                                                // A derived/cache write may change timestamps
                                                // without journaling user intent. Do not advance
                                                // the cursor over an unapplied server payload.
                                                throw RealmSwiftInboundTargetChangedError(
                                                    recordName: candidate.syncedEntityID
                                                )
                                            }
                                            logger.info(
                                                "QSCloudKitSynchronizer >> Skipped downloaded record after a newer local mutation: \(candidate.syncedEntityID)"
                                            )
                                            continue
                                        }
                                        if replacementDisposition == .preferExistingObject {
                                            if let comparisonContext,
                                               BigSyncRecordBaseline.isEnabled(in: targetReaderRealm),
                                               candidate.objectType is BigSyncRecordContractProviding.Type {
                                                let decoded = try self.decodedComparisonObject(
                                                    candidate.record, type: candidate.objectType
                                                )
                                                let remoteFields = try BigSyncRecordFingerprint.fields(of: decoded)
                                                let schemaSignature = try BigSyncCompiledRecordContract.compile(candidate.objectType)?.signature ?? ""
                                                if BigSyncRecordLifecycle.isPhysicalDeletion(decoded) {
                                                    BigSyncRecordBaseline.invalidate(
                                                        recordName: candidate.record.recordID.recordName,
                                                        namespace: comparisonContext.namespace,
                                                        schemaSignature: schemaSignature,
                                                        in: targetReaderRealm
                                                    )
                                                } else {
                                                    _ = BigSyncRecordBaseline.install(
                                                        recordName: candidate.record.recordID.recordName,
                                                        namespace: comparisonContext.namespace,
                                                        fields: remoteFields,
                                                        serverChangeTag: candidate.record.recordChangeTag,
                                                        schemaSignature: schemaSignature,
                                                        systemFields: try BigSyncRecordPayload.systemFields(of: candidate.record),
                                                        in: targetReaderRealm
                                                    )
                                                }
                                                if let submitted = self.matchingSubmission(
                                                    recordName: candidate.syncedEntityID,
                                                    context: comparisonContext,
                                                    in: targetReaderRealm
                                                ) {
                                                    targetReaderRealm.delete(submitted)
                                                }
                                                try comparisonContext.validate(in: targetReaderRealm)
                                            }
                                            guard let metadata = object as? ChangeMetadataRecordable else {
                                                throw BigSyncSemanticAdmissionUnavailable(entityType: candidate.entityType)
                                            }
                                            if currentMutationGeneration == nil {
                                                try metadata.journalCurrentValuePreservingChangeMetadata(at: Date())
                                            }
                                            guard let generation = targetReaderRealm.object(
                                                ofType: BigSyncPendingMutation.self,
                                                forPrimaryKey: candidate.syncedEntityID)?.generation else {
                                                throw BigSyncSemanticAdmissionUnavailable(entityType: candidate.entityType)
                                            }
                                            preservedDispositionsByRecordName[candidate.syncedEntityID] =
                                                .preservedPendingLocal(generation: generation)
                                            continue
                                        }
                                        if replacementDisposition == .preserveExistingObject {
                                            // Immutable semantic records accept newer
                                            // CloudKit system fields without allowing
                                            // audit or payload fields to replace the
                                            // already-admitted local fact. Handle this
                                            // before the pending-mutation fence so an
                                            // offline duplicate never overwrites or
                                            // deadlocks against the accepted server row.
                                            var keptPendingGeneration: String?
                                            var changedBase = false
                                            if let comparisonContext,
                                               BigSyncRecordBaseline.isEnabled(in: targetReaderRealm),
                                               candidate.objectType is BigSyncRecordContractProviding.Type {
                                                let decoded = try self.decodedComparisonObject(
                                                    candidate.record, type: candidate.objectType
                                                )
                                                let remoteFields = try BigSyncRecordFingerprint.fields(of: decoded)
                                                let schemaSignature = try BigSyncCompiledRecordContract.compile(candidate.objectType)?.signature ?? ""
                                                if BigSyncRecordLifecycle.isPhysicalDeletion(decoded) {
                                                    changedBase = targetReaderRealm.object(
                                                        ofType: BigSyncRecordBaseline.self,
                                                        forPrimaryKey: candidate.record.recordID.recordName
                                                    ) != nil
                                                    BigSyncRecordBaseline.invalidate(
                                                        recordName: candidate.record.recordID.recordName,
                                                        namespace: comparisonContext.namespace,
                                                        schemaSignature: schemaSignature,
                                                        in: targetReaderRealm
                                                    )
                                                } else {
                                                    changedBase = BigSyncRecordBaseline.install(
                                                        recordName: candidate.record.recordID.recordName,
                                                        namespace: comparisonContext.namespace,
                                                        fields: remoteFields,
                                                        serverChangeTag: candidate.record.recordChangeTag,
                                                        schemaSignature: schemaSignature,
                                                        systemFields: try BigSyncRecordPayload.systemFields(of: candidate.record),
                                                        in: targetReaderRealm
                                                    )
                                                }
                                                if let submitted = self.matchingSubmission(
                                                    recordName: candidate.syncedEntityID,
                                                    context: comparisonContext,
                                                    in: targetReaderRealm
                                                ) {
                                                    targetReaderRealm.delete(submitted)
                                                }
                                                if let pendingGeneration = currentMutationGeneration {
                                                    if let existing = object,
                                                       try BigSyncRecordFingerprint.fields(of: existing) == remoteFields,
                                                       let mutation = targetReaderRealm.object(
                                                           ofType: BigSyncPendingMutation.self,
                                                           forPrimaryKey: candidate.syncedEntityID
                                                       ),
                                                       mutation.generation == pendingGeneration {
                                                        targetReaderRealm.delete(mutation)
                                                        retiredPendingGenerations[candidate.syncedEntityID] = pendingGeneration
                                                    } else {
                                                        keptPendingGeneration = pendingGeneration
                                                    }
                                                }
                                                try comparisonContext.validate(in: targetReaderRealm)
                                            } else if let pendingGeneration = currentMutationGeneration,
                                                      let mutation = targetReaderRealm.object(
                                                          ofType: BigSyncPendingMutation.self,
                                                          forPrimaryKey: candidate.syncedEntityID
                                                      ),
                                                      mutation.generation == pendingGeneration {
                                                targetReaderRealm.delete(mutation)
                                                retiredPendingGenerations[candidate.syncedEntityID] = pendingGeneration
                                            }
                                            if keptPendingGeneration == nil,
                                               changedBase || retiredPendingGenerations[candidate.syncedEntityID] != nil {
                                                BigSyncInboundReplacementFence.willReplace(
                                                    candidate.syncedEntityID, in: targetReaderRealm
                                                )
                                            }
                                            logger.info(
                                                "QSCloudKitSynchronizer >> Preserved immutable target while importing server metadata: \(candidate.syncedEntityID)"
                                            )
                                            if let keptPendingGeneration {
                                                preservedDispositionsByRecordName[candidate.syncedEntityID] =
                                                    .preservedPendingLocal(generation: keptPendingGeneration)
                                            } else {
                                                preservedDispositionsByRecordName[candidate.syncedEntityID] =
                                                    .preservedImmutable
                                            }
                                            continue
                                        }
                                        if currentMutationGeneration != nil,
                                           replacementDisposition != .preferIncomingRecord {
                                            // The durable local journal is the
                                            // authority for user intent. Keep
                                            // the target values untouched while
                                            // still allowing the later tracking
                                            // write to retain the server's
                                            // current system fields/change tag;
                                            // the pending generation will then
                                            // upload those local values with an
                                            // if-server-unchanged fence.
                                            logger.info(
                                                "QSCloudKitSynchronizer >> Preserved journaled local values while importing server metadata: \(candidate.syncedEntityID)"
                                            )
                                            continue
                                        }
                                        try validateOwner()

                                        let isNewlyCreatedReceiver = object == nil
                                        if isNewlyCreatedReceiver {
                                            object = candidate.objectType.init()
                                            try validateOwner()

                                            if let object {
                                                object.setValue(
                                                    candidate.objectIdentifier,
                                                    forKey: (
                                                        candidate.objectType.primaryKey()
                                                        ?? candidate.objectType.sharedSchema()?.primaryKeyProperty?.name
                                                    )!
                                                )
                                                targetReaderRealm.add(object, update: .modified)
                                            }
                                        }

                                        try validateOwner()
                                        if let object {
                                            var didApply = true
                                            relationshipRequests.append(
                                                contentsOf: try self.applyChanges(
                                                    in: candidate.record,
                                                    to: object,
                                                    syncedEntityID: candidate.syncedEntityID,
                                                    syncedEntityState: candidate.syncedEntityState,
                                                    entityType: candidate.entityType,
                                                    isNewlyCreatedReceiver: isNewlyCreatedReceiver,
                                                    acceptsServerSnapshot: acceptsServerSnapshot
                                                        || replacementDisposition == .preferIncomingRecord,
                                                    onPreservedLocalValue: { didApply = false }
                                                )
                                            )
                                            if replacementDisposition == .preferIncomingRecord,
                                               let comparisonContext,
                                               BigSyncRecordBaseline.isEnabled(in: targetReaderRealm),
                                               candidate.objectType is BigSyncRecordContractProviding.Type {
                                                // Semantic replacement accepts the entire server
                                                // representation, including omitted-field defaults.
                                                // Keep its accepted base in the same target write as
                                                // the managed value and the pending-generation fence.
                                                let decoded = try self.decodedComparisonObject(
                                                    candidate.record, type: candidate.objectType
                                                )
                                                let remoteFields = try BigSyncRecordFingerprint.fields(of: decoded)
                                                let schemaSignature = try BigSyncCompiledRecordContract.compile(object)?.signature ?? ""
                                                guard try BigSyncRecordFingerprint.fields(of: object) == remoteFields else {
                                                    throw BigSyncIncomingRepresentationError.actualValueMismatch(
                                                        recordName: candidate.record.recordID.recordName
                                                    )
                                                }
                                                if BigSyncRecordLifecycle.isPhysicalDeletion(object) {
                                                    BigSyncRecordBaseline.invalidate(
                                                        recordName: candidate.record.recordID.recordName,
                                                        namespace: comparisonContext.namespace,
                                                        schemaSignature: schemaSignature,
                                                        in: targetReaderRealm
                                                    )
                                                } else {
                                                    _ = BigSyncRecordBaseline.install(
                                                        recordName: candidate.record.recordID.recordName,
                                                        namespace: comparisonContext.namespace,
                                                        fields: remoteFields,
                                                        serverChangeTag: candidate.record.recordChangeTag,
                                                        schemaSignature: schemaSignature,
                                                        systemFields: try BigSyncRecordPayload.systemFields(of: candidate.record),
                                                        in: targetReaderRealm
                                                    )
                                                }
                                                if let submitted = self.matchingSubmission(
                                                    recordName: candidate.syncedEntityID,
                                                    context: comparisonContext,
                                                    in: targetReaderRealm
                                                ) {
                                                    targetReaderRealm.delete(submitted)
                                                }
                                                try comparisonContext.validate(in: targetReaderRealm)
                                            }
                                            if replacementDisposition == .preferIncomingRecord,
                                               let currentMutationGeneration {
                                                guard let metadata = object as? ChangeMetadataRecordable else {
                                                    throw BigSyncSemanticAdmissionUnavailable(entityType: candidate.entityType)
                                                }
                                                try metadata.journalCurrentValuePreservingChangeMetadata(at: Date())
                                                guard let generation = targetReaderRealm.object(
                                                    ofType: BigSyncPendingMutation.self,
                                                    forPrimaryKey: candidate.syncedEntityID)?.generation,
                                                    generation != currentMutationGeneration else {
                                                    throw BigSyncSemanticAdmissionUnavailable(entityType: candidate.entityType)
                                                }
                                            }
                                            if didApply {
                                                BigSyncInboundReplacementFence.willReplace(candidate.syncedEntityID, in: targetReaderRealm)
                                                changedModelNames.insert(candidate.syncedEntityID)
                                            }
                                            appliedRecordNames.insert(candidate.syncedEntityID)
                                        }
                                    }
                                    try validateOwner()
                                }
                                try validateOwner()
                            }
                            try validateOwner()
                            return (
                                relationshipRequests,
                                appliedRecordNames,
                                changedModelNames,
                                preservedDispositionsByRecordName,
                                retiredPendingGenerations,
                                identityQuarantines
                            )
                    }()
                    try validateOwner()
                    let relationshipRequests = importResult.relationships
                    let appliedRecordNames = importResult.appliedRecordNames
                    changedModelNames.formUnion(importResult.changedModelNames)
                    let retiredPendingGenerations = importResult.retiredPendingGenerations
                    let identityQuarantines = importResult.identityQuarantines
                    var quarantinedNames = Set(identityQuarantines.map(\.recordName))
                    for (recordName, disposition) in importResult
                        .preservedDispositionsByRecordName {
                        dispositionsByRecordName[recordName] = disposition
                        if case .quarantined = disposition {
                            quarantinedNames.insert(recordName)
                        }
                    }
                    recordsWithDeferredRelationships.formUnion(
                        relationshipRequests.map(\.syncedEntityID)
                    )
                    for recordName in appliedRecordNames {
                        dispositionsByRecordName[recordName] = .applied
                    }

                    try validateOwner()
                    guard let persistenceRealm = realmProvider.persistenceRealm else {
                        throw RealmSwiftAdapterError.setupUnavailable
                    }
#if DEBUG
                    try await _testBeforeImportedRecordPersistenceWrite?()
#endif
                    let newEntitiesForChunk = chunk.compactMap {
                        quarantinedNames.contains($0.syncedEntityID) ? nil : syncedEntitiesToCreate[$0.syncedEntityID]
                    }
                    try await persistenceRealm.asyncWritePreservingOwnership { [weak self] in
                        try validateOwner()
                        guard let self else { return }
                        try validateOwner()
                        for quarantine in identityQuarantines {
                            persistenceRealm.add(quarantine, update: .modified)
                        }
                        for entity in newEntitiesForChunk {
                            // A journal forwarder can create or update this
                            // record after selection but before this write.
                            // Never let an old synthetic `.synced` candidate
                            // erase its pending state or generation.
                            guard persistenceRealm.object(
                                ofType: SyncedEntity.self,
                                forPrimaryKey: entity.identifier
                            ) == nil else {
                                continue
                            }
                            persistenceRealm.add(entity)
                        }
                        for (item, encodedFields) in zip(chunk, encodedSystemFields) {
                            try validateOwner()
                            guard !quarantinedNames.contains(item.syncedEntityID) else { continue }
                            let syncedEntity: SyncedEntity
                            if let existing = persistenceRealm.object(
                                ofType: SyncedEntity.self,
                                forPrimaryKey: item.syncedEntityID
                            ) {
                                syncedEntity = existing
                            } else if item.syncedEntityState
                                        == .deletedRemotely
                                        || item.syncedEntityState
                                        == .recreatingRemotely {
                                let replacement = SyncedEntity(
                                    entityType: item.entityType,
                                    identifier: item.syncedEntityID,
                                    state: SyncedEntityState
                                        .recreatingRemotely.rawValue
                                )
                                persistenceRealm.add(replacement)
                                syncedEntity = replacement
                            } else {
                                continue
                            }
                            syncedEntity.encodedRecord = encodedFields
                            let targetMutationSnapshot: (String) -> Realm? = { entityType in
                                guard let targetRealm = realmProvider
                                    .targetReaderRealmPerSchemaName[entityType] else {
                                    return nil
                                }
                                return self.committedRealmReadSnapshot(in: targetRealm)
                            }
                            if let retiredGeneration = retiredPendingGenerations[item.syncedEntityID],
                               (syncedEntity.pendingGeneration == retiredGeneration
                                || syncedEntity.pendingGeneration == nil),
                               let targetSnapshot = targetMutationSnapshot(item.entityType),
                               targetSnapshot.object(
                                ofType: BigSyncPendingMutation.self,
                                forPrimaryKey: item.syncedEntityID
                               ) == nil {
                                syncedEntity.clearPendingMutation()
                                syncedEntity.state = SyncedEntityState.synced.rawValue
                            } else if (syncedEntity.entityState == .deletedRemotely
                                || syncedEntity.entityState == .recreatingRemotely
                                || syncedEntity.entityState == .awaitingServerEvidence),
                               (appliedRecordNames.contains(item.syncedEntityID)
                                || importResult.preservedDispositionsByRecordName[item.syncedEntityID] == .preservedImmutable),
                               syncedEntity.pendingGeneration == nil,
                               let targetSnapshot = targetMutationSnapshot(item.entityType),
                               targetSnapshot.object(
                                ofType: BigSyncPendingMutation.self,
                                forPrimaryKey: item.syncedEntityID
                               ) == nil {
                                // Publish recreation only after both the
                                // target write and imported system fields are
                                // durable and no local mutation superseded it.
                                syncedEntity.state = SyncedEntityState
                                    .synced.rawValue
                            }
                        }
                        try persistPendingRelationships(
                            relationshipRequests,
                            in: persistenceRealm
                        )
                        try validateOwner()
                    }
                    try validateOwner()
                    for item in chunk {
                        syncedEntitiesToCreate.removeValue(
                            forKey: item.syncedEntityID
                        )
                    }
#if DEBUG
                    // Journal-enabled Realms never use the pre-journal
                    // timestamp scanner during normal operation. Once persistence
                    // publication succeeds, its temporary inbound suppression
                    // entry can be released immediately. Failed publication
                    // deliberately retains the marker until redelivery.
                    for item in chunk {
                        let targetRealm = realmProvider.targetReaderRealmPerSchemaName[item.entityType]
                        if quarantinedNames.contains(item.syncedEntityID)
                            || targetRealm.map({ BigSyncRealmConfiguration.facts(for: $0).hasJournal }) == true {
                            recentlyFetchedRecordModifiedAts.removeValue(forKey: item.syncedEntityID)
                        }
                    }
#endif
                }

                try validateOwner()
                await Task.yield()
                try validateOwner()
            }

            logger.info("QSCloudKitSynchronizer >> Persisted \(recordsToSave.count) downloaded records")
            let savedRecordNames = Set(recordsToSave.map { $0.record.recordID.recordName })
            let skipped = records.map { $0.recordID.recordName } .filter { !savedRecordNames.contains($0) } .joined(separator: " ")
            if !skipped.isEmpty {
                logger.info("QSCloudKitSynchronizer >> Skipped downloaded records for having no changes: \(skipped)")
            }
            //            logger.info("QSCloudKitSynchronizer >> Persisted downloaded record names: \(savedRecordNames.joined(separator: " "))")
            //#if DEBUG
            //            logger.info("QSCloudKitSynchronizer >> Persisted downloaded records: \(recordsToSave.map { ($0.record.recordID.recordName, $0.record.debugDescription) })")
            //#endif
        }

        if !syncedEntitiesToCreate.isEmpty {
            try await writeSyncedEntities(
                syncedEntities: Array(syncedEntitiesToCreate.values),
                realmProvider: realmProvider,
                validateAuthority: validateOwner
            )
            try validateOwner()
        }

        guard let persistenceRealm = realmProvider.persistenceRealm else {
            throw RealmSwiftAdapterError.setupUnavailable
        }
        var deferredRelationshipCounts = [String: Int]()
        if !recordsWithDeferredRelationships.isEmpty {
            for relationship in persistenceRealm.objects(
                PendingRelationship.self
            ).filter(
                "forSyncedEntity.identifier IN %@",
                Array(recordsWithDeferredRelationships)
            ) {
                guard let recordName = relationship.forSyncedEntity?.identifier
                else { continue }
                deferredRelationshipCounts[recordName, default: 0] += 1
            }
        }
        for recordName in recordsWithDeferredRelationships {
            // A record may have unresolved relationships from more than one
            // property or inbound page. Report the complete durable backing
            // set that commitInboundPage will validate, rather than only the
            // requests created by this invocation.
            let count = deferredRelationshipCounts[recordName, default: 0]
            guard count > 0 else {
                throw RealmSwiftInboundPageCommitError
                    .deferredRelationshipBackingMismatch(
                        recordName: recordName,
                        expectedCount: 1,
                        actualCount: 0
                    )
            }
            dispositionsByRecordName[recordName] = .deferred(
                relationshipCount: count
            )
        }
        var namesByRealm = [String: (realm: Realm, names: Set<String>)]()
        for record in records {
            guard let realm = realmProvider.targetReaderRealmPerSchemaName[record.recordType],
                  realm.schema.objectSchema.contains(where: {
                      $0.className == BigSyncPendingMutation.className()
                  }) else { continue }
            let key = BigSyncRealmConfiguration.facts(for: realm).identity
            namesByRealm[key, default: (realm, [])].names.insert(record.recordID.recordName)
        }
        for group in namesByRealm.values {
            await refreshTargetRealmPreservingEvidenceCache(group.realm)
            try validateOwner()
            let pending = pendingMutationSnapshots(for: group.names, in: group.realm)
            try validateOwner()
            try await forwardPendingMutations(pending, in: group.realm)
            try validateOwner()
        }
        var comparisonQuarantines = [BigSyncInboundSemanticQuarantine]()
        if let comparisonContext {
            for record in records {
                guard case let .quarantined(conflictID) = dispositionsByRecordName[record.recordID.recordName],
                      let target = realmProvider.targetReaderRealmPerSchemaName[record.recordType],
                      target.schema.objectSchema.contains(where: { $0.className == BigSyncRecordConflict.className() }),
                      let conflict = target.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: conflictID),
                      conflict.namespace == comparisonContext.namespace, !conflict.isResolved else { continue }
                let quarantine = try inboundSemanticQuarantine(for: record,
                    error: BigSyncRecordConflictValidationFailure(),
                    semanticScopeIdentifier: "record-conflict:" + conflictID,
                    importRunIdentifier: importRunIdentifier)
                comparisonQuarantines.append(quarantine)
                dispositionsByRecordName[record.recordID.recordName] = .quarantined(lineageID: quarantine.lineageID)
            }
        }
        if !comparisonQuarantines.isEmpty {
            try await persistenceRealm.asyncWritePreservingOwnership {
                try validateOwner()
                for quarantine in comparisonQuarantines {
                    try validateOwner()
                    persistenceRealm.add(quarantine, update: .modified)
                }
                try validateOwner()
            }
            try validateOwner()
        }
        try validateOwner()
        return records.enumerated().map { ordinal, record in
            inboundLiveResult(
                for: record, ordinal: ordinal,
                disposition: dispositionsByRecordName[record.recordID.recordName] ?? .unchanged,
                didApplyModelChange: changedModelNames.contains(record.recordID.recordName),
                importRunIdentifier: importRunIdentifier,
                priorObservations: priorIdentityObservations[record.recordID.recordName] ?? []
            )
        }
    }

    @BigSyncBackgroundActor
    public func deleteRecords(
        with recordIDs: [CKRecord.ID]
    ) async throws -> [InboundDeletionResult] {
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        guard let realmProvider,
              let persistenceRealm = realmProvider.persistenceRealm else {
            throw RealmSwiftAdapterError.setupUnavailable
        }
        guard !recordIDs.isEmpty else { return [] }

        await persistenceRealm.asyncRefresh()
        try validateOwner()
        for targetRealm in realmProvider.targetReaderRealms ?? [] {
            await refreshTargetRealmPreservingEvidenceCache(targetRealm)
            try validateOwner()
        }
        try validateOwner()

        var deletions = [RemoteDeletionSnapshot]()
        var semanticQuarantines = [BigSyncInboundSemanticQuarantine]()
        var dispositionsByRecordName = [String: InboundDeletionDisposition]()
        var changedModelNames = Set<String>()
        var entityTypesByRecordName = [String: String]()
        var preservedIdentityObservations = [String: [InboundIdentityQuarantineEvidence.Observation]]()
        var requeuesAfterIdentityCollision = Set<String>()
        var emptyIdentityDeletions = [(deletion: RemoteDeletionSnapshot, generation: String?)]()
        let importRunIdentifier = UUID().uuidString
        var localWins = [
            (
                deletion: RemoteDeletionSnapshot,
                generation: String?,
                replicaBindingGenerationIdentifier: String?,
                preservesLocalTombstone: Bool
            )
        ]()
        func quarantineAmbiguousDeletion(_ recordID: CKRecord.ID, entityType: String) {
            let quarantine = inboundSemanticDeletionQuarantine(
                for: recordID, entityType: entityType,
                error: BigSyncAmbiguousIdentityDeletion(),
                semanticScopeIdentifier: nil,
                importRunIdentifier: importRunIdentifier
            )
            semanticQuarantines.append(quarantine)
            dispositionsByRecordName[recordID.recordName] = .quarantined(lineageID: quarantine.lineageID)
        }
        func targetHasSoftTombstone(_ deletion: RemoteDeletionSnapshot) -> Bool {
            guard let targetRealm = realmProvider
                .targetReaderRealmPerSchemaName[deletion.entityType],
                  let objectClass = realmObjectClass(name: deletion.entityType),
                  let objectIdentifier = getObjectIdentifier(
                    stringObjectId: deletion.objectIdentifier,
                    entityType: deletion.entityType
                  ),
                  let object = targetRealm.object(
                    ofType: objectClass,
                    forPrimaryKey: objectIdentifier
                  ) as? SoftDeletable else {
                return false
            }
            return object.isDeleted
        }
        deletions.reserveCapacity(recordIDs.count)
        let trackingSnapshot = committedRealmReadSnapshot(in: persistenceRealm)
        let changeFeedEpoch = trackingSnapshot.object(
            ofType: RebuildProvenanceState.self, forPrimaryKey: RebuildProvenanceState.primaryKeyValue
        )?.epoch ?? 0
        let quarantinedNames = identityQuarantinedRecordNames(in: trackingSnapshot)
        let observedQuarantines = unreceiptedIdentityObservations(
            for: recordIDs.map(\.recordName).filter { quarantinedNames.contains($0) }, in: trackingSnapshot
        )
        for recordID in recordIDs {
            try validateOwner()
            guard recordID.zoneID == recordZoneID else {
                throw BigSyncRecordRebaseError.inconsistentReceipt(recordID.recordName)
            }
            let syncedEntity = Self.getSyncedEntity(
                objectIdentifier: recordID.recordName,
                realm: trackingSnapshot
            )
            let parsedEntityType = recordID.recordName
                .split(separator: ".", maxSplits: 1, omittingEmptySubsequences: false)
                .first
                .map(String.init)
            guard let entityType = syncedEntity?.entityType
                    ?? parsedEntityType else {
                throw RealmSwiftAdapterError.malformedRecordIdentifier(
                    recordName: recordID.recordName,
                    entityType: "unknown"
                )
            }
            entityTypesByRecordName[recordID.recordName] = entityType
            if excludedClassNames.contains(entityType) {
                dispositionsByRecordName[recordID.recordName] =
                    .ignoredExplicitAuthority
                continue
            }
            let prefix = entityType + "."
            guard recordID.recordName.hasPrefix(prefix) else {
                throw RealmSwiftAdapterError.malformedRecordIdentifier(
                    recordName: recordID.recordName,
                    entityType: entityType
                )
            }
            let objectIdentifier = String(
                recordID.recordName.dropFirst(prefix.count)
            )
            guard !objectIdentifier.isEmpty else {
                throw RealmSwiftAdapterError.malformedRecordIdentifier(
                    recordName: recordID.recordName,
                    entityType: entityType
                )
            }
            guard let objectClass = realmObjectClass(name: entityType) else {
                dispositionsByRecordName[recordID.recordName] =
                    .ignoredExplicitAuthority
                continue
            }
            guard let primaryKey = getObjectIdentifier(
                    stringObjectId: objectIdentifier,
                    entityType: entityType
                  ) else {
                throw RealmSwiftAdapterError.malformedRecordIdentifier(
                    recordName: recordID.recordName,
                    entityType: entityType
                )
            }
            let deletion = RemoteDeletionSnapshot(
                recordName: recordID.recordName,
                entityType: entityType,
                objectIdentifier: objectIdentifier
            )
            let targetRealm =
                realmProvider.targetReaderRealmPerSchemaName[entityType]
            let targetSnapshot = targetRealm.map { committedRealmReadSnapshot(in: $0) }
            try validateOwner()
            let localObject = targetSnapshot?.object(
                ofType: objectClass,
                forPrimaryKey: primaryKey
            )
            if accountScopePropertyByClassName[entityType] != nil {
                guard activeAccountScopeIdentifier != nil else {
                    throw RealmSwiftAdapterError.accountScopeUnavailable(
                        entityType: entityType
                    )
                }
                if let localObject, !objectIsEligibleForActiveAccount(
                       localObject,
                       entityType: entityType
                   ) {
                    dispositionsByRecordName[recordID.recordName] =
                        .ignoredExplicitAuthority
                    continue
                }
            }
            if BigSyncRecordLifecycle.retainsTombstone(objectClass),
               !BigSyncRecordLifecycle.usesVersionedNoteDeletion(objectClass) {
                let quarantine = inboundSemanticDeletionQuarantine(for: recordID,
                    entityType: entityType,
                    error: BigSyncRecordContractError.unexpectedPhysicalDeletion(recordID.recordName),
                    semanticScopeIdentifier: "retained-physical-deletion:" + recordID.recordName,
                    importRunIdentifier: importRunIdentifier)
                semanticQuarantines.append(quarantine)
                dispositionsByRecordName[recordID.recordName] = .quarantined(lineageID: quarantine.lineageID)
                continue
            }
            if let validatingType = objectClass as?
                    BigSyncInboundSemanticDeletionValidating.Type {
                let semanticScopeIdentifier = validatingType
                    .inboundSemanticDeletionQuarantineScopeIdentifier(
                        recordID,
                        existingObject: localObject
                    )
                do {
                    try validatingType.validateInboundSemanticDeletion(
                        recordID,
                        existingObject: localObject
                    )
                } catch {
                    try BigSyncInboundValidationErrors.rethrowNonSemantic(error)
                    let quarantine = inboundSemanticDeletionQuarantine(
                        for: recordID,
                        entityType: entityType,
                        error: error,
                        semanticScopeIdentifier:
                            semanticScopeIdentifier,
                        importRunIdentifier: importRunIdentifier
                    )
                    semanticQuarantines.append(quarantine)
                    dispositionsByRecordName[recordID.recordName] =
                        .quarantined(lineageID: quarantine.lineageID)
                    logger.error(
                        "QSCloudKitSynchronizer >> Quarantined unauthorized deletion of \(entityType) record \(recordID.recordName): \(String(describing: error))"
                    )
                    continue
                }
            }
            let pendingMutation = targetSnapshot?.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordID.recordName
            )
            if quarantinedNames.contains(recordID.recordName) {
                // An empty local slot can accept this absence. Preserve a
                // populated slot unless the active journal can requeue it.
                if targetSnapshot != nil, localObject == nil, pendingMutation == nil,
                   syncedEntity.map({ entity in
                       entity.entityState == .deletedLocally && entity.pendingGeneration != nil
                           && accountScopePropertyByClassName[entityType] == nil
                           && trackingMutationIsEligibleForActiveTransport(entity)
                   }) ?? true {
                    emptyIdentityDeletions.append((deletion, syncedEntity?.pendingGeneration))
                    continue
                }
                guard let pendingMutation, pendingMutationIsEligibleForActiveTransport(pendingMutation) else {
                    quarantineAmbiguousDeletion(recordID, entityType: entityType)
                    continue
                }
                requeuesAfterIdentityCollision.insert(recordID.recordName)
                preservedIdentityObservations[recordID.recordName] = observedQuarantines[recordID.recordName]
            }
            if objectClass is BigSyncRecordContractProviding.Type,
               let targetRealm, BigSyncRecordBaseline.isEnabled(in: targetRealm) {
                let outcome = try await reconcilePhysicalDeletion(
                    recordID: recordID, type: objectClass, in: targetRealm)
                dispositionsByRecordName[recordID.recordName] = outcome
                if outcome == .appliedTombstone { changedModelNames.insert(recordID.recordName) }
                try validateOwner()
                continue
            }
            if let pendingMutation,
               !pendingMutationIsEligibleForActiveTransport(
                   pendingMutation
               ) {
                dispositionsByRecordName[recordID.recordName] =
                    .preservedNewerLive(
                        generation: pendingMutation.generation
                    )
                continue
            }
            let preservesLocalTombstone =
                syncedEntity?.entityState == .deletedLocally
                || (localObject as? SoftDeletable)?.isDeleted == true
            if pendingMutation != nil
                || syncedEntity?.entityState == .new
                || syncedEntity?.entityState == .changed {
                localWins.append((
                    deletion,
                    pendingMutation?.generation
                        ?? syncedEntity?.pendingGeneration,
                    pendingMutation?
                        .replicaBindingGenerationIdentifier
                        ?? syncedEntity?
                            .pendingReplicaBindingGenerationIdentifier,
                    preservesLocalTombstone
                ))
                dispositionsByRecordName[recordID.recordName] =
                    .preservedNewerLive(
                        generation: pendingMutation?.generation
                            ?? syncedEntity?.pendingGeneration
                            ?? ""
                    )
            } else {
                deletions.append(deletion)
            }
        }

        let deletionsByEntityType = Dictionary(grouping: deletions, by: \.entityType)
        var committedRemoteDeletions = [RemoteDeletionSnapshot]()
        for (entityType, entityDeletions) in deletionsByEntityType where entityType != "CKShare" {
            try validateOwner()
            guard let objectClass = realmObjectClass(name: entityType),
                  let targetRealm = realmProvider.targetReaderRealmPerSchemaName[entityType] else {
                continue
            }
#if DEBUG
            try await _testBeforeRemoteDeletionTargetWrite?()
#endif
            try await writeTargetRealmPreservingEvidenceCache(targetRealm) {
                try validateOwner()
                let newlyQuarantinedNames: Set<String>
                if objectClass is BigSyncInboundSemanticIdentityValidating.Type {
                    let currentTracking = committedRealmReadSnapshot(in: persistenceRealm)
                    newlyQuarantinedNames = identityQuarantinedRecordNames(in: currentTracking)
                    try validateOwner()
                } else {
                    newlyQuarantinedNames = []
                }
                for deletion in entityDeletions {
                    try validateOwner()
                    let mutation = targetRealm.schema.objectSchema.contains(where: {
                        $0.className == BigSyncPendingMutation.className()
                    }) ? targetRealm.object(
                        ofType: BigSyncPendingMutation.self,
                        forPrimaryKey: deletion.recordName
                    ) : nil
                    if newlyQuarantinedNames.contains(deletion.recordName) {
                        guard let mutation, pendingMutationIsEligibleForActiveTransport(mutation) else {
                            quarantineAmbiguousDeletion(
                                .init(recordName: deletion.recordName, zoneID: recordZoneID), entityType: entityType
                            )
                            continue
                        }
                        requeuesAfterIdentityCollision.insert(deletion.recordName)
                    }
                    if let mutation {
                        localWins.append((
                            deletion,
                            mutation.generation,
                            mutation
                                .replicaBindingGenerationIdentifier,
                            targetHasSoftTombstone(deletion)
                        ))
                        dispositionsByRecordName[deletion.recordName] =
                            .preservedNewerLive(
                                generation: mutation.generation
                            )
                        continue
                    }
                    guard let objectIdentifier = getObjectIdentifier(
                        stringObjectId: deletion.objectIdentifier,
                        entityType: entityType
                    ) else {
                        throw RealmSwiftAdapterError
                            .malformedRecordIdentifier(
                                recordName: deletion.recordName,
                                entityType: entityType
                            )
                    }
                    if let object = targetRealm.object(
                        ofType: objectClass,
                        forPrimaryKey: objectIdentifier
                    ) {
                        if let object = object as? SoftDeletable, !object.isDeleted {
                            object.isDeleted = true
                            changedModelNames.insert(deletion.recordName)
                        }
                    }
                    BigSyncInboundReplacementFence.willReplace(
                        deletion.recordName, in: targetRealm
                    )
                    BigSyncRecordBaseline.invalidate(
                        recordName: deletion.recordName, in: targetRealm
                    )
                    committedRemoteDeletions.append(deletion)
                    dispositionsByRecordName[deletion.recordName] =
                        .appliedTombstone
                }
                try validateOwner()
            }
#if DEBUG
            try await _testAfterRemoteDeletionTargetWrite?()
#endif
            try validateOwner()
        }

        // A local mutation can commit immediately after the inbound-deletion
        // transaction. Its journal is durable even if forwarding is debounced,
        // so let it win before publishing tracking state.
        var lateLocalRecordNames = Set<String>()
        for deletion in committedRemoteDeletions {
            guard let targetRealm = realmProvider
                .targetReaderRealmPerSchemaName[deletion.entityType] else {
                continue
            }
            await refreshTargetRealmPreservingEvidenceCache(targetRealm)
            try validateOwner()
            let committedTarget = committedRealmReadSnapshot(in: targetRealm)
            try validateOwner()
            if let mutation = committedTarget.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: deletion.recordName
            ) {
                lateLocalRecordNames.insert(deletion.recordName)
                localWins.append((
                    deletion,
                    mutation.generation,
                    mutation.replicaBindingGenerationIdentifier,
                    pendingMutationTargetsDeletedObject(mutation, in: committedTarget)
                ))
                dispositionsByRecordName[deletion.recordName] =
                    .preservedNewerLive(generation: mutation.generation)
            }
        }
        committedRemoteDeletions.removeAll {
            lateLocalRecordNames.contains($0.recordName)
        }

        try await persistenceRealm.asyncWritePreservingOwnership {
            try validateOwner()
            for (deletion, generation) in emptyIdentityDeletions {
                let recordID = CKRecord.ID(recordName: deletion.recordName, zoneID: recordZoneID)
                guard let type = realmObjectClass(name: deletion.entityType),
                      let target = realmProvider.targetReaderRealmPerSchemaName[deletion.entityType],
                      let objectID = getObjectIdentifier(stringObjectId: deletion.objectIdentifier,
                                                         entityType: deletion.entityType) else {
                    throw RealmSwiftAdapterError.setupUnavailable
                }
                let committedTarget = committedRealmReadSnapshot(in: target)
                try validateOwner()
                guard (persistenceRealm.object(ofType: RebuildProvenanceState.self,
                    forPrimaryKey: RebuildProvenanceState.primaryKeyValue)?.epoch ?? 0) == changeFeedEpoch else {
                    throw CancellationError()
                }
                let entity = persistenceRealm.object(ofType: SyncedEntity.self, forPrimaryKey: deletion.recordName)
                guard committedTarget.object(ofType: type, forPrimaryKey: objectID) == nil,
                      committedTarget.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: deletion.recordName) == nil,
                      entity.map({ row in
                          row.entityType == deletion.entityType && row.entityState == .deletedLocally
                              && generation != nil && row.pendingGeneration == generation
                              && trackingMutationIsEligibleForActiveTransport(row)
                      }) ?? (generation == nil) else {
                    quarantineAmbiguousDeletion(recordID, entityType: deletion.entityType)
                    continue
                }
                if let entity {
                    let relationships = persistenceRealm.objects(PendingRelationship.self)
                        .filter("forSyncedEntity.identifier == %@", deletion.recordName)
                    persistenceRealm.delete(relationships)
                    persistenceRealm.delete(entity)
                }
                dispositionsByRecordName[deletion.recordName] = .alreadyDeleted
                preservedIdentityObservations[deletion.recordName] = observedQuarantines[deletion.recordName]
            }
            for localWin in localWins {
                try validateOwner()
                let syncedEntity = Self.getSyncedEntity(
                    objectIdentifier: localWin.deletion.recordName,
                    realm: persistenceRealm
                ) ?? SyncedEntity(
                    entityType: localWin.deletion.entityType,
                    identifier: localWin.deletion.recordName,
                    state: SyncedEntityState.new.rawValue
                )
                let liveTargetRealm = realmProvider
                    .targetReaderRealmPerSchemaName[
                        localWin.deletion.entityType
                    ]
                // A local Unmark or Re-Mark may commit while another record's
                // target write or this tracking write waits. Select mutation
                // kind and generation from the same committed target cut;
                // the earlier localWin's kind does not describe a successor.
                let selectionCancellationGeneration = cancellationGeneration
                let committedTarget = liveTargetRealm.map {
                    committedRealmReadSnapshot(in: $0)
                }
                // Refresh can deliver a synchronous cancellation callback.
                try validateOwner()
                guard cancellationGeneration == selectionCancellationGeneration,
                      self.realmProvider === realmProvider else {
                    throw CancellationError()
                }
                let liveTargetMutation = committedTarget?.object(
                        ofType: BigSyncPendingMutation.self,
                        forPrimaryKey: localWin.deletion.recordName
                    )
                if requeuesAfterIdentityCollision.contains(localWin.deletion.recordName) {
                    guard let liveTargetMutation, pendingMutationIsEligibleForActiveTransport(liveTargetMutation) else {
                        quarantineAmbiguousDeletion(
                            .init(recordName: localWin.deletion.recordName, zoneID: recordZoneID),
                            entityType: localWin.deletion.entityType
                        )
                        preservedIdentityObservations[localWin.deletion.recordName] = nil
                        continue
                    }
                    dispositionsByRecordName[localWin.deletion.recordName] =
                        .preservedNewerLive(generation: liveTargetMutation.generation)
                }
                if let liveTargetMutation,
                   !pendingMutationIsEligibleForActiveTransport(
                        liveTargetMutation
                   ) {
                    continue
                }
                persistenceRealm.add(syncedEntity, update: .modified)
                let pendingMutation: TrackingMutationIdentity
                if let liveTargetMutation {
                    pendingMutation = TrackingMutationIdentity(
                        generation: liveTargetMutation.generation,
                        replicaBindingGenerationIdentifier:
                            liveTargetMutation
                                .replicaBindingGenerationIdentifier
                    )
                } else if let existingGeneration =
                            syncedEntity.pendingGeneration {
                    pendingMutation = TrackingMutationIdentity(
                        generation: existingGeneration,
                        replicaBindingGenerationIdentifier:
                            syncedEntity
                                .pendingReplicaBindingGenerationIdentifier
                    )
                } else {
                    pendingMutation = trackingMutationIdentity(
                        generation: localWin.generation,
                        replicaBindingGenerationIdentifier:
                            localWin
                                .replicaBindingGenerationIdentifier
                    )
                }
                let preservesLocalTombstone: Bool
                if let liveTargetMutation, let committedTarget {
                    preservesLocalTombstone = pendingMutationTargetsDeletedObject(
                        liveTargetMutation, in: committedTarget
                    )
                } else {
                    preservesLocalTombstone = localWin.preservesLocalTombstone
                }
                if preservesLocalTombstone {
                    // A remote deletion acknowledges neither the local soft
                    // tombstone nor its journal generation. Keep it in the
                    // deletion lane so CloudKit receives a delete (where an
                    // unknown-item response is an idempotent acknowledgement),
                    // never a save of `isDeleted == true`.
                    syncedEntity.state = SyncedEntityState.deletedLocally.rawValue
                    syncedEntity.setPendingMutation(
                        generation: pendingMutation.generation,
                        replicaBindingGenerationIdentifier:
                            pendingMutation
                                .replicaBindingGenerationIdentifier
                    )
                } else {
                    syncedEntity.state = SyncedEntityState.new.rawValue
                    syncedEntity.encodedRecord = nil
                    syncedEntity.setPendingMutation(
                        generation: pendingMutation.generation,
                        replicaBindingGenerationIdentifier:
                            pendingMutation
                                .replicaBindingGenerationIdentifier
                    )
                }
            }
            for quarantine in semanticQuarantines {
                persistenceRealm.add(quarantine, update: .modified)
            }
            for deletion in committedRemoteDeletions {
                try validateOwner()
                let syncedEntity = Self.getSyncedEntity(
                    objectIdentifier: deletion.recordName,
                    realm: persistenceRealm
                ) ?? SyncedEntity(
                    entityType: deletion.entityType,
                    identifier: deletion.recordName,
                    state: SyncedEntityState.deletedRemotely.rawValue
                )
                persistenceRealm.add(syncedEntity, update: .modified)
                guard syncedEntity.pendingGeneration == nil,
                      syncedEntity.entityState != .new,
                      syncedEntity.entityState != .changed,
                      syncedEntity.entityState != .deletedLocally else {
                    continue
                }
                syncedEntity.state = SyncedEntityState.deletedRemotely.rawValue
            }
            try validateOwner()
        }
        try validateOwner()
        updateHasChanges(realm: persistenceRealm)
        logger.info(
            "Deleted \(committedRemoteDeletions.count) local records which were previously deleted from iCloud"
        )
        if !localWins.isEmpty {
            logger.info(
                "Requeued \(localWins.count) locally changed records after a concurrent iCloud deletion"
            )
        }
        if !semanticQuarantines.isEmpty {
            logger.error(
                "Quarantined \(semanticQuarantines.count) unauthorized semantic record deletions"
            )
        }
        try validateOwner()
        return try recordIDs.enumerated().map { ordinal, recordID in
            guard let entityType = entityTypesByRecordName[
                recordID.recordName
            ] else {
                throw RealmSwiftAdapterError.malformedRecordIdentifier(
                    recordName: recordID.recordName,
                    entityType: "unknown"
                )
            }
            let disposition = dispositionsByRecordName[recordID.recordName] ?? .alreadyDeleted
            let currentObservation: String?
            if case .quarantined = disposition {
                currentObservation = importRunIdentifier
            } else {
                currentObservation = nil
            }
            return InboundDeletionResult(
                event: InboundEventIdentity(
                    ordinal: ordinal,
                    entityType: entityType,
                    recordID: recordID
                ),
                disposition: disposition,
                didApplyModelChange: changedModelNames.contains(recordID.recordName),
                identityQuarantineEvidence: identityQuarantineEvidence(
                    entityType: entityType,
                    currentObservationIdentifier: currentObservation,
                    priorObservations: preservedIdentityObservations[recordID.recordName] ?? []
                )
            )
        }
    }

    @BigSyncBackgroundActor
    public func persistImportedChanges() async throws {
        _ = try await persistImportedChangesReportingMutation()
    }

    @BigSyncBackgroundActor
    func persistImportedChangesReportingMutation() async throws -> Bool {
        guard let realmProvider else { return false }
        return try await applyPendingRelationships(realmProvider: realmProvider)
    }

    struct UploadSelection {
        let items: [PreparedRecordUpload]
        var blockedTypes: Set<String> = []

        func requiringCapacity() throws -> [PreparedRecordUpload] {
            guard blockedTypes.isEmpty else { throw BigSyncRecordContractError.evidenceCapacityExceeded }
            return items
        }
    }

    @BigSyncBackgroundActor
    public func preparedRecordsToUpload(
        limit: Int,
        restrictedToEntityType: String?
    ) async throws -> [PreparedRecordUpload] {
        try await selectRecordUploads(limit: limit, restrictedToEntityType: restrictedToEntityType).requiringCapacity()
    }

    /// Only the owning CloudKit drain may cross a phase boundary. A nil
    /// restriction alone would immediately select the same priority again.
    @BigSyncBackgroundActor
    func prepareDrainUploads(limit: Int, restrictedToEntityType: String?) async throws -> [PreparedRecordUpload] {
        try await selectRecordUploads(limit: limit, restrictedToEntityType: restrictedToEntityType,
                                      allowExistingSlotFallback: true).requiringCapacity()
    }

    @BigSyncBackgroundActor
    func selectRecordUploads(limit: Int, restrictedToEntityType: String?,
                                     allowExistingSlotFallback: Bool = false,
                                     drainExistingSlotsFor blockedType: String? = nil,
                                     excludingRecordNames: [String] = [],
                                     excludingTypes: Set<String> = []) async throws -> UploadSelection {
        let validatePreparationOwner = preparationOwnerValidator()
        try validatePreparationOwner()
        if !hasChanges {
            if let persistenceRealm = realmProvider?.persistenceRealm {
                updateHasChanges(realm: committedRealmReadSnapshot(in: persistenceRealm))
            }
            try validatePreparationOwner()
            if !hasChanges {
                return .init(items: [])
            }
        }

        let assetGeneration = assetCleanupGeneration
        var recordsArray = [PreparedRecordUpload]()
        let recordLimit = limit == 0 ? Int.max : limit
        var uploadingState = SyncedEntityState.new
        let targetEntityType: String?
        if blockedType != nil {
            targetEntityType = nil
        } else if let restrictedToEntityType {
            targetEntityType = restrictedToEntityType
        } else {
            targetEntityType = prioritizedEntityTypeWithPendingUploadOrDeletion(
                excludingRecordNames: excludingRecordNames, excludingTypes: excludingTypes)
        }

        var blockedTypes = Set<String>()
        var rejected = false
        var innerLimit = recordLimit
        while recordsArray.count < recordLimit && uploadingState.rawValue < SyncedEntityState.deletedLocally.rawValue {
            try validatePreparationOwner()

            let selection = try await recordsToUpload(
                withState: uploadingState, limit: innerLimit, restrictedToEntityType: targetEntityType,
                drainExistingSlotsFor: blockedType, excludingRecordNames: excludingRecordNames,
                excludingTypes: excludingTypes)
            rejected = rejected || selection.rejected
            blockedTypes.formUnion(selection.spaceConstrainedTypes)
            recordsArray.append(contentsOf: selection.items)
#if DEBUG
            try await _testAfterUploadRecordSelection?()
#endif
            // A newer attempt must not relabel an older selection by attaching
            // its current quarantine evidence after a suspended preparation.
            try validatePreparationOwner()
            uploadingState = self.nextStateToSync(after: uploadingState)
            innerLimit = recordLimit - recordsArray.count
        }

#if DEBUG
        try _testBeforePreparedMutationGenerationRecheck?()
#endif
        try validatePreparationOwner()
        guard let tracking = realmProvider?.persistenceRealm else { return .init(items: []) }
        let trackingSnapshot = committedRealmReadSnapshot(in: tracking)
        let quarantinedNames = identityQuarantinedRecordNames(in: trackingSnapshot)
        var targetSnapshots = [String: Realm]()
        let policies = uploadLifecycles(recordsArray)
        let eligibleRecords = recordsArray.filter { item in
            guard !quarantinedNames.contains(item.record.recordID.recordName) else { return false }
            // A staged comparison proof may be needed to reconcile an
            // uncertain server result even if the local journal advanced.
            if item.comparisonBase?.submissionIdentity != nil {
                guard let policy = policies[item.record.recordType] else { return false }
                return stagedUploadIsCurrent(item, snapshots: &targetSnapshots, lifecycle: policy)
            }
            return preparedMutationIsCurrentForPreparation(
                recordName: item.record.recordID.recordName, entityType: item.record.recordType,
                generation: item.generation, trackingReadSnapshot: trackingSnapshot,
                targetReadSnapshots: &targetSnapshots)
        }
        try validatePreparationOwner()
        if rejected && eligibleRecords.isEmpty {
            // A failed optional slot replay cannot change why the original
            // priority save was blocked. Its owner may still drain a delete.
            if blockedType != nil { return .init(items: []) }
            guard !blockedTypes.isEmpty else { throw BigSyncRecordContractError.evidenceCapacityExceeded }
            if allowExistingSlotFallback, let targetEntityType, priorityEntityTypeNames.contains(targetEntityType) {
                let retry = try await selectRecordUploads(limit: limit, restrictedToEntityType: nil,
                                                          drainExistingSlotsFor: targetEntityType,
                                                          excludingRecordNames: excludingRecordNames,
                                                          excludingTypes: excludingTypes)
                try validatePreparationOwner()
                if !retry.items.isEmpty { return retry }
            }
            return .init(items: [], blockedTypes: blockedTypes)
        }
        // A terminal import may have cleared files across a preparation await.
        // Reject that selection before handing any stale paths to transport.
        if assetGeneration != assetCleanupGeneration,
           eligibleRecords.contains(where: { item in
               item.record.allKeys().contains { item.record[$0] is CKAsset }
           }) {
            throw CancellationError()
        }
        return .init(items: try attachingRetainedDeletionQuarantineEvidence(to: eligibleRecords))
    }
    /// Prepares upload records together with an opaque snapshot of their local
    /// mutation generations. Pass this batch back when acknowledging successes.
    @BigSyncBackgroundActor
    func prepareUploadBatch(limit: Int) async throws -> RealmSwiftPreparedUploadBatch {
        let prepared = try await preparedRecordsToUpload(
            limit: limit,
            restrictedToEntityType: nil
        )
        return RealmSwiftPreparedUploadBatch(
            records: prepared.map(\.record),
            prepared: prepared,
            matchingGenerations: prepared.reduce(into: [:]) { generations, item in
                guard let generation = item.generation else { return }
                generations[item.record.recordID.recordName] = generation
            },
            issuerID: acknowledgementIssuerID
        )
    }

    /// Acknowledges the successful subset of a previously prepared upload.
    @BigSyncBackgroundActor
    func acknowledgeUploadedRecords(
        _ savedRecords: [CKRecord],
        from batch: RealmSwiftPreparedUploadBatch
    ) async throws {
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        // Give a caller which cancelled the acknowledgement immediately after
        // spawning it a deterministic boundary before any journal-consuming
        // Realm transaction can begin.
        await Task.yield()
        try validateOwner()
        guard batch.issuerID == acknowledgementIssuerID else {
            throw RealmSwiftAdapterAcknowledgementError.batchBelongsToAnotherAdapter
        }
        let preparedRecordIDs = Set(batch.records.map(\.recordID))
        guard savedRecords.allSatisfy({ preparedRecordIDs.contains($0.recordID) }) else {
            throw RealmSwiftAdapterAcknowledgementError.recordWasNotPrepared
        }
        try await didUpload(
            savedRecords: savedRecords,
            matchingPreparedUploads: batch.prepared
        )
        try validateOwner()
    }

    @BigSyncBackgroundActor
    public func didUpload(
        savedRecords: [CKRecord],
        matchingGenerations: [String: String]
    ) async throws {
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        // Comparison-enabled records must retain their preparation evidence all
        // the way through acknowledgement. A legacy call cannot manufacture it
        // from current values (which may already contain a newer local edit).
        for record in savedRecords {
            if let realm = realmProvider?.targetReaderRealmPerSchemaName[record.recordType],
               BigSyncRecordBaseline.isEnabled(in: realm),
               recordRebaseContext != nil,
               let type = realmObjectClass(name: record.recordType),
               try recordRebasePolicy(for: type.init()) != .disabled {
                throw BigSyncRecordRebaseError.inconsistentReceipt(record.recordID.recordName)
            }
        }
        try validateOwner()
        try await acknowledgeUploadReceipts(
            savedRecords: savedRecords, matchingGenerations: matchingGenerations,
            comparisonReceipts: [:]
        )
        try validateOwner()
    }

    @BigSyncBackgroundActor
    func acknowledgeUploadReceipts(
        savedRecords: [CKRecord],
        matchingGenerations: [String: String],
        comparisonReceipts: [String: RealmSwiftAcceptedComparisonReceipt],
        retainedDeletionCleanup: RetainedDeletionQuarantineCleanup? = nil
    ) async throws {
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        guard let realmProvider,
              let persistenceRealm = realmProvider.persistenceRealm else { return }
        var acknowledgedGenerations = [String: String]()
        var acknowledgedEntityTypes = [String: String]()

        for chunk in savedRecords.chunks(ofCount: 500) {
            try Task.checkCancellation()
            try validateOwner()

            // CloudKit archiving and compression are CPU work independent of
            // Realm state. Finish it before admitting the durable Realm write.
            var encodedSystemFields = [Data]()
            encodedSystemFields.reserveCapacity(chunk.count)
            for record in chunk {
                try validateOwner()
                encodedSystemFields.append(try encodedRecord(record, onlySystemFields: true))
            }

            let performAcknowledgementWrite: () async throws -> Void = {
                try await persistenceRealm.asyncWritePreservingOwnership {
                try validateOwner()
                var acknowledgedInThisWrite = [String: String]()
                var acknowledgedEntityTypesInThisWrite = [String: String]()
                for (record, encodedFields) in zip(chunk, encodedSystemFields) {
                    try Task.checkCancellation()
                    try validateOwner()

                    guard let syncedEntity = persistenceRealm.object(
                        ofType: SyncedEntity.self,
                        forPrimaryKey: record.recordID.recordName
                    ), let uploadedGeneration = matchingGenerations[record.recordID.recordName],
                       syncedEntity.pendingGeneration == uploadedGeneration,
                       self.preparedGenerationIsEligibleForActiveTransport(
                           recordName: record.recordID.recordName,
                           entityType: syncedEntity.entityType,
                           generation: uploadedGeneration
                       ) else { continue }
                    if let receipt = comparisonReceipts[record.recordID.recordName] {
                        guard let target = realmProvider.targetReaderRealmPerSchemaName[syncedEntity.entityType],
                              try self.comparisonReceiptIsCurrent(receipt,
                                recordName: record.recordID.recordName, in: target) else { continue }
                    }
                    try Task.checkCancellation()
                    syncedEntity.encodedRecord = encodedFields
                    syncedEntity.state = SyncedEntityState.synced.rawValue
                    syncedEntity.clearPendingMutation()
                    acknowledgedInThisWrite[record.recordID.recordName] = uploadedGeneration
                    acknowledgedEntityTypesInThisWrite[record.recordID.recordName] = syncedEntity.entityType
                    acknowledgedGenerations[record.recordID.recordName] = uploadedGeneration
                    acknowledgedEntityTypes[record.recordID.recordName] =
                        syncedEntity.entityType
                }
                if let retainedDeletionCleanup, !acknowledgedInThisWrite.isEmpty {
#if DEBUG
                    try self._testAfterAcceptedRetainedDeletionTrackingAdmission?()
#endif
                    try self.retireAcceptedRetainedDeletionQuarantines(
                        retainedDeletionCleanup,
                        acknowledgedGenerations: acknowledgedInThisWrite,
                        comparisonReceipts: comparisonReceipts,
                        in: persistenceRealm
                    )
                }
                if !acknowledgedInThisWrite.isEmpty {
                    // Every public acknowledgement path must keep restoring
                    // work pending while deletion evidence remains unresolved.
                    // Legacy generations supply no permission to retire it.
                    try self.requireRetainedDeletionQuarantinesSettled(
                        acknowledgedEntityTypes: acknowledgedEntityTypesInThisWrite,
                        in: persistenceRealm
                    )
                }
                try validateOwner()
                }
            }
#if DEBUG
            let diagnosticCorrelationID = UUID()
            let diagnosticStartedAt = DispatchTime.now().uptimeNanoseconds
            BigSyncDebugDiagnostics.record(
                .uploadAckChunkRequested,
                correlationID: diagnosticCorrelationID,
                count: chunk.count
            )
            do {
                try await RealmWriteLifecycleObservation.$didAdmit.withValue({
                    BigSyncDebugDiagnostics.record(.uploadAckChunkAdmitted, correlationID: diagnosticCorrelationID)
                }) {
                    try await RealmWriteLifecycleObservation.$didStartBody.withValue({
                        BigSyncDebugDiagnostics.record(.uploadAckChunkBodyStarted, correlationID: diagnosticCorrelationID)
                    }) {
                        try await RealmWriteLifecycleObservation.$didSubmitCommit.withValue({
                            BigSyncDebugDiagnostics.record(.uploadAckChunkCommitSubmitted, correlationID: diagnosticCorrelationID)
                        }) {
                            try await RealmWriteLifecycleObservation.$didSettle.withValue({
                                BigSyncDebugDiagnostics.record(
                                    .uploadAckChunkSettled,
                                    correlationID: diagnosticCorrelationID,
                                    elapsedMilliseconds: (DispatchTime.now().uptimeNanoseconds - diagnosticStartedAt) / 1_000_000
                                )
                            }) {
                                try await performAcknowledgementWrite()
                            }
                        }
                    }
                }
            } catch {
                BigSyncDebugDiagnostics.record(
                    .uploadAckChunkFailed,
                    correlationID: diagnosticCorrelationID,
                    elapsedMilliseconds: (DispatchTime.now().uptimeNanoseconds - diagnosticStartedAt) / 1_000_000
                )
                throw error
            }
#else
            try await performAcknowledgementWrite()
#endif
#if DEBUG
            try await _testAfterUploadTrackingWrite?()
#endif
            try validateOwner()
            await Task.yield()
        }

        if !acknowledgedGenerations.isEmpty {
            if realmProvider.targetReaderRealms != nil {
                var generationsByRealm = [
                    String: (realm: Realm, generations: [String: String])
                ]()
                for (recordName, generation) in acknowledgedGenerations {
                    guard let entityType = acknowledgedEntityTypes[recordName],
                          let targetReaderRealm = realmProvider
                            .targetReaderRealmPerSchemaName[entityType],
                          targetReaderRealm.schema.objectSchema.contains(where: {
                              $0.className == BigSyncPendingMutation.className()
                          }) else { continue }
                    let realmIdentity = BigSyncRealmConfiguration.facts(for: targetReaderRealm).identity
                    generationsByRealm[
                        realmIdentity,
                        default: (targetReaderRealm, [:])
                    ].generations[recordName] = generation
                }
                for group in generationsByRealm.values {
                    let targetReaderRealm = group.realm
                    let generations = group.generations
                    try await writeTargetRealmPreservingEvidenceCache(targetReaderRealm) {
                        try validateOwner()
                        for (recordName, generation) in generations {
                            try Task.checkCancellation()
                            try validateOwner()
                            if let receipt = comparisonReceipts[recordName] {
                                guard try comparisonReceiptIsCurrent(receipt,
                                    recordName: recordName, in: targetReaderRealm,
                                    readBoundary: .ownedTargetTransaction) else { continue }
                            }
                            // Receipt validation calls model and identity providers. A
                            // synchronous write can replace the row or edit it in place.
                            try validateOwner()
                            guard let mutation = targetReaderRealm.object(
                                ofType: BigSyncPendingMutation.self, forPrimaryKey: recordName
                            ), mutation.generation == generation,
                               mutation.entityType == acknowledgedEntityTypes[recordName],
                               pendingMutationIsEligibleForActiveTransport(mutation) else { continue }
                            targetReaderRealm.delete(mutation)
                        }
                        try validateOwner()
                    }
                    try validateOwner()
#if DEBUG
                    try await _testAfterUploadJournalRetirement?()
                    try validateOwner()
#endif
                    let newerMutations = pendingMutationSnapshots(
                        for: generations.keys,
                        in: targetReaderRealm
                    )
                    try validateOwner()
                    try await forwardPendingMutations(
                        newerMutations,
                        in: targetReaderRealm
                    )
                }
            }
        }

        try validateOwner()
        updateHasChanges(realm: persistenceRealm)
    }
    @BigSyncBackgroundActor
    public func preparedRecordDeletions(
        limit: Int,
        restrictedToEntityType: String?
    ) async throws -> [PreparedRecordDeletion] {
        try await selectRecordDeletions(limit: limit, restrictedToEntityType: restrictedToEntityType)
    }

    /// The owning drain can select across types to free submission slots or
    /// finish pending physical deletes after a save rejection. Neither path
    /// bypasses account, generation, quarantine or deletion-identity checks.
    @BigSyncBackgroundActor
    func selectRecordDeletions(
        limit: Int, restrictedToEntityType: String?, freeingCapacityFor blockedTypes: Set<String> = [],
        excludingSubmissions: Set<String> = [], bypassRejectedSaves: Bool = false
    ) async throws -> [PreparedRecordDeletion] {
        let validatePreparationOwner = preparationOwnerValidator()
        try validatePreparationOwner()
        var deletions = [PreparedRecordDeletion]()
        guard let provider = realmProvider,
              let persistenceRealm = provider.persistenceRealm else { return [] }
        // An unresolved priority save would otherwise keep selecting its
        // own type even when all remaining physical deletes belong elsewhere.
        let targetEntityType: String?
        if !blockedTypes.isEmpty {
            targetEntityType = nil
        } else if let restrictedToEntityType {
            targetEntityType = restrictedToEntityType
        } else {
            targetEntityType = bypassRejectedSaves ? nil : prioritizedEntityTypeWithPendingUploadOrDeletion()
        }
        let blockedTargets = blockedTypes.compactMap { provider.targetReaderRealmPerSchemaName[$0] }
        if let targetEntityType, !isOwnedEntityType(targetEntityType) { return [] }

        struct DeletionCandidate {
            let identifier: String
            let entityType: String
            let generation: String
        }
        // Restrict the indexed state/type before crossing the Swift bridge.
        // Snapshot once. Never carry a native iterator into evidence staging.
        let selection = committedRealmReadSnapshot(in: persistenceRealm)
        let blockedNames = identityQuarantinedRecordNames(in: selection)
        let pending = transportEligiblePendingEntities(selection.objects(SyncedEntity.self))
            .where { $0.state == SyncedEntityState.deletedLocally.rawValue }
        let entities = targetEntityType.map { type in pending.where { $0.entityType == type } } ?? pending
        func candidate(at index: Int) throws -> DeletionCandidate? {
            let entity = entities[index]
            guard isOwnedEntityType(entity.entityType),
                  !blockedNames.contains(entity.identifier) else { return nil }
            if !blockedTypes.isEmpty {
                guard let target = provider.targetReaderRealmPerSchemaName[entity.entityType],
                      blockedTargets.contains(target), let context = recordRebaseContext,
                      realmObjectClass(name: entity.entityType) is BigSyncRecordContractProviding.Type,
                      matchingSubmission(recordName: entity.identifier, context: context,
                                         in: committedRealmReadSnapshot(in: target)) != nil else { return nil }
            }
            if let type = realmObjectClass(name: entity.entityType), BigSyncRecordLifecycle.retainsTombstone(type) {
                throw BigSyncRecordContractError.missingRetainedTarget(entity.identifier)
            }
            let targetSnapshot = provider.targetReaderRealmPerSchemaName[entity.entityType]
                .map { committedRealmReadSnapshot(in: $0) }
            guard syncedEntityIsEligibleForActiveAccount(entity, targetReadSnapshot: targetSnapshot),
                  trackingMutationIsEligibleForActiveTransport(entity),
                  let generation = entity.pendingGeneration,
                  scopedTargetGenerationIsEligibleForActiveTransport(
                    recordName: entity.identifier, entityType: entity.entityType, generation: generation,
                    targetReadSnapshot: targetSnapshot) else { return nil }
            return DeletionCandidate(identifier: entity.identifier, entityType: entity.entityType,
                                     generation: generation)
        }
        try validatePreparationOwner()
        for index in 0..<entities.count {
            try validatePreparationOwner()
            if deletions.count >= limit { break }
            let selected = try candidate(at: index)
            // Refreshing the target can synchronously cancel and restart
            // sync. Do not let evidence repair adopt the replacement owner.
#if DEBUG
            try _testAfterDeletionCandidateSelection?()
#endif
            try validatePreparationOwner()
            guard let candidate = selected else { continue }
            let recordID = CKRecord.ID(recordName: candidate.identifier, zoneID: zoneID)
            if let type = realmObjectClass(name: candidate.entityType),
               type is BigSyncRecordContractProviding.Type,
               let target = provider.targetReaderRealmPerSchemaName[type.className()] {
                if let evidence = try await preparePhysicalDeletionEvidence(
                    recordID: recordID, type: type, generation: candidate.generation, in: target) {
                    try validatePreparationOwner()
                    if !blockedTypes.isEmpty {
                        guard let identity = evidence.submissionIdentity,
                              !excludingSubmissions.contains(identity) else { continue }
                    }
                    let identityRecordType = (type is BigSyncInboundSemanticIdentityValidating.Type)
                        ? candidate.entityType
                        : nil
                    deletions.append(.init(
                        recordID: recordID,
                        generation: candidate.generation,
                        evidence: evidence,
                        identityRecordType: identityRecordType
                    ))
                } else {
                    try validatePreparationOwner()
                    // Keep existing owned recovery and exact journal forwarding.
                    let pending = pendingMutationSnapshots(for: [recordID.recordName], in: target)
                    try validatePreparationOwner()
                    try await forwardPendingMutations(
                        pending,
                        in: target, notifyDelegate: false)
                    try validatePreparationOwner()
                }
            } else if let type = realmObjectClass(name: candidate.entityType),
                      type is BigSyncInboundSemanticIdentityValidating.Type {
                deletions.append(.init(recordID: recordID, generation: candidate.generation,
                                       identityRecordType: candidate.entityType))
            } else {
                // A committed legacy disappearance needs no surviving target.
                deletions.append(.init(recordID: recordID, generation: candidate.generation))
            }
        }
#if DEBUG
        try _testBeforePreparedMutationGenerationRecheck?()
#endif
        try validatePreparationOwner()
        let trackingSnapshot = committedRealmReadSnapshot(in: persistenceRealm)
        let quarantinedNames = identityQuarantinedRecordNames(in: trackingSnapshot)
        var targetSnapshots = [String: Realm]()
        let eligibleDeletions = deletions.filter { item in
            guard !quarantinedNames.contains(item.recordID.recordName),
                let entity = trackingSnapshot.object(ofType: SyncedEntity.self,
                forPrimaryKey: item.recordID.recordName),
                entity.entityState == .deletedLocally else { return false }
            return preparedMutationIsCurrentForPreparation(
                recordName: item.recordID.recordName, entityType: entity.entityType,
                generation: item.generation, trackingReadSnapshot: trackingSnapshot,
                targetReadSnapshots: &targetSnapshots)
        }
        updateHasChanges(realm: trackingSnapshot)
        try validatePreparationOwner()
        return eligibleDeletions
    }

    /// Prepares deletions together with an opaque snapshot of their local
    /// mutation generations. Pass this batch back when acknowledging successes.
    @BigSyncBackgroundActor
    func prepareDeletionBatch(limit: Int) async throws -> RealmSwiftPreparedDeletionBatch {
        let prepared = try await preparedRecordDeletions(
            limit: limit,
            restrictedToEntityType: nil
        )
        return RealmSwiftPreparedDeletionBatch(
            recordIDs: prepared.map(\.recordID),
            prepared: prepared,
            matchingGenerations: prepared.reduce(into: [:]) { generations, item in
                guard let generation = item.generation else { return }
                generations[item.recordID.recordName] = generation
            },
            issuerID: acknowledgementIssuerID
        )
    }

    /// Acknowledges the successful subset of a previously prepared deletion.
    @BigSyncBackgroundActor
    func acknowledgeDeletedRecordIDs(
        _ recordIDs: [CKRecord.ID],
        from batch: RealmSwiftPreparedDeletionBatch
    ) async throws {
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        // Deletion acknowledgements consume tombstones, so cancellation must
        // be observed before entering the first persistence transaction.
        await Task.yield()
        try validateOwner()
        guard batch.issuerID == acknowledgementIssuerID else {
            throw RealmSwiftAdapterAcknowledgementError.batchBelongsToAnotherAdapter
        }
        let preparedRecordIDs = Set(batch.recordIDs)
        guard recordIDs.allSatisfy({ preparedRecordIDs.contains($0) }) else {
            throw RealmSwiftAdapterAcknowledgementError.recordWasNotPrepared
        }
        try await didDelete(
            recordIDs: recordIDs,
            matchingPreparedDeletions: batch.prepared
        )
        try validateOwner()
    }

    @BigSyncBackgroundActor
    public func didDelete(
        recordIDs deletedRecordIDs: [CKRecord.ID],
        matchingGenerations: [String: String]
    ) async throws {
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        guard let realmProvider,
              let persistenceRealm = realmProvider.persistenceRealm else { return }
        guard Set(deletedRecordIDs).count == deletedRecordIDs.count,
              deletedRecordIDs.allSatisfy({ $0.zoneID == recordZoneID }) else {
            throw RealmSwiftAdapterAcknowledgementError.recordWasNotPrepared
        }
        // Adopted contracts require the preparation-time baseline and staged
        // candidate, not merely a record-name/generation map.
        for recordID in deletedRecordIDs {
            if modelTypes.contains(where: { name, type in
                recordID.recordName.hasPrefix(name + ".") && type is BigSyncRecordContractProviding.Type
            }) {
                throw RealmSwiftAdapterAcknowledgementError.recordWasNotPrepared
            }
        }
        var acknowledgedGenerations = [String: String]()
        var acknowledgedEntityTypes = [String: String]()

        for chunk in deletedRecordIDs.chunks(ofCount: 1000) {
            try Task.checkCancellation()
            try validateOwner()
            try await persistenceRealm.asyncWritePreservingOwnership {
                try validateOwner()
                for recordID in chunk {
                    try Task.checkCancellation()
                    try validateOwner()
                    guard let syncedEntity = persistenceRealm.object(
                        ofType: SyncedEntity.self,
                        forPrimaryKey: recordID.recordName
                    ), let deletedGeneration = matchingGenerations[recordID.recordName],
                       syncedEntity.pendingGeneration == deletedGeneration,
                       preparedGenerationIsEligibleForActiveTransport(
                           recordName: recordID.recordName,
                           entityType: syncedEntity.entityType,
                           generation: deletedGeneration
                       ) else {
                        continue
                    }
                    if let type = realmObjectClass(name: syncedEntity.entityType),
                       BigSyncRecordLifecycle.retainsTombstone(type) {
                        throw BigSyncRecordContractError.unexpectedPhysicalDeletion(recordID.recordName)
                    }
                    syncedEntity.state = SyncedEntityState.deletedRemotely.rawValue
                    syncedEntity.clearPendingMutation()
                    acknowledgedGenerations[recordID.recordName] = deletedGeneration
                    acknowledgedEntityTypes[recordID.recordName] =
                        syncedEntity.entityType
                }
                try validateOwner()
            }
#if DEBUG
            try await _testAfterDeletionTrackingWrite?()
#endif
            try validateOwner()
        }

        if !acknowledgedGenerations.isEmpty,
           realmProvider.targetReaderRealms != nil {
            var generationsByRealm = [
                String: (realm: Realm, generations: [String: String])
            ]()
            for (recordName, generation) in acknowledgedGenerations {
                guard let entityType = acknowledgedEntityTypes[recordName],
                      let targetReaderRealm = realmProvider
                        .targetReaderRealmPerSchemaName[entityType],
                      targetReaderRealm.schema.objectSchema.contains(where: {
                          $0.className == BigSyncPendingMutation.className()
                      }) else { continue }
                let realmIdentity = BigSyncRealmConfiguration.facts(for: targetReaderRealm).identity
                generationsByRealm[
                    realmIdentity,
                    default: (targetReaderRealm, [:])
                ].generations[recordName] = generation
            }
            for group in generationsByRealm.values {
                let targetReaderRealm = group.realm
                let generations = group.generations
                try await writeTargetRealmPreservingEvidenceCache(targetReaderRealm) {
                    try validateOwner()
                    for (recordName, generation) in generations {
                        try Task.checkCancellation()
                        try validateOwner()
                    guard let mutation = targetReaderRealm.object(
                        ofType: BigSyncPendingMutation.self,
                        forPrimaryKey: recordName
                    ), mutation.generation == generation,
                        pendingMutationIsEligibleForActiveTransport(
                            mutation
                        ) else { continue }
                        targetReaderRealm.delete(mutation)
                    }
                    try validateOwner()
                }
                try validateOwner()
                let newerMutations = pendingMutationSnapshots(
                    for: generations.keys,
                    in: targetReaderRealm
                )
                try validateOwner()
                try await forwardPendingMutations(
                    newerMutations,
                    in: targetReaderRealm
                )
            }
        }

        try validateOwner()
        updateHasChanges(realm: persistenceRealm)
    }

    @BigSyncBackgroundActor
    public func didFinishImport() async throws {
        try await didFinishImport(progress: { _ in })
    }

    @BigSyncBackgroundActor
    public func didFinishImport(
        progress: @escaping @BigSyncBackgroundActor @Sendable (String) -> Void
    ) async throws {
        // Failure cleanup can arrive before migration has installed recovery
        // provenance. Keep the target journal untouched at this boundary;
        // normal setup/forwarding resumes through unsetCancellation only
        // after the owning run completes preparation successfully.
        guard !isPreparingFencedMigration else { return }
        // Lazy setup may legitimately replace an interrupted provider.
        // Retain the entry lifecycle before setup, then bind the ready provider.
        let validateSetupOwner = operationLifecycleValidator()
        try validateSetupOwner()
        progress("adapter-import-setup-started")
        try validateSetupOwner()
        try await ensureSetup()
        try validateSetupOwner()
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        progress("adapter-import-setup-completed")
        try validateOwner()
        guard let realmProvider, let persistenceRealm = realmProvider.persistenceRealm else {
            throw RealmSwiftAdapterError.setupUnavailable
        }

        //        logger.info("QSCloudKitSynchronizer >> Clearing temporary CKAsset files")
        progress("adapter-import-forwarding-started")
        try validateOwner()
        try await updateCreatedAndModified(progress: progress)
        try validateOwner()
        progress("adapter-import-forwarding-completed")
        try validateOwner()
        progress("adapter-import-quarantine-started")
        try validateOwner()
        try await retireResolvedRecordConflictQuarantines(validateAuthority: validateOwner)
        try validateOwner()
        progress("adapter-import-quarantine-completed")
        try validateOwner()
        // An overlapping import cannot retire another batch's live files.
        // Leave them for the consuming operation's terminal import.
        progress("adapter-import-assets-started")
        try validateOwner()
        if activeUploadBatches == 0 {
            assetCleanupGeneration &+= 1
            persistentAssetManager.clearAssetFiles()
        }
        progress("adapter-import-assets-completed")
        try validateOwner()
        progress("adapter-import-status-started")
        try validateOwner()
        updateHasChanges(realm: persistenceRealm)
        try validateOwner()
        progress("adapter-import-status-completed")
        try validateOwner()
    }

    @BigSyncBackgroundActor
    func hasPendingChangesAtTerminalBoundary() throws -> Bool {
        // Do not suspend between refreshing these Realm views and deciding
        // whether a receipt can be issued. A target write committed before this
        // cut remains visible even when its debounced observer has not fired.
        try Task.checkCancellation()
        guard !cancelSync else { throw CancellationError() }
        guard let realmProvider,
              let persistenceRealm = realmProvider.persistenceRealm,
              let targetReaderRealms = realmProvider.targetReaderRealms else {
            throw RealmSwiftAdapterError.setupUnavailable
        }
        let committedPersistence = committedRealmReadSnapshot(in: persistenceRealm)
        let quarantinedNames = identityQuarantinedRecordNames(in: committedPersistence)

        if let context = recordRebaseContext {
            var conflicts = Set<String>()
            var hasSubmissionDebt = false
            for realm in targetReaderRealms {
                guard realm.schema.objectSchema.contains(where: {
                    $0.className == BigSyncRecordConflict.className()
                }) else { continue }
                let (inspection, committedRealm) = try inspectRecordEvidenceCached(
                    in: realm,
                    context: context
                )
                if !inspection.isConsistent {
                    throw BigSyncComparisonEvidenceError(
                        issues: inspection.issues.sorted()
                    )
                }
                if inspection.hasSubmissionDebt {
                    hasSubmissionDebt = hasSubmissionDebt || quarantinedNames.isEmpty
                        || committedRealm.objects(BigSyncRecordSubmission.self).contains { submission in
                            submission.namespace == context.namespace
                                && !quarantinedNames.contains(submission.recordName)
                        }
                }
                conflicts.formUnion(
                    committedRealm.objects(BigSyncRecordConflict.self).where {
                        $0.namespace == context.namespace && !$0.isResolved
                    }.map(\.recordName)
                )
            }
            if !conflicts.isEmpty { throw BigSyncUnresolvedRecordConflicts(recordNames: conflicts.sorted()) }
            if hasSubmissionDebt { return true }
        }
        for targetReaderRealm in targetReaderRealms where
            targetReaderRealm.schema.objectSchema.contains(where: {
                $0.className == BigSyncPendingMutation.className()
            }) {
            let committedTarget = committedRealmReadSnapshot(
                in: targetReaderRealm
            )
            if transportEligiblePendingMutations(
                committedTarget.objects(BigSyncPendingMutation.self)
            )
                .contains(where: {
                    !quarantinedNames.contains($0.recordName)
                        && pendingMutationIsEligibleForActiveTransport($0)
                }) {
                return true
            }
        }

        updateHasChanges(realm: committedPersistence)
        return hasChanges
    }

    /// Requeues only records whose pending generation is still the generation
    /// sent to CloudKit. A newer local mutation remains pending untouched.
    @BigSyncBackgroundActor
    public func requeueMissingServerRecords(
        _ recordIDs: [CKRecord.ID],
        matchingPreparedGenerations: [String: String]
    ) async throws {
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        guard let persistenceRealm = realmProvider?.persistenceRealm else { return }

        for chunk in recordIDs.chunks(ofCount: 1000) {
            try validateOwner()
#if DEBUG
            try await _testBeforeMissingServerTrackingWrite?()
#endif
            try await persistenceRealm.asyncWritePreservingOwnership {
                try validateOwner()
                let quarantinedNames = identityQuarantinedRecordNames(in: persistenceRealm)
                for recordID in chunk {
                    try validateOwner()
                    let recordName = recordID.recordName
                    guard recordID.zoneID == recordZoneID else {
                        throw BigSyncRecordRebaseError.inconsistentReceipt(recordName)
                    }
                    guard !quarantinedNames.contains(recordName) else { continue }
                    if let entityType = recordName.split(separator: ".", maxSplits: 1).first.map(String.init),
                       let type = realmObjectClass(name: entityType),
                       type is BigSyncRecordContractProviding.Type {
                        throw BigSyncRecordRebaseError.inconsistentReceipt(recordName)
                    }
                    guard let preparedGeneration = matchingPreparedGenerations[recordName],
                          let syncedEntity = persistenceRealm.object(
                            ofType: SyncedEntity.self,
                            forPrimaryKey: recordName
                          ),
                          syncedEntity.pendingGeneration == preparedGeneration,
                          preparedGenerationIsEligibleForActiveTransport(
                              recordName: recordName,
                              entityType: syncedEntity.entityType,
                              generation: preparedGeneration
                          ) else {
                        continue
                    }
                    syncedEntity.entityState = .new
                    syncedEntity.encodedRecord = nil
                    // Keep the prepared generation. The matching journal row
                    // remains the authority for retrying this exact mutation.
                }
                try validateOwner()
            }
        }
        try validateOwner()
        updateHasChanges(realm: persistenceRealm)
    }

    /// Updates CloudKit's opaque system fields for a deletion conflict without
    /// touching the target object or changing which journal generation owns
    /// the tombstone. A newer local mutation makes the prepared response stale
    /// and is deliberately ignored.
    @BigSyncBackgroundActor
    public func rebasePendingDeletionMetadata(
        using serverRecords: [CKRecord],
        matchingPreparedGenerations: [String: String]
    ) async throws {
        guard let realmProvider,
              let persistenceRealm = realmProvider.persistenceRealm,
              !serverRecords.isEmpty else { return }

        // Preserve nil/unbound transport compatibility while retaining the
        // exact authority that owns this metadata-only response across awaits
        // and synchronous target refresh notification reentry.
        let expectedCancellationGeneration = cancellationGeneration
        let expectedAccount = activeAccountScopeIdentifier
        let expectedContext = recordRebaseContext
        let expectedContainer = activeContainerIdentifier
        let expectedDatabaseScope = activeDatabaseScopeRawValue
        let expectedBinding = activeReplicaBindingGenerationIdentifier
        func validateMetadataAuthority() throws {
            try Task.checkCancellation()
            guard !cancelSync,
                  cancellationGeneration == expectedCancellationGeneration,
                  activeAccountScopeIdentifier == expectedAccount,
                  recordRebaseContext == expectedContext,
                  activeContainerIdentifier == expectedContainer,
                  activeDatabaseScopeRawValue == expectedDatabaseScope,
                  activeReplicaBindingGenerationIdentifier == expectedBinding else {
                throw CancellationError()
            }
        }
        try validateMetadataAuthority()
        let importRunIdentifier = UUID().uuidString
        for chunk in serverRecords.chunks(ofCount: 500) {
            try validateMetadataAuthority()
            for record in chunk {
                try validateInboundAccountScope(record)
            }
            try await persistenceRealm.asyncWritePreservingOwnership {
                try validateMetadataAuthority()
#if DEBUG
                try _testAfterDeletionMetadataTrackingAdmission?()
#endif
                try validateMetadataAuthority()
                var committedTargets = [ObjectIdentifier: Realm]()
                for record in chunk {
                    try validateMetadataAuthority()
                    guard record.recordID.zoneID == zoneID,
                          let preparedGeneration =
                            matchingPreparedGenerations[
                                record.recordID.recordName
                            ],
                          let syncedEntity = persistenceRealm.object(
                            ofType: SyncedEntity.self,
                            forPrimaryKey: record.recordID.recordName
                          ),
                          syncedEntity.entityState == .deletedLocally,
                          syncedEntity.entityType == record.recordType,
                          syncedEntity.pendingGeneration == preparedGeneration,
                          let targetRealm = realmProvider
                            .targetReaderRealmPerSchemaName[
                                syncedEntity.entityType
                            ] else { continue }
                    let nativeIdentity = ObjectIdentifier(ObjectiveCSupport.convert(object: targetRealm))
                    let snapshot: Realm
                    if let existing = committedTargets[nativeIdentity] {
                        snapshot = existing
                    } else {
                        snapshot = committedRealmReadSnapshot(in: targetRealm)
                        committedTargets[nativeIdentity] = snapshot
                    }
                    try validateMetadataAuthority()
                    guard let targetMutation = snapshot.object(
                            ofType: BigSyncPendingMutation.self,
                            forPrimaryKey: syncedEntity.identifier
                          ),
                          targetMutation.generation == preparedGeneration,
                          pendingMutationIsEligibleForActiveTransport(
                              targetMutation
                          ),
                          pendingMutationTargetsDeletedObject(
                            targetMutation,
                            in: snapshot
                          ) else { continue }
                    try validateMetadataAuthority()
                    try validateInboundAccountScope(record)
                    if let objectClass = realmObjectClass(name: syncedEntity.entityType),
                       let identityType = objectClass as? BigSyncInboundSemanticIdentityValidating.Type {
                        do {
                            try identityType.validateInboundSemanticRecord(record)
                            guard let objectIdentifier = getObjectIdentifier(for: syncedEntity),
                                  let existing = snapshot.object(ofType: objectClass, forPrimaryKey: objectIdentifier) else {
                                throw BigSyncPendingDeletionIdentityUnavailable()
                            }
                            try identityType.validateInboundSemanticReplacement(record, existingObject: existing)
                        } catch {
                            try BigSyncInboundValidationErrors.rethrowNonSemantic(error)
                            let quarantine = try inboundSemanticQuarantine(
                                for: record,
                                error: error,
                                semanticScopeIdentifier: identityType.inboundSemanticQuarantineScopeIdentifier(record),
                                importRunIdentifier: importRunIdentifier
                            )
                            try validateMetadataAuthority()
                            persistenceRealm.add(quarantine, update: .modified)
                            continue
                        }
                    }
                    try validateMetadataAuthority()
                    try save(record: record, for: syncedEntity)
                    // `save` changes only the opaque system-field archive.
                    // Restate these invariants to make future edits fail safe.
                    syncedEntity.state = SyncedEntityState.deletedLocally.rawValue
                    syncedEntity.setPendingMutation(
                        generation: preparedGeneration,
                        replicaBindingGenerationIdentifier:
                            targetMutation
                                .replicaBindingGenerationIdentifier
                    )
                }
                try validateMetadataAuthority()
            }
            await Task.yield()
        }
    }

    public var recordZoneID: CKRecordZone.ID {
        return zoneID
    }

    public var serverChangeToken: RecordZoneChangeCursor? {
        get async {
            return await { @BigSyncBackgroundActor in
                guard let persistenceRealm = realmProvider?.persistenceRealm else { return nil }
                // Another independently owned tracking write may be suspended.
                // Its provisional cursor is not permission to skip a server page.
                // Refresh may open such a write through notification reentry;
                // freeze unconditionally and let only detached bytes escape.
                let snapshot = committedRealmReadSnapshot(in: persistenceRealm)
                let serverToken = snapshot.objects(ServerToken.self).first
                return serverToken?.token.map(RecordZoneChangeCursor.init(serializedData:))
            }()
        }
    }

    @BigSyncBackgroundActor
    public func saveToken(_ token: RecordZoneChangeCursor?) async throws {
        //        debugPrint("# saveToken", token, recordZoneID)
        // Token migration and zone-token publication require the same completed
        // readiness boundary as imports and uploads. Returning while setup is
        // incomplete would let callers discard their only durable token copy.
        try await ensureSetup()
        guard let persistenceRealm = realmProvider?.persistenceRealm else {
            throw RealmSwiftAdapterError.setupUnavailable
        }
        //        await persistenceRealm.asyncRefresh()
        try Task.checkCancellation()
        guard !cancelSync else { throw CancellationError() }
        let expectedCancellationGeneration = cancellationGeneration
        let expectedAccountScopeIdentifier = activeAccountScopeIdentifier
        let expectedContainerIdentifier = activeContainerIdentifier
        let expectedDatabaseScopeRawValue = activeDatabaseScopeRawValue
        let expectedReplicaActivationIdentifier =
            activeReplicaBindingGenerationIdentifier
                ?? Self.unboundReplicaActivationIdentifier
        let committedPersistence = committedRealmReadSnapshot(in: persistenceRealm)
        let expectedChangeFeedEpoch = committedPersistence.object(
            ofType: RebuildProvenanceState.self,
            forPrimaryKey: RebuildProvenanceState.primaryKeyValue
        )?.epoch ?? 0
        let resetNamespace: InboundPageNamespace?
        if token == nil,
           let accountScopeIdentifier = expectedAccountScopeIdentifier,
           !expectedContainerIdentifier.isEmpty {
            resetNamespace = InboundPageNamespace(
                accountScopeIdentifier: accountScopeIdentifier,
                containerIdentifier: expectedContainerIdentifier,
                databaseScopeRawValue: expectedDatabaseScopeRawValue,
                zoneOwnerName: recordZoneID.ownerName,
                zoneName: recordZoneID.zoneName,
                replicaActivationIdentifier:
                    expectedReplicaActivationIdentifier,
                changeFeedEpoch: expectedChangeFeedEpoch
            )
        } else {
            resetNamespace = nil
        }
#if DEBUG
        try _testBeforeCursorTrackingWrite?()
#endif
        try await persistenceRealm.asyncWritePreservingOwnership {
            try Task.checkCancellation()
            guard !cancelSync,
                  cancellationGeneration == expectedCancellationGeneration,
                  activeAccountScopeIdentifier
                    == expectedAccountScopeIdentifier,
                  activeContainerIdentifier == expectedContainerIdentifier,
                  activeDatabaseScopeRawValue
                    == expectedDatabaseScopeRawValue,
                  (activeReplicaBindingGenerationIdentifier
                    ?? Self.unboundReplicaActivationIdentifier)
                    == expectedReplicaActivationIdentifier,
                  (persistenceRealm.object(
                    ofType: RebuildProvenanceState.self,
                    forPrimaryKey: RebuildProvenanceState.primaryKeyValue
                  )?.epoch ?? 0) == expectedChangeFeedEpoch else {
                throw CancellationError()
            }
            // Resolve the managed token at the transaction boundary rather than
            // carrying a Realm object across the async-write suspension.
            let serverToken: ServerToken
            if let existingToken = persistenceRealm.objects(ServerToken.self).first {
                serverToken = existingToken
            } else {
                serverToken = ServerToken()
                persistenceRealm.add(serverToken)
            }

            serverToken.token = token?.serializedData
            if token == nil {
                var candidateReceiptIDs = Set<String>()
                if let resetNamespace {
                    for quarantine in persistenceRealm.objects(
                        BigSyncInboundSemanticQuarantine.self
                    ) where quarantine.committedPageSequence > 0
                        && resetNamespace.matches(quarantine) {
                        if !quarantine.committedPageReceiptID.isEmpty {
                            candidateReceiptIDs.insert(
                                quarantine.committedPageReceiptID
                            )
                        }
                        quarantine.committedPageSequence = 0
                        quarantine.committedPageReceiptID = ""
                        quarantine.committedPageOutcomeDigestHex = ""
                    }
                }
                if let head = persistenceRealm.object(
                    ofType: BigSyncInboundPageReceipt.self,
                    forPrimaryKey: BigSyncInboundPageReceipt.canonicalID
                ) {
                    persistenceRealm.delete(head)
                }
                if !candidateReceiptIDs.isEmpty {
                    Self.removeUnreferencedPageReceipts(
                        candidateReceiptIDs,
                        in: persistenceRealm
                    )
                }
            }
        }
    }

}
